//! Worker-side `terminal` namespace service backed by `HolderClient` + `VtTerminal`.
//!
//! Features:
//! - Human-vs-Agent conflict avoidance (`3s` quiet window + uncommitted draft lock with
//!   `draft_idle_timeout_s = 60s` auto-clear; `RespectHuman` / `NoDraftWait` / `Force`)
//! - `OSC 7501 blocked` protection (`ErrorKind::Blocked` unless `conflict_mode = force`)
//! - `FrameKind::AutomaticInput` (`kind = 6`) written to PTY without resetting human quiet timer
//! - Readonly observers (`attach.readonly || facts.readonly`) drop inbound input
//! - Per-observer `> 4 MiB` backlog reset -> full-screen ANSI snapshot redraw
//! - `StreamGap` -> `CAN (0x18)` VT reset + `holder.trigger_redraw()` (`cols ± 1` jitter)
//! - Seamless reconnection to surviving `holder` PTYs on `core` restart

use crate::holder_client::{HolderClient, HolderClientEvent};
use crate::security::WorkerLocalSandbox;
use crate::services::filesystem::FilesystemService;
use crate::session::SessionHandle;
use crate::vt::VtTerminal;
use bytes::Bytes;
use sheepcote_core::ports::CallContext;
use sheepcote_proto::frame::{ClosePayload, FrameKind};
use sheepcote_proto::methods::{
    ConflictMode, TerminalAttachParams, TerminalAttachResult, TerminalGetParams, TerminalIdParams,
    TerminalKeysParams, TerminalKeysResult, TerminalLabelParams, TerminalListResult,
    TerminalOkResult, TerminalReadParams, TerminalReadResult, TerminalRecord,
    TerminalReportStatusParams, TerminalRunParams, TerminalSendParams, TerminalSendResult,
    TerminalStatus, TerminalWaitParams, TerminalWaitResult, WaitPredicate, WorkerEvent,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

const HUMAN_QUIET_WINDOW_MS: u64 = 3000;

/// Callback allowing `TerminalService` to emit `WorkerEvent`s upstream to Hub (`events.emit`).
pub type WorkerEventCallback = Arc<dyn Fn(WorkerEvent) + Send + Sync>;

struct AttachObserver {
    id: u64,
    queue: Arc<Mutex<ObserverQueue>>,
    notify: Arc<Notify>,
}

struct ObserverQueue {
    chunks: VecDeque<Bytes>,
    queued_bytes: usize,
    closed: bool,
}

struct ManagedTerminal {
    record: TerminalRecord,
    vt: VtTerminal,
    last_offset: u64,
    exited: bool,
    last_human_input: Option<Instant>,
    has_uncommitted_draft: bool,
    observers: Vec<AttachObserver>,
    state_notify: Arc<Notify>,
}

impl ManagedTerminal {
    fn push_output_to_observers(&mut self, data: &[u8], backlog_limit: usize) -> u64 {
        let mut stale_ids = Vec::new();
        let mut redraws = 0u64;
        for obs in &self.observers {
            let mut q = obs.queue.lock().unwrap();
            if q.closed {
                stale_ids.push(obs.id);
                continue;
            }
            if q.queued_bytes.saturating_add(data.len()) > backlog_limit {
                // Slow observer exceeded 4 MiB backlog: drop stale backlog and send authoritative
                // full-screen ANSI snapshot without affecting any other observer!
                let snap = Bytes::from(self.vt.serialize_ansi_snapshot());
                q.chunks.clear();
                q.queued_bytes = snap.len();
                q.chunks.push_back(snap);
                redraws += 1;
            } else {
                q.queued_bytes = q.queued_bytes.saturating_add(data.len());
                q.chunks.push_back(Bytes::copy_from_slice(data));
            }
            obs.notify.notify_one();
        }
        if !stale_ids.is_empty() {
            self.observers.retain(|o| !stale_ids.contains(&o.id));
        }
        redraws
    }
}

/// Worker-side `terminal` service managing local PTYs via `HolderClient` + `VtTerminal`.
#[derive(Clone)]
pub struct TerminalService {
    machine_id: String,
    holder: HolderClient,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    filesystem: FilesystemService,
    terminals: Arc<Mutex<HashMap<String, ManagedTerminal>>>,
    draft_idle_timeout_s: Arc<AtomicU64>,
    vt_scrollback_lines: Arc<AtomicUsize>,
    attach_backlog_limit: Arc<AtomicUsize>,
    max_terminals: Arc<AtomicUsize>,
    next_observer_id: Arc<AtomicU64>,
    event_cb: Arc<RwLock<Option<WorkerEventCallback>>>,
    stream_gap_count: Arc<AtomicU64>,
    observer_redraw_count: Arc<AtomicU64>,
    holder_task: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
}

impl TerminalService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        machine_id: String,
        holder: HolderClient,
        mut holder_events: tokio::sync::mpsc::UnboundedReceiver<HolderClientEvent>,
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
        filesystem: FilesystemService,
        draft_idle_timeout_s: u64,
        vt_scrollback_lines: usize,
        attach_backlog_limit: usize,
        max_terminals: usize,
    ) -> Self {
        let svc = Self {
            machine_id,
            holder,
            sandbox,
            filesystem,
            terminals: Arc::new(Mutex::new(HashMap::new())),
            draft_idle_timeout_s: Arc::new(AtomicU64::new(draft_idle_timeout_s)),
            vt_scrollback_lines: Arc::new(AtomicUsize::new(vt_scrollback_lines)),
            attach_backlog_limit: Arc::new(AtomicUsize::new(attach_backlog_limit)),
            max_terminals: Arc::new(AtomicUsize::new(max_terminals)),
            next_observer_id: Arc::new(AtomicU64::new(1)),
            event_cb: Arc::new(RwLock::new(None)),
            stream_gap_count: Arc::new(AtomicU64::new(0)),
            observer_redraw_count: Arc::new(AtomicU64::new(0)),
            holder_task: Arc::new(Mutex::new(None)),
        };

        // Background task consuming Output / StreamGap / Exited events from `sheepcote-holder`
        let svc_c = svc.clone();
        let jh = tokio::spawn(async move {
            while let Some(ev) = holder_events.recv().await {
                svc_c.handle_holder_event(ev).await;
            }
        });
        *svc.holder_task.lock().unwrap() = Some(jh.abort_handle());

        svc
    }

    /// Stops background holder event processing and closes the local IPC connection to `holder`
    /// without terminating surviving PTY children owned by `sheepcote-holder`.
    pub fn shutdown(&self) {
        if let Some(h) = self.holder_task.lock().unwrap().take() {
            h.abort();
        }
        self.holder.disconnect();
        let mut map = self.terminals.lock().unwrap();
        for mt in map.values_mut() {
            for obs in &mt.observers {
                let mut q = obs.queue.lock().unwrap();
                q.closed = true;
                obs.notify.notify_waiters();
            }
        }
        map.clear();
    }

    pub fn set_event_callback(&self, cb: WorkerEventCallback) {
        *self.event_cb.write().unwrap() = Some(cb);
    }

    pub fn update_config(
        &self,
        draft_idle_timeout_s: u64,
        vt_scrollback_lines: usize,
        attach_backlog_limit: usize,
        max_terminals: usize,
    ) {
        self.draft_idle_timeout_s
            .store(draft_idle_timeout_s, Ordering::Relaxed);
        self.vt_scrollback_lines
            .store(vt_scrollback_lines, Ordering::Relaxed);
        self.attach_backlog_limit
            .store(attach_backlog_limit, Ordering::Relaxed);
        self.max_terminals.store(max_terminals, Ordering::Relaxed);
    }

    pub fn stream_gap_count(&self) -> u64 {
        self.stream_gap_count.load(Ordering::Relaxed)
    }

    pub fn observer_redraw_count(&self) -> u64 {
        self.observer_redraw_count.load(Ordering::Relaxed)
    }

    pub fn active_terminal_ids(&self) -> Vec<String> {
        self.terminals
            .lock()
            .unwrap()
            .values()
            .filter(|t| !t.exited)
            .map(|t| t.record.terminal_id.clone())
            .collect()
    }

    /// Reconnects to an already-running `sheepcote-holder` on `core` startup/restart and
    /// re-attaches all surviving PTYs from offset 0 (preserving PIDs & screen state!).
    pub async fn reconcile_existing_holder(&self) -> usize {
        let Ok(true) = self.holder.try_reconnect_existing().await else {
            return 0;
        };
        let Ok(active) = self.holder.list_active().await else {
            return 0;
        };
        let scrollback = self.vt_scrollback_lines.load(Ordering::Relaxed);
        let mut recovered = 0usize;
        for info in active {
            if info.exited {
                continue;
            }
            {
                let mut map = self.terminals.lock().unwrap();
                map.entry(info.terminal_id.clone())
                    .or_insert_with(|| ManagedTerminal {
                        record: TerminalRecord {
                            terminal_id: info.terminal_id.clone(),
                            machine_id: self.machine_id.clone(),
                            owner_principal_id: "recovered".to_string(),
                            argv: Vec::new(),
                            cwd: None,
                            cols: info.cols,
                            rows: info.rows,
                            status: TerminalStatus::Idle,
                            turn: 0,
                            pid: Some(info.pid),
                            labels: BTreeMap::new(),
                            created_at_ms: now_unix_ms(),
                        },
                        vt: VtTerminal::new(info.cols, info.rows, scrollback),
                        last_offset: 0,
                        exited: false,
                        last_human_input: None,
                        has_uncommitted_draft: false,
                        observers: Vec::new(),
                        state_notify: Arc::new(Notify::new()),
                    });
            }
            if self
                .holder
                .attach_from_offset(info.terminal_id, 0)
                .await
                .is_ok()
            {
                recovered += 1;
            }
        }
        recovered
    }

    fn emit_worker_event(&self, ev: WorkerEvent) {
        if let Some(ref cb) = *self.event_cb.read().unwrap() {
            cb(ev);
        }
    }

    async fn handle_holder_event(&self, ev: HolderClientEvent) {
        match ev {
            HolderClientEvent::Output {
                terminal_id,
                stream_offset,
                data,
            } => {
                let backlog_limit = self.attach_backlog_limit.load(Ordering::Relaxed);
                let status_change = {
                    let mut map = self.terminals.lock().unwrap();
                    if let Some(t) = map.get_mut(&terminal_id) {
                        t.last_offset = stream_offset.saturating_add(data.len() as u64);
                        let changed = t.vt.advance(&data);
                        if let Some((st, turn)) = changed {
                            t.record.status = st;
                            t.record.turn = turn;
                        }
                        let redraws = t.push_output_to_observers(&data, backlog_limit);
                        if redraws > 0 {
                            self.observer_redraw_count
                                .fetch_add(redraws, Ordering::Relaxed);
                        }
                        t.state_notify.notify_waiters();
                        changed
                    } else {
                        None
                    }
                };
                if let Some((status, turn)) = status_change {
                    self.emit_worker_event(WorkerEvent::TerminalStatusChanged {
                        terminal_id,
                        status,
                        turn,
                    });
                }
            }
            HolderClientEvent::StreamGap {
                terminal_id,
                skipped_bytes: _,
                new_offset,
            } => {
                self.stream_gap_count.fetch_add(1, Ordering::Relaxed);
                {
                    let mut map = self.terminals.lock().unwrap();
                    if let Some(t) = map.get_mut(&terminal_id) {
                        t.last_offset = new_offset;
                        t.vt.handle_stream_gap();
                        // Inject CAN (0x18) to observers too before redraw frames arrive
                        t.push_output_to_observers(
                            &[0x18],
                            self.attach_backlog_limit.load(Ordering::Relaxed),
                        );
                        t.state_notify.notify_waiters();
                    }
                }
                let _ = self.holder.trigger_redraw(terminal_id).await;
            }
            HolderClientEvent::Exited {
                terminal_id,
                exit_code,
                signal,
            } => {
                {
                    let mut map = self.terminals.lock().unwrap();
                    if let Some(t) = map.get_mut(&terminal_id) {
                        t.exited = true;
                        for obs in &t.observers {
                            obs.queue.lock().unwrap().closed = true;
                            obs.notify.notify_waiters();
                        }
                        t.state_notify.notify_waiters();
                    }
                }
                self.filesystem.cleanup_terminal_staging(&terminal_id);
                self.emit_worker_event(WorkerEvent::TerminalExited {
                    terminal_id,
                    exit_code,
                    signal,
                });
            }
            HolderClientEvent::Disconnected => {
                // If holder died unexpectedly, mark terminals exited and notify Hub
                let active_ids: Vec<String> = {
                    let mut map = self.terminals.lock().unwrap();
                    let mut ids = Vec::new();
                    for (tid, t) in map.iter_mut() {
                        if !t.exited {
                            t.exited = true;
                            t.state_notify.notify_waiters();
                            ids.push(tid.clone());
                        }
                    }
                    ids
                };
                for tid in active_ids {
                    self.emit_worker_event(WorkerEvent::TerminalExited {
                        terminal_id: tid,
                        exit_code: None,
                        signal: Some("HOLDER_DISCONNECTED".into()),
                    });
                }
            }
        }
    }

    pub async fn run(
        &self,
        owner_principal_id: &str,
        params: TerminalRunParams,
    ) -> Result<TerminalRecord, RpcError> {
        let max_terms = self.max_terminals.load(Ordering::Relaxed);
        let active_count = self
            .terminals
            .lock()
            .unwrap()
            .values()
            .filter(|t| !t.exited)
            .count();
        if active_count >= max_terms {
            return Err(RpcError::from_kind(
                ErrorKind::QuotaExceeded,
                format!("node max_terminals ({max_terms}) reached"),
            ));
        }

        let (resolved_cwd, env, strip_prefixes) = {
            let sb = self.sandbox.read().unwrap();
            sb.validate_exec(&params.argv)?;
            let cwd = match params.cwd.as_deref() {
                Some(c) => Some(sb.validate_path(c, false)?.to_string_lossy().to_string()),
                None => None,
            };
            (
                cwd,
                sb.build_child_env(params.env.as_ref()),
                sb.strip_env_prefixes().to_vec(),
            )
        };

        let cols = params.cols.unwrap_or(120).max(2);
        let rows = params.rows.unwrap_or(40).max(1);
        let terminal_id = format!("term_{}", ulid::Ulid::new());
        let scrollback = self.vt_scrollback_lines.load(Ordering::Relaxed);

        let record = TerminalRecord {
            terminal_id: terminal_id.clone(),
            machine_id: self.machine_id.clone(),
            owner_principal_id: owner_principal_id.to_string(),
            argv: params.argv.clone(),
            cwd: resolved_cwd.clone(),
            cols,
            rows,
            status: TerminalStatus::Idle,
            turn: 0,
            pid: None,
            labels: params.labels.unwrap_or_default(),
            created_at_ms: now_unix_ms(),
        };

        // Insert ManagedTerminal BEFORE spawning so earliest holder output is never missed!
        {
            let mut map = self.terminals.lock().unwrap();
            map.insert(
                terminal_id.clone(),
                ManagedTerminal {
                    record: record.clone(),
                    vt: VtTerminal::new(cols, rows, scrollback),
                    last_offset: 0,
                    exited: false,
                    last_human_input: None,
                    has_uncommitted_draft: false,
                    observers: Vec::new(),
                    state_notify: Arc::new(Notify::new()),
                },
            );
        }

        let pid = match self
            .holder
            .spawn_pty(
                terminal_id.clone(),
                params.argv,
                resolved_cwd,
                env,
                strip_prefixes,
                cols,
                rows,
            )
            .await
        {
            Ok(p) => p,
            Err(e) => {
                self.terminals.lock().unwrap().remove(&terminal_id);
                return Err(RpcError::from_kind(
                    ErrorKind::Unavailable,
                    format!("holder spawn failed: {e}"),
                ));
            }
        };

        let mut map = self.terminals.lock().unwrap();
        if let Some(t) = map.get_mut(&terminal_id) {
            t.record.pid = Some(pid);
            Ok(t.record.clone())
        } else {
            Err(RpcError::from_kind(
                ErrorKind::Internal,
                "terminal vanished during spawn",
            ))
        }
    }

    pub fn list(&self) -> TerminalListResult {
        let items: Vec<TerminalRecord> = self
            .terminals
            .lock()
            .unwrap()
            .values()
            .filter(|t| !t.exited)
            .map(|t| t.record.clone())
            .collect();
        TerminalListResult { items }
    }

    pub fn get(&self, params: TerminalGetParams) -> Result<TerminalRecord, RpcError> {
        self.terminals
            .lock()
            .unwrap()
            .get(&params.terminal_id)
            .map(|t| t.record.clone())
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })
    }

    pub fn read(&self, params: TerminalReadParams) -> Result<TerminalReadResult, RpcError> {
        let map = self.terminals.lock().unwrap();
        let t = map.get(&params.terminal_id).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            )
        })?;
        Ok(TerminalReadResult {
            text: t.vt.read_text(params.last_lines),
            status: t.vt.status(),
            turn: t.vt.turn(),
        })
    }

    pub async fn send(&self, params: TerminalSendParams) -> Result<TerminalSendResult, RpcError> {
        let mode = params.conflict_mode.unwrap_or(ConflictMode::RespectHuman);
        let draft_timeout_ms = self
            .draft_idle_timeout_s
            .load(Ordering::Relaxed)
            .saturating_mul(1000);

        {
            let mut map = self.terminals.lock().unwrap();
            let t = map.get_mut(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;

            // Check OSC 7501 blocked state unless Force
            if t.vt.status() == TerminalStatus::Blocked && mode != ConflictMode::Force {
                return Err(RpcError::from_kind(
                    ErrorKind::Blocked,
                    "terminal is in OSC 7501 `blocked` state; pass conflict_mode=force to override",
                ));
            }

            if mode != ConflictMode::Force {
                if let Some(last_human) = t.last_human_input {
                    let elapsed_ms = last_human.elapsed().as_millis() as u64;
                    if elapsed_ms >= draft_timeout_ms {
                        t.has_uncommitted_draft = false;
                    }
                    if elapsed_ms < HUMAN_QUIET_WINDOW_MS {
                        let retry_after = HUMAN_QUIET_WINDOW_MS - elapsed_ms;
                        return Err(RpcError::from_kind(
                            ErrorKind::Busy,
                            "human input active within 3s quiet window",
                        )
                        .with_retry_after(retry_after.max(1)));
                    }
                    if mode == ConflictMode::RespectHuman && t.has_uncommitted_draft {
                        let remaining = draft_timeout_ms.saturating_sub(elapsed_ms);
                        return Err(RpcError::from_kind(
                            ErrorKind::Busy,
                            "human has uncommitted draft line in terminal",
                        )
                        .with_retry_after(remaining.max(1)));
                    }
                }
            }
        }

        self.holder
            .write_input(params.terminal_id, Bytes::from(params.text.into_bytes()))
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Unavailable, e.to_string()))?;

        Ok(TerminalSendResult { accepted: true })
    }

    pub async fn keys(&self, params: TerminalKeysParams) -> Result<TerminalKeysResult, RpcError> {
        if !self
            .terminals
            .lock()
            .unwrap()
            .contains_key(&params.terminal_id)
        {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            ));
        }
        let mut bytes = Vec::new();
        for k in &params.keys {
            bytes.extend_from_slice(&encode_named_key(k)?);
        }
        self.holder
            .write_input(params.terminal_id, Bytes::from(bytes))
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Unavailable, e.to_string()))?;
        Ok(TerminalKeysResult { sent: true })
    }

    pub async fn interrupt(&self, params: TerminalIdParams) -> Result<TerminalOkResult, RpcError> {
        if !self
            .terminals
            .lock()
            .unwrap()
            .contains_key(&params.terminal_id)
        {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            ));
        }
        self.holder
            .signal(params.terminal_id, "SIGINT".to_string())
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Unavailable, e.to_string()))?;
        Ok(TerminalOkResult { ok: true })
    }

    pub async fn kill(&self, params: TerminalIdParams) -> Result<TerminalOkResult, RpcError> {
        let existed = self
            .terminals
            .lock()
            .unwrap()
            .remove(&params.terminal_id)
            .is_some();
        if !existed {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            ));
        }
        let _ = self.holder.kill(params.terminal_id.clone()).await;
        self.filesystem
            .cleanup_terminal_staging(&params.terminal_id);
        Ok(TerminalOkResult { ok: true })
    }

    pub fn label(&self, params: TerminalLabelParams) -> Result<TerminalRecord, RpcError> {
        let mut map = self.terminals.lock().unwrap();
        let t = map.get_mut(&params.terminal_id).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            )
        })?;
        t.record.labels = params.labels;
        Ok(t.record.clone())
    }

    pub fn report_status(
        &self,
        params: TerminalReportStatusParams,
    ) -> Result<TerminalOkResult, RpcError> {
        let changed = {
            let mut map = self.terminals.lock().unwrap();
            let t = map.get_mut(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            let ch = t.vt.apply_status(params.status);
            if let Some((st, turn)) = ch {
                t.record.status = st;
                t.record.turn = turn;
                t.state_notify.notify_waiters();
            }
            ch
        };
        if let Some((status, turn)) = changed {
            self.emit_worker_event(WorkerEvent::TerminalStatusChanged {
                terminal_id: params.terminal_id,
                status,
                turn,
            });
        }
        Ok(TerminalOkResult { ok: true })
    }

    pub async fn wait(
        &self,
        ctx: &CallContext,
        params: TerminalWaitParams,
    ) -> Result<TerminalWaitResult, RpcError> {
        let mut timeout_ms = params.timeout_ms;
        if let Some(cap) = ctx.max_blocking_timeout {
            timeout_ms = timeout_ms.min(cap.as_millis() as u64);
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        let notify = {
            let map = self.terminals.lock().unwrap();
            let t = map.get(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            Arc::clone(&t.state_notify)
        };

        loop {
            let notified = notify.notified();
            {
                let map = self.terminals.lock().unwrap();
                let Some(t) = map.get(&params.terminal_id) else {
                    return Ok(TerminalWaitResult {
                        matched: matches!(params.until, WaitPredicate::Exited),
                        status: TerminalStatus::Idle,
                        turn: 0,
                        timed_out: false,
                    });
                };
                let matched = match &params.until {
                    WaitPredicate::StatusIn(list) => list.contains(&t.vt.status()),
                    WaitPredicate::TurnGt(n) => t.vt.turn() > *n,
                    WaitPredicate::OutputContains(substr) => t.vt.read_text(None).contains(substr),
                    WaitPredicate::Exited => t.exited,
                };
                if matched {
                    return Ok(TerminalWaitResult {
                        matched: true,
                        status: t.vt.status(),
                        turn: t.vt.turn(),
                        timed_out: false,
                    });
                }
                if Instant::now() >= deadline {
                    return Ok(TerminalWaitResult {
                        matched: false,
                        status: t.vt.status(),
                        turn: t.vt.turn(),
                        timed_out: true,
                    });
                }
            }

            let rem = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(rem, notified).await;
        }
    }

    pub async fn attach(
        &self,
        session: &SessionHandle,
        params: TerminalAttachParams,
    ) -> Result<TerminalAttachResult, RpcError> {
        let initial_readonly = params.readonly.unwrap_or(false);
        let obs_id = self.next_observer_id.fetch_add(1, Ordering::Relaxed);
        let readonly_flag = Arc::new(AtomicBool::new(initial_readonly));
        let queue = Arc::new(Mutex::new(ObserverQueue {
            chunks: VecDeque::new(),
            queued_bytes: 0,
            closed: false,
        }));
        let notify = Arc::new(Notify::new());

        let initial_snapshot = {
            let mut map = self.terminals.lock().unwrap();
            let t = map.get_mut(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            let snap = Bytes::from(t.vt.serialize_ansi_snapshot());
            t.observers.push(AttachObserver {
                id: obs_id,
                queue: Arc::clone(&queue),
                notify: Arc::clone(&notify),
            });
            snap
        };

        let ch = session.alloc_channel();
        let mut rx = session.register_channel(ch, 64);

        // Outbound pump: send initial snapshot then stream observer queue paced by credit
        let sess_out = session.clone();
        let q_out = Arc::clone(&queue);
        let n_out = Arc::clone(&notify);
        tokio::spawn(async move {
            let _ = sess_out
                .send_bytes_chunked(ch, FrameKind::Data, &initial_snapshot)
                .await;
            loop {
                let notified = n_out.notified();
                let next_chunk = {
                    let mut q = q_out.lock().unwrap();
                    if let Some(chunk) = q.chunks.pop_front() {
                        q.queued_bytes = q.queued_bytes.saturating_sub(chunk.len());
                        Some(Ok(chunk))
                    } else if q.closed {
                        Some(Err(()))
                    } else {
                        None
                    }
                };
                match next_chunk {
                    Some(Ok(bytes)) => {
                        if !sess_out
                            .send_bytes_chunked(ch, FrameKind::Data, &bytes)
                            .await
                        {
                            break;
                        }
                    }
                    Some(Err(())) => {
                        sess_out.send_close(
                            ch,
                            Some(&ClosePayload {
                                code: Some(0),
                                reason: Some("terminal_exited".into()),
                                ..Default::default()
                            }),
                        );
                        break;
                    }
                    None => {
                        if sess_out.is_closed() {
                            break;
                        }
                        notified.await;
                    }
                }
            }
            q_out.lock().unwrap().closed = true;
            sess_out.unregister_channel(ch);
        });

        // Inbound pump: handle Data (human input), AutomaticInput (kind=6), Resize, Focus, Facts, Close
        let svc = self.clone();
        let tid = params.terminal_id.clone();
        let ro_in = Arc::clone(&readonly_flag);
        let q_in = Arc::clone(&queue);
        let n_in = Arc::clone(&notify);
        let sess_in = session.clone();

        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                match frame.kind {
                    FrameKind::Data => {
                        let len = frame.payload.len() as u32;
                        if !ro_in.load(Ordering::Acquire) {
                            // Update human activity & draft state
                            {
                                let mut map = svc.terminals.lock().unwrap();
                                if let Some(t) = map.get_mut(&tid) {
                                    t.last_human_input = Some(Instant::now());
                                    if frame
                                        .payload
                                        .iter()
                                        .any(|&b| b == b'\r' || b == b'\n' || b == 0x03)
                                    {
                                        t.has_uncommitted_draft = false;
                                    } else if !frame.payload.is_empty() {
                                        t.has_uncommitted_draft = true;
                                    }
                                }
                            }
                            let _ = svc.holder.write_input(tid.clone(), frame.payload).await;
                        }
                        sess_in.send_credit(ch, len);
                    }
                    FrameKind::AutomaticInput => {
                        // kind = 6: write to PTY WITHOUT resetting human quiet timer or draft lock!
                        let len = frame.payload.len() as u32;
                        if !ro_in.load(Ordering::Acquire) {
                            let _ = svc.holder.write_input(tid.clone(), frame.payload).await;
                        }
                        sess_in.send_credit(ch, len);
                    }
                    FrameKind::Resize => {
                        if !ro_in.load(Ordering::Acquire) {
                            if let Ok((cols, rows)) = frame.parse_resize() {
                                {
                                    let mut map = svc.terminals.lock().unwrap();
                                    if let Some(t) = map.get_mut(&tid) {
                                        t.vt.resize(cols, rows);
                                        t.record.cols = cols;
                                        t.record.rows = rows;
                                    }
                                }
                                let _ = svc.holder.resize(tid.clone(), cols, rows).await;
                            }
                        }
                    }
                    FrameKind::Facts => {
                        if let Ok(facts) = frame.parse_facts() {
                            if facts.readonly.unwrap_or(false) {
                                ro_in.store(true, Ordering::Release);
                            }
                        }
                    }
                    FrameKind::Focus => {}
                    FrameKind::Close => break,
                    _ => {}
                }
            }
            q_in.lock().unwrap().closed = true;
            n_in.notify_waiters();
            let mut map = svc.terminals.lock().unwrap();
            if let Some(t) = map.get_mut(&tid) {
                t.observers.retain(|o| o.id != obs_id);
            }
        });

        Ok(TerminalAttachResult { channel: ch })
    }
}

fn encode_named_key(key: &str) -> Result<Vec<u8>, RpcError> {
    let bytes: &[u8] = match key {
        "Enter" | "Return" => b"\r",
        "Tab" => b"\t",
        "Escape" | "Esc" => b"\x1b",
        "Backspace" => b"\x7f",
        "Space" => b" ",
        "Up" => b"\x1b[A",
        "Down" => b"\x1b[B",
        "Right" => b"\x1b[C",
        "Left" => b"\x1b[D",
        "Home" => b"\x1b[H",
        "End" => b"\x1b[F",
        "Ctrl+C" | "C-c" => b"\x03",
        "Ctrl+D" | "C-d" => b"\x04",
        "Ctrl+Z" | "C-z" => b"\x1a",
        "Ctrl+L" | "C-l" => b"\x0c",
        other if other.len() == 1 => other.as_bytes(),
        other => {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("unsupported key name `{other}`"),
            ));
        }
    };
    Ok(bytes.to_vec())
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
