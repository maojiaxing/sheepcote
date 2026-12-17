//! Worker-side `terminal` namespace service backed by `HolderClient` + Single VT Actor (`libghostty-vt`).
//!
//! Features:
//! - Dedicated `sheepcote-vt` OS thread hosting `!Send` `libghostty_vt::Terminal` & `KeyEncoder`
//! - Zero-race `terminal.attach` watermark protocol (`PendingSnapshot` -> `Streaming` via `applied_offset`)
//! - Dual-tier `VT Formatter` snapshots (`FirstPaint` with budget downgrade + `ViewportOnly` slow-observer reset)
//! - Active Viewer multi-observer arbitration with `FrameKind::Resize` broadcast (`ResizeNotifications`)
//! - Headless `WRITE_PTY` auto-reply with active-viewer suppression & `reconcile` replay suppression
//! - `FrameKind::Focus` (`?1004h`-gated) & `FrameKind::Facts` (cell pixels, fg/bg colors, readonly)
//! - `terminal.attach` initial `(cols, rows)` single-step resize (eliminates double-redraw flicker)
//! - Exited terminal `1 MiB` plain-text freeze + immediate C-memory drop + `64 entries / 24h` LRU eviction
//! - `terminal.wait(OutputContains)` `50 ms` throttling + incremental tail window matching
//! - Human-vs-Agent conflict avoidance (`3s` quiet window + draft lock; `RespectHuman` / `NoDraftWait` / `Force`)
//! - `OSC 7501 blocked` protection & `StreamGap` `CAN (0x18)` reset + `holder.trigger_redraw()`

use crate::holder::{HolderClient, HolderClientEvent};
use crate::security::WorkerLocalSandbox;
use crate::services::filesystem::FilesystemService;
use crate::session::SessionHandle;
use crate::vt::{slice_text_last_lines, SnapshotMode, VtActorHandle, VtError};
use bytes::Bytes;
use sheepcote_core::ports::CallContext;
use sheepcote_proto::frame::{ClosePayload, FocusState, Frame, FrameKind};
use sheepcote_proto::methods::{
    ConflictMode, FeatureFlag, TerminalAttachParams, TerminalAttachResult, TerminalGetParams,
    TerminalIdParams, TerminalKeysParams, TerminalKeysResult, TerminalLabelParams,
    TerminalListResult, TerminalOkResult, TerminalReadParams, TerminalReadResult, TerminalRecord,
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
/// Maximum plain-text suffix retained in memory after a terminal exits (`1 MiB`).
const FROZEN_EXIT_TEXT_MAX_BYTES: usize = 1024 * 1024;
/// Maximum number of exited terminal metadata entries kept in memory per worker.
const MAX_EXITED_TERMINALS: usize = 64;
/// Maximum retention time for exited terminal metadata entries (`24h`).
const EXITED_TERMINAL_TTL: Duration = Duration::from_secs(24 * 3600);
/// Minimum interval between incremental `MatchOutput` scans during `terminal.wait(OutputContains)`.
const WAIT_MATCH_THROTTLE: Duration = Duration::from_millis(50);

/// Callback allowing `TerminalService` to emit `WorkerEvent`s upstream to Cloud (`events.emit`).
pub type WorkerEventCallback = Arc<dyn Fn(WorkerEvent) + Send + Sync>;

enum ObserverDeliveryState {
    /// Registered while awaiting First Paint snapshot: buffer `(start_offset, end_offset, data)`
    /// so we can deduplicate against `SnapshotOutput.applied_offset` without dropping or duplicating bytes.
    PendingSnapshot {
        buffered: VecDeque<(u64, u64, Bytes)>,
        buffered_bytes: usize,
    },
    /// Normal live streaming state drained by the observer's outbound credit-paced pump.
    Streaming {
        chunks: VecDeque<Bytes>,
        queued_bytes: usize,
    },
}

struct ObserverQueue {
    state: ObserverDeliveryState,
    closed: bool,
}

struct AttachObserver {
    id: u64,
    session: SessionHandle,
    channel: u32,
    readonly: Arc<AtomicBool>,
    last_active_at: Instant,
    notify_resize: bool,
    queue: Arc<Mutex<ObserverQueue>>,
    notify: Arc<Notify>,
}

struct ManagedTerminalMeta {
    record: TerminalRecord,
    last_offset: u64,
    /// Historical offset boundary during `reconcile_existing_holder` ring replay.
    /// Any `Output` with `stream_offset < replay_until_offset` suppresses headless `WRITE_PTY`.
    replay_until_offset: u64,
    exited: bool,
    exited_at: Option<Instant>,
    frozen_exit_text: Option<String>,
    last_human_input: Option<Instant>,
    has_uncommitted_draft: bool,
    active_viewer_id: Option<u64>,
    cell_width_px: Option<u32>,
    cell_height_px: Option<u32>,
    observers: Vec<AttachObserver>,
    state_notify: Arc<Notify>,
    status: TerminalStatus,
    turn: u64,
}

impl ManagedTerminalMeta {
    fn promote_active_viewer(&mut self, obs_id: u64) {
        if let Some(obs) = self.observers.iter_mut().find(|o| o.id == obs_id) {
            if !obs.readonly.load(Ordering::Acquire) {
                obs.last_active_at = Instant::now();
                self.active_viewer_id = Some(obs_id);
            }
        }
    }

    fn reselect_active_viewer(&mut self) {
        self.active_viewer_id = self
            .observers
            .iter()
            .filter(|o| !o.readonly.load(Ordering::Acquire))
            .max_by_key(|o| o.last_active_at)
            .map(|o| o.id);
    }

    fn compute_pixel_dims(&self, cols: u16, rows: u16) -> (Option<u16>, Option<u16>) {
        match (self.cell_width_px, self.cell_height_px) {
            (Some(cw), Some(ch)) if cw > 0 && ch > 0 => {
                let pw = (u32::from(cols).saturating_mul(cw)).min(u32::from(u16::MAX)) as u16;
                let ph = (u32::from(rows).saturating_mul(ch)).min(u32::from(u16::MAX)) as u16;
                (Some(pw), Some(ph))
            }
            _ => (None, None),
        }
    }

    /// Pushes live output bytes into all observers and returns observer IDs whose `Streaming`
    /// queues exceeded `backlog_limit` and require a `ViewportOnly` snapshot reset.
    fn enqueue_output(
        &mut self,
        start_offset: u64,
        end_offset: u64,
        data: &Bytes,
        backlog_limit: usize,
    ) -> Vec<u64> {
        let mut stale_ids = Vec::new();
        let mut slow_ids = Vec::new();
        let pending_cap = backlog_limit.saturating_mul(2).max(64 * 1024);

        for obs in &self.observers {
            let mut q = obs.queue.lock().unwrap();
            if q.closed {
                stale_ids.push(obs.id);
                continue;
            }
            match &mut q.state {
                ObserverDeliveryState::PendingSnapshot {
                    buffered,
                    buffered_bytes,
                } => {
                    buffered.push_back((start_offset, end_offset, data.clone()));
                    *buffered_bytes = buffered_bytes.saturating_add(data.len());
                    while *buffered_bytes > pending_cap {
                        if let Some((_, _, dropped)) = buffered.pop_front() {
                            *buffered_bytes = buffered_bytes.saturating_sub(dropped.len());
                        } else {
                            break;
                        }
                    }
                }
                ObserverDeliveryState::Streaming {
                    chunks,
                    queued_bytes,
                } => {
                    if queued_bytes.saturating_add(data.len()) > backlog_limit {
                        slow_ids.push(obs.id);
                    } else {
                        *queued_bytes = queued_bytes.saturating_add(data.len());
                        chunks.push_back(data.clone());
                        obs.notify.notify_one();
                    }
                }
            }
        }
        if !stale_ids.is_empty() {
            let active_dropped = self
                .active_viewer_id
                .is_some_and(|aid| stale_ids.contains(&aid));
            self.observers.retain(|o| !stale_ids.contains(&o.id));
            if active_dropped {
                self.reselect_active_viewer();
            }
        }
        slow_ids
    }
}

/// Worker-side `terminal` service managing local PTYs via `HolderClient` + Single VT Actor.
#[derive(Clone)]
pub struct TerminalService {
    machine_id: String,
    holder: HolderClient,
    vt: VtActorHandle,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    filesystem: FilesystemService,
    terminals: Arc<Mutex<HashMap<String, ManagedTerminalMeta>>>,
    draft_idle_timeout_s: Arc<AtomicU64>,
    vt_scrollback_bytes: Arc<AtomicUsize>,
    vt_kitty_image_storage_bytes: Arc<AtomicUsize>,
    attach_backlog_limit: Arc<AtomicUsize>,
    max_terminals: Arc<AtomicUsize>,
    next_observer_id: Arc<AtomicU64>,
    event_cb: Arc<RwLock<Option<WorkerEventCallback>>>,
    stream_gap_count: Arc<AtomicU64>,
    observer_redraw_count: Arc<AtomicU64>,
    holder_task: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    pty_reply_task: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    foreground_task: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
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
        vt_scrollback_bytes: usize,
        vt_kitty_image_storage_bytes: usize,
        attach_backlog_limit: usize,
        max_terminals: usize,
    ) -> Self {
        let (vt, mut pty_reply_rx) = VtActorHandle::spawn();
        let svc = Self {
            machine_id,
            holder,
            vt,
            sandbox,
            filesystem,
            terminals: Arc::new(Mutex::new(HashMap::new())),
            draft_idle_timeout_s: Arc::new(AtomicU64::new(draft_idle_timeout_s)),
            vt_scrollback_bytes: Arc::new(AtomicUsize::new(vt_scrollback_bytes)),
            vt_kitty_image_storage_bytes: Arc::new(AtomicUsize::new(vt_kitty_image_storage_bytes)),
            attach_backlog_limit: Arc::new(AtomicUsize::new(attach_backlog_limit)),
            max_terminals: Arc::new(AtomicUsize::new(max_terminals)),
            next_observer_id: Arc::new(AtomicU64::new(1)),
            event_cb: Arc::new(RwLock::new(None)),
            stream_gap_count: Arc::new(AtomicU64::new(0)),
            observer_redraw_count: Arc::new(AtomicU64::new(0)),
            holder_task: Arc::new(Mutex::new(None)),
            pty_reply_task: Arc::new(Mutex::new(None)),
            foreground_task: Arc::new(Mutex::new(None)),
        };

        // Background headless WRITE_PTY auto-reply pump:
        // Only forwards replies to holder when NO non-readonly active viewer is attached AND
        // we are past any reconcile historical replay boundary. Never updates human activity timers.
        let svc_pty = svc.clone();
        let pty_jh = tokio::spawn(async move {
            while let Some(ev) = pty_reply_rx.recv().await {
                let allow = {
                    let map = svc_pty.terminals.lock().unwrap();
                    map.get(&ev.terminal_id).is_some_and(|t| {
                        !t.exited
                            && t.active_viewer_id.is_none()
                            && t.last_offset >= t.replay_until_offset
                    })
                };
                if allow {
                    let _ = svc_pty.holder.write_input(ev.terminal_id, ev.data).await;
                }
            }
        });
        *svc.pty_reply_task.lock().unwrap() = Some(pty_jh.abort_handle());

        // Background task consuming Output / StreamGap / Exited events from `sheepcote-holder`
        let svc_c = svc.clone();
        let jh = tokio::spawn(async move {
            while let Some(ev) = holder_events.recv().await {
                svc_c.handle_holder_event(ev).await;
            }
        });
        *svc.holder_task.lock().unwrap() = Some(jh.abort_handle());

        // Background foreground-process watcher (~500ms): tracks live PTY foreground PID/cwd
        // changes so `herdr-app` and other clients follow `cd` and active programs.
        let svc_fg = svc.clone();
        let fg_jh = tokio::spawn(async move {
            let poll_ms = std::env::var("SHEEPCOTE_FOREGROUND_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|v| v.clamp(50, 5000))
                .unwrap_or(500);
            let mut ticker = tokio::time::interval(Duration::from_millis(poll_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                svc_fg.poll_foreground_once().await;
            }
        });
        *svc.foreground_task.lock().unwrap() = Some(fg_jh.abort_handle());

        svc
    }

    /// Stops background holder/PTY-reply tasks, disconnects `holder` without killing surviving
    /// PTYs, closes all attach observer queues, and deterministically joins the `sheepcote-vt` thread.
    pub fn shutdown(&self) {
        if let Some(h) = self.holder_task.lock().unwrap().take() {
            h.abort();
        }
        if let Some(h) = self.pty_reply_task.lock().unwrap().take() {
            h.abort();
        }
        if let Some(h) = self.foreground_task.lock().unwrap().take() {
            h.abort();
        }
        self.holder.disconnect();
        {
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
        self.vt.shutdown();
    }

    pub fn set_event_callback(&self, cb: WorkerEventCallback) {
        *self.event_cb.write().unwrap() = Some(cb);
    }

    pub fn update_config(
        &self,
        draft_idle_timeout_s: u64,
        vt_scrollback_bytes: usize,
        vt_kitty_image_storage_bytes: usize,
        attach_backlog_limit: usize,
        max_terminals: usize,
    ) {
        self.draft_idle_timeout_s
            .store(draft_idle_timeout_s, Ordering::Relaxed);
        self.vt_scrollback_bytes
            .store(vt_scrollback_bytes, Ordering::Relaxed);
        self.vt_kitty_image_storage_bytes
            .store(vt_kitty_image_storage_bytes, Ordering::Relaxed);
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

    /// Exposes the VT actor session count for observability and lifecycle verification.
    pub async fn vt_session_count(&self) -> usize {
        self.vt.session_count().await.unwrap_or(0)
    }

    /// Returns total terminal entries currently retained in metadata (active + exited).
    pub fn retained_terminal_count(&self) -> usize {
        self.terminals.lock().unwrap().len()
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

    /// Reconnects to an already-running Holder on Worker startup/restart and
    /// re-attaches all surviving PTYs from offset 0 while suppressing headless `WRITE_PTY`
    /// replies until `info.current_offset` is reached.
    ///
    /// Returns `(recovered_count, status_label)` distinguishing `"none"`, `"no_terminals"`,
    /// `"recovered"`, and `"recovery_failed"` (§5.1).
    pub async fn reconcile_existing_holder_status(&self) -> (usize, String) {
        let Ok(true) = self.holder.try_reconnect_existing().await else {
            return (0, "none".to_string());
        };
        let Ok(active) = self.holder.list_active().await else {
            return (0, "recovery_failed".to_string());
        };
        let live_total = active.iter().filter(|info| !info.exited).count();
        if live_total == 0 {
            return (0, "no_terminals".to_string());
        }
        let scrollback = self.vt_scrollback_bytes.load(Ordering::Relaxed);
        let kitty_limit = self.vt_kitty_image_storage_bytes.load(Ordering::Relaxed);
        let mut recovered = 0usize;
        let mut failed = false;

        for info in active {
            if info.exited {
                continue;
            }
            let already_tracked = self
                .terminals
                .lock()
                .unwrap()
                .contains_key(&info.terminal_id);
            if !already_tracked {
                if self
                    .vt
                    .create(
                        info.terminal_id.clone(),
                        info.cols,
                        info.rows,
                        scrollback,
                        kitty_limit,
                    )
                    .await
                    .is_err()
                {
                    failed = true;
                    continue;
                }
                let mut map = self.terminals.lock().unwrap();
                map.entry(info.terminal_id.clone())
                    .or_insert_with(|| ManagedTerminalMeta {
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
                            foreground: info
                                .foreground_pid
                                .or((info.pid > 0).then_some(info.pid))
                                .and_then(crate::foreground::inspect_foreground),
                            labels: BTreeMap::new(),
                            created_at_ms: now_unix_ms(),
                        },
                        last_offset: 0,
                        replay_until_offset: info.current_offset,
                        exited: false,
                        exited_at: None,
                        frozen_exit_text: None,
                        last_human_input: None,
                        has_uncommitted_draft: false,
                        active_viewer_id: None,
                        cell_width_px: None,
                        cell_height_px: None,
                        observers: Vec::new(),
                        state_notify: Arc::new(Notify::new()),
                        status: TerminalStatus::Idle,
                        turn: 0,
                    });
            }
            if self
                .holder
                .attach_from_offset(info.terminal_id, 0)
                .await
                .is_ok()
            {
                recovered += 1;
            } else {
                failed = true;
            }
        }
        let label = if failed && recovered < live_total {
            "recovery_failed".to_string()
        } else {
            "recovered".to_string()
        };
        (recovered, label)
    }

    pub async fn reconcile_existing_holder(&self) -> usize {
        self.reconcile_existing_holder_status().await.0
    }

    fn emit_worker_event(&self, ev: WorkerEvent) {
        if let Some(ref cb) = *self.event_cb.read().unwrap() {
            cb(ev);
        }
    }

    async fn poll_foreground_once(&self) {
        if !self.holder.is_connected() {
            return;
        }
        let has_live = {
            let map = self.terminals.lock().unwrap();
            map.values().any(|t| !t.exited)
        };
        if !has_live {
            return;
        }
        let Ok(active) = self.holder.list_active().await else {
            return;
        };
        let targets: Vec<(String, u32)> = active
            .into_iter()
            .filter(|info| !info.exited)
            .filter_map(|info| {
                let fg_pid = info.foreground_pid.or((info.pid > 0).then_some(info.pid))?;
                Some((info.terminal_id, fg_pid))
            })
            .collect();
        if targets.is_empty() {
            return;
        }

        let inspected = tokio::task::spawn_blocking(move || {
            targets
                .into_iter()
                .map(|(tid, pid)| (tid, crate::foreground::inspect_foreground(pid)))
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();

        let mut changed = Vec::new();
        {
            let mut map = self.terminals.lock().unwrap();
            for (tid, fg) in inspected {
                let Some(t) = map.get_mut(&tid) else {
                    continue;
                };
                if t.exited {
                    continue;
                }
                if t.record.foreground != fg {
                    t.record.foreground = fg.clone();
                    changed.push((tid, fg));
                }
            }
        }
        for (terminal_id, foreground) in changed {
            self.emit_worker_event(WorkerEvent::TerminalForegroundChanged {
                terminal_id,
                foreground,
            });
        }
    }

    async fn apply_resize_and_broadcast(
        &self,
        terminal_id: &str,
        cols: u16,
        rows: u16,
        cell_px: Option<(Option<u32>, Option<u32>)>,
        source_obs_id: Option<u64>,
    ) {
        let c = cols.max(2);
        let r = rows.max(1);
        let prep = {
            let mut map = self.terminals.lock().unwrap();
            let Some(t) = map.get_mut(terminal_id) else {
                return;
            };
            if t.exited {
                return;
            }
            let dims_changed = t.record.cols != c || t.record.rows != r;
            let mut px_changed = false;
            if let Some((cw, ch)) = cell_px {
                if let Some(w) = cw {
                    if t.cell_width_px != Some(w) {
                        t.cell_width_px = Some(w);
                        px_changed = true;
                    }
                }
                if let Some(h) = ch {
                    if t.cell_height_px != Some(h) {
                        t.cell_height_px = Some(h);
                        px_changed = true;
                    }
                }
            }
            if !dims_changed && !px_changed {
                return;
            }
            t.record.cols = c;
            t.record.rows = r;
            let (pw, ph) = t.compute_pixel_dims(c, r);
            let cw_opt = t.cell_width_px;
            let ch_opt = t.cell_height_px;
            let broadcast_targets: Vec<(SessionHandle, u32)> = if dims_changed {
                t.observers
                    .iter()
                    .filter(|o| o.notify_resize && Some(o.id) != source_obs_id)
                    .map(|o| (o.session.clone(), o.channel))
                    .collect()
            } else {
                Vec::new()
            };
            (cw_opt, ch_opt, pw, ph, broadcast_targets)
        };

        let (cw_opt, ch_opt, pw, ph, broadcast_targets) = prep;
        let _ = self
            .vt
            .resize(terminal_id.to_string(), c, r, cw_opt, ch_opt)
            .await;
        let _ = self
            .holder
            .resize(terminal_id.to_string(), c, r, pw, ph)
            .await;
        for (sess, ch) in broadcast_targets {
            sess.send_frame(Frame::resize(ch, c, r));
        }
    }

    async fn handle_holder_event(&self, ev: HolderClientEvent) {
        match ev {
            HolderClientEvent::Output {
                terminal_id,
                stream_offset,
                data,
            } => {
                let end_offset = stream_offset.saturating_add(data.len() as u64);
                let suppress_pty_write = {
                    let map = self.terminals.lock().unwrap();
                    let Some(t) = map.get(&terminal_id) else {
                        return;
                    };
                    if t.exited {
                        return;
                    }
                    stream_offset < t.replay_until_offset
                };

                let Ok(outcome) = self
                    .vt
                    .advance(
                        terminal_id.clone(),
                        end_offset,
                        data.clone(),
                        suppress_pty_write,
                    )
                    .await
                else {
                    return;
                };

                let backlog_limit = self.attach_backlog_limit.load(Ordering::Relaxed);
                let slow_ids = {
                    let mut map = self.terminals.lock().unwrap();
                    let Some(t) = map.get_mut(&terminal_id) else {
                        return;
                    };
                    t.last_offset = end_offset;
                    if t.replay_until_offset > 0 && t.last_offset >= t.replay_until_offset {
                        t.replay_until_offset = 0;
                    }
                    if let Some((st, turn)) = outcome.status_changed {
                        t.status = st;
                        t.turn = turn;
                        t.record.status = st;
                        t.record.turn = turn;
                    }
                    let slow = t.enqueue_output(stream_offset, end_offset, &data, backlog_limit);
                    t.state_notify.notify_waiters();
                    slow
                };

                if !slow_ids.is_empty() {
                    if let Ok(snap) = self
                        .vt
                        .snapshot(terminal_id.clone(), SnapshotMode::ViewportOnly)
                        .await
                    {
                        let mut redraws = 0u64;
                        {
                            let mut map = self.terminals.lock().unwrap();
                            if let Some(t) = map.get_mut(&terminal_id) {
                                for obs in &t.observers {
                                    if !slow_ids.contains(&obs.id) {
                                        continue;
                                    }
                                    let mut q = obs.queue.lock().unwrap();
                                    if q.closed {
                                        continue;
                                    }
                                    if let ObserverDeliveryState::Streaming {
                                        chunks,
                                        queued_bytes,
                                    } = &mut q.state
                                    {
                                        chunks.clear();
                                        *queued_bytes = snap.bytes.len();
                                        chunks.push_back(snap.bytes.clone());
                                        obs.notify.notify_one();
                                        redraws += 1;
                                    }
                                }
                            }
                        }
                        if redraws > 0 {
                            self.observer_redraw_count
                                .fetch_add(redraws, Ordering::Relaxed);
                        }
                    }
                }

                if let Some((status, turn)) = outcome.status_changed {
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
                let _ = self.vt.stream_gap(terminal_id.clone(), new_offset).await;
                let backlog_limit = self.attach_backlog_limit.load(Ordering::Relaxed);
                {
                    let mut map = self.terminals.lock().unwrap();
                    if let Some(t) = map.get_mut(&terminal_id) {
                        t.last_offset = new_offset;
                        if t.replay_until_offset > 0 && new_offset >= t.replay_until_offset {
                            t.replay_until_offset = 0;
                        }
                        // Inject CAN (0x18) to observers before redraw frames arrive
                        let _ = t.enqueue_output(
                            new_offset,
                            new_offset,
                            &Bytes::from_static(&[0x18]),
                            backlog_limit,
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
                self.freeze_and_mark_exited(&terminal_id).await;
                let _ = self.holder.kill(terminal_id.clone()).await;
                self.filesystem.cleanup_terminal_staging(&terminal_id);
                self.emit_worker_event(WorkerEvent::TerminalExited {
                    terminal_id,
                    exit_code,
                    signal,
                });
            }
            HolderClientEvent::Disconnected => {
                let active_ids: Vec<String> = {
                    let map = self.terminals.lock().unwrap();
                    map.iter()
                        .filter(|(_, t)| !t.exited)
                        .map(|(tid, _)| tid.clone())
                        .collect()
                };
                for tid in active_ids {
                    self.freeze_and_mark_exited(&tid).await;
                    self.emit_worker_event(WorkerEvent::TerminalExited {
                        terminal_id: tid,
                        exit_code: None,
                        signal: Some("HOLDER_DISCONNECTED".into()),
                    });
                }
            }
        }
    }

    async fn freeze_and_mark_exited(&self, terminal_id: &str) {
        let frozen = self
            .vt
            .read_text(
                terminal_id.to_string(),
                None,
                Some(FROZEN_EXIT_TEXT_MAX_BYTES),
            )
            .await
            .unwrap_or_default();
        self.vt.remove(terminal_id.to_string());

        let mut map = self.terminals.lock().unwrap();
        if let Some(t) = map.get_mut(terminal_id) {
            if !t.exited {
                t.exited = true;
                t.exited_at = Some(Instant::now());
                t.frozen_exit_text = Some(frozen);
                t.active_viewer_id = None;
                t.record.foreground = None;
                for obs in &t.observers {
                    obs.queue.lock().unwrap().closed = true;
                    obs.notify.notify_waiters();
                }
                t.observers.clear();
                t.state_notify.notify_waiters();
            }
        }
        prune_exited_terminals(&mut map);
    }

    pub async fn run(
        &self,
        owner_principal_id: &str,
        params: TerminalRunParams,
    ) -> Result<TerminalRecord, RpcError> {
        let max_terms = self.max_terminals.load(Ordering::Relaxed);
        {
            let mut map = self.terminals.lock().unwrap();
            prune_exited_terminals(&mut map);
            let active_count = map.values().filter(|t| !t.exited).count();
            if active_count >= max_terms {
                return Err(RpcError::from_kind(
                    ErrorKind::QuotaExceeded,
                    format!("node max_terminals ({max_terms}) reached"),
                ));
            }
        }

        let (resolved_cwd, env, strip_prefixes) = {
            let sb = self.sandbox.read().unwrap();
            sb.validate_exec(&params.argv)?;
            let cwd = match params.cwd.as_deref() {
                Some(c) => Some(sb.validate_path(c, false)?.to_string_lossy().to_string()),
                None => sb.default_cwd().map(|p| p.to_string_lossy().to_string()),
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
        let scrollback = self.vt_scrollback_bytes.load(Ordering::Relaxed);
        let kitty_limit = self.vt_kitty_image_storage_bytes.load(Ordering::Relaxed);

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
            foreground: None,
            labels: params.labels.unwrap_or_default(),
            created_at_ms: now_unix_ms(),
        };

        // Create VT session and insert metadata BEFORE spawning PTY so earliest output is never missed!
        self.vt
            .create(terminal_id.clone(), cols, rows, scrollback, kitty_limit)
            .await
            .map_err(|e| {
                RpcError::from_kind(ErrorKind::Internal, format!("vt init failed: {e}"))
            })?;

        {
            let mut map = self.terminals.lock().unwrap();
            map.insert(
                terminal_id.clone(),
                ManagedTerminalMeta {
                    record: record.clone(),
                    last_offset: 0,
                    replay_until_offset: 0,
                    exited: false,
                    exited_at: None,
                    frozen_exit_text: None,
                    last_human_input: None,
                    has_uncommitted_draft: false,
                    active_viewer_id: None,
                    cell_width_px: None,
                    cell_height_px: None,
                    observers: Vec::new(),
                    state_notify: Arc::new(Notify::new()),
                    status: TerminalStatus::Idle,
                    turn: 0,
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
                self.vt.remove(terminal_id);
                return Err(RpcError::from_kind(
                    ErrorKind::Unavailable,
                    format!("holder spawn failed: {e}"),
                ));
            }
        };

        let initial_fg = (pid > 0)
            .then(|| crate::foreground::inspect_foreground(pid))
            .flatten();
        let mut map = self.terminals.lock().unwrap();
        if let Some(t) = map.get_mut(&terminal_id) {
            t.record.pid = Some(pid);
            t.record.foreground = initial_fg;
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

    pub async fn read(&self, params: TerminalReadParams) -> Result<TerminalReadResult, RpcError> {
        let meta = {
            let map = self.terminals.lock().unwrap();
            let t = map.get(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            (t.exited, t.status, t.turn, t.frozen_exit_text.clone())
        };

        let (exited, status, turn, frozen_text) = meta;
        if exited {
            let raw = frozen_text.as_deref().unwrap_or("");
            return Ok(TerminalReadResult {
                text: slice_text_last_lines(raw, params.last_lines),
                status,
                turn,
            });
        }

        match self
            .vt
            .read_text(params.terminal_id.clone(), params.last_lines, None)
            .await
        {
            Ok(text) => Ok(TerminalReadResult { text, status, turn }),
            Err(VtError::NotFound(_)) => {
                // Terminal raced into exited state between metadata read and VT Actor command
                let map = self.terminals.lock().unwrap();
                if let Some(t) = map.get(&params.terminal_id) {
                    let raw = t.frozen_exit_text.as_deref().unwrap_or("");
                    Ok(TerminalReadResult {
                        text: slice_text_last_lines(raw, params.last_lines),
                        status: t.status,
                        turn: t.turn,
                    })
                } else {
                    Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("terminal `{}` not found", params.terminal_id),
                    ))
                }
            }
            Err(e) => Err(RpcError::from_kind(ErrorKind::Internal, e.to_string())),
        }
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
            if t.status == TerminalStatus::Blocked && mode != ConflictMode::Force {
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
        {
            let map = self.terminals.lock().unwrap();
            let Some(t) = map.get(&params.terminal_id) else {
                return Err(RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                ));
            };
            if t.exited {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("terminal `{}` has exited", params.terminal_id),
                ));
            }
        }

        let bytes = self
            .vt
            .encode_keys(params.terminal_id.clone(), params.keys)
            .await
            .map_err(|e| match e {
                VtError::InvalidKey(_) => {
                    RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())
                }
                VtError::NotFound(_) => RpcError::from_kind(ErrorKind::NotFound, e.to_string()),
                other => RpcError::from_kind(ErrorKind::Internal, other.to_string()),
            })?;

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
        let removed = self.terminals.lock().unwrap().remove(&params.terminal_id);
        let Some(mt) = removed else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("terminal `{}` not found", params.terminal_id),
            ));
        };
        for obs in &mt.observers {
            obs.queue.lock().unwrap().closed = true;
            obs.notify.notify_waiters();
        }
        mt.state_notify.notify_waiters();
        self.vt.remove(params.terminal_id.clone());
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

    pub async fn report_status(
        &self,
        params: TerminalReportStatusParams,
    ) -> Result<TerminalOkResult, RpcError> {
        let exited = {
            let map = self.terminals.lock().unwrap();
            let t = map.get(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            t.exited
        };

        let changed = if exited {
            let mut map = self.terminals.lock().unwrap();
            let Some(t) = map.get_mut(&params.terminal_id) else {
                return Err(RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                ));
            };
            if t.status == params.status {
                None
            } else {
                if t.status == TerminalStatus::Working && params.status != TerminalStatus::Working {
                    t.turn = t.turn.saturating_add(1);
                }
                t.status = params.status;
                t.record.status = t.status;
                t.record.turn = t.turn;
                t.state_notify.notify_waiters();
                Some((t.status, t.turn))
            }
        } else {
            let ch = self
                .vt
                .apply_status(params.terminal_id.clone(), params.status)
                .await
                .map_err(|e| RpcError::from_kind(ErrorKind::NotFound, e.to_string()))?;
            if let Some((st, turn)) = ch {
                let mut map = self.terminals.lock().unwrap();
                if let Some(t) = map.get_mut(&params.terminal_id) {
                    t.status = st;
                    t.turn = turn;
                    t.record.status = st;
                    t.record.turn = turn;
                    t.state_notify.notify_waiters();
                }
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

        let mut last_match_check: Option<Instant> = None;

        loop {
            let notified = notify.notified();
            let snap = {
                let map = self.terminals.lock().unwrap();
                let Some(t) = map.get(&params.terminal_id) else {
                    return Ok(TerminalWaitResult {
                        matched: matches!(params.until, WaitPredicate::Exited),
                        status: TerminalStatus::Idle,
                        turn: 0,
                        timed_out: false,
                    });
                };
                (
                    t.exited,
                    t.status,
                    t.turn,
                    if t.exited {
                        t.frozen_exit_text.clone()
                    } else {
                        None
                    },
                )
            };

            let (exited, status, turn, frozen_text) = snap;
            let now = Instant::now();
            let at_deadline = now >= deadline;

            let matched = match &params.until {
                WaitPredicate::StatusIn(list) => list.contains(&status),
                WaitPredicate::TurnGt(n) => turn > *n,
                WaitPredicate::Exited => exited,
                WaitPredicate::OutputContains(substr) => {
                    if exited {
                        frozen_text
                            .as_deref()
                            .unwrap_or("")
                            .contains(substr.as_str())
                    } else {
                        let first_check = last_match_check.is_none();
                        let due = first_check
                            || at_deadline
                            || last_match_check.is_some_and(|prev| {
                                now.saturating_duration_since(prev) >= WAIT_MATCH_THROTTLE
                            });
                        if due {
                            last_match_check = Some(now);
                            let force_full = first_check || at_deadline;
                            match self
                                .vt
                                .match_output(
                                    params.terminal_id.clone(),
                                    substr.clone(),
                                    force_full,
                                )
                                .await
                            {
                                Ok(found) => found,
                                Err(VtError::NotFound(_)) => {
                                    // Terminal exited concurrently; check frozen text
                                    let map = self.terminals.lock().unwrap();
                                    map.get(&params.terminal_id)
                                        .and_then(|t| t.frozen_exit_text.as_deref())
                                        .is_some_and(|txt| txt.contains(substr.as_str()))
                                }
                                Err(_) => false,
                            }
                        } else {
                            false
                        }
                    }
                }
            };

            if matched {
                return Ok(TerminalWaitResult {
                    matched: true,
                    status,
                    turn,
                    timed_out: false,
                });
            }
            if at_deadline {
                return Ok(TerminalWaitResult {
                    matched: false,
                    status,
                    turn,
                    timed_out: true,
                });
            }

            let mut wait_dur = deadline.saturating_duration_since(Instant::now());
            if matches!(params.until, WaitPredicate::OutputContains(_)) {
                if let Some(prev) = last_match_check {
                    let next_due = prev + WAIT_MATCH_THROTTLE;
                    let until_throttle = next_due.saturating_duration_since(Instant::now());
                    if until_throttle > Duration::ZERO && until_throttle < wait_dur {
                        // Wake up when throttle expires even if no further output arrives
                        wait_dur = until_throttle;
                    }
                }
            }
            let _ = tokio::time::timeout(wait_dur, notified).await;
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
        let notify_resize = session.has_feature(&FeatureFlag::ResizeNotifications);
        let queue = Arc::new(Mutex::new(ObserverQueue {
            state: ObserverDeliveryState::PendingSnapshot {
                buffered: VecDeque::new(),
                buffered_bytes: 0,
            },
            closed: false,
        }));
        let notify = Arc::new(Notify::new());

        let ch = session.alloc_channel();

        // Step 1: Under short lock, validate terminal, promote active viewer, and register
        // observer in PendingSnapshot state so any concurrent Output chunks are watermark-buffered.
        let initial_resize = {
            let mut map = self.terminals.lock().unwrap();
            let t = map.get_mut(&params.terminal_id).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("terminal `{}` not found", params.terminal_id),
                )
            })?;
            if t.exited {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("terminal `{}` has exited", params.terminal_id),
                ));
            }
            t.observers.push(AttachObserver {
                id: obs_id,
                session: session.clone(),
                channel: ch,
                readonly: Arc::clone(&readonly_flag),
                last_active_at: Instant::now(),
                notify_resize,
                queue: Arc::clone(&queue),
                notify: Arc::clone(&notify),
            });
            if !initial_readonly {
                t.promote_active_viewer(obs_id);
            }
            if !initial_readonly {
                match (params.cols, params.rows) {
                    (Some(c), Some(r)) if c > 0 && r > 0 => {
                        let nc = c.max(2);
                        let nr = r.max(1);
                        if nc != t.record.cols || nr != t.record.rows {
                            Some((nc, nr))
                        } else {
                            None
                        }
                    }
                    _ => None,
                }
            } else {
                None
            }
        };

        // Step 2: Apply initial (cols, rows) resize BEFORE taking First Paint snapshot to eliminate
        // the "old-size snapshot + synthetic resize double-redraw" flicker.
        if let Some((c, r)) = initial_resize {
            self.apply_resize_and_broadcast(&params.terminal_id, c, r, None, Some(obs_id))
                .await;
        }

        // Step 3: Request First Paint snapshot asynchronously from VT Actor (lock NOT held).
        let budget = (self.attach_backlog_limit.load(Ordering::Relaxed) / 2).max(64 * 1024);
        let snap = match self
            .vt
            .snapshot(
                params.terminal_id.clone(),
                SnapshotMode::FirstPaint {
                    budget_bytes: budget,
                },
            )
            .await
        {
            Ok(s) => s,
            Err(e) => {
                // Clean up observer on failure (e.g. terminal exited during attach)
                let mut map = self.terminals.lock().unwrap();
                if let Some(t) = map.get_mut(&params.terminal_id) {
                    t.observers.retain(|o| o.id != obs_id);
                    if t.active_viewer_id == Some(obs_id) {
                        t.reselect_active_viewer();
                    }
                }
                session.scheduler().remove_channel(ch);
                return Err(RpcError::from_kind(ErrorKind::Conflict, e.to_string()));
            }
        };

        // Step 4: Atomically transition PendingSnapshot -> Streaming with exact applied_offset watermark dedup.
        {
            let mut q = queue.lock().unwrap();
            let prev_state = std::mem::replace(
                &mut q.state,
                ObserverDeliveryState::Streaming {
                    chunks: VecDeque::new(),
                    queued_bytes: 0,
                },
            );
            let mut chunks = VecDeque::new();
            let mut queued_bytes = snap.bytes.len();
            chunks.push_back(snap.bytes);

            if let ObserverDeliveryState::PendingSnapshot { buffered, .. } = prev_state {
                for (start, end, chunk) in buffered {
                    if end <= snap.applied_offset {
                        // Entire chunk already reflected in the VT snapshot.
                        continue;
                    } else if start < snap.applied_offset && snap.applied_offset < end {
                        // Partial overlap across watermark: slice strictly post-watermark suffix.
                        let skip = (snap.applied_offset - start) as usize;
                        if skip < chunk.len() {
                            let tail = chunk.slice(skip..);
                            queued_bytes = queued_bytes.saturating_add(tail.len());
                            chunks.push_back(tail);
                        }
                    } else {
                        // Strictly after snapshot watermark.
                        queued_bytes = queued_bytes.saturating_add(chunk.len());
                        chunks.push_back(chunk);
                    }
                }
            }
            q.state = ObserverDeliveryState::Streaming {
                chunks,
                queued_bytes,
            };
            notify.notify_one();
        }

        let mut rx = session.register_channel(ch, 64);

        // Outbound pump: drain Streaming queue (First Paint -> seamless live tail) paced by credit
        let sess_out = session.clone();
        let q_out = Arc::clone(&queue);
        let n_out = Arc::clone(&notify);
        tokio::spawn(async move {
            loop {
                let notified = n_out.notified();
                let next_chunk = {
                    let mut q = q_out.lock().unwrap();
                    match &mut q.state {
                        ObserverDeliveryState::Streaming {
                            chunks,
                            queued_bytes,
                        } => {
                            if let Some(chunk) = chunks.pop_front() {
                                *queued_bytes = queued_bytes.saturating_sub(chunk.len());
                                Some(Ok(chunk))
                            } else if q.closed {
                                Some(Err(()))
                            } else {
                                None
                            }
                        }
                        ObserverDeliveryState::PendingSnapshot { .. } => {
                            if q.closed {
                                Some(Err(()))
                            } else {
                                None
                            }
                        }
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

        // Inbound pump: handle Data, AutomaticInput (kind=6), Resize, Focus, Facts, Close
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
                            {
                                let mut map = svc.terminals.lock().unwrap();
                                if let Some(t) = map.get_mut(&tid) {
                                    t.promote_active_viewer(obs_id);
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
                        // kind = 6: write to PTY WITHOUT resetting human quiet timer or draft lock
                        let len = frame.payload.len() as u32;
                        if !ro_in.load(Ordering::Acquire) {
                            let _ = svc.holder.write_input(tid.clone(), frame.payload).await;
                        }
                        sess_in.send_credit(ch, len);
                    }
                    FrameKind::Resize => {
                        if !ro_in.load(Ordering::Acquire) {
                            if let Ok((cols, rows)) = frame.parse_resize() {
                                let is_active = {
                                    let mut map = svc.terminals.lock().unwrap();
                                    if let Some(t) = map.get_mut(&tid) {
                                        t.promote_active_viewer(obs_id);
                                        t.active_viewer_id == Some(obs_id)
                                    } else {
                                        false
                                    }
                                };
                                if is_active {
                                    svc.apply_resize_and_broadcast(
                                        &tid,
                                        cols,
                                        rows,
                                        None,
                                        Some(obs_id),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    FrameKind::Focus => {
                        if let Ok(state) = frame.parse_focus() {
                            let should_forward = {
                                let mut map = svc.terminals.lock().unwrap();
                                if let Some(t) = map.get_mut(&tid) {
                                    match state {
                                        FocusState::Gained => {
                                            if !ro_in.load(Ordering::Acquire) {
                                                t.promote_active_viewer(obs_id);
                                                t.active_viewer_id == Some(obs_id)
                                            } else {
                                                false
                                            }
                                        }
                                        FocusState::Lost => t.active_viewer_id == Some(obs_id),
                                    }
                                } else {
                                    false
                                }
                            };
                            if should_forward {
                                let gained = state == FocusState::Gained;
                                if let Some(bytes) = svc.vt.encode_focus(tid.clone(), gained).await
                                {
                                    let _ = svc.holder.write_input(tid.clone(), bytes).await;
                                }
                            }
                        }
                    }
                    FrameKind::Facts => {
                        if let Ok(facts) = frame.parse_facts() {
                            if facts.readonly == Some(true) {
                                ro_in.store(true, Ordering::Release);
                                let mut map = svc.terminals.lock().unwrap();
                                if let Some(t) = map.get_mut(&tid) {
                                    if t.active_viewer_id == Some(obs_id) {
                                        t.reselect_active_viewer();
                                    }
                                }
                                continue;
                            }

                            let (cell_w, cell_h) = facts.resolved_cell_px();
                            let resize_req = {
                                let map = svc.terminals.lock().unwrap();
                                if let Some(t) = map.get(&tid) {
                                    if t.active_viewer_id == Some(obs_id) {
                                        let target_cols = facts.cols.unwrap_or(t.record.cols);
                                        let target_rows = facts.rows.unwrap_or(t.record.rows);
                                        Some((target_cols, target_rows, cell_w, cell_h))
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            };

                            if let Some((target_cols, target_rows, cw, ch)) = resize_req {
                                svc.vt.apply_facts(tid.clone(), facts);
                                if cw.is_some()
                                    || ch.is_some()
                                    || target_cols != 0 && target_rows != 0
                                {
                                    svc.apply_resize_and_broadcast(
                                        &tid,
                                        target_cols,
                                        target_rows,
                                        Some((cw, ch)),
                                        Some(obs_id),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    FrameKind::Close => break,
                    _ => {}
                }
            }

            q_in.lock().unwrap().closed = true;
            n_in.notify_waiters();
            let mut map = svc.terminals.lock().unwrap();
            if let Some(t) = map.get_mut(&tid) {
                t.observers.retain(|o| o.id != obs_id);
                if t.active_viewer_id == Some(obs_id) {
                    t.reselect_active_viewer();
                }
            }
        });

        Ok(TerminalAttachResult { channel: ch })
    }
}

fn prune_exited_terminals(map: &mut HashMap<String, ManagedTerminalMeta>) {
    let now = Instant::now();
    // 1. Evict entries older than 24h TTL
    map.retain(|_, t| {
        if !t.exited {
            return true;
        }
        t.exited_at
            .is_none_or(|ts| now.saturating_duration_since(ts) < EXITED_TERMINAL_TTL)
    });

    // 2. Evict oldest exited entries if count exceeds MAX_EXITED_TERMINALS (64)
    let mut exited: Vec<(String, Instant)> = map
        .iter()
        .filter(|(_, t)| t.exited)
        .map(|(id, t)| (id.clone(), t.exited_at.unwrap_or(now)))
        .collect();
    if exited.len() > MAX_EXITED_TERMINALS {
        exited.sort_by_key(|(_, ts)| *ts);
        let to_drop = exited.len() - MAX_EXITED_TERMINALS;
        for (id, _) in exited.into_iter().take(to_drop) {
            map.remove(&id);
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
