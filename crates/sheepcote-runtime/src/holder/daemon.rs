//! Reconnectable multiplexed `HolderProtocol` daemon inside `sheepcote-runtime::holder`.
//!
//! - Acquires non-inheritable exclusive `holder.lock` (`O_CLOEXEC`) and writes atomic `holder.json`
//! - Enforces `HolderFrame::Hello { protocol_version: 1 }` handshake
//! - Evicts previous Worker connection automatically when a new Worker reconnects
//! - Replays ring buffer from `AttachFromOffset` and emits explicit `StreamGap` on overflow
//! - One-shot 5-minute idle exit timer whenever live PTY count is zero (including startup),
//!   with atomic check against in-flight spawns and explicit `shutting_down` rejection on race
//! - Isolates command handling with `catch_unwind` so single-session errors never crash holder

use crate::holder::protocol::{
    HolderActiveTerminal, HolderCodec, HolderErrorPayload, HolderFrame, HOLDER_PROTOCOL_VERSION,
};
use crate::holder::pty::{PlatformPtySession, PtyEvent};
use crate::holder::ring::{RingRead, DEFAULT_RING_CAPACITY};
use crate::runtime_record::{RuntimeRecordGuard, ServiceLockGuard, ServiceRuntimeRecord};
use anyhow::{anyhow, Context, Result};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use sheepcote_core::local_transport::{
    resolve_runtime_dir, LocalEndpointKind, LocalListener, LocalStream,
};
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Default one-shot idle exit duration when zero live PTYs exist (§5.2.2).
pub const DEFAULT_HOLDER_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);

const STREAM_CHUNK_SIZE: usize = 32 * 1024;

/// Configuration for running the PTY Holder daemon.
#[derive(Debug, Clone)]
pub struct HolderDaemonOptions {
    /// Directory owning `holder.lock`, `holder.json`, and `holder.sock`.
    pub runtime_dir: PathBuf,
    /// Per-terminal ring buffer size in bytes (default 2 MiB).
    pub ring_capacity: usize,
    /// One-shot idle exit timeout when zero live PTYs exist (default 5 minutes).
    pub idle_timeout: Duration,
    /// Unique generation identifier for this Holder instance.
    pub generation: String,
    /// Runtime version string recorded in `holder.json`.
    pub version: String,
    /// True when launched under Supervisor management.
    pub managed: bool,
    /// Optional PID of the Supervisor that launched this Holder.
    pub supervisor_pid: Option<u32>,
    /// Optional generation of the Supervisor that launched this Holder.
    pub supervisor_generation: Option<String>,
}

impl HolderDaemonOptions {
    pub fn for_state_dir(state_dir: &Path) -> Self {
        Self {
            runtime_dir: resolve_runtime_dir(state_dir),
            ring_capacity: DEFAULT_RING_CAPACITY,
            idle_timeout: DEFAULT_HOLDER_IDLE_TIMEOUT,
            generation: format!("h-{}", ulid::Ulid::new()),
            version: env!("CARGO_PKG_VERSION").to_string(),
            managed: false,
            supervisor_pid: None,
            supervisor_generation: None,
        }
    }

    pub fn for_runtime_dir(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir,
            ring_capacity: DEFAULT_RING_CAPACITY,
            idle_timeout: DEFAULT_HOLDER_IDLE_TIMEOUT,
            generation: format!("h-{}", ulid::Ulid::new()),
            version: env!("CARGO_PKG_VERSION").to_string(),
            managed: true,
            supervisor_pid: None,
            supervisor_generation: None,
        }
    }
}

struct ActiveWorkerClient {
    conn_id: u64,
    tx: mpsc::UnboundedSender<HolderFrame>,
    /// Per-terminal read cursor (`stream_offset`) for the currently attached Worker.
    cursors: HashMap<String, u64>,
    cancel_tx: tokio::sync::oneshot::Sender<()>,
}

struct HolderState {
    terminals: HashMap<String, Arc<PlatformPtySession>>,
    active_client: Option<ActiveWorkerClient>,
    next_conn_id: u64,
    ring_capacity: usize,
    event_tx: mpsc::UnboundedSender<PtyEvent>,
    in_flight_spawns: usize,
    accepting_spawns: bool,
    idle_notify: Arc<Notify>,
}

impl HolderState {
    fn live_pty_count(&self) -> usize {
        self.terminals.values().filter(|p| !p.is_exited()).count()
    }

    fn is_idle(&self) -> bool {
        self.live_pty_count() == 0 && self.in_flight_spawns == 0
    }

    fn drain_terminal_to_active_client(&mut self, terminal_id: &str) {
        let Some(pty) = self.terminals.get(terminal_id).cloned() else {
            return;
        };
        let Some(ref mut client) = self.active_client else {
            return;
        };
        let cursor = *client.cursors.entry(terminal_id.to_string()).or_insert(0);
        let mut cur = cursor;

        loop {
            let read_res = {
                let ring = pty.ring.lock().unwrap();
                ring.read_from(cur, STREAM_CHUNK_SIZE)
            };
            match read_res {
                RingRead::Empty => break,
                RingRead::Data { bytes, next_offset } => {
                    let _ = client.tx.send(HolderFrame::Output {
                        terminal_id: terminal_id.to_string(),
                        stream_offset: cur,
                        data: bytes,
                    });
                    cur = next_offset;
                }
                RingRead::Gap {
                    skipped_bytes,
                    new_offset,
                    bytes,
                } => {
                    let _ = client.tx.send(HolderFrame::StreamGap {
                        terminal_id: terminal_id.to_string(),
                        skipped_bytes,
                        new_offset,
                    });
                    if !bytes.is_empty() {
                        let next = new_offset + bytes.len() as u64;
                        let _ = client.tx.send(HolderFrame::Output {
                            terminal_id: terminal_id.to_string(),
                            stream_offset: new_offset,
                            data: bytes,
                        });
                        cur = next;
                    } else {
                        cur = new_offset;
                    }
                }
            }
        }
        client.cursors.insert(terminal_id.to_string(), cur);
    }
}

/// Convenience entry deriving `runtime_dir` from `state_dir` with default 5m idle exit.
pub async fn run_holder_daemon(
    state_dir: &Path,
    ring_capacity: usize,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut opts = HolderDaemonOptions::for_state_dir(state_dir);
    opts.ring_capacity = if ring_capacity == 0 {
        DEFAULT_RING_CAPACITY
    } else {
        ring_capacity
    };
    run_holder_daemon_with_options(opts, shutdown).await
}

/// Locks `holder.lock`, writes `holder.json`, binds `holder.sock`, and hosts PTYs until
/// explicit shutdown or the 5-minute zero-live-PTY idle timeout expires (§5.2).
pub async fn run_holder_daemon_with_options(
    opts: HolderDaemonOptions,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let _lock = ServiceLockGuard::acquire(&opts.runtime_dir, "holder")?;
    let listener = LocalListener::bind_in_dir(&opts.runtime_dir, LocalEndpointKind::Holder)
        .with_context(|| {
            format!(
                "failed binding holder IPC in {}",
                opts.runtime_dir.display()
            )
        })?;

    #[cfg(unix)]
    let endpoint_str = listener.socket_path().to_string_lossy().into_owned();
    #[cfg(windows)]
    let endpoint_str = listener.pipe_name().to_string();

    let record = ServiceRuntimeRecord::for_current_process(
        "holder",
        opts.generation.clone(),
        opts.version.clone(),
        opts.managed,
        opts.supervisor_pid,
        opts.supervisor_generation.clone(),
        Some(endpoint_str),
    );
    let _record_guard = RuntimeRecordGuard::write(&opts.runtime_dir, &record)?;

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<PtyEvent>();
    let idle_notify = Arc::new(Notify::new());
    let state = Arc::new(Mutex::new(HolderState {
        terminals: HashMap::new(),
        active_client: None,
        next_conn_id: 1,
        ring_capacity: if opts.ring_capacity == 0 {
            DEFAULT_RING_CAPACITY
        } else {
            opts.ring_capacity
        },
        event_tx,
        in_flight_spawns: 0,
        accepting_spawns: true,
        idle_notify: Arc::clone(&idle_notify),
    }));

    // Background PTY event dispatcher pushing Output/StreamGap/Exited to active Worker client
    let ev_state = Arc::clone(&state);
    let ev_task = tokio::spawn(async move {
        while let Some(ev) = event_rx.recv().await {
            let mut st = ev_state.lock().unwrap();
            match ev {
                PtyEvent::OutputAvailable { terminal_id } => {
                    st.drain_terminal_to_active_client(&terminal_id);
                }
                PtyEvent::Exited {
                    terminal_id,
                    exit_code,
                    signal,
                } => {
                    st.drain_terminal_to_active_client(&terminal_id);
                    if let Some(ref client) = st.active_client {
                        let _ = client.tx.send(HolderFrame::Exited {
                            terminal_id: terminal_id.clone(),
                            exit_code,
                            signal,
                        });
                    }
                    // Notify idle watcher in case this was the last live PTY
                    if st.is_idle() {
                        st.idle_notify.notify_one();
                    }
                }
            }
        }
    });

    // One-shot idle exit watcher (§5.2.2 - §5.2.3):
    // Starts armed immediately (zero PTYs at startup); cancelled on any Spawn;
    // re-armed when live PTY count drops back to zero.
    let (idle_exit_tx, mut idle_exit_rx) = tokio::sync::oneshot::channel::<()>();
    let idle_state = Arc::clone(&state);
    let idle_timeout = opts.idle_timeout;
    let idle_task = tokio::spawn(async move {
        let mut armed_deadline: Option<tokio::time::Instant> =
            Some(tokio::time::Instant::now() + idle_timeout);
        loop {
            match armed_deadline {
                Some(deadline) => {
                    tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => {
                            let should_exit = {
                                let mut st = idle_state.lock().unwrap();
                                if st.is_idle() {
                                    // Atomically stop accepting new spawns before exiting (§5.2.3)
                                    st.accepting_spawns = false;
                                    true
                                } else {
                                    false
                                }
                            };
                            if should_exit {
                                let _ = idle_exit_tx.send(());
                                break;
                            }
                            armed_deadline = None;
                        }
                        _ = idle_notify.notified() => {
                            let idle = idle_state.lock().unwrap().is_idle();
                            if !idle {
                                armed_deadline = None;
                            }
                        }
                    }
                }
                None => {
                    idle_notify.notified().await;
                    let idle = idle_state.lock().unwrap().is_idle();
                    if idle {
                        armed_deadline = Some(tokio::time::Instant::now() + idle_timeout);
                    }
                }
            }
        }
    });

    let mut exited_by_idle = false;
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = &mut idle_exit_rx => {
                exited_by_idle = true;
                break;
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok(stream) => {
                        let st = Arc::clone(&state);
                        tokio::spawn(async move {
                            if let Err(e) = handle_worker_connection(stream, st).await {
                                tracing::debug!(error = %e, "holder worker connection ended");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "holder IPC accept error");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    idle_task.abort();
    // Allow brief flush of deliverable Exited notifications when exiting via idle timeout
    if exited_by_idle {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ev_task.abort();

    // Cleanly kill any remaining PTY process trees on explicit shutdown
    let terms: Vec<Arc<PlatformPtySession>> = {
        let mut st = state.lock().unwrap();
        st.accepting_spawns = false;
        st.terminals.drain().map(|(_, p)| p).collect()
    };
    for p in terms {
        let _ = p.kill_tree();
    }
    Ok(())
}

async fn handle_worker_connection(
    stream: LocalStream,
    state: Arc<Mutex<HolderState>>,
) -> Result<()> {
    let (read_half, write_half) = tokio::io::split(stream);
    let mut reader = FramedRead::new(read_half, HolderCodec);
    let mut writer = FramedWrite::new(write_half, HolderCodec);

    // 1. Mandatory `Hello { protocol_version: 1 }` handshake
    let first = reader
        .next()
        .await
        .ok_or_else(|| anyhow!("EOF before HolderHello"))??;
    match first {
        HolderFrame::Hello { protocol_version } if protocol_version == HOLDER_PROTOCOL_VERSION => {
            writer
                .send(HolderFrame::HelloAck {
                    protocol_version: HOLDER_PROTOCOL_VERSION,
                    holder_pid: std::process::id(),
                })
                .await?;
            writer.flush().await?;
        }
        HolderFrame::Hello { protocol_version } => {
            let _ = writer
                .send(HolderFrame::RpcReply {
                    req_id: 0,
                    ok: false,
                    result: None,
                    error: Some(HolderErrorPayload {
                        code: "version_mismatch".to_string(),
                        message: format!(
                            "unsupported holder protocol_version {protocol_version}, expected {HOLDER_PROTOCOL_VERSION}"
                        ),
                        server_version: Some(HOLDER_PROTOCOL_VERSION),
                    }),
                })
                .await;
            let _ = writer.flush().await;
            return Ok(());
        }
        _ => {
            return Err(anyhow!("expected HolderHello as first frame"));
        }
    }

    // 2. Register as active Worker client, evicting any older connection
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<HolderFrame>();
    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let conn_id = {
        let mut st = state.lock().unwrap();
        let id = st.next_conn_id;
        st.next_conn_id += 1;
        if let Some(prev) = st.active_client.take() {
            let _ = prev.cancel_tx.send(());
        }
        st.active_client = Some(ActiveWorkerClient {
            conn_id: id,
            tx: out_tx.clone(),
            cursors: HashMap::new(),
            cancel_tx,
        });
        id
    };

    // Writer loop
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if writer.send(frame).await.is_err() {
                break;
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
    });

    // Reader loop (terminates on EOF or eviction by newer Worker)
    loop {
        let next = tokio::select! {
            _ = &mut cancel_rx => break,
            item = reader.next() => item,
        };
        let Some(frame_res) = next else {
            break;
        };
        let frame = match frame_res {
            Ok(f) => f,
            Err(e) => {
                tracing::debug!(conn_id, error = %e, "holder decode error");
                break;
            }
        };

        // Session-level panic isolation: a panic in a single terminal command must NOT crash holder
        let st_c = Arc::clone(&state);
        let tx_c = out_tx.clone();
        let res = catch_unwind(AssertUnwindSafe(move || {
            dispatch_holder_frame(&st_c, conn_id, &tx_c, frame);
        }));
        if res.is_err() {
            tracing::error!(conn_id, "isolated panic inside holder command handler");
        }
    }

    writer_task.abort();
    let mut st = state.lock().unwrap();
    if st
        .active_client
        .as_ref()
        .is_some_and(|c| c.conn_id == conn_id)
    {
        st.active_client = None;
    }
    Ok(())
}

fn dispatch_holder_frame(
    state: &Arc<Mutex<HolderState>>,
    conn_id: u64,
    tx: &mpsc::UnboundedSender<HolderFrame>,
    frame: HolderFrame,
) {
    match frame {
        HolderFrame::Spawn {
            req_id,
            terminal_id,
            argv,
            cwd,
            env,
            strip_env_prefixes,
            cols,
            rows,
        } => {
            let (ring_cap, ev_tx) = {
                let mut st = state.lock().unwrap();
                if !st.accepting_spawns {
                    let _ = tx.send(error_reply(
                        req_id,
                        "shutting_down",
                        "holder is shutting down due to idle timeout",
                    ));
                    return;
                }
                st.in_flight_spawns += 1;
                st.idle_notify.notify_one();
                (st.ring_capacity, st.event_tx.clone())
            };

            let spawn_res = PlatformPtySession::spawn(
                terminal_id.clone(),
                &argv,
                cwd.as_deref(),
                &env,
                &strip_env_prefixes,
                cols,
                rows,
                ring_cap,
                ev_tx,
            );

            let mut st = state.lock().unwrap();
            st.in_flight_spawns = st.in_flight_spawns.saturating_sub(1);
            match spawn_res {
                Ok(pty) => {
                    let pid = pty.pid;
                    st.terminals.insert(terminal_id.clone(), pty);
                    if let Some(ref mut client) = st.active_client {
                        if client.conn_id == conn_id {
                            client.cursors.insert(terminal_id.clone(), 0);
                        }
                    }
                    let _ = tx.send(HolderFrame::RpcReply {
                        req_id,
                        ok: true,
                        result: Some(json!({ "terminal_id": terminal_id, "pid": pid })),
                        error: None,
                    });
                    st.drain_terminal_to_active_client(&terminal_id);
                }
                Err(e) => {
                    let _ = tx.send(error_reply(req_id, "spawn_failed", e.to_string()));
                }
            }
            if st.is_idle() {
                st.idle_notify.notify_one();
            }
        }

        HolderFrame::Write { terminal_id, data } => {
            let pty = state.lock().unwrap().terminals.get(&terminal_id).cloned();
            if let Some(p) = pty {
                let _ = p.write_input(&data);
            }
        }

        HolderFrame::Resize {
            req_id,
            terminal_id,
            cols,
            rows,
            pixel_width,
            pixel_height,
        } => {
            let pty = state.lock().unwrap().terminals.get(&terminal_id).cloned();
            match pty {
                Some(p) => match p.resize(cols, rows, pixel_width, pixel_height) {
                    Ok(()) => {
                        let _ = tx.send(ok_reply(req_id, json!({ "ok": true })));
                    }
                    Err(e) => {
                        let _ = tx.send(error_reply(req_id, "resize_failed", e.to_string()));
                    }
                },
                None => {
                    let _ = tx.send(error_reply(req_id, "not_found", "terminal not found"));
                }
            }
        }

        HolderFrame::Signal {
            req_id,
            terminal_id,
            signal,
        } => {
            let pty = state.lock().unwrap().terminals.get(&terminal_id).cloned();
            match pty {
                Some(p) => match p.send_signal(&signal) {
                    Ok(()) => {
                        let _ = tx.send(ok_reply(req_id, json!({ "ok": true })));
                    }
                    Err(e) => {
                        let _ = tx.send(error_reply(req_id, "signal_failed", e.to_string()));
                    }
                },
                None => {
                    let _ = tx.send(error_reply(req_id, "not_found", "terminal not found"));
                }
            }
        }

        HolderFrame::Kill {
            req_id,
            terminal_id,
        } => {
            let pty = {
                let mut st = state.lock().unwrap();
                let removed = st.terminals.remove(&terminal_id);
                if st.is_idle() {
                    st.idle_notify.notify_one();
                }
                removed
            };
            match pty {
                Some(p) => {
                    let _ = p.kill_tree();
                    let _ = tx.send(ok_reply(req_id, json!({ "ok": true })));
                }
                None => {
                    let _ = tx.send(error_reply(req_id, "not_found", "terminal not found"));
                }
            }
        }

        HolderFrame::AttachFromOffset {
            req_id,
            terminal_id,
            from_offset,
        } => {
            let mut st = state.lock().unwrap();
            if !st.terminals.contains_key(&terminal_id) {
                let _ = tx.send(error_reply(req_id, "not_found", "terminal not found"));
                return;
            }
            if let Some(ref mut client) = st.active_client {
                if client.conn_id == conn_id {
                    client.cursors.insert(terminal_id.clone(), from_offset);
                }
            }
            let _ = tx.send(ok_reply(req_id, json!({ "attached": true })));
            st.drain_terminal_to_active_client(&terminal_id);
        }

        HolderFrame::ListActive { req_id } => {
            let st = state.lock().unwrap();
            let list: Vec<HolderActiveTerminal> = st
                .terminals
                .values()
                .map(|p| {
                    let (cols, rows) = p.size();
                    HolderActiveTerminal {
                        terminal_id: p.terminal_id.clone(),
                        pid: p.pid,
                        foreground_pid: p.foreground_pid(),
                        cols,
                        rows,
                        current_offset: p.current_offset(),
                        exited: p.is_exited(),
                    }
                })
                .collect();
            let _ = tx.send(ok_reply(
                req_id,
                serde_json::to_value(list).unwrap_or_else(|_| json!([])),
            ));
        }

        HolderFrame::TriggerRedraw {
            req_id,
            terminal_id,
        } => {
            let pty = state.lock().unwrap().terminals.get(&terminal_id).cloned();
            match pty {
                Some(p) => match p.trigger_redraw() {
                    Ok(()) => {
                        let _ = tx.send(ok_reply(req_id, json!({ "ok": true })));
                    }
                    Err(e) => {
                        let _ = tx.send(error_reply(req_id, "redraw_failed", e.to_string()));
                    }
                },
                None => {
                    let _ = tx.send(error_reply(req_id, "not_found", "terminal not found"));
                }
            }
        }

        _ => {}
    }
}

fn ok_reply(req_id: u64, result: serde_json::Value) -> HolderFrame {
    HolderFrame::RpcReply {
        req_id,
        ok: true,
        result: Some(result),
        error: None,
    }
}

fn error_reply(req_id: u64, code: &str, msg: impl Into<String>) -> HolderFrame {
    HolderFrame::RpcReply {
        req_id,
        ok: false,
        result: None,
        error: Some(HolderErrorPayload {
            code: code.to_string(),
            message: msg.into(),
            server_version: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn holder_idle_exits_after_timeout_when_no_ptys_created() {
        let dir = TempDir::new().unwrap();
        let mut opts = HolderDaemonOptions::for_runtime_dir(dir.path().to_path_buf());
        opts.idle_timeout = Duration::from_millis(120);
        let (_sd_tx, sd_rx) = tokio::sync::watch::channel(false);

        let started = tokio::time::Instant::now();
        run_holder_daemon_with_options(opts, sd_rx).await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(ServiceRuntimeRecord::read_from(dir.path(), "holder")
            .unwrap()
            .is_none());
    }
}
