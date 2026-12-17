//! Reconnectable multiplexed `HolderProtocol` server inside `sheepcote-holder`.
//!
//! - Enforces `HolderFrame::Hello { protocol_version: 1 }` handshake
//! - Evicts previous `core` connection automatically when a new `core` reconnects
//! - Replays ring buffer from `AttachFromOffset` and emits explicit `StreamGap` on overflow
//! - Isolates command handling with `catch_unwind` so single-session errors never kill holder

use crate::protocol::{
    HolderActiveTerminal, HolderCodec, HolderErrorPayload, HolderFrame, HOLDER_PROTOCOL_VERSION,
};
use crate::pty::{PlatformPtySession, PtyEvent};
use crate::ring::{RingRead, DEFAULT_RING_CAPACITY};
use anyhow::{anyhow, Context, Result};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use sheepcote_core::local_transport::{
    resolve_runtime_dir, LocalEndpointKind, LocalListener, LocalStream,
};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

/// Exclusive OS file lock guard for `<runtime_dir>/holder.lock` preventing duplicate daemons.
pub struct HolderLockGuard {
    _file: File,
    path: PathBuf,
}

impl HolderLockGuard {
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        let runtime_dir = resolve_runtime_dir(state_dir);
        std::fs::create_dir_all(&runtime_dir)
            .with_context(|| format!("failed creating runtime dir {}", runtime_dir.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&runtime_dir, std::fs::Permissions::from_mode(0o700));
        }
        let lock_path = runtime_dir.join("holder.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("failed opening holder lock {}", lock_path.display()))?;

        lock_file_exclusive_nonblocking(&file)?;

        Ok(Self {
            _file: file,
            path: lock_path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(unix)]
fn lock_file_exclusive_nonblocking(file: &File) -> Result<()> {
    use nix::fcntl::{Flock, FlockArg};
    // Acquire non-blocking exclusive flock via raw libc::flock without moving File ownership
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let _ = Flock::<File>::lock; // keep nix::fcntl referenced cleanly
    let ret = unsafe { nix::libc::flock(fd, nix::libc::LOCK_EX | nix::libc::LOCK_NB) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        return Err(anyhow!(
            "holder.lock is already held by another sheepcote-holder instance: {err}"
        ));
    }
    let _ = FlockArg::LockExclusiveNonblock;
    Ok(())
}

#[cfg(windows)]
fn lock_file_exclusive_nonblocking(file: &File) -> Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as HANDLE,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut ov,
        )
    };
    if ok == 0 {
        return Err(anyhow!(
            "holder.lock is already held by another sheepcote-holder instance: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

const STREAM_CHUNK_SIZE: usize = 32 * 1024;

struct ActiveCoreClient {
    conn_id: u64,
    tx: mpsc::UnboundedSender<HolderFrame>,
    /// Per-terminal read cursor (`stream_offset`) for the currently attached `core`.
    cursors: HashMap<String, u64>,
    cancel_tx: tokio::sync::oneshot::Sender<()>,
}

struct HolderState {
    terminals: HashMap<String, Arc<PlatformPtySession>>,
    active_client: Option<ActiveCoreClient>,
    next_conn_id: u64,
    ring_capacity: usize,
    event_tx: mpsc::UnboundedSender<PtyEvent>,
}

impl HolderState {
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

/// Locks the holder endpoint and supervises PTYs until shutdown.
pub async fn run_holder_daemon(
    state_dir: &Path,
    ring_capacity: usize,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let _lock = HolderLockGuard::acquire(state_dir)?;
    let listener = LocalListener::bind(state_dir, LocalEndpointKind::Holder)
        .with_context(|| format!("failed binding holder IPC in {}", state_dir.display()))?;

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<PtyEvent>();
    let state = Arc::new(Mutex::new(HolderState {
        terminals: HashMap::new(),
        active_client: None,
        next_conn_id: 1,
        ring_capacity: if ring_capacity == 0 {
            DEFAULT_RING_CAPACITY
        } else {
            ring_capacity
        },
        event_tx,
    }));

    // Background PTY event dispatcher pushing Output/StreamGap/Exited to active core client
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
                    // Retain exited terminal briefly until killed or cleaned; remove on kill
                }
            }
        }
    });

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok(stream) => {
                        let st = Arc::clone(&state);
                        tokio::spawn(async move {
                            if let Err(e) = handle_core_connection(stream, st).await {
                                tracing::debug!(error = %e, "holder core connection ended");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "holder IPC accept error");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    ev_task.abort();
    // Cleanly kill all remaining PTY process trees on holder shutdown
    let terms: Vec<Arc<PlatformPtySession>> = {
        let mut st = state.lock().unwrap();
        st.terminals.drain().map(|(_, p)| p).collect()
    };
    for p in terms {
        let _ = p.kill_tree();
    }
    Ok(())
}

async fn handle_core_connection(stream: LocalStream, state: Arc<Mutex<HolderState>>) -> Result<()> {
    let (read_half, write_half) = tokio::io::split(stream);
    let mut reader = FramedRead::new(read_half, HolderCodec);
    let mut writer = FramedWrite::new(write_half, HolderCodec);

    // 1. Mandatory `Hello { protocol_version: 1 }` handshake
    let first = reader
        .next()
        .await
        .ok_or_else(|| anyhow::anyhow!("EOF before HolderHello"))??;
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
            return Err(anyhow::anyhow!("expected HolderHello as first frame"));
        }
    }

    // 2. Register as active `core` client, evicting any older connection!
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<HolderFrame>();
    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let conn_id = {
        let mut st = state.lock().unwrap();
        let id = st.next_conn_id;
        st.next_conn_id += 1;
        if let Some(prev) = st.active_client.take() {
            let _ = prev.cancel_tx.send(());
        }
        st.active_client = Some(ActiveCoreClient {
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

    // Reader loop (terminates on EOF or eviction by newer `core`)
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

        // Session-level panic isolation: a panic in a single terminal command must NOT crash holder!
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
                let st = state.lock().unwrap();
                (st.ring_capacity, st.event_tx.clone())
            };
            match PlatformPtySession::spawn(
                terminal_id.clone(),
                &argv,
                cwd.as_deref(),
                &env,
                &strip_env_prefixes,
                cols,
                rows,
                ring_cap,
                ev_tx,
            ) {
                Ok(pty) => {
                    let pid = pty.pid;
                    let mut st = state.lock().unwrap();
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
            let pty = state.lock().unwrap().terminals.remove(&terminal_id);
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
