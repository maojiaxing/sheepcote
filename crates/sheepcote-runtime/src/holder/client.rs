//! `worker <-> holder` multiplexed IPC client.
//!
//! Never auto-spawns a holder process directly (§5.2, §8.2): when no Holder is reachable,
//! delegates creation to the local Supervisor via `SupervisorClient::holder_ensure`.

use crate::holder::protocol::{
    HolderActiveTerminal, HolderCodec, HolderFrame, HOLDER_PROTOCOL_VERSION,
};
use crate::supervisor::client::SupervisorClient;
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use sheepcote_core::local_transport::{resolve_runtime_dir, LocalEndpointKind, LocalStream};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Async events pushed from Holder into `TerminalService`.
#[derive(Debug, Clone)]
pub enum HolderClientEvent {
    Output {
        terminal_id: String,
        stream_offset: u64,
        data: Bytes,
    },
    StreamGap {
        terminal_id: String,
        skipped_bytes: u64,
        new_offset: u64,
    },
    Exited {
        terminal_id: String,
        exit_code: Option<i32>,
        signal: Option<String>,
    },
    Disconnected,
}

struct HolderClientInner {
    runtime_dir: PathBuf,
    supervisor: Mutex<Option<SupervisorClient>>,
    worker_generation: Mutex<Option<String>>,
    out_tx: Mutex<Option<mpsc::UnboundedSender<HolderFrame>>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<serde_json::Value>>>>,
    next_req_id: AtomicU64,
    connected: AtomicBool,
    event_tx: mpsc::UnboundedSender<HolderClientEvent>,
    connect_lock: tokio::sync::Mutex<()>,
    tasks: Mutex<Vec<tokio::task::AbortHandle>>,
}

/// Multiplexed client managing the single `worker <-> holder` IPC connection.
#[derive(Clone)]
pub struct HolderClient {
    inner: Arc<HolderClientInner>,
}

impl HolderClient {
    /// Creates a `HolderClient` targeting `<resolve_runtime_dir(state_dir)>/holder.sock`.
    pub fn new(
        state_dir: PathBuf,
        supervisor: Option<SupervisorClient>,
    ) -> (Self, mpsc::UnboundedReceiver<HolderClientEvent>) {
        Self::with_runtime_dir(resolve_runtime_dir(&state_dir), supervisor, None)
    }

    /// Creates a `HolderClient` targeting `<runtime_dir>/holder.sock` directly.
    pub fn with_runtime_dir(
        runtime_dir: PathBuf,
        supervisor: Option<SupervisorClient>,
        worker_generation: Option<String>,
    ) -> (Self, mpsc::UnboundedReceiver<HolderClientEvent>) {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let client = Self {
            inner: Arc::new(HolderClientInner {
                runtime_dir,
                supervisor: Mutex::new(supervisor),
                worker_generation: Mutex::new(worker_generation),
                out_tx: Mutex::new(None),
                pending: Mutex::new(HashMap::new()),
                next_req_id: AtomicU64::new(1),
                connected: AtomicBool::new(false),
                event_tx,
                connect_lock: tokio::sync::Mutex::new(()),
                tasks: Mutex::new(Vec::new()),
            }),
        };
        (client, event_rx)
    }

    /// Configures or updates the local Supervisor client used for `holder.ensure`.
    pub fn set_supervisor(
        &self,
        supervisor: Option<SupervisorClient>,
        worker_generation: Option<String>,
    ) {
        *self.inner.supervisor.lock().unwrap() = supervisor;
        *self.inner.worker_generation.lock().unwrap() = worker_generation;
    }

    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::Acquire)
    }

    /// Ensures a live connection to Holder exists.
    ///
    /// - Reuses an already-active connection even if Supervisor is temporarily unavailable (§5.2.1).
    /// - Probes an existing Holder endpoint first.
    /// - If absent, asks Supervisor via `holder.ensure` (never spawns Holder directly).
    pub async fn ensure_connected(&self) -> Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        let _guard = self.inner.connect_lock.lock().await;
        if self.is_connected() {
            return Ok(());
        }

        // 1. Try existing Holder endpoint first
        if let Ok(stream) =
            LocalStream::connect_in_dir(&self.inner.runtime_dir, LocalEndpointKind::Holder).await
        {
            if self.attach_stream(stream).await.is_ok() {
                return Ok(());
            }
        }

        // 2. Ask Supervisor to ensure Holder is running (no direct spawn fallback)
        let sup = self.inner.supervisor.lock().unwrap().clone();
        let Some(supervisor) = sup else {
            return Err(anyhow!(
                "holder is not running and no Supervisor client is configured for holder.ensure"
            ));
        };
        let worker_gen = self.inner.worker_generation.lock().unwrap().clone();
        supervisor.holder_ensure(worker_gen.as_deref()).await?;

        // 3. Connect to ensured Holder endpoint with bounded backoff up to 5s
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut delay = Duration::from_millis(50);
        loop {
            match LocalStream::connect_in_dir(&self.inner.runtime_dir, LocalEndpointKind::Holder)
                .await
            {
                Ok(stream) => {
                    self.attach_stream(stream).await?;
                    return Ok(());
                }
                Err(e) => {
                    if Instant::now() >= deadline {
                        return Err(anyhow!(
                            "timed out after 5s waiting for Holder IPC readiness after holder.ensure: {e}"
                        ));
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_millis(200));
                }
            }
        }
    }

    /// Probes existing Holder without calling `holder.ensure` (returns `Ok(true)` if reconnected).
    pub async fn try_reconnect_existing(&self) -> Result<bool> {
        let _guard = self.inner.connect_lock.lock().await;
        if self.is_connected() {
            return Ok(true);
        }
        match LocalStream::connect_in_dir(&self.inner.runtime_dir, LocalEndpointKind::Holder).await
        {
            Ok(stream) => {
                self.attach_stream(stream).await?;
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    }

    async fn attach_stream(&self, stream: LocalStream) -> Result<()> {
        let (r, w) = tokio::io::split(stream);
        let mut reader = FramedRead::new(r, HolderCodec);
        let mut writer = FramedWrite::new(w, HolderCodec);

        // Mandatory Hello handshake
        writer
            .send(HolderFrame::Hello {
                protocol_version: HOLDER_PROTOCOL_VERSION,
            })
            .await?;
        writer.flush().await?;

        let ack = tokio::time::timeout(Duration::from_secs(2), reader.next())
            .await
            .map_err(|_| anyhow!("holder HelloAck timeout"))?
            .ok_or_else(|| anyhow!("holder closed before HelloAck"))??;

        match ack {
            HolderFrame::HelloAck {
                protocol_version,
                holder_pid: _,
            } if protocol_version == HOLDER_PROTOCOL_VERSION => {}
            HolderFrame::RpcReply { error: Some(e), .. } => {
                return Err(anyhow!(
                    "holder handshake rejected: {} ({})",
                    e.code,
                    e.message
                ));
            }
            other => {
                return Err(anyhow!("unexpected holder handshake frame: {other:?}"));
            }
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<HolderFrame>();
        *self.inner.out_tx.lock().unwrap() = Some(tx);
        self.inner.connected.store(true, Ordering::Release);

        // Writer task
        let inner_w = Arc::clone(&self.inner);
        let writer_task = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if writer.send(frame).await.is_err() || writer.flush().await.is_err() {
                    break;
                }
            }
            inner_w.connected.store(false, Ordering::Release);
        });

        // Reader task
        let writer_abort = writer_task.abort_handle();
        let inner_r = Arc::clone(&self.inner);
        let reader_task = tokio::spawn(async move {
            while let Some(res) = reader.next().await {
                let frame = match res {
                    Ok(f) => f,
                    Err(_) => break,
                };
                match frame {
                    HolderFrame::RpcReply {
                        req_id,
                        ok,
                        result,
                        error,
                    } => {
                        if let Some(tx) = inner_r.pending.lock().unwrap().remove(&req_id) {
                            if ok {
                                let _ = tx.send(Ok(result.unwrap_or(serde_json::Value::Null)));
                            } else {
                                let msg = error
                                    .map(|e| format!("{}: {}", e.code, e.message))
                                    .unwrap_or_else(|| "holder error".into());
                                let _ = tx.send(Err(anyhow!(msg)));
                            }
                        }
                    }
                    HolderFrame::Output {
                        terminal_id,
                        stream_offset,
                        data,
                    } => {
                        let _ = inner_r.event_tx.send(HolderClientEvent::Output {
                            terminal_id,
                            stream_offset,
                            data,
                        });
                    }
                    HolderFrame::StreamGap {
                        terminal_id,
                        skipped_bytes,
                        new_offset,
                    } => {
                        let _ = inner_r.event_tx.send(HolderClientEvent::StreamGap {
                            terminal_id,
                            skipped_bytes,
                            new_offset,
                        });
                    }
                    HolderFrame::Exited {
                        terminal_id,
                        exit_code,
                        signal,
                    } => {
                        let _ = inner_r.event_tx.send(HolderClientEvent::Exited {
                            terminal_id,
                            exit_code,
                            signal,
                        });
                    }
                    _ => {}
                }
            }
            inner_r.connected.store(false, Ordering::Release);
            *inner_r.out_tx.lock().unwrap() = None;
            for (_, tx) in inner_r.pending.lock().unwrap().drain() {
                let _ = tx.send(Err(anyhow!("holder connection dropped")));
            }
            writer_task.abort();
            let _ = inner_r.event_tx.send(HolderClientEvent::Disconnected);
        });

        let mut tasks = self.inner.tasks.lock().unwrap();
        for h in tasks.drain(..) {
            h.abort();
        }
        tasks.push(writer_abort);
        tasks.push(reader_task.abort_handle());

        Ok(())
    }

    /// Disconnects from Holder WITHOUT sending `Kill` (preserves live PTYs across Worker stops).
    pub fn disconnect(&self) {
        self.inner.connected.store(false, Ordering::Release);
        *self.inner.out_tx.lock().unwrap() = None;
        for h in self.inner.tasks.lock().unwrap().drain(..) {
            h.abort();
        }
        for (_, tx) in self.inner.pending.lock().unwrap().drain() {
            let _ = tx.send(Err(anyhow!("holder client disconnected")));
        }
    }

    async fn call(&self, build: impl FnOnce(u64) -> HolderFrame) -> Result<serde_json::Value> {
        self.ensure_connected().await?;
        let req_id = self.inner.next_req_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(req_id, tx);
        let sent = {
            let guard = self.inner.out_tx.lock().unwrap();
            guard
                .as_ref()
                .is_some_and(|ch| ch.send(build(req_id)).is_ok())
        };
        if !sent {
            self.inner.pending.lock().unwrap().remove(&req_id);
            return Err(anyhow!("holder IPC not connected"));
        }
        tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .map_err(|_| anyhow!("holder IPC request timed out"))?
            .map_err(|_| anyhow!("holder IPC dropped reply"))?
    }

    /// Spawns a PTY on Holder.
    ///
    /// Handles idle-exit concurrency per §5.2.3:
    /// - If Holder explicitly reports `shutting_down` (guaranteed not created), re-calls
    ///   `holder.ensure` and retries once.
    /// - If connection drops ambiguously mid-spawn, reconciles via `ListActive` by `terminal_id`
    ///   first and refuses to blindly duplicate a shell.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_pty(
        &self,
        terminal_id: String,
        argv: Vec<String>,
        cwd: Option<String>,
        env: BTreeMap<String, String>,
        strip_env_prefixes: Vec<String>,
        cols: u16,
        rows: u16,
    ) -> Result<u32> {
        let first = self
            .call(|req_id| HolderFrame::Spawn {
                req_id,
                terminal_id: terminal_id.clone(),
                argv: argv.clone(),
                cwd: cwd.clone(),
                env: env.clone(),
                strip_env_prefixes: strip_env_prefixes.clone(),
                cols,
                rows,
            })
            .await;

        match first {
            Ok(val) => Ok(val.get("pid").and_then(|v| v.as_u64()).unwrap_or(0) as u32),
            Err(err) => {
                let msg = err.to_string();
                if msg.starts_with("shutting_down:") {
                    // Holder explicitly confirmed no PTY was created; wait briefly for old holder to exit, then re-ensure & retry once.
                    self.disconnect();
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    let val = self
                        .call(|req_id| HolderFrame::Spawn {
                            req_id,
                            terminal_id,
                            argv,
                            cwd,
                            env,
                            strip_env_prefixes,
                            cols,
                            rows,
                        })
                        .await?;
                    return Ok(val.get("pid").and_then(|v| v.as_u64()).unwrap_or(0) as u32);
                }
                if msg.contains("holder connection dropped") {
                    // Outcome unknown: reconcile by terminal_id before returning error (never duplicate shell).
                    if self.try_reconnect_existing().await.unwrap_or(false) {
                        if let Ok(active) = self.list_active().await {
                            if let Some(found) =
                                active.into_iter().find(|t| t.terminal_id == terminal_id)
                            {
                                return Ok(found.pid);
                            }
                        }
                    }
                }
                Err(err)
            }
        }
    }

    pub async fn write_input(&self, terminal_id: String, data: Bytes) -> Result<()> {
        self.ensure_connected().await?;
        let guard = self.inner.out_tx.lock().unwrap();
        let ch = guard
            .as_ref()
            .ok_or_else(|| anyhow!("holder IPC not connected"))?;
        ch.send(HolderFrame::Write { terminal_id, data })
            .map_err(|_| anyhow!("holder IPC send failed"))
    }

    pub async fn resize(
        &self,
        terminal_id: String,
        cols: u16,
        rows: u16,
        pixel_width: Option<u16>,
        pixel_height: Option<u16>,
    ) -> Result<()> {
        let _ = self
            .call(|req_id| HolderFrame::Resize {
                req_id,
                terminal_id,
                cols,
                rows,
                pixel_width,
                pixel_height,
            })
            .await?;
        Ok(())
    }

    pub async fn signal(&self, terminal_id: String, signal: String) -> Result<()> {
        let _ = self
            .call(|req_id| HolderFrame::Signal {
                req_id,
                terminal_id,
                signal,
            })
            .await?;
        Ok(())
    }

    pub async fn kill(&self, terminal_id: String) -> Result<()> {
        let _ = self
            .call(|req_id| HolderFrame::Kill {
                req_id,
                terminal_id,
            })
            .await?;
        Ok(())
    }

    pub async fn attach_from_offset(&self, terminal_id: String, from_offset: u64) -> Result<()> {
        let _ = self
            .call(|req_id| HolderFrame::AttachFromOffset {
                req_id,
                terminal_id,
                from_offset,
            })
            .await?;
        Ok(())
    }

    pub async fn list_active(&self) -> Result<Vec<HolderActiveTerminal>> {
        let val = self
            .call(|req_id| HolderFrame::ListActive { req_id })
            .await?;
        Ok(serde_json::from_value(val)?)
    }

    pub async fn trigger_redraw(&self, terminal_id: String) -> Result<()> {
        let _ = self
            .call(|req_id| HolderFrame::TriggerRedraw {
                req_id,
                terminal_id,
            })
            .await?;
        Ok(())
    }
}
