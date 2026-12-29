//! Embeddable Worker daemon runner (`run_worker_daemon` / `run_worker_daemon_with_options`).
//!
//! Mirrors `holder::daemon::run_holder_daemon` so external host binaries (such as `ewe` or
//! custom services) can run a complete local/supervised Worker daemon (`worker.lock`,
//! `worker.json`, `worker.sock` Plain + Framed OpenRPC, optional co-located Cloud registration,
//! and optional remote Cloud reverse tunnel) directly from `sheepcote-runtime` without
//! depending on the `sheepcote` CLI crate.

use crate::holder::HolderEnsurer;
use crate::runtime_record::{RuntimeRecordGuard, ServiceLockGuard, ServiceRuntimeRecord};
use crate::services::router::WorkerRuntime;
use crate::supervisor::SupervisorClient;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bytes::BytesMut;
use futures::{SinkExt, StreamExt};
use sheepcote_core::config::WorkerConfig;
use sheepcote_core::local_transport::{
    LocalEndpointKind, LocalListener, LocalPeerCred, LocalStream, PrefixedStream,
};
use sheepcote_core::ports::{
    CallContext, ConfigReloader, FrameReader, FrameWriter, PrincipalRecord, RpcDispatcher,
    SessionAcceptor, SessionTransport, TransportDialer, TransportKind,
};
use sheepcote_proto::frame::{Frame, FrameCodec};
use sheepcote_proto::methods::{FeatureFlag, HelloParams};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcId, RpcMessage, RpcRequest, RpcResponse};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Optional callback invoked once `WorkerRuntime` is constructed (e.g. to attach disk reloaders
/// or `SIGHUP` handlers before serving requests).
pub type OnWorkerReadyHook = Arc<dyn Fn(&Arc<WorkerRuntime>) + Send + Sync>;

/// Configuration for running the Worker daemon.
#[derive(Clone)]
pub struct WorkerDaemonOptions {
    /// Logical machine identifier (e.g. `"local"`, hostname, or enrolled node ID).
    pub machine_id: String,
    /// Validated Worker configuration.
    pub config: WorkerConfig,
    /// Directory owning `worker.lock`, `worker.json`, `worker.sock`, and sibling sockets.
    pub runtime_dir: PathBuf,
    /// Unique generation identifier for this Worker instance.
    pub generation: String,
    /// Runtime version string recorded in `worker.json` and `system.status`.
    pub version: String,
    /// True when launched under Supervisor management (strict `worker_sessions.redb` lock and
    /// verified Supervisor lifecycle control).
    pub managed: bool,
    /// Optional PID of the Supervisor that launched this Worker.
    pub supervisor_pid: Option<u32>,
    /// Optional generation of the Supervisor that launched this Worker.
    pub supervisor_generation: Option<String>,
    /// Optional pluggable `HolderEnsurer` (defaults to `SupervisorClient::new(runtime_dir)` when
    /// `managed == true` and this field is `None`).
    pub holder_ensurer: Option<Arc<dyn HolderEnsurer>>,
    /// Optional `ConfigReloader` wired into `WorkerRuntime` for `system.reload`.
    pub reloader: Option<Arc<dyn ConfigReloader>>,
    /// When true, connects to co-located Cloud over `<runtime_dir>/cloud.sock` as `machine_id = "local"`.
    pub connect_local_cloud: bool,
    /// Optional outbound reverse-tunnel dialer used when `<state_dir>/node_token.json` exists
    /// and `connect_local_cloud` is false.
    pub remote_dialer: Option<Arc<dyn TransportDialer>>,
    /// Optional hook invoked right after `WorkerRuntime` creation.
    pub on_ready: Option<OnWorkerReadyHook>,
}

impl WorkerDaemonOptions {
    /// Builds default Supervisor-managed Worker options bound to `runtime_dir`.
    pub fn for_runtime_dir(
        machine_id: impl Into<String>,
        config: WorkerConfig,
        runtime_dir: PathBuf,
    ) -> Self {
        Self {
            machine_id: machine_id.into(),
            config,
            runtime_dir,
            generation: format!("worker-{}", ulid::Ulid::new()),
            version: env!("CARGO_PKG_VERSION").to_string(),
            managed: true,
            supervisor_pid: None,
            supervisor_generation: None,
            holder_ensurer: None,
            reloader: None,
            connect_local_cloud: false,
            remote_dialer: None,
            on_ready: None,
        }
    }

    /// Builds Mode B embedded Worker daemon options with a custom `HolderEnsurer`
    /// (such as `EmbeddedHolderEnsurer`) and zero external Supervisor requirement.
    pub fn for_embedded(
        machine_id: impl Into<String>,
        config: WorkerConfig,
        runtime_dir: PathBuf,
        holder_ensurer: Arc<dyn HolderEnsurer>,
    ) -> Self {
        Self {
            machine_id: machine_id.into(),
            config,
            runtime_dir,
            generation: format!("worker-{}", ulid::Ulid::new()),
            version: env!("CARGO_PKG_VERSION").to_string(),
            managed: false,
            supervisor_pid: None,
            supervisor_generation: None,
            holder_ensurer: Some(holder_ensurer),
            reloader: None,
            connect_local_cloud: false,
            remote_dialer: None,
            on_ready: None,
        }
    }
}

/// Runs the Worker daemon with standard options until `shutdown` becomes `true` (or `system.shutdown`).
pub async fn run_worker_daemon(
    machine_id: impl Into<String>,
    config: WorkerConfig,
    runtime_dir: PathBuf,
    holder_ensurer: Option<Arc<dyn HolderEnsurer>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut opts = WorkerDaemonOptions::for_runtime_dir(machine_id, config, runtime_dir);
    if let Some(ensurer) = holder_ensurer {
        opts.holder_ensurer = Some(ensurer);
    }
    run_worker_daemon_with_options(opts, shutdown).await
}

/// Runs the Worker daemon with full options until `shutdown` becomes `true` or `system.shutdown` fires.
///
/// Lifecycle sequence:
/// 1. Acquires exclusive non-inheritable `worker.lock`.
/// 2. Initializes `WorkerRuntime` (reconciling any surviving Holder without spawning one).
/// 3. Binds `LocalTransport` (`worker.sock` / Named Pipe) for Plain + Framed OpenRPC.
/// 4. Optionally spawns local Cloud registration loop (`cloud.sock`) or remote reverse tunnel loop.
/// 5. Atomically writes `worker.json` once `worker.sock` is live.
/// 6. On shutdown, cleanly drains tasks and disconnects from Holder without killing live PTYs.
pub async fn run_worker_daemon_with_options(
    opts: WorkerDaemonOptions,
    mut external_shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let _lock = ServiceLockGuard::acquire(&opts.runtime_dir, "worker")?;
    opts.config.validate()?;

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(*external_shutdown.borrow());
    let ensurer: Option<Arc<dyn HolderEnsurer>> =
        opts.holder_ensurer.or_else(|| {
            if opts.managed {
                Some(Arc::new(SupervisorClient::new(opts.runtime_dir.clone()))
                    as Arc<dyn HolderEnsurer>)
            } else {
                None
            }
        });

    let worker = WorkerRuntime::new_for_daemon(
        opts.machine_id.clone(),
        opts.config.clone(),
        opts.runtime_dir.clone(),
        ensurer,
        opts.generation.clone(),
        opts.version.clone(),
        opts.managed,
        opts.supervisor_pid,
        opts.supervisor_generation.clone(),
        Some(shutdown_tx.clone()),
    )?;

    if let Some(reloader) = opts.reloader {
        worker.set_reloader(reloader);
    }
    if let Some(ref on_ready) = opts.on_ready {
        on_ready(&worker);
    }

    // Proactively reconcile any existing Holder on startup (even offline without Cloud).
    let _ = worker.reconcile_holder_on_startup().await;

    // Bind `worker.sock` BEFORE publishing `worker.json` so readiness checks never race.
    let listener = LocalListener::bind_in_dir(&opts.runtime_dir, LocalEndpointKind::WorkerRpc)
        .with_context(|| {
            format!(
                "failed binding Worker LocalTransport in {}",
                opts.runtime_dir.display()
            )
        })?;

    #[cfg(unix)]
    let endpoint_str = listener.socket_path().to_string_lossy().into_owned();
    #[cfg(windows)]
    let endpoint_str = listener.pipe_name().to_string();

    // 1. Worker LocalTransport OpenRPC endpoint (`worker.sock`)
    let w_local = Arc::clone(&worker);
    let sd_local = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        if let Err(e) = serve_local_listener(listener, w_local.clone(), w_local, sd_local).await {
            tracing::error!(error = %e, "Worker LocalTransport exited");
        }
    });

    // 2. Standalone local Cloud registration loop over `cloud.sock` (`machine_id = "local"`)
    let local_cloud_task = if opts.connect_local_cloud {
        let w_lc = Arc::clone(&worker);
        let rdir_lc = opts.runtime_dir.clone();
        let sd_lc = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            run_local_cloud_registration_loop(w_lc, rdir_lc, sd_lc).await;
        }))
    } else {
        None
    };

    // 3. Optional outbound reverse tunnel loop if enrolled with a remote Cloud
    let has_token = opts.config.state_dir.join("node_token.json").exists();
    let tunnel_task = if has_token && !opts.connect_local_cloud {
        opts.remote_dialer.map(|dialer| {
            let w_tun = Arc::clone(&worker);
            let sd_tun = shutdown_rx.clone();
            tokio::spawn(async move {
                w_tun.run_reverse_tunnel_loop(dialer, sd_tun).await;
            })
        })
    } else {
        None
    };

    // Publish atomic `worker.json` once LocalTransport is live
    let rec = ServiceRuntimeRecord::for_current_process(
        "worker",
        opts.generation,
        opts.version,
        opts.managed,
        opts.supervisor_pid,
        opts.supervisor_generation,
        Some(endpoint_str),
    );
    let _rec_guard = RuntimeRecordGuard::write(&opts.runtime_dir, &rec)?;

    tracing::info!(
        machine_id = %opts.machine_id,
        state_dir = %opts.config.state_dir.display(),
        local_cloud = opts.connect_local_cloud,
        managed = opts.managed,
        "sheepcote worker daemon started"
    );

    // Wait for either external shutdown or in-band `system.shutdown`
    let mut internal_rx = shutdown_rx.clone();
    tokio::select! {
        _ = external_shutdown.wait_for(|&v| v) => {}
        _ = internal_rx.wait_for(|&v| v) => {}
    }

    let _ = shutdown_tx.send(true);
    let _ = local_task.await;
    if let Some(t) = local_cloud_task {
        let _ = t.await;
    }
    if let Some(t) = tunnel_task {
        let _ = t.await;
    }
    // Preserve Holder PTYs on Worker stop (disconnect only, never Kill)
    worker.terminals.shutdown();
    Ok(())
}

// ============================================================================
// LocalTransport Plain -> Framed OpenRPC server (zero sheepcote-transport dep)
// ============================================================================

struct LocalFramedTransport<R, W> {
    kind: TransportKind,
    reader: R,
    writer: W,
    peer_cred: Option<LocalPeerCred>,
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>
    LocalFramedTransport<tokio::io::ReadHalf<S>, tokio::io::WriteHalf<S>>
{
    fn new(kind: TransportKind, stream: S, peer_cred: Option<LocalPeerCred>) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        Self {
            kind,
            reader,
            writer,
            peer_cred,
        }
    }
}

struct LocalFrameReader<R> {
    framed: FramedRead<R, FrameCodec>,
}

#[async_trait]
impl<R: AsyncRead + Unpin + Send + 'static> FrameReader for LocalFrameReader<R> {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        match self.framed.next().await {
            Some(Ok(f)) => Ok(Some(f)),
            Some(Err(e)) => Err(e.into()),
            None => Ok(None),
        }
    }
}

struct LocalFrameWriter<W> {
    framed: FramedWrite<W, FrameCodec>,
}

#[async_trait]
impl<W: AsyncWrite + Unpin + Send + 'static> FrameWriter for LocalFrameWriter<W> {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        self.framed.feed(frame).await?;
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.framed.flush().await?;
        Ok(())
    }
}

impl<R, W> SessionTransport for LocalFramedTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn peer_credentials(&self) -> Option<LocalPeerCred> {
        self.peer_cred
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        (
            Box::new(LocalFrameReader {
                framed: FramedRead::new(self.reader, FrameCodec::new()),
            }),
            Box::new(LocalFrameWriter {
                framed: FramedWrite::new(self.writer, FrameCodec::new()),
            }),
        )
    }
}

async fn serve_local_listener(
    listener: LocalListener,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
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
                        let d = Arc::clone(&dispatcher);
                        let a = Arc::clone(&acceptor);
                        let mut conn_sd = shutdown.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                res = handle_local_connection(stream, d, a) => {
                                    if let Err(e) = res {
                                        tracing::debug!(error = %e, "Worker LocalTransport connection ended");
                                    }
                                }
                                _ = conn_sd.wait_for(|&v| v) => {}
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "Worker LocalTransport accept error");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
    Ok(())
}

async fn handle_local_connection(
    mut stream: LocalStream,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
) -> Result<()> {
    let peer_cred = stream.peer_credentials().ok();
    let principal = PrincipalRecord::local_admin();
    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    loop {
        if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
            let line = buf.split_to(nl_pos + 1);
            let trimmed = line.as_ref().trim_ascii();
            if trimmed.is_empty() {
                continue;
            }

            let msg = match RpcMessage::parse_slice(trimmed) {
                Ok(m) => m,
                Err(err) => {
                    let resp = RpcResponse::err(None, err);
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                    continue;
                }
            };

            match msg {
                RpcMessage::Request(req) => {
                    let wants_framed = if req.method == "system.hello" {
                        serde_json::from_value::<HelloParams>(sheepcote_proto::rpc::strip_meta(
                            &req.params,
                        ))
                        .map(|h| h.wants_framed())
                        .unwrap_or(false)
                    } else {
                        false
                    };

                    let mut ctx = CallContext::new(principal.clone(), TransportKind::Local, 0);
                    ctx.is_framed = false;
                    if let Some(cred) = peer_cred {
                        ctx.peer_pid = cred.pid;
                        ctx.peer_uid = cred.uid;
                    }
                    let resp = dispatcher.dispatch(&ctx, req).await;
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;

                    if wants_framed && resp.error.is_none() {
                        let prefixed = PrefixedStream::new(buf, stream);
                        let transport = Box::new(LocalFramedTransport::new(
                            TransportKind::Local,
                            prefixed,
                            peer_cred,
                        ));
                        acceptor.accept_session(principal, transport).await;
                        return Ok(());
                    }
                }
                RpcMessage::Notification(_) => {}
                RpcMessage::Response(_) => {
                    let resp = RpcResponse::err(
                        None,
                        RpcError::from_kind(
                            ErrorKind::InvalidParams,
                            "unexpected response on LocalTransport Plain listener",
                        ),
                    );
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                }
            }
            continue;
        }

        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > sheepcote_proto::frame::MAX_CH0_FRAME_LEN {
            return Err(anyhow!(
                "Plain LocalTransport line exceeded maximum allowed size"
            ));
        }
    }
}

/// Connects Standalone Worker to local Cloud over `<runtime_dir>/cloud.sock`,
/// upgrades Plain -> Framed via `system.hello`, and registers `machine_id = "local"`.
async fn run_local_cloud_registration_loop(
    worker: Arc<WorkerRuntime>,
    runtime_dir: PathBuf,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let backoffs = [250u64, 500, 1000, 2000, 5000];
    let mut attempt = 0usize;

    loop {
        if *shutdown.borrow() {
            break;
        }
        match dial_local_cloud_framed(&runtime_dir).await {
            Ok(transport) => {
                attempt = 0;
                match worker
                    .register_over_framed_transport(transport, Some("local"))
                    .await
                {
                    Ok(sess) => loop {
                        if sess.is_closed() || *shutdown.borrow() {
                            worker.stop_inbox_bridges();
                            sess.close();
                            break;
                        }
                        tokio::select! {
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    worker.stop_inbox_bridges();
                                    sess.close();
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                        }
                    },
                    Err(e) => {
                        tracing::debug!(error = %e, "standalone local Cloud registration failed");
                    }
                }
            }
            Err(_) => {
                // Cloud offline is normal; Worker keeps serving local clients offline
            }
        }

        if *shutdown.borrow() {
            break;
        }
        let delay = backoffs[attempt.min(backoffs.len() - 1)];
        attempt = attempt.saturating_add(1);
        tokio::select! {
            _ = shutdown.changed() => {}
            _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
        }
    }
}

async fn dial_local_cloud_framed(runtime_dir: &Path) -> Result<Box<dyn SessionTransport>> {
    let mut stream = LocalStream::connect_in_dir(runtime_dir, LocalEndpointKind::CloudRpc).await?;
    let hello = RpcRequest::new(
        RpcId::Number(1),
        "system.hello",
        serde_json::json!({
            "client_name": "local-worker",
            "protocol_generation": 1,
            "features": [
                FeatureFlag::FramedBinary,
                FeatureFlag::AutomaticInput,
                FeatureFlag::ResizeNotifications,
                FeatureFlag::ReverseTunnel,
                FeatureFlag::ExecStderrFrame
            ]
        }),
    );
    let mut line = serde_json::to_vec(&hello)?;
    line.push(b'\n');
    stream.write_all(&line).await?;
    stream.flush().await?;

    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(nl) = buf.iter().position(|&b| b == b'\n') {
            let reply = buf.split_to(nl + 1);
            let msg = RpcMessage::parse_slice(reply.as_ref().trim_ascii())
                .map_err(|e| anyhow!("invalid local Cloud hello response: {e}"))?;
            match msg {
                RpcMessage::Response(resp) if resp.error.is_none() => {
                    let prefixed = PrefixedStream::new(buf, stream);
                    return Ok(Box::new(LocalFramedTransport::new(
                        TransportKind::Local,
                        prefixed,
                        None,
                    )));
                }
                RpcMessage::Response(resp) => {
                    return Err(anyhow!("local Cloud hello rejected: {:?}", resp.error));
                }
                _ => return Err(anyhow!("unexpected non-response to local Cloud hello")),
            }
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(anyhow!("EOF waiting for local Cloud hello response"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt, BufReader};

    #[tokio::test]
    async fn run_worker_daemon_serves_local_openrpc_writes_record_and_shuts_down() {
        let dir = TempDir::new().unwrap();
        let rdir = dir.path().join("run");
        let cfg = WorkerConfig {
            state_dir: dir.path().join("worker-state"),
            ..Default::default()
        };

        let opts = WorkerDaemonOptions::for_runtime_dir("test-worker", cfg, rdir.clone());
        let expected_gen = opts.generation.clone();
        let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);

        let task = tokio::spawn(run_worker_daemon_with_options(opts, sd_rx));

        // Wait for worker.json and worker.sock readiness
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&rdir, "worker") {
                if rec.generation == expected_gen {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        // Call `system.status` over worker.sock
        let stream = LocalStream::connect_in_dir(&rdir, LocalEndpointKind::WorkerRpc)
            .await
            .unwrap();
        let (r, mut w) = tokio::io::split(stream);
        let req = RpcRequest::new(RpcId::Number(1), "system.status", serde_json::json!({}));
        let mut line = serde_json::to_vec(&req).unwrap();
        line.push(b'\n');
        w.write_all(&line).await.unwrap();
        w.flush().await.unwrap();

        let mut reader = BufReader::new(r);
        let mut resp_line = String::new();
        reader.read_line(&mut resp_line).await.unwrap();
        let RpcMessage::Response(resp) =
            RpcMessage::parse_slice(resp_line.trim().as_bytes()).unwrap()
        else {
            panic!("expected RpcResponse");
        };
        assert!(resp.error.is_none());
        let res = resp.result.unwrap();
        assert_eq!(res["role"], "worker");
        assert_eq!(res["generation"], expected_gen);

        let _ = sd_tx.send(true);
        task.await.unwrap().unwrap();
        assert!(ServiceRuntimeRecord::read_from(&rdir, "worker")
            .unwrap()
            .is_none());
    }
}
