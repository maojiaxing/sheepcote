//! Hidden internal service runners invoked directly by Supervisor on `sheepcote-runtime`:
//! - `_run-cloud`
//! - `_run-worker`
//! - `_run-holder`

use crate::cli::config::{
    default_hostname, load_config, spawn_sighup_reloader, CloudDiskReloader, WorkerDiskReloader,
};
use anyhow::{anyhow, Context, Result};
use bytes::BytesMut;
use clap::Args;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream, PrefixedStream};
use sheepcote_core::ports::TransportKind;
use sheepcote_proto::methods::FeatureFlag;
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest};
use sheepcote_runtime::holder::ring::DEFAULT_RING_CAPACITY;
use sheepcote_runtime::{
    run_holder_daemon_with_options, CloudRuntime, HolderDaemonOptions, RuntimeRecordGuard,
    ServiceLockGuard, ServiceRuntimeRecord, SupervisorClient, WorkerRuntime,
    DEFAULT_HOLDER_IDLE_TIMEOUT,
};
use sheepcote_transport::herdr::{serve_herdr, HerdrConfig};
use sheepcote_transport::http::server::{build_tls_server_config, serve_http, HttpAppState};
use sheepcote_transport::ssh::server::{
    host_key_fingerprint, load_or_generate_host_key, serve_ssh,
};
use sheepcote_transport::{
    serve_local_in_dir, DefaultTransportDialer, FramedStreamTransport, NodeTokenFile,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Args)]
pub struct RunCloudArgs {
    #[arg(long)]
    pub runtime_dir: PathBuf,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    #[arg(long)]
    pub generation: String,
    #[arg(long, default_value = env!("CARGO_PKG_VERSION"))]
    pub version: String,
    #[arg(long)]
    pub supervisor_pid: Option<u32>,
    #[arg(long)]
    pub supervisor_generation: Option<String>,
}

#[derive(Debug, Args)]
pub struct RunWorkerArgs {
    #[arg(long)]
    pub runtime_dir: PathBuf,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    #[arg(long)]
    pub machine_id: Option<String>,
    #[arg(long)]
    pub generation: String,
    #[arg(long, default_value = env!("CARGO_PKG_VERSION"))]
    pub version: String,
    #[arg(long)]
    pub supervisor_pid: Option<u32>,
    #[arg(long)]
    pub supervisor_generation: Option<String>,
    /// Connect to co-located Cloud over `<runtime_dir>/cloud.sock` as `machine_id = "local"` (§4.2)
    #[arg(long)]
    pub local_cloud: bool,
}

#[derive(Debug, Args)]
pub struct RunHolderArgs {
    #[arg(long)]
    pub runtime_dir: PathBuf,
    #[arg(long, default_value_t = DEFAULT_RING_CAPACITY)]
    pub ring_bytes: usize,
    #[arg(long)]
    pub idle_timeout_ms: Option<u64>,
    #[arg(long)]
    pub generation: String,
    #[arg(long, default_value = env!("CARGO_PKG_VERSION"))]
    pub version: String,
    #[arg(long)]
    pub supervisor_pid: Option<u32>,
    #[arg(long)]
    pub supervisor_generation: Option<String>,
}

async fn wait_for_termination_signal(mut shutdown_rx: tokio::sync::watch::Receiver<bool>) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = shutdown_rx.wait_for(|&v| v) => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::select! {
            _ = shutdown_rx.wait_for(|&v| v) => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
}

pub async fn run_cloud(config_path: Option<&Path>, args: RunCloudArgs) -> Result<()> {
    let _lock = ServiceLockGuard::acquire(&args.runtime_dir, "cloud")?;

    let mut cfg = match load_config(config_path) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "invalid configuration for cloud");
            std::process::exit(78);
        }
    };
    if let Some(sd) = args.state_dir {
        cfg.cloud.state_dir = sd;
    }
    if let Err(e) = cfg.cloud.validate() {
        tracing::error!(error = %e, "cloud config validation failed");
        std::process::exit(78);
    }

    let tls_cfg = cfg
        .cloud
        .tls_cert
        .as_deref()
        .zip(cfg.cloud.tls_key.as_deref())
        .map(|(cert, key)| build_tls_server_config(cert, key, cfg.cloud.mtls_ca.as_deref()))
        .transpose()?;
    let http_scheme = if tls_cfg.is_some() { "https" } else { "http" };
    let http_listener = TcpListener::bind(&cfg.cloud.http_listen)
        .await
        .with_context(|| {
            format!(
                "failed binding {http_scheme} listen address {}",
                cfg.cloud.http_listen
            )
        })?;
    let http_addr = http_listener.local_addr()?;
    if tls_cfg.is_none() && !http_addr.ip().is_loopback() && !cfg.cloud.allow_insecure_http {
        return Err(anyhow!(
            "refusing plaintext HTTP/WebSocket on {http_addr}; configure TLS or set cloud.allow_insecure_http = true"
        ));
    }

    let ssh_listener = TcpListener::bind(&cfg.cloud.ssh_listen)
        .await
        .with_context(|| format!("failed binding SSH listen address {}", cfg.cloud.ssh_listen))?;
    let ssh_host_key = load_or_generate_host_key(&cfg.cloud.ssh_host_key)?;
    let ssh_fp = host_key_fingerprint(&ssh_host_key);

    let dialer: Arc<dyn sheepcote_core::ports::TransportDialer> = Arc::new(DefaultTransportDialer);
    let cloud = CloudRuntime::start(cfg.cloud.clone(), Some(dialer), None).await?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    cloud.configure_managed(
        args.runtime_dir.clone(),
        args.generation.clone(),
        args.version.clone(),
        args.supervisor_pid,
        args.supervisor_generation.clone(),
        Some(shutdown_tx.clone()),
    );
    cloud.set_listener_health("local", true);
    cloud.set_listener_health("ssh", true);
    cloud.set_listener_health("http", true);

    let reloader = Arc::new(CloudDiskReloader::new(
        config_path.map(Path::to_path_buf),
        Arc::clone(&cloud),
    ));
    cloud.set_reloader(reloader.clone());
    spawn_sighup_reloader(reloader);

    // 1. LocalTransport Cloud OpenRPC listener (`cloud.sock`)
    let rdir_local = args.runtime_dir.clone();
    let cloud_local = Arc::clone(&cloud);
    let sd_local = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        if let Err(e) = serve_local_in_dir(
            &rdir_local,
            LocalEndpointKind::CloudRpc,
            cloud_local.clone(),
            cloud_local.clone(),
            sd_local.clone(),
        )
        .await
        {
            tracing::error!(error = %e, "Cloud LocalTransport exited with error");
        }
        if !*sd_local.borrow() {
            cloud_local.set_listener_health("local", false);
        }
    });

    // 2. Embedded SSH listener
    let cloud_ssh = Arc::clone(&cloud);
    let sd_ssh = shutdown_rx.clone();
    let ssh_task = tokio::spawn(async move {
        if let Err(e) = serve_ssh(
            ssh_listener,
            ssh_host_key,
            cloud_ssh.clone(),
            cloud_ssh.clone(),
            sd_ssh.clone(),
        )
        .await
        {
            tracing::error!(error = %e, "Cloud SSH server exited with error");
        }
        if !*sd_ssh.borrow() {
            cloud_ssh.set_listener_health("ssh", false);
        }
    });

    // 3. Embedded HTTP/WebSocket or HTTPS/WebSocket listener
    let http_state = HttpAppState {
        dispatcher: cloud.clone(),
        acceptor: cloud.clone(),
        authenticator: cloud.clone(),
        events: cloud.clone(),
        health: cloud.clone(),
    };
    let cloud_http = Arc::clone(&cloud);
    let sd_http = shutdown_rx.clone();
    let http_task = tokio::spawn(async move {
        if let Err(e) = serve_http(http_listener, tls_cfg, http_state, sd_http.clone()).await {
            tracing::error!(error = %e, "Cloud HTTP server exited with error");
        }
        if !*sd_http.borrow() {
            cloud_http.set_listener_health("http", false);
        }
    });

    // 4. Optional herdr-core compat listener
    let herdr_task = if cfg.herdr.enabled {
        cloud.set_listener_health("herdr", true);
        let herdr_cfg =
            HerdrConfig::from_compat_config_with_state_dir(&cfg.herdr, &cfg.cloud.state_dir);
        let cloud_herdr = Arc::clone(&cloud);
        let sd_herdr = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = serve_herdr(
                herdr_cfg,
                cloud_herdr.clone(),
                cloud_herdr.clone(),
                sd_herdr.clone(),
            )
            .await
            {
                tracing::error!(error = %e, "Cloud herdr compat listener exited with error");
            }
            if !*sd_herdr.borrow() {
                cloud_herdr.set_listener_health("herdr", false);
            }
        }))
    } else {
        None
    };

    // Publish atomic `cloud.json` once listeners are bound
    let endpoint = args
        .runtime_dir
        .join(LocalEndpointKind::CloudRpc.unix_filename())
        .to_string_lossy()
        .into_owned();
    let rec = ServiceRuntimeRecord::for_current_process(
        "cloud",
        args.generation,
        args.version,
        true,
        args.supervisor_pid,
        args.supervisor_generation,
        Some(endpoint),
    );
    let _rec_guard = RuntimeRecordGuard::write(&args.runtime_dir, &rec)?;

    tracing::info!(
        ssh = %cfg.cloud.ssh_listen,
        ssh_fingerprint = %ssh_fp,
        http = %format_args!("{http_scheme}://{http_addr}"),
        state_dir = %cfg.cloud.state_dir.display(),
        "managed sheepcote cloud started"
    );

    wait_for_termination_signal(shutdown_rx).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::join!(local_task, ssh_task, http_task);
    if let Some(t) = herdr_task {
        let _ = t.await;
    }
    cloud.shutdown();
    Ok(())
}

pub async fn run_worker(config_path: Option<&Path>, args: RunWorkerArgs) -> Result<()> {
    let _lock = ServiceLockGuard::acquire(&args.runtime_dir, "worker")?;

    let mut cfg = match load_config(config_path) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "invalid configuration for worker");
            std::process::exit(78);
        }
    };
    if let Some(sd) = args.state_dir {
        cfg.worker.state_dir = sd;
    }
    if let Err(e) = cfg.worker.validate() {
        tracing::error!(error = %e, "worker config validation failed");
        std::process::exit(78);
    }

    let token_path = cfg.worker.state_dir.join("node_token.json");
    let has_token = token_path.exists();
    let machine_id = if let Some(mid) = args.machine_id {
        mid
    } else if args.local_cloud {
        "local".to_string()
    } else if has_token {
        let raw = std::fs::read_to_string(&token_path)?;
        let tok: NodeTokenFile = serde_json::from_str(&raw)?;
        tok.machine_id
    } else {
        default_hostname()
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let sup_client = SupervisorClient::new(args.runtime_dir.clone());
    let worker = WorkerRuntime::new_managed(
        machine_id.clone(),
        cfg.worker.clone(),
        args.runtime_dir.clone(),
        args.generation.clone(),
        args.version.clone(),
        sup_client,
        args.supervisor_pid,
        args.supervisor_generation.clone(),
        Some(shutdown_tx.clone()),
    )?;

    let reloader = Arc::new(WorkerDiskReloader::new(
        config_path.map(Path::to_path_buf),
        Arc::clone(&worker),
    ));
    worker.set_reloader(reloader.clone());
    spawn_sighup_reloader(reloader);

    // §3.1.4: Proactively reconcile any existing Holder on startup (even offline without Cloud!).
    // Missing Holder is normal and does not spawn one or block Worker readiness.
    let _ = worker.reconcile_holder_on_startup().await;

    // 1. Worker LocalTransport OpenRPC endpoint (`worker.sock`)
    let rdir_local = args.runtime_dir.clone();
    let w_local = Arc::clone(&worker);
    let sd_local = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        if let Err(e) = serve_local_in_dir(
            &rdir_local,
            LocalEndpointKind::WorkerRpc,
            w_local.clone(),
            w_local,
            sd_local,
        )
        .await
        {
            tracing::error!(error = %e, "Worker LocalTransport exited");
        }
    });

    // 2. Standalone local Cloud registration loop over `cloud.sock` (`machine_id = "local"`, §4.2)
    let local_cloud_task = if args.local_cloud {
        let w_lc = Arc::clone(&worker);
        let rdir_lc = args.runtime_dir.clone();
        let sd_lc = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            run_local_cloud_registration_loop(w_lc, rdir_lc, sd_lc).await;
        }))
    } else {
        None
    };

    // 3. Outbound reverse tunnel loop if enrolled with a remote Cloud
    let tunnel_task = if has_token && !args.local_cloud {
        let w_tun = Arc::clone(&worker);
        let sd_tun = shutdown_rx.clone();
        let dialer: Arc<dyn sheepcote_core::ports::TransportDialer> =
            Arc::new(DefaultTransportDialer);
        Some(tokio::spawn(async move {
            w_tun.run_reverse_tunnel_loop(dialer, sd_tun).await;
        }))
    } else {
        None
    };

    // Publish atomic `worker.json` once LocalTransport is live
    let endpoint = args
        .runtime_dir
        .join(LocalEndpointKind::WorkerRpc.unix_filename())
        .to_string_lossy()
        .into_owned();
    let rec = ServiceRuntimeRecord::for_current_process(
        "worker",
        args.generation,
        args.version,
        true,
        args.supervisor_pid,
        args.supervisor_generation,
        Some(endpoint),
    );
    let _rec_guard = RuntimeRecordGuard::write(&args.runtime_dir, &rec)?;

    tracing::info!(
        machine_id = %machine_id,
        state_dir = %cfg.worker.state_dir.display(),
        local_cloud = args.local_cloud,
        "managed sheepcote worker started"
    );

    wait_for_termination_signal(shutdown_rx).await;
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

/// Connects managed Standalone Worker to local Cloud over `<runtime_dir>/cloud.sock`,
/// upgrades Plain -> Framed via `system.hello`, and registers `machine_id = "local"` (§4.2).
///
/// Cloud absence never kills or blocks Worker; retries smoothly with bounded backoff.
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

/// Connects to `<runtime_dir>/cloud.sock`, sends Plain `system.hello { framed_binary }`,
/// reads the NDJSON reply, and wraps the stream + leftover prefix as `FramedStreamTransport`.
async fn dial_local_cloud_framed(
    runtime_dir: &Path,
) -> Result<Box<dyn sheepcote_core::ports::SessionTransport>> {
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
                    return Ok(Box::new(FramedStreamTransport::new(
                        TransportKind::Local,
                        prefixed,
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

pub async fn run_holder(args: RunHolderArgs) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let sd_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        let (_keep_tx, dummy_rx) = tokio::sync::watch::channel(false);
        wait_for_termination_signal(dummy_rx).await;
        let _ = sd_tx.send(true);
    });

    let opts = HolderDaemonOptions {
        runtime_dir: args.runtime_dir,
        ring_capacity: args.ring_bytes,
        idle_timeout: args
            .idle_timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_HOLDER_IDLE_TIMEOUT),
        generation: args.generation,
        version: args.version,
        managed: true,
        supervisor_pid: args.supervisor_pid,
        supervisor_generation: args.supervisor_generation,
    };
    run_holder_daemon_with_options(opts, shutdown_rx).await
}
