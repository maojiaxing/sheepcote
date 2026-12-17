//! `sheepcote cloud [--with-local-worker]` subcommand.

use crate::cli::config::{load_config, spawn_sighup_reloader, CloudDiskReloader};
use anyhow::{anyhow, Context, Result};
use clap::Args;
use sheepcote_core::config::CloudRole;
use sheepcote_runtime::{CloudRuntime, WorkerRuntime};
use sheepcote_transport::herdr::{serve_herdr, HerdrConfig};
use sheepcote_transport::http::server::{build_tls_server_config, serve_http, HttpAppState};
use sheepcote_transport::ssh::server::{
    host_key_fingerprint, load_or_generate_host_key, serve_ssh,
};
use sheepcote_transport::{serve_local, DefaultTransportDialer};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::TcpListener;

#[derive(Debug, Args)]
pub struct CloudArgs {
    /// Mount an in-process `"local"` Worker (Standalone mode)
    #[arg(long)]
    pub with_local_worker: bool,
    /// Override Cloud state directory
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    /// Override SSH listen address
    #[arg(long)]
    pub ssh_listen: Option<String>,
    /// Override HTTP/WS or HTTPS/WSS listen address
    #[arg(long)]
    pub http_listen: Option<String>,
}

pub async fn run(config_path: Option<&Path>, args: CloudArgs) -> Result<()> {
    let mut cfg = load_config(config_path)?;
    if args.with_local_worker {
        cfg.cloud.role = CloudRole::Standalone;
    }
    if let Some(sd) = args.state_dir {
        cfg.cloud.state_dir = sd;
    }
    if let Some(ssh) = args.ssh_listen {
        cfg.cloud.ssh_listen = ssh;
    }
    if let Some(http) = args.http_listen {
        cfg.cloud.http_listen = http;
    }

    cfg.cloud.validate()?;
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
    if tls_cfg.is_none() {
        if !http_addr.ip().is_loopback() && !cfg.cloud.allow_insecure_http {
            return Err(anyhow!(
                "refusing plaintext HTTP/WebSocket on {http_addr}; configure TLS or set cloud.allow_insecure_http = true"
            ));
        }
        tracing::warn!(address = %http_addr, "HTTP/WebSocket is unencrypted; bearer tokens and traffic are sent in plaintext");
    }
    let ssh_host_key = load_or_generate_host_key(&cfg.cloud.ssh_host_key)?;
    let ssh_fp = host_key_fingerprint(&ssh_host_key);

    let dialer: Arc<dyn sheepcote_core::ports::TransportDialer> = Arc::new(DefaultTransportDialer);
    let cloud = CloudRuntime::start(cfg.cloud.clone(), Some(dialer), None).await?;

    let local_worker = if cfg.cloud.role == CloudRole::Standalone {
        let w = WorkerRuntime::new("local".to_string(), cfg.worker.clone(), None, None)?;
        let _ = w.terminals.reconcile_existing_holder().await;
        cloud.attach_local_worker(Arc::clone(&w));
        Some(w)
    } else {
        None
    };

    let reloader = Arc::new(CloudDiskReloader::new(
        config_path.map(Path::to_path_buf),
        Arc::clone(&cloud),
        local_worker,
    ));
    cloud.set_reloader(reloader.clone());
    spawn_sighup_reloader(reloader);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // 1. LocalTransport OpenRPC listener
    let local_dir = cfg.cloud.state_dir.clone();
    let cloud_local = Arc::clone(&cloud);
    let sd_local = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        if let Err(e) = serve_local(&local_dir, cloud_local.clone(), cloud_local, sd_local).await {
            tracing::error!(error = %e, "Cloud LocalTransport exited with error");
        }
    });

    // 2. Embedded russh SSH listener
    let ssh_listener = TcpListener::bind(&cfg.cloud.ssh_listen)
        .await
        .with_context(|| format!("failed binding SSH listen address {}", cfg.cloud.ssh_listen))?;
    let cloud_ssh = Arc::clone(&cloud);
    let sd_ssh = shutdown_rx.clone();
    let ssh_task = tokio::spawn(async move {
        if let Err(e) = serve_ssh(
            ssh_listener,
            ssh_host_key,
            cloud_ssh.clone(),
            cloud_ssh,
            sd_ssh,
        )
        .await
        {
            tracing::error!(error = %e, "Cloud SSH server exited with error");
        }
    });

    // 3. Embedded axum HTTP/WebSocket or HTTPS/WebSocket listener
    let http_state = HttpAppState {
        dispatcher: cloud.clone(),
        acceptor: cloud.clone(),
        authenticator: cloud.clone(),
        events: cloud.clone(),
        health: cloud.clone(),
    };
    let sd_http = shutdown_rx.clone();
    let http_task = tokio::spawn(async move {
        if let Err(e) = serve_http(http_listener, tls_cfg, http_state, sd_http).await {
            tracing::error!(error = %e, "Cloud HTTP server exited with error");
        }
    });

    // 4. Optional herdr-core compatible local Socket / Named Pipe listener
    let herdr_task = if cfg.herdr.enabled {
        if cfg.cloud.role != CloudRole::Standalone {
            tracing::warn!(
                "herdr compat endpoint is enabled on pure Cloud (no local worker); \
                 pass --with-local-worker or set cloud.role = \"standalone\" for local terminals"
            );
        }
        let herdr_cfg =
            HerdrConfig::from_compat_config_with_state_dir(&cfg.herdr, &cfg.cloud.state_dir);
        let cloud_herdr = Arc::clone(&cloud);
        let sd_herdr = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = serve_herdr(herdr_cfg, cloud_herdr.clone(), cloud_herdr, sd_herdr).await
            {
                tracing::error!(error = %e, "Cloud herdr compat listener exited with error");
            }
        }))
    } else {
        None
    };

    tracing::info!(
        role = cfg.cloud.role.as_str(),
        ssh = %cfg.cloud.ssh_listen,
        ssh_fingerprint = %ssh_fp,
        http = %format_args!("{http_scheme}://{http_addr}"),
        state_dir = %cfg.cloud.state_dir.display(),
        herdr_enabled = cfg.herdr.enabled,
        "sheepcote cloud started"
    );

    tokio::signal::ctrl_c().await?;
    tracing::info!("shutdown signal received; stopping sheepcote cloud");
    let _ = shutdown_tx.send(true);
    let _ = tokio::join!(local_task, ssh_task, http_task);
    if let Some(t) = herdr_task {
        let _ = t.await;
    }
    Ok(())
}
