//! `sheepcote core` Worker daemon subcommand (zero inbound network listeners).

use crate::cli::config::{load_config, spawn_sighup_reloader, WorkerDiskReloader};
use anyhow::Result;
use clap::Args;
use sheepcote_runtime::WorkerRuntime;
use sheepcote_transport::{serve_local, DefaultTransportDialer, NodeTokenFile};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug, Args)]
pub struct CoreArgs {
    /// Override worker machine_id (defaults to node_token.json or hostname)
    #[arg(long)]
    pub machine_id: Option<String>,
    /// Override worker state directory
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

pub async fn run(config_path: Option<&Path>, args: CoreArgs) -> Result<()> {
    let mut cfg = load_config(config_path)?;
    if let Some(sd) = args.state_dir {
        cfg.worker.state_dir = sd;
    }

    let token_path = cfg.worker.state_dir.join("node_token.json");
    let has_token = token_path.exists();
    let machine_id = if let Some(mid) = args.machine_id {
        mid
    } else if has_token {
        let raw = std::fs::read_to_string(&token_path)?;
        let tok: NodeTokenFile = serde_json::from_str(&raw)?;
        tok.machine_id
    } else {
        default_hostname()
    };

    let worker = WorkerRuntime::new(machine_id.clone(), cfg.worker.clone(), None, None)?;
    let reloader = Arc::new(WorkerDiskReloader::new(
        config_path.map(Path::to_path_buf),
        Arc::clone(&worker),
    ));
    worker.set_reloader(reloader.clone());
    spawn_sighup_reloader(reloader);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // LocalTransport OpenRPC endpoint (used by local CLI and `--via` `connect --stdio`)
    let local_dir = cfg.worker.state_dir.clone();
    let w_local = Arc::clone(&worker);
    let sd_local = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        if let Err(e) = serve_local(&local_dir, w_local.clone(), w_local, sd_local).await {
            tracing::error!(error = %e, "Worker LocalTransport exited");
        }
    });

    // Outbound reverse tunnel loop (SSH, WS or WSS based on node_token.json)
    let tunnel_task = if has_token {
        let w_tun = Arc::clone(&worker);
        let sd_tun = shutdown_rx.clone();
        let dialer: Arc<dyn sheepcote_core::ports::TransportDialer> =
            Arc::new(DefaultTransportDialer);
        Some(tokio::spawn(async move {
            w_tun.run_reverse_tunnel_loop(dialer, sd_tun).await;
        }))
    } else {
        tracing::info!(
            machine_id = %machine_id,
            "no node_token.json found; running Worker LocalTransport only (suitable for --via)"
        );
        None
    };

    tracing::info!(
        machine_id = %machine_id,
        state_dir = %cfg.worker.state_dir.display(),
        "sheepcote core started (zero inbound network listeners)"
    );

    tokio::signal::ctrl_c().await?;
    let _ = shutdown_tx.send(true);
    let _ = local_task.await;
    if let Some(t) = tunnel_task {
        let _ = t.await;
    }
    Ok(())
}

pub fn default_hostname() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "worker-node".to_string())
}
