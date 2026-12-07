//! Hidden `sheepcote holder` subcommand (network-free per-node PTY daemon).

use anyhow::Result;
use clap::Args;
use sheepcote_holder::ring::DEFAULT_RING_CAPACITY;
use std::path::PathBuf;

#[derive(Debug, Args)]
pub struct HolderArgs {
    /// Worker state directory owning `<runtime_dir>/holder.lock` & holder IPC endpoint
    #[arg(long)]
    pub state_dir: PathBuf,
    /// Per-terminal ring buffer size in bytes (default 2 MiB)
    #[arg(long, default_value_t = DEFAULT_RING_CAPACITY)]
    pub ring_bytes: usize,
}

pub async fn run(args: HolderArgs) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });
    sheepcote_holder::run_holder_daemon(&args.state_dir, args.ring_bytes, shutdown_rx).await
}
