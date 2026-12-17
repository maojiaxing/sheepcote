//! `sheepcote cloud <status|start|stop|restart|enable|disable>` and
//! `sheepcote worker <status|start|stop|restart|enable|disable>` CLI subcommands (§2.3, §3.1).

use crate::cli::config::{active_standard_paths, resolve_config_path, set_service_enabled_atomic};
use crate::cli::supervisor::ensure_supervisor_running;
use anyhow::Result;
use clap::{Args, Subcommand};
use sheepcote_runtime::{ManagedService, SupervisorClient};
use std::path::{Path, PathBuf};

#[derive(Debug, Args)]
pub struct ServiceArgs {
    #[command(subcommand)]
    pub action: ServiceAction,
}

#[derive(Debug, Subcommand)]
pub enum ServiceAction {
    /// Query service runtime status (read-only; never starts services)
    Status {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Start the service for the current supervision cycle without editing `sheepcote.toml`
    Start {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Stop the service for the current supervision cycle without editing `sheepcote.toml` or stopping Holder
    Stop {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Restart the service (also resets circuit breaker / backoff without editing `sheepcote.toml`)
    Restart {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Persist `enabled = true` in `sheepcote.toml` (user-level only; pass `--now` to also start immediately)
    Enable {
        #[arg(long)]
        now: bool,
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Persist `enabled = false` in `sheepcote.toml` (user-level only; pass `--now` to also stop immediately)
    Disable {
        #[arg(long)]
        now: bool,
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
}

pub async fn run(
    service: ManagedService,
    config_path: Option<&Path>,
    args: ServiceArgs,
) -> Result<()> {
    let mut paths = active_standard_paths()?;

    match args.action {
        ServiceAction::Status { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let client = SupervisorClient::new(paths.runtime_dir);
            let st = client.service_status(service).await?;
            println!("{}", serde_json::to_string_pretty(&st)?);
            Ok(())
        }
        ServiceAction::Start { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let cfg = resolve_config_path(config_path, &paths);
            let _ = ensure_supervisor_running(&paths, cfg.as_deref()).await?;
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            let res = client.service_start(service, Some(op_id)).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        ServiceAction::Stop { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            let res = client.service_stop(service, Some(op_id)).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        ServiceAction::Restart { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let cfg = resolve_config_path(config_path, &paths);
            let _ = ensure_supervisor_running(&paths, cfg.as_deref()).await?;
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            let res = client.service_restart(service, Some(op_id)).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        ServiceAction::Enable { now, runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let target_cfg = config_path
                .map(Path::to_path_buf)
                .unwrap_or_else(|| paths.config_file.clone());

            // Step 1: persist config first; if this fails, NEVER run `--now` (§2.3)
            set_service_enabled_atomic(&target_cfg, paths.mode, service, true)?;

            if !now {
                println!(
                    "{}",
                    serde_json::json!({
                        "service": service.as_str(),
                        "config_updated": true,
                        "enabled": true,
                        "config_path": target_cfg.display().to_string(),
                    })
                );
                return Ok(());
            }

            // Step 2: immediate start; report both results clearly if step 2 fails (§2.3)
            let immediate = async {
                let _ = ensure_supervisor_running(&paths, Some(&target_cfg)).await?;
                let client = SupervisorClient::new(paths.runtime_dir.clone());
                let op_id = format!("op-{}", ulid::Ulid::new());
                client.service_start(service, Some(op_id)).await
            }
            .await;

            match immediate {
                Ok(res) => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "service": service.as_str(),
                            "config_updated": true,
                            "enabled": true,
                            "immediate_action": "start",
                            "immediate_ok": true,
                            "result": res,
                        })
                    );
                    Ok(())
                }
                Err(e) => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "service": service.as_str(),
                            "config_updated": true,
                            "enabled": true,
                            "immediate_action": "start",
                            "immediate_ok": false,
                            "immediate_error": e.to_string(),
                        })
                    );
                    Err(e)
                }
            }
        }
        ServiceAction::Disable { now, runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let target_cfg = config_path
                .map(Path::to_path_buf)
                .unwrap_or_else(|| paths.config_file.clone());

            // Step 1: persist config first; if this fails, NEVER run `--now` (§2.3)
            set_service_enabled_atomic(&target_cfg, paths.mode, service, false)?;

            if !now {
                println!(
                    "{}",
                    serde_json::json!({
                        "service": service.as_str(),
                        "config_updated": true,
                        "enabled": false,
                        "config_path": target_cfg.display().to_string(),
                    })
                );
                return Ok(());
            }

            // Step 2: immediate stop; report both results clearly if step 2 fails (§2.3)
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            match client.service_stop(service, Some(op_id)).await {
                Ok(res) => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "service": service.as_str(),
                            "config_updated": true,
                            "enabled": false,
                            "immediate_action": "stop",
                            "immediate_ok": true,
                            "result": res,
                        })
                    );
                    Ok(())
                }
                Err(e) => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "service": service.as_str(),
                            "config_updated": true,
                            "enabled": false,
                            "immediate_action": "stop",
                            "immediate_ok": false,
                            "immediate_error": e.to_string(),
                        })
                    );
                    Err(e)
                }
            }
        }
    }
}
