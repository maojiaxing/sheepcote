//! `sheepcote supervisor <start|status|restart|stop|enable|disable>` CLI subcommands (§3.1, §3.4).

use crate::cli::config::{active_standard_paths, resolve_config_path};
use anyhow::{anyhow, Context, Result};
use clap::{Args, Subcommand};
use sheepcote_runtime::supervisor::daemon::{run_supervisor_daemon, SupervisorDaemonOptions};
use sheepcote_runtime::{InstallMode, ShutdownIntent, StandardPaths, SupervisorClient};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

#[derive(Debug, Args)]
pub struct SupervisorArgs {
    #[command(subcommand)]
    pub action: SupervisorAction,
}

#[derive(Debug, Subcommand)]
pub enum SupervisorAction {
    /// Start the single-machine Supervisor (foreground with `--foreground`, or background on-demand)
    Start {
        /// Run Supervisor in the foreground (used by systemd/launchd or manual debugging)
        #[arg(long)]
        foreground: bool,
        /// Optional custom runtime directory override (development / testing)
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Query Supervisor, Cloud, Worker, Holder, and Update status (read-only; never starts services)
    Status {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Restart only the Supervisor process (business services and Holder keep running)
    Restart {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Gracefully stop Worker, Cloud, and Supervisor (Holder keeps live PTYs alive)
    Stop {
        #[arg(long, hide = true)]
        runtime_dir: Option<PathBuf>,
    },
    /// Register OS service autostart (systemd / launchd / Windows Service)
    Enable,
    /// Unregister OS service autostart
    Disable,
}

pub async fn run(config_path: Option<&Path>, args: SupervisorArgs) -> Result<()> {
    let mut paths = active_standard_paths()?;

    match args.action {
        SupervisorAction::Start {
            foreground,
            runtime_dir,
        } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let effective_cfg = resolve_config_path(config_path, &paths);
            if foreground {
                run_foreground_supervisor(paths, effective_cfg).await
            } else {
                let status = ensure_supervisor_running(&paths, effective_cfg.as_deref()).await?;
                println!("{}", serde_json::to_string_pretty(&status)?);
                Ok(())
            }
        }
        SupervisorAction::Status { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let client = SupervisorClient::new(paths.runtime_dir);
            let status = client.status().await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
            Ok(())
        }
        SupervisorAction::Restart { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            let res = client.restart(Some(op_id)).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        SupervisorAction::Stop { runtime_dir } => {
            if let Some(rdir) = runtime_dir {
                paths.runtime_dir = rdir;
            }
            let client = SupervisorClient::new(paths.runtime_dir);
            let op_id = format!("op-{}", ulid::Ulid::new());
            let res = client.stop(Some(op_id), Some(ShutdownIntent::Stop)).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
            Ok(())
        }
        SupervisorAction::Enable => enable_os_autostart(&paths),
        SupervisorAction::Disable => disable_os_autostart(&paths),
    }
}

async fn run_foreground_supervisor(
    paths: StandardPaths,
    config_path: Option<PathBuf>,
) -> Result<()> {
    let mut opts = SupervisorDaemonOptions::for_paths(paths, config_path);
    if let Ok(exe) = std::env::current_exe() {
        opts.fallback_runtime_bin = Some(exe);
    }

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = signal(SignalKind::terminate()).ok();
            let mut sigint = signal(SignalKind::interrupt()).ok();
            tokio::select! {
                _ = async {
                    if let Some(ref mut s) = sigterm { s.recv().await; } else { std::future::pending::<()>().await; }
                } => {}
                _ = async {
                    if let Some(ref mut s) = sigint { s.recv().await; } else { std::future::pending::<()>().await; }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        let _ = shutdown_tx.send(true);
    });

    let _reason = run_supervisor_daemon(opts, shutdown_rx).await?;
    Ok(())
}

/// Ensures the single-machine Supervisor is running and returns its live status (§3.1.1).
///
/// - If Supervisor is already reachable on `supervisor.sock`, returns its status directly.
/// - Otherwise spawns a detached foreground Supervisor process (using current `sheepcote-runtime`
///   executable) and waits for readiness; concurrent callers converge on the single lock holder.
pub async fn ensure_supervisor_running(
    paths: &StandardPaths,
    config_path: Option<&Path>,
) -> Result<sheepcote_runtime::supervisor::SupervisorStatusResult> {
    let client = SupervisorClient::new(paths.runtime_dir.clone());
    if let Ok(status) = client.status().await {
        return Ok(status);
    }

    let exe = std::env::current_exe().context("cannot determine sheepcote-runtime path")?;
    let mut cmd = std::process::Command::new(&exe);
    if let Some(cfg) = config_path {
        cmd.arg("--config").arg(cfg);
    }
    cmd.arg("supervisor")
        .arg("start")
        .arg("--foreground")
        .arg("--runtime-dir")
        .arg(&paths.runtime_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                let _ = nix::libc::setsid();
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS);
    }

    let _child = cmd.spawn().with_context(|| {
        format!(
            "failed spawning background Supervisor via {}",
            exe.display()
        )
    })?;

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(status) = client.status().await {
            return Ok(status);
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    Err(anyhow!(
        "timed out waiting for Supervisor endpoint readiness in {}",
        paths.runtime_dir.display()
    ))
}

/// Renders the systemd unit matching §3.4 (`KillMode=process`, `RuntimeDirectoryPreserve=yes`).
pub fn render_systemd_unit(paths: &StandardPaths) -> String {
    match paths.mode {
        InstallMode::System => format!(
            "[Unit]\n\
Description=Sheepcote Supervisor\n\
After=network.target\n\
\n\
[Service]\n\
Type=simple\n\
User=sheepcote\n\
Group=sheepcote\n\
ExecStart={} --config {} supervisor start --foreground\n\
Restart=on-failure\n\
RestartSec=5s\n\
KillMode=process\n\
RuntimeDirectory=sheepcote\n\
RuntimeDirectoryMode=0700\n\
RuntimeDirectoryPreserve=yes\n\
StateDirectory=sheepcote\n\
CacheDirectory=sheepcote\n\
LogsDirectory=sheepcote\n\
\n\
[Install]\n\
WantedBy=multi-user.target\n",
            paths.launcher_bin.display(),
            paths.config_file.display()
        ),
        InstallMode::User => format!(
            "[Unit]\n\
Description=Sheepcote Supervisor (User)\n\
After=network.target\n\
\n\
[Service]\n\
Type=simple\n\
ExecStart={} --config {} supervisor start --foreground\n\
Restart=on-failure\n\
RestartSec=5s\n\
KillMode=process\n\
\n\
[Install]\n\
WantedBy=default.target\n",
            paths.launcher_bin.display(),
            paths.config_file.display()
        ),
    }
}

fn enable_os_autostart(paths: &StandardPaths) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if paths.mode == InstallMode::System {
            return Err(anyhow!(
                "system-level autostart requires root privileges; install `/etc/systemd/system/sheepcote.service` and run `sudo systemctl enable --now sheepcote`"
            ));
        }
        let unit_path = paths
            .systemd_unit_path
            .as_ref()
            .ok_or_else(|| anyhow!("no systemd user unit path available"))?;
        if let Some(parent) = unit_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let unit = render_systemd_unit(paths);
        sheepcote_runtime::atomic_write_bytes(unit_path, unit.as_bytes())?;
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .status();
        let status = std::process::Command::new("systemctl")
            .args(["--user", "enable", "sheepcote.service"])
            .status();
        println!(
            "{}",
            serde_json::json!({
                "enabled": true,
                "unit_path": unit_path.display().to_string(),
                "systemctl_ok": status.map(|s| s.success()).unwrap_or(false),
            })
        );
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = paths;
        println!(
            "{}",
            serde_json::json!({
                "enabled": false,
                "hint": "register OS autostart via launchd (macOS) or Windows Service Manager / Task Scheduler"
            })
        );
        Ok(())
    }
}

fn disable_os_autostart(paths: &StandardPaths) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if paths.mode == InstallMode::System {
            return Err(anyhow!(
                "system-level autostart requires root privileges; run `sudo systemctl disable sheepcote`"
            ));
        }
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "disable", "sheepcote.service"])
            .status();
        if let Some(ref unit_path) = paths.systemd_unit_path {
            if unit_path.exists() {
                let _ = std::fs::remove_file(unit_path);
            }
        }
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .status();
        println!("{}", serde_json::json!({ "enabled": false }));
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = paths;
        println!("{}", serde_json::json!({ "enabled": false }));
        Ok(())
    }
}
