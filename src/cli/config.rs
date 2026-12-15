//! Configuration loading, default non-privileged state dir resolution, and `ConfigReloader`.

use anyhow::Result;
use async_trait::async_trait;
use directories::ProjectDirs;
use sheepcote_core::config::SheepcoteConfig;
use sheepcote_core::ports::ConfigReloader;
use sheepcote_runtime::{CloudRuntime, WorkerRuntime};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Loads `sheepcote.toml` if provided/present, else returns default config anchored in the
/// non-privileged OS user data directory (`~/.local/share/sheepcote` / `%LOCALAPPDATA%\sheepcote`).
pub fn load_config(path: Option<&Path>) -> Result<SheepcoteConfig> {
    if let Some(p) = path {
        return Ok(SheepcoteConfig::load_file(p)?);
    }
    let default_file = PathBuf::from("sheepcote.toml");
    if default_file.exists() {
        return Ok(SheepcoteConfig::load_file(&default_file)?);
    }
    let mut cfg = SheepcoteConfig::default();
    if let Some(dirs) = ProjectDirs::from("dev", "sheepcote", "sheepcote") {
        let base = dirs.data_local_dir();
        cfg.cloud.state_dir = base.join("cloud");
        cfg.cloud.ssh_host_key = base.join("cloud").join("cloud_ssh_host_ed25519");
        cfg.worker.state_dir = base.join("worker");
    }
    Ok(cfg)
}

/// Disk-backed `ConfigReloader` wired into `CloudRuntime` (never overwrites `redb::principals`).
pub struct CloudDiskReloader {
    config_path: Option<PathBuf>,
    cloud: Arc<CloudRuntime>,
    local_worker: Option<Arc<WorkerRuntime>>,
}

impl CloudDiskReloader {
    pub fn new(
        config_path: Option<PathBuf>,
        cloud: Arc<CloudRuntime>,
        local_worker: Option<Arc<WorkerRuntime>>,
    ) -> Self {
        Self {
            config_path,
            cloud,
            local_worker,
        }
    }
}

#[async_trait]
impl ConfigReloader for CloudDiskReloader {
    async fn reload_from_disk(&self) -> Result<Vec<String>> {
        let cfg = load_config(self.config_path.as_deref())?;
        let mut keys = self.cloud.apply_reloaded_config(cfg.cloud)?;
        if let Some(ref w) = self.local_worker {
            keys.extend(w.apply_reloaded_config(cfg.worker)?);
        }
        Ok(keys)
    }
}

/// Disk-backed `ConfigReloader` wired into `WorkerRuntime`.
pub struct WorkerDiskReloader {
    config_path: Option<PathBuf>,
    worker: Arc<WorkerRuntime>,
}

impl WorkerDiskReloader {
    pub fn new(config_path: Option<PathBuf>, worker: Arc<WorkerRuntime>) -> Self {
        Self {
            config_path,
            worker,
        }
    }
}

#[async_trait]
impl ConfigReloader for WorkerDiskReloader {
    async fn reload_from_disk(&self) -> Result<Vec<String>> {
        let cfg = load_config(self.config_path.as_deref())?;
        self.worker.apply_reloaded_config(cfg.worker)
    }
}

/// Spawns a Unix `SIGHUP` handler that invokes `ConfigReloader::reload_from_disk()`.
pub fn spawn_sighup_reloader(reloader: Arc<dyn ConfigReloader>) {
    #[cfg(unix)]
    {
        tokio::spawn(async move {
            use tokio::signal::unix::{signal, SignalKind};
            let Ok(mut sig) = signal(SignalKind::hangup()) else {
                return;
            };
            while sig.recv().await.is_some() {
                match reloader.reload_from_disk().await {
                    Ok(keys) => tracing::info!(?keys, "SIGHUP config reload completed"),
                    Err(e) => tracing::warn!(error = %e, "SIGHUP config reload failed"),
                }
            }
        });
    }
    #[cfg(not(unix))]
    {
        let _ = reloader;
    }
}
