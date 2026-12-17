//! Configuration loading (§2.3), install-mode standard path resolution,
//! atomic comment-preserving TOML field editing (`toml_edit`), and `ConfigReloader`.

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use sheepcote_core::config::SheepcoteConfig;
use sheepcote_core::ports::ConfigReloader;
use sheepcote_runtime::supervisor::update::sha256_bytes_hex;
use sheepcote_runtime::{
    atomic_write_bytes, CloudRuntime, InstallMode, ManagedService, ServiceLockGuard, StandardPaths,
    WorkerRuntime,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use toml_edit::{value, DocumentMut, Item, Table};

/// Resolves the active `InstallMode` for the Runtime CLI.
///
/// When launched through `sheepcote` (Launcher), `SHEEPCOTE_INSTALL_MODE` is propagated
/// from Launcher's canonical path check. Direct `sheepcote-runtime` dev invocations default to `User`.
pub fn active_install_mode() -> InstallMode {
    match std::env::var("SHEEPCOTE_INSTALL_MODE").as_deref() {
        Ok("system") => InstallMode::System,
        _ => InstallMode::User,
    }
}

/// Resolves `StandardPaths` for the active install mode.
pub fn active_standard_paths() -> Result<StandardPaths> {
    StandardPaths::for_mode(active_install_mode())
}

/// Resolves the effective config file path according to §2.3 precedence:
/// `--config` / `SHEEPCOTE_CONFIG` -> standard path for install mode (if present) -> `None` (built-in defaults).
///
/// If an explicit path was provided, returns `Ok(Some(path))` even if missing so callers fail explicitly
/// rather than silently falling back to defaults.
pub fn resolve_config_path(explicit: Option<&Path>, paths: &StandardPaths) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    if paths.config_file.exists() {
        return Some(paths.config_file.clone());
    }
    None
}

/// Converts a possibly-relative path into a stable absolute path without requiring the path to exist yet (§2.3).
pub fn absolutize_path(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    let cwd = std::env::current_dir().context("cannot determine current working directory")?;
    Ok(cwd.join(path))
}

/// Loads `sheepcote.toml` following §2.3 rules:
/// 1. Explicit `--config` / `SHEEPCOTE_CONFIG` (errors immediately if missing, unreadable, or invalid)
/// 2. Standard path for current install mode (if exists; errors if unreadable or invalid)
/// 3. Built-in defaults anchored to standard platform data directories
///
/// Explicit `state_dir` values are preserved and resolved to stable absolute paths.
pub fn load_config(explicit_path: Option<&Path>) -> Result<SheepcoteConfig> {
    let paths = active_standard_paths()?;
    load_config_with_paths(explicit_path, &paths)
}

pub fn load_config_with_paths(
    explicit_path: Option<&Path>,
    paths: &StandardPaths,
) -> Result<SheepcoteConfig> {
    let mut cfg = if let Some(p) = explicit_path {
        SheepcoteConfig::load_file(p)
            .with_context(|| format!("failed loading explicit config {}", p.display()))?
    } else if paths.config_file.exists() {
        SheepcoteConfig::load_file(&paths.config_file).with_context(|| {
            format!(
                "failed loading standard config {}",
                paths.config_file.display()
            )
        })?
    } else {
        let mut def = SheepcoteConfig::default();
        def.cloud.state_dir = paths.cloud_data_dir.clone();
        def.cloud.ssh_host_key = paths.cloud_data_dir.join("cloud_ssh_host_ed25519");
        def.worker.state_dir = paths.worker_data_dir.clone();
        def
    };

    // Anchor default placeholder state dirs to standard platform directories when omitted in TOML
    if cfg.cloud.state_dir == Path::new("./state/sheepcote/cloud") {
        cfg.cloud.state_dir = paths.cloud_data_dir.clone();
    } else {
        cfg.cloud.state_dir = absolutize_path(&cfg.cloud.state_dir)?;
    }
    if cfg.cloud.ssh_host_key == Path::new("./state/cloud_ssh_host_ed25519") {
        cfg.cloud.ssh_host_key = cfg.cloud.state_dir.join("cloud_ssh_host_ed25519");
    } else {
        cfg.cloud.ssh_host_key = absolutize_path(&cfg.cloud.ssh_host_key)?;
    }
    if cfg.worker.state_dir == Path::new("./state/sheepcote/worker") {
        cfg.worker.state_dir = paths.worker_data_dir.clone();
    } else {
        cfg.worker.state_dir = absolutize_path(&cfg.worker.state_dir)?;
    }

    Ok(cfg)
}

/// Atomically updates `[<service>].enabled = <enabled>` in `config_path`, preserving all comments,
/// formatting, and unknown fields (§2.3).
///
/// - Serializes concurrent CLI edits via a sibling lock file.
/// - Detects concurrent external edits by comparing file digest before writing.
/// - Refuses privilege escalation on system-level installations (§2.4).
pub fn set_service_enabled_atomic(
    config_path: &Path,
    mode: InstallMode,
    service: ManagedService,
    enabled: bool,
) -> Result<()> {
    if mode == InstallMode::System {
        return Err(anyhow!(
            "system-level configuration `{}` is owned by root and cannot be edited by CLI; \
             edit it manually with `sudoedit {}` and then run `sheepcote {} {}` if immediate action is desired",
            config_path.display(),
            config_path.display(),
            service.as_str(),
            if enabled { "start" } else { "stop" }
        ));
    }

    let parent = config_path
        .parent()
        .ok_or_else(|| anyhow!("invalid config path {}", config_path.display()))?;
    std::fs::create_dir_all(parent)?;

    let lock_path = parent.join(".sheepcote.toml.edit.lock");
    let _edit_lock = ServiceLockGuard::acquire_path(lock_path).with_context(|| {
        format!(
            "concurrent edit in progress for {}; retry shortly",
            config_path.display()
        )
    })?;

    let (orig_bytes, exists) = if config_path.exists() {
        (
            std::fs::read(config_path)
                .with_context(|| format!("failed reading {}", config_path.display()))?,
            true,
        )
    } else {
        (Vec::new(), false)
    };
    let orig_digest = sha256_bytes_hex(&orig_bytes);

    let raw_str = String::from_utf8(orig_bytes)
        .with_context(|| format!("{} is not valid UTF-8", config_path.display()))?;
    let mut doc: DocumentMut = raw_str
        .parse()
        .with_context(|| format!("failed parsing TOML in {}", config_path.display()))?;

    let section = service.as_str();
    if !doc.contains_key(section) {
        doc[section] = Item::Table(Table::new());
    }
    let table = doc[section].as_table_mut().ok_or_else(|| {
        anyhow!(
            "[{section}] in {} is not a TOML table",
            config_path.display()
        )
    })?;
    table["enabled"] = value(enabled);

    let updated_text = doc.to_string();
    // Validate resulting TOML parses cleanly before writing
    let _ = sheepcote_core::config::SupervisorConfigView::from_toml_str(&updated_text)
        .context("edited configuration failed validation")?;

    // Re-check file digest to detect concurrent external edits before atomic replace
    if exists {
        let current_bytes = std::fs::read(config_path)?;
        let current_digest = sha256_bytes_hex(&current_bytes);
        if current_digest != orig_digest {
            return Err(anyhow!(
                "conflict: {} was modified concurrently during edit; aborting without overwriting",
                config_path.display()
            ));
        }
    }

    atomic_write_bytes(config_path, updated_text.as_bytes())
}

/// Disk-backed `ConfigReloader` wired into `CloudRuntime` (never overwrites `redb::principals`).
pub struct CloudDiskReloader {
    config_path: Option<PathBuf>,
    cloud: Arc<CloudRuntime>,
}

impl CloudDiskReloader {
    pub fn new(config_path: Option<PathBuf>, cloud: Arc<CloudRuntime>) -> Self {
        Self { config_path, cloud }
    }
}

#[async_trait]
impl ConfigReloader for CloudDiskReloader {
    async fn reload_from_disk(&self) -> Result<Vec<String>> {
        let cfg = load_config(self.config_path.as_deref())?;
        self.cloud.apply_reloaded_config(cfg.cloud)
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

/// Returns default hostname for Worker machine_id fallback.
pub fn default_hostname() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "worker-node".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn atomic_toml_edit_preserves_comments_formatting_and_unknown_fields() {
        let dir = TempDir::new().unwrap();
        let cfg_path = dir.path().join("sheepcote.toml");
        let initial = r#"# Top comment preserved
[cloud]
# Cloud comment
enabled = false
unknown_future = "keep-me"

[worker]
enabled = true
"#;
        std::fs::write(&cfg_path, initial).unwrap();

        set_service_enabled_atomic(&cfg_path, InstallMode::User, ManagedService::Cloud, true)
            .unwrap();
        let after = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(after.contains("# Top comment preserved"));
        assert!(after.contains("# Cloud comment"));
        assert!(after.contains("unknown_future = \"keep-me\""));
        assert!(after.contains("enabled = true"));

        // System mode MUST refuse writing config
        let sys_err = set_service_enabled_atomic(
            &cfg_path,
            InstallMode::System,
            ManagedService::Cloud,
            false,
        );
        assert!(sys_err.is_err());
        assert!(sys_err.unwrap_err().to_string().contains("sudoedit"));
    }
}
