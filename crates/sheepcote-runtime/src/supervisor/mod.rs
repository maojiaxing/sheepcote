//! Single-machine Supervisor: management types, standard paths, `state.json` version pointers,
//! local management client (`worker` or `supervisor`), and supervision engine (`supervisor`).

pub mod client;
#[cfg(feature = "supervisor")]
pub mod daemon;
#[cfg(feature = "supervisor")]
pub mod health;
#[cfg(feature = "supervisor")]
pub mod process;
#[cfg(feature = "supervisor")]
pub mod update;

pub use client::SupervisorClient;

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub use sheepcote_supervisor::layout::{InstallMode, VersionState};
pub use sheepcote_supervisor::process::health::{Clock, MockClock, ServiceState, SystemClock};
pub use sheepcote_supervisor::update::{
    ShutdownIntent, SupervisorAuditEntry, SupervisorPersistentState, UpdatePhase,
};

/// Hard single-line NDJSON message cap on the local Supervisor management endpoint (§4: 64 KiB).
pub const SUPERVISOR_MAX_LINE_BYTES: usize = 64 * 1024;

/// Runtime binary filename for the current platform.
pub const RUNTIME_BIN_NAME: &str = if cfg!(windows) {
    "sheepcote-runtime.exe"
} else {
    "sheepcote-runtime"
};

/// Launcher binary filename for the current platform.
pub const LAUNCHER_BIN_NAME: &str = if cfg!(windows) {
    "sheepcote.exe"
} else {
    "sheepcote"
};

/// Platform-standard directory layout (§2.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandardPaths {
    pub mode: InstallMode,
    pub launcher_bin: PathBuf,
    pub config_file: PathBuf,
    pub runtime_root: PathBuf,
    pub cloud_data_dir: PathBuf,
    pub worker_data_dir: PathBuf,
    pub supervisor_state_dir: PathBuf,
    pub logs_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub runtime_dir: PathBuf,
    pub systemd_unit_path: Option<PathBuf>,
}

impl StandardPaths {
    /// Resolves standard directories for `mode` following §2.1 platform rules.
    pub fn for_mode(mode: InstallMode) -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            match mode {
                InstallMode::System => Ok(Self {
                    mode,
                    launcher_bin: PathBuf::from("/usr/local/bin/sheepcote"),
                    config_file: PathBuf::from("/etc/sheepcote/sheepcote.toml"),
                    runtime_root: PathBuf::from("/var/lib/sheepcote"),
                    cloud_data_dir: PathBuf::from("/var/lib/sheepcote/cloud"),
                    worker_data_dir: PathBuf::from("/var/lib/sheepcote/worker"),
                    supervisor_state_dir: PathBuf::from("/var/lib/sheepcote/supervisor"),
                    logs_dir: PathBuf::from("/var/log/sheepcote"),
                    cache_dir: PathBuf::from("/var/cache/sheepcote"),
                    runtime_dir: PathBuf::from("/run/sheepcote"),
                    systemd_unit_path: Some(PathBuf::from("/etc/systemd/system/sheepcote.service")),
                }),
                InstallMode::User => {
                    let home = env_path("HOME")
                        .ok_or_else(|| anyhow!("HOME is not set for Linux user-level paths"))?;
                    let config_home =
                        env_path("XDG_CONFIG_HOME").unwrap_or_else(|| home.join(".config"));
                    let data_home =
                        env_path("XDG_DATA_HOME").unwrap_or_else(|| home.join(".local/share"));
                    let state_home =
                        env_path("XDG_STATE_HOME").unwrap_or_else(|| home.join(".local/state"));
                    let cache_home =
                        env_path("XDG_CACHE_HOME").unwrap_or_else(|| home.join(".cache"));
                    let runtime_root = data_home.join("sheepcote");
                    let supervisor_state_dir = state_home.join("sheepcote/supervisor");
                    let runtime_dir = env_path("XDG_RUNTIME_DIR")
                        .filter(|p| p.is_dir())
                        .map(|p| p.join("sheepcote"))
                        .unwrap_or_else(|| supervisor_state_dir.join("run"));
                    Ok(Self {
                        mode,
                        launcher_bin: home.join(".local/bin/sheepcote"),
                        config_file: config_home.join("sheepcote/sheepcote.toml"),
                        cloud_data_dir: runtime_root.join("cloud"),
                        worker_data_dir: runtime_root.join("worker"),
                        runtime_root,
                        supervisor_state_dir,
                        logs_dir: state_home.join("sheepcote/logs"),
                        cache_dir: cache_home.join("sheepcote"),
                        runtime_dir,
                        systemd_unit_path: Some(config_home.join("systemd/user/sheepcote.service")),
                    })
                }
            }
        }

        #[cfg(target_os = "macos")]
        {
            match mode {
                InstallMode::System => Ok(Self {
                    mode,
                    launcher_bin: PathBuf::from("/usr/local/bin/sheepcote"),
                    config_file: PathBuf::from(
                        "/Library/Application Support/Sheepcote/sheepcote.toml",
                    ),
                    runtime_root: PathBuf::from("/Library/Application Support/Sheepcote"),
                    cloud_data_dir: PathBuf::from("/Library/Application Support/Sheepcote/cloud"),
                    worker_data_dir: PathBuf::from("/Library/Application Support/Sheepcote/worker"),
                    supervisor_state_dir: PathBuf::from(
                        "/Library/Application Support/Sheepcote/state",
                    ),
                    logs_dir: PathBuf::from("/Library/Logs/Sheepcote"),
                    cache_dir: PathBuf::from("/Library/Caches/Sheepcote"),
                    runtime_dir: PathBuf::from("/var/run/sheepcote"),
                    systemd_unit_path: None,
                }),
                InstallMode::User => {
                    let home = env_path("HOME")
                        .ok_or_else(|| anyhow!("HOME is not set for macOS user-level paths"))?;
                    let app_support = home.join("Library/Application Support/Sheepcote");
                    let supervisor_state_dir = app_support.join("state");
                    let runtime_dir = supervisor_state_dir.join("run");
                    Ok(Self {
                        mode,
                        launcher_bin: home.join(".local/bin/sheepcote"),
                        config_file: app_support.join("sheepcote.toml"),
                        cloud_data_dir: app_support.join("cloud"),
                        worker_data_dir: app_support.join("worker"),
                        runtime_root: app_support,
                        supervisor_state_dir,
                        logs_dir: home.join("Library/Logs/Sheepcote"),
                        cache_dir: home.join("Library/Caches/Sheepcote"),
                        runtime_dir,
                        systemd_unit_path: None,
                    })
                }
            }
        }

        #[cfg(target_os = "windows")]
        {
            match mode {
                InstallMode::System => {
                    let prog_files = env_path("ProgramFiles")
                        .unwrap_or_else(|| PathBuf::from(r"C:\Program Files"));
                    let prog_data =
                        env_path("ProgramData").unwrap_or_else(|| PathBuf::from(r"C:\ProgramData"));
                    let runtime_root = prog_files.join("Sheepcote");
                    let data_root = prog_data.join("Sheepcote");
                    Ok(Self {
                        mode,
                        launcher_bin: runtime_root.join(LAUNCHER_BIN_NAME),
                        config_file: data_root.join("sheepcote.toml"),
                        cloud_data_dir: data_root.join("cloud"),
                        worker_data_dir: data_root.join("worker"),
                        supervisor_state_dir: data_root.join("state"),
                        logs_dir: data_root.join("logs"),
                        cache_dir: data_root.join("cache"),
                        runtime_dir: data_root.join("run"),
                        runtime_root,
                        systemd_unit_path: None,
                    })
                }
                InstallMode::User => {
                    let local_app = env_path("LOCALAPPDATA").ok_or_else(|| {
                        anyhow!("LOCALAPPDATA is not set for Windows user-level paths")
                    })?;
                    let roaming_app = env_path("APPDATA").ok_or_else(|| {
                        anyhow!("APPDATA is not set for Windows user-level paths")
                    })?;
                    let runtime_root = local_app.join("Programs").join("Sheepcote");
                    let data_root = local_app.join("Sheepcote");
                    Ok(Self {
                        mode,
                        launcher_bin: runtime_root.join(LAUNCHER_BIN_NAME),
                        config_file: roaming_app.join("Sheepcote").join("sheepcote.toml"),
                        cloud_data_dir: data_root.join("cloud"),
                        worker_data_dir: data_root.join("worker"),
                        supervisor_state_dir: data_root.join("state"),
                        logs_dir: data_root.join("logs"),
                        cache_dir: data_root.join("cache"),
                        runtime_dir: data_root.join("run"),
                        runtime_root,
                        systemd_unit_path: None,
                    })
                }
            }
        }

        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            let _ = mode;
            Err(anyhow!("unsupported OS platform for StandardPaths"))
        }
    }

    /// Creates a self-contained directory tree rooted at `base` (for tests and local dev).
    pub fn for_custom_root(base: &Path, mode: InstallMode) -> Self {
        Self {
            mode,
            launcher_bin: base.join("bin").join(LAUNCHER_BIN_NAME),
            config_file: base.join("sheepcote.toml"),
            runtime_root: base.join("runtime"),
            cloud_data_dir: base.join("cloud"),
            worker_data_dir: base.join("worker"),
            supervisor_state_dir: base.join("supervisor"),
            logs_dir: base.join("logs"),
            cache_dir: base.join("cache"),
            runtime_dir: base.join("run"),
            systemd_unit_path: None,
        }
    }

    pub fn state_json_path(&self) -> PathBuf {
        self.runtime_root.join("state.json")
    }

    pub fn versions_dir(&self) -> PathBuf {
        self.runtime_root.join("versions")
    }

    pub fn staging_dir(&self) -> PathBuf {
        self.runtime_root.join("staging")
    }

    pub fn update_json_path(&self) -> PathBuf {
        self.supervisor_state_dir.join("update.json")
    }

    pub fn supervisor_state_json_path(&self) -> PathBuf {
        self.supervisor_state_dir.join("supervisor_state.json")
    }

    pub fn version_binary_path(&self, version: &str) -> Result<PathBuf> {
        validate_version_segment(version)?;
        Ok(self.versions_dir().join(version).join(RUNTIME_BIN_NAME))
    }
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Validates that `version` is a single safe version path segment (no `/`, `\`, `..`, NUL,
/// leading dot, or whitespace) (§2.2).
pub fn validate_version_segment(version: &str) -> Result<()> {
    sheepcote_supervisor::validate_version_segment(version).map_err(|e| anyhow!(e))
}

/// Fixed enum of business services managed directly by Supervisor (§4.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedService {
    Cloud,
    Worker,
}

impl ManagedService {
    pub fn as_str(self) -> &'static str {
        match self {
            ManagedService::Cloud => "cloud",
            ManagedService::Worker => "worker",
        }
    }
}

// ============================================================================
// Management RPC DTOs (JSON-RPC 2.0 NDJSON over supervisor.sock, <= 64 KiB)
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorStopParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<ShutdownIntent>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorRestartParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceActionParams {
    pub service: ManagedService,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HolderEnsureParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_generation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HolderEnsureResult {
    pub ready: bool,
    pub pid: u32,
    pub generation: String,
    pub version: String,
    pub endpoint: String,
    pub degraded: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateCheckParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateStartParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateRollbackParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationAcceptedResult {
    pub accepted: bool,
    pub operation_id: String,
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceStatusReport {
    pub service: ManagedService,
    pub enabled: bool,
    pub desired_running: bool,
    pub state: ServiceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_version: Option<String>,
    pub current_version: String,
    pub ready: bool,
    pub degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_route_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_probe_at_ms: Option<u64>,
    pub consecutive_probe_failures: u32,
    pub restart_failures_in_window: u32,
    pub restart_budget_limit: u32,
    pub backoff_level: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_open_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HolderStatusReport {
    pub state: ServiceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_version: Option<String>,
    pub protocol_version: u32,
    pub degraded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStatusResult {
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<UpdatePhase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub rollback_attempted: bool,
    #[serde(default)]
    pub recovery_required: bool,
    #[serde(default)]
    pub unverified_services: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecuritySummary {
    pub install_mode: InstallMode,
    pub signature_verification: String,
    pub local_endpoint_auth: String,
    pub peer_pid_enforced: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorStatusResult {
    pub pid: u32,
    pub generation: String,
    pub running_version: String,
    pub current_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_version: Option<String>,
    pub install_mode: InstallMode,
    pub config_path: Option<String>,
    pub services: BTreeMap<String, ServiceStatusReport>,
    pub holder: HolderStatusReport,
    pub update: UpdateStatusResult,
    pub security_summary: SecuritySummary,
}
