//! Customizable application identity, directory layout (`AppLayout`), version pointers
//! (`VersionState`), safe path-segment validation, and zero-dependency atomic file writes.
//!
//! Available under every Cargo feature (including the minimal `launcher` feature without tokio).

use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Identifies a host application embedding `sheepcote-supervisor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppIdentity {
    /// Lowercase identifier used in Linux/XDG paths and socket/env conventions (e.g. `"sheepcote"`, `"ewe"`).
    pub app_id: String,
    /// Display/folder name used on macOS/Windows (e.g. `"Sheepcote"`, `"Ewe"`).
    pub display_name: String,
    /// Fixed-entry Launcher binary filename (e.g. `"sheepcote"` / `"sheepcote.exe"`).
    pub launcher_bin: String,
    /// Versioned Runtime binary filename (e.g. `"sheepcote-runtime"` / `"sheepcote-runtime.exe"`).
    pub runtime_bin: String,
    /// Main release track identifier (e.g. `"sheepcote-runtime"` / `"ewe-desktop"`).
    pub primary_track_id: String,
    /// Optional legacy install-mode env var propagated by Launcher (e.g. `"SHEEPCOTE_INSTALL_MODE"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_mode_env: Option<String>,
}

impl AppIdentity {
    /// Constructs an `AppIdentity` with platform-appropriate `.exe` suffixes on Windows.
    pub fn new(app_id: impl Into<String>, display_name: impl Into<String>) -> Self {
        let app_id = app_id.into();
        let display_name = display_name.into();
        let suffix = if cfg!(windows) { ".exe" } else { "" };
        let launcher_bin = format!("{app_id}{suffix}");
        let runtime_bin = format!("{app_id}-runtime{suffix}");
        let primary_track_id = format!("{app_id}-runtime");
        Self {
            app_id,
            display_name,
            launcher_bin,
            runtime_bin,
            primary_track_id,
            install_mode_env: None,
        }
    }

    /// Standard Sheepcote host identity (100% compatible with existing Sheepcote paths).
    pub fn sheepcote() -> Self {
        let mut id = Self::new("sheepcote", "Sheepcote");
        id.install_mode_env = Some("SHEEPCOTE_INSTALL_MODE".to_string());
        id
    }
}

/// Deployment mode derived strictly from Launcher's canonical executable path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallMode {
    System,
    User,
}

impl InstallMode {
    pub fn as_str(self) -> &'static str {
        match self {
            InstallMode::System => "system",
            InstallMode::User => "user",
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            InstallMode::System => InstallMode::User,
            InstallMode::User => InstallMode::System,
        }
    }
}

/// Directory layout mode for `AppLayout`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LayoutMode {
    /// OS-standard System or User installation layout.
    Standard(InstallMode),
    /// Self-contained embedded root (Tauri/Electron `app_data_dir`, portable installs, tests).
    Embedded {
        data_root: PathBuf,
        runtime_dir: PathBuf,
        config_file: PathBuf,
    },
}

/// Complete directory layout for a host application and its multi-track release store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppLayout {
    pub identity: AppIdentity,
    pub mode: InstallMode,
    pub launcher_bin: PathBuf,
    pub config_file: PathBuf,
    pub runtime_root: PathBuf,
    pub supervisor_state_dir: PathBuf,
    pub logs_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub runtime_dir: PathBuf,
    pub systemd_unit_path: Option<PathBuf>,
}

impl AppLayout {
    /// Resolves `AppLayout` from `identity` and `layout_mode`.
    pub fn resolve(identity: AppIdentity, layout_mode: LayoutMode) -> io::Result<Self> {
        match layout_mode {
            LayoutMode::Standard(mode) => Self::for_standard_mode(identity, mode),
            LayoutMode::Embedded {
                data_root,
                runtime_dir,
                config_file,
            } => Ok(Self::for_embedded(
                identity,
                data_root,
                runtime_dir,
                config_file,
            )),
        }
    }

    /// Resolves OS-standard System/User directories for any `AppIdentity`.
    pub fn for_standard_mode(identity: AppIdentity, mode: InstallMode) -> io::Result<Self> {
        let app_id = &identity.app_id;
        let _display = &identity.display_name;
        let launcher_name = &identity.launcher_bin;

        #[cfg(target_os = "linux")]
        {
            match mode {
                InstallMode::System => Ok(Self {
                    mode,
                    launcher_bin: PathBuf::from("/usr/local/bin").join(launcher_name),
                    config_file: PathBuf::from("/etc")
                        .join(app_id)
                        .join(format!("{app_id}.toml")),
                    runtime_root: PathBuf::from("/var/lib").join(app_id),
                    supervisor_state_dir: PathBuf::from("/var/lib").join(app_id).join("supervisor"),
                    logs_dir: PathBuf::from("/var/log").join(app_id),
                    cache_dir: PathBuf::from("/var/cache").join(app_id),
                    runtime_dir: PathBuf::from("/run").join(app_id),
                    systemd_unit_path: Some(
                        PathBuf::from("/etc/systemd/system").join(format!("{app_id}.service")),
                    ),
                    identity,
                }),
                InstallMode::User => {
                    let home = env_path("HOME").ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "HOME is not set for Linux user-level paths",
                        )
                    })?;
                    let config_home =
                        env_path("XDG_CONFIG_HOME").unwrap_or_else(|| home.join(".config"));
                    let data_home =
                        env_path("XDG_DATA_HOME").unwrap_or_else(|| home.join(".local/share"));
                    let state_home =
                        env_path("XDG_STATE_HOME").unwrap_or_else(|| home.join(".local/state"));
                    let cache_home =
                        env_path("XDG_CACHE_HOME").unwrap_or_else(|| home.join(".cache"));
                    let runtime_root = data_home.join(app_id);
                    let supervisor_state_dir = state_home.join(app_id).join("supervisor");
                    let runtime_dir = env_path("XDG_RUNTIME_DIR")
                        .filter(|p| p.is_dir())
                        .map(|p| p.join(app_id))
                        .unwrap_or_else(|| supervisor_state_dir.join("run"));
                    Ok(Self {
                        mode,
                        launcher_bin: home.join(".local/bin").join(launcher_name),
                        config_file: config_home.join(app_id).join(format!("{app_id}.toml")),
                        runtime_root,
                        supervisor_state_dir,
                        logs_dir: state_home.join(app_id).join("logs"),
                        cache_dir: cache_home.join(app_id),
                        runtime_dir,
                        systemd_unit_path: Some(
                            config_home
                                .join("systemd/user")
                                .join(format!("{app_id}.service")),
                        ),
                        identity,
                    })
                }
            }
        }

        #[cfg(target_os = "macos")]
        {
            match mode {
                InstallMode::System => {
                    let app_support = PathBuf::from("/Library/Application Support").join(_display);
                    Ok(Self {
                        mode,
                        launcher_bin: PathBuf::from("/usr/local/bin").join(launcher_name),
                        config_file: app_support.join(format!("{app_id}.toml")),
                        supervisor_state_dir: app_support.join("state"),
                        runtime_root: app_support,
                        logs_dir: PathBuf::from("/Library/Logs").join(_display),
                        cache_dir: PathBuf::from("/Library/Caches").join(_display),
                        runtime_dir: PathBuf::from("/var/run").join(app_id),
                        systemd_unit_path: None,
                        identity,
                    })
                }
                InstallMode::User => {
                    let home = env_path("HOME").ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "HOME is not set for macOS user-level paths",
                        )
                    })?;
                    let app_support = home.join("Library/Application Support").join(_display);
                    let supervisor_state_dir = app_support.join("state");
                    let runtime_dir = supervisor_state_dir.join("run");
                    Ok(Self {
                        mode,
                        launcher_bin: home.join(".local/bin").join(launcher_name),
                        config_file: app_support.join(format!("{app_id}.toml")),
                        runtime_root: app_support,
                        supervisor_state_dir,
                        logs_dir: home.join("Library/Logs").join(_display),
                        cache_dir: home.join("Library/Caches").join(_display),
                        runtime_dir,
                        systemd_unit_path: None,
                        identity,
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
                    let runtime_root = prog_files.join(_display);
                    let data_root = prog_data.join(_display);
                    Ok(Self {
                        mode,
                        launcher_bin: runtime_root.join(launcher_name),
                        config_file: data_root.join(format!("{app_id}.toml")),
                        supervisor_state_dir: data_root.join("state"),
                        logs_dir: data_root.join("logs"),
                        cache_dir: data_root.join("cache"),
                        runtime_dir: data_root.join("run"),
                        runtime_root,
                        systemd_unit_path: None,
                        identity,
                    })
                }
                InstallMode::User => {
                    let local_app = env_path("LOCALAPPDATA").ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "LOCALAPPDATA is not set for Windows user-level paths",
                        )
                    })?;
                    let roaming_app = env_path("APPDATA").ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "APPDATA is not set for Windows user-level paths",
                        )
                    })?;
                    let runtime_root = local_app.join("Programs").join(_display);
                    let data_root = local_app.join(_display);
                    Ok(Self {
                        mode,
                        launcher_bin: runtime_root.join(launcher_name),
                        config_file: roaming_app.join(_display).join(format!("{app_id}.toml")),
                        supervisor_state_dir: data_root.join("state"),
                        logs_dir: data_root.join("logs"),
                        cache_dir: data_root.join("cache"),
                        runtime_dir: data_root.join("run"),
                        runtime_root,
                        systemd_unit_path: None,
                        identity,
                    })
                }
            }
        }

        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            let _ = (app_id, _display, launcher_name, mode);
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported OS platform for AppLayout",
            ))
        }
    }

    /// Creates a self-contained embedded directory tree rooted at `data_root`.
    pub fn for_embedded(
        identity: AppIdentity,
        data_root: PathBuf,
        runtime_dir: PathBuf,
        config_file: PathBuf,
    ) -> Self {
        let launcher_bin = data_root.join("bin").join(&identity.launcher_bin);
        Self {
            mode: InstallMode::User,
            launcher_bin,
            config_file,
            runtime_root: data_root.join("runtime"),
            supervisor_state_dir: data_root.join("supervisor"),
            logs_dir: data_root.join("logs"),
            cache_dir: data_root.join("cache"),
            runtime_dir,
            systemd_unit_path: None,
            identity,
        }
    }

    /// Creates a self-contained custom root layout (useful for tests & local dev).
    pub fn for_custom_root(identity: AppIdentity, base: &Path, mode: InstallMode) -> Self {
        let config_name = format!("{}.toml", identity.app_id);
        let launcher_bin = base.join("bin").join(&identity.launcher_bin);
        Self {
            mode,
            launcher_bin,
            config_file: base.join(config_name),
            runtime_root: base.join("runtime"),
            supervisor_state_dir: base.join("supervisor"),
            logs_dir: base.join("logs"),
            cache_dir: base.join("cache"),
            runtime_dir: base.join("run"),
            systemd_unit_path: None,
            identity,
        }
    }

    /// Root `state.json` mirror (primary entry track for minimal Launcher).
    pub fn state_json_path(&self) -> PathBuf {
        self.runtime_root.join("state.json")
    }

    /// Launcher boot guard file written only during Mode B manual update restarts (ID-9).
    pub fn boot_guard_path(&self) -> PathBuf {
        self.runtime_root.join("boot_guard.json")
    }

    /// Optional record written by Launcher when boot_guard rolls back a crashing new version.
    pub fn last_boot_rollback_path(&self) -> PathBuf {
        self.runtime_root.join("last_boot_rollback.json")
    }

    /// Primary track legacy/compatible versions directory (`<runtime_root>/versions`).
    pub fn versions_dir(&self) -> PathBuf {
        self.runtime_root.join("versions")
    }

    /// Primary track legacy/compatible staging directory (`<runtime_root>/staging`).
    pub fn staging_dir(&self) -> PathBuf {
        self.runtime_root.join("staging")
    }

    /// Root directory containing secondary release tracks (`<runtime_root>/tracks`).
    pub fn tracks_dir(&self) -> PathBuf {
        self.runtime_root.join("tracks")
    }

    /// Directory for a specific release track (`<runtime_root>/tracks/<track_id>`).
    ///
    /// For the primary track, `state.json` and `versions/` are mirrored/resolved under
    /// `<runtime_root>` directly for 100% compatibility with the minimal Launcher.
    pub fn is_primary_track(&self, track_id: &str) -> bool {
        track_id == self.identity.primary_track_id
    }

    pub fn track_root(&self, track_id: &str) -> Result<PathBuf, String> {
        validate_id_segment(track_id)?;
        if self.is_primary_track(track_id) {
            Ok(self.runtime_root.clone())
        } else {
            Ok(self.tracks_dir().join(track_id))
        }
    }

    pub fn track_state_json_path(&self, track_id: &str) -> Result<PathBuf, String> {
        Ok(self.track_root(track_id)?.join("state.json"))
    }

    pub fn track_versions_dir(&self, track_id: &str) -> Result<PathBuf, String> {
        Ok(self.track_root(track_id)?.join("versions"))
    }

    pub fn track_staging_dir(&self, track_id: &str) -> Result<PathBuf, String> {
        Ok(self.track_root(track_id)?.join("staging"))
    }

    pub fn track_version_dir(&self, track_id: &str, version: &str) -> Result<PathBuf, String> {
        validate_version_segment(version)?;
        Ok(self.track_versions_dir(track_id)?.join(version))
    }

    pub fn version_binary_path(&self, version: &str) -> Result<PathBuf, String> {
        validate_version_segment(version)?;
        Ok(self
            .versions_dir()
            .join(version)
            .join(&self.identity.runtime_bin))
    }

    pub fn track_binary_path(
        &self,
        track_id: &str,
        version: &str,
        bin_name: &str,
    ) -> Result<PathBuf, String> {
        validate_version_segment(version)?;
        if bin_name.is_empty()
            || bin_name.contains('/')
            || bin_name.contains('\\')
            || bin_name.contains("..")
        {
            return Err(format!("invalid binary filename `{bin_name}`"));
        }
        Ok(self.track_version_dir(track_id, version)?.join(bin_name))
    }

    /// Directory containing declarative service drop-in configs (`<config_dir>/services.d`).
    pub fn services_d_dir(&self) -> PathBuf {
        self.config_file
            .parent()
            .unwrap_or(&self.runtime_root)
            .join("services.d")
    }

    /// Legacy primary-track transaction journal (`<supervisor_state_dir>/update.json`).
    pub fn update_json_path(&self) -> PathBuf {
        self.supervisor_state_dir.join("update.json")
    }

    /// Per-track persistent update transaction file (`<supervisor_state_dir>/transactions/<track_id>.json`).
    /// For the primary track, uses legacy `update.json` if `transactions/` is not preferred, or mirrors cleanly.
    pub fn track_transaction_path(&self, track_id: &str) -> Result<PathBuf, String> {
        validate_id_segment(track_id)?;
        if self.is_primary_track(track_id) {
            Ok(self.update_json_path())
        } else {
            Ok(self
                .supervisor_state_dir
                .join("transactions")
                .join(format!("{track_id}.json")))
        }
    }

    pub fn supervisor_state_json_path(&self) -> PathBuf {
        self.supervisor_state_dir.join("supervisor_state.json")
    }
}

pub fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Validates that `version` is a single safe path segment (no `/`, `\`, `..`, leading dot, or whitespace).
pub fn validate_version_segment(version: &str) -> Result<(), String> {
    if version.is_empty() || version.len() > 128 {
        return Err(format!("invalid version `{version}`: empty or too long"));
    }
    if version.starts_with('.') || version.contains("..") {
        return Err(format!(
            "invalid version `{version}`: path traversal or leading dot rejected"
        ));
    }
    if !version
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
    {
        return Err(format!(
            "invalid version `{version}`: contains disallowed characters"
        ));
    }
    Ok(())
}

/// Validates a service ID or release track ID: `[a-z0-9][a-z0-9_-]{0,63}`.
pub fn validate_id_segment(id: &str) -> Result<(), String> {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(format!("invalid identifier `{id}`: length must be 1..=64"));
    }
    if !matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9') {
        return Err(format!(
            "invalid identifier `{id}`: must start with lowercase ASCII letter or digit"
        ));
    }
    if !bytes
        .iter()
        .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
    {
        return Err(format!(
            "invalid identifier `{id}`: allowed characters are [a-z0-9_-]"
        ));
    }
    Ok(())
}

/// Committed version pointers stored in `state.json`.
///
/// Unknown fields are ignored by serde so forward compatibility is preserved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionState {
    pub current: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<String>,
}

impl VersionState {
    pub fn read_file(path: &Path) -> io::Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let state: Self = serde_json::from_str(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        state
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(state)
    }

    pub fn write_atomic(&self, path: &Path) -> io::Result<()> {
        self.validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        atomic_write_bytes_io(path, &bytes)
    }

    pub fn validate(&self) -> Result<(), String> {
        validate_version_segment(&self.current)?;
        if let Some(ref prev) = self.previous {
            if !prev.is_empty() {
                validate_version_segment(prev)?;
            }
        }
        Ok(())
    }
}

/// Boot guard persisted temporarily during Mode B manual update restarts (ID-9).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootGuard {
    pub target_version: String,
    pub previous_version: String,
    pub attempts_remaining: u32,
    pub created_at_ms: u64,
}

impl BootGuard {
    pub fn read_file_io(path: &Path) -> io::Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)?;
        let guard: Self = serde_json::from_str(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        validate_version_segment(&guard.target_version)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        validate_version_segment(&guard.previous_version)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(Some(guard))
    }

    pub fn write_atomic(&self, path: &Path) -> io::Result<()> {
        validate_version_segment(&self.target_version)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        validate_version_segment(&self.previous_version)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        atomic_write_bytes_io(path, &bytes)
    }
}

/// Written to `<runtime_root>/last_boot_rollback.json` when Launcher rolls back a crashing version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootRollbackRecord {
    pub failed_version: String,
    pub restored_version: String,
    pub rolled_back_at_ms: u64,
    pub reason: String,
}

/// Best-effort parent directory fsync on Unix after atomic rename or unlink.
pub fn sync_dir_io(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

/// Zero-dependency atomic durable write via sibling temp file, `sync_all`, rename, and dir fsync.
pub fn atomic_write_bytes_io(path: &Path, data: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "cannot atomically write path without parent: {}",
                path.display()
            ),
        )
    })?;
    std::fs::create_dir_all(parent)?;

    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.tmp.{}.{nanos}.{seq}", std::process::id());
    let tmp_path = parent.join(tmp_name);

    {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = f.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
        f.write_all(data)?;
        f.sync_all()?;
    }

    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    sync_dir_io(parent);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn validates_version_and_id_segments() {
        assert!(validate_version_segment("1.2.3").is_ok());
        assert!(validate_version_segment("1.2.3-rc.1+build42").is_ok());
        assert!(validate_version_segment("").is_err());
        assert!(validate_version_segment("../evil").is_err());
        assert!(validate_version_segment(".hidden").is_err());
        assert!(validate_version_segment("1.0/bin").is_err());

        assert!(validate_id_segment("ewe-web").is_ok());
        assert!(validate_id_segment("plugin_1").is_ok());
        assert!(validate_id_segment("BadUpper").is_err());
        assert!(validate_id_segment("-leading").is_err());
        assert!(validate_id_segment("").is_err());
    }

    #[test]
    fn multi_track_layout_preserves_primary_compatibility() {
        let dir = TempDir::new().unwrap();
        let layout =
            AppLayout::for_custom_root(AppIdentity::sheepcote(), dir.path(), InstallMode::User);
        assert_eq!(
            layout.track_state_json_path("sheepcote-runtime").unwrap(),
            layout.state_json_path()
        );
        assert_eq!(
            layout.track_versions_dir("sheepcote-runtime").unwrap(),
            layout.versions_dir()
        );
        assert_eq!(
            layout.track_state_json_path("ewe-ui").unwrap(),
            layout.runtime_root.join("tracks/ewe-ui/state.json")
        );
        assert_eq!(
            layout.track_transaction_path("ewe-ui").unwrap(),
            layout.supervisor_state_dir.join("transactions/ewe-ui.json")
        );
    }
}
