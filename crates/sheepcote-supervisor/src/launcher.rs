//! Minimal fixed-entry Launcher engine (`launcher` feature — zero tokio, zero async).
//!
//! Responsibilities:
//! 1. Strictly resolves `(InstallMode, runtime_root)` from the Launcher's canonicalized executable
//!    path (or explicit `Embedded` root). Never guesses or falls back between modes.
//! 2. Reads `<runtime_root>/state.json` and optionally enforces the Mode B `boot_guard.json`
//!    self-rollback guard (ID-9). **Zero disk writes on normal boot** when `boot_guard.json` is absent.
//! 3. Strictly validates the target Runtime binary (no path traversal, no symlink escape out of
//!    `versions/<ver>/`, no recursive self-exec, regular executable file, no root exec in System mode).
//! 4. Transparently transfers execution (`exec` on Unix, child wait on Windows).

use crate::layout::{
    atomic_write_bytes_io, env_path, sync_dir_io, validate_version_segment, AppIdentity,
    InstallMode, VersionState,
};
pub use crate::layout::{BootGuard, BootRollbackRecord};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub struct LauncherError {
    pub reason: String,
    pub target_path: Option<PathBuf>,
    pub hint: String,
}

impl LauncherError {
    pub fn new(
        reason: impl Into<String>,
        target_path: Option<PathBuf>,
        hint: impl Into<String>,
    ) -> Self {
        Self {
            reason: reason.into(),
            target_path,
            hint: hint.into(),
        }
    }

    pub fn print_stderr(&self, app_id: &str) {
        eprintln!("{app_id} launcher error: {}", self.reason);
        if let Some(ref p) = self.target_path {
            eprintln!("  target path: {}", p.display());
        }
        eprintln!("  remediation: {}", self.hint);
    }
}

impl std::fmt::Display for LauncherError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason)
    }
}

impl std::error::Error for LauncherError {}

/// Launcher resolution configuration.
#[derive(Debug, Clone)]
pub struct LauncherConfig {
    pub identity: AppIdentity,
    /// Optional explicit runtime root override (used by Mode B embedded desktop launchers).
    pub embedded_runtime_root: Option<PathBuf>,
}

impl LauncherConfig {
    pub fn standard(identity: AppIdentity) -> Self {
        Self {
            identity,
            embedded_runtime_root: None,
        }
    }

    pub fn embedded(identity: AppIdentity, runtime_root: PathBuf) -> Self {
        Self {
            identity,
            embedded_runtime_root: Some(runtime_root),
        }
    }
}

/// Resolves `(InstallMode, runtime_root)` strictly from the Launcher's canonicalized executable path.
/// Never uses `argv[0]`, working directory, `euid`, or fallback between System and User modes.
pub fn resolve_mode_and_runtime_root(
    identity: &AppIdentity,
    canonical_exe: &Path,
) -> Result<(InstallMode, PathBuf), LauncherError> {
    let app_id = &identity.app_id;
    let display = &identity.display_name;
    let launcher_name = &identity.launcher_bin;
    let runtime_name = &identity.runtime_bin;

    #[cfg(target_os = "linux")]
    {
        let _ = display;
        let sys_launcher = PathBuf::from("/usr/local/bin").join(launcher_name);
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if canonical_exe == sys_canon {
            return Ok((InstallMode::System, PathBuf::from("/var/lib").join(app_id)));
        }

        if let Some(home) = env_path("HOME") {
            let user_launcher = home.join(".local/bin").join(launcher_name);
            let user_canon = fs::canonicalize(&user_launcher).unwrap_or(user_launcher);
            if canonical_exe == user_canon {
                let data_home =
                    env_path("XDG_DATA_HOME").unwrap_or_else(|| home.join(".local/share"));
                return Ok((InstallMode::User, data_home.join(app_id)));
            }
        }

        Err(LauncherError::new(
            format!(
                "refusing to run from unrecognized installation path `{}`",
                canonical_exe.display()
            ),
            Some(canonical_exe.to_path_buf()),
            format!(
                "install `{launcher_name}` to `/usr/local/bin/{launcher_name}` (system) or `~/.local/bin/{launcher_name}` (user), \
                 or invoke `{runtime_name}` directly during development"
            ),
        ))
    }

    #[cfg(target_os = "macos")]
    {
        let sys_launcher = PathBuf::from("/usr/local/bin").join(launcher_name);
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if canonical_exe == sys_canon {
            return Ok((
                InstallMode::System,
                PathBuf::from("/Library/Application Support").join(display),
            ));
        }

        if let Some(home) = env_path("HOME") {
            let user_launcher = home.join(".local/bin").join(launcher_name);
            let user_canon = fs::canonicalize(&user_launcher).unwrap_or(user_launcher);
            if canonical_exe == user_canon {
                return Ok((
                    InstallMode::User,
                    home.join("Library/Application Support").join(display),
                ));
            }
        }

        Err(LauncherError::new(
            format!(
                "refusing to run from unrecognized installation path `{}`",
                canonical_exe.display()
            ),
            Some(canonical_exe.to_path_buf()),
            format!(
                "install `{launcher_name}` to `/usr/local/bin/{launcher_name}` (system) or `~/.local/bin/{launcher_name}` (user), \
                 or invoke `{runtime_name}` directly during development"
            ),
        ))
    }

    #[cfg(target_os = "windows")]
    {
        let _ = (app_id, runtime_name);
        let prog_files =
            env_path("ProgramFiles").unwrap_or_else(|| PathBuf::from(r"C:\Program Files"));
        let sys_root = prog_files.join(display);
        let sys_launcher = sys_root.join(launcher_name);
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if paths_eq_windows(canonical_exe, &sys_canon) {
            return Ok((InstallMode::System, sys_root));
        }

        if let Some(local_app) = env_path("LOCALAPPDATA") {
            let user_root = local_app.join("Programs").join(display);
            let user_launcher = user_root.join(launcher_name);
            let user_canon = fs::canonicalize(&user_launcher).unwrap_or(user_launcher);
            if paths_eq_windows(canonical_exe, &user_canon) {
                return Ok((InstallMode::User, user_root));
            }
        }

        Err(LauncherError::new(
            format!(
                "refusing to run from unrecognized installation path `{}`",
                canonical_exe.display()
            ),
            Some(canonical_exe.to_path_buf()),
            format!(
                r"install `{launcher_name}` to `%ProgramFiles%\{display}\{launcher_name}` (system) or `%LOCALAPPDATA%\Programs\{display}\{launcher_name}` (user)"
            ),
        ))
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = (app_id, display, launcher_name);
        Err(LauncherError::new(
            "unsupported OS platform",
            Some(canonical_exe.to_path_buf()),
            format!("invoke `{runtime_name}` directly on this platform"),
        ))
    }
}

#[cfg(target_os = "windows")]
fn paths_eq_windows(a: &Path, b: &Path) -> bool {
    a.to_string_lossy()
        .eq_ignore_ascii_case(&b.to_string_lossy())
}

/// Evaluates `boot_guard.json` (ID-9) if present and matching `state.current`:
/// - Absent -> returns `state.current` with ZERO disk writes.
/// - `attempts_remaining > 0` -> atomically writes `attempts_remaining - 1` and returns `target_version`.
/// - `attempts_remaining == 0` -> atomically rolls `state.json.current` back to `previous_version`,
///   deletes `boot_guard.json`, writes `last_boot_rollback.json`, and returns `previous_version`.
fn evaluate_boot_guard(
    runtime_root: &Path,
    state_path: &Path,
    state: &VersionState,
) -> Result<String, LauncherError> {
    let guard_path = runtime_root.join("boot_guard.json");
    let Some(mut guard) = BootGuard::read_file_io(&guard_path).map_err(|e| {
        LauncherError::new(
            format!("cannot read or parse boot_guard.json: {e}"),
            Some(guard_path.clone()),
            "remove corrupt boot_guard.json or reinstall the application",
        )
    })?
    else {
        // Normal boot path: zero disk writes.
        return Ok(state.current.clone());
    };

    if state.current != guard.target_version {
        // Guard is stale relative to state.json; ignore without rewriting state.
        return Ok(state.current.clone());
    }

    if guard.attempts_remaining > 0 {
        guard.attempts_remaining -= 1;
        guard.write_atomic(&guard_path).map_err(|e| {
            LauncherError::new(
                format!("failed updating boot_guard.json attempts_remaining: {e}"),
                Some(guard_path.clone()),
                "verify permissions on runtime directory",
            )
        })?;
        return Ok(guard.target_version);
    }

    // Attempts exhausted: new version crashed before confirming boot health -> auto-rollback!
    let rolled_state = VersionState {
        current: guard.previous_version.clone(),
        previous: Some(guard.previous_version.clone()),
    };
    rolled_state.write_atomic(state_path).map_err(|e| {
        LauncherError::new(
            format!("failed rolling back state.json via boot_guard: {e}"),
            Some(state_path.to_path_buf()),
            "reinstall or manually restore state.json",
        )
    })?;

    let _ = fs::remove_file(&guard_path);
    sync_dir_io(runtime_root);

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let rollback_rec = BootRollbackRecord {
        failed_version: guard.target_version,
        restored_version: guard.previous_version.clone(),
        rolled_back_at_ms: now_ms,
        reason: "boot_guard attempts exhausted before confirm_boot_health".to_string(),
    };
    if let Ok(bytes) = serde_json::to_vec_pretty(&rollback_rec) {
        let _ = atomic_write_bytes_io(&runtime_root.join("last_boot_rollback.json"), &bytes);
    }

    Ok(guard.previous_version)
}

/// Resolves and strictly validates the target Runtime executable under `runtime_root`.
pub fn resolve_runtime_binary(
    identity: &AppIdentity,
    runtime_root: &Path,
    canonical_self: &Path,
) -> Result<PathBuf, LauncherError> {
    let app_id = &identity.app_id;
    let runtime_bin_name = &identity.runtime_bin;
    let state_path = runtime_root.join("state.json");

    let raw = fs::read_to_string(&state_path).map_err(|e| {
        LauncherError::new(
            format!("cannot read version pointer state.json: {e}"),
            Some(state_path.clone()),
            format!(
                "run the {app_id} installer to initialize a verified Runtime version and `state.json`"
            ),
        )
    })?;

    let state: VersionState = serde_json::from_str(&raw).map_err(|e| {
        LauncherError::new(
            format!("corrupt state.json: {e}"),
            Some(state_path.clone()),
            format!(
                "reinstall {app_id} to repair `state.json` (Launcher never guesses or falls back to previous)"
            ),
        )
    })?;

    validate_version_segment(&state.current).map_err(|e| {
        LauncherError::new(
            format!("invalid `current` version in state.json: {e}"),
            Some(state_path.clone()),
            format!("reinstall {app_id} to repair `state.json`"),
        )
    })?;

    let active_version = evaluate_boot_guard(runtime_root, &state_path, &state)?;
    validate_version_segment(&active_version).map_err(|e| {
        LauncherError::new(
            format!("invalid resolved version `{active_version}`: {e}"),
            Some(state_path.clone()),
            format!("reinstall {app_id} to repair `state.json`"),
        )
    })?;

    let version_dir = runtime_root.join("versions").join(&active_version);
    let canon_version_dir = fs::canonicalize(&version_dir).map_err(|e| {
        LauncherError::new(
            format!(
                "committed version directory `{active_version}` is missing or inaccessible: {e}"
            ),
            Some(version_dir.clone()),
            format!("reinstall {app_id} to restore the committed Runtime version"),
        )
    })?;

    let candidate = version_dir.join(runtime_bin_name);
    let canon_target = fs::canonicalize(&candidate).map_err(|e| {
        LauncherError::new(
            format!("committed Runtime executable is missing or inaccessible: {e}"),
            Some(candidate.clone()),
            format!("reinstall {app_id} to restore the committed Runtime binary"),
        )
    })?;

    // Reject path escape out of `versions/<active_version>/`
    if !canon_target.starts_with(&canon_version_dir) {
        return Err(LauncherError::new(
            "committed Runtime binary escapes its version directory",
            Some(canon_target),
            format!(
                "reinstall {app_id}; refusing to follow symlinks outside the version directory"
            ),
        ));
    }

    // Reject recursive self-exec
    if canon_target == canonical_self {
        return Err(LauncherError::new(
            "committed Runtime target resolves to the Launcher itself (recursive exec prevented)",
            Some(canon_target),
            format!(
                "reinstall {app_id} so `versions/<current>/{runtime_bin_name}` is the Runtime binary"
            ),
        ));
    }

    let meta = fs::metadata(&canon_target).map_err(|e| {
        LauncherError::new(
            format!("cannot inspect Runtime binary metadata: {e}"),
            Some(canon_target.clone()),
            format!("reinstall {app_id} to restore file permissions"),
        )
    })?;
    if !meta.is_file() {
        return Err(LauncherError::new(
            "committed Runtime target is not a regular file",
            Some(canon_target),
            format!("reinstall {app_id} to restore the Runtime binary"),
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o111 == 0 {
            return Err(LauncherError::new(
                "committed Runtime binary does not have executable permissions",
                Some(canon_target),
                format!("reinstall {app_id} or fix executable permissions (`chmod 0755`)"),
            ));
        }
    }

    Ok(canon_target)
}

#[cfg(unix)]
fn unix_geteuid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    unsafe { geteuid() }
}

/// Refuses executing service-account-writable Runtime binaries as root (`euid == 0`) in System mode.
pub fn check_system_root_guard(
    identity: &AppIdentity,
    mode: InstallMode,
    target_bin: &Path,
) -> Result<(), LauncherError> {
    #[cfg(unix)]
    {
        if mode == InstallMode::System && unix_geteuid() == 0 {
            return Err(LauncherError::new(
                "refusing to execute service-account-writable Runtime as root (euid=0)",
                Some(target_bin.to_path_buf()),
                format!(
                    "run under the unprivileged `{}` service account (e.g. `sudo -u {} /usr/local/bin/{} ...` or via `systemctl`)",
                    identity.app_id, identity.app_id, identity.launcher_bin
                ),
            ));
        }
    }
    let _ = (identity, mode, target_bin);
    Ok(())
}

/// Executes the Launcher flow and transfers control to the verified Runtime binary.
pub fn run_launcher(config: &LauncherConfig) -> Result<ExitCode, LauncherError> {
    let raw_exe = env::current_exe().map_err(|e| {
        LauncherError::new(
            format!("cannot determine Launcher executable path: {e}"),
            None,
            "ensure the binary is accessible and retry",
        )
    })?;
    let canonical_exe = fs::canonicalize(&raw_exe).unwrap_or(raw_exe);

    let (mode, runtime_root) = match &config.embedded_runtime_root {
        Some(root) => (InstallMode::User, root.clone()),
        None => resolve_mode_and_runtime_root(&config.identity, &canonical_exe)?,
    };
    let target_bin = resolve_runtime_binary(&config.identity, &runtime_root, &canonical_exe)?;
    check_system_root_guard(&config.identity, mode, &target_bin)?;

    let args: Vec<std::ffi::OsString> = env::args_os().skip(1).collect();
    let mut cmd = Command::new(&target_bin);
    cmd.args(&args);
    cmd.env("SUPERVISOR_INSTALL_MODE", mode.as_str());
    if let Some(ref legacy_env) = config.identity.install_mode_env {
        cmd.env(legacy_env, mode.as_str());
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let err = cmd.exec();
        Err(LauncherError::new(
            format!("failed to exec Runtime binary: {err}"),
            Some(target_bin),
            format!(
                "verify binary architecture and permissions, or reinstall {}",
                config.identity.app_id
            ),
        ))
    }

    #[cfg(windows)]
    {
        let status = cmd.status().map_err(|e| {
            LauncherError::new(
                format!("failed to launch Runtime binary: {e}"),
                Some(target_bin.clone()),
                format!(
                    "verify binary integrity and permissions, or reinstall {}",
                    config.identity.app_id
                ),
            )
        })?;
        let code = status.code().unwrap_or(1);
        Ok(ExitCode::from((code & 0xFF) as u8))
    }
}

/// Convenience `main()` entrypoint wrapper that prints structured errors to stderr.
pub fn run_launcher_main(config: &LauncherConfig) -> ExitCode {
    match run_launcher(config) {
        Ok(code) => code,
        Err(err) => {
            err.print_stderr(&config.identity.app_id);
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn make_exec(path: &Path) {
        if let Some(p) = path.parent() {
            fs::create_dir_all(p).unwrap();
        }
        fs::write(path, b"#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[test]
    fn launcher_validates_state_escape_self_exec_and_permissions() {
        let id = AppIdentity::sheepcote();
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let self_bin = root.join(&id.launcher_bin);
        fs::write(&self_bin, b"launcher").unwrap();
        let canon_self = fs::canonicalize(&self_bin).unwrap();

        assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());

        fs::write(root.join("state.json"), b"{bad json").unwrap();
        assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());

        fs::write(root.join("state.json"), r#"{"current":"../evil"}"#).unwrap();
        assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());

        fs::write(
            root.join("state.json"),
            r#"{"current":"1.3.0","previous":"1.2.0","future":true}"#,
        )
        .unwrap();
        assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());

        let target = root.join("versions/1.3.0").join(&id.runtime_bin);
        make_exec(&target);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());
            fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        }

        let resolved = resolve_runtime_binary(&id, root, &canon_self).unwrap();
        assert_eq!(resolved, fs::canonicalize(&target).unwrap());

        // Self-exec rejected
        assert!(resolve_runtime_binary(&id, root, &resolved).is_err());

        // Symlink escape rejected on Unix
        #[cfg(unix)]
        {
            let outside = root.join("outside-bin");
            make_exec(&outside);
            fs::remove_file(&target).unwrap();
            std::os::unix::fs::symlink(&outside, &target).unwrap();
            assert!(resolve_runtime_binary(&id, root, &canon_self).is_err());
        }
    }

    #[test]
    fn boot_guard_decrements_and_auto_rolls_back_on_exhaustion() {
        let id = AppIdentity::new("ewe", "Ewe");
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let self_bin = root.join(&id.launcher_bin);
        fs::write(&self_bin, b"launcher").unwrap();
        let canon_self = fs::canonicalize(&self_bin).unwrap();

        let v1_bin = root.join("versions/1.3.2").join(&id.runtime_bin);
        let v2_bin = root.join("versions/1.4.0").join(&id.runtime_bin);
        make_exec(&v1_bin);
        make_exec(&v2_bin);

        VersionState {
            current: "1.4.0".into(),
            previous: Some("1.3.2".into()),
        }
        .write_atomic(&root.join("state.json"))
        .unwrap();

        BootGuard {
            target_version: "1.4.0".into(),
            previous_version: "1.3.2".into(),
            attempts_remaining: 2,
            created_at_ms: 1_790_000_000_000,
        }
        .write_atomic(&root.join("boot_guard.json"))
        .unwrap();

        // Attempt 1 -> resolves 1.4.0, decrements to 1
        let r1 = resolve_runtime_binary(&id, root, &canon_self).unwrap();
        assert_eq!(r1, fs::canonicalize(&v2_bin).unwrap());
        assert_eq!(
            BootGuard::read_file_io(&root.join("boot_guard.json"))
                .unwrap()
                .unwrap()
                .attempts_remaining,
            1
        );

        // Attempt 2 -> resolves 1.4.0, decrements to 0
        let r2 = resolve_runtime_binary(&id, root, &canon_self).unwrap();
        assert_eq!(r2, fs::canonicalize(&v2_bin).unwrap());
        assert_eq!(
            BootGuard::read_file_io(&root.join("boot_guard.json"))
                .unwrap()
                .unwrap()
                .attempts_remaining,
            0
        );

        // Attempt 3 (attempts_remaining == 0) -> rolls back state.json to 1.3.2, deletes boot_guard, writes last_boot_rollback.json!
        let r3 = resolve_runtime_binary(&id, root, &canon_self).unwrap();
        assert_eq!(r3, fs::canonicalize(&v1_bin).unwrap());
        assert!(!root.join("boot_guard.json").exists());
        assert_eq!(
            VersionState::read_file(&root.join("state.json"))
                .unwrap()
                .current,
            "1.3.2"
        );
        let rb: BootRollbackRecord = serde_json::from_str(
            &fs::read_to_string(root.join("last_boot_rollback.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(rb.failed_version, "1.4.0");
        assert_eq!(rb.restored_version, "1.3.2");
    }

    #[test]
    fn launcher_rejects_unrecognized_installation_path() {
        let id = AppIdentity::sheepcote();
        let dir = TempDir::new().unwrap();
        let random_bin = dir.path().join("sheepcote");
        fs::write(&random_bin, b"bin").unwrap();
        assert!(resolve_mode_and_runtime_root(&id, &random_bin).is_err());
    }
}
