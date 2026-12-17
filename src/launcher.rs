//! `sheepcote` fixed-entry Launcher binary (§1.1, §2.1, §2.2, §2.4).
//!
//! Deliberately minimal: resolves install mode strictly from its own canonicalized executable path,
//! reads `<runtime_root>/state.json` (`current` only), validates the target `sheepcote-runtime`
//! binary without guessing or falling back, and transparently transfers execution.

use serde::Deserialize;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

const RUNTIME_BIN_NAME: &str = if cfg!(windows) {
    "sheepcote-runtime.exe"
} else {
    "sheepcote-runtime"
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InstallMode {
    System,
    User,
}

impl InstallMode {
    fn as_str(self) -> &'static str {
        match self {
            InstallMode::System => "system",
            InstallMode::User => "user",
        }
    }
}

#[derive(Debug, Deserialize)]
struct StateJson {
    current: String,
    // Unknown fields and `previous` are intentionally ignored by Launcher (§2.2).
}

#[derive(Debug)]
struct LauncherError {
    reason: String,
    target_path: Option<PathBuf>,
    hint: String,
}

impl LauncherError {
    fn new(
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

    fn print_stderr(&self) {
        eprintln!("sheepcote launcher error: {}", self.reason);
        if let Some(ref p) = self.target_path {
            eprintln!("  target path: {}", p.display());
        }
        eprintln!("  remediation: {}", self.hint);
    }
}

fn env_path(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Resolves `(InstallMode, runtime_root)` strictly from the Launcher's canonicalized executable path (§2.1).
/// Never uses `argv[0]`, working directory, `euid`, `SHEEPCOTE_HOME`, or fallback between modes.
fn resolve_mode_and_runtime_root(
    canonical_exe: &Path,
) -> Result<(InstallMode, PathBuf), LauncherError> {
    #[cfg(target_os = "linux")]
    {
        let sys_launcher = PathBuf::from("/usr/local/bin/sheepcote");
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if canonical_exe == sys_canon {
            return Ok((InstallMode::System, PathBuf::from("/var/lib/sheepcote")));
        }

        if let Some(home) = env_path("HOME") {
            let user_launcher = home.join(".local/bin/sheepcote");
            let user_canon = fs::canonicalize(&user_launcher).unwrap_or(user_launcher);
            if canonical_exe == user_canon {
                let data_home =
                    env_path("XDG_DATA_HOME").unwrap_or_else(|| home.join(".local/share"));
                return Ok((InstallMode::User, data_home.join("sheepcote")));
            }
        }

        Err(LauncherError::new(
            format!(
                "refusing to run from unrecognized installation path `{}`",
                canonical_exe.display()
            ),
            Some(canonical_exe.to_path_buf()),
            "install `sheepcote` to `/usr/local/bin/sheepcote` (system) or `~/.local/bin/sheepcote` (user), \
             or invoke `sheepcote-runtime` directly during development",
        ))
    }

    #[cfg(target_os = "macos")]
    {
        let sys_launcher = PathBuf::from("/usr/local/bin/sheepcote");
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if canonical_exe == sys_canon {
            return Ok((
                InstallMode::System,
                PathBuf::from("/Library/Application Support/Sheepcote"),
            ));
        }

        if let Some(home) = env_path("HOME") {
            let user_launcher = home.join(".local/bin/sheepcote");
            let user_canon = fs::canonicalize(&user_launcher).unwrap_or(user_launcher);
            if canonical_exe == user_canon {
                return Ok((
                    InstallMode::User,
                    home.join("Library/Application Support/Sheepcote"),
                ));
            }
        }

        Err(LauncherError::new(
            format!(
                "refusing to run from unrecognized installation path `{}`",
                canonical_exe.display()
            ),
            Some(canonical_exe.to_path_buf()),
            "install `sheepcote` to `/usr/local/bin/sheepcote` (system) or `~/.local/bin/sheepcote` (user), \
             or invoke `sheepcote-runtime` directly during development",
        ))
    }

    #[cfg(target_os = "windows")]
    {
        let prog_files =
            env_path("ProgramFiles").unwrap_or_else(|| PathBuf::from(r"C:\Program Files"));
        let sys_root = prog_files.join("Sheepcote");
        let sys_launcher = sys_root.join("sheepcote.exe");
        let sys_canon = fs::canonicalize(&sys_launcher).unwrap_or(sys_launcher);
        if paths_eq_windows(canonical_exe, &sys_canon) {
            return Ok((InstallMode::System, sys_root));
        }

        if let Some(local_app) = env_path("LOCALAPPDATA") {
            let user_root = local_app.join("Programs").join("Sheepcote");
            let user_launcher = user_root.join("sheepcote.exe");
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
            r"install `sheepcote.exe` to `%ProgramFiles%\Sheepcote\sheepcote.exe` (system) or `%LOCALAPPDATA%\Programs\Sheepcote\sheepcote.exe` (user)",
        ))
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        Err(LauncherError::new(
            "unsupported OS platform",
            Some(canonical_exe.to_path_buf()),
            "invoke `sheepcote-runtime` directly on this platform",
        ))
    }
}

#[cfg(target_os = "windows")]
fn paths_eq_windows(a: &Path, b: &Path) -> bool {
    a.to_string_lossy()
        .eq_ignore_ascii_case(&b.to_string_lossy())
}

fn validate_version_segment(version: &str, state_path: &Path) -> Result<(), LauncherError> {
    if version.is_empty() || version.len() > 128 {
        return Err(LauncherError::new(
            format!("invalid `current` version `{version}` in state.json: empty or too long"),
            Some(state_path.to_path_buf()),
            "reinstall sheepcote or restore a valid `state.json`",
        ));
    }
    if version.starts_with('.') || version.contains("..") {
        return Err(LauncherError::new(
            format!("invalid `current` version `{version}` in state.json: path traversal rejected"),
            Some(state_path.to_path_buf()),
            "reinstall sheepcote to repair `state.json`",
        ));
    }
    if !version
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
    {
        return Err(LauncherError::new(
            format!("invalid `current` version `{version}` in state.json: disallowed characters"),
            Some(state_path.to_path_buf()),
            "reinstall sheepcote to repair `state.json`",
        ));
    }
    Ok(())
}

/// Resolves and strictly validates the target `sheepcote-runtime` executable under `runtime_root` (§2.2).
fn resolve_runtime_binary(
    runtime_root: &Path,
    canonical_self: &Path,
) -> Result<PathBuf, LauncherError> {
    let state_path = runtime_root.join("state.json");
    let raw = fs::read_to_string(&state_path).map_err(|e| {
        LauncherError::new(
            format!("cannot read version pointer state.json: {e}"),
            Some(state_path.clone()),
            "run the sheepcote installer to initialize a verified Runtime version and `state.json`",
        )
    })?;

    let state: StateJson = serde_json::from_str(&raw).map_err(|e| {
        LauncherError::new(
            format!("corrupt state.json: {e}"),
            Some(state_path.clone()),
            "reinstall sheepcote to repair `state.json` (Launcher never guesses or falls back to previous)",
        )
    })?;

    validate_version_segment(&state.current, &state_path)?;

    let version_dir = runtime_root.join("versions").join(&state.current);
    let canon_version_dir = fs::canonicalize(&version_dir).map_err(|e| {
        LauncherError::new(
            format!(
                "committed version directory `{}` is missing or inaccessible: {e}",
                state.current
            ),
            Some(version_dir.clone()),
            "reinstall sheepcote to restore the committed Runtime version",
        )
    })?;

    let candidate = version_dir.join(RUNTIME_BIN_NAME);
    let canon_target = fs::canonicalize(&candidate).map_err(|e| {
        LauncherError::new(
            format!("committed Runtime executable is missing or inaccessible: {e}"),
            Some(candidate.clone()),
            "reinstall sheepcote to restore the committed Runtime binary",
        )
    })?;

    // Reject path escape out of `versions/<current>/`
    if !canon_target.starts_with(&canon_version_dir) {
        return Err(LauncherError::new(
            "committed Runtime binary escapes its version directory",
            Some(canon_target),
            "reinstall sheepcote; refusing to follow symlinks outside the version directory",
        ));
    }

    // Reject recursive self-exec
    if canon_target == canonical_self {
        return Err(LauncherError::new(
            "committed Runtime target resolves to the Launcher itself (recursive exec prevented)",
            Some(canon_target),
            "reinstall sheepcote so `versions/<current>/sheepcote-runtime` is the Runtime binary",
        ));
    }

    let meta = fs::metadata(&canon_target).map_err(|e| {
        LauncherError::new(
            format!("cannot inspect Runtime binary metadata: {e}"),
            Some(canon_target.clone()),
            "reinstall sheepcote to restore file permissions",
        )
    })?;
    if !meta.is_file() {
        return Err(LauncherError::new(
            "committed Runtime target is not a regular file",
            Some(canon_target),
            "reinstall sheepcote to restore the Runtime binary",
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
                "reinstall sheepcote or fix executable permissions (`chmod 0755`)",
            ));
        }
    }

    Ok(canon_target)
}

/// Enforces §2.4: even though system Launcher belongs to root, NEVER execute service-account-writable
/// Runtime as root (`euid == 0`).
fn check_system_root_guard(mode: InstallMode, target_bin: &Path) -> Result<(), LauncherError> {
    #[cfg(unix)]
    {
        if mode == InstallMode::System && unsafe { nix::libc::geteuid() } == 0 {
            return Err(LauncherError::new(
                "refusing to execute service-account-writable Runtime as root (euid=0)",
                Some(target_bin.to_path_buf()),
                "run under the unprivileged `sheepcote` service account (e.g. `sudo -u sheepcote /usr/local/bin/sheepcote ...` or via `systemctl`)",
            ));
        }
    }
    let _ = (mode, target_bin);
    Ok(())
}

fn run_launcher() -> Result<ExitCode, LauncherError> {
    let raw_exe = env::current_exe().map_err(|e| {
        LauncherError::new(
            format!("cannot determine Launcher executable path: {e}"),
            None,
            "ensure the binary is accessible and retry",
        )
    })?;
    let canonical_exe = fs::canonicalize(&raw_exe).unwrap_or(raw_exe);

    let (mode, runtime_root) = resolve_mode_and_runtime_root(&canonical_exe)?;
    let target_bin = resolve_runtime_binary(&runtime_root, &canonical_exe)?;
    check_system_root_guard(mode, &target_bin)?;

    let args: Vec<std::ffi::OsString> = env::args_os().skip(1).collect();
    let mut cmd = Command::new(&target_bin);
    cmd.args(&args);
    cmd.env("SHEEPCOTE_INSTALL_MODE", mode.as_str());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let err = cmd.exec();
        Err(LauncherError::new(
            format!("failed to exec Runtime binary: {err}"),
            Some(target_bin),
            "verify binary architecture and permissions, or reinstall sheepcote",
        ))
    }

    #[cfg(windows)]
    {
        let status = cmd.status().map_err(|e| {
            LauncherError::new(
                format!("failed to launch Runtime binary: {e}"),
                Some(target_bin.clone()),
                "verify binary integrity and permissions, or reinstall sheepcote",
            )
        })?;
        let code = status.code().unwrap_or(1);
        Ok(ExitCode::from((code & 0xFF) as u8))
    }
}

fn main() -> ExitCode {
    match run_launcher() {
        Ok(code) => code,
        Err(err) => {
            err.print_stderr();
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn launcher_validates_state_json_path_escape_self_exec_and_permissions() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let self_bin = root.join("sheepcote");
        fs::write(&self_bin, b"launcher").unwrap();
        let canon_self = fs::canonicalize(&self_bin).unwrap();

        // Missing state.json -> error
        assert!(resolve_runtime_binary(root, &canon_self).is_err());

        // Corrupt state.json -> error
        fs::write(root.join("state.json"), b"{bad json").unwrap();
        assert!(resolve_runtime_binary(root, &canon_self).is_err());

        // Path traversal version -> error
        fs::write(root.join("state.json"), r#"{"current":"../evil"}"#).unwrap();
        assert!(resolve_runtime_binary(root, &canon_self).is_err());

        // Valid state.json with unknown extra fields ignored, but missing binary -> error
        fs::write(
            root.join("state.json"),
            r#"{"current":"1.3.0","previous":"1.2.0","future_field":true}"#,
        )
        .unwrap();
        assert!(resolve_runtime_binary(root, &canon_self).is_err());

        // Create target binary without execute permission on Unix -> error
        let vdir = root.join("versions").join("1.3.0");
        fs::create_dir_all(&vdir).unwrap();
        let target = vdir.join(RUNTIME_BIN_NAME);
        fs::write(&target, b"#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(resolve_runtime_binary(root, &canon_self).is_err());
            fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        }

        // Now valid target resolves cleanly
        let resolved = resolve_runtime_binary(root, &canon_self).unwrap();
        assert_eq!(resolved, fs::canonicalize(&target).unwrap());

        // Self-exec rejected
        assert!(resolve_runtime_binary(root, &resolved).is_err());

        // Symlink escaping version directory rejected on Unix
        #[cfg(unix)]
        {
            let outside = root.join("outside-bin");
            fs::write(&outside, b"outside").unwrap();
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&outside, fs::Permissions::from_mode(0o755)).unwrap();
            fs::remove_file(&target).unwrap();
            std::os::unix::fs::symlink(&outside, &target).unwrap();
            assert!(resolve_runtime_binary(root, &canon_self).is_err());
        }
    }

    #[test]
    fn launcher_rejects_unrecognized_installation_path() {
        let dir = TempDir::new().unwrap();
        let random_bin = dir.path().join("sheepcote");
        fs::write(&random_bin, b"bin").unwrap();
        assert!(resolve_mode_and_runtime_root(&random_bin).is_err());
    }
}
