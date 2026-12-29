//! Built-in ACP Presets (`pi`, `gemini`, `opencode`, `cursor`, `kiro`, `claude`, `codex`, `acp`)
//! command/argument resolution, and read-only local Agent auto-discovery.

use sheepcote_core::config::{AgentModelStrategy, AgentProfileConfig};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentAuthStatus, AgentHarnessCapabilities, AgentProfileInfo,
    AgentProfileSource,
};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

/// Built-in ACP-compatible agent detector entry (single source of truth for discovery).
#[derive(Debug, Clone, Copy)]
pub struct KnownAcpPreset {
    pub preset: &'static str,
    pub display_name: &'static str,
    pub binary: &'static str,
    /// Env vars whose non-empty presence indicates credentials are likely configured.
    pub auth_env_vars: &'static [&'static str],
    /// Relative paths under `$HOME` whose existence indicates credentials are likely configured.
    pub auth_home_files: &'static [&'static str],
    /// `(env var naming a relocatable config dir, files relative to it)` — agents that move their
    /// `$HOME` state elsewhere (`CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `CODEX_HOME`, ...).
    pub config_dir_auth: Option<(&'static str, &'static [&'static str])>,
}

/// Known ACP-compatible binaries scanned by `AgentDiscovery` (read-only).
pub const KNOWN_ACP_PRESETS: &[KnownAcpPreset] = &[
    KnownAcpPreset {
        preset: "pi",
        display_name: "Pi",
        binary: "pi-acp",
        auth_env_vars: &["ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY"],
        auth_home_files: &[".pi/agent/auth.json", ".pi/agent/models.json"],
        config_dir_auth: Some(("PI_CODING_AGENT_DIR", &["auth.json", "models.json"])),
    },
    KnownAcpPreset {
        preset: "claude",
        display_name: "Claude Code (ACP)",
        binary: "claude-code-acp",
        auth_env_vars: &["ANTHROPIC_API_KEY"],
        auth_home_files: &[".claude/.credentials.json", ".claude.json"],
        config_dir_auth: Some(("CLAUDE_CONFIG_DIR", &[".credentials.json", ".claude.json"])),
    },
    KnownAcpPreset {
        preset: "codex",
        display_name: "Codex (ACP)",
        binary: "codex-acp",
        auth_env_vars: &["OPENAI_API_KEY"],
        auth_home_files: &[".codex/auth.json"],
        config_dir_auth: Some(("CODEX_HOME", &["auth.json"])),
    },
    KnownAcpPreset {
        preset: "gemini",
        display_name: "Gemini CLI",
        binary: "gemini",
        auth_env_vars: &["GEMINI_API_KEY", "GOOGLE_API_KEY"],
        auth_home_files: &[".gemini/oauth_creds.json", ".gemini/settings.json"],
        config_dir_auth: None,
    },
    KnownAcpPreset {
        preset: "opencode",
        display_name: "OpenCode",
        binary: "opencode",
        auth_env_vars: &["ANTHROPIC_API_KEY", "OPENAI_API_KEY", "OPENROUTER_API_KEY"],
        auth_home_files: &[".local/share/opencode/auth.json"],
        config_dir_auth: None,
    },
    KnownAcpPreset {
        preset: "cursor",
        display_name: "Cursor Agent",
        binary: "cursor-agent",
        auth_env_vars: &["CURSOR_API_KEY"],
        auth_home_files: &[".cursor/cli-config.json"],
        config_dir_auth: None,
    },
    KnownAcpPreset {
        preset: "kiro",
        display_name: "Kiro CLI",
        binary: "kiro-cli",
        auth_env_vars: &["AWS_ACCESS_KEY_ID", "AWS_PROFILE"],
        auth_home_files: &[".kiro/credentials.json"],
        config_dir_auth: None,
    },
];

pub fn preset_display_name(preset: Option<&str>) -> Option<&'static str> {
    let p = preset?;
    KNOWN_ACP_PRESETS
        .iter()
        .find(|k| k.preset == p)
        .map(|k| k.display_name)
}

/// Checks credential readiness strictly by env-var presence or file existence (never reads secrets).
pub fn probe_preset_auth_status(preset: Option<&str>) -> AgentAuthStatus {
    let Some(p) = preset else {
        return AgentAuthStatus::Unknown;
    };
    let Some(meta) = KNOWN_ACP_PRESETS.iter().find(|k| k.preset == p) else {
        return AgentAuthStatus::Unknown;
    };
    if meta.auth_env_vars.is_empty()
        && meta.auth_home_files.is_empty()
        && meta.config_dir_auth.is_none()
    {
        return AgentAuthStatus::Unknown;
    }
    for key in meta.auth_env_vars {
        if std::env::var_os(key).is_some_and(|v| !v.is_empty()) {
            return AgentAuthStatus::Ready;
        }
    }
    if let Some(home) = user_home_dir() {
        for rel in meta.auth_home_files {
            if home.join(rel).exists() {
                return AgentAuthStatus::Ready;
            }
        }
    }
    // Relocated state dir (`CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `CODEX_HOME`, ...): the
    // credentials no longer live under `$HOME`, so check the overridden dir instead.
    if let Some((env_key, files)) = meta.config_dir_auth {
        if let Some(dir) = env_dir(env_key) {
            if files.iter().any(|f| dir.join(f).exists()) {
                return AgentAuthStatus::Ready;
            }
        }
    }
    AgentAuthStatus::MissingCredentials
}

/// Reads `key` as a non-empty directory path.
fn env_dir(key: &str) -> Option<PathBuf> {
    std::env::var_os(key)
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

/// Resolves pi's agent dir, honoring `PI_CODING_AGENT_DIR` (fallback `$HOME/.pi/agent`).
pub fn pi_agent_dir() -> Option<PathBuf> {
    env_dir("PI_CODING_AGENT_DIR").or_else(|| user_home_dir().map(|h| h.join(".pi").join("agent")))
}

fn user_home_dir() -> Option<PathBuf> {
    crate::security::resolve_user_home_dir()
}

/// Well-known binary directories scanned in addition to `$PATH` (compensates for macOS/Windows GUI
/// launchers that do not inherit interactive shell PATH).
pub fn gui_extra_search_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    #[cfg(unix)]
    {
        dirs.push(PathBuf::from("/opt/homebrew/bin"));
        dirs.push(PathBuf::from("/usr/local/bin"));
        if let Some(home) = user_home_dir() {
            dirs.push(home.join(".local/bin"));
            dirs.push(home.join(".cargo/bin"));
            dirs.push(home.join(".npm-global/bin"));
            dirs.push(home.join(".pnpm-global/bin"));
            dirs.push(home.join(".volta/bin"));
            // Include installed nvm node bin directories (sorted newest-first best effort)
            let nvm_dir = home.join(".nvm/versions/node");
            if let Ok(rd) = std::fs::read_dir(&nvm_dir) {
                let mut versions: Vec<PathBuf> = rd
                    .flatten()
                    .map(|e| e.path().join("bin"))
                    .filter(|p| p.is_dir())
                    .collect();
                versions.sort();
                versions.reverse();
                dirs.extend(versions);
            }
        }
    }
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA").map(PathBuf::from) {
            dirs.push(local.join("Programs"));
        }
        if let Some(appdata) = std::env::var_os("APPDATA").map(PathBuf::from) {
            dirs.push(appdata.join("npm"));
        }
        if let Some(home) = user_home_dir() {
            dirs.push(home.join(".cargo").join("bin"));
            dirs.push(home.join(".local").join("bin"));
        }
    }
    // pi installs its own binaries (managed `bin/`, and npm-installed ACP agents such as
    // `pi-acp`) under the agent dir, which `PI_CODING_AGENT_DIR` can relocate.
    if let Some(pi_dir) = pi_agent_dir() {
        dirs.push(pi_dir.join("bin"));
        dirs.push(pi_dir.join("npm").join("bin"));
        dirs.push(pi_dir.join("npm").join("node_modules").join(".bin"));
    }
    dirs
}

/// Resolved executable command + argv for launching an ACP child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAcpCommand {
    pub program: String,
    pub args: Vec<String>,
    pub model_strategy: AgentModelStrategy,
    pub model_config_id: String,
}

/// Returns true when the profile configures non-empty `access_args.read_only` CLI flags.
pub fn read_only_cli_enforced(profile: &AgentProfileConfig) -> bool {
    !profile.access_args.read_only.is_empty()
}

/// Resolves the command, args, and model strategy for an ACP profile.
///
/// Important R3 invariant:
/// - For ACP runtime-switchable backends (`pi`, `opencode`, `kiro`, generic `acp` with `AcpConfigOption`/`AcpSetModel`),
///   `model` is NOT baked into `args`, so hot-switching models reuses the warm process!
/// - For CLI-arg presets (`gemini`, `cursor`, or `model_strategy = CliArg`), `model` / `extra_dirs`
///   ARE baked into `args`, which automatically produces a distinct `launch_key`.
/// - `access_args` configured on the profile are always reflected in `args` when non-empty.
pub fn resolve_acp_command(
    profile: &AgentProfileConfig,
    model: Option<&str>,
    extra_dirs: &[PathBuf],
    access: AgentAccessLevel,
) -> ResolvedAcpCommand {
    let preset = profile.preset.as_deref().unwrap_or("acp");
    let effective_model = model.or(profile.default_model.as_deref());

    let (default_bin, default_args, default_sub_args, default_strategy, default_config_id) =
        match preset {
            "pi" => (
                "pi-acp",
                vec![],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
            "gemini" => (
                "gemini",
                vec!["--acp".to_string()],
                vec![],
                AgentModelStrategy::CliArg,
                "model",
            ),
            "opencode" => (
                "opencode",
                vec!["acp".to_string()],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
            "cursor" => (
                "cursor-agent",
                vec![],
                vec!["acp".to_string()],
                AgentModelStrategy::CliArg,
                "model",
            ),
            "kiro" => (
                "kiro-cli",
                vec!["acp".to_string()],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
            "claude" => (
                "claude-code-acp",
                vec![],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
            "codex" => (
                "codex-acp",
                vec![],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
            _ => (
                "",
                vec![],
                vec![],
                AgentModelStrategy::AcpConfigOption,
                "model",
            ),
        };

    let program = profile
        .binary
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_bin)
        .to_string();

    let model_strategy = profile.model_strategy.unwrap_or(default_strategy);
    let model_config_id = profile
        .model_config_id
        .clone()
        .unwrap_or_else(|| default_config_id.to_string());

    let mut args = if profile.binary.is_some() && !profile.args.is_empty() {
        profile.args.clone()
    } else if !profile.args.is_empty() {
        let mut combined = default_args;
        combined.extend(profile.args.iter().cloned());
        combined
    } else {
        default_args
    };

    // Preset-specific CLI flags
    match preset {
        "gemini" => {
            if model_strategy == AgentModelStrategy::CliArg {
                if let Some(m) = effective_model {
                    args.push("-m".to_string());
                    args.push(m.to_string());
                }
            }
            for dir in extra_dirs {
                args.push("--include-directories".to_string());
                args.push(dir.to_string_lossy().into_owned());
            }
        }
        "cursor" => {
            if model_strategy == AgentModelStrategy::CliArg {
                if let Some(m) = effective_model {
                    args.push("--model".to_string());
                    args.push(m.to_string());
                }
            }
        }
        _ => {
            if model_strategy == AgentModelStrategy::CliArg {
                if let Some(m) = effective_model {
                    args.push("--model".to_string());
                    args.push(m.to_string());
                }
            }
        }
    }

    // L3 optional backend downscoping args per AgentAccessLevel
    let access_extra = match access {
        AgentAccessLevel::ReadOnly => &profile.access_args.read_only,
        AgentAccessLevel::Workspace => &profile.access_args.workspace,
        AgentAccessLevel::Full => &profile.access_args.full,
    };
    args.extend(access_extra.iter().cloned());

    // Trailing sub_args (e.g. `acp` for cursor-agent)
    if !profile.sub_args.is_empty() {
        args.extend(profile.sub_args.iter().cloned());
    } else {
        args.extend(default_sub_args);
    }

    ResolvedAcpCommand {
        program,
        args,
        model_strategy,
        model_config_id,
    }
}

/// Checks whether an executable program exists on disk or in `PATH` without spawning it.
/// Returns the resolved canonical path when found (used for lightweight `probe()` and `launch_key` fingerprint).
pub fn resolve_binary_in_path(program: &str, env_path: Option<&str>) -> Option<PathBuf> {
    resolve_binary_in_path_with_extras(program, env_path, &[])
}

/// Like `resolve_binary_in_path`, additionally searching `extra_dirs` after `$PATH`.
pub fn resolve_binary_in_path_with_extras(
    program: &str,
    env_path: Option<&str>,
    extra_dirs: &[PathBuf],
) -> Option<PathBuf> {
    if program.trim().is_empty() {
        return None;
    }
    let p = Path::new(program);
    if program.contains('/') || program.contains('\\') || p.is_absolute() {
        if is_executable_file(p) {
            return Some(dunce::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
        }
        return None;
    }

    let mut search_dirs: Vec<PathBuf> = env_path
        .map(std::ffi::OsString::from)
        .or_else(|| std::env::var_os("PATH"))
        .map(|pv| std::env::split_paths(&pv).collect())
        .unwrap_or_default();
    for dir in extra_dirs {
        if !search_dirs.contains(dir) {
            search_dirs.push(dir.clone());
        }
    }

    for dir in search_dirs {
        // Windows first: npm installs an extensionless POSIX `sh` shim next to `.cmd` wrappers, and
        // `CreateProcessW` cannot execute the shim (os error 193). Prefer the real executable.
        #[cfg(windows)]
        {
            for ext in [".exe", ".cmd", ".bat"] {
                let with_ext = dir.join(format!("{program}{ext}"));
                if is_executable_file(&with_ext) {
                    return Some(dunce::canonicalize(&with_ext).unwrap_or(with_ext));
                }
            }
            // Extensionless is only usable when it is a genuine PE image (no `.cmd` on offer).
            let candidate = dir.join(program);
            if is_pe_image(&candidate) {
                return Some(dunce::canonicalize(&candidate).unwrap_or(candidate));
            }
        }
        #[cfg(not(windows))]
        {
            let candidate = dir.join(program);
            if is_executable_file(&candidate) {
                return Some(dunce::canonicalize(&candidate).unwrap_or(candidate));
            }
        }
    }
    None
}

/// True when `path` is a Windows PE image (`MZ` magic).
///
/// `is_executable_file` only proves the file exists on Windows, so an extensionless POSIX shim
/// (which npm writes for Git Bash) would otherwise be mistaken for an executable and fail later
/// with `os error 193` at spawn time.
#[cfg(windows)]
fn is_pe_image(path: &Path) -> bool {
    use std::io::Read;
    if !is_executable_file(path) {
        return false;
    }
    let mut magic = [0u8; 2];
    std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut magic))
        .is_ok_and(|()| &magic == b"MZ")
}

/// Runs a short read-only CLI probe (`--version`, `--help`) with timeout and no console window.
async fn run_probe_command(
    bin_path: &Path,
    arg: &str,
    timeout: Duration,
) -> Result<std::process::Output, String> {
    let mut cmd = tokio::process::Command::new(bin_path);
    cmd.arg(arg)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Under minimal service managers (e.g. systemd without User=), HOME may be unset; backfill it
    // so launchers like `~/.pi/agent/bin/pi` can locate their managed Node runtime and extensions.
    #[cfg(unix)]
    if std::env::var_os("HOME").filter(|v| !v.is_empty()).is_none() {
        if let Some(home) = user_home_dir() {
            cmd.env("HOME", home);
        }
    }
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| format!("`{arg}` probe timed out"))?
        .map_err(|e| format!("`{arg}` probe failed: {e}"))
}

/// True when `path` starts with a `#!` shebang or a Mach-O / Universal binary magic header.
///
/// On macOS, `posix_spawnp` / `execvp` falls back to `/bin/sh` when `execve` returns `ENOEXEC`
/// for a `+x` file without `#!` or Mach-O magic. Checking the header before probing prevents
/// accidental shell execution of non-executable files and ensures discovery rejects them even if
/// `/bin/sh` would exit cleanly.
#[cfg(target_os = "macos")]
fn has_macos_executable_header(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut magic = [0u8; 4];
    let mut read = 0;
    while read < magic.len() {
        match file.read(&mut magic[read..]) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(_) => return false,
        }
    }
    if read >= 2 && &magic[..2] == b"#!" {
        return true;
    }
    if read < 4 {
        return false;
    }
    matches!(
        magic,
        // Mach-O 32/64-bit (big & little endian)
        [0xfe, 0xed, 0xfa, 0xce]
            | [0xce, 0xfa, 0xed, 0xfe]
            | [0xfe, 0xed, 0xfa, 0xcf]
            | [0xcf, 0xfa, 0xed, 0xfe]
            // Universal / Fat Mach-O 32/64-bit (big & little endian)
            | [0xca, 0xfe, 0xba, 0xbe]
            | [0xbe, 0xba, 0xfe, 0xca]
            | [0xca, 0xfe, 0xba, 0xbf]
            | [0xbf, 0xba, 0xfe, 0xca]
    )
}

/// Probes `--version` with a short timeout (3s), returning the first non-empty line.
///
/// Return values: `Ok(Some(version))` when the binary answered, `Ok(None)` when it ran but printed
/// nothing (or rejected `--version` with a non-exec exit code), `Err(reason)` when it could not be
/// executed at all (missing, not a valid image, timeout, signal death, or POSIX exec exit 126/127).
async fn probe_binary_version(bin_path: &Path) -> Result<Option<String>, String> {
    #[cfg(target_os = "macos")]
    if !has_macos_executable_header(bin_path) {
        return Err("not a valid Mach-O binary or `#!` script".to_string());
    }
    let output = run_probe_command(bin_path, "--version", Duration::from_secs(3)).await?;
    if matches!(output.status.code(), None | Some(126 | 127)) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let first_err = stderr
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("");
        return Err(format!(
            "`--version` exited with {}: {first_err}",
            output.status
        ));
    }
    if !output.status.success() {
        return Ok(None);
    }
    let text = if !output.stdout.is_empty() {
        String::from_utf8_lossy(&output.stdout).into_owned()
    } else {
        String::from_utf8_lossy(&output.stderr).into_owned()
    };
    Ok(text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(|l| l.chars().take(96).collect()))
}

/// Checks whether `bin_path --help` advertises `flag` (e.g. `pi` with `--acp` extension).
async fn probe_binary_supports_flag(bin_path: &Path, flag: &str) -> Result<bool, String> {
    let output = run_probe_command(bin_path, "--help", Duration::from_secs(5)).await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let first_err = stderr
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("");
        return Err(format!(
            "`--help` exited with {}: {first_err}",
            output.status
        ));
    }
    let has_flag = |bytes: &[u8]| {
        String::from_utf8_lossy(bytes)
            .split_whitespace()
            .any(|tok| tok.trim_end_matches(',') == flag)
    };
    Ok(has_flag(&output.stdout) || has_flag(&output.stderr))
}

/// Resolves an executable binary + launch args + version for a known preset.
///
/// For `pi`, prefers `pi --mode rpc --acp` when `pi --help` advertises `--acp` (e.g. bundled via
/// `pi-tachikoma`, supporting ACP v2) and falls back to standalone `pi-acp` otherwise.
async fn probe_preset_binary(
    preset: &KnownAcpPreset,
    env_path: Option<&str>,
    extra_dirs: &[PathBuf],
) -> Option<(PathBuf, Vec<String>, Option<String>)> {
    if preset.preset == "pi" {
        if let Some(pi_path) = resolve_binary_in_path_with_extras("pi", env_path, extra_dirs) {
            match probe_binary_version(&pi_path).await {
                Ok(version) => match probe_binary_supports_flag(&pi_path, "--acp").await {
                    Ok(true) => {
                        return Some((
                            pi_path,
                            vec!["--mode".to_string(), "rpc".to_string(), "--acp".to_string()],
                            version,
                        ));
                    }
                    Ok(false) => {}
                    Err(reason) => {
                        tracing::warn!(
                            preset = "pi",
                            binary = %pi_path.display(),
                            reason,
                            "pi --acp discovery probe failed"
                        );
                    }
                },
                Err(reason) => {
                    tracing::warn!(
                        preset = "pi",
                        binary = %pi_path.display(),
                        reason,
                        "skipping auto-discovered pi: binary is not executable"
                    );
                }
            }
        }
    }

    if let Some(bin_path) = resolve_binary_in_path_with_extras(preset.binary, env_path, extra_dirs)
    {
        match probe_binary_version(&bin_path).await {
            Ok(version) => return Some((bin_path, Vec::new(), version)),
            Err(reason) => {
                // An unspawnable binary must not be registered as healthy: that turns a resolution
                // bug into a late `os error 193` at turn start.
                tracing::warn!(
                    preset = preset.preset,
                    binary = %bin_path.display(),
                    reason,
                    "skipping auto-discovered agent: binary is not executable"
                );
            }
        }
    }

    None
}

/// Scans `PATH` + `extra_dirs` for installed ACP-compatible agents not already in `configured_ids`.
/// Auto-discovered profiles default to `max_access = Workspace` and NEVER enable `inbox_bridge`.
pub async fn discover_acp_profiles(
    configured_ids: &HashSet<String>,
    env_path: Option<&str>,
    extra_dirs: &[PathBuf],
) -> Vec<(String, AgentProfileConfig, AgentProfileInfo)> {
    let mut found = Vec::new();
    for preset in KNOWN_ACP_PRESETS {
        if configured_ids.contains(preset.preset) {
            continue;
        }
        let Some((bin_path, args, version)) =
            probe_preset_binary(preset, env_path, extra_dirs).await
        else {
            continue;
        };
        let bin_str = bin_path.to_string_lossy().into_owned();
        let available_models = crate::harness::acp::model_catalog::cached_model_catalog(
            Some(preset.preset),
            env_path,
            extra_dirs,
            &Default::default(),
        )
        .await;
        let mut auth_status = probe_preset_auth_status(Some(preset.preset));
        if auth_status == AgentAuthStatus::MissingCredentials
            && available_models.as_ref().is_some_and(|m| !m.is_empty())
        {
            auth_status = AgentAuthStatus::Ready;
        }
        let available_commands = crate::harness::acp::model_catalog::cached_command_catalog(
            Some(preset.preset),
            env_path,
            extra_dirs,
            &Default::default(),
            false,
        )
        .await;
        let cfg = AgentProfileConfig {
            kind: "acp".to_string(),
            preset: Some(preset.preset.to_string()),
            binary: Some(bin_str.clone()),
            args,
            max_access: AgentAccessLevel::Workspace,
            ..Default::default()
        };
        let info = AgentProfileInfo {
            profile_id: preset.preset.to_string(),
            kind: "acp".to_string(),
            display_name: Some(preset.display_name.to_string()),
            preset: Some(preset.preset.to_string()),
            source: AgentProfileSource::AutoDiscovered,
            auth_status,
            bin_path: Some(bin_str),
            max_access: AgentAccessLevel::Workspace,
            default_model: None,
            mcp_refs: Vec::new(),
            available: true,
            version,
            available_models,
            available_commands,
            capabilities: AgentHarnessCapabilities {
                supports_sessions: true,
                supports_interactive_permission: true,
                supports_streaming_delta: true,
                read_only_cli_enforced: read_only_cli_enforced(&cfg),
                ..Default::default()
            },
        };
        found.push((preset.preset.to_string(), cfg, info));
    }
    found
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Best-effort binary fingerprint `(canonical_path, size, mtime_nanos)` for `launch_key`.
pub fn binary_fingerprint(program: &str, env_path: Option<&str>) -> String {
    let Some(resolved) = resolve_binary_in_path(program, env_path) else {
        return format!("unresolved:{program}");
    };
    let Ok(meta) = std::fs::metadata(&resolved) else {
        return format!("path:{}", resolved.display());
    };
    let size = meta.len();
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{}:{size}:{mtime}", resolved.display())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    #[test]
    fn pi_agent_dir_honors_env_override_and_auth_probe_finds_it() {
        let _guard = env_lock().blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("auth.json"), b"{}").unwrap();
        let prev = std::env::var_os("PI_CODING_AGENT_DIR");
        std::env::set_var("PI_CODING_AGENT_DIR", dir.path());
        assert_eq!(pi_agent_dir().as_deref(), Some(dir.path()));
        assert_eq!(probe_preset_auth_status(Some("pi")), AgentAuthStatus::Ready);
        match prev {
            Some(v) => std::env::set_var("PI_CODING_AGENT_DIR", v),
            None => std::env::remove_var("PI_CODING_AGENT_DIR"),
        }
    }

    /// A binary that cannot be executed must not be reported as `available`.
    ///
    /// Regression guard for the Windows npm-shim bug (os error 193): resolution picked an
    /// extensionless POSIX shim, the `--version` probe failed, and the profile was still registered
    /// with `available: true`, so the failure only surfaced at turn start.
    #[tokio::test]
    async fn discovery_skips_binaries_that_cannot_execute() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        // Not a real executable: no shebang on unix, no PE header on windows.
        let broken = bin_dir.join("pi-acp");
        std::fs::write(&broken, b"this is not an executable").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        assert!(
            !found.iter().any(|(id, _, _)| id == "pi"),
            "an unexecutable binary must not be registered as a healthy profile: {found:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discovery_rejects_exec_error_exit_codes_and_ignores_nonzero_version_stderr() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let script = bin_dir.join("pi-acp");
        for exit_code in [126, 127] {
            std::fs::write(
                &script,
                format!("#!/bin/sh\necho 'exec failed' >&2\nexit {exit_code}\n"),
            )
            .unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

            let found =
                discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir))
                    .await;
            assert!(
                !found.iter().any(|(id, _, _)| id == "pi"),
                "exit code {exit_code} must not register a healthy profile: {found:?}"
            );
        }

        // A real CLI that rejects `--version` with exit 2 stays available, but must not report
        // stderr error text as its version string.
        std::fs::write(
            &script,
            "#!/bin/sh\necho 'unknown flag --version' >&2\nexit 2\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        let (_, _, info) = found
            .iter()
            .find(|(id, _, _)| id == "pi")
            .expect("binary rejecting --version with exit 2 should remain discoverable");
        assert_eq!(info.version, None);
    }

    #[cfg(unix)]
    #[test]
    fn resolve_prefers_the_executable_candidate_on_unix() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("gemini");
        std::fs::write(&real, "#!/bin/sh\necho hi\n").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o755)).unwrap();

        let resolved =
            resolve_binary_in_path_with_extras("gemini", Some(""), &[dir.path().to_path_buf()]);
        // Resolution canonicalizes, which on macOS rewrites `/var` to `/private/var`; compare
        // against the canonical form rather than the raw tempdir path.
        assert_eq!(resolved, Some(dunce::canonicalize(&real).unwrap()));
    }

    #[test]
    fn claude_auth_probe_honors_claude_config_dir() {
        let _guard = env_lock().blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".credentials.json"), b"{}").unwrap();
        let prev = std::env::var_os("CLAUDE_CONFIG_DIR");
        std::env::set_var("CLAUDE_CONFIG_DIR", dir.path());
        assert_eq!(
            probe_preset_auth_status(Some("claude")),
            AgentAuthStatus::Ready
        );
        match prev {
            Some(v) => std::env::set_var("CLAUDE_CONFIG_DIR", v),
            None => std::env::remove_var("CLAUDE_CONFIG_DIR"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discovery_falls_back_to_pi_with_acp_flag() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let fake_pi = bin_dir.join("pi");
        std::fs::write(
            &fake_pi,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo '1.10.0'; elif [ \"$1\" = \"--help\" ]; then echo '  --acp  Serve ACP on stdio (requires --mode rpc)'; fi\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        let (_, cfg, info) = found
            .iter()
            .find(|(id, _, _)| id == "pi")
            .expect("pi with --acp should be discovered");
        assert_eq!(info.version.as_deref(), Some("1.10.0"));
        assert_eq!(cfg.args, vec!["--mode", "rpc", "--acp"]);

        let resolved = resolve_acp_command(cfg, None, &[], AgentAccessLevel::Workspace);
        assert_eq!(resolved.args, vec!["--mode", "rpc", "--acp"]);
        assert_eq!(resolved.model_strategy, AgentModelStrategy::AcpConfigOption);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discovery_skips_pi_without_acp_flag() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let fake_pi = bin_dir.join("pi");
        std::fs::write(
            &fake_pi,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo '1.10.0'; elif [ \"$1\" = \"--help\" ]; then echo 'Usage: pi [options]'; fi\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        assert!(
            !found.iter().any(|(id, _, _)| id == "pi"),
            "pi without --acp flag must not be discovered as ACP agent"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discovery_prefers_pi_with_acp_flag_over_legacy_pi_acp() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let fake_pi_acp = bin_dir.join("pi-acp");
        std::fs::write(&fake_pi_acp, "#!/bin/sh\necho 'pi-acp 0.0.37'\n").unwrap();
        std::fs::set_permissions(&fake_pi_acp, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fake_pi = bin_dir.join("pi");
        std::fs::write(
            &fake_pi,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo '1.10.0'; elif [ \"$1\" = \"--help\" ]; then echo '  --acp  Serve ACP on stdio'; fi\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        let (_, cfg, info) = found
            .iter()
            .find(|(id, _, _)| id == "pi")
            .expect("pi should be discovered");
        assert_eq!(info.version.as_deref(), Some("1.10.0"));
        assert_eq!(cfg.args, vec!["--mode", "rpc", "--acp"]);

        // Without --acp support on `pi`, discovery falls back to standalone `pi-acp`.
        std::fs::write(
            &fake_pi,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo '1.10.0'; elif [ \"$1\" = \"--help\" ]; then echo 'Usage: pi [options]'; fi\n",
        )
        .unwrap();
        let fallback =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
        let (_, cfg, info) = fallback
            .iter()
            .find(|(id, _, _)| id == "pi")
            .expect("pi-acp fallback should be discovered");
        assert_eq!(info.version.as_deref(), Some("pi-acp 0.0.37"));
        assert!(cfg.args.is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discovery_recovers_pi_with_acp_and_auth_when_home_env_is_unset() {
        use std::os::unix::fs::PermissionsExt;

        let _guard = env_lock().lock().await;
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        // Mimic `~/.pi/agent/bin/pi`, which fails when HOME is unset in minimal systemd units.
        let fake_pi = bin_dir.join("pi");
        std::fs::write(
            &fake_pi,
            "#!/bin/sh\nif [ -z \"$HOME\" ]; then echo 'HOME missing' >&2; exit 1; fi\nif [ \"$1\" = \"--version\" ]; then echo '1.10.0'; elif [ \"$1\" = \"--help\" ]; then echo '  --acp  Serve ACP on stdio (requires --mode rpc)'; fi\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let agent_dir = dir.path().join("pi-agent");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::write(agent_dir.join("models.json"), b"{}").unwrap();

        let prev_home = std::env::var_os("HOME");
        let prev_pi_dir = std::env::var_os("PI_CODING_AGENT_DIR");
        std::env::remove_var("HOME");
        std::env::set_var("PI_CODING_AGENT_DIR", &agent_dir);

        let resolved_home = user_home_dir();
        let auth_status = probe_preset_auth_status(Some("pi"));
        let found =
            discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;

        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }
        match prev_pi_dir {
            Some(v) => std::env::set_var("PI_CODING_AGENT_DIR", v),
            None => std::env::remove_var("PI_CODING_AGENT_DIR"),
        }

        assert!(
            resolved_home.is_some(),
            "user_home_dir must fall back to OS passwd when HOME is unset"
        );
        assert_eq!(auth_status, AgentAuthStatus::Ready);
        let (_, cfg, info) = found
            .iter()
            .find(|(id, _, _)| id == "pi")
            .expect("pi with --acp should still be discovered when HOME env is unset");
        assert_eq!(cfg.args, vec!["--mode", "rpc", "--acp"]);
        assert_eq!(info.version.as_deref(), Some("1.10.0"));
    }
}
