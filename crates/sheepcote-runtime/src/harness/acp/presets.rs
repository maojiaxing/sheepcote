//! Built-in ACP Presets (`pi` Phase 1 flagship, `acp` generic, `gemini`, `opencode`, `cursor`, `kiro`)
//! and command/argument resolution.

use sheepcote_core::config::{AgentModelStrategy, AgentProfileConfig};
use sheepcote_proto::methods::AgentAccessLevel;
use std::path::{Path, PathBuf};

/// Resolved executable command + argv for launching an ACP child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAcpCommand {
    pub program: String,
    pub args: Vec<String>,
    pub model_strategy: AgentModelStrategy,
    pub model_config_id: String,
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

    let path_var = env_path
        .map(std::ffi::OsString::from)
        .or_else(|| std::env::var_os("PATH"))?;

    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(program);
        if is_executable_file(&candidate) {
            return Some(dunce::canonicalize(&candidate).unwrap_or(candidate));
        }
        #[cfg(windows)]
        {
            for ext in [".exe", ".cmd", ".bat"] {
                let with_ext = dir.join(format!("{program}{ext}"));
                if is_executable_file(&with_ext) {
                    return Some(dunce::canonicalize(&with_ext).unwrap_or(with_ext));
                }
            }
        }
    }
    None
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
