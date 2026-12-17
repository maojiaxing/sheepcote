//! `herdr-core` (Generation 1) compatible local transport and wire protocol adapter.
//!
//! Strictly isolated from `http/` and `ssh/`. Holds zero persistent business state;
//! maintains only connection-scoped protocol translation state (`pending_rpcs`,
//! internal `events` channel bridging, and Phase 2 `terminal.put_*` upload staging).

pub mod adapter;
pub mod bridge;
pub mod codec;
pub mod errors;
pub mod handshake;
pub mod server;
pub mod terminal_ids;
pub mod upload;

use sheepcote_core::config::HerdrCompatConfig;
use sheepcote_core::ports::PrincipalRecord;
use sheepcote_proto::frame::MAX_STREAM_FRAME_LEN;
use std::path::{Path, PathBuf};

pub use adapter::{herdr_openrpc_document, HerdrFramedTransport};
pub use bridge::{query_herdr_schema, run_stdio_bridge};
pub use server::serve_herdr;
pub use terminal_ids::HerdrTerminalAddressMap;

/// Dedicated `store` namespace storing `herdr-core` `doc.*` JSON documents.
pub const HERDR_DOC_NAMESPACE: &str = "herdr_doc";

/// Default synthetic admin principal ID used for audit attribution on the `herdr` socket.
pub const DEFAULT_HERDR_PRINCIPAL_ID: &str = "local-herdr";

/// Runtime configuration for the `herdr-core` compatible transport listener.
#[derive(Debug, Clone)]
pub struct HerdrConfig {
    /// Optional explicit socket path (or Windows pipe name); derived automatically when `None`.
    pub socket_path: Option<PathBuf>,
    /// Session name (default: `"default"`).
    pub session_name: String,
    /// Stable 32-hex core identity reported in `hello` / `server.status` (`core.id`).
    pub core_id: String,
    /// Display hostname reported in `hello` / `server.status` (`core.name`).
    pub core_name: String,
    /// Synthetic OS-user-gated local principal attributed to incoming connections.
    pub local_principal: PrincipalRecord,
    /// Maximum inbound `Ch >= 1` frame chunk size forwarded to `CloudRuntime` (default: 64 KiB).
    pub max_stream_chunk_len: usize,
    /// Optional interactive default shell argv for `terminal.run` without argv/cmd/line.
    pub default_shell: Option<Vec<String>>,
    /// Stable `herdr-core` IDs and reverse routing for native Sheepcote terminal IDs.
    pub terminal_addresses: HerdrTerminalAddressMap,
}

impl Default for HerdrConfig {
    fn default() -> Self {
        Self {
            socket_path: None,
            session_name: "default".to_string(),
            core_id: generate_core_id(),
            core_name: resolve_hostname(),
            local_principal: default_herdr_principal(None),
            max_stream_chunk_len: MAX_STREAM_FRAME_LEN,
            default_shell: None,
            terminal_addresses: HerdrTerminalAddressMap::default(),
        }
    }
}

impl HerdrConfig {
    /// Builds a runtime `HerdrConfig` from `[herdr]` TOML configuration.
    pub fn from_compat_config(cfg: &HerdrCompatConfig) -> Self {
        Self {
            socket_path: cfg.socket_path.clone(),
            session_name: cfg.session.clone(),
            core_id: generate_core_id(),
            core_name: resolve_hostname(),
            local_principal: default_herdr_principal(cfg.principal_id.as_deref()),
            max_stream_chunk_len: cfg.max_stream_chunk_len.clamp(1, MAX_STREAM_FRAME_LEN),
            default_shell: cfg.default_shell.clone(),
            terminal_addresses: HerdrTerminalAddressMap::default(),
        }
    }

    /// Builds a runtime `HerdrConfig` with a persistent `core_id` stored under `state_dir`.
    pub fn from_compat_config_with_state_dir(cfg: &HerdrCompatConfig, state_dir: &Path) -> Self {
        let mut out = Self::from_compat_config(cfg);
        out.core_id = load_or_create_core_id(state_dir);
        out.terminal_addresses = HerdrTerminalAddressMap::open(state_dir);
        out
    }

    /// Resolves the active endpoint path using the `herdr-core` precedence order:
    /// 1. `HC_SOCKET` environment variable
    /// 2. Explicit `self.socket_path`
    /// 3. Unix: `$XDG_RUNTIME_DIR/herdr-core/<session>.sock` or `/run/user/<uid>/herdr-core/<session>.sock`
    /// 4. Unix fallback: `$HOME/.local/state/herdr-core/<session>/<session>.sock`
    ///    (Windows: `\\.\pipe\herdr-core-<session>`)
    pub fn resolve_socket_path(&self) -> PathBuf {
        resolve_socket_path(self.socket_path.as_deref(), &self.session_name)
    }
}

/// Generates a 32-character lowercase hex core ID matching upstream `herdr-core` format.
pub fn generate_core_id() -> String {
    let mut raw = [0u8; 16];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut raw);
    hex::encode(raw)
}

/// Loads a persistent `herdr_core_id` from `state_dir` or generates and persists a new one.
pub fn load_or_create_core_id(state_dir: &Path) -> String {
    let id_path = state_dir.join("herdr_core_id");
    if let Ok(existing) = std::fs::read_to_string(&id_path) {
        let trimmed = existing.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let id = generate_core_id();
    if let Err(e) =
        std::fs::create_dir_all(state_dir).and_then(|_| std::fs::write(&id_path, format!("{id}\n")))
    {
        tracing::warn!(path = %id_path.display(), error = %e, "failed persisting herdr_core_id");
    }
    id
}

/// Resolves the host display name for `core.name`.
pub fn resolve_hostname() -> String {
    #[cfg(unix)]
    {
        for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
            if let Ok(raw) = std::fs::read_to_string(path) {
                let name = raw.trim();
                if !name.is_empty() {
                    return name.to_string();
                }
            }
        }
    }
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    "sheepcote".to_string()
}

/// Constructs a synthetic OS-user-gated admin principal matching `LocalTransport`'s trust boundary,
/// with an optional custom audit `principal_id` (defaults to `"local-herdr"`).
pub fn default_herdr_principal(principal_id: Option<&str>) -> PrincipalRecord {
    let mut p = PrincipalRecord::local_admin();
    let id = principal_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_HERDR_PRINCIPAL_ID);
    p.id = id.to_string();
    p
}

/// Resolves the interactive default shell argv for `terminal.run` without `argv`/`cmd`/`line`:
/// 1. Explicit `[herdr].default_shell` config (verbatim, preserving flags/paths)
/// 2. Unix `$SHELL` environment variable basename (e.g. `/bin/zsh` -> `["zsh"]`) so bare-name
///    sandbox allowlists like `["zsh"]` match cleanly
/// 3. Platform fallback: `["sh"]` on Unix, `["pwsh"]` on Windows
pub fn resolve_default_shell(configured: Option<&[String]>) -> Vec<String> {
    let env_shell = std::env::var("SHELL").ok();
    resolve_default_shell_with_env(configured, env_shell.as_deref())
}

pub(crate) fn resolve_default_shell_with_env(
    configured: Option<&[String]>,
    shell_env: Option<&str>,
) -> Vec<String> {
    if let Some(argv) = configured {
        if !argv.is_empty() && !argv[0].trim().is_empty() {
            return argv.to_vec();
        }
    }
    #[cfg(unix)]
    {
        if let Some(raw) = shell_env.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(name) = Path::new(raw)
                .file_name()
                .and_then(|s| s.to_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return vec![name.to_string()];
            }
        }
        vec!["sh".to_string()]
    }
    #[cfg(windows)]
    {
        let _ = shell_env;
        vec!["pwsh".to_string()]
    }
}

/// Shared socket path resolver used by both `serve_herdr` and CLI `herdr-connect` / `herdr-schema`.
pub fn resolve_socket_path(explicit: Option<&Path>, session_name: &str) -> PathBuf {
    let env_socket = std::env::var("HC_SOCKET").ok();
    resolve_socket_path_with_env(
        env_socket.as_deref(),
        explicit,
        session_name,
        std::env::var("XDG_RUNTIME_DIR").ok().as_deref(),
        std::env::var("HOME").ok().as_deref(),
    )
}

pub(crate) fn resolve_socket_path_with_env(
    hc_socket_env: Option<&str>,
    explicit: Option<&Path>,
    session_name: &str,
    xdg_runtime_dir: Option<&str>,
    home_dir: Option<&str>,
) -> PathBuf {
    if let Some(raw) = hc_socket_env.map(str::trim).filter(|s| !s.is_empty()) {
        return PathBuf::from(raw);
    }
    if let Some(path) = explicit {
        return path.to_path_buf();
    }

    let session = if session_name.trim().is_empty() {
        "default"
    } else {
        session_name.trim()
    };

    #[cfg(windows)]
    {
        let _ = (xdg_runtime_dir, home_dir);
        PathBuf::from(format!(r"\\.\pipe\herdr-core-{session}"))
    }

    #[cfg(unix)]
    {
        if let Some(xdg) = xdg_runtime_dir.map(str::trim).filter(|s| !s.is_empty()) {
            let xdg_path = PathBuf::from(xdg);
            if xdg_path.is_dir() {
                return xdg_path.join("herdr-core").join(format!("{session}.sock"));
            }
        }

        if let Some(uid) = current_unix_uid() {
            let run_user = PathBuf::from(format!("/run/user/{uid}"));
            if run_user.is_dir() {
                return run_user.join("herdr-core").join(format!("{session}.sock"));
            }
        }

        if let Some(home) = home_dir.map(str::trim).filter(|s| !s.is_empty()) {
            return PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("herdr-core")
                .join(session)
                .join(format!("{session}.sock"));
        }

        std::env::temp_dir()
            .join("herdr-core")
            .join(format!("{session}.sock"))
    }
}

#[cfg(unix)]
fn current_unix_uid() -> Option<u32> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata("/proc/self").ok().map(|m| m.uid())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_path_precedence_honors_env_then_explicit_then_xdg_then_home() {
        let tmp = std::env::temp_dir();
        let tmp_str = tmp.to_string_lossy().to_string();

        // 1. HC_SOCKET beats explicit
        let p = resolve_socket_path_with_env(
            Some("/custom/env.sock"),
            Some(Path::new("/explicit.sock")),
            "default",
            Some(&tmp_str),
            Some("/home/alice"),
        );
        assert_eq!(p, PathBuf::from("/custom/env.sock"));

        // 2. Explicit beats XDG/home
        let p = resolve_socket_path_with_env(
            None,
            Some(Path::new("/explicit.sock")),
            "default",
            Some(&tmp_str),
            Some("/home/alice"),
        );
        assert_eq!(p, PathBuf::from("/explicit.sock"));

        #[cfg(unix)]
        {
            // 3. Existing XDG_RUNTIME_DIR
            let p = resolve_socket_path_with_env(
                None,
                None,
                "work",
                Some(&tmp_str),
                Some("/home/alice"),
            );
            assert_eq!(p, tmp.join("herdr-core").join("work.sock"));
        }
    }

    #[test]
    fn default_herdr_principal_uses_admin_role_and_custom_id() {
        let p = default_herdr_principal(None);
        assert_eq!(p.id, DEFAULT_HERDR_PRINCIPAL_ID);
        assert!(p.is_admin());

        let custom = default_herdr_principal(Some("herdr-dev"));
        assert_eq!(custom.id, "herdr-dev");
        assert!(custom.is_admin());
    }

    #[test]
    fn default_shell_resolution_precedence_and_basename_extraction() {
        // 1. Explicit config overrides $SHELL verbatim (including flags)
        let configured = vec!["zsh".to_string(), "-l".to_string()];
        assert_eq!(
            resolve_default_shell_with_env(Some(&configured), Some("/bin/bash")),
            vec!["zsh".to_string(), "-l".to_string()]
        );

        #[cfg(unix)]
        {
            // 2. Unix $SHELL extracts basename so bare-name sandbox allowlist matches
            assert_eq!(
                resolve_default_shell_with_env(None, Some("/bin/zsh")),
                vec!["zsh".to_string()]
            );
            assert_eq!(
                resolve_default_shell_with_env(None, Some("/usr/local/bin/fish")),
                vec!["fish".to_string()]
            );
            // 3. Empty/missing $SHELL falls back to ["sh"]
            assert_eq!(
                resolve_default_shell_with_env(None, None),
                vec!["sh".to_string()]
            );
            assert_eq!(
                resolve_default_shell_with_env(None, Some("   ")),
                vec!["sh".to_string()]
            );
        }

        // Verify translate_request_with_shell uses configured default_shell for no-arg terminal.run
        // while keeping string `line`/`cmd` on POSIX `sh -c`.
        let no_arg = sheepcote_proto::rpc::RpcRequest::new(
            sheepcote_proto::rpc::RpcId::Number(1),
            "terminal.run",
            serde_json::json!({}),
        );
        match crate::herdr::adapter::translate_request_with_shell(no_arg, true, Some(&configured)) {
            crate::herdr::adapter::TranslatedRequest::Forward { req, .. } => {
                assert_eq!(req.params["argv"], serde_json::json!(["zsh", "-l"]));
            }
            _ => panic!("expected Forward"),
        }

        let with_line = sheepcote_proto::rpc::RpcRequest::new(
            sheepcote_proto::rpc::RpcId::Number(2),
            "terminal.run",
            serde_json::json!({ "line": "echo hi" }),
        );
        match crate::herdr::adapter::translate_request_with_shell(
            with_line,
            true,
            Some(&configured),
        ) {
            crate::herdr::adapter::TranslatedRequest::Forward { req, .. } => {
                assert_eq!(
                    req.params["argv"],
                    serde_json::json!(["sh", "-c", "echo hi"])
                );
            }
            _ => panic!("expected Forward"),
        }
    }
}
