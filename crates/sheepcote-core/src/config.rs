//! Shared `sheepcote.toml` configuration structures, defaults, and byte-size parser.

use serde::{Deserialize, Deserializer, Serialize};
use sheepcote_proto::methods::{NamespaceAccess, PrincipalRecord};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Once;
use thiserror::Error;

/// Default byte-based scrollback capacity for `libghostty-vt` terminals (`10 MiB`).
pub const DEFAULT_VT_SCROLLBACK_BYTES: usize = 10 * 1024 * 1024;
/// Default per-terminal Kitty Graphics image storage limit (`16 MiB`).
pub const DEFAULT_VT_KITTY_IMAGE_STORAGE_BYTES: &str = "16MiB";

fn default_vt_kitty_image_storage_bytes() -> String {
    DEFAULT_VT_KITTY_IMAGE_STORAGE_BYTES.to_string()
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ShellArgvInput {
    Single(String),
    Argv(Vec<String>),
}

fn deserialize_optional_shell_argv<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<ShellArgvInput>::deserialize(deserializer)?;
    Ok(opt.map(|input| match input {
        ShellArgvInput::Single(s) => vec![s],
        ShellArgvInput::Argv(v) => v,
    }))
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid byte size `{0}`")]
    InvalidByteSize(String),
    #[error("invalid configuration: {0}")]
    Validation(String),
    #[error("failed to parse TOML: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Parses human-readable byte sizes (`"128MiB"`, `"10GiB"`, `"64KiB"`, `"1024"`, etc.).
pub fn parse_byte_size(input: &str) -> Result<u64, ConfigError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(ConfigError::InvalidByteSize(input.to_string()));
    }
    let split_idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num_part = &s[..split_idx];
    let unit_part = s[split_idx..].trim().to_ascii_lowercase();
    let base: u64 = num_part
        .parse()
        .map_err(|_| ConfigError::InvalidByteSize(input.to_string()))?;
    let mult: u64 = match unit_part.as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "ki" | "kib" => 1024,
        "m" | "mb" => 1_000_000,
        "mi" | "mib" => 1024 * 1024,
        "g" | "gb" => 1_000_000_000,
        "gi" | "gib" => 1024 * 1024 * 1024,
        _ => return Err(ConfigError::InvalidByteSize(input.to_string())),
    };
    base.checked_mul(mult)
        .ok_or_else(|| ConfigError::InvalidByteSize(input.to_string()))
}

/// Top-level `sheepcote.toml` container.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SheepcoteConfig {
    #[serde(default)]
    pub hub: HubConfig,
    #[serde(default)]
    pub worker: WorkerConfig,
    #[serde(default)]
    pub herdr: HerdrCompatConfig,
}

impl SheepcoteConfig {
    pub fn from_toml_str(s: &str) -> Result<Self, ConfigError> {
        let cfg: Self = toml::from_str(s)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load_file(path: &std::path::Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)?;
        Self::from_toml_str(&content)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.hub.validate()?;
        self.worker.validate()?;
        self.herdr.validate()?;
        Ok(())
    }
}

/// `[herdr]` section configuration (`herdr-core` compatible local Socket / Named Pipe endpoint).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HerdrCompatConfig {
    pub enabled: bool,
    pub session: String,
    pub socket_path: Option<PathBuf>,
    pub principal_id: Option<String>,
    pub max_stream_chunk_len: usize,
    /// Optional interactive default shell argv for `terminal.run` without argv/cmd/line.
    /// Accepts either a single string (`"zsh"`) or argv array (`["zsh", "-l"]`).
    /// When unset, falls back to basename of `$SHELL` on Unix, then `"sh"` (or `"pwsh"` on Windows).
    #[serde(default, deserialize_with = "deserialize_optional_shell_argv")]
    pub default_shell: Option<Vec<String>>,
}

impl Default for HerdrCompatConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            session: "default".to_string(),
            socket_path: None,
            principal_id: None,
            max_stream_chunk_len: sheepcote_proto::frame::MAX_STREAM_FRAME_LEN,
            default_shell: None,
        }
    }
}

impl HerdrCompatConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.session.trim().is_empty() {
            return Err(ConfigError::Validation(
                "herdr.session must not be empty".to_string(),
            ));
        }
        if self.session.contains('/') || self.session.contains('\\') || self.session.contains("..")
        {
            return Err(ConfigError::Validation(
                "herdr.session must not contain path separators or '..'".to_string(),
            ));
        }
        if self.max_stream_chunk_len == 0
            || self.max_stream_chunk_len > sheepcote_proto::frame::MAX_STREAM_FRAME_LEN
        {
            return Err(ConfigError::Validation(format!(
                "herdr.max_stream_chunk_len must be in 1..={}",
                sheepcote_proto::frame::MAX_STREAM_FRAME_LEN
            )));
        }
        if let Some(ref argv) = self.default_shell {
            if argv.is_empty() || argv[0].trim().is_empty() {
                return Err(ConfigError::Validation(
                    "herdr.default_shell must be non-empty with a non-empty program name"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// Hub process operating mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HubRole {
    #[default]
    Hub,
    Standalone,
}

impl HubRole {
    pub fn as_str(self) -> &'static str {
        match self {
            HubRole::Hub => "hub",
            HubRole::Standalone => "standalone",
        }
    }
}

/// Bootstrap principal entry (loaded ONLY on first start when `redb::principals` is empty).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapPrincipal {
    pub id: String,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub pubkey_fingerprints: Vec<String>,
    #[serde(default)]
    pub cert_sha256_fingerprints: Vec<String>,
    #[serde(default)]
    pub token_hashes: Vec<String>,
    #[serde(default)]
    pub allowed_methods: Vec<String>,
    #[serde(default)]
    pub allowed_namespaces: BTreeMap<String, NamespaceAccess>,
    #[serde(default)]
    pub allowed_machines: Vec<String>,
}

impl From<BootstrapPrincipal> for PrincipalRecord {
    fn from(b: BootstrapPrincipal) -> Self {
        PrincipalRecord {
            id: b.id,
            roles: b.roles,
            pubkey_fingerprints: b.pubkey_fingerprints,
            cert_sha256_fingerprints: b.cert_sha256_fingerprints,
            token_hashes: b.token_hashes,
            allowed_methods: b.allowed_methods,
            allowed_namespaces: b.allowed_namespaces,
            allowed_machines: b.allowed_machines,
        }
    }
}

/// `[hub]` section configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HubConfig {
    pub role: HubRole,
    pub ssh_listen: String,
    pub http_listen: String,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub mtls_ca: Option<PathBuf>,
    pub allow_insecure_http: bool,
    pub ssh_host_key: PathBuf,
    pub state_dir: PathBuf,
    pub bootstrap_principals: Vec<BootstrapPrincipal>,

    pub immediate_concurrency_per_session: usize,
    pub long_wait_concurrency_per_session: usize,
    pub rpc_rate_limit_per_principal_min: u32,
    pub agent_heartbeat_timeout_s: u64,
    pub group_commit_max_batch: usize,
    pub global_relay_buffer_limit: String,
    pub event_bus_ring_capacity: usize,
    pub total_blobs_quota: String,
    pub max_blob_size: String,

    // Inbox lease & breaker defaults
    pub inbox_delivery_lease_s: u64,
    pub inbox_ack_lease_s: u64,
    pub inbox_max_hold_extend_s: u64,
    pub inbox_max_hold_total_s: u64,
    pub inbox_max_retries: u32,
    pub inbox_max_releases: u32,
    pub inbox_release_base_backoff_s: u64,
    pub inbox_release_max_backoff_s: u64,
    pub inbox_max_hops: u32,
    pub inbox_max_fanout: u32,
    pub inbox_send_rate_per_agent_min: u32,
    pub inbox_send_rate_per_principal_min: u32,
    pub inbox_archive_retention_days: u64,
    pub store_tombstone_retention_days: u64,
    pub idempotency_ttl_hours: u64,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            role: HubRole::Hub,
            ssh_listen: "127.0.0.1:2222".to_string(),
            http_listen: "127.0.0.1:8443".to_string(),
            tls_cert: None,
            tls_key: None,
            mtls_ca: None,
            allow_insecure_http: false,
            ssh_host_key: PathBuf::from("./state/hub_ssh_host_ed25519"),
            state_dir: PathBuf::from("./state/sheepcote/hub"),
            bootstrap_principals: Vec::new(),

            immediate_concurrency_per_session: 64,
            long_wait_concurrency_per_session: 16,
            rpc_rate_limit_per_principal_min: 600,
            agent_heartbeat_timeout_s: 45,
            group_commit_max_batch: 64,
            global_relay_buffer_limit: "128MiB".to_string(),
            event_bus_ring_capacity: 16_384,
            total_blobs_quota: "10GiB".to_string(),
            max_blob_size: "256MiB".to_string(),

            inbox_delivery_lease_s: 30,
            inbox_ack_lease_s: 60,
            inbox_max_hold_extend_s: 300,
            inbox_max_hold_total_s: 86_400,
            inbox_max_retries: 5,
            inbox_max_releases: 30,
            inbox_release_base_backoff_s: 10,
            inbox_release_max_backoff_s: 300,
            inbox_max_hops: 10,
            inbox_max_fanout: 5,
            inbox_send_rate_per_agent_min: 60,
            inbox_send_rate_per_principal_min: 200,
            inbox_archive_retention_days: 30,
            store_tombstone_retention_days: 7,
            idempotency_ttl_hours: 24,
        }
    }
}

impl HubConfig {
    pub fn global_relay_buffer_limit_bytes(&self) -> Result<u64, ConfigError> {
        parse_byte_size(&self.global_relay_buffer_limit)
    }

    pub fn total_blobs_quota_bytes(&self) -> Result<u64, ConfigError> {
        parse_byte_size(&self.total_blobs_quota)
    }

    pub fn max_blob_size_bytes(&self) -> Result<u64, ConfigError> {
        parse_byte_size(&self.max_blob_size)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err(ConfigError::Validation(
                "configure both hub.tls_cert and hub.tls_key for HTTPS/WSS".to_string(),
            ));
        }
        if self.mtls_ca.is_some() && self.tls_cert.is_none() {
            return Err(ConfigError::Validation(
                "hub.mtls_ca requires HTTPS/WSS".to_string(),
            ));
        }
        self.global_relay_buffer_limit_bytes()?;
        self.total_blobs_quota_bytes()?;
        self.max_blob_size_bytes()?;
        if self.group_commit_max_batch == 0 {
            return Err(ConfigError::Validation(
                "group_commit_max_batch must be >= 1".to_string(),
            ));
        }
        if self.event_bus_ring_capacity == 0 {
            return Err(ConfigError::Validation(
                "event_bus_ring_capacity must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

/// `[worker]` section configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerConfig {
    pub state_dir: PathBuf,
    pub machine_allowed_roots: Vec<PathBuf>,
    pub allowed_exec_prefixes: Vec<Vec<String>>,
    pub strip_env_prefixes: Vec<String>,
    pub draft_idle_timeout_s: u64,
    /// Preferred byte-based scrollback cap for `libghostty-vt` (default: `"10MiB"`).
    #[serde(default)]
    pub vt_scrollback_bytes: Option<String>,
    /// Deprecated line-based fallback (used only if `vt_scrollback_bytes` is unset; 1 line ≈ 512B).
    #[serde(default)]
    pub vt_scrollback_lines: Option<usize>,
    /// Per-terminal Kitty Graphics image storage limit (default: `"16MiB"`, `"0"` disables).
    #[serde(default = "default_vt_kitty_image_storage_bytes")]
    pub vt_kitty_image_storage_bytes: String,
    pub holder_ring_buffer: String,
    pub attach_backlog_limit: String,
    pub max_terminals_per_node: usize,
    pub terminal_staging_quota: String,
    pub node_staging_quota: String,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            state_dir: PathBuf::from("./state/sheepcote/worker"),
            machine_allowed_roots: Vec::new(),
            allowed_exec_prefixes: Vec::new(),
            strip_env_prefixes: vec!["SHEEPCOTE_".to_string()],
            draft_idle_timeout_s: 60,
            vt_scrollback_bytes: None,
            vt_scrollback_lines: None,
            vt_kitty_image_storage_bytes: default_vt_kitty_image_storage_bytes(),
            holder_ring_buffer: "2MiB".to_string(),
            attach_backlog_limit: "4MiB".to_string(),
            max_terminals_per_node: 32,
            terminal_staging_quota: "256MiB".to_string(),
            node_staging_quota: "1GiB".to_string(),
        }
    }
}

impl WorkerConfig {
    /// Resolves the effective byte-based VT scrollback cap:
    /// 1. Explicit `vt_scrollback_bytes` if configured
    /// 2. Deprecated `vt_scrollback_lines * 512` if configured (logs a one-time warning)
    /// 3. Default `10 MiB`
    pub fn effective_vt_scrollback_bytes(&self) -> Result<usize, ConfigError> {
        if let Some(ref raw) = self.vt_scrollback_bytes {
            return Ok(parse_byte_size(raw)? as usize);
        }
        if let Some(lines) = self.vt_scrollback_lines {
            static WARN_ONCE: Once = Once::new();
            WARN_ONCE.call_once(|| {
                tracing::warn!(
                    vt_scrollback_lines = lines,
                    "worker.vt_scrollback_lines is deprecated; migrate to worker.vt_scrollback_bytes (e.g. \"10MiB\")"
                );
            });
            return Ok(lines.saturating_mul(512));
        }
        Ok(DEFAULT_VT_SCROLLBACK_BYTES)
    }

    pub fn vt_kitty_image_storage_limit_bytes(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.vt_kitty_image_storage_bytes)? as usize)
    }

    pub fn holder_ring_buffer_bytes(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.holder_ring_buffer)? as usize)
    }

    pub fn attach_backlog_limit_bytes(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.attach_backlog_limit)? as usize)
    }

    pub fn terminal_staging_quota_bytes(&self) -> Result<u64, ConfigError> {
        parse_byte_size(&self.terminal_staging_quota)
    }

    pub fn node_staging_quota_bytes(&self) -> Result<u64, ConfigError> {
        parse_byte_size(&self.node_staging_quota)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        for prefix in &self.allowed_exec_prefixes {
            if prefix.is_empty() || prefix[0].is_empty() {
                return Err(ConfigError::Validation(
                    "allowed_exec_prefixes entries must be non-empty".to_string(),
                ));
            }
        }
        if let Some(ref raw) = self.vt_scrollback_bytes {
            parse_byte_size(raw)?;
        }
        self.vt_kitty_image_storage_limit_bytes()?;
        self.holder_ring_buffer_bytes()?;
        self.attach_backlog_limit_bytes()?;
        self.terminal_staging_quota_bytes()?;
        self.node_staging_quota_bytes()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_state_dirs_use_separate_sheepcote_subdirectories() {
        for toml in ["", "[hub]\n[worker]\n"] {
            let cfg = SheepcoteConfig::from_toml_str(toml).unwrap();
            assert_eq!(cfg.hub.state_dir, PathBuf::from("./state/sheepcote/hub"));
            assert_eq!(
                cfg.worker.state_dir,
                PathBuf::from("./state/sheepcote/worker")
            );
        }
    }

    #[test]
    fn tls_requires_both_paths_and_mtls_requires_tls() {
        let plain = SheepcoteConfig::from_toml_str("[hub]").unwrap();
        assert!(plain.hub.tls_cert.is_none() && plain.hub.tls_key.is_none());
        assert!(!plain.hub.allow_insecure_http);
        for field in ["tls_cert", "tls_key", "mtls_ca"] {
            let toml = format!("[hub]\n{field} = \"file.pem\"");
            assert!(SheepcoteConfig::from_toml_str(&toml).is_err());
        }
        let tls = SheepcoteConfig::from_toml_str(
            r#"[hub]
tls_cert = "cert.pem"
tls_key = "key.pem"
mtls_ca = "ca.pem"
"#,
        )
        .unwrap();
        assert_eq!(
            tls.hub.tls_cert.as_deref(),
            Some(std::path::Path::new("cert.pem"))
        );
    }

    #[test]
    fn explicit_state_dirs_are_preserved() {
        let cfg = SheepcoteConfig::from_toml_str(
            "[hub]\nstate_dir = \"./state/hub\"\n[worker]\nstate_dir = \"./state/worker\"\n",
        )
        .unwrap();
        assert_eq!(cfg.hub.state_dir, PathBuf::from("./state/hub"));
        assert_eq!(cfg.worker.state_dir, PathBuf::from("./state/worker"));
    }

    #[test]
    fn herdr_compat_config_defaults_and_validation() {
        let cfg = SheepcoteConfig::from_toml_str("").unwrap();
        assert!(!cfg.herdr.enabled);
        assert_eq!(cfg.herdr.session, "default");
        assert!(cfg.herdr.socket_path.is_none());
        assert!(cfg.herdr.principal_id.is_none());
        assert_eq!(
            cfg.herdr.max_stream_chunk_len,
            sheepcote_proto::frame::MAX_STREAM_FRAME_LEN
        );

        let custom = SheepcoteConfig::from_toml_str(
            r#"[herdr]
enabled = true
session = "sheepcote"
socket_path = "/tmp/herdr-test.sock"
principal_id = "local-herdr-custom"
"#,
        )
        .unwrap();
        assert!(custom.herdr.enabled);
        assert_eq!(custom.herdr.session, "sheepcote");
        assert_eq!(
            custom.herdr.socket_path.as_deref(),
            Some(std::path::Path::new("/tmp/herdr-test.sock"))
        );
        assert_eq!(
            custom.herdr.principal_id.as_deref(),
            Some("local-herdr-custom")
        );

        assert!(SheepcoteConfig::from_toml_str("[herdr]\nsession = \"../bad\"\n").is_err());
        assert!(SheepcoteConfig::from_toml_str("[herdr]\nmax_stream_chunk_len = 0\n").is_err());

        // default_shell accepts single string or argv array, rejects empty
        let single = SheepcoteConfig::from_toml_str("[herdr]\ndefault_shell = \"zsh\"\n").unwrap();
        assert_eq!(single.herdr.default_shell, Some(vec!["zsh".to_string()]));

        let array =
            SheepcoteConfig::from_toml_str("[herdr]\ndefault_shell = [\"zsh\", \"-l\"]\n").unwrap();
        assert_eq!(
            array.herdr.default_shell,
            Some(vec!["zsh".to_string(), "-l".to_string()])
        );

        assert!(SheepcoteConfig::from_toml_str("[herdr]\ndefault_shell = []\n").is_err());
        assert!(SheepcoteConfig::from_toml_str("[herdr]\ndefault_shell = \"   \"\n").is_err());
        assert!(SheepcoteConfig::from_toml_str("[herdr]\ndefault_shell = [\"\"]\n").is_err());
    }

    #[test]
    fn worker_vt_scrollback_and_kitty_storage_precedence() {
        // Default: 10 MiB scrollback, 16 MiB kitty image storage
        let def = SheepcoteConfig::from_toml_str("").unwrap();
        assert_eq!(
            def.worker.effective_vt_scrollback_bytes().unwrap(),
            DEFAULT_VT_SCROLLBACK_BYTES
        );
        assert_eq!(
            def.worker.vt_kitty_image_storage_limit_bytes().unwrap(),
            16 * 1024 * 1024
        );

        // Deprecated vt_scrollback_lines fallback (1 line ≈ 512 B)
        let legacy =
            SheepcoteConfig::from_toml_str("[worker]\nvt_scrollback_lines = 4000\n").unwrap();
        assert_eq!(
            legacy.worker.effective_vt_scrollback_bytes().unwrap(),
            4000 * 512
        );

        // Explicit vt_scrollback_bytes overrides legacy vt_scrollback_lines
        let both = SheepcoteConfig::from_toml_str(
            "[worker]\nvt_scrollback_bytes = \"2MiB\"\nvt_scrollback_lines = 4000\nvt_kitty_image_storage_bytes = \"0\"\n",
        )
        .unwrap();
        assert_eq!(
            both.worker.effective_vt_scrollback_bytes().unwrap(),
            2 * 1024 * 1024
        );
        assert_eq!(both.worker.vt_kitty_image_storage_limit_bytes().unwrap(), 0);

        // Invalid byte size rejected
        assert!(
            SheepcoteConfig::from_toml_str("[worker]\nvt_scrollback_bytes = \"bad\"\n").is_err()
        );
        assert!(SheepcoteConfig::from_toml_str(
            "[worker]\nvt_kitty_image_storage_bytes = \"bad\"\n"
        )
        .is_err());
    }
}
