//! Shared `sheepcote.toml` configuration structures, defaults, and byte-size parser.

use serde::{Deserialize, Deserializer, Serialize};
use sheepcote_proto::methods::{AgentAccessLevel, McpServerSpec, NamespaceAccess, PrincipalRecord};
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
    #[error("invalid duration `{0}`")]
    InvalidDuration(String),
    #[error("invalid configuration: {0}")]
    Validation(String),
    #[error("failed to parse TOML: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Parses human-readable durations (`"30m"`, `"6h"`, `"24h"`, `"7d"`, `"5m"`, `"90s"`).
pub fn parse_duration_str(input: &str) -> Result<std::time::Duration, ConfigError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(ConfigError::InvalidDuration(input.to_string()));
    }
    let split_idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num_part = &s[..split_idx];
    let unit_part = s[split_idx..].trim().to_ascii_lowercase();
    let base: u64 = num_part
        .parse()
        .map_err(|_| ConfigError::InvalidDuration(input.to_string()))?;
    let mult_secs: u64 = match unit_part.as_str() {
        "s" | "sec" | "secs" => 1,
        "m" | "min" | "mins" => 60,
        "h" | "hr" | "hrs" => 3600,
        "d" | "day" | "days" => 86_400,
        _ => return Err(ConfigError::InvalidDuration(input.to_string())),
    };
    let secs = base
        .checked_mul(mult_secs)
        .ok_or_else(|| ConfigError::InvalidDuration(input.to_string()))?;
    Ok(std::time::Duration::from_secs(secs))
}

/// Local-time maintenance window (`"HH:MM-HH:MM"`, supports cross-midnight such as `"23:00-05:00"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceWindow {
    pub start_minute: u16,
    pub end_minute: u16,
}

impl MaintenanceWindow {
    pub fn parse(input: &str) -> Result<Self, ConfigError> {
        let s = input.trim();
        let (start_str, end_str) = s.split_once('-').ok_or_else(|| {
            ConfigError::Validation(format!(
                "invalid update.maintenance_window `{input}`: expected HH:MM-HH:MM"
            ))
        })?;
        let start_minute = parse_hhmm(start_str.trim(), input)?;
        let end_minute = parse_hhmm(end_str.trim(), input)?;
        if start_minute == end_minute {
            return Err(ConfigError::Validation(format!(
                "update.maintenance_window `{input}` must have distinct start and end times"
            )));
        }
        Ok(Self {
            start_minute,
            end_minute,
        })
    }

    /// Returns true if the local `(hour, minute)` falls inside `[start, end)`, wrapping midnight if `start > end`.
    pub fn contains_hm(&self, hour: u32, minute: u32) -> bool {
        if hour >= 24 || minute >= 60 {
            return false;
        }
        let m = (hour * 60 + minute) as u16;
        if self.start_minute < self.end_minute {
            m >= self.start_minute && m < self.end_minute
        } else {
            // Cross-midnight window, e.g., 23:00-05:00
            m >= self.start_minute || m < self.end_minute
        }
    }
}

fn parse_hhmm(part: &str, full: &str) -> Result<u16, ConfigError> {
    let (h_str, m_str) = part.split_once(':').ok_or_else(|| {
        ConfigError::Validation(format!(
            "invalid update.maintenance_window `{full}`: expected HH:MM-HH:MM"
        ))
    })?;
    if h_str.len() != 2 || m_str.len() != 2 {
        return Err(ConfigError::Validation(format!(
            "invalid update.maintenance_window `{full}`: expected two-digit HH:MM"
        )));
    }
    let h: u16 = h_str.parse().map_err(|_| {
        ConfigError::Validation(format!(
            "invalid hour in update.maintenance_window `{full}`"
        ))
    })?;
    let m: u16 = m_str.parse().map_err(|_| {
        ConfigError::Validation(format!(
            "invalid minute in update.maintenance_window `{full}`"
        ))
    })?;
    if h >= 24 || m >= 60 {
        return Err(ConfigError::Validation(format!(
            "out-of-range time in update.maintenance_window `{full}`"
        )));
    }
    Ok(h * 60 + m)
}

/// Update automation mode under `[update]`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateMode {
    Manual,
    #[default]
    Notify,
    Auto,
}

impl UpdateMode {
    pub fn as_str(self) -> &'static str {
        match self {
            UpdateMode::Manual => "manual",
            UpdateMode::Notify => "notify",
            UpdateMode::Auto => "auto",
        }
    }
}

/// `[update]` section configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UpdateConfig {
    pub mode: UpdateMode,
    pub check_interval: String,
    pub drain_timeout: String,
    pub maintenance_window: Option<String>,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            mode: UpdateMode::Notify,
            check_interval: "24h".to_string(),
            drain_timeout: "5m".to_string(),
            maintenance_window: None,
        }
    }
}

impl UpdateConfig {
    /// Minimum allowed background check interval (30 minutes).
    pub const MIN_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30 * 60);

    pub fn check_interval_duration(&self) -> Result<std::time::Duration, ConfigError> {
        parse_duration_str(&self.check_interval)
    }

    pub fn drain_timeout_duration(&self) -> Result<std::time::Duration, ConfigError> {
        parse_duration_str(&self.drain_timeout)
    }

    pub fn parsed_maintenance_window(&self) -> Result<Option<MaintenanceWindow>, ConfigError> {
        self.maintenance_window
            .as_deref()
            .map(MaintenanceWindow::parse)
            .transpose()
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let interval = self.check_interval_duration()?;
        if interval < Self::MIN_CHECK_INTERVAL {
            return Err(ConfigError::Validation(format!(
                "update.check_interval `{}` must be at least 30m",
                self.check_interval
            )));
        }
        let drain = self.drain_timeout_duration()?;
        if drain.is_zero() {
            return Err(ConfigError::Validation(
                "update.drain_timeout must be >= 1s".to_string(),
            ));
        }
        let _ = self.parsed_maintenance_window()?;
        Ok(())
    }
}

/// Minimal Supervisor-only view of `sheepcote.toml` that ignores unrelated business fields
/// added by newer Runtime versions (§2.3).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorConfigView {
    #[serde(default, alias = "hub")]
    pub cloud: SupervisorCloudSection,
    #[serde(default)]
    pub worker: SupervisorWorkerSection,
    #[serde(default)]
    pub update: UpdateConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SupervisorCloudSection {
    pub enabled: bool,
    pub state_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SupervisorWorkerSection {
    pub enabled: bool,
    pub state_dir: Option<PathBuf>,
    pub holder_ring_buffer: String,
}

impl Default for SupervisorWorkerSection {
    fn default() -> Self {
        Self {
            enabled: true,
            state_dir: None,
            holder_ring_buffer: "2MiB".to_string(),
        }
    }
}

impl SupervisorConfigView {
    pub fn from_toml_str(s: &str) -> Result<Self, ConfigError> {
        let view: Self = toml::from_str(s)?;
        view.validate()?;
        Ok(view)
    }

    pub fn load_file(path: &std::path::Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)?;
        Self::from_toml_str(&content)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.update.validate()?;
        parse_byte_size(&self.worker.holder_ring_buffer)?;
        Ok(())
    }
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
    #[serde(default, alias = "hub")]
    pub cloud: CloudConfig,
    #[serde(default)]
    pub worker: WorkerConfig,
    #[serde(default)]
    pub update: UpdateConfig,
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
        self.cloud.validate()?;
        self.worker.validate()?;
        self.update.validate()?;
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

/// Bootstrap principal entry (loaded ONLY on first start when `redb::principals` is empty).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapPrincipal {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_user_id: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_agent_profiles: Option<Vec<String>>,
}

impl From<BootstrapPrincipal> for PrincipalRecord {
    fn from(b: BootstrapPrincipal) -> Self {
        PrincipalRecord {
            id: b.id,
            owner_user_id: b.owner_user_id,
            roles: b.roles,
            pubkey_fingerprints: b.pubkey_fingerprints,
            cert_sha256_fingerprints: b.cert_sha256_fingerprints,
            token_hashes: b.token_hashes,
            allowed_methods: b.allowed_methods,
            allowed_namespaces: b.allowed_namespaces,
            allowed_machines: b.allowed_machines,
            allowed_agent_profiles: b.allowed_agent_profiles,
        }
    }
}

/// `[cloud]` section configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CloudConfig {
    pub enabled: bool,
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
    pub agent_closed_session_retention_days: u64,
}

impl Default for CloudConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ssh_listen: "127.0.0.1:2222".to_string(),
            http_listen: "127.0.0.1:8443".to_string(),
            tls_cert: None,
            tls_key: None,
            mtls_ca: None,
            allow_insecure_http: false,
            ssh_host_key: PathBuf::from("./state/cloud_ssh_host_ed25519"),
            state_dir: PathBuf::from("./state/sheepcote/cloud"),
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
            agent_closed_session_retention_days: 30,
        }
    }
}

impl CloudConfig {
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
                "configure both cloud.tls_cert and cloud.tls_key for HTTPS/WSS".to_string(),
            ));
        }
        if self.mtls_ca.is_some() && self.tls_cert.is_none() {
            return Err(ConfigError::Validation(
                "cloud.mtls_ca requires HTTPS/WSS".to_string(),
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

/// Optional Phase 3 `InboxBridge` binding on a Worker Agent Profile.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentInboxBridgeConfig {
    pub enabled: bool,
    pub agent_id: String,
    pub default_cwd: Option<PathBuf>,
    pub labels: BTreeMap<String, String>,
    pub allow_from: Vec<String>,
    pub allowed_pollers: Vec<String>,
    /// Optional Cloud `store` namespace for persisting `thread_id -> native_session_id` mappings.
    pub thread_store_namespace: Option<String>,
    /// Poll wait timeout in milliseconds (default: 15_000).
    pub poll_wait_ms: u64,
    /// Heartbeat cadence in seconds (default: 15).
    pub heartbeat_interval_s: u64,
}

/// Optional per-access-level extra CLI arguments for backend capability downscoping (L3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentAccessArgsConfig {
    pub read_only: Vec<String>,
    pub workspace: Vec<String>,
    pub full: Vec<String>,
}

/// Model switching strategy for an ACP profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentModelStrategy {
    AcpConfigOption,
    AcpSetModel,
    CliArg,
}

/// Static `[worker.agent_profiles.<id>]` configuration entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentProfileConfig {
    /// Backend kind: `"acp"` (default), `"native"`, or `"template"`.
    pub kind: String,
    /// Built-in preset name (e.g. `"pi"`, `"acp"`, `"gemini"`, `"opencode"`, `"cursor"`, `"kiro"`).
    pub preset: Option<String>,
    /// Optional executable override (e.g. `"/usr/local/bin/my-acp"` or `"npx"`).
    pub binary: Option<String>,
    /// Leading arguments passed before preset/model/dir args.
    pub args: Vec<String>,
    /// Trailing subcommand arguments (e.g. `["acp"]` for `cursor-agent --model X acp`).
    pub sub_args: Vec<String>,
    /// Optional model switching strategy override.
    pub model_strategy: Option<AgentModelStrategy>,
    /// Optional ACP `session/set_config_option` ID for model selection (default `"model"`).
    pub model_config_id: Option<String>,
    /// Maximum access level permitted for sessions using this profile.
    pub max_access: AgentAccessLevel,
    /// Optional default model name.
    pub default_model: Option<String>,
    /// Optional per-profile idle process recycle timeout override (seconds).
    pub idle_timeout_s: Option<u64>,
    /// Named MCP references allowed to be injected from Cloud `store` (`system:mcp/<name>`).
    pub mcp_refs: Vec<String>,
    /// Additional MCP server names permitted for session-scoped dynamic injection via
    /// `agent.session_open.mcp_servers` (default empty; does not trigger Cloud `system:mcp/` lookup).
    pub allowed_session_mcp_names: Vec<String>,
    /// Worker-local static MCP server definitions (override Cloud `system:mcp/<name>` on same name).
    pub mcp_servers: BTreeMap<String, McpServerSpec>,
    /// Profile-level extra environment variables (filtered by `strip_env_prefixes`).
    pub env: BTreeMap<String, String>,
    /// Optional backend CLI arguments applied per `AgentAccessLevel`.
    pub access_args: AgentAccessArgsConfig,
    /// Opt in only for a trusted ACP launcher enforcing access scopes and process containment.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub managed_execution: bool,
    /// Operator attests sole writer authority and launcher isolation of shared Git metadata.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub exclusive_workspace: bool,
    /// Optional fallback to `session/new` when remote `session/resume` / `session/load` reports missing session.
    pub fallback_to_new_on_missing_session: bool,
    /// Optional `InboxBridge` configuration for async `inbox.poll` consumption.
    pub inbox_bridge: Option<AgentInboxBridgeConfig>,
}

impl Default for AgentProfileConfig {
    fn default() -> Self {
        Self {
            kind: "acp".to_string(),
            preset: None,
            binary: None,
            args: Vec::new(),
            sub_args: Vec::new(),
            model_strategy: None,
            model_config_id: None,
            max_access: AgentAccessLevel::Workspace,
            default_model: None,
            idle_timeout_s: None,
            mcp_refs: Vec::new(),
            allowed_session_mcp_names: Vec::new(),
            mcp_servers: BTreeMap::new(),
            env: BTreeMap::new(),
            access_args: AgentAccessArgsConfig::default(),
            managed_execution: false,
            exclusive_workspace: false,
            fallback_to_new_on_missing_session: true,
            inbox_bridge: None,
        }
    }
}

impl AgentProfileConfig {
    pub fn validate(&self, profile_id: &str) -> Result<(), ConfigError> {
        if profile_id.trim().is_empty()
            || profile_id.contains('/')
            || profile_id.contains('\\')
            || profile_id.contains("..")
        {
            return Err(ConfigError::Validation(format!(
                "invalid agent profile id `{profile_id}`"
            )));
        }
        match self.kind.as_str() {
            "acp" | "native" | "template" => {}
            other => {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.kind `{other}` must be one of: acp, native, template"
                )));
            }
        }
        if self.kind == "acp" {
            let known_preset = match self.preset.as_deref() {
                None => false,
                Some("pi" | "acp" | "gemini" | "opencode" | "cursor" | "kiro") => true,
                Some(other) => {
                    return Err(ConfigError::Validation(format!(
                        "worker.agent_profiles.{profile_id}.preset `{other}` is unknown"
                    )));
                }
            };
            let has_binary = self.binary.as_deref().is_some_and(|b| !b.trim().is_empty());
            if (!known_preset || self.preset.as_deref() == Some("acp")) && !has_binary {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id} requires `binary` when preset is unset or `acp`"
                )));
            }
        }
        if let Some(ref bin) = self.binary {
            if bin.trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.binary must not be empty"
                )));
            }
        }
        if let Some(idle) = self.idle_timeout_s {
            if idle == 0 {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.idle_timeout_s must be >= 1"
                )));
            }
        }
        for mcp_ref in &self.mcp_refs {
            if mcp_ref.trim().is_empty() || mcp_ref.contains('/') || mcp_ref.contains("..") {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.mcp_refs contains invalid name `{mcp_ref}`"
                )));
            }
        }
        for mcp_name in &self.allowed_session_mcp_names {
            if mcp_name.trim().is_empty() || mcp_name.contains('/') || mcp_name.contains("..") {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.allowed_session_mcp_names contains invalid name `{mcp_name}`"
                )));
            }
        }
        for (key, spec) in &self.mcp_servers {
            if key.trim().is_empty() || spec.name().trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.mcp_servers.{key} must have a non-empty name"
                )));
            }
            match spec {
                McpServerSpec::Stdio { command, .. } if command.trim().is_empty() => {
                    return Err(ConfigError::Validation(format!(
                        "worker.agent_profiles.{profile_id}.mcp_servers.{key}.command must not be empty"
                    )));
                }
                McpServerSpec::Http { url, .. } | McpServerSpec::Sse { url, .. }
                    if url.trim().is_empty() =>
                {
                    return Err(ConfigError::Validation(format!(
                        "worker.agent_profiles.{profile_id}.mcp_servers.{key}.url must not be empty"
                    )));
                }
                _ => {}
            }
        }
        if let Some(ref bridge) = self.inbox_bridge {
            if bridge.enabled && bridge.agent_id.trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "worker.agent_profiles.{profile_id}.inbox_bridge.agent_id must not be empty when enabled"
                )));
            }
        }
        Ok(())
    }
}

/// `[worker]` section configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerConfig {
    pub enabled: bool,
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

    // Managed Agent Harness settings
    pub max_concurrent_agent_turns: usize,
    pub agent_idle_timeout_s: u64,
    pub agent_cancel_grace_s: u64,
    pub agent_max_turn_duration_s: u64,
    pub agent_turn_retention_s: u64,
    pub agent_turn_event_buffer: String,
    pub agent_total_event_buffer: String,
    pub agent_max_image_bytes: String,
    pub agent_attach_stall_timeout_s: u64,
    pub agent_detach_grace_s: u64,
    pub agent_profiles: BTreeMap<String, AgentProfileConfig>,
    /// Explicit execution domain UUID -> authenticated owner_user_id; empty denies control.
    pub exec_domain_owners: BTreeMap<String, String>,
    /// Bind the OS-gated local administrator to one stable execution owner, not a client claim.
    pub exec_local_owner_user_id: Option<String>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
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

            max_concurrent_agent_turns: 8,
            agent_idle_timeout_s: 120,
            agent_cancel_grace_s: 10,
            agent_max_turn_duration_s: 1800,
            agent_turn_retention_s: 300,
            agent_turn_event_buffer: "1MiB".to_string(),
            agent_total_event_buffer: "32MiB".to_string(),
            agent_max_image_bytes: "10MiB".to_string(),
            agent_attach_stall_timeout_s: 30,
            agent_detach_grace_s: 0,
            agent_profiles: BTreeMap::new(),
            exec_domain_owners: BTreeMap::new(),
            exec_local_owner_user_id: None,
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

    pub fn agent_turn_event_buffer_bytes(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.agent_turn_event_buffer)? as usize)
    }

    pub fn agent_total_event_buffer_bytes(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.agent_total_event_buffer)? as usize)
    }

    pub fn agent_max_image_bytes_limit(&self) -> Result<usize, ConfigError> {
        Ok(parse_byte_size(&self.agent_max_image_bytes)? as usize)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if let Some(owner) = &self.exec_local_owner_user_id {
            if !self.exec_domain_owners.values().any(|id| id == owner) {
                return Err(ConfigError::Validation(
                    "worker.exec_local_owner_user_id must name an explicitly bound execution owner"
                        .into(),
                ));
            }
        }
        for (domain, owner) in &self.exec_domain_owners {
            if sheepcote_proto::methods::ExecId::try_from(domain.clone()).is_err()
                || owner.trim().is_empty()
                || owner.trim() != owner
                || owner == "*"
            {
                return Err(ConfigError::Validation(
                    "worker.exec_domain_owners requires UUID v4 keys and explicit owner_user_id values".into(),
                ));
            }
        }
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

        if self.max_concurrent_agent_turns == 0 {
            return Err(ConfigError::Validation(
                "worker.max_concurrent_agent_turns must be >= 1".to_string(),
            ));
        }
        if self.agent_idle_timeout_s == 0 {
            return Err(ConfigError::Validation(
                "worker.agent_idle_timeout_s must be >= 1".to_string(),
            ));
        }
        if self.agent_cancel_grace_s == 0 {
            return Err(ConfigError::Validation(
                "worker.agent_cancel_grace_s must be >= 1".to_string(),
            ));
        }
        if self.agent_max_turn_duration_s == 0 {
            return Err(ConfigError::Validation(
                "worker.agent_max_turn_duration_s must be >= 1".to_string(),
            ));
        }
        if self.agent_attach_stall_timeout_s == 0 {
            return Err(ConfigError::Validation(
                "worker.agent_attach_stall_timeout_s must be >= 1".to_string(),
            ));
        }
        let turn_buf = self.agent_turn_event_buffer_bytes()?;
        let total_buf = self.agent_total_event_buffer_bytes()?;
        if turn_buf < 64 * 1024 {
            return Err(ConfigError::Validation(
                "worker.agent_turn_event_buffer must be >= 64KiB".to_string(),
            ));
        }
        if total_buf < turn_buf {
            return Err(ConfigError::Validation(
                "worker.agent_total_event_buffer must be >= worker.agent_turn_event_buffer"
                    .to_string(),
            ));
        }
        self.agent_max_image_bytes_limit()?;
        for (profile_id, profile) in &self.agent_profiles {
            profile.validate(profile_id)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_state_dirs_use_separate_sheepcote_subdirectories() {
        for toml in ["", "[hub]\n[worker]\n", "[cloud]\n[worker]\n"] {
            let cfg = SheepcoteConfig::from_toml_str(toml).unwrap();
            assert_eq!(
                cfg.cloud.state_dir,
                PathBuf::from("./state/sheepcote/cloud")
            );
            assert_eq!(
                cfg.worker.state_dir,
                PathBuf::from("./state/sheepcote/worker")
            );
        }
    }

    #[test]
    fn tls_requires_both_paths_and_mtls_requires_tls() {
        let plain = SheepcoteConfig::from_toml_str("[cloud]").unwrap();
        assert!(plain.cloud.tls_cert.is_none() && plain.cloud.tls_key.is_none());
        assert!(!plain.cloud.allow_insecure_http);
        for field in ["tls_cert", "tls_key", "mtls_ca"] {
            let toml = format!("[cloud]\n{field} = \"file.pem\"");
            assert!(SheepcoteConfig::from_toml_str(&toml).is_err());
        }
        let tls = SheepcoteConfig::from_toml_str(
            r#"[cloud]
tls_cert = "cert.pem"
tls_key = "key.pem"
mtls_ca = "ca.pem"
"#,
        )
        .unwrap();
        assert_eq!(
            tls.cloud.tls_cert.as_deref(),
            Some(std::path::Path::new("cert.pem"))
        );
    }

    #[test]
    fn explicit_state_dirs_are_preserved() {
        let cfg = SheepcoteConfig::from_toml_str(
            "[hub]\nstate_dir = \"./state/cloud\"\n[worker]\nstate_dir = \"./state/worker\"\n",
        )
        .unwrap();
        assert_eq!(cfg.cloud.state_dir, PathBuf::from("./state/cloud"));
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

    #[test]
    fn worker_agent_profiles_and_cloud_retention_defaults_and_validation() {
        let def = SheepcoteConfig::from_toml_str("").unwrap();
        assert_eq!(def.cloud.agent_closed_session_retention_days, 30);
        assert_eq!(def.worker.max_concurrent_agent_turns, 8);
        assert_eq!(def.worker.agent_idle_timeout_s, 120);
        assert_eq!(def.worker.agent_cancel_grace_s, 10);
        assert_eq!(def.worker.agent_max_turn_duration_s, 1800);
        assert_eq!(def.worker.agent_turn_retention_s, 300);
        assert_eq!(
            def.worker.agent_turn_event_buffer_bytes().unwrap(),
            1024 * 1024
        );
        assert_eq!(
            def.worker.agent_total_event_buffer_bytes().unwrap(),
            32 * 1024 * 1024
        );
        assert_eq!(
            def.worker.agent_max_image_bytes_limit().unwrap(),
            10 * 1024 * 1024
        );
        assert_eq!(def.worker.agent_attach_stall_timeout_s, 30);
        assert_eq!(def.worker.agent_detach_grace_s, 0);
        assert!(def.worker.agent_profiles.is_empty());

        let full = SheepcoteConfig::from_toml_str(
            r#"
[cloud]
agent_closed_session_retention_days = 14

[worker]
max_concurrent_agent_turns = 4
agent_idle_timeout_s = 90
agent_turn_event_buffer = "512KiB"
agent_total_event_buffer = "4MiB"
agent_max_image_bytes = "5MiB"

[worker.agent_profiles.pi]
kind = "acp"
preset = "pi"
max_access = "workspace"
mcp_refs = ["github", "context7"]
env = { PI_OFFLINE = "1" }

[worker.agent_profiles.pi.access_args]
read_only = ["--read-only"]

[worker.agent_profiles.pi.mcp_servers.local_fs]
transport = "stdio"
name = "local_fs"
command = "mcp-server-filesystem"
args = ["/tmp"]

[worker.agent_profiles.custom_acp]
kind = "acp"
binary = "/usr/local/bin/my-acp"
args = ["--stdio"]
model_strategy = "acp_config_option"
model_config_id = "model"
max_access = "read_only"
idle_timeout_s = 180

[worker.agent_profiles.pi.inbox_bridge]
enabled = true
agent_id = "worker-dev-pi"
allow_from = ["role:admin", "role:member"]
"#,
        )
        .unwrap();
        assert_eq!(full.cloud.agent_closed_session_retention_days, 14);
        assert_eq!(full.worker.agent_profiles.len(), 2);
        let pi = &full.worker.agent_profiles["pi"];
        assert_eq!(pi.preset.as_deref(), Some("pi"));
        assert_eq!(pi.mcp_refs, vec!["github", "context7"]);
        assert_eq!(pi.access_args.read_only, vec!["--read-only"]);
        assert!(pi.inbox_bridge.as_ref().unwrap().enabled);

        // Validation failures
        assert!(SheepcoteConfig::from_toml_str(
            "[worker.agent_profiles.bad]\nkind = \"unknown\"\n"
        )
        .is_err());
        assert!(
            SheepcoteConfig::from_toml_str("[worker.agent_profiles.no_bin]\nkind = \"acp\"\n")
                .is_err()
        );
        assert!(SheepcoteConfig::from_toml_str(
            "[worker.agent_profiles.generic_no_bin]\nkind = \"acp\"\npreset = \"acp\"\n"
        )
        .is_err());
        assert!(SheepcoteConfig::from_toml_str(
            "[worker.agent_profiles.bad_preset]\nkind = \"acp\"\npreset = \"nonexistent\"\n"
        )
        .is_err());
        assert!(SheepcoteConfig::from_toml_str(
            "[worker]\nagent_turn_event_buffer = \"2MiB\"\nagent_total_event_buffer = \"1MiB\"\n"
        )
        .is_err());
        assert!(
            SheepcoteConfig::from_toml_str("[worker]\nagent_turn_event_buffer = \"1KiB\"\n")
                .is_err()
        );
        assert!(SheepcoteConfig::from_toml_str(
            "[worker.agent_profiles.pi]\nkind = \"acp\"\npreset = \"pi\"\n[worker.agent_profiles.pi.inbox_bridge]\nenabled = true\n"
        )
        .is_err());
    }

    #[test]
    fn update_config_defaults_durations_maintenance_window_and_supervisor_view() {
        let def = SheepcoteConfig::from_toml_str("").unwrap();
        assert!(!def.cloud.enabled);
        assert!(def.worker.enabled);
        assert_eq!(def.update.mode, UpdateMode::Notify);
        assert_eq!(
            def.update.check_interval_duration().unwrap(),
            std::time::Duration::from_secs(24 * 3600)
        );
        assert_eq!(
            def.update.drain_timeout_duration().unwrap(),
            std::time::Duration::from_secs(5 * 60)
        );
        assert!(def.update.maintenance_window.is_none());

        // Minimum 30m check_interval enforced
        assert!(SheepcoteConfig::from_toml_str("[update]\ncheck_interval = \"29m\"\n").is_err());
        assert!(SheepcoteConfig::from_toml_str("[update]\ncheck_interval = \"30m\"\n").is_ok());
        assert!(SheepcoteConfig::from_toml_str("[update]\ncheck_interval = \"7d\"\n").is_ok());
        assert!(SheepcoteConfig::from_toml_str("[update]\ndrain_timeout = \"0s\"\n").is_err());

        // Maintenance window (normal + cross-midnight)
        let normal = MaintenanceWindow::parse("02:00-05:00").unwrap();
        assert!(normal.contains_hm(2, 0));
        assert!(normal.contains_hm(4, 59));
        assert!(!normal.contains_hm(5, 0));
        assert!(!normal.contains_hm(1, 59));

        let overnight = MaintenanceWindow::parse("23:00-05:00").unwrap();
        assert!(overnight.contains_hm(23, 30));
        assert!(overnight.contains_hm(0, 0));
        assert!(overnight.contains_hm(4, 59));
        assert!(!overnight.contains_hm(5, 0));
        assert!(!overnight.contains_hm(12, 0));

        assert!(MaintenanceWindow::parse("02:00-02:00").is_err());
        assert!(MaintenanceWindow::parse("25:00-05:00").is_err());

        // SupervisorConfigView ignores unknown future business fields
        let view = SupervisorConfigView::from_toml_str(
            r#"
[cloud]
enabled = true
future_unknown_field = "abc"

[worker]
enabled = false
another_future_field = 123

[update]
mode = "auto"
check_interval = "6h"
maintenance_window = "23:00-05:00"
"#,
        )
        .unwrap();
        assert!(view.cloud.enabled);
        assert!(!view.worker.enabled);
        assert_eq!(view.update.mode, UpdateMode::Auto);
    }
}
