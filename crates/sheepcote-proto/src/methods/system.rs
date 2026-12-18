//! `system` namespace RPC contracts, `FeatureFlag`, and `PrincipalRecord`.

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;

/// Open capability feature flags negotiated during `system.hello`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FeatureFlag {
    FramedBinary,
    AutomaticInput,
    ResizeNotifications,
    LongPoll,
    Idempotency,
    ReverseTunnel,
    ExecStderrFrame,
    Unknown(String),
}

impl FeatureFlag {
    pub fn as_str(&self) -> &str {
        match self {
            FeatureFlag::FramedBinary => "framed_binary",
            FeatureFlag::AutomaticInput => "automatic_input",
            FeatureFlag::ResizeNotifications => "resize_notifications",
            FeatureFlag::LongPoll => "long_poll",
            FeatureFlag::Idempotency => "idempotency",
            FeatureFlag::ReverseTunnel => "reverse_tunnel",
            FeatureFlag::ExecStderrFrame => "exec_stderr_frame",
            FeatureFlag::Unknown(s) => s.as_str(),
        }
    }

    pub fn from_str_open(s: &str) -> Self {
        match s {
            "framed_binary" => FeatureFlag::FramedBinary,
            "automatic_input" => FeatureFlag::AutomaticInput,
            "resize_notifications" => FeatureFlag::ResizeNotifications,
            "long_poll" => FeatureFlag::LongPoll,
            "idempotency" => FeatureFlag::Idempotency,
            "reverse_tunnel" => FeatureFlag::ReverseTunnel,
            "exec_stderr_frame" => FeatureFlag::ExecStderrFrame,
            other => FeatureFlag::Unknown(other.to_string()),
        }
    }
}

impl Serialize for FeatureFlag {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for FeatureFlag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(FeatureFlag::from_str_open(&s))
    }
}

impl JsonSchema for FeatureFlag {
    fn schema_name() -> String {
        "FeatureFlag".to_string()
    }

    fn json_schema(_gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut obj = schemars::schema::SchemaObject {
            instance_type: Some(schemars::schema::InstanceType::String.into()),
            ..Default::default()
        };
        obj.metadata().description = Some(
            "Open feature flag (known: framed_binary, automatic_input, resize_notifications, \
             long_poll, idempotency, reverse_tunnel, exec_stderr_frame)."
                .to_string(),
        );
        schemars::schema::Schema::Object(obj)
    }
}

/// Namespace access level for `store.*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NamespaceAccess {
    Read,
    Write,
    ReadWrite,
}

impl NamespaceAccess {
    pub fn allows_read(self) -> bool {
        matches!(self, NamespaceAccess::Read | NamespaceAccess::ReadWrite)
    }

    pub fn allows_write(self) -> bool {
        matches!(self, NamespaceAccess::Write | NamespaceAccess::ReadWrite)
    }
}

/// Authoritative application-level principal record (roles: `admin`, `member`, `node`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalRecord {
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

impl PrincipalRecord {
    /// Returns the effective user/tenant owner ID (`"default"` for legacy/single-user records).
    pub fn effective_owner_user_id(&self) -> &str {
        self.owner_user_id.as_deref().unwrap_or("default")
    }

    /// Returns true if this principal holds the application-level `admin` role.
    pub fn is_admin(&self) -> bool {
        self.roles.iter().any(|r| r == "admin")
    }

    /// Returns true if this principal holds the `node` role.
    pub fn is_node(&self) -> bool {
        self.roles.iter().any(|r| r == "node")
    }

    /// Returns a redacted copy with `token_hashes` masked for list/dump responses.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.token_hashes = copy
            .token_hashes
            .iter()
            .map(|_| "[REDACTED]".to_string())
            .collect();
        copy
    }

    /// Synthetic local administrator principal granted on OS-user-gated `LocalTransport`.
    pub fn local_admin() -> Self {
        let mut allowed_namespaces = BTreeMap::new();
        allowed_namespaces.insert("*".to_string(), NamespaceAccess::ReadWrite);
        Self {
            id: "local-admin".to_string(),
            owner_user_id: Some("default".to_string()),
            roles: vec!["admin".to_string()],
            pubkey_fingerprints: Vec::new(),
            cert_sha256_fingerprints: Vec::new(),
            token_hashes: Vec::new(),
            allowed_methods: vec!["*".to_string()],
            allowed_namespaces,
            allowed_machines: vec!["*".to_string()],
            allowed_agent_profiles: None,
        }
    }
}

/// `system.hello` parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HelloParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_generation: Option<u32>,
    #[serde(default)]
    pub features: Vec<FeatureFlag>,
}

impl HelloParams {
    /// Returns true if the client requested binary framing via `FeatureFlag::FramedBinary`.
    pub fn wants_framed(&self) -> bool {
        self.features
            .iter()
            .any(|f| matches!(f, FeatureFlag::FramedBinary))
    }
}

/// `system.hello` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HelloResult {
    pub server_version: String,
    pub protocol_generation: u32,
    pub features: Vec<FeatureFlag>,
    pub epoch_id: String,
}

/// `system.ping` parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PingParams {}

/// `system.ping` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PingResult {
    pub ts_ms: u64,
}

/// `rpc.discover` parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DiscoverParams {}

/// `system.status` parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StatusParams {}

/// `system.status` response.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StatusResult {
    pub role: String,
    pub uptime_s: u64,
    pub active_sessions: u32,
    pub active_tunnels: u32,
    pub active_terminals: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draining: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_route_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listener_health: Option<BTreeMap<String, bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_agent_turns: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_approvals: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_transfers: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u32>,
}

/// `system.drain` parameters (local Supervisor lifecycle control only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DrainParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// `system.drain` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DrainResult {
    pub draining: bool,
    pub drained: bool,
    pub active_requests: u32,
    pub active_agent_turns: u32,
    pub pending_approvals: u32,
    pub active_transfers: u32,
    #[serde(default)]
    pub blocking_reasons: Vec<String>,
}

/// `system.resume` parameters (local Supervisor lifecycle control only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResumeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_generation: Option<String>,
}

/// `system.resume` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResumeResult {
    pub resumed: bool,
    pub draining: bool,
}

/// `system.shutdown` parameters (local Supervisor lifecycle control only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `system.shutdown` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownResult {
    pub accepted: bool,
}

/// `system.reload` parameters (supports optional local Supervisor caller verification, ID-8).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReloadParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
}

/// `system.reload` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReloadResult {
    pub reloaded_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_required: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub immutable_fields: Option<Vec<String>>,
}

/// `system.inspect` parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InspectParams {}

/// `system.inspect` response (typed operational snapshot without exposing raw `redb` tables).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InspectResult {
    pub active_sessions: u32,
    pub relay_buffer_reserved_bytes: u64,
    pub credit_stalled_channels: u32,
    pub held_leases_count: u32,
    pub oldest_held_lease_age_s: u64,
    pub gc_pending_count: u32,
    pub blobs_bytes: u64,
}

/// Token mutation mode for `system.principal_upsert`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TokenMode {
    #[default]
    Keep,
    Append,
    Replace,
}

/// `system.principal_upsert` parameters (`role = "admin"` only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalUpsertParams {
    pub record: PrincipalRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_mode: Option<TokenMode>,
}

/// `system.principal_upsert` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalUpsertResult {
    pub principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_token: Option<String>,
}

/// `system.principal_revoke` parameters (`role = "admin"` only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalRevokeParams {
    pub principal_id: String,
}

/// `system.principal_revoke` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalRevokeResult {
    pub evicted_sessions: u32,
}

/// `system.principal_list` parameters (`role = "admin"` only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// `system.principal_list` response (redacted `token_hashes`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PrincipalListResult {
    pub items: Vec<PrincipalRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `system.token_create` parameters (`role = "admin"` only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TokenCreateParams {
    pub role: String,
    #[serde(default)]
    pub allowed_machines: Vec<String>,
    pub ttl_seconds: u64,
}

/// `system.token_create` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TokenCreateResult {
    pub token_id: String,
    pub raw_token: String,
    pub expires_at_ms: u64,
}
