//! `agent` namespace RPC contracts (logical participant registry & selectors).

pub mod exec;
pub use exec::*;

use crate::methods::machine::MachineSelector;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// In-memory presence state for a registered agent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentPresence {
    Online,
    #[default]
    Offline,
}

/// Logical participant record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentRecord {
    pub agent_id: String,
    pub owner_principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_pollers: Vec<String>,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default)]
    pub presence: AgentPresence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_ms: Option<u64>,
}

/// Target selector for `inbox.send` (1:1 by ID or label-based fanout).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentTarget {
    Id {
        agent_id: String,
    },
    Selector {
        #[serde(default)]
        match_labels: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        machine: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        os: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_profile: Option<String>,
        #[serde(default)]
        machine_labels: BTreeMap<String, String>,
        #[serde(default)]
        online_only: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentRegisterParams {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_pollers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_from: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentUnregisterParams {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentUnregisterResult {
    pub unregistered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentHeartbeatParams {
    pub agent_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentHeartbeatResult {
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentGetParams {
    pub agent_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_labels: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentListResult {
    pub items: Vec<AgentRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

// ============================================================================
// Managed Agent Harness & ACP Session / Turn Contracts
// ============================================================================

/// Access level for a managed agent session or turn (clamped by worker `profile.max_access`).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentAccessLevel {
    ReadOnly,
    #[default]
    Workspace,
    Full,
}

/// Permission approval mode for agent tool/action requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    /// Headless automatic policy decision based on `access` level.
    Policy,
    /// Forward all permission prompts to the active `turn_attach` client (timeout denies).
    Interactive,
    /// Default: SandboxGuard + auto-allow narrow read/search inside allowed roots, interactive otherwise.
    #[default]
    Hybrid,
}

/// Capabilities reported by a Harness backend / ACP agent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentHarnessCapabilities {
    #[serde(default)]
    pub supports_sessions: bool,
    #[serde(default)]
    pub supports_resume: bool,
    #[serde(default)]
    pub supports_load: bool,
    #[serde(default)]
    pub supports_fork: bool,
    #[serde(default)]
    pub supports_http_mcp: bool,
    #[serde(default)]
    pub supports_interactive_permission: bool,
    #[serde(default)]
    pub supports_streaming_delta: bool,
    #[serde(default)]
    pub supports_resource_link: bool,
    #[serde(default)]
    pub supports_image_prompt: bool,
    /// True when the profile configures non-empty `access_args.read_only` CLI flags in addition
    /// to Worker-side permission enforcement.
    #[serde(default)]
    pub read_only_cli_enforced: bool,
}

/// Origin of an Agent profile on a Worker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentProfileSource {
    #[default]
    Configured,
    AutoDiscovered,
}

/// Read-only credential readiness probe for an Agent profile (never contains secret values).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentAuthStatus {
    Ready,
    MissingCredentials,
    #[default]
    Unknown,
}

/// Worker-reported Agent Profile metadata (never contains credentials or sensitive env).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileInfo {
    pub profile_id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default)]
    pub source: AgentProfileSource,
    #[serde(default)]
    pub auth_status: AgentAuthStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bin_path: Option<String>,
    pub max_access: AgentAccessLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default)]
    pub mcp_refs: Vec<String>,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Models the backend reports without creating a session (`None` = not probed or the backend
    /// has no side-effect-free way to list models).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_models: Option<Vec<AgentModelOption>>,
    /// Slash commands the backend reports without creating a session (`None` = not probed or the
    /// backend has no side-effect-free way to list commands).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_commands: Option<Vec<AgentAvailableCommand>>,
    pub capabilities: AgentHarnessCapabilities,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default)]
    pub refresh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileListResult {
    pub machine_id: String,
    pub items: Vec<AgentProfileInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCommandListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub refresh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCommandListResult {
    pub machine_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub items: Vec<AgentAvailableCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCommandReadParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCommandReadResult {
    pub machine_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub content: String,
}

/// Named MCP server specification stored in Cloud `store` (`system:mcp/<name>`) or Worker profile config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum McpServerSpec {
    Stdio {
        name: String,
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    Http {
        name: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
    Sse {
        name: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

impl McpServerSpec {
    pub fn name(&self) -> &str {
        match self {
            McpServerSpec::Stdio { name, .. }
            | McpServerSpec::Http { name, .. }
            | McpServerSpec::Sse { name, .. } => name,
        }
    }
}

/// Managed agent session lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentSessionState {
    Active,
    Closed,
}

/// Managed agent turn lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentTurnState {
    Running,
    WaitingPermission,
    Completed,
    Cancelled,
    Failed,
}

impl AgentTurnState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            AgentTurnState::Completed | AgentTurnState::Cancelled | AgentTurnState::Failed
        )
    }
}

/// ACP-negotiated model option metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModelOption {
    pub model_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// ACP-negotiated model state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModelState {
    pub current_model_id: String,
    #[serde(default)]
    pub available_models: Vec<AgentModelOption>,
}

/// ACP-negotiated mode option metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModeOption {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// ACP-negotiated mode state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModeState {
    pub current_mode_id: String,
    #[serde(default)]
    pub available_modes: Vec<AgentModeOption>,
}

/// ACP slash command advertised by an agent (via profile probe, `available_commands_update`,
/// or Worker skill/command discovery).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentAvailableCommand {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_hint: Option<String>,
    /// Optional semantic kind (`"skill"`, `"command"`, `"mcp_prompt"`, `"builtin"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Optional origin (`"agent"`, `"user"`, `"workspace"`, `"mcp"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Optional file path on the Worker for file-backed skills / markdown commands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// ACP-negotiated config option value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentConfigOptionValue {
    pub value: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// ACP-negotiated config option (e.g. `model`, `thought_level`, `mode`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentConfigOption {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub current_value: String,
    #[serde(default)]
    pub options: Vec<AgentConfigOptionValue>,
}

/// Cloud-persisted managed agent session record with transient in-memory turn overlay fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionRecord {
    pub session_id: String,
    pub owner_principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_user_id: Option<String>,
    pub machine_id: String,
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub access: AgentAccessLevel,
    pub state: AgentSessionState,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    /// In-memory Cloud overlay fields (never persisted to redb).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_state: Option<AgentTurnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_state: Option<AgentTurnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_seq: Option<u64>,
    #[serde(default)]
    pub last_turn_interrupted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionOpenParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_selector: Option<MachineSelector>,
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_label: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Optional session-scoped MCP servers supplied by a trusted local caller (or authorized Cloud
    /// control plane). Strictly validated on the Worker (R6: name allowlist, `validate_exec`, env
    /// filtering) and kept in memory only (never persisted to `AgentSessionRecord`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<McpServerSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionGetParams {
    pub session_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<AgentSessionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionListResult {
    pub items: Vec<AgentSessionRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionCloseParams {
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionCloseResult {
    pub closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionForkParams {
    pub from_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
}

/// Prompt content block for `agent.turn_start`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentPromptBlock {
    Text {
        text: String,
    },
    LocalFile {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

/// Optional replay strategy when cold-resuming an ACP v2 session via `session/resume`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentResumeReplayMode {
    /// Do not request history replay (default; warm or local-history callers).
    #[default]
    None,
    /// Pass `replayFrom: { type: "start" }` to ACP v2 `session/resume` so the backend replays
    /// prior subagent declarations and state on cold recovery.
    Start,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnStartParams {
    pub session_id: String,
    pub prompt: Vec<AgentPromptBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_replay: Option<AgentResumeReplayMode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnStartResult {
    pub turn_id: String,
    pub session_id: String,
    pub state: AgentTurnState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnGetParams {
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnGetResult {
    pub session_id: String,
    pub turn_id: String,
    pub state: AgentTurnState,
    pub last_seq: u64,
    /// Earliest event `seq` currently retained in the in-memory ring buffer; `None` when the
    /// buffer has been evicted, no events have been buffered yet, or the Worker restarted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_buffered_seq: Option<u64>,
    /// True when the in-memory turn event stream is no longer replayable.
    pub evicted: bool,
    /// True when the turn did not reach a normal terminal state (e.g. interrupted by a Worker
    /// restart); callers must treat side effects as unknown.
    pub interrupted: bool,
    pub has_pending_permission: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnAttachParams {
    pub session_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnAttachResult {
    pub channel: u32,
    pub turn_id: String,
    pub session_id: String,
    pub state: AgentTurnState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionAttachParams {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionAttachResult {
    pub channel: u32,
    pub session_id: String,
    pub last_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSubagentStatusParams {
    /// Owning Sheepcote root session ID.
    pub session_id: String,
    /// ACP-native child session ID to inspect (read-only).
    pub child_session_id: String,
    /// When true, also query ACP `session/options` for the child session (if supported).
    #[serde(default)]
    pub include_options: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSubagentStatusResult {
    pub session_id: String,
    pub child_session_id: String,
    /// Lifecycle status reported by ACP `session/status` (`open` or `saved`).
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<Vec<AgentBackgroundWork>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_options: Option<Vec<AgentConfigOption>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnCancelParams {
    pub session_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnCancelResult {
    pub cancelled: bool,
}

/// How `agent.turn_steer` delivered the prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentTurnSteerMode {
    /// Injected into the running turn by a backend that supports native mid-turn steer.
    Native,
    /// The running turn was superseded; the replacement turn already started (its id is returned).
    Restarted,
    /// No turn was running, so this behaved like `agent.turn_start`.
    Started,
    /// Accepted into the session FIFO queue and started once the running turn finished;
    /// the caller learns the new `turn_id` from `agent.turn_state` events / `agent.session_get`.
    Queued,
}

/// Delivery behaviour for `agent.turn_steer` (UI: Enter vs Ctrl+Enter).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentTurnDelivery {
    /// Steer / Send now: cancel the running turn, then run this prompt on the same native session.
    #[default]
    Steer,
    /// Queue: do not interrupt; run this prompt as soon as the running turn finishes.
    Queue,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnSteerParams {
    pub session_id: String,
    pub prompt: Vec<AgentPromptBlock>,
    #[serde(default)]
    pub delivery: AgentTurnDelivery,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnSteerResult {
    /// `None` when the prompt was queued (`mode = queued`) and will start later.
    pub turn_id: Option<String>,
    pub session_id: String,
    /// Turn that got superseded, if any.
    pub interrupted_turn_id: Option<String>,
    pub mode: AgentTurnSteerMode,
    /// FIFO position (1 = next) when `mode = queued`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_position: Option<u32>,
}

// ---- `agent.turn_attach` Bidirectional Framed Stream Protocol ----

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentTurnPhase {
    Spawning,
    Initializing,
    Resuming,
    ConnectingTools,
    Waiting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentToolCallLocation {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentPlanEntry {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentPermissionOption {
    pub option_id: String,
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentUsageInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_used: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_size: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentRefusedAction {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub reason: String,
}

/// One piece of background work reported in an ACP v2 `state_update` snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentBackgroundWork {
    Terminal { terminal_id: String },
    ToolCall { tool_call_id: String },
    Subagent { session_id: String },
    Other { work_type: String },
}

/// Downlink structured turn event carried 1-per-frame on `agent.turn_attach` `Ch >= 1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentTurnStreamEvent {
    EventsTruncated {
        dropped_before_seq: u64,
    },
    PhaseChanged {
        phase: AgentTurnPhase,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    SessionBound {
        native_session_id: String,
        capabilities: AgentHarnessCapabilities,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        models: Option<AgentModelState>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        modes: Option<AgentModeState>,
        #[serde(default)]
        config_options: Vec<AgentConfigOption>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        available_commands: Vec<AgentAvailableCommand>,
    },
    TextDelta {
        text: String,
    },
    ThoughtDelta {
        text: String,
    },
    ToolCall {
        tool_call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        title: String,
        status: String,
        #[serde(default)]
        locations: Vec<AgentToolCallLocation>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        diff: Option<String>,
        #[serde(default)]
        truncated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        original_bytes: Option<u64>,
        /// Display-only references to other sessions (ACP `ToolCallContent(type = "session")`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        session_refs: Vec<String>,
    },
    /// Links a parent `tool_call_id` to a first-class Sheepcote child `session_id`.
    SubagentLinked {
        tool_call_id: String,
        child_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        child_turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role_label: Option<String>,
    },
    /// Announces or updates an ACP-native child session (full effective snapshot after patch rules).
    SubagentUpdated {
        session_id: String,
        parent_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default)]
        can_cancel: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_message: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        background: Option<Vec<AgentBackgroundWork>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        additional_directories: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Map<String, serde_json::Value>>,
    },
    /// Upsert for a user message emitted on the session stream (e.g. subagent inbound task/prompt).
    UserMessage {
        message_id: String,
        text: String,
    },
    /// Streamed content block appended to a user message (`user_message_chunk`).
    UserMessageChunk {
        message_id: String,
        text: String,
    },
    /// Upsert for an ACP inter-session message (`session_message`).
    SessionMessage {
        message_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sender_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recipient_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sender_message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recipient_message_id: Option<String>,
        /// Present when content was replaced or cleared (`Some("")`); `None` when omitted.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    /// Streamed content block appended to an ACP inter-session message (`session_message_chunk`).
    SessionMessageChunk {
        message_id: String,
        text: String,
    },
    /// Replaces the accumulated turn text when an ACP message corrects streamed deltas.
    TextReplaced {
        text: String,
    },
    ThoughtReplaced {
        text: String,
    },
    ToolCallContentChunk {
        tool_call_id: String,
        text: String,
        diff: bool,
    },
    StateUpdated {
        state: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        background: Option<Vec<AgentBackgroundWork>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_message: Option<String>,
    },
    TerminalUpdate {
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
    },
    TerminalOutputChunk {
        terminal_id: String,
        /// Independently base64-encoded terminal bytes.
        data: String,
        #[serde(default)]
        replace: bool,
    },
    Notice {
        severity: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    CompactionUpdate {
        compaction_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    CompactionSummaryChunk {
        compaction_id: String,
        text: String,
    },
    SessionInfoUpdated {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        updated_at: Option<String>,
    },
    PlanUpdated {
        entries: Vec<AgentPlanEntry>,
    },
    PermissionRequested {
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_call_id: Option<String>,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default)]
        locations: Vec<AgentToolCallLocation>,
        #[serde(default)]
        options: Vec<AgentPermissionOption>,
    },
    PermissionResolved {
        request_id: String,
        decision: String,
        decided_by: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        option_id: Option<String>,
    },
    UsageReported {
        #[serde(flatten)]
        usage: AgentUsageInfo,
    },
    ConfigUpdated {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        models: Option<AgentModelState>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        modes: Option<AgentModeState>,
        #[serde(default)]
        config_options: Vec<AgentConfigOption>,
    },
    AvailableCommandsUpdated {
        commands: Vec<AgentAvailableCommand>,
    },
    Warning {
        message: String,
    },
    TurnCompleted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_session_id: Option<String>,
        stop_reason: String,
        final_text: String,
        #[serde(default)]
        final_text_truncated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<AgentUsageInfo>,
        duration_ms: u64,
        #[serde(default)]
        refused_actions: Vec<AgentRefusedAction>,
    },
}

/// Sequenced downlink envelope sent on `agent.turn_attach` `Ch >= 1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnStreamEnvelope {
    pub seq: u64,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_session_id: Option<String>,
    pub event: AgentTurnStreamEvent,
}

/// Uplink client control frame sent on `agent.turn_attach` `Ch >= 1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentTurnClientFrame {
    PermissionResponse {
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        option_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allow: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        remember: Option<bool>,
    },
    Cancel {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Cancels an ACP-native child session's current work (only when it advertises `can_cancel`).
    CancelSubagent {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}
