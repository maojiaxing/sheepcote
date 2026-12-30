//! Worker-side unified Agent `Harness` abstraction, `HarnessManager`, `TurnEventLog`,
//! three-layer `PermissionBroker`, `AcpHarness`, and optional `InboxBridge`.

#[cfg(feature = "worker")]
pub mod acp;
#[cfg(feature = "worker")]
pub mod bridge;
#[cfg(feature = "worker")]
pub mod event_log;
#[cfg(feature = "worker")]
pub mod manager;
#[cfg(feature = "worker")]
pub mod permission;
#[cfg(feature = "worker")]
pub(crate) mod workspace;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentConfigOption, AgentHarnessCapabilities, AgentModeState, AgentModelState,
    AgentPermissionOption, AgentProfileInfo, AgentPromptBlock, AgentRefusedAction,
    AgentResumeReplayMode, AgentSubagentStatusResult, AgentToolCallLocation, AgentTurnDelivery,
    AgentTurnStreamEvent, AgentUsageInfo, ApprovalMode, McpServerSpec,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// Harness backend family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    Acp,
    Native,
    Template,
}

impl HarnessKind {
    pub fn as_str(self) -> &'static str {
        match self {
            HarnessKind::Acp => "acp",
            HarnessKind::Native => "native",
            HarnessKind::Template => "template",
        }
    }
}

/// Prompt content block after `WorkerLocalSandbox::validate_path` verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedPromptBlock {
    Text {
        text: String,
    },
    LocalFile {
        path: PathBuf,
        mime_type: Option<String>,
        name: Option<String>,
    },
}

/// Standardized single-turn execution input (already validated & clamped by `HarnessManager`).
#[derive(Debug, Clone)]
pub struct TurnRequest {
    pub turn_id: String,
    pub session_id: String,
    pub native_session_id: Option<String>,
    pub prompt: Vec<ResolvedPromptBlock>,
    pub cwd: PathBuf,
    pub extra_dirs: Vec<PathBuf>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
    pub config_overrides: BTreeMap<String, String>,
    pub access: AgentAccessLevel,
    pub env: BTreeMap<String, String>,
    pub mcp_servers: Vec<McpServerSpec>,
    pub resume_replay: AgentResumeReplayMode,
}

/// Immediate session fork request (corresponding to `agent.session_fork`).
#[derive(Debug, Clone)]
pub struct ForkSessionRequest {
    pub new_session_id: String,
    pub from_native_session_id: String,
    pub cwd: PathBuf,
    pub extra_dirs: Vec<PathBuf>,
    pub model: Option<String>,
    pub access: AgentAccessLevel,
    pub env: BTreeMap<String, String>,
    pub mcp_servers: Vec<McpServerSpec>,
}

/// Result returned by `Harness::fork_session`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkSessionResult {
    pub native_session_id: String,
    pub capabilities: AgentHarnessCapabilities,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<AgentModelState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modes: Option<AgentModeState>,
    #[serde(default)]
    pub config_options: Vec<AgentConfigOption>,
}

/// Full terminal outcome of a completed/cancelled turn (preserves full untruncated `final_text`
/// in memory for `InboxBridge`, while framed stream emission applies the 32 KiB frame cap).
#[derive(Debug, Clone)]
pub struct TurnOutcome {
    pub native_session_id: Option<String>,
    pub stop_reason: String,
    pub final_text: String,
    pub usage: Option<AgentUsageInfo>,
    pub duration_ms: u64,
    pub refused_actions: Vec<AgentRefusedAction>,
}

/// Routing scope attaching a turn stream event or permission prompt to an embedded subagent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct EventScope {
    pub tool_call_id: Option<String>,
    pub session_id: Option<String>,
}

impl EventScope {
    pub fn is_root(&self) -> bool {
        self.tool_call_id.is_none() && self.session_id.is_none()
    }
}

/// Non-blocking downlink event sink (writes to in-memory `TurnEventLog` or `InboxBridge` collector).
#[async_trait]
pub trait TurnEventSink: Send + Sync {
    async fn emit(&self, event: AgentTurnStreamEvent);

    /// Emits an event optionally scoped to an embedded subagent session or parent `tool_call_id`.
    async fn emit_scoped(&self, _scope: EventScope, event: AgentTurnStreamEvent) {
        self.emit(event).await;
    }

    /// Optional callback triggered immediately when a backend binds a `native_session_id`
    /// (allows `HarnessManager` to emit `WorkerEvent::AgentSessionUpdated` before turn completion).
    fn on_session_bound(&self, _native_session_id: &str) {}
}

/// Standardized permission request passed to `PermissionBroker`.
#[derive(Debug, Clone)]
pub struct PermissionPrompt {
    pub request_id: String,
    pub received_seq: u64,
    pub params_digest: String,
    pub tool_call_id: Option<String>,
    pub scope_tool_call_id: Option<String>,
    pub scope_session_id: Option<String>,
    pub title: String,
    pub kind: Option<String>,
    pub locations: Vec<AgentToolCallLocation>,
    pub options: Vec<AgentPermissionOption>,
}

impl PermissionPrompt {
    pub fn event_scope(&self) -> EventScope {
        EventScope {
            tool_call_id: self.scope_tool_call_id.clone(),
            session_id: self.scope_session_id.clone(),
        }
    }
}

/// Decision returned by `PermissionBroker::decide`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionDecision {
    Selected {
        option_id: String,
        allowed: bool,
        decided_by: String,
    },
    Cancelled {
        decided_by: String,
        reason: String,
    },
}

impl PermissionDecision {
    pub fn is_allowed(&self) -> bool {
        matches!(self, PermissionDecision::Selected { allowed: true, .. })
    }
}

/// Inversion-of-control permission broker for ACP `session/request_permission`.
#[async_trait]
pub trait PermissionBroker: Send + Sync {
    async fn decide(
        &self,
        prompt: PermissionPrompt,
        cancel: CancellationToken,
    ) -> PermissionDecision;
}

/// Phase 4 extension point for ACP `fs/*` Host callbacks (MVP defaults to `None`).
#[async_trait]
pub trait HarnessFilesystemBridge: Send + Sync {
    async fn read_text_file(&self, path: &str) -> Result<String, HarnessError>;
    async fn write_text_file(&self, path: &str, content: &str) -> Result<(), HarnessError>;
}

/// Phase 4 extension point for ACP `terminal/*` Host callbacks (MVP defaults to `None`).
#[async_trait]
pub trait HarnessTerminalBridge: Send + Sync {
    async fn create_terminal(&self, command: &str, args: &[String])
        -> Result<String, HarnessError>;
    async fn kill_terminal(&self, terminal_id: &str) -> Result<(), HarnessError>;
}

/// Sink + permission broker installed on a warm ACP connection while idle between turns
/// so detached background subagents continue streaming events and resolving permissions.
#[derive(Clone)]
pub struct IdleSessionListener {
    pub sink: Arc<dyn TurnEventSink>,
    pub permissions: Arc<dyn PermissionBroker>,
    pub cancel: CancellationToken,
}

/// Optional Host callback bridges (MVP all `None`).
#[derive(Clone, Default)]
pub struct HostBridges {
    pub filesystem: Option<Arc<dyn HarnessFilesystemBridge>>,
    pub terminal: Option<Arc<dyn HarnessTerminalBridge>>,
    /// Session-scoped listener for post-idle ACP v2 detached background subagent streaming.
    pub idle_session: Option<IdleSessionListener>,
}

/// Structured error type for Harness execution.
#[derive(Debug, Error)]
pub enum HarnessError {
    #[error("unsupported harness operation: {0}")]
    Unsupported(String),
    #[error("invalid parameters: {0}")]
    InvalidParams(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("harness unavailable: {0}")]
    Unavailable(String),
    #[error("turn cancelled: {0}")]
    Cancelled(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("internal harness error: {0}")]
    Internal(String),
}

impl HarnessError {
    pub fn to_rpc_error(&self) -> RpcError {
        match self {
            HarnessError::Unsupported(m) => RpcError::from_kind(ErrorKind::UnsupportedMode, m),
            HarnessError::InvalidParams(m) => RpcError::from_kind(ErrorKind::InvalidParams, m),
            HarnessError::Forbidden(m) => RpcError::from_kind(ErrorKind::Forbidden, m),
            HarnessError::NotFound(m) => RpcError::from_kind(ErrorKind::NotFound, m),
            HarnessError::Unavailable(m) => RpcError::from_kind(ErrorKind::Unavailable, m),
            HarnessError::Cancelled(m) => RpcError::from_kind(ErrorKind::Conflict, m),
            HarnessError::Protocol(m) => RpcError::from_kind(ErrorKind::Unavailable, m),
            HarnessError::Internal(m) => RpcError::from_kind(ErrorKind::Internal, m),
        }
    }
}

/// Unified Agent execution backend trait.
#[async_trait]
pub trait Harness: Send + Sync {
    fn profile_id(&self) -> &str;
    fn kind(&self) -> HarnessKind;

    /// Lightweight availability & cached version/capability probe (never spawns an ACP handshake).
    async fn probe(&self) -> AgentProfileInfo;

    /// Executes a single turn with internal process pooling, session recovery, streaming, and graceful cancel.
    async fn run_turn(
        &self,
        req: TurnRequest,
        cancel: CancellationToken,
        sink: Arc<dyn TurnEventSink>,
        permissions: Arc<dyn PermissionBroker>,
        bridges: HostBridges,
    ) -> Result<TurnOutcome, HarnessError>;

    /// Immediately forks an existing backend session (default: `Unsupported`).
    async fn fork_session(
        &self,
        _req: ForkSessionRequest,
    ) -> Result<ForkSessionResult, HarnessError> {
        Err(HarnessError::Unsupported(
            "session fork not supported by this harness".into(),
        ))
    }

    /// Cancels an ACP-native child session's current foreground work (default: `Unsupported`).
    async fn cancel_subagent(
        &self,
        _session_id: &str,
        _child_native_session_id: &str,
    ) -> Result<bool, HarnessError> {
        Err(HarnessError::Unsupported(
            "subagent cancel not supported by this harness".into(),
        ))
    }

    /// Queries read-only ACP `session/status` (and optional `session/options`) for a registered
    /// subagent child session (default: `Unsupported`).
    async fn subagent_status(
        &self,
        _session_id: &str,
        _child_native_session_id: &str,
        _include_options: bool,
    ) -> Result<AgentSubagentStatusResult, HarnessError> {
        Err(HarnessError::Unsupported(
            "subagent status not supported by this harness".into(),
        ))
    }

    /// Releases any pooled persistent process associated with `session_id`.
    async fn close_session(&self, session_id: &str);

    /// Marks active pooled connections retiring and terminates idle processes.
    async fn shutdown(&self);
}

// ============================================================================
// Internal Cloud -> Worker RPC Payloads (`agent._worker_*`, never in OpenRPC)
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerProfileListParams {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerActiveTurnsParams {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerActiveTurnsResult {
    pub active_turn_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionForkParams {
    pub new_session_id: String,
    pub from_session_id: String,
    pub from_native_session_id: String,
    pub profile_id: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    pub access: AgentAccessLevel,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub session_mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub principal_id: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTurnSteerParams {
    /// Turn id for the running turn being superseded (empty when no turn is active).
    #[serde(default)]
    pub interrupt_turn_id: Option<String>,
    /// `steer` cancels the running turn; `queue` waits for it to finish.
    #[serde(default)]
    pub delivery: AgentTurnDelivery,
    pub session_id: String,
    pub profile_id: String,
    #[serde(default)]
    pub native_session_id: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    pub prompt: Vec<AgentPromptBlock>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_overrides: BTreeMap<String, String>,
    pub access: AgentAccessLevel,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    #[serde(default)]
    pub permission_timeout_ms: Option<u64>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub session_mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub principal_id: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_label: Option<String>,
}

impl WorkerTurnSteerParams {
    /// The replacement turn is queued on the same per-session lock, so it must not reuse the
    /// idempotency key of the turn it supersedes nor its turn id.
    pub fn into_start_params(self, turn_id: String) -> WorkerTurnStartParams {
        WorkerTurnStartParams {
            turn_id,
            session_id: self.session_id,
            profile_id: self.profile_id,
            native_session_id: self.native_session_id,
            cwd: self.cwd,
            extra_dirs: self.extra_dirs,
            prompt: self.prompt,
            model: self.model,
            effort: self.effort,
            mode: self.mode,
            config_overrides: self.config_overrides,
            access: self.access,
            approval_mode: self.approval_mode,
            permission_timeout_ms: self.permission_timeout_ms,
            mcp_servers: self.mcp_servers,
            session_mcp_servers: self.session_mcp_servers,
            principal_id: self.principal_id,
            idempotency_key: None,
            parent_session_id: self.parent_session_id,
            parent_turn_id: self.parent_turn_id,
            parent_tool_call_id: self.parent_tool_call_id,
            role_label: self.role_label,
            resume_replay: AgentResumeReplayMode::None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionCloseParams {
    pub session_id: String,
    pub profile_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTurnStartParams {
    pub turn_id: String,
    pub session_id: String,
    pub profile_id: String,
    #[serde(default)]
    pub native_session_id: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    pub prompt: Vec<AgentPromptBlock>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_overrides: BTreeMap<String, String>,
    pub access: AgentAccessLevel,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    #[serde(default)]
    pub permission_timeout_ms: Option<u64>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub session_mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub principal_id: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_label: Option<String>,
    #[serde(default)]
    pub resume_replay: AgentResumeReplayMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTurnGetParams {
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTurnAttachParams {
    pub session_id: String,
    pub turn_id: String,
    #[serde(default)]
    pub after_seq: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionAttachParams {
    pub session_id: String,
    #[serde(default)]
    pub after_seq: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSubagentStatusParams {
    pub session_id: String,
    pub profile_id: String,
    pub child_session_id: String,
    #[serde(default)]
    pub include_options: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTurnCancelParams {
    pub session_id: String,
    pub turn_id: String,
    #[serde(default)]
    pub reason: Option<String>,
}

pub fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
