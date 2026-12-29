//! `agent.exec.*` (turn_execution_v1). These contracts do not imply Worker support.

use super::{AgentAccessLevel, AgentPromptBlock, ApprovalMode, McpServerSpec};
use crate::rpc::ExecErrorDetails;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Canonical UUID v4. Existing machine, profile and backend IDs remain opaque.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "String")]
pub struct ExecId(
    #[schemars(regex(
        pattern = "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
    ))]
    String,
);

impl TryFrom<String> for ExecId {
    type Error = &'static str;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        if s.len() == 36
            && s.bytes().enumerate().all(|(i, b)| match i {
                8 | 13 | 18 | 23 => b == b'-',
                14 => b == b'4',
                19 => matches!(b, b'8' | b'9' | b'a' | b'b'),
                _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
            })
        {
            Ok(Self(s))
        } else {
            Err("expected a canonical lowercase UUID v4")
        }
    }
}

impl ExecId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Preserve counters without a JSON number or platform integer precision limit.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "String")]
pub struct ExecCounter(#[schemars(regex(pattern = "^[0-9]+$"))] String);

impl TryFrom<String> for ExecCounter {
    type Error = &'static str;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
            Ok(Self(s))
        } else {
            Err("expected an unsigned decimal string")
        }
    }
}

impl From<u64> for ExecCounter {
    fn from(n: u64) -> Self {
        Self(n.to_string())
    }
}

impl ExecCounter {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecProtocol {
    TurnExecutionV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecFeature {
    Control,
    DurableReceipts,
    CancelByStart,
    ReleaseEvidence,
    Replay,
    ManagedSession,
    WorkspaceExclusion,
    EnforcedReadOnly,
    ScopedApproval,
    ParallelSessions,
    InputAck,
    InPlaceModel,
    InPlaceEffort,
}

impl ExecFeature {
    pub const REQUIRED: [Self; 6] = [
        Self::Control,
        Self::DurableReceipts,
        Self::CancelByStart,
        Self::ReleaseEvidence,
        Self::Replay,
        Self::ManagedSession,
    ];
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecCapabilitiesParams {
    pub machine_id: String,
    pub profile_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecCapabilitiesResult {
    pub protocol: ExecProtocol,
    pub machine_id: String,
    pub worker_store_id: ExecId,
    pub features: Vec<ExecFeature>,
    pub lease_ms: u64,
    pub window_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecScope {
    pub machine_id: String,
    pub worker_store_id: ExecId,
    pub domain_id: ExecId,
    pub runtime_id: ExecId,
    pub control_generation: ExecCounter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecControlAcquireParams {
    pub machine_id: String,
    pub worker_store_id: ExecId,
    pub domain_id: ExecId,
    pub runtime_id: ExecId,
    pub request_id: ExecId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecControlAcquireResult {
    pub control_generation: ExecCounter,
    pub lease_ms: u64,
    pub window_id: ExecId,
    pub window_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecControlRenewParams {
    pub scope: ExecScope,
    pub request_id: ExecId,
}

pub type ExecControlReleaseParams = ExecControlRenewParams;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecControlRenewResult {
    pub lease_ms: u64,
    pub window_id: ExecId,
    pub window_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecControlReleaseResult {
    pub released: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecBinding {
    pub session_id: ExecId,
    pub binding_generation: ExecCounter,
}

/// Session-scoped MCP configuration is sensitive and must not be logged or persisted.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecSessionOpenParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub profile_id: String,
    pub cwd: String,
    pub extra_dirs: Vec<String>,
    pub access: AgentAccessLevel,
    pub mcp_servers: Vec<McpServerSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecSessionOpenValue {
    pub binding: ExecBinding,
    pub effective_profile_id: String,
    pub effective_cwd: String,
    pub effective_access: AgentAccessLevel,
    pub healthy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecSessionCloseParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub binding: ExecBinding,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecSessionCloseValue {
    pub closed: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecStartParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub binding: ExecBinding,
    pub prompt: Vec<AgentPromptBlock>,
    pub access: AgentAccessLevel,
    pub approval_mode: ApprovalMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permission_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecStartValue {
    pub start_id: ExecId,
    pub binding: ExecBinding,
    pub turn_id: ExecId,
    pub effective_access: AgentAccessLevel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecCancelReason {
    UserStop,
    Superseded,
    ParentStop,
    Handoff,
    Timeout,
    Shutdown,
    Emergency,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecCancelParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub target_start_id: ExecId,
    pub reason: ExecCancelReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binding: Option<ExecBinding>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecCancelDisposition {
    Prevented,
    Requested,
    AlreadyFinished,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecCancelValue {
    pub target_start_id: ExecId,
    pub disposition: ExecCancelDisposition,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<ExecCancelReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecPermissionDecision {
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecPermissionReplyParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub start_id: ExecId,
    pub turn_id: ExecId,
    pub permission_id: ExecId,
    pub permission_revision: ExecCounter,
    pub decision: ExecPermissionDecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecPermissionDisposition {
    Allowed,
    Denied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecPermissionReplyValue {
    pub permission_id: ExecId,
    pub disposition: ExecPermissionDisposition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecAckParams {
    pub scope: ExecScope,
    pub window_id: ExecId,
    pub operation_id: ExecId,
    pub target_operation_id: ExecId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecAckValue {
    pub acknowledged: bool,
}

/// A Start receipt fixes the Turn identity; it is not proof of prompt delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExecStartResult {
    Accepted {
        operation_id: ExecId,
        value: ExecStartValue,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExecCommitted<T> {
    Committed { operation_id: ExecId, value: T },
}

pub type ExecSessionOpenResult = ExecCommitted<ExecSessionOpenValue>;
pub type ExecSessionCloseResult = ExecCommitted<ExecSessionCloseValue>;
pub type ExecCancelResult = ExecCommitted<ExecCancelValue>;
pub type ExecPermissionReplyResult = ExecCommitted<ExecPermissionReplyValue>;
pub type ExecAckResult = ExecCommitted<ExecAckValue>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ExecCommittedValue {
    SessionOpen(ExecSessionOpenValue),
    SessionClose(ExecSessionCloseValue),
    Cancel(ExecCancelValue),
    PermissionReply(ExecPermissionReplyValue),
    Ack(ExecAckValue),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecGetOperationParams {
    pub scope: ExecScope,
    pub operation_id: ExecId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExecGetOperationResult {
    Accepted {
        operation_id: ExecId,
        value: ExecStartValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        execution: Option<Box<ExecExecution>>,
    },
    Committed {
        operation_id: ExecId,
        value: ExecCommittedValue,
    },
    Rejected {
        operation_id: ExecId,
        value: ExecErrorDetails,
    },
    Prevented {
        operation_id: ExecId,
        value: ExecPreventedValue,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecPreventedValue {
    pub start_id: ExecId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<ExecCancelReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecPhase {
    Preparing,
    Invoking,
    Running,
    WaitingPermission,
    Finished,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecEffects {
    None,
    Confirmed,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecStopReason {
    Completed,
    Cancelled,
    Superseded,
    Failed,
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecUsage {
    pub input_tokens: ExecCounter,
    pub output_tokens: ExecCounter,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_tokens: Option<ExecCounter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_limit: Option<ExecCounter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecExecution {
    pub start_id: ExecId,
    pub binding: ExecBinding,
    pub turn_id: ExecId,
    pub phase: ExecPhase,
    pub cancel_requested: bool,
    pub released: bool,
    pub effects: ExecEffects,
    pub last_seq: ExecCounter,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<ExecCancelReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<ExecStopReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_ack: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<ExecUsage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecPermissionState {
    Pending,
    Allowed,
    Denied,
    Revoked,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecPermission {
    pub start_id: ExecId,
    pub turn_id: ExecId,
    pub permission_id: ExecId,
    pub permission_revision: ExecCounter,
    pub state: ExecPermissionState,
    pub expires_at_ms: u64,
    pub tool_summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecInspectSessionParams {
    pub scope: ExecScope,
    pub binding: ExecBinding,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecInspectSessionResult {
    pub binding: ExecBinding,
    pub healthy: bool,
    pub effective_profile_id: String,
    pub effective_cwd: String,
    pub effective_access: AgentAccessLevel,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_start_id: Option<ExecId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<ExecExecution>,
    pub pending_permissions: Vec<ExecPermission>,
    pub cursor: ExecCounter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecListUnsettledParams {
    pub scope: ExecScope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecListUnsettledResult {
    pub items: Vec<ExecGetOperationResult>,
    pub snapshot_cursor: ExecCounter,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecWatchParams {
    pub scope: ExecScope,
    pub after_cursor: ExecCounter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecWatchResult {
    pub channel: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecOutputAttachParams {
    pub scope: ExecScope,
    pub start_id: ExecId,
    pub after_seq: ExecCounter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecOutputAttachResult {
    pub channel: u32,
    pub earliest_seq: ExecCounter,
    pub last_seq: ExecCounter,
    pub truncated: bool,
}

/// Downlink only. Unlike agent.turn_attach, execution counters never use JSON numbers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ExecOutputFrame {
    pub seq: ExecCounter,
    pub timestamp_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope_tool_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope_session_id: Option<String>,
    pub event: super::AgentTurnStreamEvent,
}
