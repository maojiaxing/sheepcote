//! `events` namespace RPC contracts, `(epoch_id, seq)` cursor, and 9-variant `EventPayload`.

use crate::methods::agent::{
    AgentPresence, AgentProfileInfo, AgentSessionState, AgentTurnState, ExecCounter, ExecExecution,
    ExecId, ExecPermission,
};
use crate::methods::inbox::InboxState;
use crate::methods::terminal::{TerminalForeground, TerminalStatus};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Worker control facts are separate from Cloud events and per-execution output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecControlEvent {
    pub worker_store_id: ExecId,
    pub domain_id: ExecId,
    pub cursor: ExecCounter,
    #[serde(flatten)]
    pub event: ExecControlPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum ExecControlPayload {
    ExecutionChanged(ExecExecution),
    PermissionChanged(ExecPermission),
    TurnFinished(ExecExecution),
    ExecutionReleased(ExecExecution),
}

/// Event stream cursor bound to an in-memory Cloud boot `epoch_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventCursor {
    pub epoch_id: String,
    pub seq: u64,
}

impl EventCursor {
    /// Parses HTTP SSE `Last-Event-ID` formatted as `<epoch_id>:<seq>`.
    pub fn parse_sse_id(s: &str) -> Option<Self> {
        let (epoch, seq_str) = s.rsplit_once(':')?;
        if epoch.is_empty() {
            return None;
        }
        let seq = seq_str.parse::<u64>().ok()?;
        Some(Self {
            epoch_id: epoch.to_string(),
            seq,
        })
    }

    /// Formats cursor as HTTP SSE `id:` field `<epoch_id>:<seq>`.
    pub fn to_sse_id(&self) -> String {
        format!("{}:{}", self.epoch_id, self.seq)
    }
}

/// Top-level event subscription scopes (at most 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EventScope {
    Terminal,
    Agent,
    Inbox,
    Store,
    Machine,
}

impl EventScope {
    pub const ALL: [EventScope; 5] = [
        EventScope::Terminal,
        EventScope::Agent,
        EventScope::Inbox,
        EventScope::Store,
        EventScope::Machine,
    ];

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim() {
            "terminal" => Some(EventScope::Terminal),
            "agent" => Some(EventScope::Agent),
            "inbox" => Some(EventScope::Inbox),
            "store" => Some(EventScope::Store),
            "machine" => Some(EventScope::Machine),
            _ => None,
        }
    }
}

/// Worker-emitted internal events delivered via `events.emit` (Ch 0 Notification).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkerEvent {
    TerminalStatusChanged {
        terminal_id: String,
        status: TerminalStatus,
        turn: u64,
    },
    TerminalForegroundChanged {
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        foreground: Option<TerminalForeground>,
    },
    TerminalExited {
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
    },
    AgentSessionUpdated {
        session_id: String,
        native_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resolved_cwd: Option<String>,
    },
    AgentTurnStateChanged {
        session_id: String,
        turn_id: String,
        state: AgentTurnState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_seq: Option<u64>,
    },
    AgentProfilesChanged {
        profiles: Vec<AgentProfileInfo>,
    },
}

/// Complete 9-variant event payload delivered over Framed `Ch >= 1`, `events.poll`, and SSE.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventPayload {
    TerminalStatusChanged {
        machine_id: String,
        terminal_id: String,
        status: TerminalStatus,
        turn: u64,
    },
    TerminalForegroundChanged {
        machine_id: String,
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        foreground: Option<TerminalForeground>,
    },
    TerminalExited {
        machine_id: String,
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
    },
    AgentPresenceChanged {
        agent_id: String,
        presence: AgentPresence,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        machine_id: Option<String>,
    },
    AgentSessionChanged {
        machine_id: String,
        session_id: String,
        profile_id: String,
        state: AgentSessionState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_tool_call_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resolved_cwd: Option<String>,
    },
    AgentTurnStateChanged {
        machine_id: String,
        session_id: String,
        turn_id: String,
        state: AgentTurnState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_seq: Option<u64>,
    },
    AgentProfilesChanged {
        machine_id: String,
        profiles: Vec<AgentProfileInfo>,
    },
    InboxStateChanged {
        msg_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread_id: Option<String>,
        agent_id: String,
        state: InboxState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    InboxCancelRequested {
        msg_id: String,
        agent_id: String,
    },
    StoreUpdated {
        namespace: String,
        key: String,
        version: u64,
        sha256: String,
    },
    StoreDeleted {
        namespace: String,
        key: String,
        version: u64,
    },
    MachineConnectionChanged {
        machine_id: String,
        online: bool,
    },
    ResyncRequired {
        new_epoch_id: String,
        current_seq: u64,
        dropped_count: u64,
        affected_scopes: Vec<EventScope>,
    },
    SystemDraining {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        draining: bool,
    },
}

impl EventPayload {
    /// Returns the scope of this payload (`None` for global lifecycle sentinels).
    pub fn scope(&self) -> Option<EventScope> {
        match self {
            EventPayload::TerminalStatusChanged { .. }
            | EventPayload::TerminalForegroundChanged { .. }
            | EventPayload::TerminalExited { .. } => Some(EventScope::Terminal),
            EventPayload::AgentPresenceChanged { .. }
            | EventPayload::AgentSessionChanged { .. }
            | EventPayload::AgentTurnStateChanged { .. }
            | EventPayload::AgentProfilesChanged { .. } => Some(EventScope::Agent),
            EventPayload::InboxStateChanged { .. } | EventPayload::InboxCancelRequested { .. } => {
                Some(EventScope::Inbox)
            }
            EventPayload::StoreUpdated { .. } | EventPayload::StoreDeleted { .. } => {
                Some(EventScope::Store)
            }
            EventPayload::MachineConnectionChanged { .. } => Some(EventScope::Machine),
            EventPayload::ResyncRequired { .. } | EventPayload::SystemDraining { .. } => None,
        }
    }
}

/// Complete event envelope carried 1-per-frame on `Ch >= 1` and as SSE JSON data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventEnvelope {
    pub epoch_id: String,
    pub seq: u64,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub payload: EventPayload,
}

/// Optional filter limiting `StoreUpdated` / `StoreDeleted` events to a specific
/// `namespace` and optional key patterns (exact match or trailing `*` prefix wildcard).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StoreEventFilter {
    pub namespace: String,
    #[serde(default)]
    pub key_prefixes: Vec<String>,
}

impl StoreEventFilter {
    /// Returns true if `(namespace, key)` matches this filter.
    /// An empty `key_prefixes` matches every key in `namespace`.
    pub fn matches(&self, namespace: &str, key: &str) -> bool {
        if self.namespace != namespace {
            return false;
        }
        if self.key_prefixes.is_empty() {
            return true;
        }
        self.key_prefixes.iter().any(|pat| {
            if pat == "*" {
                true
            } else if let Some(prefix) = pat.strip_suffix('*') {
                key.starts_with(prefix)
            } else {
                key == pat
            }
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsSubscribeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<EventScope>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_filter: Option<StoreEventFilter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsSubscribeResult {
    pub channel: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsPollParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<EventScope>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_filter: Option<StoreEventFilter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsPollResult {
    pub events: Vec<EventEnvelope>,
    pub next_cursor: EventCursor,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsEmitParams {
    pub machine_id: String,
    pub event: WorkerEvent,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_event_filter_matches_exact_prefix_wildcard_and_namespace() {
        let f = StoreEventFilter {
            namespace: "herdr_doc".into(),
            key_prefixes: vec!["layout".into(), "ws.*".into()],
        };
        assert!(f.matches("herdr_doc", "layout"));
        assert!(f.matches("herdr_doc", "ws.main"));
        assert!(f.matches("herdr_doc", "ws."));
        assert!(!f.matches("herdr_doc", "layout2"));
        assert!(!f.matches("herdr_doc", "other"));
        assert!(!f.matches("other_ns", "layout"));

        let all_in_ns = StoreEventFilter {
            namespace: "herdr_doc".into(),
            key_prefixes: vec![],
        };
        assert!(all_in_ns.matches("herdr_doc", "anything"));
        assert!(!all_in_ns.matches("other", "anything"));
    }
}
