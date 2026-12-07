//! `events` namespace RPC contracts, `(epoch_id, seq)` cursor, and 9-variant `EventPayload`.

use crate::methods::agent::AgentPresence;
use crate::methods::inbox::InboxState;
use crate::methods::terminal::TerminalStatus;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Event stream cursor bound to an in-memory Hub boot `epoch_id`.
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
    TerminalExited {
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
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
}

impl EventPayload {
    /// Returns the scope of this payload (`None` for `ResyncRequired` which applies globally).
    pub fn scope(&self) -> Option<EventScope> {
        match self {
            EventPayload::TerminalStatusChanged { .. } | EventPayload::TerminalExited { .. } => {
                Some(EventScope::Terminal)
            }
            EventPayload::AgentPresenceChanged { .. } => Some(EventScope::Agent),
            EventPayload::InboxStateChanged { .. } | EventPayload::InboxCancelRequested { .. } => {
                Some(EventScope::Inbox)
            }
            EventPayload::StoreUpdated { .. } | EventPayload::StoreDeleted { .. } => {
                Some(EventScope::Store)
            }
            EventPayload::MachineConnectionChanged { .. } => Some(EventScope::Machine),
            EventPayload::ResyncRequired { .. } => None,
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsSubscribeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<EventScope>>,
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
