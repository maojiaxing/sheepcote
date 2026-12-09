//! Shared `herdr-core` Generation 1 wire protocol data models, error taxonomy,
//! and event stream envelopes.
//!
//! All types in this module are independently owned by `sheepcote_proto::herdr`
//! and exported into `schema/herdr.openrpc.json` (`components.schemas`).

use crate::rpc::ErrorKind;
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;

/// Identity of the backing `herdr-core` server instance (`hello` / `server.status`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrCoreInfo {
    /// Stable 32-hex core identity.
    pub id: String,
    /// Display hostname of the core instance.
    pub name: String,
}

/// Terminal agent status object reported in `HerdrTerminal.status` and `status` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalStatus {
    /// Current terminal state (`idle`, `working`, `done`, `blocked`, `error`).
    pub state: String,
}

/// Live foreground process snapshot reported in `HerdrTerminal.foreground` and `foreground` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalForeground {
    /// Foreground process group leader PID.
    pub pid: u32,
    /// Process executable name reported by the OS (e.g. `zsh`, `vim`, `claude`).
    pub name: String,
    /// Process argument vector reported by the OS.
    pub argv: Vec<String>,
    /// Current working directory of the foreground process.
    pub cwd: String,
}

/// Complete `herdr-core` Generation 1 terminal record returned by `terminal.*` methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminal {
    pub address: String,
    pub terminal_id: String,
    pub id: String,
    pub name: Option<String>,
    #[serde(default)]
    pub argv: Vec<String>,
    pub cwd: String,
    pub cols: u16,
    pub rows: u16,
    /// Lifecycle state (`"live"` or `"finished"`).
    pub state: String,
    /// Screen rendering fidelity (`"exact"`).
    pub screen: String,
    pub created_ms: u64,
    pub finished_ms: Option<u64>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub reason: Option<String>,
    pub pid: Option<u32>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub status: Option<HerdrTerminalStatus>,
    pub status_ms: Option<u64>,
    pub reported: bool,
    pub turn: u64,
    #[serde(default)]
    pub records: BTreeMap<String, Value>,
    pub title: String,
    pub identity: String,
    pub keep: bool,
    pub rm: bool,
    pub notify: bool,
    pub die_with_parent: bool,
    pub parent: Option<String>,
    pub template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground: Option<HerdrTerminalForeground>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
}

/// Open `herdr-core` error kind serialized in `error.data.kind`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HerdrErrorKind {
    NotFound,
    Conflict,
    InvalidParams,
    InvalidState,
    NotSupported,
    Busy,
    Blocked,
    Forbidden,
    Unauthorized,
    QuotaExceeded,
    RateLimited,
    Unavailable,
    Internal,
    Unknown(String),
}

impl HerdrErrorKind {
    /// Returns the wire string representation used in `error.data.kind`.
    pub fn as_str(&self) -> &str {
        match self {
            HerdrErrorKind::NotFound => "not_found",
            HerdrErrorKind::Conflict => "conflict",
            HerdrErrorKind::InvalidParams => "invalid_params",
            HerdrErrorKind::InvalidState => "invalid_state",
            HerdrErrorKind::NotSupported => "not_supported",
            HerdrErrorKind::Busy => "busy",
            HerdrErrorKind::Blocked => "blocked",
            HerdrErrorKind::Forbidden => "forbidden",
            HerdrErrorKind::Unauthorized => "unauthorized",
            HerdrErrorKind::QuotaExceeded => "quota_exceeded",
            HerdrErrorKind::RateLimited => "rate_limited",
            HerdrErrorKind::Unavailable => "unavailable",
            HerdrErrorKind::Internal => "internal",
            HerdrErrorKind::Unknown(s) => s.as_str(),
        }
    }

    /// Parses a wire `error.data.kind` string with open-enum fallback.
    pub fn from_str_open(s: &str) -> Self {
        match s {
            "not_found" => HerdrErrorKind::NotFound,
            "conflict" => HerdrErrorKind::Conflict,
            "invalid_params" => HerdrErrorKind::InvalidParams,
            "invalid_state" => HerdrErrorKind::InvalidState,
            "not_supported" => HerdrErrorKind::NotSupported,
            "busy" => HerdrErrorKind::Busy,
            "blocked" => HerdrErrorKind::Blocked,
            "forbidden" => HerdrErrorKind::Forbidden,
            "unauthorized" => HerdrErrorKind::Unauthorized,
            "quota_exceeded" => HerdrErrorKind::QuotaExceeded,
            "rate_limited" => HerdrErrorKind::RateLimited,
            "unavailable" => HerdrErrorKind::Unavailable,
            "internal" => HerdrErrorKind::Internal,
            other => HerdrErrorKind::Unknown(other.to_string()),
        }
    }

    /// Returns the JSON-RPC 2.0 numeric error code associated with this error kind.
    pub fn rpc_code(&self) -> i32 {
        match self {
            HerdrErrorKind::NotSupported => -32601,
            HerdrErrorKind::InvalidParams => -32602,
            HerdrErrorKind::Internal => -32603,
            HerdrErrorKind::NotFound => -32001,
            HerdrErrorKind::Unauthorized => -32002,
            HerdrErrorKind::Forbidden => -32003,
            HerdrErrorKind::Conflict => -32004,
            HerdrErrorKind::Blocked => -32005,
            HerdrErrorKind::Busy => -32006,
            HerdrErrorKind::Unavailable => -32007,
            HerdrErrorKind::InvalidState => -32008,
            HerdrErrorKind::QuotaExceeded => -32009,
            HerdrErrorKind::RateLimited => -32010,
            HerdrErrorKind::Unknown(_) => -32099,
        }
    }

    /// Default retryability hint for this error kind.
    pub fn default_retryable(&self) -> bool {
        matches!(
            self,
            HerdrErrorKind::Busy
                | HerdrErrorKind::Unavailable
                | HerdrErrorKind::RateLimited
                | HerdrErrorKind::Conflict
        )
    }
}

impl From<&ErrorKind> for HerdrErrorKind {
    fn from(kind: &ErrorKind) -> Self {
        match kind {
            ErrorKind::NotFound => HerdrErrorKind::NotFound,
            ErrorKind::Conflict => HerdrErrorKind::Conflict,
            ErrorKind::InvalidParams => HerdrErrorKind::InvalidParams,
            ErrorKind::UnsupportedMode => HerdrErrorKind::InvalidState,
            ErrorKind::Busy => HerdrErrorKind::Busy,
            ErrorKind::Blocked => HerdrErrorKind::Blocked,
            ErrorKind::Forbidden => HerdrErrorKind::Forbidden,
            ErrorKind::Unauthorized => HerdrErrorKind::Unauthorized,
            ErrorKind::QuotaExceeded => HerdrErrorKind::QuotaExceeded,
            ErrorKind::RateLimited => HerdrErrorKind::RateLimited,
            ErrorKind::Unavailable => HerdrErrorKind::Unavailable,
            ErrorKind::Internal => HerdrErrorKind::Internal,
            ErrorKind::Unknown(s) => HerdrErrorKind::Unknown(s.clone()),
        }
    }
}

impl Serialize for HerdrErrorKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for HerdrErrorKind {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(HerdrErrorKind::from_str_open(&s))
    }
}

impl JsonSchema for HerdrErrorKind {
    fn schema_name() -> String {
        "HerdrErrorKind".to_string()
    }

    fn json_schema(_gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut obj = schemars::schema::SchemaObject {
            instance_type: Some(schemars::schema::InstanceType::String.into()),
            ..Default::default()
        };
        obj.metadata().description = Some(
            "Open herdr-core error kind (known: not_found, conflict, invalid_params, \
             invalid_state, not_supported, busy, blocked, forbidden, unauthorized, \
             quota_exceeded, rate_limited, unavailable, internal)."
                .to_string(),
        );
        schemars::schema::Schema::Object(obj)
    }
}

/// Structured `error.data` payload returned by the `herdr-core` compatibility endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrErrorData {
    pub kind: HerdrErrorKind,
    pub hint: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// Complete JSON-RPC 2.0 `error` object for the `herdr-core` wire protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrErrorObject {
    pub code: i32,
    pub message: String,
    pub data: HerdrErrorData,
}

/// Empty JSON object placeholder for `herdr` event/method payloads.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrEmptyObject {}

/// Payload for `doc` events delivered on `herdr-core` event channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrDocEventData {
    pub name: String,
    pub version: u64,
}

/// Payload for `status` events delivered on `herdr-core` event channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrStatusEventData {
    pub status: HerdrTerminalStatus,
    pub status_ms: u64,
    pub turn: u64,
}

/// Payload for `finished` events delivered on `herdr-core` event channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFinishedEventData {
    pub exit_code: Option<i32>,
    pub finished_ms: u64,
    pub reason: String,
    pub signal: Option<i32>,
}

/// Payload for `missed` (resync) events delivered on `herdr-core` event channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMissedEventData {
    pub terminals: Vec<HerdrTerminal>,
}

/// Payload for `labels` events delivered on `herdr-core` event channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrLabelsEventData {
    pub labels: BTreeMap<String, String>,
}

/// `herdr-core` Generation 1 event stream payload (`params` of `method: "event"` NDJSON lines).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HerdrEvent {
    Doc {
        seq: u64,
        data: HerdrDocEventData,
    },
    Status {
        seq: u64,
        terminal: String,
        data: HerdrStatusEventData,
    },
    Foreground {
        seq: u64,
        terminal: String,
        data: Option<HerdrTerminalForeground>,
    },
    Finished {
        seq: u64,
        terminal: String,
        data: HerdrFinishedEventData,
    },
    Missed {
        seq: u64,
        data: HerdrMissedEventData,
    },
    Created {
        seq: u64,
        terminal: String,
        data: Box<HerdrTerminal>,
    },
    Labels {
        seq: u64,
        terminal: String,
        data: HerdrLabelsEventData,
    },
    Removed {
        seq: u64,
        terminal: String,
        data: HerdrEmptyObject,
    },
}

/// JSON-RPC 2.0 notification line emitted over a subscribed `herdr-core` event channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrEventNotification {
    pub jsonrpc: String,
    pub method: String,
    pub params: HerdrEvent,
}

impl HerdrEventNotification {
    /// Wraps a `HerdrEvent` as a JSON-RPC 2.0 `method: "event"` notification.
    pub fn new(event: HerdrEvent) -> Self {
        Self {
            jsonrpc: crate::rpc::JSONRPC_VERSION.to_string(),
            method: "event".to_string(),
            params: event,
        }
    }
}
