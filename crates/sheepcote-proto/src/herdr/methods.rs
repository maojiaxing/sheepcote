//! Strongly-typed `herdr-core` Generation 1 RPC request/response DTOs.
//!
//! Public DTOs model the 31 upstream `herdr-core` Generation 1 core methods exposed
//! in `schema/herdr.openrpc.json` while preserving `#[serde(alias = ...)]` support for
//! permissive client inputs. Additional non-public compatibility DTOs (`exec`,
//! `doc.delete`, `doc.list`, `events.poll`, `terminal.report_status`) are defined
//! separately for internal adapter handling without polluting the public schema.

use crate::herdr::types::{HerdrCoreInfo, HerdrTerminal};
use crate::methods::{
    ConflictMode, EventCursor, EventScope, FeatureFlag, TerminalStatus, WaitPredicate,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

// ============================================================================
// Common input helpers
// ============================================================================

/// Empty parameters object for parameterless `herdr-core` methods.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrEmptyParams {}

/// Optional terminal viewport size object accepted by `terminal.run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrSize {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u16>,
}

/// Command specification accepted by `terminal.run`, `machine.exec`, and `exec`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum HerdrCommandSpec {
    Argv(Vec<String>),
    Shell(String),
}

/// Wait predicate accepted by `terminal.wait`: either a shorthand string
/// (`"exited"`, `"idle"`, `"working"`, `"done"`, `"blocked"`, `"error"`) or
/// a structured predicate object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum HerdrWaitUntil {
    Shorthand(String),
    Predicate(WaitPredicate),
}

// ============================================================================
// Handshake, status & discovery (4 public methods)
// ============================================================================

/// `hello` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrHelloParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub framed: Option<bool>,
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "generation")]
    pub protocol_generation: Option<u32>,
}

impl HerdrHelloParams {
    /// Returns true if the client requested binary framing upgrade.
    pub fn wants_framed(&self) -> bool {
        self.framed.unwrap_or(false)
            || self
                .features
                .iter()
                .any(|f| f == "framed" || f == "framed_binary")
    }
}

/// `hello` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrHelloResult {
    pub generation: u32,
    pub version: String,
    pub core: HerdrCoreInfo,
    pub framed: bool,
    pub methods: Vec<String>,
    pub features: Vec<String>,
    pub server: String,
    pub epoch_id: String,
    pub keeps_running_after_logout: Option<bool>,
    pub logout_linger_user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_generation: Option<u32>,
}

/// `server.status` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrServerStatusResult {
    pub core: HerdrCoreInfo,
    pub version: String,
    pub pid: u32,
    pub uptime_ms: u64,
    pub holder: Option<Value>,
    #[serde(default)]
    pub holders: Vec<Value>,
    pub installed_by: Option<String>,
    pub keeps_running_after_logout: Option<bool>,
    pub logout_linger_user: Option<String>,
    pub live: u64,
    pub finished: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uptime_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_sessions: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_tunnels: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_terminals: Option<u32>,
}

/// `templates.list` response payload.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTemplatesListResult {
    #[serde(default)]
    pub templates: Vec<Value>,
}

// ============================================================================
// Terminals (17 public methods)
// ============================================================================

/// `terminal.run` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalRunParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "cmd",
        alias = "command"
    )]
    pub argv: Option<HerdrCommandSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<HerdrSize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
}

/// `terminal.list` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalListParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
}

/// `terminal.list` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalListResult {
    pub terminals: Vec<HerdrTerminal>,
    pub hidden_finished: u64,
    #[serde(default)]
    pub machines: Vec<Value>,
    pub items: Vec<HerdrTerminal>,
}

/// Common target selector for single-terminal methods (`get`, `kill`, `rm`, `interrupt`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalTargetParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
}

/// `terminal.rm` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalRmResult {
    pub removed: String,
}

/// `terminal.keep` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalKeepParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    #[serde(default)]
    pub keep: bool,
}

/// `terminal.label` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalLabelParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    pub labels: BTreeMap<String, String>,
}

/// `terminal.read` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalReadParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "last_lines")]
    pub lines: Option<u32>,
}

/// `terminal.read` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalReadResult {
    pub text: String,
    pub complete: bool,
    pub how: String,
    pub why: Option<String>,
}

/// `terminal.attach` request parameters (Framed mode only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalAttachParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readonly: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u16>,
}

/// `terminal.attach` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalAttachResult {
    pub channel: u32,
    pub terminal: HerdrTerminal,
    pub resize_notifications: bool,
    pub automatic_input: bool,
}

/// `terminal.send` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalSendParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    #[serde(alias = "input", alias = "data")]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_mode: Option<ConflictMode>,
}

/// `terminal.send` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalSendResult {
    pub turn: u64,
    pub status: Option<Value>,
    pub started: Option<bool>,
    pub accepted: bool,
}

/// `terminal.wait` request parameters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalWaitParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    /// Timeout in seconds (upstream `herdr-core` convention).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<HerdrWaitUntil>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
}

/// `terminal.wait` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalWaitResult {
    pub terminal: String,
    pub ended: bool,
    pub reason: String,
    pub turn: u64,
    pub status: Value,
    #[serde(default)]
    pub children: Vec<Value>,
    pub matched: bool,
    pub timed_out: bool,
}

/// `terminal.keys` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalKeysParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    pub keys: Vec<String>,
}

/// `terminal.keys` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalKeysResult {
    pub turn: u64,
    pub status: Option<Value>,
    pub sent: bool,
}

/// `terminal.interrupt` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalInterruptResult {
    pub outcome: String,
    pub key: String,
    pub ok: bool,
}

/// `terminal.put_begin` request parameters (Framed mode only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutBeginParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    #[serde(alias = "filename")]
    pub name: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "size",
        alias = "expected_size_bytes"
    )]
    pub bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer: Option<String>,
}

/// `terminal.put_begin` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutBeginResult {
    pub transfer: String,
    pub upload_id: String,
}

/// `terminal.put_chunk` request parameters (Framed mode only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutChunkParams {
    #[serde(alias = "upload_id")]
    pub transfer: String,
    /// Base64-encoded chunk bytes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "data_b64",
        alias = "chunk"
    )]
    pub data: Option<String>,
    /// Optional UTF-8 fallback payload when `data` is omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

/// `terminal.put_chunk` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutChunkResult {
    pub bytes: u64,
    pub bytes_received: u64,
    pub ok: bool,
}

/// `terminal.put_finish` and `terminal.put_abort` request parameters (Framed mode only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutTransferParams {
    #[serde(alias = "upload_id")]
    pub transfer: String,
}

/// `terminal.put_finish` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutFinishResult {
    pub path: String,
    pub bytes: u64,
    pub bytes_written: u64,
    pub sha256: String,
}

/// `terminal.put_abort` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrTerminalPutAbortResult {
    pub aborted: bool,
}

// ============================================================================
// Machines (4 public methods)
// ============================================================================

/// `machine.exec` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineExecParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "cmd",
        alias = "command"
    )]
    pub argv: Option<HerdrCommandSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    /// Timeout in seconds (upstream `herdr-core` convention).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// `machine.exec` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineExecResult {
    pub code: i32,
    pub signal: Option<i32>,
    /// Base64-encoded stdout bytes.
    pub stdout: String,
    /// Base64-encoded stderr bytes.
    pub stderr: String,
    pub truncated: bool,
    pub timed_out: bool,
    pub ms: u64,
}

/// `machine.add` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineAddParams {
    #[serde(alias = "machine_id", alias = "id")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "command")]
    pub via_command: Option<String>,
    #[serde(default)]
    pub via_args: Vec<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// Machine entry returned by `machine.add` and `machine.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineRecord {
    pub name: String,
    pub machine_id: String,
    pub state: String,
    pub online: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via_command: Option<String>,
    #[serde(default)]
    pub via_args: Vec<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<FeatureFlag>,
}

/// `machine.list` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineListResult {
    pub machines: Vec<HerdrMachineRecord>,
    pub items: Vec<HerdrMachineRecord>,
}

/// `machine.remove` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineRemoveParams {
    #[serde(alias = "machine_id", alias = "machine", alias = "id")]
    pub name: String,
}

/// `machine.remove` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrMachineRemoveResult {
    pub removed: bool,
}

// ============================================================================
// Files (3 public methods)
// ============================================================================

/// `file.read` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileReadParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// 1-based starting line number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<usize>,
    /// Maximum number of lines to return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// `file.read` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileReadResult {
    pub text: String,
    pub content: String,
    pub first: usize,
    pub last: usize,
    pub lines: usize,
    pub content_b64: String,
    pub size_bytes: u64,
    pub truncated: bool,
}

/// `file.write` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileWriteParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Base64-encoded file bytes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "content_b64"
    )]
    pub data: Option<String>,
    /// Optional UTF-8 text payload when `data` is omitted.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "content_utf8"
    )]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create_parents: Option<bool>,
}

/// `file.write` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileWriteResult {
    pub path: String,
    pub bytes: u64,
    pub bytes_written: u64,
    pub sha256: String,
}

/// Single exact-once find/replace edit entry for `file.edit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileEditOp {
    #[serde(alias = "old_text")]
    pub old: String,
    #[serde(alias = "new_text")]
    pub new: String,
}

/// `file.edit` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileEditParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<HerdrFileEditOp>>,
    /// Single-edit shorthand: exact text to replace.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "old_text")]
    pub old: Option<String>,
    /// Single-edit shorthand: replacement text.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "new_text")]
    pub new: Option<String>,
}

/// `file.edit` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrFileEditResult {
    pub path: String,
    pub bytes: u64,
    pub edits_applied: u32,
    pub sha256: String,
}

// ============================================================================
// Docs & Events (3 public methods)
// ============================================================================

/// `doc.get` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrDocGetParams {
    #[serde(alias = "key")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
}

/// `doc.get` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrDocGetResult {
    pub value: Value,
    pub version: u64,
}

/// `doc.set` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrDocSetParams {
    #[serde(alias = "key")]
    pub name: String,
    #[serde(default)]
    pub value: Value,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "expected_version"
    )]
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
}

/// `doc.set` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrDocSetResult {
    pub version: u64,
    pub ok: bool,
}

/// `events.subscribe` request parameters (Framed mode only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrEventsSubscribeParams {
    /// Document key filters (exact name or trailing `*` prefix wildcard).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<EventScope>>,
}

/// `events.subscribe` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HerdrEventsSubscribeResult {
    pub channel: Option<u32>,
    pub seq: u64,
    pub terminals: Vec<HerdrTerminal>,
    pub subscribed: bool,
}

// ============================================================================
// Non-public internal compatibility DTOs (5 methods, NOT in public OpenRPC)
// ============================================================================

/// Non-public `exec` legacy response payload (UTF-8 decoded `stdout`/`stderr`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrLegacyExecResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
}

/// Non-public `doc.delete` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrDocDeleteParams {
    #[serde(alias = "key")]
    pub name: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "expected_version"
    )]
    pub version: Option<u64>,
}

/// Non-public `doc.delete` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrDocDeleteResult {
    pub deleted: bool,
    pub version: u64,
}

/// Non-public `doc.list` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrDocListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Non-public `doc.list` item entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrDocListItem {
    pub name: String,
    pub version: u64,
    pub size_bytes: u64,
    pub updated_at_ms: u64,
}

/// Non-public `doc.list` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrDocListResult {
    pub docs: Vec<HerdrDocListItem>,
    pub items: Vec<HerdrDocListItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Non-public `events.poll` request parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrEventsPollParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<EventScope>>,
}

/// Non-public `events.poll` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrEventsPollResult {
    pub events: Vec<Value>,
    pub next_cursor: EventCursor,
}

/// Non-public `terminal.report_status` request parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HerdrTerminalReportStatusParams {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "machine")]
    pub on: Option<String>,
    #[serde(alias = "terminal_id", alias = "target", alias = "id")]
    pub terminal: String,
    pub status: TerminalStatus,
}
