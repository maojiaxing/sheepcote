//! `herdr-core` JSON-RPC wire protocol adapter & `HerdrFramedTransport`.
//!
//! Strongly-typed bidirectional translator between `sheepcote_proto::herdr` DTOs
//! and native `sheepcote_proto::methods` contracts.
//!
//! Holds no persistent business state; maintains only connection-scoped translation state:
//! - `pending_rpcs`: correlates Cloud `RpcResponse` (`id`) back to originating `PendingRpcKind`
//! - `event_channels`: bridges Cloud `Ch >= 1` `EventEnvelope` streams to `HerdrEvent` NDJSON lines + `Credit`
//! - `known_terminals`: caches connection-seen `HerdrTerminal` snapshots for `kill`/`attach`
//! - `uploads`: Phase 2 `terminal.put_*` -> `filesystem.upload_*` (`TerminalStaging`) bridge

use crate::herdr::codec::{herdr_wire_codec, split_inbound_frame};
use crate::herdr::errors::{
    error_response_value, invalid_params_response, invalid_state_response,
    method_not_found_response, not_found_response, not_supported_response,
};
use crate::herdr::upload::HerdrUploadRegistry;
use crate::herdr::{
    resolve_default_shell, HerdrConfig, HerdrTerminalAddressMap, HERDR_DOC_NAMESPACE,
};
use anyhow::Result;
use async_trait::async_trait;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};
use sheepcote_core::ports::{
    CallContext, FrameReader, FrameWriter, RpcDispatcher, SessionTransport, TransportKind,
};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::herdr::{
    generate_herdr_openrpc_document, herdr_public_method_names, HerdrCommandSpec, HerdrCoreInfo,
    HerdrDocDeleteParams, HerdrDocDeleteResult, HerdrDocEventData, HerdrDocGetParams,
    HerdrDocGetResult, HerdrDocListItem, HerdrDocListParams, HerdrDocListResult, HerdrDocSetParams,
    HerdrDocSetResult, HerdrEmptyObject, HerdrEmptyParams, HerdrEvent, HerdrEventNotification,
    HerdrEventsPollParams, HerdrEventsPollResult, HerdrEventsSubscribeParams,
    HerdrEventsSubscribeResult, HerdrFileEditParams, HerdrFileEditResult, HerdrFileReadParams,
    HerdrFileReadResult, HerdrFileWriteParams, HerdrFileWriteResult, HerdrFinishedEventData,
    HerdrHelloParams, HerdrHelloResult, HerdrLabelsEventData, HerdrLegacyExecResult,
    HerdrMachineAddParams, HerdrMachineExecParams, HerdrMachineExecResult, HerdrMachineListResult,
    HerdrMachineRecord, HerdrMachineRemoveParams, HerdrMachineRemoveResult, HerdrMissedEventData,
    HerdrServerStatusResult, HerdrStatusEventData, HerdrTemplatesListResult, HerdrTerminal,
    HerdrTerminalAttachParams, HerdrTerminalAttachResult, HerdrTerminalForeground,
    HerdrTerminalInterruptResult, HerdrTerminalKeepParams, HerdrTerminalKeysParams,
    HerdrTerminalKeysResult, HerdrTerminalLabelParams, HerdrTerminalListParams,
    HerdrTerminalListResult, HerdrTerminalPutAbortResult, HerdrTerminalPutBeginParams,
    HerdrTerminalPutBeginResult, HerdrTerminalPutChunkParams, HerdrTerminalPutChunkResult,
    HerdrTerminalPutFinishResult, HerdrTerminalPutTransferParams, HerdrTerminalReadParams,
    HerdrTerminalReadResult, HerdrTerminalReportStatusParams, HerdrTerminalRmResult,
    HerdrTerminalRunParams, HerdrTerminalSendParams, HerdrTerminalSendResult, HerdrTerminalStatus,
    HerdrTerminalTargetParams, HerdrTerminalWaitParams, HerdrTerminalWaitResult, HerdrWaitUntil,
    HERDR_FEATURES, HERDR_PROTOCOL_GENERATION,
};
use sheepcote_proto::methods::{
    ConflictMode, EventEnvelope, EventScope, EventsPollParams, EventsPollResult,
    EventsSubscribeParams, EventsSubscribeResult, FeatureFlag, FilesystemAbortResult,
    FilesystemEditParams, FilesystemEditResult, FilesystemReadParams, FilesystemReadResult,
    FilesystemUploadAbortParams, FilesystemUploadBeginParams, FilesystemUploadBeginResult,
    FilesystemUploadFinishParams, FilesystemUploadFinishResult, FilesystemUploadTarget,
    FilesystemWriteParams, FilesystemWriteResult, HelloParams, HelloResult, MachineAddParams,
    MachineExecParams, MachineExecResult, MachineListParams, MachineListResult, MachineRecord,
    MachineRemoveParams, MachineRemoveResult, StatusParams, StatusResult, StoreEventFilter,
    StoreGetParams, StoreGetResult, StoreListParams, StoreListResult, StoreObjectMeta,
    StorePutParams, TerminalAttachParams, TerminalAttachResult, TerminalGetParams,
    TerminalIdParams, TerminalKeysParams, TerminalLabelParams, TerminalListParams,
    TerminalListResult, TerminalReadParams, TerminalReadResult, TerminalRecord,
    TerminalReportStatusParams, TerminalRunParams, TerminalSendParams, TerminalStatus,
    TerminalWaitParams, TerminalWaitResult, TextEdit, WaitPredicate,
};
use sheepcote_proto::rpc::{
    ErrorKind, RpcId, RpcMessage, RpcRequest, RpcResponse, JSONRPC_VERSION,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Re-export of the independent `herdr-core` OpenRPC 1.2.6 document generator.
pub use sheepcote_proto::herdr::generate_herdr_openrpc_document as herdr_openrpc_document;

/// Tracks which `herdr-core` method originated an in-flight RPC so the response can be rewritten.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingRpcKind {
    Hello {
        framed: bool,
    },
    ServerStatus,
    TerminalRun,
    TerminalRecord,
    TerminalLabel,
    TerminalKeep {
        keep: bool,
    },
    TerminalList,
    TerminalAttach {
        machine: Option<String>,
        terminal_id: String,
        cols: Option<u16>,
        rows: Option<u16>,
        observe: bool,
    },
    TerminalRead,
    TerminalSend,
    TerminalKeys,
    TerminalInterrupt,
    TerminalWait {
        terminal_id: String,
    },
    TerminalKill {
        terminal_id: String,
    },
    TerminalRm {
        terminal_id: String,
    },
    TerminalReportStatus,
    MachineExec {
        started_at_ms: u64,
    },
    Exec,
    MachineAdd,
    MachineRemove,
    MachineList,
    DocGet {
        name: String,
    },
    DocSet,
    DocDelete,
    DocList,
    EventsSubscribe,
    EventsPoll,
    FileRead {
        offset: Option<usize>,
        limit: Option<usize>,
    },
    FileWrite {
        path: String,
    },
    FileEdit {
        path: String,
    },
    TerminalPutBegin {
        machine: Option<String>,
        client_transfer: Option<String>,
    },
    TerminalPutFinish {
        client_id: String,
    },
    TerminalPutAbort {
        client_id: String,
    },
}

/// Outcome of translating an inbound `herdr-core` JSON-RPC request.
pub enum TranslatedRequest {
    /// Forward the translated native `RpcRequest` to `CloudRuntime` and rewrite the response using `kind`.
    Forward {
        req: RpcRequest,
        kind: PendingRpcKind,
    },
    /// Reply directly to the client without hitting `CloudRuntime` (e.g. `template.*`, `templates.list`, `rpc.discover`, errors).
    LocalResponse(Value),
    /// Handled by the Framed upload bridge (`terminal.put_chunk` / `put_finish` / `put_abort`).
    UploadAction(UploadAction),
}

/// Upload RPC actions processed against connection-scoped `HerdrUploadRegistry`.
pub enum UploadAction {
    Chunk {
        id: RpcId,
        client_id: String,
        bytes: Vec<u8>,
    },
    Finish {
        id: RpcId,
        client_id: String,
    },
    Abort {
        id: RpcId,
        client_id: String,
    },
}

/// Connection-scoped protocol translation state shared between `HerdrFrameReader` and `HerdrFrameWriter`.
#[derive(Default)]
pub struct HerdrConnectionState {
    pub pending_rpcs: HashMap<RpcId, PendingRpcKind>,
    pub event_channels: HashSet<u32>,
    pub last_event_seq: u64,
    pub known_terminals: HashMap<String, HerdrTerminal>,
    pub uploads: HerdrUploadRegistry,
    pub terminal_addresses: HerdrTerminalAddressMap,
}

impl HerdrConnectionState {
    pub fn with_terminal_addresses(terminal_addresses: HerdrTerminalAddressMap) -> Self {
        Self {
            terminal_addresses,
            ..Self::default()
        }
    }

    pub fn next_event_seq(&mut self, hint_seq: Option<u64>) -> u64 {
        let base = self.last_event_seq.max(hint_seq.unwrap_or(0));
        let next = if hint_seq.is_some_and(|s| s > self.last_event_seq) {
            hint_seq.unwrap()
        } else {
            base.saturating_add(1)
        };
        self.last_event_seq = next;
        next
    }

    pub fn cache_terminal(&mut self, term: &HerdrTerminal) {
        if !term.address.is_empty() {
            self.known_terminals
                .insert(term.address.clone(), term.clone());
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn user_home_string() -> Option<String> {
    #[cfg(unix)]
    {
        if let Ok(home) = std::env::var("HOME") {
            if !home.trim().is_empty() {
                return Some(home);
            }
        }
    }
    #[cfg(windows)]
    {
        if let Ok(profile) = std::env::var("USERPROFILE") {
            if !profile.trim().is_empty() {
                return Some(profile);
            }
        }
    }
    #[allow(deprecated)]
    std::env::home_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .filter(|s| !s.trim().is_empty())
}

fn default_cwd_string() -> String {
    user_home_string()
        .or_else(|| {
            std::env::current_dir()
                .ok()
                .map(|p| p.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "/".to_string())
}

fn expand_tilde(path: &str) -> String {
    if path == "~" {
        if let Some(home) = user_home_string() {
            return home;
        }
    } else if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = user_home_string() {
            return format!("{home}/{rest}");
        }
    }
    path.to_string()
}

fn non_empty(opt: Option<String>) -> Option<String> {
    opt.filter(|s| !s.is_empty())
}

fn normalize_cwd(cwd: Option<String>) -> Option<String> {
    cwd.filter(|s| !s.trim().is_empty())
        .map(|s| expand_tilde(&s))
}

fn resolve_file_path(raw_path: &str, cwd: Option<String>) -> String {
    let expanded_path = expand_tilde(raw_path);
    if Path::new(&expanded_path).is_absolute() {
        expanded_path
    } else if let Some(base) = normalize_cwd(cwd) {
        Path::new(&base)
            .join(&expanded_path)
            .to_string_lossy()
            .into_owned()
    } else {
        Path::new(&default_cwd_string())
            .join(&expanded_path)
            .to_string_lossy()
            .into_owned()
    }
}

fn rewrite_legacy_layout_addresses(value: &mut Value, addresses: &HerdrTerminalAddressMap) {
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                match child {
                    Value::String(address)
                        if ["address", "parent", "terminal", "from", "removed"]
                            .contains(&key.as_str()) =>
                    {
                        *address = publicize_legacy_terminal_address(address, addresses);
                    }
                    _ => rewrite_legacy_layout_addresses(child, addresses),
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                rewrite_legacy_layout_addresses(item, addresses);
            }
        }
        _ => {}
    }
}

fn publicize_legacy_terminal_address(address: &str, addresses: &HerdrTerminalAddressMap) -> String {
    match address.split_once('/') {
        Some((machine, local)) if !machine.is_empty() && local.starts_with("term_") => {
            format!("{machine}/{}", addresses.address_for(local))
        }
        None if address.starts_with("term_") => addresses.address_for(address),
        _ => address.to_string(),
    }
}

/// Splits `<machine>/<target>` composite identifiers and resolves explicit `on` / `machine`.
fn resolve_machine_and_terminal(on: Option<String>, terminal: String) -> (Option<String>, String) {
    let explicit_machine = non_empty(on);
    if let Some((machine, rest)) = terminal.split_once('/') {
        if !machine.is_empty() && !rest.is_empty() {
            return (
                explicit_machine.or_else(|| Some(machine.to_string())),
                rest.to_string(),
            );
        }
    }
    (explicit_machine, terminal)
}

fn resolve_argv(
    argv: Option<HerdrCommandSpec>,
    line: Option<String>,
    allow_default_shell: bool,
    configured_default_shell: Option<&[String]>,
) -> Result<Vec<String>, String> {
    let clean_line = line.filter(|s| !s.trim().is_empty());

    match argv {
        Some(HerdrCommandSpec::Argv(arr)) if !arr.is_empty() => Ok(arr),
        Some(HerdrCommandSpec::Shell(s)) if !s.trim().is_empty() => {
            Ok(vec!["sh".to_string(), "-c".to_string(), s])
        }
        _ => {
            if let Some(l) = clean_line {
                return Ok(vec!["sh".to_string(), "-c".to_string(), l]);
            }
            if allow_default_shell {
                return Ok(resolve_default_shell(configured_default_shell));
            }
            Err("missing required `argv`, `line`, or `cmd` parameter".to_string())
        }
    }
}

fn build_store_filter_from_docs(docs: Option<Vec<String>>) -> StoreEventFilter {
    let prefixes: Vec<String> = docs
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect();
    StoreEventFilter {
        namespace: HERDR_DOC_NAMESPACE.to_string(),
        key_prefixes: prefixes,
    }
}

fn normalize_key_name(key: &str) -> String {
    match key.to_ascii_lowercase().as_str() {
        "enter" | "return" => "Enter".to_string(),
        "tab" => "Tab".to_string(),
        "esc" | "escape" => "Esc".to_string(),
        "backspace" | "bs" => "Backspace".to_string(),
        "space" => "Space".to_string(),
        "up" => "Up".to_string(),
        "down" => "Down".to_string(),
        "right" => "Right".to_string(),
        "left" => "Left".to_string(),
        "home" => "Home".to_string(),
        "end" => "End".to_string(),
        "ctrl+c" | "c-c" => "Ctrl+C".to_string(),
        "ctrl+d" | "c-d" => "Ctrl+D".to_string(),
        "ctrl+z" | "c-z" => "Ctrl+Z".to_string(),
        "ctrl+l" | "c-l" => "Ctrl+L".to_string(),
        _ => key.to_string(),
    }
}

fn parse_herdr_params<T: DeserializeOwned>(params: Value) -> Result<T, String> {
    let normalized = match params {
        Value::Null => Value::Object(serde_json::Map::new()),
        Value::Object(m) => Value::Object(m),
        other => return Err(format!("params must be a JSON object, got {other}")),
    };
    serde_json::from_value(normalized).map_err(|e| format!("invalid params: {e}"))
}

fn ok_envelope<T: Serialize>(id: Option<RpcId>, result: T) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "result": result,
    })
}

fn forward_typed<P: Serialize>(
    id: RpcId,
    native_method: &str,
    native_params: P,
    kind: PendingRpcKind,
) -> TranslatedRequest {
    match serde_json::to_value(native_params) {
        Ok(val) => TranslatedRequest::Forward {
            req: RpcRequest::new(id, native_method, val),
            kind,
        },
        Err(e) => TranslatedRequest::LocalResponse(invalid_params_response(
            &id,
            format!("failed serializing native params: {e}"),
        )),
    }
}

fn public_herdr_address(address: &str, addresses: Option<&HerdrTerminalAddressMap>) -> String {
    addresses.map_or_else(
        || HerdrTerminalAddressMap::default().public_address_for(address),
        |map| map.public_address_for(address),
    )
}

fn terminal_status_str(st: TerminalStatus) -> &'static str {
    match st {
        TerminalStatus::Idle => "idle",
        TerminalStatus::Working => "working",
        TerminalStatus::Done => "done",
        TerminalStatus::Blocked => "blocked",
        TerminalStatus::Error => "error",
    }
}

/// Converts a native `TerminalRecord` into a strongly-typed `HerdrTerminal`.
pub fn terminal_record_to_herdr(rec: TerminalRecord) -> HerdrTerminal {
    terminal_record_to_herdr_with_addresses(rec, None)
}

fn terminal_record_to_herdr_with_addresses(
    rec: TerminalRecord,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> HerdrTerminal {
    let tid = rec.terminal_id;
    let address = addresses.map_or_else(
        || HerdrTerminalAddressMap::default().address_for(&tid),
        |map| map.address_for(&tid),
    );
    let cwd = rec
        .cwd
        .filter(|s| !s.is_empty())
        .unwrap_or_else(default_cwd_string);
    let reported = rec.status != TerminalStatus::Idle || rec.turn > 0;
    let status = if reported {
        Some(HerdrTerminalStatus {
            state: terminal_status_str(rec.status).to_string(),
        })
    } else {
        None
    };
    let foreground = rec.foreground.map(|fg| HerdrTerminalForeground {
        pid: fg.pid,
        name: fg.name,
        argv: fg.argv,
        cwd: fg.cwd,
    });
    HerdrTerminal {
        address,
        terminal_id: tid.clone(),
        id: tid,
        name: None,
        argv: rec.argv,
        cwd,
        cols: rec.cols,
        rows: rec.rows,
        state: "live".to_string(),
        screen: "exact".to_string(),
        created_ms: rec.created_at_ms,
        finished_ms: None,
        exit_code: None,
        signal: None,
        reason: None,
        pid: rec.pid,
        labels: rec.labels,
        status,
        status_ms: None,
        reported,
        turn: rec.turn,
        records: BTreeMap::new(),
        title: String::new(),
        identity: "ghostty".to_string(),
        keep: false,
        rm: false,
        notify: false,
        die_with_parent: false,
        parent: None,
        template: None,
        foreground,
        ok: None,
    }
}

/// Converts a raw JSON `TerminalRecord` value into a strongly-typed `HerdrTerminal`
/// (with graceful fallback for partial stub records).
pub fn to_herdr_terminal(val: Value) -> HerdrTerminal {
    to_herdr_terminal_with_addresses(val, None)
}

fn to_herdr_terminal_with_addresses(
    val: Value,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> HerdrTerminal {
    if let Ok(rec) = serde_json::from_value::<TerminalRecord>(val.clone()) {
        return terminal_record_to_herdr_with_addresses(rec, addresses);
    }
    let tid = val
        .get("terminal_id")
        .or_else(|| val.get("address"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let address = addresses.map_or_else(
        || HerdrTerminalAddressMap::default().address_for(&tid),
        |map| map.address_for(&tid),
    );
    let cols = val.get("cols").and_then(Value::as_u64).unwrap_or(120) as u16;
    let rows = val.get("rows").and_then(Value::as_u64).unwrap_or(40) as u16;
    HerdrTerminal {
        address,
        terminal_id: tid.clone(),
        id: tid,
        name: None,
        argv: Vec::new(),
        cwd: default_cwd_string(),
        cols,
        rows,
        state: "live".to_string(),
        screen: "exact".to_string(),
        created_ms: now_unix_ms(),
        finished_ms: None,
        exit_code: None,
        signal: None,
        reason: None,
        pid: None,
        labels: BTreeMap::new(),
        status: None,
        status_ms: None,
        reported: false,
        turn: 0,
        records: BTreeMap::new(),
        title: String::new(),
        identity: "ghostty".to_string(),
        keep: false,
        rm: false,
        notify: false,
        die_with_parent: false,
        parent: None,
        template: None,
        foreground: None,
        ok: None,
    }
}

fn minimal_finished_terminal(tid: &str, reason: &str, signal: Option<i32>) -> HerdrTerminal {
    let now = now_unix_ms();
    HerdrTerminal {
        address: tid.to_string(),
        terminal_id: tid.to_string(),
        id: tid.to_string(),
        name: None,
        argv: Vec::new(),
        cwd: default_cwd_string(),
        cols: 120,
        rows: 40,
        state: "finished".to_string(),
        screen: "exact".to_string(),
        created_ms: now,
        finished_ms: Some(now),
        exit_code: None,
        signal,
        reason: Some(reason.to_string()),
        pid: None,
        labels: BTreeMap::new(),
        status: None,
        status_ms: None,
        reported: false,
        turn: 0,
        records: BTreeMap::new(),
        title: String::new(),
        identity: "ghostty".to_string(),
        keep: false,
        rm: false,
        notify: false,
        die_with_parent: false,
        parent: None,
        template: None,
        foreground: None,
        ok: Some(true),
    }
}

fn machine_record_to_herdr(rec: MachineRecord) -> HerdrMachineRecord {
    let state = if rec.online {
        "connected"
    } else {
        "unreachable"
    };
    HerdrMachineRecord {
        name: rec.machine_id.clone(),
        machine_id: rec.machine_id,
        state: state.to_string(),
        online: rec.online,
        via_command: rec.via_command,
        via_args: rec.via_args,
        labels: rec.labels,
        os: rec.os,
        capabilities: rec.capabilities,
    }
}

/// Translates an inbound `herdr-core` JSON-RPC request into a native `sheepcote` `RpcRequest`
/// (or a local response / upload action).
pub fn translate_request(req: RpcRequest, is_framed: bool) -> TranslatedRequest {
    translate_request_with_shell(req, is_framed, None)
}

/// Translates a `herdr-core` request and rewrites known public terminal addresses to native IDs.
pub fn translate_request_with_shell_and_addresses(
    mut req: RpcRequest,
    is_framed: bool,
    default_shell: Option<&[String]>,
    addresses: &HerdrTerminalAddressMap,
) -> TranslatedRequest {
    if req.method.starts_with("terminal.") {
        if let Some(params) = req.params.as_object_mut() {
            for key in ["terminal", "terminal_id", "id", "target"] {
                if let Some(address) = params.get(key).and_then(Value::as_str) {
                    let native = addresses.address_for_request(address);
                    if native != address {
                        params.insert(key.to_string(), Value::String(native));
                    }
                }
            }
        }
    }
    translate_request_with_shell(req, is_framed, default_shell)
}

/// Translates an inbound `herdr-core` JSON-RPC request with an optional configured `[herdr].default_shell`.
pub fn translate_request_with_shell(
    req: RpcRequest,
    is_framed: bool,
    default_shell: Option<&[String]>,
) -> TranslatedRequest {
    let id = req.id.clone();
    let method = req.method.as_str();

    // Upstream `templates.list` (plural): return empty template list cleanly so clients/UI work
    if method == "templates.list" {
        return TranslatedRequest::LocalResponse(ok_envelope(
            Some(id),
            HerdrTemplatesListResult::default(),
        ));
    }

    // Unsupported singular `template.*` namespaces
    if method.starts_with("template.") {
        return TranslatedRequest::LocalResponse(not_supported_response(&id, method));
    }

    match method {
        // ---- Handshake, status & discovery ----
        "hello" | "system.hello" => {
            let p: HerdrHelloParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let framed = p.wants_framed();
            let mut features: Vec<FeatureFlag> = p
                .features
                .into_iter()
                // Strip ExecStderrFrame so Cloud never emits FrameKind::Stderr (kind = 7) to herdr clients.
                .filter(|f| f != "exec_stderr_frame")
                .map(|f| {
                    if f == "framed" {
                        FeatureFlag::FramedBinary
                    } else {
                        FeatureFlag::from_str_open(&f)
                    }
                })
                .collect();
            if framed && !features.contains(&FeatureFlag::FramedBinary) {
                features.push(FeatureFlag::FramedBinary);
            }
            forward_typed(
                id,
                "system.hello",
                HelloParams {
                    client_name: p.client_name,
                    protocol_generation: p.protocol_generation,
                    features,
                },
                PendingRpcKind::Hello { framed },
            )
        }
        "server.status" | "system.status" => {
            if let Err(msg) = parse_herdr_params::<HerdrEmptyParams>(req.params) {
                return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg));
            }
            forward_typed(
                id,
                "system.status",
                StatusParams {},
                PendingRpcKind::ServerStatus,
            )
        }
        "rpc.discover" => TranslatedRequest::LocalResponse(ok_envelope(
            Some(id),
            generate_herdr_openrpc_document(),
        )),

        // ---- Terminals ----
        "terminal.run" => {
            let p: HerdrTerminalRunParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let argv = match resolve_argv(p.argv, p.line, true, default_shell) {
                Ok(a) => a,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let cols = p.cols.or_else(|| p.size.as_ref().and_then(|s| s.cols));
            let rows = p.rows.or_else(|| p.size.as_ref().and_then(|s| s.rows));
            forward_typed(
                id,
                "terminal.run",
                TerminalRunParams {
                    machine: non_empty(p.on),
                    machine_selector: None,
                    argv,
                    cwd: normalize_cwd(p.cwd),
                    env: p.env,
                    cols,
                    rows,
                    labels: p.labels,
                },
                PendingRpcKind::TerminalRun,
            )
        }
        "terminal.list" => {
            let p: HerdrTerminalListParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            forward_typed(
                id,
                "terminal.list",
                TerminalListParams {
                    machine: non_empty(p.on),
                },
                PendingRpcKind::TerminalList,
            )
        }
        "terminal.get" => {
            let p: HerdrTerminalTargetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.get",
                TerminalGetParams {
                    machine,
                    terminal_id,
                },
                PendingRpcKind::TerminalRecord,
            )
        }
        "terminal.label" => {
            let p: HerdrTerminalLabelParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.label",
                TerminalLabelParams {
                    machine,
                    terminal_id,
                    labels: p.labels,
                },
                PendingRpcKind::TerminalLabel,
            )
        }
        "terminal.keep" => {
            let p: HerdrTerminalKeepParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.get",
                TerminalGetParams {
                    machine,
                    terminal_id,
                },
                PendingRpcKind::TerminalKeep { keep: p.keep },
            )
        }
        "terminal.read" => {
            let p: HerdrTerminalReadParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            // In herdr-core, `lines: 0` means screen only (do NOT map 0 -> last_lines: 0).
            let last_lines = p.lines.filter(|&n| n > 0);
            forward_typed(
                id,
                "terminal.read",
                TerminalReadParams {
                    machine,
                    terminal_id,
                    last_lines,
                },
                PendingRpcKind::TerminalRead,
            )
        }
        "terminal.send" => {
            let p: HerdrTerminalSendParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            // Upstream `terminal.send` submits `text` with Enter (`\r`)
            let text = if !p.text.ends_with('\r') && !p.text.ends_with('\n') {
                format!("{}\r", p.text)
            } else {
                p.text
            };
            let conflict_mode = p
                .conflict_mode
                .or_else(|| p.force.filter(|&f| f).map(|_| ConflictMode::Force));
            forward_typed(
                id,
                "terminal.send",
                TerminalSendParams {
                    machine,
                    terminal_id,
                    text,
                    conflict_mode,
                },
                PendingRpcKind::TerminalSend,
            )
        }
        "terminal.keys" => {
            let p: HerdrTerminalKeysParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            let keys = p.keys.iter().map(|k| normalize_key_name(k)).collect();
            forward_typed(
                id,
                "terminal.keys",
                TerminalKeysParams {
                    machine,
                    terminal_id,
                    keys,
                },
                PendingRpcKind::TerminalKeys,
            )
        }
        "terminal.interrupt" => {
            let p: HerdrTerminalTargetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.interrupt",
                TerminalIdParams {
                    machine,
                    terminal_id,
                },
                PendingRpcKind::TerminalInterrupt,
            )
        }
        "terminal.kill" => {
            let p: HerdrTerminalTargetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.kill",
                TerminalIdParams {
                    machine,
                    terminal_id: terminal_id.clone(),
                },
                PendingRpcKind::TerminalKill { terminal_id },
            )
        }
        "terminal.rm" => {
            let p: HerdrTerminalTargetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.kill",
                TerminalIdParams {
                    machine,
                    terminal_id: terminal_id.clone(),
                },
                PendingRpcKind::TerminalRm { terminal_id },
            )
        }
        "terminal.wait" => {
            let p: HerdrTerminalWaitParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            let timeout_ms = p
                .timeout_ms
                .or_else(|| p.timeout.map(|s| (s.max(0.0) * 1000.0) as u64))
                .or_else(|| p.timeout_s.map(|s| s.saturating_mul(1000)))
                .unwrap_or(30_000);
            let until = match p.until {
                Some(HerdrWaitUntil::Predicate(pred)) => pred,
                Some(HerdrWaitUntil::Shorthand(s)) => match s.as_str() {
                    "exited" => WaitPredicate::Exited,
                    other => match TerminalStatus::from_osc_str(other) {
                        Some(st) => WaitPredicate::StatusIn(vec![st]),
                        None => {
                            return TranslatedRequest::LocalResponse(invalid_params_response(
                                &id,
                                format!("unsupported terminal.wait `until` value `{other}`"),
                            ));
                        }
                    },
                },
                None => {
                    if let Some(out) = p.output.filter(|s| !s.is_empty()) {
                        WaitPredicate::OutputContains(out)
                    } else {
                        WaitPredicate::StatusIn(vec![
                            TerminalStatus::Idle,
                            TerminalStatus::Done,
                            TerminalStatus::Blocked,
                            TerminalStatus::Error,
                        ])
                    }
                }
            };
            forward_typed(
                id,
                "terminal.wait",
                TerminalWaitParams {
                    machine,
                    terminal_id: terminal_id.clone(),
                    until,
                    timeout_ms,
                },
                PendingRpcKind::TerminalWait { terminal_id },
            )
        }
        "terminal.attach" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.attach requires framed mode",
                    "send hello with {\"framed\": true} before calling terminal.attach",
                ));
            }
            let p: HerdrTerminalAttachParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            let observe = p.observe.unwrap_or(false);
            let readonly = p.readonly.or_else(|| observe.then_some(true));
            forward_typed(
                id,
                "terminal.attach",
                TerminalAttachParams {
                    machine: machine.clone(),
                    terminal_id: terminal_id.clone(),
                    readonly,
                    cols: p.cols,
                    rows: p.rows,
                },
                PendingRpcKind::TerminalAttach {
                    machine,
                    terminal_id,
                    cols: p.cols,
                    rows: p.rows,
                    observe,
                },
            )
        }

        // ---- Phase 2: terminal.put_* upload bridge (Framed only) ----
        "terminal.put_begin" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_begin requires framed mode",
                    "send hello with {\"framed\": true} before calling terminal.put_begin",
                ));
            }
            let p: HerdrTerminalPutBeginParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            if terminal_id.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_begin requires non-empty `terminal`",
                ));
            }
            if p.name.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_begin requires non-empty `name`",
                ));
            }
            // Upstream `hc put` may pass a full client path as `name`; extract basename for staging.
            let filename = Path::new(&p.name)
                .file_name()
                .and_then(|n| n.to_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(&p.name)
                .to_string();
            let client_transfer = non_empty(p.transfer);
            forward_typed(
                id,
                "filesystem.upload_begin",
                FilesystemUploadBeginParams {
                    machine: machine.clone(),
                    target: FilesystemUploadTarget::TerminalStaging {
                        terminal_id,
                        filename,
                    },
                    expected_size_bytes: p.bytes,
                },
                PendingRpcKind::TerminalPutBegin {
                    machine,
                    client_transfer,
                },
            )
        }
        "terminal.put_chunk" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_chunk requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let p: HerdrTerminalPutChunkParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.transfer.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_chunk requires non-empty `transfer`",
                ));
            }
            let bytes = if let Some(b64) = p.data {
                match base64::engine::general_purpose::STANDARD.decode(b64.as_bytes()) {
                    Ok(b) => b,
                    Err(e) => {
                        return TranslatedRequest::LocalResponse(invalid_params_response(
                            &id,
                            format!("invalid base64 chunk: {e}"),
                        ));
                    }
                }
            } else if let Some(text) = p.text {
                text.into_bytes()
            } else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_chunk requires base64 `data` / `data_b64` / `chunk`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Chunk {
                id,
                client_id: p.transfer,
                bytes,
            })
        }
        "terminal.put_finish" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_finish requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let p: HerdrTerminalPutTransferParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.transfer.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_finish requires non-empty `transfer`",
                ));
            }
            TranslatedRequest::UploadAction(UploadAction::Finish {
                id,
                client_id: p.transfer,
            })
        }
        "terminal.put_abort" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_abort requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let p: HerdrTerminalPutTransferParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.transfer.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_abort requires non-empty `transfer`",
                ));
            }
            TranslatedRequest::UploadAction(UploadAction::Abort {
                id,
                client_id: p.transfer,
            })
        }

        // ---- Machines ----
        "machine.exec" => {
            let p: HerdrMachineExecParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let argv = match resolve_argv(p.argv, p.line, false, None) {
                Ok(a) => a,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let timeout_ms = p
                .timeout_ms
                .or_else(|| p.timeout.map(|s| (s.max(0.0) * 1000.0) as u64));
            forward_typed(
                id,
                "machine.exec",
                MachineExecParams {
                    machine: non_empty(p.on),
                    machine_selector: None,
                    argv,
                    cwd: normalize_cwd(p.cwd),
                    env: p.env,
                    timeout_ms,
                },
                PendingRpcKind::MachineExec {
                    started_at_ms: now_unix_ms(),
                },
            )
        }
        "machine.add" => {
            let p: HerdrMachineAddParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (via_command, via_args) = if let Some(cmd) = p.via_command {
                (cmd, p.via_args)
            } else if let Some(via) = p.via {
                let Some((first, rest)) = via.split_first() else {
                    return TranslatedRequest::LocalResponse(invalid_params_response(
                        &id,
                        "machine.add `via` array must not be empty",
                    ));
                };
                (first.clone(), rest.to_vec())
            } else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "machine.add requires `via` or `via_command`",
                ));
            };
            forward_typed(
                id,
                "machine.add",
                MachineAddParams {
                    machine_id: p.name,
                    via_command,
                    via_args,
                    labels: if p.labels.is_empty() {
                        None
                    } else {
                        Some(p.labels)
                    },
                },
                PendingRpcKind::MachineAdd,
            )
        }
        "machine.remove" | "machine.rm" => {
            let p: HerdrMachineRemoveParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            forward_typed(
                id,
                "machine.remove",
                MachineRemoveParams { machine_id: p.name },
                PendingRpcKind::MachineRemove,
            )
        }
        "machine.list" => {
            if let Err(msg) = parse_herdr_params::<HerdrEmptyParams>(req.params) {
                return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg));
            }
            forward_typed(
                id,
                "machine.list",
                MachineListParams {},
                PendingRpcKind::MachineList,
            )
        }

        // ---- Docs ----
        "doc.get" => {
            let p: HerdrDocGetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.name.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.get requires non-empty `name`",
                ));
            }
            let name = p.name.clone();
            forward_typed(
                id,
                "store.get",
                StoreGetParams {
                    namespace: HERDR_DOC_NAMESPACE.to_string(),
                    key: p.name,
                    msg_id: None,
                },
                PendingRpcKind::DocGet { name },
            )
        }
        "doc.set" => {
            let p: HerdrDocSetParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.name.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.set requires non-empty `name`",
                ));
            }
            let encoded = match serde_json::to_string(&p.value) {
                Ok(s) => s,
                Err(e) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(
                        &id,
                        format!("failed serializing doc value: {e}"),
                    ));
                }
            };
            // Store literal JSON `"null"` when value == null so monotonic version is preserved
            // indefinitely (matching upstream herdr-core docs.json CAS semantics).
            forward_typed(
                id,
                "store.put",
                StorePutParams {
                    namespace: HERDR_DOC_NAMESPACE.to_string(),
                    key: p.name,
                    content_b64: None,
                    content_utf8: Some(encoded),
                    expected_version: p.version,
                    ttl_seconds: None,
                    content_encoding: Some("application/json".to_string()),
                },
                PendingRpcKind::DocSet,
            )
        }

        // ---- Events ----
        "events.subscribe" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "events.subscribe requires framed mode",
                    "send hello with {\"framed\": true} before calling events.subscribe",
                ));
            }
            let p: HerdrEventsSubscribeParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let scopes = p.scopes.unwrap_or_else(|| {
                vec![EventScope::Terminal, EventScope::Store, EventScope::Machine]
            });
            let store_filter = build_store_filter_from_docs(p.docs);
            forward_typed(
                id,
                "events.subscribe",
                EventsSubscribeParams {
                    cursor: p.cursor,
                    scopes: Some(scopes),
                    store_filter: Some(store_filter),
                },
                PendingRpcKind::EventsSubscribe,
            )
        }

        // ---- Files ----
        "file.read" => {
            let p: HerdrFileReadParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let path = resolve_file_path(&p.path, p.cwd);
            forward_typed(
                id,
                "filesystem.read",
                FilesystemReadParams {
                    machine: non_empty(p.on),
                    path,
                    offset_bytes: None,
                    max_bytes: p.max_bytes,
                },
                PendingRpcKind::FileRead {
                    offset: p.offset,
                    limit: p.limit,
                },
            )
        }
        "file.write" => {
            let p: HerdrFileWriteParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let path = resolve_file_path(&p.path, p.cwd);
            let content_b64 = if let Some(b64) = p.data {
                b64
            } else if let Some(text) = p.content {
                base64::engine::general_purpose::STANDARD.encode(text.as_bytes())
            } else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "file.write requires base64 `data` or UTF-8 `content`",
                ));
            };
            forward_typed(
                id,
                "filesystem.write",
                FilesystemWriteParams {
                    machine: non_empty(p.on),
                    path: path.clone(),
                    content_b64,
                    create_parents: Some(p.create_parents.unwrap_or(true)),
                },
                PendingRpcKind::FileWrite { path },
            )
        }
        "file.edit" => {
            let p: HerdrFileEditParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let path = resolve_file_path(&p.path, p.cwd);
            let edits: Vec<TextEdit> = if let Some(ops) = p.edits {
                ops.into_iter()
                    .map(|op| TextEdit {
                        old_text: op.old,
                        new_text: op.new,
                    })
                    .collect()
            } else if let (Some(old_text), Some(new_text)) = (p.old, p.new) {
                vec![TextEdit { old_text, new_text }]
            } else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "file.edit requires `edits` array or `old`/`new` shorthand",
                ));
            };
            forward_typed(
                id,
                "filesystem.edit",
                FilesystemEditParams {
                    machine: non_empty(p.on),
                    path: path.clone(),
                    edits,
                },
                PendingRpcKind::FileEdit { path },
            )
        }

        // ---- Non-public internal compatibility methods (5 methods, NOT in schema/herdr.openrpc.json) ----
        "exec" => {
            let p: HerdrMachineExecParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let argv = match resolve_argv(p.argv, p.line, false, None) {
                Ok(a) => a,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let timeout_ms = p
                .timeout_ms
                .or_else(|| p.timeout.map(|s| (s.max(0.0) * 1000.0) as u64));
            forward_typed(
                id,
                "machine.exec",
                MachineExecParams {
                    machine: non_empty(p.on),
                    machine_selector: None,
                    argv,
                    cwd: normalize_cwd(p.cwd),
                    env: p.env,
                    timeout_ms,
                },
                PendingRpcKind::Exec,
            )
        }
        "doc.delete" => {
            let p: HerdrDocDeleteParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            if p.name.is_empty() {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.delete requires non-empty `name`",
                ));
            }
            forward_typed(
                id,
                "store.put",
                StorePutParams {
                    namespace: HERDR_DOC_NAMESPACE.to_string(),
                    key: p.name,
                    content_b64: None,
                    content_utf8: Some("null".to_string()),
                    expected_version: p.version,
                    ttl_seconds: None,
                    content_encoding: Some("application/json".to_string()),
                },
                PendingRpcKind::DocDelete,
            )
        }
        "doc.list" => {
            let p: HerdrDocListParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            forward_typed(
                id,
                "store.list",
                StoreListParams {
                    namespace: HERDR_DOC_NAMESPACE.to_string(),
                    prefix: p.prefix,
                    cursor: p.cursor,
                    limit: p.limit,
                },
                PendingRpcKind::DocList,
            )
        }
        "events.poll" => {
            let p: HerdrEventsPollParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let scopes = p.scopes.unwrap_or_else(|| {
                vec![EventScope::Terminal, EventScope::Store, EventScope::Machine]
            });
            let store_filter = build_store_filter_from_docs(p.docs);
            forward_typed(
                id,
                "events.poll",
                EventsPollParams {
                    cursor: p.cursor,
                    wait_ms: p.wait_ms,
                    limit: p.limit,
                    scopes: Some(scopes),
                    store_filter: Some(store_filter),
                },
                PendingRpcKind::EventsPoll,
            )
        }
        "terminal.report_status" => {
            let p: HerdrTerminalReportStatusParams = match parse_herdr_params(req.params) {
                Ok(p) => p,
                Err(msg) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(&id, msg))
                }
            };
            let (machine, terminal_id) = resolve_machine_and_terminal(p.on, p.terminal);
            forward_typed(
                id,
                "terminal.report_status",
                TerminalReportStatusParams {
                    machine,
                    terminal_id,
                    status: p.status,
                },
                PendingRpcKind::TerminalReportStatus,
            )
        }

        // ---- Strict protocol boundary: reject undeclared methods with -32601 ----
        _ => TranslatedRequest::LocalResponse(method_not_found_response(&id, method)),
    }
}

/// Translates a `CloudRuntime` native `RpcResponse` back into the strongly-typed `herdr-core`
/// wire JSON envelope according to the originating `PendingRpcKind`.
pub fn translate_response(
    resp: RpcResponse,
    kind: PendingRpcKind,
    conn_state: Option<&Arc<Mutex<HerdrConnectionState>>>,
    core_id: &str,
    core_name: &str,
) -> Value {
    let addresses = conn_state.map(|state| state.lock().unwrap().terminal_addresses.clone());
    translate_response_with_addresses(
        resp,
        kind,
        conn_state,
        core_id,
        core_name,
        addresses.as_ref(),
    )
}

pub(super) fn translate_response_with_addresses(
    resp: RpcResponse,
    kind: PendingRpcKind,
    conn_state: Option<&Arc<Mutex<HerdrConnectionState>>>,
    core_id: &str,
    core_name: &str,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> Value {
    let id = resp.id.clone();

    if let Some(err) = resp.error {
        // Special case: `doc.get` on an unwritten key MUST return `{ value: null, version: 0 }`
        if matches!(kind, PendingRpcKind::DocGet { .. }) && err.kind() == ErrorKind::NotFound {
            return ok_envelope(
                id,
                HerdrDocGetResult {
                    value: Value::Null,
                    version: 0,
                },
            );
        }
        // Special case: `terminal.rm` on an already-removed terminal returns `{ removed: tid }`
        if let PendingRpcKind::TerminalRm { ref terminal_id } = kind {
            if err.kind() == ErrorKind::NotFound {
                return ok_envelope(
                    id,
                    HerdrTerminalRmResult {
                        removed: public_herdr_address(terminal_id, addresses),
                    },
                );
            }
        }
        if let PendingRpcKind::TerminalPutFinish { client_id }
        | PendingRpcKind::TerminalPutAbort { client_id } = kind
        {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&client_id);
            }
        }
        return error_response_value(id.as_ref(), &err);
    }

    let result = resp.result.unwrap_or(Value::Null);
    let rewritten: Value = match kind {
        PendingRpcKind::Hello { framed } => {
            let cloud: HelloResult =
                serde_json::from_value(result).unwrap_or_else(|_| HelloResult {
                    server_version: env!("CARGO_PKG_VERSION").to_string(),
                    protocol_generation: 1,
                    features: Vec::new(),
                    epoch_id: String::new(),
                });
            let out = HerdrHelloResult {
                generation: HERDR_PROTOCOL_GENERATION,
                version: cloud.server_version.clone(),
                core: HerdrCoreInfo {
                    id: core_id.to_string(),
                    name: core_name.to_string(),
                },
                framed,
                methods: herdr_public_method_names()
                    .into_iter()
                    .map(String::from)
                    .collect(),
                features: HERDR_FEATURES.iter().map(|s| (*s).to_string()).collect(),
                server: "sheepcote".to_string(),
                epoch_id: cloud.epoch_id,
                keeps_running_after_logout: None,
                logout_linger_user: None,
                server_version: Some(cloud.server_version),
                protocol_generation: Some(cloud.protocol_generation),
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::ServerStatus => {
            let st: StatusResult =
                serde_json::from_value(result).unwrap_or_else(|_| StatusResult {
                    role: "cloud".to_string(),
                    uptime_s: 0,
                    active_sessions: 0,
                    active_tunnels: 0,
                    active_terminals: 0,
                });
            let out = HerdrServerStatusResult {
                core: HerdrCoreInfo {
                    id: core_id.to_string(),
                    name: core_name.to_string(),
                },
                version: env!("CARGO_PKG_VERSION").to_string(),
                pid: std::process::id(),
                uptime_ms: st.uptime_s.saturating_mul(1000),
                holder: None,
                holders: Vec::new(),
                installed_by: None,
                keeps_running_after_logout: None,
                logout_linger_user: None,
                live: st.active_terminals as u64,
                finished: 0,
                role: Some(st.role),
                uptime_s: Some(st.uptime_s),
                active_sessions: Some(st.active_sessions),
                active_tunnels: Some(st.active_tunnels),
                active_terminals: Some(st.active_terminals),
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalRun
        | PendingRpcKind::TerminalRecord
        | PendingRpcKind::TerminalLabel => {
            let t = to_herdr_terminal_with_addresses(result, addresses);
            if let Some(st) = conn_state {
                st.lock().unwrap().cache_terminal(&t);
            }
            serde_json::to_value(t).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalKeep { keep } => {
            let mut t = to_herdr_terminal_with_addresses(result, addresses);
            t.keep = keep;
            if let Some(st) = conn_state {
                st.lock().unwrap().cache_terminal(&t);
            }
            serde_json::to_value(t).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalList => {
            let list: TerminalListResult =
                serde_json::from_value(result).unwrap_or(TerminalListResult { items: Vec::new() });
            let mut records = list.items;
            records.sort_by(|a, b| a.terminal_id.cmp(&b.terminal_id));
            let items: Vec<HerdrTerminal> = records
                .into_iter()
                .map(|rec| terminal_record_to_herdr_with_addresses(rec, addresses))
                .collect();
            if let Some(st) = conn_state {
                let mut st = st.lock().unwrap();
                for term in &items {
                    st.cache_terminal(term);
                }
            }
            let out = HerdrTerminalListResult {
                terminals: items.clone(),
                hidden_finished: 0,
                machines: Vec::new(),
                items,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalAttach {
            terminal_id,
            cols,
            rows,
            ..
        } => {
            let att: TerminalAttachResult =
                serde_json::from_value(result).unwrap_or(TerminalAttachResult { channel: 0 });
            let mut term = conn_state
                .and_then(|st| {
                    st.lock()
                        .unwrap()
                        .known_terminals
                        .values()
                        .find(|term| term.terminal_id == terminal_id)
                        .cloned()
                })
                .unwrap_or_else(|| {
                    to_herdr_terminal_with_addresses(
                        json!({
                            "terminal_id": terminal_id,
                            "cols": cols.unwrap_or(120),
                            "rows": rows.unwrap_or(40),
                        }),
                        addresses,
                    )
                });
            if let Some(c) = cols {
                term.cols = c;
            }
            if let Some(r) = rows {
                term.rows = r;
            }
            let out = HerdrTerminalAttachResult {
                channel: att.channel,
                terminal: term,
                resize_notifications: true,
                automatic_input: true,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalRead => {
            let rd: TerminalReadResult =
                serde_json::from_value(result).unwrap_or(TerminalReadResult {
                    text: String::new(),
                    status: TerminalStatus::Idle,
                    turn: 0,
                });
            let out = HerdrTerminalReadResult {
                text: rd.text,
                complete: true,
                how: "screen".to_string(),
                why: None,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalSend => serde_json::to_value(HerdrTerminalSendResult {
            turn: 0,
            status: None,
            started: None,
            accepted: true,
        })
        .unwrap_or(Value::Null),
        PendingRpcKind::TerminalKeys => serde_json::to_value(HerdrTerminalKeysResult {
            turn: 0,
            status: None,
            sent: true,
        })
        .unwrap_or(Value::Null),
        PendingRpcKind::TerminalInterrupt => serde_json::to_value(HerdrTerminalInterruptResult {
            outcome: "unknown".to_string(),
            key: "ctrl+c".to_string(),
            ok: true,
        })
        .unwrap_or(Value::Null),
        PendingRpcKind::TerminalWait { terminal_id } => {
            let w: TerminalWaitResult =
                serde_json::from_value(result).unwrap_or(TerminalWaitResult {
                    matched: false,
                    status: TerminalStatus::Idle,
                    turn: 0,
                    timed_out: true,
                });
            let out = HerdrTerminalWaitResult {
                terminal: addresses.map_or_else(
                    || HerdrTerminalAddressMap::default().public_address_for(&terminal_id),
                    |map| map.public_address_for(&terminal_id),
                ),
                ended: !w.timed_out,
                reason: if w.timed_out { "timeout" } else { "status" }.to_string(),
                turn: w.turn,
                status: json!(w.status),
                children: Vec::new(),
                matched: w.matched,
                timed_out: w.timed_out,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalKill { terminal_id } => {
            let public_address = addresses.map_or_else(
                || HerdrTerminalAddressMap::default().public_address_for(&terminal_id),
                |map| map.public_address_for(&terminal_id),
            );
            let mut t = conn_state
                .and_then(|st| st.lock().unwrap().known_terminals.remove(&public_address))
                .unwrap_or_else(|| minimal_finished_terminal(&public_address, "killed", Some(9)));
            t.state = "finished".to_string();
            t.reason = Some("killed".to_string());
            t.signal = Some(9);
            t.finished_ms = Some(now_unix_ms());
            t.status = None;
            t.ok = Some(true);
            serde_json::to_value(t).unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalRm { terminal_id } => {
            let public_address = addresses.map_or_else(
                || HerdrTerminalAddressMap::default().public_address_for(&terminal_id),
                |map| map.public_address_for(&terminal_id),
            );
            if let Some(st) = conn_state {
                st.lock().unwrap().known_terminals.remove(&public_address);
            }
            serde_json::to_value(HerdrTerminalRmResult {
                removed: public_address,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalReportStatus => result,
        PendingRpcKind::MachineExec { started_at_ms } => {
            let ex: MachineExecResult =
                serde_json::from_value(result).unwrap_or(MachineExecResult {
                    exit_code: -1,
                    stdout_b64: String::new(),
                    stderr_b64: String::new(),
                    truncated: false,
                });
            let out = HerdrMachineExecResult {
                code: ex.exit_code,
                signal: None,
                stdout: ex.stdout_b64,
                stderr: ex.stderr_b64,
                truncated: ex.truncated,
                timed_out: false,
                ms: now_unix_ms().saturating_sub(started_at_ms),
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::Exec => {
            let ex: MachineExecResult =
                serde_json::from_value(result).unwrap_or(MachineExecResult {
                    exit_code: -1,
                    stdout_b64: String::new(),
                    stderr_b64: String::new(),
                    truncated: false,
                });
            let out = HerdrLegacyExecResult {
                exit_code: ex.exit_code,
                stdout: decode_b64_lossy(Some(&ex.stdout_b64)),
                stderr: decode_b64_lossy(Some(&ex.stderr_b64)),
                truncated: ex.truncated,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::MachineAdd => match serde_json::from_value::<MachineRecord>(result.clone())
        {
            Ok(rec) => serde_json::to_value(machine_record_to_herdr(rec)).unwrap_or(result),
            Err(_) => result,
        },
        PendingRpcKind::MachineRemove => {
            match serde_json::from_value::<MachineRemoveResult>(result.clone()) {
                Ok(rem) => serde_json::to_value(HerdrMachineRemoveResult {
                    removed: rem.removed,
                })
                .unwrap_or(result),
                Err(_) => result,
            }
        }
        PendingRpcKind::MachineList => {
            let list: MachineListResult =
                serde_json::from_value(result).unwrap_or(MachineListResult { items: Vec::new() });
            let items: Vec<HerdrMachineRecord> = list
                .items
                .into_iter()
                .map(machine_record_to_herdr)
                .collect();
            let out = HerdrMachineListResult {
                machines: items.clone(),
                items,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::DocGet { name } => {
            let got: Option<StoreGetResult> = serde_json::from_value(result).ok();
            let (version, raw_str) = match got {
                Some(g) => {
                    let raw = g
                        .content_utf8
                        .unwrap_or_else(|| decode_b64_lossy(g.content_b64.as_deref()));
                    (g.meta.version, raw)
                }
                None => (0, String::new()),
            };
            let mut value: Value = serde_json::from_str(&raw_str).unwrap_or(Value::String(raw_str));
            if name == "herdr-app" {
                if let Some(addresses) = addresses {
                    rewrite_legacy_layout_addresses(&mut value, addresses);
                }
            }
            serde_json::to_value(HerdrDocGetResult { value, version }).unwrap_or(Value::Null)
        }
        PendingRpcKind::DocSet => {
            let version = serde_json::from_value::<StoreObjectMeta>(result)
                .map(|m| m.version)
                .unwrap_or(0);
            serde_json::to_value(HerdrDocSetResult { version, ok: true }).unwrap_or(Value::Null)
        }
        PendingRpcKind::DocDelete => {
            let version = serde_json::from_value::<StoreObjectMeta>(result)
                .map(|m| m.version)
                .unwrap_or(0);
            serde_json::to_value(HerdrDocDeleteResult {
                deleted: true,
                version,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::DocList => {
            let list: StoreListResult = serde_json::from_value(result).unwrap_or(StoreListResult {
                items: Vec::new(),
                next_cursor: None,
            });
            let docs: Vec<HerdrDocListItem> = list
                .items
                .into_iter()
                .map(|it| HerdrDocListItem {
                    name: it.key,
                    version: it.version,
                    size_bytes: it.size_bytes,
                    updated_at_ms: it.updated_at_ms,
                })
                .collect();
            let out = HerdrDocListResult {
                docs: docs.clone(),
                items: docs,
                next_cursor: list.next_cursor,
            };
            serde_json::to_value(out).unwrap_or(Value::Null)
        }
        PendingRpcKind::EventsSubscribe => {
            let ch = serde_json::from_value::<EventsSubscribeResult>(result)
                .ok()
                .map(|r| r.channel);
            let seq = conn_state
                .map(|st| {
                    let mut g = st.lock().unwrap();
                    if let Some(channel) = ch {
                        g.event_channels.insert(channel);
                    }
                    g.last_event_seq
                })
                .unwrap_or(0);
            serde_json::to_value(HerdrEventsSubscribeResult {
                channel: ch,
                seq,
                terminals: Vec::new(),
                subscribed: true,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::EventsPoll => {
            let polled: Option<EventsPollResult> = serde_json::from_value(result.clone()).ok();
            match polled {
                Some(p) => {
                    let events: Vec<Value> = p
                        .events
                        .iter()
                        .map(|env| translate_event_payload_with_addresses(env, addresses))
                        .collect();
                    serde_json::to_value(HerdrEventsPollResult {
                        events,
                        next_cursor: p.next_cursor,
                    })
                    .unwrap_or(Value::Null)
                }
                None => result,
            }
        }
        PendingRpcKind::FileRead { offset, limit } => {
            let rd: FilesystemReadResult =
                serde_json::from_value(result).unwrap_or(FilesystemReadResult {
                    content_b64: String::new(),
                    size_bytes: 0,
                    truncated: false,
                });
            let full = decode_b64_lossy(Some(&rd.content_b64));
            let all_lines: Vec<&str> = full.split_inclusive('\n').collect();
            let total_lines = all_lines.len();
            let start_1 = offset.unwrap_or(1).max(1);
            let start_idx = start_1.saturating_sub(1).min(total_lines);
            let end_idx = match limit {
                Some(lim) => start_idx.saturating_add(lim).min(total_lines),
                None => total_lines,
            };
            let sliced: String = all_lines[start_idx..end_idx].concat();
            let (first, last) = if start_idx >= end_idx {
                (start_1, 0)
            } else {
                (start_idx + 1, end_idx)
            };
            serde_json::to_value(HerdrFileReadResult {
                text: sliced.clone(),
                content: sliced,
                first,
                last,
                lines: total_lines,
                content_b64: rd.content_b64,
                size_bytes: rd.size_bytes,
                truncated: rd.truncated,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::FileWrite { path } => {
            let wr: FilesystemWriteResult =
                serde_json::from_value(result).unwrap_or(FilesystemWriteResult {
                    bytes_written: 0,
                    sha256: String::new(),
                });
            serde_json::to_value(HerdrFileWriteResult {
                path,
                bytes: wr.bytes_written,
                bytes_written: wr.bytes_written,
                sha256: wr.sha256,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::FileEdit { path } => {
            let ed: FilesystemEditResult =
                serde_json::from_value(result).unwrap_or(FilesystemEditResult {
                    edits_applied: 0,
                    sha256: String::new(),
                });
            let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            serde_json::to_value(HerdrFileEditResult {
                path,
                bytes,
                edits_applied: ed.edits_applied,
                sha256: ed.sha256,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalPutBegin {
            machine,
            client_transfer,
        } => {
            let beg: Option<FilesystemUploadBeginResult> = serde_json::from_value(result).ok();
            let (cloud_upload_id, channel) = match beg {
                Some(b) => (b.upload_id, Some(b.channel)),
                None => (String::new(), None),
            };
            let client_id = client_transfer.unwrap_or_else(|| cloud_upload_id.clone());
            if let (Some(ch), Some(st)) = (channel, conn_state) {
                if !cloud_upload_id.is_empty() {
                    st.lock().unwrap().uploads.register_aliased(
                        client_id.clone(),
                        cloud_upload_id,
                        ch,
                        machine,
                    );
                }
            }
            serde_json::to_value(HerdrTerminalPutBeginResult {
                transfer: client_id.clone(),
                upload_id: client_id,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalPutFinish { client_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&client_id);
            }
            let fin: FilesystemUploadFinishResult =
                serde_json::from_value(result).unwrap_or(FilesystemUploadFinishResult {
                    path: String::new(),
                    bytes_written: 0,
                    sha256: String::new(),
                });
            serde_json::to_value(HerdrTerminalPutFinishResult {
                path: fin.path,
                bytes: fin.bytes_written,
                bytes_written: fin.bytes_written,
                sha256: fin.sha256,
            })
            .unwrap_or(Value::Null)
        }
        PendingRpcKind::TerminalPutAbort { client_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&client_id);
            }
            let ab: FilesystemAbortResult =
                serde_json::from_value(result).unwrap_or(FilesystemAbortResult { aborted: true });
            serde_json::to_value(HerdrTerminalPutAbortResult {
                aborted: ab.aborted,
            })
            .unwrap_or(Value::Null)
        }
    };

    ok_envelope(id, rewritten)
}

fn decode_b64_lossy(b64: Option<&str>) -> String {
    let Some(s) = b64 else {
        return String::new();
    };
    match base64::engine::general_purpose::STANDARD.decode(s.as_bytes()) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    }
}

fn parse_signal_num(sig: Option<&str>) -> Option<i32> {
    let s = sig?.trim();
    if let Ok(n) = s.parse::<i32>() {
        return Some(n);
    }
    match s.to_ascii_uppercase().as_str() {
        "SIGHUP" | "HUP" => Some(1),
        "SIGINT" | "INT" => Some(2),
        "SIGQUIT" | "QUIT" => Some(3),
        "SIGKILL" | "KILL" => Some(9),
        "SIGTERM" | "TERM" => Some(15),
        _ => None,
    }
}

/// Converts a `sheepcote` `EventEnvelope` into a strongly-typed `HerdrEvent` (when representable).
pub fn translate_event_to_herdr(env: &EventEnvelope, seq: u64) -> Option<HerdrEvent> {
    translate_event_to_herdr_with_addresses(env, seq, None)
}

fn translate_event_to_herdr_with_addresses(
    env: &EventEnvelope,
    seq: u64,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> Option<HerdrEvent> {
    use sheepcote_proto::methods::EventPayload;
    match &env.payload {
        EventPayload::StoreUpdated {
            namespace,
            key,
            version,
            ..
        }
        | EventPayload::StoreDeleted {
            namespace,
            key,
            version,
        } if namespace == HERDR_DOC_NAMESPACE => Some(HerdrEvent::Doc {
            seq,
            data: HerdrDocEventData {
                name: key.clone(),
                version: *version,
            },
        }),
        EventPayload::TerminalStatusChanged {
            terminal_id,
            status,
            turn,
            ..
        } => Some(HerdrEvent::Status {
            seq,
            terminal: public_herdr_address(terminal_id, addresses),
            data: HerdrStatusEventData {
                status: HerdrTerminalStatus {
                    state: terminal_status_str(*status).to_string(),
                },
                status_ms: env.timestamp_ms,
                turn: *turn,
            },
        }),
        EventPayload::TerminalForegroundChanged {
            terminal_id,
            foreground,
            ..
        } => Some(HerdrEvent::Foreground {
            seq,
            terminal: public_herdr_address(terminal_id, addresses),
            data: foreground.as_ref().map(|fg| HerdrTerminalForeground {
                pid: fg.pid,
                name: fg.name.clone(),
                argv: fg.argv.clone(),
                cwd: fg.cwd.clone(),
            }),
        }),
        EventPayload::TerminalExited {
            terminal_id,
            exit_code,
            signal,
            ..
        } => {
            let sig_num = parse_signal_num(signal.as_deref());
            let reason = if sig_num.is_some() {
                "killed"
            } else {
                "exited"
            };
            Some(HerdrEvent::Finished {
                seq,
                terminal: public_herdr_address(terminal_id, addresses),
                data: HerdrFinishedEventData {
                    exit_code: *exit_code,
                    finished_ms: env.timestamp_ms,
                    reason: reason.to_string(),
                    signal: sig_num,
                },
            })
        }
        EventPayload::ResyncRequired { .. } => Some(HerdrEvent::Missed {
            seq,
            data: HerdrMissedEventData {
                terminals: Vec::new(),
            },
        }),
        _ => None,
    }
}

/// Converts a `sheepcote` `EventEnvelope` into a `herdr-core` event payload JSON value (used by `events.poll`).
pub fn translate_event_payload(env: &EventEnvelope) -> Value {
    translate_event_payload_with_addresses(env, None)
}

fn translate_event_payload_with_addresses(
    env: &EventEnvelope,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> Value {
    if let Some(ev) = translate_event_to_herdr_with_addresses(env, env.seq, addresses) {
        return serde_json::to_value(ev).unwrap_or(Value::Null);
    }
    json!({
        "type": "event",
        "payload": env.payload,
        "epoch_id": env.epoch_id,
        "seq": env.seq,
        "timestamp_ms": env.timestamp_ms,
    })
}

/// Serializes a strongly-typed `HerdrEvent` into an upstream `herdr-core` event channel NDJSON line.
pub fn format_herdr_event_line(event: HerdrEvent) -> Option<Vec<u8>> {
    let notif = HerdrEventNotification::new(event);
    let mut bytes = serde_json::to_vec(&notif).ok()?;
    bytes.push(b'\n');
    Some(bytes)
}

/// Translates a `sheepcote` `EventEnvelope` into a `herdr-core` `Ch >= 1` event JSON line.
/// Returns `None` for non-herdr internal Cloud events (e.g. `AgentPresenceChanged`, `Inbox*`).
pub fn translate_event_to_herdr_line(env: &EventEnvelope, seq: u64) -> Option<Vec<u8>> {
    translate_event_to_herdr_line_with_addresses(env, seq, None)
}

fn translate_event_to_herdr_line_with_addresses(
    env: &EventEnvelope,
    seq: u64,
    addresses: Option<&HerdrTerminalAddressMap>,
) -> Option<Vec<u8>> {
    translate_event_to_herdr_with_addresses(env, seq, addresses).and_then(format_herdr_event_line)
}

// ============================================================================
// HerdrFramedTransport (SessionTransport)
// ============================================================================

enum WireOutCmd {
    Frame(Frame),
    Flush(oneshot::Sender<std::io::Result<()>>),
}

/// Full-duplex `SessionTransport` wrapping a post-`hello` client stream with `herdr-core`
/// Ch 0 protocol translation, `system.ping` local reply, `Ch >= 1` event-channel translation,
/// read-path `64 KiB` frame slicing, and Phase 2 `terminal.put_*` upload bridging.
pub struct HerdrFramedTransport<S> {
    inner: S,
    cfg: HerdrConfig,
    dispatcher: Option<Arc<dyn RpcDispatcher>>,
}

impl<S> HerdrFramedTransport<S> {
    pub fn new(inner: S, max_stream_chunk_len: usize) -> Self {
        let cfg = HerdrConfig {
            max_stream_chunk_len,
            ..HerdrConfig::default()
        };
        Self {
            inner,
            cfg,
            dispatcher: None,
        }
    }

    pub fn with_context(
        inner: S,
        cfg: HerdrConfig,
        dispatcher: Option<Arc<dyn RpcDispatcher>>,
    ) -> Self {
        Self {
            inner,
            cfg,
            dispatcher,
        }
    }
}

impl<S> SessionTransport for HerdrFramedTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        TransportKind::LocalIpc
    }

    fn initial_features(&self) -> Vec<FeatureFlag> {
        vec![
            FeatureFlag::FramedBinary,
            FeatureFlag::AutomaticInput,
            FeatureFlag::ResizeNotifications,
        ]
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (read_half, write_half) = tokio::io::split(self.inner);
        let (synthetic_rx_tx, synthetic_rx_rx) = mpsc::unbounded_channel::<Frame>();
        let (wire_out_tx, mut wire_out_rx) = mpsc::unbounded_channel::<WireOutCmd>();
        let state = Arc::new(Mutex::new(HerdrConnectionState::with_terminal_addresses(
            self.cfg.terminal_addresses.clone(),
        )));

        // Dedicated socket writer pump so both HerdrFrameWriter (Cloud -> client) and
        // HerdrFrameReader (direct local replies like `not_supported` / `put_chunk` ack)
        // can write & flush to the client immediately without deadlocking on CloudRuntime.
        tokio::spawn(async move {
            let mut sink = FramedWrite::new(write_half, herdr_wire_codec());
            while let Some(cmd) = wire_out_rx.recv().await {
                match cmd {
                    WireOutCmd::Frame(frame) => {
                        if sink.send(frame).await.is_err() {
                            break;
                        }
                    }
                    WireOutCmd::Flush(ack) => {
                        let res = sink.flush().await.map_err(|e| {
                            std::io::Error::new(std::io::ErrorKind::BrokenPipe, e.to_string())
                        });
                        let failed = res.is_err();
                        let _ = ack.send(res);
                        if failed {
                            break;
                        }
                    }
                }
            }
        });

        let reader = HerdrFrameReader {
            framed: FramedRead::new(read_half, herdr_wire_codec()),
            synthetic_rx: synthetic_rx_rx,
            wire_out_tx: wire_out_tx.clone(),
            state: Arc::clone(&state),
            local_queue: VecDeque::new(),
            max_stream_chunk_len: self.cfg.max_stream_chunk_len,
            default_shell: self.cfg.default_shell.clone(),
        };
        let writer = HerdrFrameWriter {
            wire_out_tx,
            synthetic_rx_tx,
            state,
            cfg: self.cfg,
            dispatcher: self.dispatcher,
        };

        (Box::new(reader), Box::new(writer))
    }
}

struct HerdrFrameReader<R> {
    framed: FramedRead<R, sheepcote_proto::frame::FrameCodec>,
    synthetic_rx: mpsc::UnboundedReceiver<Frame>,
    wire_out_tx: mpsc::UnboundedSender<WireOutCmd>,
    state: Arc<Mutex<HerdrConnectionState>>,
    local_queue: VecDeque<Frame>,
    max_stream_chunk_len: usize,
    default_shell: Option<Vec<String>>,
}

impl<R> HerdrFrameReader<R> {
    fn send_direct_client_json(&self, val: &Value) {
        if let Ok(bytes) = serde_json::to_vec(val) {
            let _ = self
                .wire_out_tx
                .send(WireOutCmd::Frame(Frame::data(0, bytes)));
        }
    }

    fn handle_inbound_ch0(&mut self, frame: Frame) {
        let parsed = match RpcMessage::parse_slice(&frame.payload) {
            Ok(m) => m,
            Err(_) => {
                // Forward malformed payload to CloudRuntime so standard JSON-RPC parse error is emitted
                self.local_queue.push_back(frame);
                return;
            }
        };

        match parsed {
            RpcMessage::Request(req) => {
                let addresses = self.state.lock().unwrap().terminal_addresses.clone();
                let translated = translate_request_with_shell_and_addresses(
                    req,
                    true,
                    self.default_shell.as_deref(),
                    &addresses,
                );
                match translated {
                    TranslatedRequest::Forward { req: fwd, kind } => {
                        self.state
                            .lock()
                            .unwrap()
                            .pending_rpcs
                            .insert(fwd.id.clone(), kind);
                        if let Ok(bytes) = RpcMessage::Request(fwd).to_vec() {
                            self.local_queue.push_back(Frame::data(0, bytes));
                        }
                    }
                    TranslatedRequest::LocalResponse(val) => {
                        self.send_direct_client_json(&val);
                    }
                    TranslatedRequest::UploadAction(action) => match action {
                        UploadAction::Chunk {
                            id,
                            client_id,
                            bytes,
                        } => {
                            let (ready_frames, total_received) = {
                                let mut st = self.state.lock().unwrap();
                                let Some(up) = st.uploads.get_mut(&client_id) else {
                                    drop(st);
                                    self.send_direct_client_json(&not_found_response(
                                        &id,
                                        format!("transfer `{client_id}` not found"),
                                    ));
                                    return;
                                };
                                up.push_chunk(&bytes, self.max_stream_chunk_len);
                                (up.drain_ready_frames(), up.total_bytes)
                            };
                            for f in ready_frames {
                                self.local_queue.push_back(f);
                            }
                            self.send_direct_client_json(&ok_envelope(
                                Some(id),
                                HerdrTerminalPutChunkResult {
                                    bytes: total_received,
                                    bytes_received: total_received,
                                    ok: true,
                                },
                            ));
                        }
                        UploadAction::Finish { id, client_id } => {
                            let finish_info = {
                                let mut st = self.state.lock().unwrap();
                                let Some(up) = st.uploads.get_mut(&client_id) else {
                                    drop(st);
                                    self.send_direct_client_json(&not_found_response(
                                        &id,
                                        format!("transfer `{client_id}` not found"),
                                    ));
                                    return;
                                };
                                let sha256 = up.current_sha256_hex();
                                let finish_params = FilesystemUploadFinishParams {
                                    machine: up.machine.clone(),
                                    upload_id: up.cloud_upload_id.clone(),
                                    sha256,
                                };
                                let finish_req = RpcRequest::new(
                                    id.clone(),
                                    "filesystem.upload_finish",
                                    serde_json::to_value(finish_params).unwrap_or(Value::Null),
                                );
                                let finish_bytes =
                                    RpcMessage::Request(finish_req).to_vec().unwrap_or_default();
                                let finish_frame = Frame::data(0, finish_bytes);
                                up.deferred_finish = Some(finish_frame);
                                let frames = up.drain_ready_frames();
                                st.pending_rpcs.insert(
                                    id,
                                    PendingRpcKind::TerminalPutFinish {
                                        client_id: client_id.clone(),
                                    },
                                );
                                frames
                            };
                            for f in finish_info {
                                self.local_queue.push_back(f);
                            }
                        }
                        UploadAction::Abort { id, client_id } => {
                            let (machine, cloud_upload_id) = {
                                let mut st = self.state.lock().unwrap();
                                let info = st
                                    .uploads
                                    .get_mut(&client_id)
                                    .map(|u| (u.machine.clone(), u.cloud_upload_id.clone()));
                                let Some((machine, cloud_id)) = info else {
                                    drop(st);
                                    self.send_direct_client_json(&not_found_response(
                                        &id,
                                        format!("transfer `{client_id}` not found"),
                                    ));
                                    return;
                                };
                                st.pending_rpcs.insert(
                                    id.clone(),
                                    PendingRpcKind::TerminalPutAbort {
                                        client_id: client_id.clone(),
                                    },
                                );
                                (machine, cloud_id)
                            };
                            let abort_params = FilesystemUploadAbortParams {
                                machine,
                                upload_id: cloud_upload_id,
                            };
                            let abort_req = RpcRequest::new(
                                id,
                                "filesystem.upload_abort",
                                serde_json::to_value(abort_params).unwrap_or(Value::Null),
                            );
                            if let Ok(bytes) = RpcMessage::Request(abort_req).to_vec() {
                                self.local_queue.push_back(Frame::data(0, bytes));
                            }
                        }
                    },
                }
            }
            RpcMessage::Notification(_) | RpcMessage::Response(_) => {
                self.local_queue.push_back(frame);
            }
        }
    }
}

#[async_trait]
impl<R: AsyncRead + Unpin + Send + 'static> FrameReader for HerdrFrameReader<R> {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        loop {
            if let Some(f) = self.local_queue.pop_front() {
                return Ok(Some(f));
            }
            if let Ok(syn) = self.synthetic_rx.try_recv() {
                return Ok(Some(syn));
            }

            tokio::select! {
                biased;
                Some(syn) = self.synthetic_rx.recv() => {
                    return Ok(Some(syn));
                }
                next = self.framed.next() => {
                    match next {
                        Some(Ok(frame)) => {
                            if frame.channel == 0 && frame.kind == FrameKind::Data {
                                self.handle_inbound_ch0(frame);
                            } else {
                                // Swallow client Credit frames on event_channels because HerdrFrameWriter
                                // returns exact original Cloud byte credit when translating event lines.
                                let is_event_ch = self
                                    .state
                                    .lock()
                                    .unwrap()
                                    .event_channels
                                    .contains(&frame.channel);
                                if is_event_ch {
                                    if frame.kind == FrameKind::Credit {
                                        continue;
                                    }
                                    if frame.kind == FrameKind::Close {
                                        self.state
                                            .lock()
                                            .unwrap()
                                            .event_channels
                                            .remove(&frame.channel);
                                    }
                                }
                                for chunk in split_inbound_frame(frame, self.max_stream_chunk_len) {
                                    self.local_queue.push_back(chunk);
                                }
                            }
                        }
                        Some(Err(e)) => return Err(e.into()),
                        None => return Ok(None),
                    }
                }
            }
        }
    }
}

struct HerdrFrameWriter {
    wire_out_tx: mpsc::UnboundedSender<WireOutCmd>,
    synthetic_rx_tx: mpsc::UnboundedSender<Frame>,
    state: Arc<Mutex<HerdrConnectionState>>,
    cfg: HerdrConfig,
    dispatcher: Option<Arc<dyn RpcDispatcher>>,
}

impl HerdrFrameWriter {
    fn send_wire(&self, frame: Frame) -> Result<()> {
        self.wire_out_tx
            .send(WireOutCmd::Frame(frame))
            .map_err(|_| anyhow::anyhow!("herdr wire writer closed"))
    }

    fn emit_herdr_event_to_channels<F>(&self, build_event: F) -> Result<()>
    where
        F: FnOnce(u64) -> HerdrEvent,
    {
        let (channels, seq) = {
            let mut st = self.state.lock().unwrap();
            if st.event_channels.is_empty() {
                return Ok(());
            }
            let seq = st.next_event_seq(None);
            let chs: Vec<u32> = st.event_channels.iter().copied().collect();
            (chs, seq)
        };
        if let Some(line_bytes) = format_herdr_event_line(build_event(seq)) {
            for ch in channels {
                self.send_wire(Frame::data(ch, line_bytes.clone()))?;
            }
        }
        Ok(())
    }

    async fn fetch_live_terminals(&self) -> Vec<HerdrTerminal> {
        let Some(ref disp) = self.dispatcher else {
            return Vec::new();
        };
        let mut ctx =
            CallContext::new(self.cfg.local_principal.clone(), TransportKind::LocalIpc, 0);
        ctx.is_framed = false;
        let req = RpcRequest::new(
            RpcId::String("_herdr_sub_list".into()),
            "terminal.list",
            json!({}),
        );
        let resp = disp.dispatch(&ctx, req).await;
        if resp.error.is_some() {
            return Vec::new();
        }
        let list: TerminalListResult = resp
            .result
            .and_then(|r| serde_json::from_value(r).ok())
            .unwrap_or(TerminalListResult { items: Vec::new() });
        let mut records = list.items;
        records.sort_by(|a, b| a.terminal_id.cmp(&b.terminal_id));
        let addresses = self.state.lock().unwrap().terminal_addresses.clone();
        let terminals: Vec<HerdrTerminal> = records
            .into_iter()
            .map(|rec| terminal_record_to_herdr_with_addresses(rec, Some(&addresses)))
            .collect();
        let mut st = self.state.lock().unwrap();
        for terminal in &terminals {
            st.cache_terminal(terminal);
        }
        terminals
    }

    async fn fetch_terminal_record(
        &self,
        machine: Option<&str>,
        terminal_id: &str,
    ) -> Option<HerdrTerminal> {
        let disp = self.dispatcher.as_ref()?;
        let mut ctx =
            CallContext::new(self.cfg.local_principal.clone(), TransportKind::LocalIpc, 0);
        ctx.is_framed = false;
        let params = TerminalGetParams {
            machine: machine.map(ToString::to_string),
            terminal_id: terminal_id.to_string(),
        };
        let req = RpcRequest::new(
            RpcId::String("_herdr_attach_get".into()),
            "terminal.get",
            serde_json::to_value(params).ok()?,
        );
        let resp = disp.dispatch(&ctx, req).await;
        if resp.error.is_some() {
            return None;
        }
        let addresses = self.state.lock().unwrap().terminal_addresses.clone();
        let t =
            to_herdr_terminal_with_addresses(resp.result.unwrap_or(Value::Null), Some(&addresses));
        self.state.lock().unwrap().cache_terminal(&t);
        Some(t)
    }
}

#[async_trait]
impl FrameWriter for HerdrFrameWriter {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        if frame.channel == 0 && frame.kind == FrameKind::Data {
            if let Ok(msg) = RpcMessage::parse_slice(&frame.payload) {
                match msg {
                    RpcMessage::Request(req) if req.method == "system.ping" => {
                        // Intercept Cloud 15s keepalive ping and reply locally so standard
                        // herdr-core clients are never evicted after 45s.
                        let reply = RpcResponse::ok(req.id, json!({ "ts_ms": now_unix_ms() }));
                        if let Ok(bytes) = RpcMessage::Response(reply).to_vec() {
                            let _ = self.synthetic_rx_tx.send(Frame::data(0, bytes));
                        }
                        return Ok(());
                    }
                    RpcMessage::Response(resp) => {
                        let Some(kind) = resp
                            .id
                            .as_ref()
                            .and_then(|id| self.state.lock().unwrap().pending_rpcs.remove(id))
                        else {
                            return self.send_wire(frame);
                        };
                        let is_ok = resp.error.is_none();

                        // Enrich async responses that need Cloud state (`events.subscribe`, `terminal.attach`)
                        match &kind {
                            PendingRpcKind::EventsSubscribe if is_ok => {
                                let terminals = self.fetch_live_terminals().await;
                                let mut rewritten = translate_response(
                                    resp,
                                    kind,
                                    Some(&self.state),
                                    &self.cfg.core_id,
                                    &self.cfg.core_name,
                                );
                                if let Some(res_obj) =
                                    rewritten.get_mut("result").and_then(Value::as_object_mut)
                                {
                                    res_obj.insert("terminals".to_string(), json!(terminals));
                                }
                                let bytes = serde_json::to_vec(&rewritten)?;
                                return self.send_wire(Frame::data(0, bytes));
                            }
                            PendingRpcKind::TerminalAttach {
                                machine,
                                terminal_id,
                                cols,
                                rows,
                                observe,
                            } if is_ok => {
                                let fetched = self
                                    .fetch_terminal_record(machine.as_deref(), terminal_id)
                                    .await;
                                let observe_flag = *observe;
                                let req_cols = *cols;
                                let req_rows = *rows;
                                let mut rewritten = translate_response(
                                    resp,
                                    kind,
                                    Some(&self.state),
                                    &self.cfg.core_id,
                                    &self.cfg.core_name,
                                );
                                if let Some(mut term) = fetched {
                                    if !observe_flag {
                                        if let Some(c) = req_cols {
                                            term.cols = c;
                                        }
                                        if let Some(r) = req_rows {
                                            term.rows = r;
                                        }
                                    }
                                    if let Some(res_obj) =
                                        rewritten.get_mut("result").and_then(Value::as_object_mut)
                                    {
                                        res_obj.insert("terminal".to_string(), json!(term));
                                    }
                                }
                                let bytes = serde_json::to_vec(&rewritten)?;
                                self.send_wire(Frame::data(0, bytes))?;
                                return Ok(());
                            }
                            _ => {}
                        }

                        let kind_for_events = kind.clone();
                        let rewritten = translate_response(
                            resp,
                            kind,
                            Some(&self.state),
                            &self.cfg.core_id,
                            &self.cfg.core_name,
                        );

                        // Emit corresponding herdr-core terminal lifecycle events on active event channels
                        if rewritten.get("error").is_none() {
                            if let Some(res) = rewritten.get("result") {
                                match kind_for_events {
                                    PendingRpcKind::TerminalRun => {
                                        if let Ok(term) =
                                            serde_json::from_value::<HerdrTerminal>(res.clone())
                                        {
                                            let addr = term.address.clone();
                                            let _ = self.emit_herdr_event_to_channels(|seq| {
                                                HerdrEvent::Created {
                                                    seq,
                                                    terminal: addr,
                                                    data: Box::new(term),
                                                }
                                            });
                                        }
                                    }
                                    PendingRpcKind::TerminalLabel => {
                                        if let Ok(term) =
                                            serde_json::from_value::<HerdrTerminal>(res.clone())
                                        {
                                            let addr = term.address;
                                            let labels = term.labels;
                                            let _ = self.emit_herdr_event_to_channels(|seq| {
                                                HerdrEvent::Labels {
                                                    seq,
                                                    terminal: addr,
                                                    data: HerdrLabelsEventData { labels },
                                                }
                                            });
                                        }
                                    }
                                    PendingRpcKind::TerminalKill { terminal_id } => {
                                        let addresses =
                                            self.state.lock().unwrap().terminal_addresses.clone();
                                        let _ = self.emit_herdr_event_to_channels(|seq| {
                                            HerdrEvent::Finished {
                                                seq,
                                                terminal: addresses
                                                    .public_address_for(&terminal_id),
                                                data: HerdrFinishedEventData {
                                                    exit_code: None,
                                                    finished_ms: now_unix_ms(),
                                                    reason: "killed".to_string(),
                                                    signal: Some(9),
                                                },
                                            }
                                        });
                                    }
                                    PendingRpcKind::TerminalRm { terminal_id } => {
                                        let addresses =
                                            self.state.lock().unwrap().terminal_addresses.clone();
                                        let _ = self.emit_herdr_event_to_channels(|seq| {
                                            HerdrEvent::Removed {
                                                seq,
                                                terminal: addresses
                                                    .public_address_for(&terminal_id),
                                                data: HerdrEmptyObject {},
                                            }
                                        });
                                    }
                                    _ => {}
                                }
                            }
                        }

                        let bytes = serde_json::to_vec(&rewritten)?;
                        return self.send_wire(Frame::data(0, bytes));
                    }
                    _ => {}
                }
            }
            return self.send_wire(frame);
        }

        // Translate Cloud `events.subscribe` channel frames (`Ch >= 1` EventEnvelope -> `Ch >= 1` HerdrEvent NDJSON line + Cloud Credit return)
        let is_event_ch = self
            .state
            .lock()
            .unwrap()
            .event_channels
            .contains(&frame.channel);
        if is_event_ch {
            match frame.kind {
                FrameKind::Data => {
                    let orig_len = frame.payload.len() as u32;
                    if let Ok(env) = serde_json::from_slice::<EventEnvelope>(&frame.payload) {
                        let seq = self.state.lock().unwrap().next_event_seq(Some(env.seq));
                        let line_bytes = if matches!(
                            &env.payload,
                            sheepcote_proto::methods::EventPayload::ResyncRequired { .. }
                        ) {
                            let terminals = self.fetch_live_terminals().await;
                            format_herdr_event_line(HerdrEvent::Missed {
                                seq,
                                data: HerdrMissedEventData { terminals },
                            })
                        } else {
                            let addresses = self.state.lock().unwrap().terminal_addresses.clone();
                            translate_event_to_herdr_line_with_addresses(
                                &env,
                                seq,
                                Some(&addresses),
                            )
                        };
                        if let Some(line_bytes) = line_bytes {
                            self.send_wire(Frame::data(frame.channel, line_bytes))?;
                        }
                    }
                    if orig_len > 0 {
                        let _ = self
                            .synthetic_rx_tx
                            .send(Frame::credit(frame.channel, orig_len));
                    }
                }
                FrameKind::Close => {
                    self.state
                        .lock()
                        .unwrap()
                        .event_channels
                        .remove(&frame.channel);
                    self.send_wire(frame)?;
                }
                _ => {}
            }
            return Ok(());
        }

        // Intercept Cloud `Credit` / `Close` frames on internal `terminal.put_*` upload channels
        let is_upload_ch = self
            .state
            .lock()
            .unwrap()
            .uploads
            .is_upload_channel(frame.channel);
        if is_upload_ch {
            if frame.kind == FrameKind::Credit {
                if let Ok(delta) = frame.parse_credit() {
                    let unblocked = self
                        .state
                        .lock()
                        .unwrap()
                        .uploads
                        .on_credit(frame.channel, delta);
                    for f in unblocked {
                        let _ = self.synthetic_rx_tx.send(f);
                    }
                }
            }
            return Ok(());
        }

        // All other Ch >= 1 frames (e.g. terminal.attach PTY streams) pass through zero-copy.
        self.send_wire(frame)
    }

    async fn flush(&mut self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.wire_out_tx
            .send(WireOutCmd::Flush(tx))
            .map_err(|_| anyhow::anyhow!("herdr wire writer closed"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("herdr wire writer task exited"))??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_proto::rpc::RpcError;

    const TEST_CORE_ID: &str = "0123456789abcdef0123456789abcdef";
    const TEST_CORE_NAME: &str = "test-host";

    #[test]
    fn splits_machine_slash_target_and_maps_on_alias() {
        let req = RpcRequest::new(
            RpcId::Number(1),
            "terminal.send",
            json!({ "target": "box/t7", "input": "echo hi\n", "force": true }),
        );
        let TranslatedRequest::Forward { req: fwd, .. } = translate_request(req, true) else {
            panic!("expected Forward");
        };
        assert_eq!(fwd.method, "terminal.send");
        assert_eq!(fwd.params["machine"], "box");
        assert_eq!(fwd.params["terminal_id"], "t7");
        assert_eq!(fwd.params["text"], "echo hi\n");
        assert_eq!(fwd.params["conflict_mode"], "force");
    }

    #[test]
    fn hello_and_status_translate_to_pure_native_methods_and_emit_herdr_shape() {
        let hello = RpcRequest::new(
            RpcId::Number(1),
            "hello",
            json!({ "generation": 1, "framed": true }),
        );
        let TranslatedRequest::Forward { req: fwd_h, kind } = translate_request(hello, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(fwd_h.method, "system.hello");
        assert_eq!(fwd_h.params["features"], json!(["framed_binary"]));
        assert!(fwd_h.params.get("framed").is_none());

        let cloud_resp = RpcResponse::ok(
            RpcId::Number(1),
            json!({
                "server_version": "0.1.0",
                "protocol_generation": 1,
                "features": ["framed_binary"],
                "epoch_id": "ep_test"
            }),
        );
        let out = translate_response(cloud_resp, kind, None, TEST_CORE_ID, TEST_CORE_NAME);
        assert_eq!(out["result"]["generation"], 1);
        assert_eq!(out["result"]["version"], "0.1.0");
        assert_eq!(out["result"]["framed"], true);
        assert_eq!(out["result"]["core"]["id"], TEST_CORE_ID);
        assert_eq!(out["result"]["core"]["name"], TEST_CORE_NAME);
        assert_eq!(out["result"]["methods"].as_array().unwrap().len(), 31);
        assert!(out["result"]["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("framed")));

        let status_req = RpcRequest::new(RpcId::Number(2), "server.status", json!({}));
        let TranslatedRequest::Forward { req: fwd_st, .. } = translate_request(status_req, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(fwd_st.method, "system.status");

        let status_resp = RpcResponse::ok(
            RpcId::Number(2),
            json!({
                "role": "standalone",
                "uptime_s": 12,
                "active_sessions": 1,
                "active_tunnels": 1,
                "active_terminals": 2
            }),
        );
        let st_out = translate_response(
            status_resp,
            PendingRpcKind::ServerStatus,
            None,
            TEST_CORE_ID,
            TEST_CORE_NAME,
        );
        assert_eq!(st_out["result"]["core"]["id"], TEST_CORE_ID);
        assert_eq!(st_out["result"]["uptime_ms"], 12_000);
        assert_eq!(st_out["result"]["live"], 2);
        assert_eq!(st_out["result"]["finished"], 0);
        assert!(st_out["result"]["holders"].is_array());
    }

    #[test]
    fn doc_get_not_found_maps_to_null_version_zero_and_doc_set_null_preserves_version() {
        let get_req = RpcRequest::new(RpcId::Number(2), "doc.get", json!({ "name": "layout" }));
        let TranslatedRequest::Forward { req: fwd, kind } = translate_request(get_req, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(fwd.method, "store.get");
        assert_eq!(fwd.params["namespace"], HERDR_DOC_NAMESPACE);
        assert_eq!(fwd.params["key"], "layout");

        let nf_resp = RpcResponse::err(
            Some(RpcId::Number(2)),
            RpcError::from_kind(ErrorKind::NotFound, "missing"),
        );
        let translated = translate_response(nf_resp, kind, None, TEST_CORE_ID, TEST_CORE_NAME);
        assert!(translated.get("error").is_none());
        assert_eq!(translated["result"]["value"], Value::Null);
        assert_eq!(translated["result"]["version"], 0);

        // doc.set with value = null writes JSON "null" to store.put (preserving monotonic version)
        let set_null = RpcRequest::new(
            RpcId::Number(3),
            "doc.set",
            json!({ "name": "layout", "value": null, "version": 4 }),
        );
        let TranslatedRequest::Forward { req: fwd_set, .. } = translate_request(set_null, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(fwd_set.method, "store.put");
        assert_eq!(fwd_set.params["namespace"], HERDR_DOC_NAMESPACE);
        assert_eq!(fwd_set.params["content_utf8"], "null");
        assert_eq!(fwd_set.params["expected_version"], 4);
    }

    #[test]
    fn hello_strips_exec_stderr_frame_and_rejects_template_and_unknown_native_methods() {
        let hello = RpcRequest::new(
            RpcId::Number(1),
            "hello",
            json!({ "framed": true, "features": ["automatic_input", "exec_stderr_frame"] }),
        );
        let TranslatedRequest::Forward { req: fwd, kind } = translate_request(hello, false) else {
            panic!("expected Forward");
        };
        assert_eq!(fwd.method, "system.hello");
        assert_eq!(kind, PendingRpcKind::Hello { framed: true });
        assert_eq!(
            fwd.params["features"],
            json!(["automatic_input", "framed_binary"])
        );

        let tmpl = RpcRequest::new(RpcId::Number(2), "template.list", json!({}));
        let TranslatedRequest::LocalResponse(val) = translate_request(tmpl, true) else {
            panic!("expected LocalResponse");
        };
        assert_eq!(val["error"]["data"]["kind"], "not_supported");

        let tmpls = RpcRequest::new(RpcId::Number(3), "templates.list", json!({}));
        let TranslatedRequest::LocalResponse(val2) = translate_request(tmpls, true) else {
            panic!("expected LocalResponse");
        };
        assert_eq!(val2["result"]["templates"], json!([]));

        // Strict boundary: native-only methods like `agent.list` / `inbox.send` must NOT passthrough
        let native_only = RpcRequest::new(RpcId::Number(4), "agent.list", json!({}));
        let TranslatedRequest::LocalResponse(err_val) = translate_request(native_only, true) else {
            panic!("expected LocalResponse for undeclared native method");
        };
        assert_eq!(err_val["error"]["code"], -32601);
        assert_eq!(err_val["error"]["data"]["kind"], "not_supported");
    }

    #[test]
    fn exec_and_machine_exec_match_expected_wire_shapes() {
        let b64_out = base64::engine::general_purpose::STANDARD.encode(b"hello\n");
        let b64_err = base64::engine::general_purpose::STANDARD.encode(b"warn\n");
        let resp = RpcResponse::ok(
            RpcId::Number(5),
            json!({
                "exit_code": 0,
                "stdout_b64": b64_out,
                "stderr_b64": b64_err,
                "truncated": false
            }),
        );
        let out = translate_response(
            resp.clone(),
            PendingRpcKind::Exec,
            None,
            TEST_CORE_ID,
            TEST_CORE_NAME,
        );
        assert_eq!(out["result"]["exit_code"], 0);
        assert_eq!(out["result"]["stdout"], "hello\n");
        assert_eq!(out["result"]["stderr"], "warn\n");

        let mexec = translate_response(
            resp,
            PendingRpcKind::MachineExec {
                started_at_ms: now_unix_ms(),
            },
            None,
            TEST_CORE_ID,
            TEST_CORE_NAME,
        );
        assert_eq!(mexec["result"]["code"], 0);
        assert_eq!(mexec["result"]["stdout"], b64_out);
        assert_eq!(mexec["result"]["stderr"], b64_err);
        assert_eq!(mexec["result"]["timed_out"], false);
        assert!(mexec["result"]["ms"].as_u64().is_some());
    }

    #[tokio::test]
    async fn framed_transport_replies_to_system_ping_locally_without_forwarding_to_client() {
        let (mut client_end, server_end) = tokio::io::duplex(64 * 1024);
        let transport = Box::new(HerdrFramedTransport::new(server_end, 64 * 1024));
        let (mut reader, mut writer) = transport.into_split();

        let ping_req = RpcRequest::new(RpcId::String("f1".into()), "system.ping", json!({}));
        let ping_frame = Frame::data(0, RpcMessage::Request(ping_req).to_vec().unwrap());
        writer.write_frame(ping_frame).await.unwrap();
        writer.flush().await.unwrap();

        // Reader must immediately yield the synthetic ping reply back to CloudRuntime
        let reply_frame =
            tokio::time::timeout(std::time::Duration::from_secs(1), reader.next_frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        assert_eq!(reply_frame.channel, 0);
        let RpcMessage::Response(resp) = RpcMessage::parse_slice(&reply_frame.payload).unwrap()
        else {
            panic!("expected ping RpcResponse");
        };
        assert_eq!(resp.id, Some(RpcId::String("f1".into())));
        assert!(resp.error.is_none());
        assert!(resp.result.unwrap().get("ts_ms").is_some());

        // Client socket must NOT have received the system.ping frame
        let mut peek = [0u8; 32];
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            tokio::io::AsyncReadExt::read(&mut client_end, &mut peek),
        )
        .await
        .is_err();
        assert!(
            timed_out,
            "client stream must not receive Cloud system.ping"
        );
    }
}
