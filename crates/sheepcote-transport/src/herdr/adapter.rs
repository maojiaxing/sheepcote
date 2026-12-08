//! `herdr-core` JSON-RPC wire protocol adapter & `HerdrFramedTransport`.
//!
//! Holds no persistent business state; maintains only connection-scoped translation state:
//! - `pending_rpcs`: correlates Hub `RpcResponse` (`id`) back to original `herdr-core` method
//! - `event_channels`: bridges Hub `Ch >= 1` `EventEnvelope` streams to `herdr-core` `Ch >= 1` JSON lines + `Credit` accounting
//! - `known_terminals`: caches connection-seen `herdr-core` `Terminal` snapshots for `kill`/`attach`
//! - `uploads`: Phase 2 `terminal.put_*` -> `filesystem.upload_*` (`TerminalStaging`) bridge

use crate::herdr::codec::{herdr_wire_codec, split_inbound_frame};
use crate::herdr::errors::{
    error_response_value, invalid_params_response, invalid_state_response, not_found_response,
    not_supported_response,
};
use crate::herdr::upload::HerdrUploadRegistry;
use crate::herdr::{resolve_default_shell, HerdrConfig, HERDR_DOC_NAMESPACE};
use anyhow::Result;
use async_trait::async_trait;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use sheepcote_core::ports::{
    CallContext, FrameReader, FrameWriter, RpcDispatcher, SessionTransport, TransportKind,
};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::methods::{
    EventEnvelope, EventPayload, EventScope, FeatureFlag, StoreEventFilter,
};
use sheepcote_proto::rpc::{
    ErrorKind, RpcId, RpcMessage, RpcRequest, RpcResponse, JSONRPC_VERSION,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Feature flags advertised in `herdr-core` Generation 1 `hello` responses.
pub const HERDR_FEATURES: &[&str] = &[
    "framed",
    "attach",
    "events",
    "status",
    "shell",
    "resize_notifications",
    "automatic_input",
    "put_chunks",
];

/// Method names advertised in `herdr-core` Generation 1 `hello` responses.
pub const HERDR_METHODS: &[&str] = &[
    "hello",
    "server.status",
    "terminal.run",
    "templates.list",
    "terminal.list",
    "terminal.get",
    "terminal.kill",
    "terminal.rm",
    "terminal.keep",
    "terminal.label",
    "terminal.read",
    "terminal.attach",
    "terminal.send",
    "terminal.wait",
    "terminal.keys",
    "terminal.interrupt",
    "terminal.put_begin",
    "terminal.put_chunk",
    "terminal.put_finish",
    "terminal.put_abort",
    "machine.exec",
    "file.read",
    "file.write",
    "file.edit",
    "doc.get",
    "doc.set",
    "events.subscribe",
    "machine.add",
    "machine.list",
    "machine.remove",
    "rpc.discover",
];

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
    MachineExec {
        started_at_ms: u64,
    },
    Exec,
    MachineList,
    DocGet,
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
    Passthrough,
}

/// Outcome of translating an inbound `herdr-core` JSON-RPC request.
pub enum TranslatedRequest {
    /// Forward the translated `RpcRequest` to `HubRuntime` and rewrite the response using `kind`.
    Forward {
        req: RpcRequest,
        kind: PendingRpcKind,
    },
    /// Reply directly to the client without hitting `HubRuntime` (e.g. `template.*`, `templates.list`, `rpc.discover`).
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
    pub known_terminals: HashMap<String, Value>,
    pub uploads: HerdrUploadRegistry,
}

impl HerdrConnectionState {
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

    pub fn cache_terminal(&mut self, term: &Value) {
        if let Some(addr) = term
            .get("address")
            .or_else(|| term.get("terminal_id"))
            .and_then(Value::as_str)
        {
            self.known_terminals.insert(addr.to_string(), term.clone());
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

fn normalize_cwd_param(obj: &mut Map<String, Value>) {
    match obj.get("cwd") {
        Some(Value::Null) => {
            obj.remove("cwd");
        }
        Some(Value::String(s)) if s.trim().is_empty() => {
            obj.remove("cwd");
        }
        Some(Value::String(s)) => {
            let expanded = expand_tilde(s);
            obj.insert("cwd".to_string(), Value::String(expanded));
        }
        _ => {}
    }
}

fn resolve_file_path_with_cwd(obj: &mut Map<String, Value>) -> Option<String> {
    let cwd = obj
        .remove("cwd")
        .and_then(|v| v.as_str().map(expand_tilde))
        .filter(|s| !s.trim().is_empty());
    let raw_path = obj.get("path").and_then(Value::as_str).map(expand_tilde)?;
    let resolved = if Path::new(&raw_path).is_absolute() {
        raw_path
    } else if let Some(base) = cwd {
        Path::new(&base)
            .join(&raw_path)
            .to_string_lossy()
            .into_owned()
    } else {
        Path::new(&default_cwd_string())
            .join(&raw_path)
            .to_string_lossy()
            .into_owned()
    };
    obj.insert("path".to_string(), Value::String(resolved.clone()));
    Some(resolved)
}

/// Splits `<machine>/<target>` composite identifiers and maps `on` -> `machine`,
/// `terminal` / `target` / `id` -> `terminal_id`.
pub fn normalize_machine_and_terminal_target(obj: &mut Map<String, Value>) {
    // Normalize `on` -> `machine`
    if !obj.contains_key("machine") {
        if let Some(on_val) = obj.remove("on") {
            if let Some(s) = on_val.as_str().filter(|s| !s.is_empty()) {
                obj.insert("machine".to_string(), Value::String(s.to_string()));
            }
        }
    } else {
        obj.remove("on");
    }

    // Extract terminal target from `terminal_id`, `terminal`, `target`, or `id`
    let raw_tid = obj
        .get("terminal_id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            obj.remove("terminal")
                .and_then(|v| v.as_str().map(ToString::to_string))
        })
        .or_else(|| {
            obj.remove("target")
                .and_then(|v| v.as_str().map(ToString::to_string))
        })
        .or_else(|| {
            obj.remove("id")
                .and_then(|v| v.as_str().map(ToString::to_string))
        });

    if let Some(tid) = raw_tid {
        if let Some((machine, rest)) = tid.split_once('/') {
            if !machine.is_empty() && !rest.is_empty() {
                if !obj.contains_key("machine") {
                    obj.insert("machine".to_string(), Value::String(machine.to_string()));
                }
                obj.insert("terminal_id".to_string(), Value::String(rest.to_string()));
                return;
            }
        }
        obj.insert("terminal_id".to_string(), Value::String(tid));
    }
}

fn normalize_machine_only(obj: &mut Map<String, Value>) {
    if !obj.contains_key("machine") {
        if let Some(on_val) = obj.remove("on") {
            if let Some(s) = on_val.as_str().filter(|s| !s.is_empty()) {
                obj.insert("machine".to_string(), Value::String(s.to_string()));
            }
        }
    } else {
        obj.remove("on");
    }
}

fn extract_argv(
    obj: &mut Map<String, Value>,
    default_shell: bool,
    configured_default_shell: Option<&[String]>,
) -> Result<Vec<String>, String> {
    let line = obj
        .remove("line")
        .and_then(|v| v.as_str().map(ToString::to_string))
        .filter(|s| !s.trim().is_empty());

    let raw = obj
        .remove("argv")
        .or_else(|| obj.remove("cmd"))
        .or_else(|| obj.remove("command"));

    match raw {
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| "argv/cmd array entries must be strings".to_string())?;
                out.push(s.to_string());
            }
            if out.is_empty() {
                if let Some(l) = line {
                    return Ok(vec!["sh".to_string(), "-c".to_string(), l]);
                }
                if default_shell {
                    return Ok(resolve_default_shell(configured_default_shell));
                }
                return Err("argv/cmd/line must not be empty".to_string());
            }
            Ok(out)
        }
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                if let Some(l) = line {
                    return Ok(vec!["sh".to_string(), "-c".to_string(), l]);
                }
                if default_shell {
                    return Ok(resolve_default_shell(configured_default_shell));
                }
                return Err("cmd must not be empty".to_string());
            }
            Ok(vec!["sh".to_string(), "-c".to_string(), s])
        }
        None | Some(Value::Null) => {
            if let Some(l) = line {
                return Ok(vec!["sh".to_string(), "-c".to_string(), l]);
            }
            if default_shell {
                return Ok(resolve_default_shell(configured_default_shell));
            }
            Err("missing required `argv`, `line`, or `cmd` parameter".to_string())
        }
        Some(_) => Err("`argv`/`cmd` must be a string or array of strings".to_string()),
    }
}

fn extract_doc_name(obj: &Map<String, Value>) -> Option<String> {
    obj.get("name")
        .or_else(|| obj.get("key"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn build_store_filter_from_docs(obj: &Map<String, Value>) -> Option<StoreEventFilter> {
    let docs_val = obj.get("docs")?;
    let arr = docs_val.as_array()?;
    let prefixes: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str().map(ToString::to_string))
        .filter(|s| !s.is_empty())
        .collect();
    Some(StoreEventFilter {
        namespace: HERDR_DOC_NAMESPACE.to_string(),
        key_prefixes: prefixes,
    })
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

/// Converts a `sheepcote` `TerminalRecord` JSON value into an upstream `herdr-core` `Terminal` object.
pub fn to_herdr_terminal(val: Value) -> Value {
    let obj = val.as_object();
    let tid = obj
        .and_then(|o| o.get("terminal_id").or_else(|| o.get("address")))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let argv = obj
        .and_then(|o| o.get("argv"))
        .cloned()
        .unwrap_or_else(|| json!([]));
    let cwd = obj
        .and_then(|o| o.get("cwd"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(default_cwd_string);
    let cols = obj
        .and_then(|o| o.get("cols"))
        .and_then(Value::as_u64)
        .unwrap_or(120);
    let rows = obj
        .and_then(|o| o.get("rows"))
        .and_then(Value::as_u64)
        .unwrap_or(40);
    let turn = obj
        .and_then(|o| o.get("turn"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let pid = obj
        .and_then(|o| o.get("pid"))
        .cloned()
        .unwrap_or(Value::Null);
    let labels = obj
        .and_then(|o| o.get("labels"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let created_ms = obj
        .and_then(|o| o.get("created_at_ms").or_else(|| o.get("created_ms")))
        .and_then(Value::as_u64)
        .unwrap_or_else(now_unix_ms);

    let raw_status = obj.and_then(|o| o.get("status"));
    let (status_obj, reported) = match raw_status {
        Some(Value::Object(m)) => (Value::Object(m.clone()), true),
        Some(Value::String(s)) if s != "idle" || turn > 0 => (json!({ "state": s }), true),
        _ => (Value::Null, false),
    };

    let state = obj
        .and_then(|o| o.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("live");

    let foreground = obj
        .and_then(|o| o.get("foreground"))
        .filter(|v| !v.is_null())
        .cloned();

    let mut out = json!({
        "address": tid,
        "terminal_id": tid,
        "id": tid,
        "name": Value::Null,
        "argv": argv,
        "cwd": cwd,
        "cols": cols,
        "rows": rows,
        "state": state,
        "screen": "exact",
        "created_ms": created_ms,
        "finished_ms": Value::Null,
        "exit_code": Value::Null,
        "signal": Value::Null,
        "reason": Value::Null,
        "pid": pid,
        "labels": labels,
        "status": status_obj,
        "status_ms": Value::Null,
        "reported": reported,
        "turn": turn,
        "records": {},
        "title": "",
        "identity": "ghostty",
        "keep": false,
        "rm": false,
        "notify": false,
        "die_with_parent": false,
        "parent": Value::Null,
        "template": Value::Null,
    });
    if let (Some(fg), Some(map)) = (foreground, out.as_object_mut()) {
        map.insert("foreground".to_string(), fg);
    }
    out
}

fn minimal_finished_terminal(tid: &str, reason: &str, signal: Option<i32>) -> Value {
    json!({
        "address": tid,
        "terminal_id": tid,
        "id": tid,
        "name": Value::Null,
        "argv": [],
        "cwd": default_cwd_string(),
        "cols": 120,
        "rows": 40,
        "state": "finished",
        "screen": "exact",
        "created_ms": now_unix_ms(),
        "finished_ms": now_unix_ms(),
        "exit_code": Value::Null,
        "signal": signal,
        "reason": reason,
        "pid": Value::Null,
        "labels": {},
        "status": Value::Null,
        "status_ms": Value::Null,
        "reported": false,
        "turn": 0,
        "records": {},
        "title": "",
        "identity": "ghostty",
        "keep": false,
        "rm": false,
        "notify": false,
        "die_with_parent": false,
        "parent": Value::Null,
        "template": Value::Null,
        "ok": true,
    })
}

/// Translates an inbound `herdr-core` JSON-RPC request into a `sheepcote` `RpcRequest`
/// (or a local response / upload action).
pub fn translate_request(req: RpcRequest, is_framed: bool) -> TranslatedRequest {
    translate_request_with_shell(req, is_framed, None)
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
        return TranslatedRequest::LocalResponse(json!({
            "jsonrpc": JSONRPC_VERSION,
            "id": id,
            "result": { "templates": [] },
        }));
    }

    // Unsupported singular `template.*` namespaces
    if method.starts_with("template.") {
        return TranslatedRequest::LocalResponse(not_supported_response(&id, method));
    }

    let mut params_obj = match req.params {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        other => {
            return TranslatedRequest::LocalResponse(invalid_params_response(
                &id,
                format!("params must be a JSON object, got {other}"),
            ));
        }
    };

    match method {
        // ---- Handshake & status ----
        "hello" | "system.hello" => {
            let framed = params_obj
                .get("framed")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || params_obj
                    .get("features")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("framed_binary")));
            // Strip ExecStderrFrame so Hub never emits FrameKind::Stderr (kind = 7) to herdr clients.
            if let Some(features) = params_obj.get_mut("features").and_then(Value::as_array_mut) {
                features.retain(|v| v.as_str() != Some("exec_stderr_frame"));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "system.hello", Value::Object(params_obj)),
                kind: PendingRpcKind::Hello { framed },
            }
        }
        "server.status" | "system.status" => TranslatedRequest::Forward {
            req: RpcRequest::new(id, "server.status", Value::Object(params_obj)),
            kind: PendingRpcKind::ServerStatus,
        },
        "rpc.discover" => TranslatedRequest::LocalResponse(json!({
            "jsonrpc": JSONRPC_VERSION,
            "id": id,
            "result": herdr_openrpc_document(),
        })),

        // ---- Terminals ----
        "terminal.run" => {
            normalize_machine_only(&mut params_obj);
            normalize_cwd_param(&mut params_obj);
            // Upstream `terminal.run` passes `size: { cols, rows }`
            if let Some(size_obj) = params_obj
                .remove("size")
                .and_then(|v| v.as_object().cloned())
            {
                if !params_obj.contains_key("cols") {
                    if let Some(c) = size_obj.get("cols") {
                        params_obj.insert("cols".to_string(), c.clone());
                    }
                }
                if !params_obj.contains_key("rows") {
                    if let Some(r) = size_obj.get("rows") {
                        params_obj.insert("rows".to_string(), r.clone());
                    }
                }
            }
            match extract_argv(&mut params_obj, true, default_shell) {
                Ok(argv) => {
                    params_obj.insert("argv".to_string(), json!(argv));
                    TranslatedRequest::Forward {
                        req: RpcRequest::new(id, "terminal.run", Value::Object(params_obj)),
                        kind: PendingRpcKind::TerminalRun,
                    }
                }
                Err(msg) => TranslatedRequest::LocalResponse(invalid_params_response(&id, msg)),
            }
        }
        "terminal.list" => {
            normalize_machine_only(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.list", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalList,
            }
        }
        "terminal.get" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.get", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalRecord,
            }
        }
        "terminal.label" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.label", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalLabel,
            }
        }
        "terminal.keep" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            let keep = params_obj
                .remove("keep")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.get", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalKeep { keep },
            }
        }
        "terminal.read" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            if !params_obj.contains_key("last_lines") {
                // In herdr-core, `lines: 0` means screen only (do NOT map 0 -> last_lines: 0!)
                if let Some(lines_val) = params_obj.remove("lines") {
                    if let Some(n) = lines_val.as_u64().filter(|&n| n > 0) {
                        params_obj.insert("last_lines".to_string(), json!(n));
                    }
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.read", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalRead,
            }
        }
        "terminal.send" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            if !params_obj.contains_key("text") {
                if let Some(v) = params_obj
                    .remove("input")
                    .or_else(|| params_obj.remove("data"))
                {
                    params_obj.insert("text".to_string(), v);
                }
            }
            // Upstream `terminal.send` submits `text` with Enter (`\r`)
            if let Some(text) = params_obj.get("text").and_then(Value::as_str) {
                if !text.ends_with('\r') && !text.ends_with('\n') {
                    params_obj.insert("text".to_string(), Value::String(format!("{text}\r")));
                }
            }
            if !params_obj.contains_key("conflict_mode")
                && params_obj
                    .remove("force")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            {
                params_obj.insert("conflict_mode".to_string(), json!("force"));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.send", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalSend,
            }
        }
        "terminal.keys" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            if let Some(keys) = params_obj.get_mut("keys").and_then(Value::as_array_mut) {
                for k in keys.iter_mut() {
                    if let Some(s) = k.as_str() {
                        *k = Value::String(normalize_key_name(s));
                    }
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.keys", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalKeys,
            }
        }
        "terminal.interrupt" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.interrupt", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalInterrupt,
            }
        }
        "terminal.kill" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            let tid = params_obj
                .get("terminal_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.kill", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalKill { terminal_id: tid },
            }
        }
        "terminal.rm" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            let tid = params_obj
                .get("terminal_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.kill", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalRm { terminal_id: tid },
            }
        }
        "terminal.wait" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            let tid = params_obj
                .get("terminal_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if !params_obj.contains_key("timeout_ms") {
                if let Some(sec_f) = params_obj.remove("timeout").and_then(|v| v.as_f64()) {
                    let ms = (sec_f.max(0.0) * 1000.0) as u64;
                    params_obj.insert("timeout_ms".to_string(), json!(ms));
                } else if let Some(sec) = params_obj.remove("timeout_s").and_then(|v| v.as_u64()) {
                    params_obj.insert("timeout_ms".to_string(), json!(sec.saturating_mul(1000)));
                } else {
                    params_obj.insert("timeout_ms".to_string(), json!(30_000));
                }
            }
            if !params_obj.contains_key("until") {
                if let Some(out) = params_obj
                    .remove("output")
                    .and_then(|v| v.as_str().map(ToString::to_string))
                    .filter(|s| !s.is_empty())
                {
                    params_obj.insert(
                        "until".to_string(),
                        json!({ "kind": "output_contains", "value": out }),
                    );
                } else {
                    params_obj.insert(
                        "until".to_string(),
                        json!({ "kind": "status_in", "value": ["idle", "done", "blocked", "error"] }),
                    );
                }
            } else if let Some(until_str) = params_obj.get("until").and_then(Value::as_str) {
                let normalized = match until_str {
                    "exited" => Some(json!({ "kind": "exited" })),
                    "idle" | "working" | "done" | "blocked" | "error" => Some(json!({
                        "kind": "status_in",
                        "value": [until_str]
                    })),
                    _ => None,
                };
                if let Some(v) = normalized {
                    params_obj.insert("until".to_string(), v);
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.wait", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalWait { terminal_id: tid },
            }
        }
        "terminal.report_status" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, method, Value::Object(params_obj)),
                kind: PendingRpcKind::Passthrough,
            }
        }
        "terminal.attach" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.attach requires framed mode",
                    "send hello with {\"framed\": true} before calling terminal.attach",
                ));
            }
            normalize_machine_and_terminal_target(&mut params_obj);
            let observe = params_obj
                .remove("observe")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if observe && !params_obj.contains_key("readonly") {
                params_obj.insert("readonly".to_string(), json!(true));
            }
            let cols = params_obj
                .get("cols")
                .and_then(Value::as_u64)
                .and_then(|v| u16::try_from(v).ok());
            let rows = params_obj
                .get("rows")
                .and_then(Value::as_u64)
                .and_then(|v| u16::try_from(v).ok());
            let machine = params_obj
                .get("machine")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let terminal_id = params_obj
                .get("terminal_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.attach", Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalAttach {
                    machine,
                    terminal_id,
                    cols,
                    rows,
                    observe,
                },
            }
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
            normalize_machine_and_terminal_target(&mut params_obj);
            let Some(terminal_id) = params_obj
                .get("terminal_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_begin requires `terminal` or `terminal_id`",
                ));
            };
            let Some(raw_filename) = params_obj
                .get("filename")
                .or_else(|| params_obj.get("name"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_begin requires `filename` or `name`",
                ));
            };
            // Upstream `hc put` may pass a full client path as `name`; extract basename for staging.
            let filename = Path::new(raw_filename)
                .file_name()
                .and_then(|n| n.to_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(raw_filename)
                .to_string();
            let machine = params_obj
                .get("machine")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let client_transfer = params_obj
                .get("transfer")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let expected_size = params_obj
                .get("expected_size_bytes")
                .or_else(|| params_obj.get("bytes"))
                .or_else(|| params_obj.get("size"))
                .and_then(Value::as_u64);

            let mut out = Map::new();
            if let Some(ref m) = machine {
                out.insert("machine".to_string(), json!(m));
            }
            out.insert(
                "target".to_string(),
                json!({
                    "kind": "terminal_staging",
                    "terminal_id": terminal_id,
                    "filename": filename,
                }),
            );
            if let Some(sz) = expected_size {
                out.insert("expected_size_bytes".to_string(), json!(sz));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "filesystem.upload_begin", Value::Object(out)),
                kind: PendingRpcKind::TerminalPutBegin {
                    machine,
                    client_transfer,
                },
            }
        }
        "terminal.put_chunk" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_chunk requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let Some(client_id) = params_obj
                .get("transfer")
                .or_else(|| params_obj.get("upload_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_chunk requires `transfer` or `upload_id`",
                ));
            };
            let bytes = if let Some(b64) = params_obj
                .get("data_b64")
                .or_else(|| params_obj.get("data"))
                .or_else(|| params_obj.get("chunk"))
                .and_then(Value::as_str)
            {
                match base64::engine::general_purpose::STANDARD.decode(b64.as_bytes()) {
                    Ok(b) => b,
                    Err(e) => {
                        return TranslatedRequest::LocalResponse(invalid_params_response(
                            &id,
                            format!("invalid base64 chunk: {e}"),
                        ));
                    }
                }
            } else if let Some(text) = params_obj.get("text").and_then(Value::as_str) {
                text.as_bytes().to_vec()
            } else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_chunk requires base64 `data` / `data_b64` / `chunk`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Chunk {
                id,
                client_id,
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
            let Some(client_id) = params_obj
                .get("transfer")
                .or_else(|| params_obj.get("upload_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_finish requires `transfer` or `upload_id`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Finish { id, client_id })
        }
        "terminal.put_abort" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_abort requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let Some(client_id) = params_obj
                .get("transfer")
                .or_else(|| params_obj.get("upload_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_abort requires `transfer` or `upload_id`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Abort { id, client_id })
        }

        // ---- Exec ----
        "machine.exec" => {
            normalize_machine_only(&mut params_obj);
            normalize_cwd_param(&mut params_obj);
            if !params_obj.contains_key("timeout_ms") {
                if let Some(sec_f) = params_obj.remove("timeout").and_then(|v| v.as_f64()) {
                    let ms = (sec_f.max(0.0) * 1000.0) as u64;
                    params_obj.insert("timeout_ms".to_string(), json!(ms));
                }
            }
            match extract_argv(&mut params_obj, false, None) {
                Ok(argv) => {
                    params_obj.insert("argv".to_string(), json!(argv));
                    TranslatedRequest::Forward {
                        req: RpcRequest::new(id, "machine.exec", Value::Object(params_obj)),
                        kind: PendingRpcKind::MachineExec {
                            started_at_ms: now_unix_ms(),
                        },
                    }
                }
                Err(msg) => TranslatedRequest::LocalResponse(invalid_params_response(&id, msg)),
            }
        }
        "exec" => {
            normalize_machine_only(&mut params_obj);
            normalize_cwd_param(&mut params_obj);
            match extract_argv(&mut params_obj, false, None) {
                Ok(argv) => {
                    params_obj.insert("argv".to_string(), json!(argv));
                    TranslatedRequest::Forward {
                        req: RpcRequest::new(id, "machine.exec", Value::Object(params_obj)),
                        kind: PendingRpcKind::Exec,
                    }
                }
                Err(msg) => TranslatedRequest::LocalResponse(invalid_params_response(&id, msg)),
            }
        }

        // ---- Machines ----
        "machine.add" => {
            if !params_obj.contains_key("machine_id") {
                if let Some(v) = params_obj
                    .remove("name")
                    .or_else(|| params_obj.remove("id"))
                {
                    params_obj.insert("machine_id".to_string(), v);
                }
            }
            if !params_obj.contains_key("via_command") {
                if let Some(Value::Array(arr)) = params_obj.remove("via") {
                    let strs: Vec<String> = arr
                        .into_iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect();
                    if let Some((first, rest)) = strs.split_first() {
                        params_obj.insert("via_command".to_string(), json!(first));
                        params_obj.insert("via_args".to_string(), json!(rest));
                    }
                } else if let Some(cmd) = params_obj.remove("command") {
                    params_obj.insert("via_command".to_string(), cmd);
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "machine.add", Value::Object(params_obj)),
                kind: PendingRpcKind::Passthrough,
            }
        }
        "machine.remove" | "machine.rm" => {
            if !params_obj.contains_key("machine_id") {
                if let Some(v) = params_obj
                    .remove("machine")
                    .or_else(|| params_obj.remove("name"))
                    .or_else(|| params_obj.remove("id"))
                {
                    params_obj.insert("machine_id".to_string(), v);
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "machine.remove", Value::Object(params_obj)),
                kind: PendingRpcKind::Passthrough,
            }
        }
        "machine.list" => TranslatedRequest::Forward {
            req: RpcRequest::new(id, "machine.list", Value::Object(params_obj)),
            kind: PendingRpcKind::MachineList,
        },

        // ---- Phase 1: doc.* -> store.* (namespace = "herdr_doc") ----
        "doc.get" => {
            let Some(name) = extract_doc_name(&params_obj) else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.get requires non-empty `name`",
                ));
            };
            TranslatedRequest::Forward {
                req: RpcRequest::new(
                    id,
                    "store.get",
                    json!({
                        "namespace": HERDR_DOC_NAMESPACE,
                        "key": name,
                    }),
                ),
                kind: PendingRpcKind::DocGet,
            }
        }
        "doc.set" => {
            let Some(name) = extract_doc_name(&params_obj) else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.set requires non-empty `name`",
                ));
            };
            let value = params_obj.get("value").cloned().unwrap_or(Value::Null);
            let encoded = match serde_json::to_string(&value) {
                Ok(s) => s,
                Err(e) => {
                    return TranslatedRequest::LocalResponse(invalid_params_response(
                        &id,
                        format!("failed serializing doc value: {e}"),
                    ));
                }
            };
            let expected_version = params_obj
                .get("version")
                .or_else(|| params_obj.get("expected_version"))
                .and_then(Value::as_u64);

            // Store literal JSON `"null"` when value == null so monotonic version is preserved
            // indefinitely (matching upstream herdr-core docs.json CAS semantics).
            let mut out = Map::new();
            out.insert("namespace".to_string(), json!(HERDR_DOC_NAMESPACE));
            out.insert("key".to_string(), json!(name));
            out.insert("content_utf8".to_string(), json!(encoded));
            out.insert("content_encoding".to_string(), json!("application/json"));
            if let Some(ver) = expected_version {
                out.insert("expected_version".to_string(), json!(ver));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "store.put", Value::Object(out)),
                kind: PendingRpcKind::DocSet,
            }
        }
        "doc.delete" => {
            let Some(name) = extract_doc_name(&params_obj) else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "doc.delete requires non-empty `name`",
                ));
            };
            let expected_version = params_obj
                .get("version")
                .or_else(|| params_obj.get("expected_version"))
                .and_then(Value::as_u64);
            let mut out = Map::new();
            out.insert("namespace".to_string(), json!(HERDR_DOC_NAMESPACE));
            out.insert("key".to_string(), json!(name));
            out.insert("content_utf8".to_string(), json!("null"));
            out.insert("content_encoding".to_string(), json!("application/json"));
            if let Some(ver) = expected_version {
                out.insert("expected_version".to_string(), json!(ver));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "store.put", Value::Object(out)),
                kind: PendingRpcKind::DocDelete,
            }
        }
        "doc.list" => {
            let mut out = Map::new();
            out.insert("namespace".to_string(), json!(HERDR_DOC_NAMESPACE));
            if let Some(p) = params_obj.get("prefix").cloned() {
                out.insert("prefix".to_string(), p);
            }
            if let Some(c) = params_obj.get("cursor").cloned() {
                out.insert("cursor".to_string(), c);
            }
            if let Some(l) = params_obj.get("limit").cloned() {
                out.insert("limit".to_string(), l);
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "store.list", Value::Object(out)),
                kind: PendingRpcKind::DocList,
            }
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
            let store_filter = build_store_filter_from_docs(&params_obj);
            let mut out = Map::new();
            if let Some(cursor) = params_obj.get("cursor").cloned() {
                out.insert("cursor".to_string(), cursor);
            }
            if let Some(scopes) = params_obj.get("scopes").cloned() {
                out.insert("scopes".to_string(), scopes);
            } else {
                // Subscribe to terminal, store, and machine events by default for herdr clients
                out.insert(
                    "scopes".to_string(),
                    json!([EventScope::Terminal, EventScope::Store, EventScope::Machine]),
                );
            }
            if let Some(sf) = store_filter {
                out.insert("store_filter".to_string(), json!(sf));
            } else {
                // Restrict store events to herdr_doc namespace so unrelated store traffic stays private
                out.insert(
                    "store_filter".to_string(),
                    json!(StoreEventFilter {
                        namespace: HERDR_DOC_NAMESPACE.to_string(),
                        key_prefixes: Vec::new(),
                    }),
                );
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "events.subscribe", Value::Object(out)),
                kind: PendingRpcKind::EventsSubscribe,
            }
        }
        "events.poll" => {
            let store_filter = build_store_filter_from_docs(&params_obj);
            let mut out = Map::new();
            if let Some(cursor) = params_obj.get("cursor").cloned() {
                out.insert("cursor".to_string(), cursor);
            }
            if let Some(wait_ms) = params_obj.get("wait_ms").cloned() {
                out.insert("wait_ms".to_string(), wait_ms);
            }
            if let Some(limit) = params_obj.get("limit").cloned() {
                out.insert("limit".to_string(), limit);
            }
            if let Some(scopes) = params_obj.get("scopes").cloned() {
                out.insert("scopes".to_string(), scopes);
            } else {
                out.insert(
                    "scopes".to_string(),
                    json!([EventScope::Terminal, EventScope::Store, EventScope::Machine]),
                );
            }
            if let Some(sf) = store_filter {
                out.insert("store_filter".to_string(), json!(sf));
            } else {
                out.insert(
                    "store_filter".to_string(),
                    json!(StoreEventFilter {
                        namespace: HERDR_DOC_NAMESPACE.to_string(),
                        key_prefixes: Vec::new(),
                    }),
                );
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "events.poll", Value::Object(out)),
                kind: PendingRpcKind::EventsPoll,
            }
        }

        // ---- Phase 2: file.* -> filesystem.* ----
        "file.read" => {
            normalize_machine_only(&mut params_obj);
            resolve_file_path_with_cwd(&mut params_obj);
            // Upstream `offset`/`limit` are 1-based line numbers; slice in translate_response
            let offset = params_obj
                .remove("offset")
                .and_then(|v| v.as_u64())
                .map(|v| v as usize);
            let limit = params_obj
                .remove("limit")
                .and_then(|v| v.as_u64())
                .map(|v| v as usize);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "filesystem.read", Value::Object(params_obj)),
                kind: PendingRpcKind::FileRead { offset, limit },
            }
        }
        "file.write" => {
            normalize_machine_only(&mut params_obj);
            let path = resolve_file_path_with_cwd(&mut params_obj).unwrap_or_default();
            if !params_obj.contains_key("content_b64") {
                // Upstream `file.write` sends base64 `data`
                if let Some(b64) = params_obj
                    .remove("data")
                    .and_then(|v| v.as_str().map(ToString::to_string))
                {
                    params_obj.insert("content_b64".to_string(), Value::String(b64));
                } else if let Some(text) = params_obj
                    .remove("content")
                    .or_else(|| params_obj.remove("content_utf8"))
                    .and_then(|v| v.as_str().map(ToString::to_string))
                {
                    let b64 = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
                    params_obj.insert("content_b64".to_string(), Value::String(b64));
                }
            }
            if !params_obj.contains_key("create_parents") {
                // Upstream `file.write` auto-creates parent directories by default
                params_obj.insert("create_parents".to_string(), json!(true));
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "filesystem.write", Value::Object(params_obj)),
                kind: PendingRpcKind::FileWrite { path },
            }
        }
        "file.edit" => {
            normalize_machine_only(&mut params_obj);
            let path = resolve_file_path_with_cwd(&mut params_obj).unwrap_or_default();
            if let Some(edits) = params_obj.get_mut("edits").and_then(Value::as_array_mut) {
                for entry in edits.iter_mut() {
                    if let Some(eobj) = entry.as_object_mut() {
                        if !eobj.contains_key("old_text") {
                            if let Some(o) = eobj.remove("old") {
                                eobj.insert("old_text".to_string(), o);
                            }
                        }
                        if !eobj.contains_key("new_text") {
                            if let Some(n) = eobj.remove("new") {
                                eobj.insert("new_text".to_string(), n);
                            }
                        }
                    }
                }
            } else {
                // Support single-edit shorthand `{ path, old, new }` or `{ path, old_text, new_text }`
                let old = params_obj
                    .remove("old")
                    .or_else(|| params_obj.remove("old_text"));
                let new = params_obj
                    .remove("new")
                    .or_else(|| params_obj.remove("new_text"));
                if let (Some(o), Some(n)) = (old, new) {
                    params_obj.insert(
                        "edits".to_string(),
                        json!([{ "old_text": o, "new_text": n }]),
                    );
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "filesystem.edit", Value::Object(params_obj)),
                kind: PendingRpcKind::FileEdit { path },
            }
        }

        // ---- Default passthrough for any other native method ----
        _ => TranslatedRequest::Forward {
            req: RpcRequest::new(id, method, Value::Object(params_obj)),
            kind: PendingRpcKind::Passthrough,
        },
    }
}

/// Translates a `HubRuntime` `RpcResponse` back into the `herdr-core` wire JSON envelope
/// according to the originating `PendingRpcKind`.
pub fn translate_response(
    resp: RpcResponse,
    kind: PendingRpcKind,
    conn_state: Option<&Arc<Mutex<HerdrConnectionState>>>,
    core_id: &str,
    core_name: &str,
) -> Value {
    let id = resp.id.clone();

    if let Some(err) = resp.error {
        // Special case: `doc.get` on an unwritten key MUST return `{ value: null, version: 0 }`
        if matches!(kind, PendingRpcKind::DocGet) && err.kind() == ErrorKind::NotFound {
            return json!({
                "jsonrpc": JSONRPC_VERSION,
                "id": id,
                "result": {
                    "value": Value::Null,
                    "version": 0,
                }
            });
        }
        // Special case: `terminal.rm` on an already-removed terminal returns `{ removed: tid }`
        if let PendingRpcKind::TerminalRm { ref terminal_id } = kind {
            if err.kind() == ErrorKind::NotFound {
                return json!({
                    "jsonrpc": JSONRPC_VERSION,
                    "id": id,
                    "result": { "removed": terminal_id },
                });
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
    let rewritten = match kind {
        PendingRpcKind::Hello { framed } => {
            let mut obj = result.as_object().cloned().unwrap_or_default();
            let version = obj
                .get("server_version")
                .and_then(Value::as_str)
                .unwrap_or(env!("CARGO_PKG_VERSION"))
                .to_string();
            obj.insert("generation".to_string(), json!(1));
            obj.insert("version".to_string(), json!(version));
            obj.insert(
                "core".to_string(),
                json!({ "id": core_id, "name": core_name }),
            );
            obj.insert("framed".to_string(), json!(framed));
            obj.insert("methods".to_string(), json!(HERDR_METHODS));
            obj.insert("features".to_string(), json!(HERDR_FEATURES));
            obj.insert("keeps_running_after_logout".to_string(), Value::Null);
            obj.insert("logout_linger_user".to_string(), Value::Null);
            obj.insert("server".to_string(), json!("sheepcote"));
            Value::Object(obj)
        }
        PendingRpcKind::ServerStatus => {
            let mut obj = result.as_object().cloned().unwrap_or_default();
            let uptime_ms = obj
                .get("uptime_s")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .saturating_mul(1000);
            let live = obj
                .get("active_terminals")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            obj.insert(
                "core".to_string(),
                json!({ "id": core_id, "name": core_name }),
            );
            obj.insert("version".to_string(), json!(env!("CARGO_PKG_VERSION")));
            obj.insert("pid".to_string(), json!(std::process::id()));
            obj.insert("uptime_ms".to_string(), json!(uptime_ms));
            obj.insert("holder".to_string(), Value::Null);
            obj.insert("holders".to_string(), json!([]));
            obj.insert("installed_by".to_string(), Value::Null);
            obj.insert("keeps_running_after_logout".to_string(), Value::Null);
            obj.insert("logout_linger_user".to_string(), Value::Null);
            obj.insert("live".to_string(), json!(live));
            obj.insert("finished".to_string(), json!(0));
            Value::Object(obj)
        }
        PendingRpcKind::TerminalRun
        | PendingRpcKind::TerminalRecord
        | PendingRpcKind::TerminalLabel => {
            let t = to_herdr_terminal(result);
            if let Some(st) = conn_state {
                st.lock().unwrap().cache_terminal(&t);
            }
            t
        }
        PendingRpcKind::TerminalKeep { keep } => {
            let mut t = to_herdr_terminal(result);
            if let Some(obj) = t.as_object_mut() {
                obj.insert("keep".to_string(), json!(keep));
            }
            if let Some(st) = conn_state {
                st.lock().unwrap().cache_terminal(&t);
            }
            t
        }
        PendingRpcKind::TerminalList => {
            let items: Vec<Value> = result
                .get("items")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .cloned()
                        .map(|raw| {
                            let t = to_herdr_terminal(raw);
                            if let Some(st) = conn_state {
                                st.lock().unwrap().cache_terminal(&t);
                            }
                            t
                        })
                        .collect()
                })
                .unwrap_or_default();
            json!({
                "terminals": items.clone(),
                "hidden_finished": 0,
                "machines": [],
                "items": items,
            })
        }
        PendingRpcKind::TerminalAttach {
            terminal_id,
            cols,
            rows,
            ..
        } => {
            let ch = result.get("channel").and_then(Value::as_u64).unwrap_or(0);
            let mut term = conn_state
                .and_then(|st| {
                    st.lock()
                        .unwrap()
                        .known_terminals
                        .get(&terminal_id)
                        .cloned()
                })
                .unwrap_or_else(|| {
                    to_herdr_terminal(json!({
                        "terminal_id": terminal_id,
                        "cols": cols.unwrap_or(120),
                        "rows": rows.unwrap_or(40),
                    }))
                });
            if let Some(obj) = term.as_object_mut() {
                if let Some(c) = cols {
                    obj.insert("cols".to_string(), json!(c));
                }
                if let Some(r) = rows {
                    obj.insert("rows".to_string(), json!(r));
                }
            }
            json!({
                "channel": ch,
                "terminal": term,
                "resize_notifications": true,
                "automatic_input": true,
            })
        }
        PendingRpcKind::TerminalRead => {
            let text = result
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            json!({
                "text": text,
                "complete": true,
                "how": "screen",
                "why": Value::Null,
            })
        }
        PendingRpcKind::TerminalSend => {
            json!({
                "turn": 0,
                "status": Value::Null,
                "started": Value::Null,
                "accepted": true,
            })
        }
        PendingRpcKind::TerminalKeys => {
            json!({
                "turn": 0,
                "status": Value::Null,
                "sent": true,
            })
        }
        PendingRpcKind::TerminalInterrupt => {
            json!({
                "outcome": "unknown",
                "key": "ctrl+c",
                "ok": true,
            })
        }
        PendingRpcKind::TerminalWait { terminal_id } => {
            let timed_out = result
                .get("timed_out")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let matched = result
                .get("matched")
                .and_then(Value::as_bool)
                .unwrap_or(!timed_out);
            let turn = result.get("turn").and_then(Value::as_u64).unwrap_or(0);
            let status = result.get("status").cloned().unwrap_or(Value::Null);
            json!({
                "terminal": terminal_id,
                "ended": !timed_out,
                "reason": if timed_out { "timeout" } else { "status" },
                "turn": turn,
                "status": status,
                "children": [],
                "matched": matched,
                "timed_out": timed_out,
            })
        }
        PendingRpcKind::TerminalKill { terminal_id } => {
            let mut t = conn_state
                .and_then(|st| st.lock().unwrap().known_terminals.remove(&terminal_id))
                .unwrap_or_else(|| minimal_finished_terminal(&terminal_id, "killed", Some(9)));
            if let Some(obj) = t.as_object_mut() {
                obj.insert("state".to_string(), json!("finished"));
                obj.insert("reason".to_string(), json!("killed"));
                obj.insert("signal".to_string(), json!(9));
                obj.insert("finished_ms".to_string(), json!(now_unix_ms()));
                obj.insert("status".to_string(), Value::Null);
                obj.insert("ok".to_string(), json!(true));
            }
            t
        }
        PendingRpcKind::TerminalRm { terminal_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().known_terminals.remove(&terminal_id);
            }
            json!({
                "removed": terminal_id,
            })
        }
        PendingRpcKind::MachineExec { started_at_ms } => {
            let exit_code = result
                .get("exit_code")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let stdout_b64 = result
                .get("stdout_b64")
                .and_then(Value::as_str)
                .unwrap_or("");
            let stderr_b64 = result
                .get("stderr_b64")
                .and_then(Value::as_str)
                .unwrap_or("");
            let truncated = result
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let ms = now_unix_ms().saturating_sub(started_at_ms);
            json!({
                "code": exit_code,
                "signal": Value::Null,
                "stdout": stdout_b64,
                "stderr": stderr_b64,
                "truncated": truncated,
                "timed_out": false,
                "ms": ms,
            })
        }
        PendingRpcKind::Exec => {
            let exit_code = result
                .get("exit_code")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let stdout = decode_b64_lossy(result.get("stdout_b64").and_then(Value::as_str));
            let stderr = decode_b64_lossy(result.get("stderr_b64").and_then(Value::as_str));
            let truncated = result
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            json!({
                "exit_code": exit_code,
                "stdout": stdout,
                "stderr": stderr,
                "truncated": truncated,
            })
        }
        PendingRpcKind::MachineList => {
            let items: Vec<Value> = result
                .get("items")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .cloned()
                        .map(|mut m| {
                            if let Some(obj) = m.as_object_mut() {
                                if let Some(mid) = obj.get("machine_id").cloned() {
                                    obj.entry("name".to_string()).or_insert(mid);
                                }
                                let online =
                                    obj.get("online").and_then(Value::as_bool).unwrap_or(false);
                                obj.entry("state".to_string()).or_insert(json!(if online {
                                    "connected"
                                } else {
                                    "unreachable"
                                }));
                            }
                            m
                        })
                        .collect()
                })
                .unwrap_or_default();
            json!({
                "items": items.clone(),
                "machines": items,
            })
        }
        PendingRpcKind::DocGet => {
            let version = result
                .pointer("/meta/version")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let raw_str = result
                .get("content_utf8")
                .and_then(Value::as_str)
                .map(ToString::to_string)
                .unwrap_or_else(|| {
                    decode_b64_lossy(result.get("content_b64").and_then(Value::as_str))
                });
            let value: Value = serde_json::from_str(&raw_str).unwrap_or(Value::String(raw_str));
            json!({
                "value": value,
                "version": version,
            })
        }
        PendingRpcKind::DocSet => {
            let version = result.get("version").and_then(Value::as_u64).unwrap_or(0);
            json!({
                "version": version,
                "ok": true,
            })
        }
        PendingRpcKind::DocDelete => {
            let version = result.get("version").and_then(Value::as_u64).unwrap_or(0);
            json!({
                "deleted": true,
                "version": version,
            })
        }
        PendingRpcKind::DocList => {
            let docs: Vec<Value> = result
                .get("items")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .map(|it| {
                            json!({
                                "name": it.get("key").and_then(Value::as_str).unwrap_or(""),
                                "version": it.get("version").and_then(Value::as_u64).unwrap_or(0),
                                "size_bytes": it.get("size_bytes").and_then(Value::as_u64).unwrap_or(0),
                                "updated_at_ms": it.get("updated_at_ms").and_then(Value::as_u64).unwrap_or(0),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let mut out = json!({
                "docs": docs.clone(),
                "items": docs,
            });
            if let Some(nc) = result.get("next_cursor").filter(|v| !v.is_null()) {
                out["next_cursor"] = nc.clone();
            }
            out
        }
        PendingRpcKind::EventsSubscribe => {
            let ch = result
                .get("channel")
                .and_then(Value::as_u64)
                .map(|c| c as u32);
            let seq = conn_state
                .map(|st| {
                    let mut g = st.lock().unwrap();
                    if let Some(channel) = ch {
                        g.event_channels.insert(channel);
                    }
                    g.last_event_seq
                })
                .unwrap_or(0);
            json!({
                "channel": ch,
                "seq": seq,
                "terminals": [],
                "subscribed": true,
            })
        }
        PendingRpcKind::EventsPoll => {
            let events: Vec<Value> = result
                .get("events")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .map(|ev| {
                            serde_json::from_value::<EventEnvelope>(ev.clone())
                                .map(|env| translate_event_payload(&env))
                                .unwrap_or_else(|_| ev.clone())
                        })
                        .collect()
                })
                .unwrap_or_default();
            json!({
                "events": events,
                "next_cursor": result.get("next_cursor").cloned().unwrap_or(Value::Null),
            })
        }
        PendingRpcKind::FileRead { offset, limit } => {
            let full = decode_b64_lossy(result.get("content_b64").and_then(Value::as_str));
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
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("text".to_string(), Value::String(sliced.clone()));
            obj.insert("content".to_string(), Value::String(sliced));
            obj.insert("first".to_string(), json!(first));
            obj.insert("last".to_string(), json!(last));
            obj.insert("lines".to_string(), json!(total_lines));
            Value::Object(obj)
        }
        PendingRpcKind::FileWrite { path } => {
            let bytes = result
                .get("bytes_written")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("path".to_string(), json!(path));
            obj.insert("bytes".to_string(), json!(bytes));
            Value::Object(obj)
        }
        PendingRpcKind::FileEdit { path } => {
            let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("path".to_string(), json!(path));
            obj.insert("bytes".to_string(), json!(bytes));
            Value::Object(obj)
        }
        PendingRpcKind::TerminalPutBegin {
            machine,
            client_transfer,
        } => {
            let hub_upload_id = result
                .get("upload_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let client_id = client_transfer.unwrap_or_else(|| hub_upload_id.clone());
            let channel = result
                .get("channel")
                .and_then(Value::as_u64)
                .map(|c| c as u32);
            if let (Some(ch), Some(st)) = (channel, conn_state) {
                if !hub_upload_id.is_empty() {
                    st.lock().unwrap().uploads.register_aliased(
                        client_id.clone(),
                        hub_upload_id,
                        ch,
                        machine,
                    );
                }
            }
            json!({
                "transfer": client_id,
                "upload_id": client_id,
            })
        }
        PendingRpcKind::TerminalPutFinish { client_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&client_id);
            }
            let bytes = result
                .get("bytes_written")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("bytes".to_string(), json!(bytes));
            Value::Object(obj)
        }
        PendingRpcKind::TerminalPutAbort { client_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&client_id);
            }
            result
        }
        PendingRpcKind::Passthrough => result,
    };

    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "result": rewritten,
    })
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

/// Converts a `sheepcote` `EventEnvelope` into a `herdr-core` event payload object.
pub fn translate_event_payload(env: &EventEnvelope) -> Value {
    match &env.payload {
        EventPayload::StoreUpdated {
            namespace,
            key,
            version,
            ..
        } if namespace == HERDR_DOC_NAMESPACE => json!({
            "type": "doc",
            "seq": env.seq,
            "data": {
                "name": key,
                "version": version,
            },
            "name": key,
            "version": version,
            "deleted": false,
            "epoch_id": env.epoch_id,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::StoreDeleted {
            namespace,
            key,
            version,
        } if namespace == HERDR_DOC_NAMESPACE => json!({
            "type": "doc",
            "seq": env.seq,
            "data": {
                "name": key,
                "version": version,
            },
            "name": key,
            "version": version,
            "deleted": true,
            "epoch_id": env.epoch_id,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::TerminalStatusChanged {
            terminal_id,
            status,
            turn,
            ..
        } => json!({
            "type": "status",
            "seq": env.seq,
            "terminal": terminal_id,
            "data": {
                "status": { "state": status },
                "status_ms": env.timestamp_ms,
                "turn": turn,
            },
        }),
        EventPayload::TerminalForegroundChanged {
            terminal_id,
            foreground,
            ..
        } => json!({
            "type": "foreground",
            "seq": env.seq,
            "terminal": terminal_id,
            "data": foreground,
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
            json!({
                "type": "finished",
                "seq": env.seq,
                "terminal": terminal_id,
                "data": {
                    "exit_code": exit_code,
                    "finished_ms": env.timestamp_ms,
                    "reason": reason,
                    "signal": sig_num,
                },
            })
        }
        EventPayload::ResyncRequired { current_seq, .. } => json!({
            "type": "missed",
            "seq": current_seq,
            "data": {
                "terminals": [],
            },
        }),
        other => json!({
            "type": "event",
            "payload": other,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
    }
}

/// Formats an upstream `herdr-core` event channel NDJSON line (`method: "event"`).
pub fn format_herdr_event_line(
    event_type: &str,
    seq: u64,
    terminal: Option<&str>,
    data: Value,
) -> Option<Vec<u8>> {
    let mut params = Map::new();
    params.insert("type".to_string(), json!(event_type));
    params.insert("seq".to_string(), json!(seq));
    if let Some(t) = terminal {
        params.insert("terminal".to_string(), json!(t));
    }
    params.insert("data".to_string(), data);

    let notif = json!({
        "jsonrpc": JSONRPC_VERSION,
        "method": "event",
        "params": Value::Object(params),
    });
    let mut bytes = serde_json::to_vec(&notif).ok()?;
    bytes.push(b'\n');
    Some(bytes)
}

/// Translates a `sheepcote` `EventEnvelope` into a `herdr-core` `Ch >= 1` event JSON line.
/// Returns `None` for non-herdr internal Hub events (e.g. `AgentPresenceChanged`, `Inbox*`).
pub fn translate_event_to_herdr_line(env: &EventEnvelope, seq: u64) -> Option<Vec<u8>> {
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
        } if namespace == HERDR_DOC_NAMESPACE => format_herdr_event_line(
            "doc",
            seq,
            None,
            json!({
                "name": key,
                "version": version,
            }),
        ),
        EventPayload::TerminalStatusChanged {
            terminal_id,
            status,
            turn,
            ..
        } => format_herdr_event_line(
            "status",
            seq,
            Some(terminal_id),
            json!({
                "status": { "state": status },
                "status_ms": env.timestamp_ms,
                "turn": turn,
            }),
        ),
        EventPayload::TerminalForegroundChanged {
            terminal_id,
            foreground,
            ..
        } => format_herdr_event_line(
            "foreground",
            seq,
            Some(terminal_id),
            serde_json::to_value(foreground).unwrap_or(Value::Null),
        ),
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
            format_herdr_event_line(
                "finished",
                seq,
                Some(terminal_id),
                json!({
                    "exit_code": exit_code,
                    "finished_ms": env.timestamp_ms,
                    "reason": reason,
                    "signal": sig_num,
                }),
            )
        }
        EventPayload::ResyncRequired { .. } => {
            format_herdr_event_line("missed", seq, None, json!({ "terminals": [] }))
        }
        _ => None,
    }
}

/// Generates the `herdr-core`-compatible OpenRPC 1.x document (used by `rpc.discover` and
/// `sheepcote herdr-schema`), built by mapping/filtering `sheepcote_proto::generate_openrpc_document()`.
pub fn herdr_openrpc_document() -> Value {
    let base = sheepcote_proto::generate_openrpc_document();
    let base_methods = base
        .get("methods")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut by_name: HashMap<String, Value> = HashMap::new();
    for m in base_methods {
        if let Some(name) = m.get("name").and_then(Value::as_str) {
            by_name.insert(name.to_string(), m);
        }
    }

    let rename_from = |src: &str, new_name: &str, summary: &str| -> Value {
        let mut m = by_name.get(src).cloned().unwrap_or_else(|| {
            json!({
                "name": new_name,
                "summary": summary,
                "paramStructure": "by-name",
                "params": [],
                "result": { "name": "result", "schema": { "type": "object" } }
            })
        });
        if let Some(obj) = m.as_object_mut() {
            obj.insert("name".to_string(), json!(new_name));
            obj.insert("summary".to_string(), json!(summary));
        }
        m
    };

    let mut methods = vec![
        rename_from(
            "system.hello",
            "hello",
            "Negotiate protocol generation and optional 9-byte framed upgrade",
        ),
        rename_from("server.status", "server.status", "Return server status"),
        rename_from(
            "rpc.discover",
            "rpc.discover",
            "Return the herdr-core compatible OpenRPC document",
        ),
        rename_from(
            "machine.exec",
            "machine.exec",
            "Run a non-PTY command on local or remote machine",
        ),
        rename_from(
            "machine.exec",
            "exec",
            "Legacy alias for running a non-PTY command",
        ),
        json!({
            "name": "templates.list",
            "summary": "List agent templates",
            "paramStructure": "by-name",
            "params": [],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "templates": { "type": "array" } } } }
        }),
        json!({
            "name": "doc.get",
            "summary": "Read an opaque JSON document and its CAS version",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["name"], "properties": { "name": { "type": "string" }, "on": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "value": {}, "version": { "type": "integer" } } } }
        }),
        json!({
            "name": "doc.set",
            "summary": "Atomically write a JSON document with optimistic CAS version check",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["name", "value"], "properties": { "name": { "type": "string" }, "value": {}, "version": { "type": "integer" }, "on": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "version": { "type": "integer" }, "ok": { "type": "boolean" } } } }
        }),
        json!({
            "name": "doc.delete",
            "summary": "Logically clear a JSON document while preserving monotonic CAS version",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["name"], "properties": { "name": { "type": "string" }, "version": { "type": "integer" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "deleted": { "type": "boolean" }, "version": { "type": "integer" } } } }
        }),
        json!({
            "name": "doc.list",
            "summary": "List stored documents under the herdr_doc namespace",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": false, "schema": { "type": "object", "properties": { "prefix": { "type": "string" }, "cursor": { "type": "string" }, "limit": { "type": "integer" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "docs": { "type": "array" }, "items": { "type": "array" } } } }
        }),
        rename_from(
            "filesystem.read",
            "file.read",
            "Read a file within worker sandbox roots",
        ),
        rename_from(
            "filesystem.write",
            "file.write",
            "Atomically write a file within worker sandbox roots",
        ),
        rename_from(
            "filesystem.edit",
            "file.edit",
            "Apply exact-once text replacements to a file",
        ),
        json!({
            "name": "terminal.rm",
            "summary": "Remove a finished terminal",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["terminal"], "properties": { "terminal": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "removed": { "type": "string" } } } }
        }),
        json!({
            "name": "terminal.keep",
            "summary": "Toggle keep-alive recovery on a terminal",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["terminal", "keep"], "properties": { "terminal": { "type": "string" }, "keep": { "type": "boolean" } } } }],
            "result": { "name": "result", "schema": { "type": "object" } }
        }),
        json!({
            "name": "terminal.put_begin",
            "summary": "Begin a framed chunked file upload to a terminal staging directory",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["terminal", "name"], "properties": { "terminal": { "type": "string" }, "name": { "type": "string" }, "bytes": { "type": "integer" }, "transfer": { "type": "string" }, "on": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "transfer": { "type": "string" }, "upload_id": { "type": "string" } } } }
        }),
        json!({
            "name": "terminal.put_chunk",
            "summary": "Send a base64-encoded chunk for an active terminal.put_* upload",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["transfer", "data"], "properties": { "transfer": { "type": "string" }, "data": { "type": "string" }, "offset": { "type": "integer" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "bytes": { "type": "integer" }, "ok": { "type": "boolean" } } } }
        }),
        json!({
            "name": "terminal.put_finish",
            "summary": "Finalize a terminal.put_* upload and return the staged path",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["transfer"], "properties": { "transfer": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "path": { "type": "string" }, "bytes": { "type": "integer" }, "sha256": { "type": "string" } } } }
        }),
        json!({
            "name": "terminal.put_abort",
            "summary": "Abort an active terminal.put_* upload",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["transfer"], "properties": { "transfer": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "aborted": { "type": "boolean" } } } }
        }),
    ];

    for passthrough in [
        "terminal.run",
        "terminal.list",
        "terminal.get",
        "terminal.read",
        "terminal.send",
        "terminal.keys",
        "terminal.interrupt",
        "terminal.wait",
        "terminal.kill",
        "terminal.label",
        "terminal.report_status",
        "terminal.attach",
        "events.subscribe",
        "events.poll",
        "machine.add",
        "machine.list",
        "machine.remove",
    ] {
        if let Some(m) = by_name.get(passthrough) {
            methods.push(m.clone());
        }
    }

    json!({
        "openrpc": "1.2.6",
        "info": {
            "title": "sheepcote herdr-core Compatible OpenRPC API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "herdr-core Generation 1 compatible surface backed by sheepcote HubRuntime"
        },
        "methods": methods,
    })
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
        let state = Arc::new(Mutex::new(HerdrConnectionState::default()));

        // Dedicated socket writer pump so both HerdrFrameWriter (Hub -> client) and
        // HerdrFrameReader (direct local replies like `not_supported` / `put_chunk` ack)
        // can write & flush to the client immediately without deadlocking on HubRuntime.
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
                // Forward malformed payload to HubRuntime so standard JSON-RPC parse error is emitted
                self.local_queue.push_back(frame);
                return;
            }
        };

        match parsed {
            RpcMessage::Request(req) => {
                match translate_request_with_shell(req, true, self.default_shell.as_deref()) {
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
                            self.send_direct_client_json(&json!({
                                "jsonrpc": JSONRPC_VERSION,
                                "id": id,
                                "result": {
                                    "ok": true,
                                    "bytes": total_received,
                                    "bytes_received": total_received,
                                }
                            }));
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
                                let mut params = Map::new();
                                if let Some(ref m) = up.machine {
                                    params.insert("machine".to_string(), json!(m));
                                }
                                params.insert("upload_id".to_string(), json!(up.hub_upload_id));
                                params.insert("sha256".to_string(), json!(sha256));
                                let finish_req = RpcRequest::new(
                                    id.clone(),
                                    "filesystem.upload_finish",
                                    Value::Object(params),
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
                            let (machine, hub_upload_id) = {
                                let mut st = self.state.lock().unwrap();
                                let info = st
                                    .uploads
                                    .get_mut(&client_id)
                                    .map(|u| (u.machine.clone(), u.hub_upload_id.clone()));
                                let Some((machine, hub_id)) = info else {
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
                                (machine, hub_id)
                            };
                            let mut params = Map::new();
                            if let Some(m) = machine {
                                params.insert("machine".to_string(), json!(m));
                            }
                            params.insert("upload_id".to_string(), json!(hub_upload_id));
                            let abort_req = RpcRequest::new(
                                id,
                                "filesystem.upload_abort",
                                Value::Object(params),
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
                                // returns exact original Hub byte credit when translating event lines.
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

    fn emit_herdr_event_to_channels(
        &self,
        event_type: &str,
        terminal: Option<&str>,
        data: Value,
    ) -> Result<()> {
        let (channels, seq) = {
            let mut st = self.state.lock().unwrap();
            if st.event_channels.is_empty() {
                return Ok(());
            }
            let seq = st.next_event_seq(None);
            let chs: Vec<u32> = st.event_channels.iter().copied().collect();
            (chs, seq)
        };
        if let Some(line_bytes) = format_herdr_event_line(event_type, seq, terminal, data) {
            for ch in channels {
                self.send_wire(Frame::data(ch, line_bytes.clone()))?;
            }
        }
        Ok(())
    }

    async fn fetch_live_terminals(&self) -> Vec<Value> {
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
        let items = resp
            .result
            .as_ref()
            .and_then(|r| r.get("items"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        items
            .into_iter()
            .map(|raw| {
                let t = to_herdr_terminal(raw);
                st.cache_terminal(&t);
                t
            })
            .collect()
    }

    async fn fetch_terminal_record(
        &self,
        machine: Option<&str>,
        terminal_id: &str,
    ) -> Option<Value> {
        let disp = self.dispatcher.as_ref()?;
        let mut ctx =
            CallContext::new(self.cfg.local_principal.clone(), TransportKind::LocalIpc, 0);
        ctx.is_framed = false;
        let mut params = Map::new();
        if let Some(m) = machine {
            params.insert("machine".to_string(), json!(m));
        }
        params.insert("terminal_id".to_string(), json!(terminal_id));
        let req = RpcRequest::new(
            RpcId::String("_herdr_attach_get".into()),
            "terminal.get",
            Value::Object(params),
        );
        let resp = disp.dispatch(&ctx, req).await;
        if resp.error.is_some() {
            return None;
        }
        let t = to_herdr_terminal(resp.result.unwrap_or(Value::Null));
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
                        // Intercept Hub 15s keepalive ping and reply locally so standard
                        // herdr-core clients are never evicted after 45s.
                        let reply = RpcResponse::ok(req.id, json!({ "ts_ms": now_unix_ms() }));
                        if let Ok(bytes) = RpcMessage::Response(reply).to_vec() {
                            let _ = self.synthetic_rx_tx.send(Frame::data(0, bytes));
                        }
                        return Ok(());
                    }
                    RpcMessage::Response(resp) => {
                        let kind = resp
                            .id
                            .as_ref()
                            .and_then(|id| self.state.lock().unwrap().pending_rpcs.remove(id))
                            .unwrap_or(PendingRpcKind::Passthrough);
                        let is_ok = resp.error.is_none();

                        // Enrich async responses that need Hub state (`events.subscribe`, `terminal.attach`)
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
                                        if let Some(obj) = term.as_object_mut() {
                                            if let Some(c) = req_cols {
                                                obj.insert("cols".to_string(), json!(c));
                                            }
                                            if let Some(r) = req_rows {
                                                obj.insert("rows".to_string(), json!(r));
                                            }
                                        }
                                    }
                                    if let Some(res_obj) =
                                        rewritten.get_mut("result").and_then(Value::as_object_mut)
                                    {
                                        res_obj.insert("terminal".to_string(), term);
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
                                        if let Some(addr) =
                                            res.get("address").and_then(Value::as_str)
                                        {
                                            let _ = self.emit_herdr_event_to_channels(
                                                "created",
                                                Some(addr),
                                                res.clone(),
                                            );
                                        }
                                    }
                                    PendingRpcKind::TerminalLabel => {
                                        if let (Some(addr), Some(labels)) = (
                                            res.get("address").and_then(Value::as_str),
                                            res.get("labels"),
                                        ) {
                                            let _ = self.emit_herdr_event_to_channels(
                                                "labels",
                                                Some(addr),
                                                json!({ "labels": labels }),
                                            );
                                        }
                                    }
                                    PendingRpcKind::TerminalKill { terminal_id } => {
                                        let _ = self.emit_herdr_event_to_channels(
                                            "finished",
                                            Some(&terminal_id),
                                            json!({
                                                "exit_code": Value::Null,
                                                "finished_ms": now_unix_ms(),
                                                "reason": "killed",
                                                "signal": 9,
                                            }),
                                        );
                                    }
                                    PendingRpcKind::TerminalRm { terminal_id } => {
                                        let _ = self.emit_herdr_event_to_channels(
                                            "removed",
                                            Some(&terminal_id),
                                            json!({}),
                                        );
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

        // Translate Hub `events.subscribe` channel frames (`Ch >= 1` EventEnvelope -> `Ch >= 1` herdr event NDJSON line + Hub Credit return)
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
                        if let Some(line_bytes) = translate_event_to_herdr_line(&env, seq) {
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

        // Intercept Hub `Credit` / `Close` frames on internal `terminal.put_*` upload channels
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
    fn hello_and_status_include_herdr_core_identity_and_required_fields() {
        let hello = RpcRequest::new(
            RpcId::Number(1),
            "hello",
            json!({ "generation": 1, "framed": true }),
        );
        let TranslatedRequest::Forward { kind, .. } = translate_request(hello, false) else {
            panic!("expected Forward");
        };
        let hub_resp = RpcResponse::ok(
            RpcId::Number(1),
            json!({
                "server_version": "0.1.0",
                "protocol_generation": 1,
                "features": ["framed_binary"],
                "epoch_id": "ep_test"
            }),
        );
        let out = translate_response(hub_resp, kind, None, TEST_CORE_ID, TEST_CORE_NAME);
        assert_eq!(out["result"]["generation"], 1);
        assert_eq!(out["result"]["version"], "0.1.0");
        assert_eq!(out["result"]["framed"], true);
        assert_eq!(out["result"]["core"]["id"], TEST_CORE_ID);
        assert_eq!(out["result"]["core"]["name"], TEST_CORE_NAME);
        assert!(out["result"]["methods"].as_array().unwrap().len() >= 20);
        assert!(out["result"]["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("framed")));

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
    fn hello_strips_exec_stderr_frame_and_template_returns_not_supported() {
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
        assert_eq!(fwd.params["features"], json!(["automatic_input"]));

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

        // Reader must immediately yield the synthetic ping reply back to HubRuntime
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
        assert!(timed_out, "client stream must not receive Hub system.ping");
    }
}
