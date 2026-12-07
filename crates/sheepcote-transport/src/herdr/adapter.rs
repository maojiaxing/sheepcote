//! `herdr-core` JSON-RPC wire protocol adapter & `HerdrFramedTransport`.
//!
//! Holds no persistent business state; maintains only connection-scoped translation state:
//! - `pending_rpcs`: correlates Hub `RpcResponse` (`id`) back to original `herdr-core` method
//! - `event_channels`: bridges Hub `Ch >= 1` `EventEnvelope` streams to `herdr-core` Ch 0 Notifications + `Credit` return
//! - `uploads`: Phase 2 `terminal.put_*` -> `filesystem.upload_*` (`TerminalStaging`) bridge

use crate::herdr::codec::{herdr_wire_codec, split_inbound_frame};
use crate::herdr::errors::{
    error_response_value, invalid_params_response, invalid_state_response, not_found_response,
    not_supported_response,
};
use crate::herdr::upload::HerdrUploadRegistry;
use crate::herdr::HERDR_DOC_NAMESPACE;
use anyhow::Result;
use async_trait::async_trait;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use sheepcote_core::ports::{FrameReader, FrameWriter, SessionTransport, TransportKind};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::methods::{EventEnvelope, EventPayload, EventScope, StoreEventFilter};
use sheepcote_proto::rpc::{
    ErrorKind, RpcId, RpcMessage, RpcRequest, RpcResponse, JSONRPC_VERSION,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

/// Tracks which `herdr-core` method originated an in-flight RPC so the response can be rewritten.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingRpcKind {
    Hello { framed: bool },
    ServerStatus,
    TerminalRecord,
    TerminalList,
    Exec,
    MachineList,
    DocGet,
    DocSet,
    DocDelete,
    DocList,
    EventsSubscribe,
    EventsPoll,
    FileRead,
    TerminalPutBegin { machine: Option<String> },
    TerminalPutFinish { upload_id: String },
    TerminalPutAbort { upload_id: String },
    Passthrough,
}

/// Outcome of translating an inbound `herdr-core` JSON-RPC request.
pub enum TranslatedRequest {
    /// Forward the translated `RpcRequest` to `HubRuntime` and rewrite the response using `kind`.
    Forward {
        req: RpcRequest,
        kind: PendingRpcKind,
    },
    /// Reply directly to the client without hitting `HubRuntime` (e.g. `template.*`, `rpc.discover`).
    LocalResponse(Value),
    /// Handled by the Framed upload bridge (`terminal.put_chunk` / `put_finish` / `put_abort`).
    UploadAction(UploadAction),
}

/// Upload RPC actions processed against connection-scoped `HerdrUploadRegistry`.
pub enum UploadAction {
    Chunk {
        id: RpcId,
        upload_id: String,
        bytes: Vec<u8>,
    },
    Finish {
        id: RpcId,
        upload_id: String,
    },
    Abort {
        id: RpcId,
        upload_id: String,
    },
}

/// Connection-scoped protocol translation state shared between `HerdrFrameReader` and `HerdrFrameWriter`.
#[derive(Default)]
pub struct HerdrConnectionState {
    pub pending_rpcs: HashMap<RpcId, PendingRpcKind>,
    pub event_channels: HashSet<u32>,
    pub uploads: HerdrUploadRegistry,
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

fn extract_argv(obj: &mut Map<String, Value>, default_shell: bool) -> Result<Vec<String>, String> {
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
                if default_shell {
                    return Ok(vec!["sh".to_string()]);
                }
                return Err("argv/cmd must not be empty".to_string());
            }
            Ok(out)
        }
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                if default_shell {
                    return Ok(vec!["sh".to_string()]);
                }
                return Err("cmd must not be empty".to_string());
            }
            Ok(vec!["sh".to_string(), "-lc".to_string(), s])
        }
        None if default_shell => Ok(vec!["sh".to_string()]),
        None => Err("missing required `argv` or `cmd` parameter".to_string()),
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

/// Translates an inbound `herdr-core` JSON-RPC request into a `sheepcote` `RpcRequest`
/// (or a local response / upload action).
pub fn translate_request(req: RpcRequest, is_framed: bool) -> TranslatedRequest {
    let id = req.id.clone();
    let method = req.method.as_str();

    // Unsupported upstream namespaces (e.g. template.*)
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
                    .is_some_and(|arr| {
                        arr.iter()
                            .any(|v| v.as_str() == Some("framed_binary"))
                    });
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
            match extract_argv(&mut params_obj, true) {
                Ok(argv) => {
                    params_obj.insert("argv".to_string(), json!(argv));
                    TranslatedRequest::Forward {
                        req: RpcRequest::new(id, "terminal.run", Value::Object(params_obj)),
                        kind: PendingRpcKind::TerminalRecord,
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
        "terminal.get" | "terminal.label" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, method, Value::Object(params_obj)),
                kind: PendingRpcKind::TerminalRecord,
            }
        }
        "terminal.read" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            if !params_obj.contains_key("last_lines") {
                if let Some(lines) = params_obj.remove("lines") {
                    params_obj.insert("last_lines".to_string(), lines);
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.read", Value::Object(params_obj)),
                kind: PendingRpcKind::Passthrough,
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
                kind: PendingRpcKind::Passthrough,
            }
        }
        "terminal.wait" => {
            normalize_machine_and_terminal_target(&mut params_obj);
            if !params_obj.contains_key("timeout_ms") {
                if let Some(sec) = params_obj.remove("timeout_s").and_then(|v| v.as_u64()) {
                    params_obj.insert("timeout_ms".to_string(), json!(sec.saturating_mul(1000)));
                } else {
                    params_obj.insert("timeout_ms".to_string(), json!(30_000));
                }
            }
            // Accept shorthand string `until`: "exited" | "idle" | "done" | "blocked" | "error" | "working"
            if let Some(until_str) = params_obj.get("until").and_then(Value::as_str) {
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
                kind: PendingRpcKind::Passthrough,
            }
        }
        "terminal.keys" | "terminal.interrupt" | "terminal.kill" | "terminal.report_status" => {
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
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "terminal.attach", Value::Object(params_obj)),
                kind: PendingRpcKind::Passthrough,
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
            let Some(filename) = params_obj
                .get("filename")
                .or_else(|| params_obj.get("name"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_begin requires `filename` or `name`",
                ));
            };
            let machine = params_obj
                .get("machine")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let expected_size = params_obj
                .get("expected_size_bytes")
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
                kind: PendingRpcKind::TerminalPutBegin { machine },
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
            let Some(upload_id) = params_obj
                .get("upload_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_chunk requires `upload_id`",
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
                upload_id,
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
            let Some(upload_id) = params_obj
                .get("upload_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_finish requires `upload_id`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Finish { id, upload_id })
        }
        "terminal.put_abort" => {
            if !is_framed {
                return TranslatedRequest::LocalResponse(invalid_state_response(
                    &id,
                    "terminal.put_abort requires framed mode",
                    "send hello with {\"framed\": true} first",
                ));
            }
            let Some(upload_id) = params_obj
                .get("upload_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                return TranslatedRequest::LocalResponse(invalid_params_response(
                    &id,
                    "terminal.put_abort requires `upload_id`",
                ));
            };
            TranslatedRequest::UploadAction(UploadAction::Abort { id, upload_id })
        }

        // ---- Exec ----
        "exec" => {
            normalize_machine_only(&mut params_obj);
            match extract_argv(&mut params_obj, false) {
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
        "machine.remove" => {
            if !params_obj.contains_key("machine_id") {
                if let Some(v) = params_obj
                    .remove("name")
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
            if !params_obj.contains_key("offset_bytes") {
                if let Some(off) = params_obj.remove("offset") {
                    params_obj.insert("offset_bytes".to_string(), off);
                }
            }
            if !params_obj.contains_key("max_bytes") {
                if let Some(lim) = params_obj.remove("limit") {
                    params_obj.insert("max_bytes".to_string(), lim);
                }
            }
            TranslatedRequest::Forward {
                req: RpcRequest::new(id, "filesystem.read", Value::Object(params_obj)),
                kind: PendingRpcKind::FileRead,
            }
        }
        "file.write" => {
            normalize_machine_only(&mut params_obj);
            if !params_obj.contains_key("content_b64") {
                if let Some(text) = params_obj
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
                kind: PendingRpcKind::Passthrough,
            }
        }
        "file.edit" => {
            normalize_machine_only(&mut params_obj);
            // Support single-edit shorthand `{ path, old, new }` or `{ path, old_text, new_text }`
            if !params_obj.contains_key("edits") {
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
                kind: PendingRpcKind::Passthrough,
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
        if let PendingRpcKind::TerminalPutFinish { upload_id }
        | PendingRpcKind::TerminalPutAbort { upload_id } = kind
        {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&upload_id);
            }
        }
        return error_response_value(id.as_ref(), &err);
    }

    let result = resp.result.unwrap_or(Value::Null);
    let rewritten = match kind {
        PendingRpcKind::Hello { framed } => {
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("framed".to_string(), json!(framed));
            obj.insert("server".to_string(), json!("sheepcote"));
            if let Some(sv) = obj.get("server_version").cloned() {
                obj.entry("version".to_string()).or_insert(sv);
            }
            Value::Object(obj)
        }
        PendingRpcKind::ServerStatus => {
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("pid".to_string(), json!(std::process::id()));
            obj.insert("version".to_string(), json!(env!("CARGO_PKG_VERSION")));
            Value::Object(obj)
        }
        PendingRpcKind::TerminalRecord => add_terminal_id_alias(result),
        PendingRpcKind::TerminalList => {
            let items: Vec<Value> = result
                .get("items")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .cloned()
                        .map(add_terminal_id_alias)
                        .collect()
                })
                .unwrap_or_default();
            json!({
                "items": items.clone(),
                "terminals": items,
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
            let value: Value =
                serde_json::from_str(&raw_str).unwrap_or(Value::String(raw_str));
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
            if let (Some(channel), Some(st)) = (ch, conn_state) {
                st.lock().unwrap().event_channels.insert(channel);
            }
            json!({
                "subscribed": true,
                "channel": ch,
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
        PendingRpcKind::FileRead => {
            let content = decode_b64_lossy(result.get("content_b64").and_then(Value::as_str));
            let mut obj = result.as_object().cloned().unwrap_or_default();
            obj.insert("content".to_string(), Value::String(content));
            Value::Object(obj)
        }
        PendingRpcKind::TerminalPutBegin { machine } => {
            let upload_id = result
                .get("upload_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let channel = result
                .get("channel")
                .and_then(Value::as_u64)
                .map(|c| c as u32);
            if let (Some(ch), Some(st)) = (channel, conn_state) {
                if !upload_id.is_empty() {
                    st.lock()
                        .unwrap()
                        .uploads
                        .register(upload_id.clone(), ch, machine);
                }
            }
            json!({ "upload_id": upload_id })
        }
        PendingRpcKind::TerminalPutFinish { upload_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&upload_id);
            }
            result
        }
        PendingRpcKind::TerminalPutAbort { upload_id } => {
            if let Some(st) = conn_state {
                st.lock().unwrap().uploads.remove(&upload_id);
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

fn add_terminal_id_alias(mut val: Value) -> Value {
    if let Some(obj) = val.as_object_mut() {
        if let Some(tid) = obj.get("terminal_id").cloned() {
            obj.entry("id".to_string()).or_insert(tid);
        }
    }
    val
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
            "name": key,
            "version": version,
            "deleted": false,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::StoreDeleted {
            namespace,
            key,
            version,
        } if namespace == HERDR_DOC_NAMESPACE => json!({
            "type": "doc",
            "name": key,
            "version": version,
            "deleted": true,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::TerminalStatusChanged {
            machine_id,
            terminal_id,
            status,
            turn,
        } => json!({
            "type": "terminal.status",
            "machine": machine_id,
            "terminal_id": terminal_id,
            "id": terminal_id,
            "status": status,
            "turn": turn,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::TerminalExited {
            machine_id,
            terminal_id,
            exit_code,
            signal,
        } => json!({
            "type": "terminal.exited",
            "machine": machine_id,
            "terminal_id": terminal_id,
            "id": terminal_id,
            "exit_code": exit_code,
            "signal": signal,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::MachineConnectionChanged { machine_id, online } => json!({
            "type": "machine",
            "machine": machine_id,
            "online": online,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
        }),
        EventPayload::ResyncRequired {
            new_epoch_id,
            current_seq,
            dropped_count,
            affected_scopes,
        } => json!({
            "type": "resync_required",
            "new_epoch_id": new_epoch_id,
            "current_seq": current_seq,
            "dropped_count": dropped_count,
            "affected_scopes": affected_scopes,
            "epoch_id": env.epoch_id,
            "seq": env.seq,
            "timestamp_ms": env.timestamp_ms,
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

/// Wraps a translated `EventEnvelope` as a Ch 0 JSON-RPC 2.0 Notification for `herdr-core` clients.
pub fn translate_event_to_notification_bytes(env: &EventEnvelope) -> Option<Vec<u8>> {
    let notif = json!({
        "jsonrpc": JSONRPC_VERSION,
        "method": "events.notification",
        "params": translate_event_payload(env),
    });
    serde_json::to_vec(&notif).ok()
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
            "exec",
            "Run a non-PTY command on local or remote machine",
        ),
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
            "name": "terminal.put_begin",
            "summary": "Begin a framed chunked file upload to a terminal staging directory",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["terminal", "filename"], "properties": { "terminal": { "type": "string" }, "filename": { "type": "string" }, "size": { "type": "integer" }, "on": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "upload_id": { "type": "string" } } } }
        }),
        json!({
            "name": "terminal.put_chunk",
            "summary": "Send a base64-encoded chunk for an active terminal.put_* upload",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["upload_id", "data"], "properties": { "upload_id": { "type": "string" }, "data": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "ok": { "type": "boolean" }, "bytes_received": { "type": "integer" } } } }
        }),
        json!({
            "name": "terminal.put_finish",
            "summary": "Finalize a terminal.put_* upload and return the staged path",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["upload_id"], "properties": { "upload_id": { "type": "string" } } } }],
            "result": { "name": "result", "schema": { "type": "object", "properties": { "path": { "type": "string" }, "bytes_written": { "type": "integer" }, "sha256": { "type": "string" } } } }
        }),
        json!({
            "name": "terminal.put_abort",
            "summary": "Abort an active terminal.put_* upload",
            "paramStructure": "by-name",
            "params": [{ "name": "params", "required": true, "schema": { "type": "object", "required": ["upload_id"], "properties": { "upload_id": { "type": "string" } } } }],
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
/// Ch 0 protocol translation, `system.ping` local reply, `Ch >= 1` event-channel bridging,
/// read-path `64 KiB` frame slicing, and Phase 2 `terminal.put_*` upload bridging.
pub struct HerdrFramedTransport<S> {
    inner: S,
    max_stream_chunk_len: usize,
}

impl<S> HerdrFramedTransport<S> {
    pub fn new(inner: S, max_stream_chunk_len: usize) -> Self {
        Self {
            inner,
            max_stream_chunk_len,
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
            max_stream_chunk_len: self.max_stream_chunk_len,
        };
        let writer = HerdrFrameWriter {
            wire_out_tx,
            synthetic_rx_tx,
            state,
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
            RpcMessage::Request(req) => match translate_request(req, true) {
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
                        upload_id,
                        bytes,
                    } => {
                        let (ready_frames, total_received) = {
                            let mut st = self.state.lock().unwrap();
                            let Some(up) = st.uploads.get_mut(&upload_id) else {
                                drop(st);
                                self.send_direct_client_json(&not_found_response(
                                    &id,
                                    format!("upload_id `{upload_id}` not found"),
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
                                "bytes_received": total_received,
                            }
                        }));
                    }
                    UploadAction::Finish { id, upload_id } => {
                        let finish_info = {
                            let mut st = self.state.lock().unwrap();
                            let Some(up) = st.uploads.get_mut(&upload_id) else {
                                drop(st);
                                self.send_direct_client_json(&not_found_response(
                                    &id,
                                    format!("upload_id `{upload_id}` not found"),
                                ));
                                return;
                            };
                            let sha256 = up.current_sha256_hex();
                            let mut params = Map::new();
                            if let Some(ref m) = up.machine {
                                params.insert("machine".to_string(), json!(m));
                            }
                            params.insert("upload_id".to_string(), json!(upload_id));
                            params.insert("sha256".to_string(), json!(sha256));
                            let finish_req = RpcRequest::new(
                                id.clone(),
                                "filesystem.upload_finish",
                                Value::Object(params),
                            );
                            let finish_bytes = RpcMessage::Request(finish_req)
                                .to_vec()
                                .unwrap_or_default();
                            let finish_frame = Frame::data(0, finish_bytes);
                            up.deferred_finish = Some(finish_frame);
                            let frames = up.drain_ready_frames();
                            st.pending_rpcs.insert(
                                id,
                                PendingRpcKind::TerminalPutFinish {
                                    upload_id: upload_id.clone(),
                                },
                            );
                            frames
                        };
                        for f in finish_info {
                            self.local_queue.push_back(f);
                        }
                    }
                    UploadAction::Abort { id, upload_id } => {
                        let machine = {
                            let mut st = self.state.lock().unwrap();
                            let machine = st
                                .uploads
                                .get_mut(&upload_id)
                                .and_then(|u| u.machine.clone());
                            // Keep upload registered until `TerminalPutAbort` response returns
                            // so any `FrameKind::Close` emitted by `upload_abort` on the internal
                            // upload channel is cleanly swallowed and never leaked to the client.
                            st.pending_rpcs.insert(
                                id.clone(),
                                PendingRpcKind::TerminalPutAbort {
                                    upload_id: upload_id.clone(),
                                },
                            );
                            machine
                        };
                        let mut params = Map::new();
                        if let Some(m) = machine {
                            params.insert("machine".to_string(), json!(m));
                        }
                        params.insert("upload_id".to_string(), json!(upload_id));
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
            },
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
}

impl HerdrFrameWriter {
    fn send_wire(&self, frame: Frame) -> Result<()> {
        self.wire_out_tx
            .send(WireOutCmd::Frame(frame))
            .map_err(|_| anyhow::anyhow!("herdr wire writer closed"))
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
                        let now_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        let reply = RpcResponse::ok(req.id, json!({ "ts_ms": now_ms }));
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
                        let rewritten = translate_response(resp, kind, Some(&self.state));
                        let bytes = serde_json::to_vec(&rewritten)?;
                        return self.send_wire(Frame::data(0, bytes));
                    }
                    _ => {}
                }
            }
            return self.send_wire(frame);
        }

        // Intercept internal Hub `events.subscribe` channels (Ch >= 1 -> Ch 0 Notification + Credit)
        let is_event_ch = self
            .state
            .lock()
            .unwrap()
            .event_channels
            .contains(&frame.channel);
        if is_event_ch {
            match frame.kind {
                FrameKind::Data => {
                    let len = frame.payload.len() as u32;
                    if let Ok(env) = serde_json::from_slice::<EventEnvelope>(&frame.payload) {
                        if let Some(notif_bytes) = translate_event_to_notification_bytes(&env) {
                            self.send_wire(Frame::data(0, notif_bytes))?;
                        }
                    }
                    if len > 0 {
                        let _ = self
                            .synthetic_rx_tx
                            .send(Frame::credit(frame.channel, len));
                    }
                }
                FrameKind::Close => {
                    self.state
                        .lock()
                        .unwrap()
                        .event_channels
                        .remove(&frame.channel);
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
        let translated = translate_response(nf_resp, kind, None);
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
    }

    #[test]
    fn exec_decodes_base64_stdout_and_stderr() {
        let resp = RpcResponse::ok(
            RpcId::Number(5),
            json!({
                "exit_code": 0,
                "stdout_b64": base64::engine::general_purpose::STANDARD.encode(b"hello\n"),
                "stderr_b64": base64::engine::general_purpose::STANDARD.encode(b"warn\n"),
                "truncated": false
            }),
        );
        let out = translate_response(resp, PendingRpcKind::Exec, None);
        assert_eq!(out["result"]["exit_code"], 0);
        assert_eq!(out["result"]["stdout"], "hello\n");
        assert_eq!(out["result"]["stderr"], "warn\n");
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
        let reply_frame = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            reader.next_frame(),
        )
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
