//! Independent OpenRPC 1.2.6 document generator for the `herdr-core` Generation 1
//! compatibility protocol (`schema/herdr.openrpc.json`).
//!
//! Strictly decoupled from `sheepcote_proto::openrpc::generate_openrpc_document()`:
//! all 31 public core methods and shared `components.schemas` are derived directly
//! from `sheepcote_proto::herdr::{methods, types}`.

use crate::herdr::methods::*;
use crate::herdr::types::{
    HerdrCoreInfo, HerdrErrorData, HerdrErrorKind, HerdrEvent, HerdrTerminal,
    HerdrTerminalForeground, HerdrTerminalStatus,
};
use crate::herdr::HERDR_SCHEMA_VERSION;
use crate::openrpc::schema_for;
use schemars::JsonSchema;
use serde_json::{json, Value};

/// Protocol metadata for a single public `herdr-core` OpenRPC method.
#[derive(Debug, Clone)]
pub struct HerdrMethodDescriptor {
    pub name: &'static str,
    pub summary: &'static str,
    pub params_schema: Value,
    pub result_schema: Value,
    pub errors: Vec<HerdrErrorKind>,
}

fn desc<P: JsonSchema, R: JsonSchema>(
    name: &'static str,
    summary: &'static str,
    errors: Vec<HerdrErrorKind>,
) -> HerdrMethodDescriptor {
    HerdrMethodDescriptor {
        name,
        summary,
        params_schema: schema_for::<P>(),
        result_schema: schema_for::<R>(),
        errors,
    }
}

/// Returns the authoritative registry of all 31 public `herdr-core` Generation 1 core methods.
///
/// Both `schema/herdr.openrpc.json` (`rpc.discover` / `sheepcote herdr-schema`) and
/// the `methods` array advertised in `hello` responses are derived directly from this registry.
pub fn herdr_method_descriptors() -> Vec<HerdrMethodDescriptor> {
    use HerdrErrorKind::*;
    vec![
        // ---- Handshake, status & discovery ----
        desc::<HerdrHelloParams, HerdrHelloResult>(
            "hello",
            "Negotiate herdr-core protocol generation and optional 9-byte framed upgrade",
            vec![InvalidParams],
        ),
        desc::<HerdrEmptyParams, HerdrServerStatusResult>(
            "server.status",
            "Return server identity, uptime, and live terminal summary",
            vec![Unauthorized, Forbidden],
        ),
        // ---- Terminals ----
        desc::<HerdrTerminalRunParams, HerdrTerminal>(
            "terminal.run",
            "Spawn a managed interactive PTY terminal session",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                QuotaExceeded,
                Unavailable,
            ],
        ),
        desc::<HerdrEmptyParams, HerdrTemplatesListResult>(
            "templates.list",
            "List configured agent templates",
            vec![],
        ),
        desc::<HerdrTerminalListParams, HerdrTerminalListResult>(
            "terminal.list",
            "List active PTY terminals visible to the caller",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<HerdrTerminalTargetParams, HerdrTerminal>(
            "terminal.get",
            "Fetch metadata for a single PTY terminal",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalTargetParams, HerdrTerminal>(
            "terminal.kill",
            "Terminate a PTY terminal and its child process tree",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalTargetParams, HerdrTerminalRmResult>(
            "terminal.rm",
            "Remove a terminal (idempotent if already removed)",
            vec![InvalidParams, Unauthorized, Forbidden, Unavailable],
        ),
        desc::<HerdrTerminalKeepParams, HerdrTerminal>(
            "terminal.keep",
            "Toggle keep-alive recovery metadata on a terminal",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalLabelParams, HerdrTerminal>(
            "terminal.label",
            "Update key-value labels on an active PTY terminal",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalReadParams, HerdrTerminalReadResult>(
            "terminal.read",
            "Read rendered screen or scrollback text from a PTY terminal",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalAttachParams, HerdrTerminalAttachResult>(
            "terminal.attach",
            "Attach a framed binary channel (Ch >= 1) to a live PTY stream",
            vec![
                InvalidParams,
                InvalidState,
                Unauthorized,
                Forbidden,
                NotFound,
                Busy,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalSendParams, HerdrTerminalSendResult>(
            "terminal.send",
            "Submit text input to a PTY terminal with conflict avoidance",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Blocked,
                Busy,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalWaitParams, HerdrTerminalWaitResult>(
            "terminal.wait",
            "Wait until a terminal predicate matches or timeout expires",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalKeysParams, HerdrTerminalKeysResult>(
            "terminal.keys",
            "Send named control or navigation keystrokes to a PTY terminal",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalTargetParams, HerdrTerminalInterruptResult>(
            "terminal.interrupt",
            "Send interrupt signal to a terminal foreground process group",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalPutBeginParams, HerdrTerminalPutBeginResult>(
            "terminal.put_begin",
            "Begin a framed chunked file upload to a terminal staging directory",
            vec![
                InvalidParams,
                InvalidState,
                Unauthorized,
                Forbidden,
                QuotaExceeded,
                Busy,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalPutChunkParams, HerdrTerminalPutChunkResult>(
            "terminal.put_chunk",
            "Send a base64-encoded chunk for an active terminal.put_* upload",
            vec![InvalidParams, InvalidState, NotFound],
        ),
        desc::<HerdrTerminalPutTransferParams, HerdrTerminalPutFinishResult>(
            "terminal.put_finish",
            "Finalize a terminal.put_* upload and return the staged path",
            vec![
                InvalidParams,
                InvalidState,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrTerminalPutTransferParams, HerdrTerminalPutAbortResult>(
            "terminal.put_abort",
            "Abort an active terminal.put_* upload",
            vec![
                InvalidParams,
                InvalidState,
                Unauthorized,
                Forbidden,
                NotFound,
            ],
        ),
        // ---- Exec & Files ----
        desc::<HerdrMachineExecParams, HerdrMachineExecResult>(
            "machine.exec",
            "Execute a non-interactive command on local or remote machine",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrFileReadParams, HerdrFileReadResult>(
            "file.read",
            "Read a file within worker sandbox roots with optional 1-based line slicing",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        desc::<HerdrFileWriteParams, HerdrFileWriteResult>(
            "file.write",
            "Atomically write base64 or UTF-8 content to a file within worker sandbox roots",
            vec![InvalidParams, Unauthorized, Forbidden, Unavailable],
        ),
        desc::<HerdrFileEditParams, HerdrFileEditResult>(
            "file.edit",
            "Apply ordered exact-once find/replace text edits atomically",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Unavailable,
            ],
        ),
        // ---- Docs & Events ----
        desc::<HerdrDocGetParams, HerdrDocGetResult>(
            "doc.get",
            "Read an opaque JSON document and its monotonic CAS version",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<HerdrDocSetParams, HerdrDocSetResult>(
            "doc.set",
            "Atomically write a JSON document with optimistic CAS version check",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                Conflict,
                QuotaExceeded,
                Busy,
                Internal,
            ],
        ),
        desc::<HerdrEventsSubscribeParams, HerdrEventsSubscribeResult>(
            "events.subscribe",
            "Subscribe to real-time herdr-core event stream on a framed Ch >= 1 channel",
            vec![InvalidParams, InvalidState, Unauthorized, Forbidden, Busy],
        ),
        // ---- Machines & Discovery ----
        desc::<HerdrMachineAddParams, HerdrMachineRecord>(
            "machine.add",
            "Register a --via external pipe machine node (admin only)",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                Conflict,
                Busy,
                Internal,
            ],
        ),
        desc::<HerdrEmptyParams, HerdrMachineListResult>(
            "machine.list",
            "List machines visible to the calling principal",
            vec![Unauthorized, Forbidden],
        ),
        desc::<HerdrMachineRemoveParams, HerdrMachineRemoveResult>(
            "machine.remove",
            "Remove a --via machine node and stop its supervisor (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<HerdrEmptyParams, Value>(
            "rpc.discover",
            "Return the independent herdr-core compatible OpenRPC 1.2.6 specification document",
            vec![],
        ),
    ]
}

/// Returns the ordered list of all 31 public `herdr-core` method names derived directly
/// from `herdr_method_descriptors()`.
pub fn herdr_public_method_names() -> Vec<&'static str> {
    herdr_method_descriptors()
        .into_iter()
        .map(|m| m.name)
        .collect()
}

/// Generates the deterministic independent OpenRPC 1.2.6 specification document for the
/// `herdr-core` Generation 1 compatibility protocol (`schema/herdr.openrpc.json`).
pub fn generate_herdr_openrpc_document() -> Value {
    let methods: Vec<Value> = herdr_method_descriptors()
        .into_iter()
        .map(|m| {
            let errors: Vec<Value> = m
                .errors
                .iter()
                .map(|kind| {
                    json!({
                        "code": kind.rpc_code(),
                        "message": kind.as_str(),
                        "data": {
                            "kind": kind.as_str(),
                            "retryable": kind.default_retryable()
                        }
                    })
                })
                .collect();

            json!({
                "name": m.name,
                "summary": m.summary,
                "paramStructure": "by-name",
                "params": [
                    {
                        "name": "params",
                        "required": true,
                        "schema": m.params_schema
                    }
                ],
                "result": {
                    "name": "result",
                    "schema": m.result_schema
                },
                "errors": errors
            })
        })
        .collect();

    json!({
        "openrpc": "1.2.6",
        "info": {
            "title": "sheepcote herdr-core Compatible OpenRPC API",
            "version": HERDR_SCHEMA_VERSION,
            "description": "Independent herdr-core Generation 1 compatible wire contract backed by sheepcote"
        },
        "methods": methods,
        "components": {
            "schemas": {
                "HerdrCoreInfo": schema_for::<HerdrCoreInfo>(),
                "HerdrTerminal": schema_for::<HerdrTerminal>(),
                "HerdrTerminalStatus": schema_for::<HerdrTerminalStatus>(),
                "HerdrTerminalForeground": schema_for::<HerdrTerminalForeground>(),
                "HerdrErrorKind": schema_for::<HerdrErrorKind>(),
                "HerdrErrorData": schema_for::<HerdrErrorData>(),
                "HerdrEvent": schema_for::<HerdrEvent>()
            }
        }
    })
}
