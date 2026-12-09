//! OpenRPC 1.x contract registry & schema compatibility checker.
//!
//! Strictly contains protocol method schemas & error codes; runtime concurrency
//! tiers (`Immediate` / `LongWait`) are owned by `sheepcote-runtime`.

use crate::methods::*;
use crate::rpc::{ErrorKind, RequestMeta};
use schemars::gen::SchemaSettings;
use schemars::JsonSchema;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

/// Protocol metadata for a single OpenRPC method.
#[derive(Debug, Clone)]
pub struct MethodDescriptor {
    pub name: &'static str,
    pub summary: &'static str,
    pub params_schema: Value,
    pub result_schema: Value,
    pub errors: Vec<ErrorKind>,
    pub is_notification: bool,
}

pub(crate) fn schema_for<T: JsonSchema>() -> Value {
    let settings = SchemaSettings::draft07().with(|s| {
        s.inline_subschemas = false;
    });
    let gen = settings.into_generator();
    let root = gen.into_root_schema_for::<T>();
    serde_json::to_value(root).expect("schema serialization should never fail")
}

fn desc<P: JsonSchema, R: JsonSchema>(
    name: &'static str,
    summary: &'static str,
    errors: Vec<ErrorKind>,
) -> MethodDescriptor {
    MethodDescriptor {
        name,
        summary,
        params_schema: schema_for::<P>(),
        result_schema: schema_for::<R>(),
        errors,
        is_notification: false,
    }
}

/// Returns the complete registry of all 8 kernel namespaces + `rpc.discover`.
pub fn all_method_descriptors() -> Vec<MethodDescriptor> {
    use ErrorKind::*;
    vec![
        // ---- system ----
        desc::<HelloParams, HelloResult>(
            "system.hello",
            "Negotiate protocol generation, framing mode, and capability flags",
            vec![InvalidParams],
        ),
        desc::<PingParams, PingResult>(
            "system.ping",
            "Bidirectional 15-second keepalive heartbeat on Channel 0",
            vec![],
        ),
        desc::<DiscoverParams, Value>(
            "rpc.discover",
            "Return the live OpenRPC 1.x specification document",
            vec![],
        ),
        desc::<StatusParams, StatusResult>(
            "system.status",
            "Return process role, uptime, and active session/tunnel/terminal counts",
            vec![Unauthorized, Forbidden],
        ),
        desc::<ReloadParams, ReloadResult>(
            "system.reload",
            "Hot-reload quotas and sandbox settings from disk without overwriting redb principals",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<InspectParams, InspectResult>(
            "system.inspect",
            "Typed operational health, relay buffer, lease, and GC pending summary (admin only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalUpsertParams, PrincipalUpsertResult>(
            "system.principal_upsert",
            "Create or update an authoritative principal record (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalRevokeParams, PrincipalRevokeResult>(
            "system.principal_revoke",
            "Revoke a principal and immediately evict all its active sessions (admin only)",
            vec![NotFound, Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalListParams, PrincipalListResult>(
            "system.principal_list",
            "List principals with redacted token_hashes (admin only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<TokenCreateParams, TokenCreateResult>(
            "system.token_create",
            "Issue a short-lived one-time node enrollment token (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        // ---- terminal ----
        desc::<TerminalRunParams, TerminalRecord>(
            "terminal.run",
            "Spawn a managed interactive PTY session via node holder daemon",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, QuotaExceeded, Unavailable],
        ),
        desc::<TerminalListParams, TerminalListResult>(
            "terminal.list",
            "List active PTY terminals visible to the caller",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalGetParams, TerminalRecord>(
            "terminal.get",
            "Fetch metadata for a single PTY terminal",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalReadParams, TerminalReadResult>(
            "terminal.read",
            "Read rendered screen/scrollback text and OSC 7501 status",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalSendParams, TerminalSendResult>(
            "terminal.send",
            "Send text input with human-activity and OSC 7501 blocked conflict checks",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Blocked, Busy, Unavailable],
        ),
        desc::<TerminalKeysParams, TerminalKeysResult>(
            "terminal.keys",
            "Send named control/navigation keystrokes to a PTY terminal",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalIdParams, TerminalOkResult>(
            "terminal.interrupt",
            "Send interrupt signal (SIGINT / ConPTY ETX 0x03) to terminal foreground group",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalWaitParams, TerminalWaitResult>(
            "terminal.wait",
            "Wait until an explicit terminal predicate matches or timeout expires",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalIdParams, TerminalOkResult>(
            "terminal.kill",
            "Terminate a PTY terminal and its entire child process tree",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalLabelParams, TerminalRecord>(
            "terminal.label",
            "Update key-value labels on an active PTY terminal",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalReportStatusParams, TerminalOkResult>(
            "terminal.report_status",
            "Side-channel status update fallback when ConPTY filters custom OSC 7501",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalAttachParams, TerminalAttachResult>(
            "terminal.attach",
            "Attach a framed binary channel (Ch >= 1) to a live PTY stream",
            vec![Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
        // ---- filesystem ----
        desc::<FilesystemReadParams, FilesystemReadResult>(
            "filesystem.read",
            "Read up to 1 MiB of file bytes (base64 encoded) within worker sandbox roots",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemWriteParams, FilesystemWriteResult>(
            "filesystem.write",
            "Atomically write base64 content to a file within worker sandbox roots",
            vec![InvalidParams, Unauthorized, Forbidden, Unavailable],
        ),
        desc::<FilesystemEditParams, FilesystemEditResult>(
            "filesystem.edit",
            "Apply ordered exact-once find/replace edits atomically",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemUploadBeginParams, FilesystemUploadBeginResult>(
            "filesystem.upload_begin",
            "Begin a framed streaming upload to a path or terminal staging directory",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, QuotaExceeded, Busy, Unavailable],
        ),
        desc::<FilesystemUploadFinishParams, FilesystemUploadFinishResult>(
            "filesystem.upload_finish",
            "Wait on stream completion barrier, verify SHA-256, and commit upload",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemUploadAbortParams, FilesystemAbortResult>(
            "filesystem.upload_abort",
            "Abort an in-flight filesystem upload and remove temporary staging file",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemDownloadBeginParams, FilesystemDownloadBeginResult>(
            "filesystem.download_begin",
            "Begin a framed streaming download of a file over Ch >= 1",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
        desc::<FilesystemDownloadAbortParams, FilesystemAbortResult>(
            "filesystem.download_abort",
            "Abort an active streaming download channel",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        // ---- store ----
        desc::<StoreListParams, StoreListResult>(
            "store.list",
            "List non-tombstoned objects in a store namespace with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<StoreGetParams, StoreGetResult>(
            "store.get",
            "Fetch metadata and inline payload (<= 1 MiB); supports msg_id implicit attachment auth",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<StorePutParams, StoreObjectMeta>(
            "store.put",
            "Put a small object with optional optimistic version check and TTL",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, QuotaExceeded, Busy, Internal],
        ),
        desc::<StoreDeleteParams, StoreDeleteResult>(
            "store.delete",
            "Delete a store key with 7-day tombstone retention",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, Internal],
        ),
        desc::<StoreStreamPutBeginParams, StoreStreamPutBeginResult>(
            "store.stream_put_begin",
            "Begin a framed streaming upload to Hub content-addressed blob storage",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, QuotaExceeded, Busy],
        ),
        desc::<StoreStreamPutFinishParams, StoreObjectMeta>(
            "store.stream_put_finish",
            "Wait on stream barrier, verify SHA-256, move blob off-actor, and commit metadata",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Unavailable, Internal],
        ),
        desc::<StoreStreamPutAbortParams, StoreAbortResult>(
            "store.stream_put_abort",
            "Abort an in-flight store streaming upload",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<StoreStreamGetBeginParams, StoreStreamGetBeginResult>(
            "store.stream_get_begin",
            "Begin a framed streaming download from Hub store; supports msg_id implicit read auth",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy],
        ),
        desc::<StoreStreamGetAbortParams, StoreAbortResult>(
            "store.stream_get_abort",
            "Abort an active store streaming download channel",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        // ---- agent ----
        desc::<AgentRegisterParams, AgentRecord>(
            "agent.register",
            "Register or update a logical agent owned by the calling principal",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, Busy, Internal],
        ),
        desc::<AgentUnregisterParams, AgentUnregisterResult>(
            "agent.unregister",
            "Unregister an agent (Conflict on pending inbox tasks unless force=true)",
            vec![Unauthorized, Forbidden, NotFound, Conflict, Internal],
        ),
        desc::<AgentHeartbeatParams, AgentHeartbeatResult>(
            "agent.heartbeat",
            "Update in-memory agent presence and last_seen_ms without disk write",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<AgentGetParams, AgentRecord>(
            "agent.get",
            "Retrieve a logical agent record",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<AgentListParams, AgentListResult>(
            "agent.list",
            "List logical agents filtered by labels, machine, or online presence",
            vec![Unauthorized, Forbidden],
        ),
        desc::<AgentProfileListParams, AgentProfileListResult>(
            "agent.profile_list",
            "List configured managed agent profiles and probed capabilities on a target machine",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<AgentSessionOpenParams, AgentSessionRecord>(
            "agent.session_open",
            "Create a managed agent session record on Hub (deferred process launch)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, Internal],
        ),
        desc::<AgentSessionForkParams, AgentSessionRecord>(
            "agent.session_fork",
            "Fork an existing managed agent session immediately on Worker via ACP session/fork",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Conflict,
                Busy,
                UnsupportedMode,
                Unavailable,
                Internal,
            ],
        ),
        desc::<AgentSessionGetParams, AgentSessionRecord>(
            "agent.session_get",
            "Retrieve a managed agent session record with live active turn summary",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<AgentSessionListParams, AgentSessionListResult>(
            "agent.session_list",
            "List managed agent sessions visible to the caller with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<AgentSessionCloseParams, AgentSessionCloseResult>(
            "agent.session_close",
            "Close a managed agent session and release Worker process pool & turn buffers",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<AgentTurnStartParams, AgentTurnStartResult>(
            "agent.turn_start",
            "Submit an asynchronous agent turn prompt on Worker (idempotent, non-blocking)",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                Conflict,
                Busy,
                Unavailable,
                Internal,
            ],
        ),
        desc::<AgentTurnAttachParams, AgentTurnAttachResult>(
            "agent.turn_attach",
            "Attach a reconnectable bidirectional framed Ch >= 1 stream to an agent turn",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                UnsupportedMode,
                Busy,
                Unavailable,
            ],
        ),
        desc::<AgentTurnCancelParams, AgentTurnCancelResult>(
            "agent.turn_cancel",
            "Request graceful cancellation of an active agent turn",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        // ---- inbox ----
        desc::<InboxSendParams, InboxSendResult>(
            "inbox.send",
            "Send a leased async message with attachment verification, hop/fanout/rate breakers",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, QuotaExceeded, RateLimited],
        ),
        desc::<InboxPollParams, InboxPollResult>(
            "inbox.poll",
            "Long-poll for the next visible queued message and acquire a lease",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound],
        ),
        desc::<InboxAckParams, InboxLeaseResult>(
            "inbox.ack",
            "Acknowledge a delivered message with matching lease_id",
            vec![Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxHoldParams, InboxLeaseResult>(
            "inbox.hold",
            "Extend an active lease up to 300s per call (24h total cap)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, QuotaExceeded],
        ),
        desc::<InboxReleaseParams, InboxReleaseResult>(
            "inbox.release",
            "Release a leased message back to queued with exponential visibility backoff",
            vec![Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxReplyParams, InboxStateResult>(
            "inbox.reply",
            "Complete a leased message with reply payload and verified attachments",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxFailParams, InboxStateResult>(
            "inbox.fail",
            "Mark a leased message as failed with reason and move to archive",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxGetParams, InboxMessage>(
            "inbox.get",
            "Fetch an inbox message by msg_id (automatically falls back to inbox_archive)",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<InboxListParams, InboxListResult>(
            "inbox.list",
            "List active and optionally archived inbox messages with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden],
        ),
        desc::<InboxCancelParams, InboxCancelResult>(
            "inbox.cancel",
            "Cancel a queued message immediately or request cancellation on a leased message",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        // ---- events ----
        desc::<EventsSubscribeParams, EventsSubscribeResult>(
            "events.subscribe",
            "Subscribe to real-time filtered EventEnvelope stream on Ch >= 1",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, Busy],
        ),
        desc::<EventsPollParams, EventsPollResult>(
            "events.poll",
            "Long-poll for events after an (epoch_id, seq) cursor",
            vec![InvalidParams, Unauthorized, Forbidden],
        ),
        MethodDescriptor {
            name: "events.emit",
            summary: "Internal Ch 0 notification from authenticated role=node worker tunnels",
            params_schema: schema_for::<EventsEmitParams>(),
            result_schema: json!({ "type": "null" }),
            errors: vec![Unauthorized, Forbidden, InvalidParams],
            is_notification: true,
        },
        // ---- machine ----
        desc::<MachineAddParams, MachineRecord>(
            "machine.add",
            "Register a --via external pipe machine node (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, Busy, Internal],
        ),
        desc::<MachineListParams, MachineListResult>(
            "machine.list",
            "List machines visible to the calling principal",
            vec![Unauthorized, Forbidden],
        ),
        desc::<MachineRemoveParams, MachineRemoveResult>(
            "machine.remove",
            "Remove a --via machine node and stop its supervisor (admin only)",
            vec![Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<MachineRegisterTunnelParams, MachineRegisterTunnelResult>(
            "machine.register_tunnel",
            "Register an outbound reverse tunnel and reconcile active_terminal_ids",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<MachineExecParams, MachineExecResult>(
            "machine.exec",
            "Execute a non-interactive command within worker sandbox prefixes (512 KiB capture cap)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<MachineExecStreamParams, MachineExecStreamResult>(
            "machine.exec_stream",
            "Execute a command with byte-transparent framed Ch >= 1 stdio (and optional Stderr frame)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
    ]
}

/// Generates the deterministic OpenRPC 1.2.6 specification JSON document.
pub fn generate_openrpc_document() -> Value {
    let methods: Vec<Value> = all_method_descriptors()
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
                        "required": !m.is_notification,
                        "schema": m.params_schema
                    }
                ],
                "result": {
                    "name": "result",
                    "schema": m.result_schema
                },
                "errors": errors,
                "x-notification": m.is_notification
            })
        })
        .collect();

    json!({
        "openrpc": "1.2.6",
        "info": {
            "title": "sheepcote OpenRPC Control Plane",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Dual-stack (SSH + WebSocket) cross-platform Rust multi-agent runtime contract"
        },
        "methods": methods,
        "components": {
            "schemas": {
                "RequestMeta": schema_for::<RequestMeta>(),
                "ErrorKind": schema_for::<ErrorKind>(),
                "EventEnvelope": schema_for::<EventEnvelope>(),
                "EventPayload": schema_for::<EventPayload>(),
                "AgentTurnStreamEnvelope": schema_for::<AgentTurnStreamEnvelope>(),
                "AgentTurnClientFrame": schema_for::<AgentTurnClientFrame>()
            }
        }
    })
}

/// Validates that `current` does not introduce breaking changes relative to `released`.
///
/// Checks:
/// 1. Every method present in `released` still exists in `current`.
/// 2. No previously required request parameter field was dropped or newly added as required.
/// 3. No previously guaranteed response property was removed.
pub fn schema_is_backward_compatible(released: &Value, current: &Value) -> Result<(), Vec<String>> {
    let mut violations = Vec::new();

    let released_methods = index_methods(released);
    let current_methods = index_methods(current);

    for (name, rel_method) in &released_methods {
        let Some(cur_method) = current_methods.get(name) else {
            violations.push(format!("removed method `{name}`"));
            continue;
        };

        // Check params schema: newly required properties are breaking for older clients.
        let rel_param_schema = rel_method
            .pointer("/params/0/schema")
            .unwrap_or(&Value::Null);
        let cur_param_schema = cur_method
            .pointer("/params/0/schema")
            .unwrap_or(&Value::Null);

        let rel_req = required_set(rel_param_schema);
        let cur_req = required_set(cur_param_schema);
        for added_req in &cur_req {
            if !rel_req.contains(added_req) {
                violations.push(format!(
                    "method `{name}` added new required param `{added_req}`"
                ));
            }
        }

        // Check result schema: removing previously returned properties is breaking.
        let rel_res_props =
            property_keys(rel_method.pointer("/result/schema").unwrap_or(&Value::Null));
        let cur_res_props =
            property_keys(cur_method.pointer("/result/schema").unwrap_or(&Value::Null));
        for old_prop in &rel_res_props {
            if !cur_res_props.contains(old_prop) {
                violations.push(format!(
                    "method `{name}` removed result property `{old_prop}`"
                ));
            }
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

fn index_methods(doc: &Value) -> BTreeMap<String, &Value> {
    let mut map = BTreeMap::new();
    if let Some(arr) = doc.get("methods").and_then(|v| v.as_array()) {
        for m in arr {
            if let Some(name) = m.get("name").and_then(|v| v.as_str()) {
                map.insert(name.to_string(), m);
            }
        }
    }
    map
}

fn required_set(schema: &Value) -> Vec<String> {
    schema
        .get("required")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn property_keys(schema: &Value) -> Vec<String> {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|m: &Map<String, Value>| m.keys().cloned().collect())
        .unwrap_or_default()
}
