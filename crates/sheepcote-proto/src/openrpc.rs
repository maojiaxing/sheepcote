//! OpenRPC 1.x contract registry & schema compatibility checker.
//!
//! Strictly contains protocol method schemas & error codes; runtime concurrency
//! tiers (`Immediate` / `LongWait`) are owned by `sheepcote-runtime`.

use crate::methods::*;
use crate::rpc::{ErrorKind, RequestMeta};
use schemars::gen::{SchemaGenerator, SchemaSettings};
use schemars::JsonSchema;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The 8 orthogonal kernel namespaces in `schema/current/<namespace>.json`.
pub const OPENRPC_NAMESPACES: &[&str] = &[
    "system",
    "terminal",
    "filesystem",
    "store",
    "agent",
    "inbox",
    "events",
    "machine",
];

fn method_namespace(method_name: &str) -> &'static str {
    if method_name == "rpc.discover" {
        return "system";
    }
    let prefix = method_name.split('.').next().unwrap_or("system");
    OPENRPC_NAMESPACES
        .iter()
        .copied()
        .find(|ns| *ns == prefix)
        .unwrap_or("system")
}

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

/// Standalone root schema generator (kept for independent `herdr` OpenRPC generation).
#[cfg(feature = "herdr")]
pub(crate) fn schema_for<T: JsonSchema>() -> Value {
    let settings = SchemaSettings::draft07().with(|s| {
        s.inline_subschemas = false;
    });
    let gen = settings.into_generator();
    let root = gen.into_root_schema_for::<T>();
    serde_json::to_value(root).expect("schema serialization should never fail")
}

fn shared_schema_generator() -> SchemaGenerator {
    SchemaSettings::draft07()
        .with(|s| {
            s.inline_subschemas = false;
            s.definitions_path = "#/components/schemas/".to_string();
        })
        .into_generator()
}

fn ref_schema_for<T: JsonSchema>(gen: &mut SchemaGenerator) -> Value {
    let sub = gen.subschema_for::<T>();
    serde_json::to_value(sub).expect("schema serialization should never fail")
}

fn desc<P: JsonSchema, R: JsonSchema>(
    gen: &mut SchemaGenerator,
    name: &'static str,
    summary: &'static str,
    errors: Vec<ErrorKind>,
) -> MethodDescriptor {
    MethodDescriptor {
        name,
        summary,
        params_schema: ref_schema_for::<P>(gen),
        result_schema: ref_schema_for::<R>(gen),
        errors,
        is_notification: false,
    }
}

/// Returns the complete registry of all 8 kernel namespaces + `rpc.discover`.
pub fn all_method_descriptors() -> Vec<MethodDescriptor> {
    build_openrpc_registry().0
}

fn build_openrpc_registry() -> (Vec<MethodDescriptor>, BTreeMap<String, Value>) {
    use ErrorKind::*;
    let mut gen = shared_schema_generator();
    let exec_errors = || {
        vec![
            InvalidParams,
            Unauthorized,
            Forbidden,
            UnsupportedMode,
            Conflict,
            Busy,
            NotFound,
            Unavailable,
            RateLimited,
        ]
    };
    let methods = vec![
        // ---- system ----
        desc::<HelloParams, HelloResult>(
            &mut gen,
            "system.hello",
            "Negotiate protocol generation, framing mode, and capability flags",
            vec![InvalidParams],
        ),
        desc::<PingParams, PingResult>(
            &mut gen,
            "system.ping",
            "Bidirectional 15-second keepalive heartbeat on Channel 0",
            vec![],
        ),
        desc::<DiscoverParams, Value>(
            &mut gen,
            "rpc.discover",
            "Return the live OpenRPC 1.x specification document",
            vec![],
        ),
        desc::<StatusParams, StatusResult>(
            &mut gen,
            "system.status",
            "Return process role, uptime, and active session/tunnel/terminal counts",
            vec![Unauthorized, Forbidden],
        ),
        desc::<ReloadParams, ReloadResult>(
            &mut gen,
            "system.reload",
            "Hot-reload quotas and sandbox settings from disk without overwriting redb principals",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<DrainParams, DrainResult>(
            &mut gen,
            "system.drain",
            "Stop accepting new work and report active in-flight operations (local Supervisor only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<ResumeParams, ResumeResult>(
            &mut gen,
            "system.resume",
            "Resume accepting new work after an aborted drain (local Supervisor only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<ShutdownParams, ShutdownResult>(
            &mut gen,
            "system.shutdown",
            "Initiate graceful service shutdown (local Supervisor only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<InspectParams, InspectResult>(
            &mut gen,
            "system.inspect",
            "Typed operational health, relay buffer, lease, and GC pending summary (admin only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalUpsertParams, PrincipalUpsertResult>(
            &mut gen,
            "system.principal_upsert",
            "Create or update an authoritative principal record (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalRevokeParams, PrincipalRevokeResult>(
            &mut gen,
            "system.principal_revoke",
            "Revoke a principal and immediately evict all its active sessions (admin only)",
            vec![NotFound, Unauthorized, Forbidden, Internal],
        ),
        desc::<PrincipalListParams, PrincipalListResult>(
            &mut gen,
            "system.principal_list",
            "List principals with redacted token_hashes (admin only)",
            vec![Unauthorized, Forbidden, Internal],
        ),
        desc::<TokenCreateParams, TokenCreateResult>(
            &mut gen,
            "system.token_create",
            "Issue a short-lived one-time node enrollment token (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        // ---- terminal ----
        desc::<TerminalRunParams, TerminalRecord>(
            &mut gen,
            "terminal.run",
            "Spawn a managed interactive PTY session via node holder daemon",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, QuotaExceeded, Unavailable],
        ),
        desc::<TerminalListParams, TerminalListResult>(
            &mut gen,
            "terminal.list",
            "List active PTY terminals visible to the caller",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalGetParams, TerminalRecord>(
            &mut gen,
            "terminal.get",
            "Fetch metadata for a single PTY terminal",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalReadParams, TerminalReadResult>(
            &mut gen,
            "terminal.read",
            "Read rendered screen/scrollback text and OSC 7501 status",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalSendParams, TerminalSendResult>(
            &mut gen,
            "terminal.send",
            "Send text input with human-activity and OSC 7501 blocked conflict checks",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Blocked, Busy, Unavailable],
        ),
        desc::<TerminalKeysParams, TerminalKeysResult>(
            &mut gen,
            "terminal.keys",
            "Send named control/navigation keystrokes to a PTY terminal",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalIdParams, TerminalOkResult>(
            &mut gen,
            "terminal.interrupt",
            "Send interrupt signal (SIGINT / ConPTY ETX 0x03) to terminal foreground group",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalWaitParams, TerminalWaitResult>(
            &mut gen,
            "terminal.wait",
            "Wait until an explicit terminal predicate matches or timeout expires",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalIdParams, TerminalOkResult>(
            &mut gen,
            "terminal.kill",
            "Terminate a PTY terminal and its entire child process tree",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalLabelParams, TerminalRecord>(
            &mut gen,
            "terminal.label",
            "Update key-value labels on an active PTY terminal",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalReportStatusParams, TerminalOkResult>(
            &mut gen,
            "terminal.report_status",
            "Side-channel status update fallback when ConPTY filters custom OSC 7501",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<TerminalAttachParams, TerminalAttachResult>(
            &mut gen,
            "terminal.attach",
            "Attach a framed binary channel (Ch >= 1) to a live PTY stream",
            vec![Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
        // ---- filesystem ----
        desc::<FilesystemReadParams, FilesystemReadResult>(
            &mut gen,
            "filesystem.read",
            "Read up to 1 MiB of file bytes (base64 encoded) within worker sandbox roots",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemWriteParams, FilesystemWriteResult>(
            &mut gen,
            "filesystem.write",
            "Atomically write base64 content to a file within worker sandbox roots",
            vec![InvalidParams, Unauthorized, Forbidden, Unavailable],
        ),
        desc::<FilesystemEditParams, FilesystemEditResult>(
            &mut gen,
            "filesystem.edit",
            "Apply ordered exact-once find/replace edits atomically",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemUploadBeginParams, FilesystemUploadBeginResult>(
            &mut gen,
            "filesystem.upload_begin",
            "Begin a framed streaming upload to a path or terminal staging directory",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, QuotaExceeded, Busy, Unavailable],
        ),
        desc::<FilesystemUploadFinishParams, FilesystemUploadFinishResult>(
            &mut gen,
            "filesystem.upload_finish",
            "Wait on stream completion barrier, verify SHA-256, and commit upload",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemUploadAbortParams, FilesystemAbortResult>(
            &mut gen,
            "filesystem.upload_abort",
            "Abort an in-flight filesystem upload and remove temporary staging file",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<FilesystemDownloadBeginParams, FilesystemDownloadBeginResult>(
            &mut gen,
            "filesystem.download_begin",
            "Begin a framed streaming download of a file over Ch >= 1",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
        desc::<FilesystemDownloadAbortParams, FilesystemAbortResult>(
            &mut gen,
            "filesystem.download_abort",
            "Abort an active streaming download channel",
            vec![Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        // ---- store ----
        desc::<StoreListParams, StoreListResult>(
            &mut gen,
            "store.list",
            "List non-tombstoned objects in a store namespace with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<StoreGetParams, StoreGetResult>(
            &mut gen,
            "store.get",
            "Fetch metadata and inline payload (<= 1 MiB); supports msg_id implicit attachment auth",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<StorePutParams, StoreObjectMeta>(
            &mut gen,
            "store.put",
            "Put a small object with optional optimistic version check and TTL",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, QuotaExceeded, Busy, Internal],
        ),
        desc::<StoreDeleteParams, StoreDeleteResult>(
            &mut gen,
            "store.delete",
            "Delete a store key with 7-day tombstone retention",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, Internal],
        ),
        desc::<StoreStreamPutBeginParams, StoreStreamPutBeginResult>(
            &mut gen,
            "store.stream_put_begin",
            "Begin a framed streaming upload to Cloud content-addressed blob storage",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, QuotaExceeded, Busy],
        ),
        desc::<StoreStreamPutFinishParams, StoreObjectMeta>(
            &mut gen,
            "store.stream_put_finish",
            "Wait on stream barrier, verify SHA-256, move blob off-actor, and commit metadata",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Unavailable, Internal],
        ),
        desc::<StoreStreamPutAbortParams, StoreAbortResult>(
            &mut gen,
            "store.stream_put_abort",
            "Abort an in-flight store streaming upload",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<StoreStreamGetBeginParams, StoreStreamGetBeginResult>(
            &mut gen,
            "store.stream_get_begin",
            "Begin a framed streaming download from Cloud store; supports msg_id implicit read auth",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy],
        ),
        desc::<StoreStreamGetAbortParams, StoreAbortResult>(
            &mut gen,
            "store.stream_get_abort",
            "Abort an active store streaming download channel",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        // ---- agent ----
        desc::<AgentRegisterParams, AgentRecord>(
            &mut gen,
            "agent.register",
            "Register or update a logical agent owned by the calling principal",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, Busy, Internal],
        ),
        desc::<AgentUnregisterParams, AgentUnregisterResult>(
            &mut gen,
            "agent.unregister",
            "Unregister an agent (Conflict on pending inbox tasks unless force=true)",
            vec![Unauthorized, Forbidden, NotFound, Conflict, Internal],
        ),
        desc::<AgentHeartbeatParams, AgentHeartbeatResult>(
            &mut gen,
            "agent.heartbeat",
            "Update in-memory agent presence and last_seen_ms without disk write",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<AgentGetParams, AgentRecord>(
            &mut gen,
            "agent.get",
            "Retrieve a logical agent record",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<AgentListParams, AgentListResult>(
            &mut gen,
            "agent.list",
            "List logical agents filtered by labels, machine, or online presence",
            vec![Unauthorized, Forbidden],
        ),
        desc::<AgentProfileListParams, AgentProfileListResult>(
            &mut gen,
            "agent.profile_list",
            "List configured managed agent profiles and probed capabilities on a target machine",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<AgentCommandListParams, AgentCommandListResult>(
            &mut gen,
            "agent.command_list",
            "List available slash commands and skills for a target machine, profile, session, and cwd",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, QuotaExceeded, Unavailable],
        ),
        desc::<AgentCommandReadParams, AgentCommandReadResult>(
            &mut gen,
            "agent.command_read",
            "Read the markdown instruction body of a discovered file-backed skill or slash command on a target machine",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, QuotaExceeded, Unavailable],
        ),
        desc::<AgentSessionOpenParams, AgentSessionRecord>(
            &mut gen,
            "agent.session_open",
            "Create a managed agent session record on Cloud (deferred process launch)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, Internal],
        ),
        desc::<AgentSessionForkParams, AgentSessionRecord>(
            &mut gen,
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
            &mut gen,
            "agent.session_get",
            "Retrieve a managed agent session record with live active turn summary",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<AgentSessionListParams, AgentSessionListResult>(
            &mut gen,
            "agent.session_list",
            "List managed agent sessions visible to the caller with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<AgentSessionCloseParams, AgentSessionCloseResult>(
            &mut gen,
            "agent.session_close",
            "Close a managed agent session and release Worker process pool & turn buffers",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<AgentSessionAttachParams, AgentSessionAttachResult>(
            &mut gen,
            "agent.session_attach",
            "Attach a reconnectable bidirectional framed Ch >= 1 stream to a session for detached/background ACP subagent updates, permissions, and cancel",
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
        desc::<AgentSubagentStatusParams, AgentSubagentStatusResult>(
            &mut gen,
            "agent.subagent_status",
            "Query read-only ACP v2 session/status (and optional session/options) for a registered subagent child session",
            vec![
                InvalidParams,
                Unauthorized,
                Forbidden,
                NotFound,
                UnsupportedMode,
                Unavailable,
                Internal,
            ],
        ),
        desc::<AgentTurnStartParams, AgentTurnStartResult>(
            &mut gen,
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
        desc::<AgentTurnGetParams, AgentTurnGetResult>(
            &mut gen,
            "agent.turn_get",
            "Query authoritative terminal/live state and buffer bounds for an agent turn",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<AgentTurnAttachParams, AgentTurnAttachResult>(
            &mut gen,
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
            &mut gen,
            "agent.turn_cancel",
            "Request graceful cancellation of an active agent turn",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<AgentTurnSteerParams, AgentTurnSteerResult>(
            &mut gen,
            "agent.turn_steer",
            "Deliver a prompt into a running agent turn (native mid-turn steer, falling back to a restarted turn)",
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
        // ---- agent.exec (turn_execution_v1) ----
        desc::<ExecCapabilitiesParams, ExecCapabilitiesResult>(
            &mut gen,
            "agent.exec.capabilities",
            "Discover execution support for a Worker and profile",
            exec_errors(),
        ),
        desc::<ExecControlAcquireParams, ExecControlAcquireResult>(
            &mut gen,
            "agent.exec.control_acquire",
            "Acquire a control lease and initial delivery window",
            exec_errors(),
        ),
        desc::<ExecControlRenewParams, ExecControlRenewResult>(
            &mut gen,
            "agent.exec.control_renew",
            "Renew control and issue a window for new operations",
            exec_errors(),
        ),
        desc::<ExecControlReleaseParams, ExecControlReleaseResult>(
            &mut gen,
            "agent.exec.control_release",
            "Release only the specified control generation",
            exec_errors(),
        ),
        desc::<ExecSessionOpenParams, ExecSessionOpenResult>(
            &mut gen,
            "agent.exec.session_open",
            "Register a managed session without launching ACP",
            exec_errors(),
        ),
        desc::<ExecSessionCloseParams, ExecSessionCloseResult>(
            &mut gen,
            "agent.exec.session_close",
            "Close an idle managed session",
            exec_errors(),
        ),
        desc::<ExecStartParams, ExecStartResult>(
            &mut gen,
            "agent.exec.start",
            "Reserve execution and accept one turn without queuing",
            exec_errors(),
        ),
        desc::<ExecCancelParams, ExecCancelResult>(
            &mut gen,
            "agent.exec.cancel",
            "Prevent or request cancellation of a single Start",
            exec_errors(),
        ),
        desc::<ExecPermissionReplyParams, ExecPermissionReplyResult>(
            &mut gen,
            "agent.exec.permission_reply",
            "Decide one pending permission revision",
            exec_errors(),
        ),
        desc::<ExecAckParams, ExecAckResult>(
            &mut gen,
            "agent.exec.ack",
            "Acknowledge durable consumption of a settled operation",
            exec_errors(),
        ),
        desc::<ExecGetOperationParams, ExecGetOperationResult>(
            &mut gen,
            "agent.exec.get_operation",
            "Read the original operation receipt and latest execution evidence",
            exec_errors(),
        ),
        desc::<ExecInspectSessionParams, ExecInspectSessionResult>(
            &mut gen,
            "agent.exec.inspect_session",
            "Inspect session ownership, execution and pending permissions",
            exec_errors(),
        ),
        desc::<ExecListUnsettledParams, ExecListUnsettledResult>(
            &mut gen,
            "agent.exec.list_unsettled",
            "Page through a fixed snapshot of unsettled receipts",
            exec_errors(),
        ),
        desc::<ExecWatchParams, ExecWatchResult>(
            &mut gen,
            "agent.exec.watch",
            "Subscribe to read-only domain control events after a cursor",
            exec_errors(),
        ),
        desc::<ExecOutputAttachParams, ExecOutputAttachResult>(
            &mut gen,
            "agent.exec.output_attach",
            "Subscribe to read-only per-execution output after a sequence number",
            exec_errors(),
        ),
        // ---- inbox ----
        desc::<InboxSendParams, InboxSendResult>(
            &mut gen,
            "inbox.send",
            "Send a leased async message with attachment verification, hop/fanout/rate breakers",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, Busy, QuotaExceeded, RateLimited],
        ),
        desc::<InboxPollParams, InboxPollResult>(
            &mut gen,
            "inbox.poll",
            "Long-poll for the next visible queued message and acquire a lease",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound],
        ),
        desc::<InboxAckParams, InboxLeaseResult>(
            &mut gen,
            "inbox.ack",
            "Acknowledge a delivered message with matching lease_id",
            vec![Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxHoldParams, InboxLeaseResult>(
            &mut gen,
            "inbox.hold",
            "Extend an active lease up to 300s per call (24h total cap)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict, QuotaExceeded],
        ),
        desc::<InboxReleaseParams, InboxReleaseResult>(
            &mut gen,
            "inbox.release",
            "Release a leased message back to queued with exponential visibility backoff",
            vec![Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxReplyParams, InboxStateResult>(
            &mut gen,
            "inbox.reply",
            "Complete a leased message with reply payload and verified attachments",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxFailParams, InboxStateResult>(
            &mut gen,
            "inbox.fail",
            "Mark a leased message as failed with reason and move to archive",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Conflict],
        ),
        desc::<InboxGetParams, InboxMessage>(
            &mut gen,
            "inbox.get",
            "Fetch an inbox message by msg_id (automatically falls back to inbox_archive)",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        desc::<InboxListParams, InboxListResult>(
            &mut gen,
            "inbox.list",
            "List active and optionally archived inbox messages with cursor pagination",
            vec![InvalidParams, Unauthorized, Forbidden],
        ),
        desc::<InboxCancelParams, InboxCancelResult>(
            &mut gen,
            "inbox.cancel",
            "Cancel a queued message immediately or request cancellation on a leased message",
            vec![Unauthorized, Forbidden, NotFound],
        ),
        // ---- events ----
        desc::<EventsSubscribeParams, EventsSubscribeResult>(
            &mut gen,
            "events.subscribe",
            "Subscribe to real-time filtered EventEnvelope stream on Ch >= 1",
            vec![InvalidParams, Unauthorized, Forbidden, UnsupportedMode, Busy],
        ),
        desc::<EventsPollParams, EventsPollResult>(
            &mut gen,
            "events.poll",
            "Long-poll for events after an (epoch_id, seq) cursor",
            vec![InvalidParams, Unauthorized, Forbidden],
        ),
        MethodDescriptor {
            name: "events.emit",
            summary: "Internal Ch 0 notification from authenticated role=node worker tunnels",
            params_schema: ref_schema_for::<EventsEmitParams>(&mut gen),
            result_schema: json!({ "type": "null" }),
            errors: vec![Unauthorized, Forbidden, InvalidParams],
            is_notification: true,
        },
        // ---- machine ----
        desc::<MachineAddParams, MachineRecord>(
            &mut gen,
            "machine.add",
            "Register a --via external pipe machine node (admin only)",
            vec![InvalidParams, Unauthorized, Forbidden, Conflict, Busy, Internal],
        ),
        desc::<MachineListParams, MachineListResult>(
            &mut gen,
            "machine.list",
            "List machines visible to the calling principal",
            vec![Unauthorized, Forbidden],
        ),
        desc::<MachineRemoveParams, MachineRemoveResult>(
            &mut gen,
            "machine.remove",
            "Remove a --via machine node and stop its supervisor (admin only)",
            vec![Unauthorized, Forbidden, NotFound, Internal],
        ),
        desc::<MachineRegisterTunnelParams, MachineRegisterTunnelResult>(
            &mut gen,
            "machine.register_tunnel",
            "Register an outbound reverse tunnel and reconcile active_terminal_ids",
            vec![InvalidParams, Unauthorized, Forbidden, Internal],
        ),
        desc::<MachineExecParams, MachineExecResult>(
            &mut gen,
            "machine.exec",
            "Execute a non-interactive command within worker sandbox prefixes (512 KiB capture cap)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, Unavailable],
        ),
        desc::<MachineExecStreamParams, MachineExecStreamResult>(
            &mut gen,
            "machine.exec_stream",
            "Execute a command with byte-transparent framed Ch >= 1 stdio (and optional Stderr frame)",
            vec![InvalidParams, Unauthorized, Forbidden, NotFound, UnsupportedMode, Busy, Unavailable],
        ),
    ];

    // Hoist shared envelope/control types into `#/components/schemas/` as well.
    let _ = gen.subschema_for::<RequestMeta>();
    let _ = gen.subschema_for::<ErrorKind>();
    let _ = gen.subschema_for::<EventEnvelope>();
    let _ = gen.subschema_for::<EventPayload>();
    let _ = gen.subschema_for::<AgentTurnStreamEnvelope>();
    let _ = gen.subschema_for::<AgentTurnClientFrame>();
    let _ = gen.subschema_for::<ExecControlEvent>();
    let _ = gen.subschema_for::<ExecOutputFrame>();

    let schemas: BTreeMap<String, Value> = gen
        .take_definitions()
        .into_iter()
        .map(|(k, v)| {
            (
                k,
                serde_json::to_value(v).expect("schema serialization should never fail"),
            )
        })
        .collect();

    (methods, schemas)
}

/// Generates the deterministic, `$ref`-deduplicated OpenRPC 1.2.6 specification JSON document.
pub fn generate_openrpc_document() -> Value {
    let (descriptors, component_schemas) = build_openrpc_registry();
    let mut component_errors: BTreeMap<String, Value> = BTreeMap::new();

    let methods: Vec<Value> = descriptors
        .into_iter()
        .map(|m| {
            let errors: Vec<Value> = m
                .errors
                .iter()
                .map(|kind| {
                    let key = kind.as_str().to_string();
                    component_errors.entry(key.clone()).or_insert_with(|| {
                        json!({
                            "code": kind.rpc_code(),
                            "message": kind.as_str(),
                            "data": {
                                "retryable": kind.default_retryable()
                            }
                        })
                    });
                    json!({
                        "$ref": format!("#/components/errors/{key}")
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
            "schemas": component_schemas,
            "errors": component_errors
        }
    })
}

/// Validates that `current` does not introduce breaking changes relative to `released`.
///
/// Checks (resolving `#/components/schemas/...` `$ref`s as well as legacy inline schemas):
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
        let rel_param_schema = resolve_schema_ref(
            released,
            rel_method
                .pointer("/params/0/schema")
                .unwrap_or(&Value::Null),
        );
        let cur_param_schema = resolve_schema_ref(
            current,
            cur_method
                .pointer("/params/0/schema")
                .unwrap_or(&Value::Null),
        );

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
        let rel_res_schema = resolve_schema_ref(
            released,
            rel_method.pointer("/result/schema").unwrap_or(&Value::Null),
        );
        let cur_res_schema = resolve_schema_ref(
            current,
            cur_method.pointer("/result/schema").unwrap_or(&Value::Null),
        );
        let rel_res_props = property_keys(rel_res_schema);
        let cur_res_props = property_keys(cur_res_schema);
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

/// Resolves local JSON Pointer `$ref`s (e.g. `#/components/schemas/HelloParams`) within `doc`.
pub(crate) fn resolve_schema_ref<'a>(doc: &'a Value, mut schema: &'a Value) -> &'a Value {
    for _ in 0..8 {
        let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) else {
            break;
        };
        let Some(ptr) = ref_str.strip_prefix('#') else {
            break;
        };
        let Some(target) = doc.pointer(ptr) else {
            break;
        };
        schema = target;
    }
    schema
}

/// Generates the split multi-file OpenRPC layout for `schema/current/`:
/// - `index.openrpc.json`: root OpenRPC 1.2.6 entry referencing `<ns>.json` and `components.json`
/// - `components.json`: deduplicated shared `schemas` and `errors`
/// - `<namespace>.json`: methods belonging to each of the 8 kernel namespaces (`rpc.discover` in `system.json`)
pub fn generate_split_openrpc_documents() -> BTreeMap<String, Value> {
    let bundled = generate_openrpc_document();
    let mut files = BTreeMap::new();

    // 1) `components.json`: rewrite `#/components/schemas/...` -> `#/schemas/...`
    let mut components = bundled
        .get("components")
        .cloned()
        .unwrap_or_else(|| json!({ "schemas": {}, "errors": {} }));
    rewrite_refs(&mut components, |r| {
        if let Some(rest) = r.strip_prefix("#/components/schemas/") {
            format!("#/schemas/{rest}")
        } else if let Some(rest) = r.strip_prefix("#/components/errors/") {
            format!("#/errors/{rest}")
        } else {
            r.to_string()
        }
    });
    files.insert("components.json".to_string(), components);

    // 2) Partition methods by namespace preserving deterministic method order
    let mut grouped: BTreeMap<&'static str, Vec<Value>> = BTreeMap::new();
    for &ns in OPENRPC_NAMESPACES {
        grouped.insert(ns, Vec::new());
    }
    let mut index_method_refs = Vec::new();
    if let Some(methods) = bundled.get("methods").and_then(Value::as_array) {
        for m in methods {
            let name = m.get("name").and_then(Value::as_str).unwrap_or_default();
            let ns = method_namespace(name);
            let mut m_split = m.clone();
            rewrite_refs(&mut m_split, |r| {
                if let Some(rest) = r.strip_prefix("#/components/schemas/") {
                    format!("./components.json#/schemas/{rest}")
                } else if let Some(rest) = r.strip_prefix("#/components/errors/") {
                    format!("./components.json#/errors/{rest}")
                } else {
                    r.to_string()
                }
            });
            let bucket = grouped.entry(ns).or_default();
            let idx = bucket.len();
            bucket.push(m_split);
            index_method_refs.push(json!({
                "$ref": format!("./{ns}.json#/methods/{idx}")
            }));
        }
    }

    for &ns in OPENRPC_NAMESPACES {
        let methods = grouped.remove(ns).unwrap_or_default();
        files.insert(
            format!("{ns}.json"),
            json!({
                "namespace": ns,
                "methods": methods,
            }),
        );
    }

    // 3) `index.openrpc.json`: lightweight root document linking all domain files & components
    files.insert(
        "index.openrpc.json".to_string(),
        json!({
            "openrpc": bundled.get("openrpc").cloned().unwrap_or_else(|| json!("1.2.6")),
            "info": bundled.get("info").cloned().unwrap_or(Value::Null),
            "methods": index_method_refs,
            "components": {
                "$ref": "./components.json"
            }
        }),
    );

    files
}

/// Generates a self-contained OpenRPC 1.2.6 document scoped to a single kernel namespace,
/// including only the transitively referenced `components.schemas` and `components.errors`.
pub fn generate_namespace_openrpc_document(namespace: &str) -> Option<Value> {
    if !OPENRPC_NAMESPACES.contains(&namespace) {
        return None;
    }
    let bundled = generate_openrpc_document();
    let methods: Vec<Value> = bundled
        .get("methods")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|m| {
                    m.get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|n| method_namespace(n) == namespace)
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    let all_schemas = bundled
        .pointer("/components/schemas")
        .and_then(Value::as_object);
    let all_errors = bundled
        .pointer("/components/errors")
        .and_then(Value::as_object);

    let mut needed_schemas: BTreeSet<String> = BTreeSet::new();
    let mut needed_errors: BTreeSet<String> = BTreeSet::new();
    let mut queue: Vec<Value> = methods.clone();
    while let Some(node) = queue.pop() {
        let mut refs = Vec::new();
        collect_refs(&node, &mut refs);
        for r in refs {
            if let Some(name) = r.strip_prefix("#/components/schemas/") {
                if needed_schemas.insert(name.to_string()) {
                    if let Some(schema) = all_schemas.and_then(|m| m.get(name)) {
                        queue.push(schema.clone());
                    }
                }
            } else if let Some(err_key) = r.strip_prefix("#/components/errors/") {
                needed_errors.insert(err_key.to_string());
            }
        }
    }

    let schemas: BTreeMap<String, Value> = needed_schemas
        .into_iter()
        .filter_map(|k| all_schemas.and_then(|m| m.get(&k)).map(|v| (k, v.clone())))
        .collect();
    let errors: BTreeMap<String, Value> = needed_errors
        .into_iter()
        .filter_map(|k| all_errors.and_then(|m| m.get(&k)).map(|v| (k, v.clone())))
        .collect();

    Some(json!({
        "openrpc": bundled.get("openrpc").cloned().unwrap_or_else(|| json!("1.2.6")),
        "info": bundled.get("info").cloned().unwrap_or(Value::Null),
        "methods": methods,
        "components": {
            "schemas": schemas,
            "errors": errors,
        }
    }))
}

/// Reassembles a split OpenRPC directory (`index.openrpc.json` + `<ns>.json` + `components.json`)
/// back into a single canonical OpenRPC 1.2.6 document.
pub fn bundle_split_openrpc_documents(files: &BTreeMap<String, Value>) -> Result<Value, String> {
    let index = files
        .get("index.openrpc.json")
        .ok_or_else(|| "missing `index.openrpc.json`".to_string())?;
    let raw_components = files
        .get("components.json")
        .ok_or_else(|| "missing `components.json`".to_string())?;

    let mut components = raw_components.clone();
    rewrite_refs(&mut components, |r| {
        if let Some(rest) = r.strip_prefix("#/schemas/") {
            format!("#/components/schemas/{rest}")
        } else if let Some(rest) = r.strip_prefix("#/errors/") {
            format!("#/components/errors/{rest}")
        } else {
            r.to_string()
        }
    });

    let method_refs = index
        .get("methods")
        .and_then(Value::as_array)
        .ok_or_else(|| "`index.openrpc.json` missing `methods` array".to_string())?;
    let mut bundled_methods = Vec::with_capacity(method_refs.len());
    for entry in method_refs {
        let resolved = if let Some(ref_str) = entry.get("$ref").and_then(Value::as_str) {
            let (file_part, ptr_part) = ref_str
                .split_once('#')
                .ok_or_else(|| format!("invalid method $ref `{ref_str}`"))?;
            let filename = file_part.trim_start_matches("./");
            let doc = files
                .get(filename)
                .ok_or_else(|| format!("referenced file `{filename}` not found"))?;
            let target = doc
                .pointer(ptr_part)
                .ok_or_else(|| format!("dangling method pointer `{ref_str}`"))?;
            target.clone()
        } else {
            entry.clone()
        };
        let mut m = resolved;
        rewrite_refs(&mut m, |r| {
            if let Some(rest) = r.strip_prefix("./components.json#/schemas/") {
                format!("#/components/schemas/{rest}")
            } else if let Some(rest) = r.strip_prefix("./components.json#/errors/") {
                format!("#/components/errors/{rest}")
            } else {
                r.to_string()
            }
        });
        bundled_methods.push(m);
    }

    Ok(json!({
        "openrpc": index.get("openrpc").cloned().unwrap_or_else(|| json!("1.2.6")),
        "info": index.get("info").cloned().unwrap_or(Value::Null),
        "methods": bundled_methods,
        "components": components,
    }))
}

fn rewrite_refs(node: &mut Value, f: impl Fn(&str) -> String + Copy) {
    match node {
        Value::Object(map) => {
            if let Some(Value::String(ref_str)) = map.get_mut("$ref") {
                *ref_str = f(ref_str);
            }
            for v in map.values_mut() {
                rewrite_refs(v, f);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                rewrite_refs(v, f);
            }
        }
        _ => {}
    }
}

fn collect_refs(node: &Value, out: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(ref_str) = map.get("$ref").and_then(Value::as_str) {
                out.push(ref_str.to_string());
            }
            for v in map.values() {
                collect_refs(v, out);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                collect_refs(v, out);
            }
        }
        _ => {}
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
