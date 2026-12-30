//! Three-layer `PermissionBroker` decorator stack (`SandboxGuard` -> `Mode Router` ->
//! `Policy` / `Interactive` / `Hybrid`) and `PendingPermissionRegistry` supporting
//! reconnect takeover and R5 `option_id`-first resolution.

use crate::harness::{
    EventScope, PermissionBroker, PermissionDecision, PermissionPrompt, TurnEventSink,
};
use crate::security::WorkerLocalSandbox;
use async_trait::async_trait;
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentPermissionOption, AgentRefusedAction, AgentTurnStreamEvent, ApprovalMode,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

/// Default timeout waiting for an interactive permission decision (120 seconds).
pub const DEFAULT_PERMISSION_TIMEOUT_MS: u64 = 120_000;

struct PendingEntry {
    scope: EventScope,
    prompt_event: AgentTurnStreamEvent,
    options: Vec<AgentPermissionOption>,
    tx: oneshot::Sender<ClientPermissionResolution>,
}

#[derive(Debug, Clone)]
pub struct ClientPermissionResolution {
    pub option_id: String,
    pub allowed: bool,
}

/// Shared per-turn registry of pending interactive permission prompts.
/// Survives client disconnect/reconnect takeover so a new `agent.turn_attach` client
/// immediately receives any still-pending prompt and can resolve it.
#[derive(Default)]
pub struct PendingPermissionRegistry {
    pending: Mutex<HashMap<String, PendingEntry>>,
}

impl PendingPermissionRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(
        &self,
        request_id: String,
        scope: EventScope,
        prompt_event: AgentTurnStreamEvent,
        options: Vec<AgentPermissionOption>,
    ) -> oneshot::Receiver<ClientPermissionResolution> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(
            request_id,
            PendingEntry {
                scope,
                prompt_event,
                options,
                tx,
            },
        );
        rx
    }

    pub fn remove(&self, request_id: &str) {
        self.pending.lock().unwrap().remove(request_id);
    }

    /// Returns clones of all currently unresolved `(EventScope, PermissionRequested)` events
    /// (used to re-push pending prompts to a newly attached takeover subscriber).
    pub fn pending_events(&self) -> Vec<(EventScope, AgentTurnStreamEvent)> {
        self.pending
            .lock()
            .unwrap()
            .values()
            .map(|e| (e.scope.clone(), e.prompt_event.clone()))
            .collect()
    }

    pub fn has_pending(&self) -> bool {
        !self.pending.lock().unwrap().is_empty()
    }

    /// Resolves a pending request from a client `PermissionResponse` frame following R5:
    /// 1. If `option_id` is provided, strictly validates it against the prompt's `options` list.
    /// 2. Otherwise maps `(allow.unwrap_or(false), remember.unwrap_or(false))` to native ACP option kinds.
    /// 3. Unknown/expired `request_id` or invalid `option_id` returns `Err(warning_msg)` without killing the turn.
    pub fn resolve_client_response(
        &self,
        request_id: &str,
        option_id: Option<&str>,
        allow: Option<bool>,
        remember: Option<bool>,
    ) -> Result<ClientPermissionResolution, String> {
        let mut map = self.pending.lock().unwrap();
        let Some(entry) = map.get(request_id) else {
            return Err(format!(
                "ignoring permission_response for unknown or expired request_id `{request_id}`"
            ));
        };

        let resolved = if let Some(oid) = option_id {
            let Some(opt) = entry.options.iter().find(|o| o.option_id == oid) else {
                return Err(format!(
                    "ignoring permission_response with invalid option_id `{oid}` for request_id `{request_id}`"
                ));
            };
            ClientPermissionResolution {
                option_id: opt.option_id.clone(),
                allowed: is_allow_option_kind(&opt.kind),
            }
        } else {
            let want_allow = allow.unwrap_or(false);
            let want_remember = remember.unwrap_or(false);
            let Some(opt) = pick_option_for_bool(&entry.options, want_allow, want_remember) else {
                return Err(format!(
                    "no matching ACP permission option for allow={want_allow}, remember={want_remember} on request_id `{request_id}`"
                ));
            };
            ClientPermissionResolution {
                option_id: opt.option_id.clone(),
                allowed: want_allow,
            }
        };

        if let Some(entry) = map.remove(request_id) {
            let _ = entry.tx.send(resolved.clone());
        }
        Ok(resolved)
    }
}

pub fn is_allow_option_kind(kind: &str) -> bool {
    matches!(kind, "allow_once" | "allow_always" | "allow")
}

pub fn pick_option_for_bool(
    options: &[AgentPermissionOption],
    allow: bool,
    remember: bool,
) -> Option<&AgentPermissionOption> {
    let preferred = match (allow, remember) {
        (true, true) => ["allow_always", "allow_once"],
        (true, false) => ["allow_once", "allow_always"],
        (false, true) => ["reject_always", "reject_once"],
        (false, false) => ["reject_once", "reject_always"],
    };
    for want in preferred {
        if let Some(found) = options.iter().find(|o| o.kind == want) {
            return Some(found);
        }
    }
    // Fallback: match by prefix
    let prefix = if allow { "allow" } else { "reject" };
    options.iter().find(|o| o.kind.starts_with(prefix))
}

/// Explicit allowlist of permission `kind` values permitted under `AgentAccessLevel::ReadOnly`.
/// All mutating / side-effecting / unknown kinds (`edit`, `write`, `delete`, `execute`, `terminal`,
/// `other`, `None`) are hard-denied by the Worker.
fn is_readonly_kind(kind: Option<&str>) -> bool {
    matches!(
        kind.map(|k| k.to_ascii_lowercase()).as_deref(),
        Some("read" | "search" | "list" | "fetch_readonly")
    )
}

/// Narrow auto-allow kinds for `ApprovalMode::Hybrid` (requires non-empty in-sandbox locations).
fn is_hybrid_auto_read_kind(kind: Option<&str>) -> bool {
    matches!(
        kind.map(|k| k.to_ascii_lowercase()).as_deref(),
        Some("read" | "search")
    )
}

/// Managed approvals never flow through attach frames or grant a persistent option.
pub(super) struct ScopedPermissions {
    execution: crate::local_sessions::exec::Execution,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    roots: Vec<std::path::PathBuf>,
    access: AgentAccessLevel,
    mode: ApprovalMode,
    timeout: Duration,
}

impl ScopedPermissions {
    pub(super) fn new(
        execution: crate::local_sessions::exec::Execution,
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
        req: &super::TurnRequest,
        mode: ApprovalMode,
        timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            execution,
            sandbox,
            roots: std::iter::once(req.cwd.clone())
                .chain(req.extra_dirs.clone())
                .collect(),
            access: req.access,
            mode,
            timeout,
        })
    }

    fn within_scope(&self, prompt: &PermissionPrompt) -> bool {
        if self.access == AgentAccessLevel::ReadOnly && !is_readonly_kind(prompt.kind.as_deref()) {
            return false;
        }
        let sandbox = self.sandbox.read().unwrap();
        prompt.locations.iter().all(|loc| {
            let path = self.roots[0].join(&loc.path);
            path.to_str()
                .and_then(|p| sandbox.validate_path(p, true).ok())
                .is_some_and(|p| self.roots.iter().any(|root| p.starts_with(root)))
        })
    }
}

#[async_trait]
impl PermissionBroker for ScopedPermissions {
    async fn decide(
        &self,
        prompt: PermissionPrompt,
        cancel: CancellationToken,
    ) -> PermissionDecision {
        let deny = || PermissionDecision::Cancelled {
            decided_by: "worker".into(),
            reason: "not authorized".into(),
        };
        let Some(tool) = self.execution.register_tool(&prompt).await else {
            return deny();
        };
        let Some(option) = prompt
            .options
            .iter()
            .find(|o| matches!(o.kind.as_str(), "allow_once" | "allow"))
        else {
            return deny();
        };
        if cancel.is_cancelled() || !self.within_scope(&prompt) {
            return deny();
        }
        let auto = self.mode == ApprovalMode::Policy
            || (self.mode == ApprovalMode::Hybrid
                && !prompt.locations.is_empty()
                && is_hybrid_auto_read_kind(prompt.kind.as_deref()));
        if !auto {
            // Agent-provided titles can contain complete commands, paths or secrets.
            let summary = prompt
                .kind
                .as_deref()
                .filter(|k| {
                    matches!(
                        *k,
                        "read"
                            | "search"
                            | "edit"
                            | "delete"
                            | "move"
                            | "execute"
                            | "fetch"
                            | "write"
                    )
                })
                .unwrap_or("tool");
            if !self
                .execution
                .ask(&tool, summary.to_owned(), self.timeout)
                .await
            {
                return deny();
            }
        }
        if !self.within_scope(&prompt)
            || cancel.is_cancelled()
            || !self.execution.allow_tool(tool, auto).await
        {
            return deny();
        }
        PermissionDecision::Selected {
            option_id: option.option_id.clone(),
            allowed: true,
            decided_by: if auto { "policy" } else { "controller" }.into(),
        }
    }
}

/// Composite three-layer `PermissionBroker` used by `HarnessManager`.
pub struct CompositePermissionBroker {
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    access: AgentAccessLevel,
    approval_mode: ApprovalMode,
    permission_timeout: Duration,
    sink: Arc<dyn TurnEventSink>,
    pending: Arc<PendingPermissionRegistry>,
    refused_actions: Arc<Mutex<Vec<AgentRefusedAction>>>,
    on_state_change: Option<Arc<dyn Fn(bool /* waiting_permission */) + Send + Sync>>,
}

impl CompositePermissionBroker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
        access: AgentAccessLevel,
        approval_mode: ApprovalMode,
        permission_timeout_ms: u64,
        sink: Arc<dyn TurnEventSink>,
        pending: Arc<PendingPermissionRegistry>,
        refused_actions: Arc<Mutex<Vec<AgentRefusedAction>>>,
        on_state_change: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            sandbox,
            access,
            approval_mode,
            permission_timeout: Duration::from_millis(permission_timeout_ms.max(100)),
            sink,
            pending,
            refused_actions,
            on_state_change,
        })
    }

    /// Layer 1: Deterministic `SandboxGuardBroker` check.
    /// Returns `Some((reason, is_readonly_policy_denial))` if hard-denied by sandbox or `ReadOnly` access level.
    fn check_sandbox_guard(&self, prompt: &PermissionPrompt) -> Option<(String, bool)> {
        {
            let sb = self.sandbox.read().unwrap();
            for loc in &prompt.locations {
                if let Err(err) = sb.validate_path(&loc.path, true) {
                    return Some((
                        format!(
                            "sandbox_denied: location `{}` violates machine_allowed_roots ({})",
                            loc.path, err.message
                        ),
                        false,
                    ));
                }
            }
        }
        if self.access == AgentAccessLevel::ReadOnly && !is_readonly_kind(prompt.kind.as_deref()) {
            return Some((
                format!(
                    "sandbox_denied: kind `{}` not permitted under read_only access",
                    prompt.kind.as_deref().unwrap_or("unknown")
                ),
                true,
            ));
        }
        None
    }

    /// Layer 2 (`Hybrid` narrow auto-allow): ONLY `kind ∈ {read, search}` AND non-empty locations
    /// AND all locations pass `validate_path`.
    fn hybrid_can_auto_allow(&self, prompt: &PermissionPrompt) -> bool {
        if !is_hybrid_auto_read_kind(prompt.kind.as_deref()) || prompt.locations.is_empty() {
            return false;
        }
        let sb = self.sandbox.read().unwrap();
        prompt
            .locations
            .iter()
            .all(|loc| sb.validate_path(&loc.path, true).is_ok())
    }

    /// Layer 2 (`Policy` headless decision after passing Layer 1 SandboxGuard).
    fn policy_allows(&self, prompt: &PermissionPrompt) -> bool {
        match self.access {
            AgentAccessLevel::ReadOnly => is_readonly_kind(prompt.kind.as_deref()),
            AgentAccessLevel::Workspace | AgentAccessLevel::Full => true,
        }
    }

    fn record_refused(&self, prompt: &PermissionPrompt, reason: String) {
        self.refused_actions
            .lock()
            .unwrap()
            .push(AgentRefusedAction {
                tool_call_id: prompt.tool_call_id.clone(),
                title: prompt.title.clone(),
                kind: prompt.kind.clone(),
                reason,
            });
    }

    fn reject_decision(
        &self,
        prompt: &PermissionPrompt,
        decided_by: &str,
        reason: String,
    ) -> PermissionDecision {
        self.record_refused(prompt, reason.clone());
        if let Some(opt) = pick_option_for_bool(&prompt.options, false, false) {
            PermissionDecision::Selected {
                option_id: opt.option_id.clone(),
                allowed: false,
                decided_by: decided_by.to_string(),
            }
        } else {
            PermissionDecision::Cancelled {
                decided_by: decided_by.to_string(),
                reason,
            }
        }
    }

    fn allow_decision(&self, prompt: &PermissionPrompt, decided_by: &str) -> PermissionDecision {
        if let Some(opt) = pick_option_for_bool(&prompt.options, true, false) {
            PermissionDecision::Selected {
                option_id: opt.option_id.clone(),
                allowed: true,
                decided_by: decided_by.to_string(),
            }
        } else {
            self.reject_decision(
                prompt,
                decided_by,
                "no allow option offered by agent".to_string(),
            )
        }
    }
}

#[async_trait]
impl PermissionBroker for CompositePermissionBroker {
    async fn decide(
        &self,
        prompt: PermissionPrompt,
        cancel: CancellationToken,
    ) -> PermissionDecision {
        let req_event = AgentTurnStreamEvent::PermissionRequested {
            request_id: prompt.request_id.clone(),
            tool_call_id: prompt.tool_call_id.clone(),
            title: prompt.title.clone(),
            kind: prompt.kind.clone(),
            locations: prompt.locations.clone(),
            options: prompt.options.clone(),
        };

        let scope = prompt.event_scope();
        // Always emit `permission_requested` to TurnEventLog for full auditability/replay.
        self.sink
            .emit_scoped(scope.clone(), req_event.clone())
            .await;

        // Layer 1: SandboxGuardBroker (unconditional path ceiling + ReadOnly hard-deny).
        // Never enters `pending_permissions`, never waits for a client, and is never bypassed by `Policy`.
        if let Some((reason, is_readonly_denial)) = self.check_sandbox_guard(&prompt) {
            if is_readonly_denial {
                self.sink
                    .emit_scoped(
                        scope.clone(),
                        AgentTurnStreamEvent::Warning {
                            message: format!(
                                "read_only access policy auto-denied permission request: {}",
                                prompt.title
                            ),
                        },
                    )
                    .await;
            }
            let decision = self.reject_decision(&prompt, "sandbox_guard", reason);
            self.emit_resolved(&prompt.request_id, scope, &decision)
                .await;
            return decision;
        }

        // Layer 2: Mode Router
        let decision = match self.approval_mode {
            ApprovalMode::Policy => {
                if self.policy_allows(&prompt) {
                    self.allow_decision(&prompt, "policy")
                } else {
                    self.reject_decision(&prompt, "policy", "denied by policy".to_string())
                }
            }
            ApprovalMode::Hybrid if self.hybrid_can_auto_allow(&prompt) => {
                self.allow_decision(&prompt, "hybrid_auto_read")
            }
            ApprovalMode::Interactive | ApprovalMode::Hybrid => {
                self.decide_interactive(&prompt, req_event, cancel).await
            }
        };

        self.emit_resolved(&prompt.request_id, scope, &decision)
            .await;
        decision
    }
}

impl CompositePermissionBroker {
    async fn decide_interactive(
        &self,
        prompt: &PermissionPrompt,
        req_event: AgentTurnStreamEvent,
        cancel: CancellationToken,
    ) -> PermissionDecision {
        let rx = self.pending.register(
            prompt.request_id.clone(),
            prompt.event_scope(),
            req_event,
            prompt.options.clone(),
        );
        if let Some(ref cb) = self.on_state_change {
            cb(true);
        }

        let decision = tokio::select! {
            res = rx => {
                match res {
                    Ok(client_res) => {
                        if !client_res.allowed {
                            self.record_refused(prompt, "denied by interactive client".to_string());
                        }
                        PermissionDecision::Selected {
                            option_id: client_res.option_id,
                            allowed: client_res.allowed,
                            decided_by: "interactive".to_string(),
                        }
                    }
                    Err(_) => {
                        self.reject_decision(prompt, "interactive", "permission channel closed".to_string())
                    }
                }
            }
            _ = cancel.cancelled() => {
                self.record_refused(prompt, "turn cancelled while awaiting permission".to_string());
                PermissionDecision::Cancelled {
                    decided_by: "cancelled".to_string(),
                    reason: "turn cancelled".to_string(),
                }
            }
            _ = tokio::time::sleep(self.permission_timeout) => {
                self.reject_decision(
                    prompt,
                    "timeout",
                    format!("permission request timed out after {}ms", self.permission_timeout.as_millis()),
                )
            }
        };

        self.pending.remove(&prompt.request_id);
        if let Some(ref cb) = self.on_state_change {
            cb(false);
        }
        decision
    }

    async fn emit_resolved(
        &self,
        request_id: &str,
        scope: EventScope,
        decision: &PermissionDecision,
    ) {
        let (dec_str, decided_by, option_id) = match decision {
            PermissionDecision::Selected {
                option_id,
                allowed,
                decided_by,
            } => (
                if *allowed { "allowed" } else { "denied" }.to_string(),
                decided_by.clone(),
                Some(option_id.clone()),
            ),
            PermissionDecision::Cancelled { decided_by, .. } => {
                ("cancelled".to_string(), decided_by.clone(), None)
            }
        };
        self.sink
            .emit_scoped(
                scope,
                AgentTurnStreamEvent::PermissionResolved {
                    request_id: request_id.to_string(),
                    decision: dec_str,
                    decided_by,
                    option_id,
                },
            )
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::event_log::{TurnEventLog, TurnEventLogSink};
    use sheepcote_proto::methods::AgentToolCallLocation;

    fn sample_options() -> Vec<AgentPermissionOption> {
        vec![
            AgentPermissionOption {
                option_id: "opt_allow_once".into(),
                name: "Allow Once".into(),
                kind: "allow_once".into(),
            },
            AgentPermissionOption {
                option_id: "opt_allow_always".into(),
                name: "Allow Always".into(),
                kind: "allow_always".into(),
            },
            AgentPermissionOption {
                option_id: "opt_reject_once".into(),
                name: "Reject Once".into(),
                kind: "reject_once".into(),
            },
            AgentPermissionOption {
                option_id: "opt_reject_always".into(),
                name: "Reject Always".into(),
                kind: "reject_always".into(),
            },
        ]
    }

    #[tokio::test]
    async fn sandbox_guard_denies_out_of_root_and_readonly_writes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(dir.path()).unwrap();
        let sb = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![root.clone()],
            vec![],
            vec![],
        )));
        let log = TurnEventLog::new(256 * 1024, 256, None);
        let sink = TurnEventLogSink::new(log.clone(), None);
        let pending = PendingPermissionRegistry::new();
        let refused = Arc::new(Mutex::new(Vec::new()));

        let broker = CompositePermissionBroker::new(
            sb.clone(),
            AgentAccessLevel::Full,
            ApprovalMode::Policy,
            5_000,
            sink.clone(),
            pending.clone(),
            refused.clone(),
            None,
        );

        // Outside allowed_roots must be denied even under Full + Policy
        let dec = broker
            .decide(
                PermissionPrompt {
                    request_id: "r1".into(),
                    received_seq: 1,
                    params_digest: String::new(),
                    tool_call_id: Some("tc1".into()),
                    scope_tool_call_id: None,
                    scope_session_id: None,
                    title: "Read /etc/passwd".into(),
                    kind: Some("read".into()),
                    locations: vec![AgentToolCallLocation {
                        path: "/etc/passwd".into(),
                        line: None,
                    }],
                    options: sample_options(),
                },
                CancellationToken::new(),
            )
            .await;
        assert!(!dec.is_allowed());
        assert_eq!(refused.lock().unwrap().len(), 1);

        // ReadOnly access must deny edit even inside allowed_roots
        let ro_broker = CompositePermissionBroker::new(
            sb,
            AgentAccessLevel::ReadOnly,
            ApprovalMode::Policy,
            5_000,
            sink,
            pending,
            refused.clone(),
            None,
        );
        let inside = root.join("file.txt");
        let dec2 = ro_broker
            .decide(
                PermissionPrompt {
                    request_id: "r2".into(),
                    received_seq: 1,
                    params_digest: String::new(),
                    tool_call_id: Some("tc2".into()),
                    scope_tool_call_id: None,
                    scope_session_id: None,
                    title: "Edit file".into(),
                    kind: Some("edit".into()),
                    locations: vec![AgentToolCallLocation {
                        path: inside.to_string_lossy().into_owned(),
                        line: None,
                    }],
                    options: sample_options(),
                },
                CancellationToken::new(),
            )
            .await;
        assert!(!dec2.is_allowed());
        assert_eq!(refused.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn hybrid_auto_allows_only_narrow_read_search_and_interactive_supports_option_id_and_remember(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(dir.path()).unwrap();
        let inside = root.join("hello.rs");
        std::fs::write(&inside, "fn main() {}").unwrap();

        let sb = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![root],
            vec![],
            vec![],
        )));
        let log = TurnEventLog::new(256 * 1024, 256, None);
        let sink = TurnEventLogSink::new(log.clone(), None);
        let pending = PendingPermissionRegistry::new();
        let refused = Arc::new(Mutex::new(Vec::new()));

        let broker = CompositePermissionBroker::new(
            sb,
            AgentAccessLevel::Workspace,
            ApprovalMode::Hybrid,
            5_000,
            sink,
            pending.clone(),
            refused,
            None,
        );

        // 1) read with valid location -> auto allowed
        let dec = broker
            .decide(
                PermissionPrompt {
                    request_id: "r_read".into(),
                    received_seq: 1,
                    params_digest: String::new(),
                    tool_call_id: None,
                    scope_tool_call_id: None,
                    scope_session_id: None,
                    title: "Read hello.rs".into(),
                    kind: Some("read".into()),
                    locations: vec![AgentToolCallLocation {
                        path: inside.to_string_lossy().into_owned(),
                        line: None,
                    }],
                    options: sample_options(),
                },
                CancellationToken::new(),
            )
            .await;
        assert_eq!(
            dec,
            PermissionDecision::Selected {
                option_id: "opt_allow_once".into(),
                allowed: true,
                decided_by: "hybrid_auto_read".into(),
            }
        );

        // 2) read with EMPTY locations -> MUST escalate to Interactive!
        let p_clone = pending.clone();
        let handle = tokio::spawn(async move {
            while !p_clone.has_pending() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Invalid option_id returns Err without consuming pending request
            assert!(p_clone
                .resolve_client_response("r_empty", Some("nonexistent"), None, None)
                .is_err());
            // Unknown request_id returns Err
            assert!(p_clone
                .resolve_client_response("unknown", Some("opt_allow_once"), None, None)
                .is_err());
            // Valid (allow=true, remember=true) resolves to allow_always
            p_clone
                .resolve_client_response("r_empty", None, Some(true), Some(true))
                .unwrap()
        });

        let dec2 = broker
            .decide(
                PermissionPrompt {
                    request_id: "r_empty".into(),
                    received_seq: 1,
                    params_digest: String::new(),
                    tool_call_id: None,
                    scope_tool_call_id: None,
                    scope_session_id: None,
                    title: "Read unknown path".into(),
                    kind: Some("read".into()),
                    locations: vec![],
                    options: sample_options(),
                },
                CancellationToken::new(),
            )
            .await;
        let _ = handle.await.unwrap();
        assert_eq!(
            dec2,
            PermissionDecision::Selected {
                option_id: "opt_allow_always".into(),
                allowed: true,
                decided_by: "interactive".into(),
            }
        );
    }

    #[tokio::test]
    async fn read_only_hard_denies_mutating_kinds_with_warning_and_allows_explicit_readonly() {
        let dir = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(dir.path()).unwrap();
        let inside = root.join("readme.md");
        std::fs::write(&inside, "hello").unwrap();

        let sb = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![root.clone()],
            vec![],
            vec![],
        )));
        let log = TurnEventLog::new(256 * 1024, 256, None);
        let sink = TurnEventLogSink::new(log.clone(), None);
        let pending = PendingPermissionRegistry::new();
        let refused = Arc::new(Mutex::new(Vec::new()));

        let ro_broker = CompositePermissionBroker::new(
            sb.clone(),
            AgentAccessLevel::ReadOnly,
            ApprovalMode::Policy,
            5_000,
            sink.clone(),
            pending.clone(),
            refused.clone(),
            None,
        );

        // Mutating / unknown kinds must be immediately hard-denied even under Policy with no client.
        for (i, kind) in [
            Some("edit"),
            Some("write"),
            Some("delete"),
            Some("execute"),
            Some("terminal"),
            Some("other"),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let title = format!("Mutating op {i}");
            let dec = ro_broker
                .decide(
                    PermissionPrompt {
                        request_id: format!("ro_deny_{i}"),
                        received_seq: 1,
                        params_digest: String::new(),
                        tool_call_id: Some(format!("tc_{i}")),
                        scope_tool_call_id: None,
                        scope_session_id: None,
                        title: title.clone(),
                        kind: kind.map(str::to_string),
                        locations: vec![AgentToolCallLocation {
                            path: inside.to_string_lossy().into_owned(),
                            line: None,
                        }],
                        options: sample_options(),
                    },
                    CancellationToken::new(),
                )
                .await;
            assert!(
                !dec.is_allowed(),
                "kind {kind:?} must be denied in ReadOnly"
            );
            assert!(
                !pending.has_pending(),
                "denied request must never enter pending"
            );
        }

        let (_, events, _) = log.read_after(0);
        let warnings: Vec<&str> = events
            .iter()
            .filter_map(|e| match &e.event {
                AgentTurnStreamEvent::Warning { message } => Some(message.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(warnings.len(), 7);
        assert!(warnings.iter().all(|w| w
            .starts_with("read_only access policy auto-denied permission request: Mutating op ")));

        // Explicit read-only kinds inside allowed_roots are NOT blocked by ReadOnly guard.
        for (i, kind) in ["read", "search", "list", "fetch_readonly"]
            .into_iter()
            .enumerate()
        {
            let dec = ro_broker
                .decide(
                    PermissionPrompt {
                        request_id: format!("ro_allow_{i}"),
                        received_seq: 1,
                        params_digest: String::new(),
                        tool_call_id: None,
                        scope_tool_call_id: None,
                        scope_session_id: None,
                        title: format!("RO op {kind}"),
                        kind: Some(kind.to_string()),
                        locations: vec![AgentToolCallLocation {
                            path: inside.to_string_lossy().into_owned(),
                            line: None,
                        }],
                        options: sample_options(),
                    },
                    CancellationToken::new(),
                )
                .await;
            assert!(
                dec.is_allowed(),
                "read-only kind `{kind}` should be allowed"
            );
        }

        // Workspace + Policy still allows edit/execute as before.
        let ws_broker = CompositePermissionBroker::new(
            sb,
            AgentAccessLevel::Workspace,
            ApprovalMode::Policy,
            5_000,
            sink,
            pending,
            refused,
            None,
        );
        let ws_dec = ws_broker
            .decide(
                PermissionPrompt {
                    request_id: "ws_edit".into(),
                    received_seq: 1,
                    params_digest: String::new(),
                    tool_call_id: None,
                    scope_tool_call_id: None,
                    scope_session_id: None,
                    title: "Edit file".into(),
                    kind: Some("edit".into()),
                    locations: vec![AgentToolCallLocation {
                        path: inside.to_string_lossy().into_owned(),
                        line: None,
                    }],
                    options: sample_options(),
                },
                CancellationToken::new(),
            )
            .await;
        assert!(ws_dec.is_allowed());
    }
}
