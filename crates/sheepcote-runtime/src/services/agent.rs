//! `agent` namespace service (authoritative registry + zero-disk in-memory presence/heartbeat).

use crate::security::CloudPolicyEngine;
use crate::services::events::EventBus;
use crate::services::paginate_sorted;
use sheepcote_core::ports::PrincipalRecord;
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentGetParams, AgentHeartbeatParams, AgentHeartbeatResult, AgentListParams,
    AgentListResult, AgentPresence, AgentProfileInfo, AgentRecord, AgentRegisterParams,
    AgentSessionCloseParams, AgentSessionGetParams, AgentSessionListParams, AgentSessionListResult,
    AgentSessionOpenParams, AgentSessionRecord, AgentSessionState, AgentTurnGetResult,
    AgentTurnState, AgentUnregisterParams, AgentUnregisterResult, EventPayload, McpServerSpec,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use sheepcote_storage::{
    CommandResult, IdempotencyCommit, StorageCommand, StorageHandle, StoredAgentRecord,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
struct PresenceEntry {
    presence: AgentPresence,
    last_seen_ms: u64,
    conn_id: u64,
}

#[derive(Debug, Clone)]
struct SessionTurnOverlay {
    machine_id: String,
    active_turn_id: Option<String>,
    active_turn_state: Option<AgentTurnState>,
    last_turn_id: Option<String>,
    last_turn_state: Option<AgentTurnState>,
    last_turn_seq: Option<u64>,
    last_turn_interrupted: bool,
}

/// Cloud-authoritative logical agent registry, managed agent session metadata service,
/// and zero-disk in-memory presence/active-turn state.
#[derive(Clone)]
pub struct AgentService {
    storage: StorageHandle,
    events: EventBus,
    policy: CloudPolicyEngine,
    presence: Arc<Mutex<HashMap<String, PresenceEntry>>>,
    heartbeat_timeout_ms: Arc<AtomicU64>,
    session_turns: Arc<Mutex<HashMap<String, SessionTurnOverlay>>>,
    profile_cache: Arc<Mutex<HashMap<String, Vec<AgentProfileInfo>>>>,
    /// Ephemeral session-scoped MCP servers bound via `agent.session_open` (never persisted to redb).
    session_mcp_servers: Arc<Mutex<HashMap<String, Vec<McpServerSpec>>>>,
}

impl AgentService {
    pub fn new(storage: StorageHandle, events: EventBus, heartbeat_timeout_s: u64) -> Self {
        Self {
            storage,
            events,
            policy: CloudPolicyEngine::new(),
            presence: Arc::new(Mutex::new(HashMap::new())),
            heartbeat_timeout_ms: Arc::new(AtomicU64::new(heartbeat_timeout_s * 1000)),
            session_turns: Arc::new(Mutex::new(HashMap::new())),
            profile_cache: Arc::new(Mutex::new(HashMap::new())),
            session_mcp_servers: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn update_heartbeat_timeout_s(&self, seconds: u64) {
        self.heartbeat_timeout_ms
            .store(seconds.saturating_mul(1000), Ordering::Relaxed);
    }

    pub fn to_public_record(&self, stored: StoredAgentRecord) -> AgentRecord {
        let (presence, last_seen_ms) = {
            let map = self.presence.lock().unwrap();
            match map.get(&stored.agent_id) {
                Some(p) => (p.presence, Some(p.last_seen_ms)),
                None => (AgentPresence::Offline, None),
            }
        };
        AgentRecord {
            agent_id: stored.agent_id,
            owner_principal_id: stored.owner_principal_id,
            machine_id: stored.machine_id,
            labels: stored.labels,
            allowed_pollers: stored.allowed_pollers,
            allow_from: stored.allow_from,
            presence,
            last_seen_ms,
        }
    }

    pub fn is_online(&self, agent_id: &str) -> bool {
        self.presence
            .lock()
            .unwrap()
            .get(agent_id)
            .is_some_and(|p| p.presence == AgentPresence::Online)
    }

    pub async fn register(
        &self,
        principal: &PrincipalRecord,
        conn_id: u64,
        params: AgentRegisterParams,
        idempotency: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> Result<AgentRecord, RpcError> {
        if params.agent_id.trim().is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "agent_id must not be empty",
            ));
        }

        let stored = StoredAgentRecord {
            agent_id: params.agent_id.clone(),
            owner_principal_id: principal.id.clone(),
            machine_id: params.machine_id.clone(),
            labels: params.labels.unwrap_or_default(),
            allowed_pollers: params.allowed_pollers.unwrap_or_default(),
            allow_from: params.allow_from.unwrap_or_default(),
        };

        let now = self.storage.now_ms();
        let expected_public = AgentRecord {
            agent_id: stored.agent_id.clone(),
            owner_principal_id: stored.owner_principal_id.clone(),
            machine_id: stored.machine_id.clone(),
            labels: stored.labels.clone(),
            allowed_pollers: stored.allowed_pollers.clone(),
            allow_from: stored.allow_from.clone(),
            presence: AgentPresence::Online,
            last_seen_ms: Some(now),
        };
        let idem_val = serde_json::to_value(&expected_public).ok();

        let res = self
            .storage
            .execute_with_idempotency(
                StorageCommand::UpsertAgent {
                    record: stored,
                    caller_principal_id: principal.id.clone(),
                    caller_is_admin: principal.is_admin(),
                },
                idempotency,
                idem_val,
            )
            .await?;

        match res {
            CommandResult::IdempotentReplay(val) => serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(
                    ErrorKind::Internal,
                    format!("idempotent replay decode: {e}"),
                )
            }),
            CommandResult::Agent(saved) => {
                // Monotonic conn_id CAS presence takeover
                let became_online = {
                    let mut map = self.presence.lock().unwrap();
                    let prev_online = map
                        .get(&saved.agent_id)
                        .is_some_and(|p| p.presence == AgentPresence::Online);
                    let allow_takeover = map
                        .get(&saved.agent_id)
                        .is_none_or(|p| conn_id == 0 || conn_id >= p.conn_id);
                    if allow_takeover {
                        map.insert(
                            saved.agent_id.clone(),
                            PresenceEntry {
                                presence: AgentPresence::Online,
                                last_seen_ms: now,
                                conn_id,
                            },
                        );
                    }
                    !prev_online
                };
                if became_online {
                    self.events.publish(
                        EventPayload::AgentPresenceChanged {
                            agent_id: saved.agent_id.clone(),
                            presence: AgentPresence::Online,
                            machine_id: saved.machine_id.clone(),
                        },
                        trace_id,
                    );
                }
                Ok(self.to_public_record(saved))
            }
            _ => Err(RpcError::from_kind(
                ErrorKind::Internal,
                "unexpected storage result",
            )),
        }
    }

    pub async fn unregister(
        &self,
        principal: &PrincipalRecord,
        params: AgentUnregisterParams,
        trace_id: Option<String>,
    ) -> Result<AgentUnregisterResult, RpcError> {
        let now = self.storage.now_ms();
        let existing = self.storage.get_agent(&params.agent_id);
        self.storage
            .execute(StorageCommand::DeleteAgent {
                agent_id: params.agent_id.clone(),
                caller_principal_id: principal.id.clone(),
                caller_is_admin: principal.is_admin(),
                force: params.force.unwrap_or(false),
                now_ms: now,
            })
            .await?;

        self.presence.lock().unwrap().remove(&params.agent_id);
        if let Some(a) = existing {
            self.events.publish(
                EventPayload::AgentPresenceChanged {
                    agent_id: a.agent_id,
                    presence: AgentPresence::Offline,
                    machine_id: a.machine_id,
                },
                trace_id,
            );
        }
        Ok(AgentUnregisterResult { unregistered: true })
    }

    /// Zero-disk in-memory heartbeat update.
    pub fn heartbeat(
        &self,
        principal: &PrincipalRecord,
        conn_id: u64,
        params: AgentHeartbeatParams,
        trace_id: Option<String>,
    ) -> Result<AgentHeartbeatResult, RpcError> {
        let agent = self.storage.get_agent(&params.agent_id).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("agent `{}` not found", params.agent_id),
            )
        })?;
        if !self.policy.can_poll_agent(principal, &agent) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "caller not authorized to heartbeat this agent",
            ));
        }

        let now = self.storage.now_ms();
        let became_online = {
            let mut map = self.presence.lock().unwrap();
            let prev_online = map
                .get(&agent.agent_id)
                .is_some_and(|p| p.presence == AgentPresence::Online);
            map.insert(
                agent.agent_id.clone(),
                PresenceEntry {
                    presence: AgentPresence::Online,
                    last_seen_ms: now,
                    conn_id,
                },
            );
            !prev_online
        };
        if became_online {
            self.events.publish(
                EventPayload::AgentPresenceChanged {
                    agent_id: agent.agent_id,
                    presence: AgentPresence::Online,
                    machine_id: agent.machine_id,
                },
                trace_id,
            );
        }
        Ok(AgentHeartbeatResult { ok: true })
    }

    pub fn get(
        &self,
        principal: &PrincipalRecord,
        params: AgentGetParams,
    ) -> Result<AgentRecord, RpcError> {
        let agent = self.storage.get_agent(&params.agent_id).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("agent `{}` not found", params.agent_id),
            )
        })?;
        if !principal.is_admin()
            && agent.owner_principal_id != principal.id
            && !self.policy.can_send_to_agent(principal, &agent)
            && !self.policy.can_poll_agent(principal, &agent)
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "not authorized to inspect this agent",
            ));
        }
        Ok(self.to_public_record(agent))
    }

    pub fn list(&self, principal: &PrincipalRecord, params: AgentListParams) -> AgentListResult {
        let online_only = params.online_only.unwrap_or(false);
        let match_labels = params.match_labels.unwrap_or_default();

        let filtered: Vec<AgentRecord> = self
            .storage
            .list_agents()
            .into_iter()
            .filter(|a| {
                if !principal.is_admin()
                    && a.owner_principal_id != principal.id
                    && !self.policy.can_send_to_agent(principal, a)
                    && !self.policy.can_poll_agent(principal, a)
                {
                    return false;
                }
                if let Some(ref mid) = params.machine_id {
                    if a.machine_id.as_deref() != Some(mid.as_str()) {
                        return false;
                    }
                }
                if !labels_match(&a.labels, &match_labels) {
                    return false;
                }
                if online_only && !self.is_online(&a.agent_id) {
                    return false;
                }
                true
            })
            .map(|a| self.to_public_record(a))
            .collect();

        let (items, next_cursor) =
            paginate_sorted(filtered, params.cursor.as_deref(), params.limit, |a| {
                a.agent_id.as_str()
            });
        AgentListResult { items, next_cursor }
    }

    /// Marks agents associated with a disconnected `conn_id` offline (monotonic CAS).
    pub fn on_session_closed(&self, conn_id: u64) {
        if conn_id == 0 {
            return;
        }
        let mut went_offline = Vec::new();
        {
            let mut map = self.presence.lock().unwrap();
            for (aid, entry) in map.iter_mut() {
                if entry.conn_id == conn_id && entry.presence == AgentPresence::Online {
                    entry.presence = AgentPresence::Offline;
                    went_offline.push(aid.clone());
                }
            }
        }
        for aid in went_offline {
            let machine_id = self.storage.get_agent(&aid).and_then(|a| a.machine_id);
            self.events.publish(
                EventPayload::AgentPresenceChanged {
                    agent_id: aid,
                    presence: AgentPresence::Offline,
                    machine_id,
                },
                None,
            );
        }
    }

    /// Periodic sweep marking stale agents Offline after `agent_heartbeat_timeout_s`.
    pub fn sweep_stale_heartbeats(&self) {
        let now = self.storage.now_ms();
        let timeout_ms = self.heartbeat_timeout_ms.load(Ordering::Relaxed);
        let mut went_offline = Vec::new();
        {
            let mut map = self.presence.lock().unwrap();
            for (aid, entry) in map.iter_mut() {
                if entry.presence == AgentPresence::Online
                    && now.saturating_sub(entry.last_seen_ms) >= timeout_ms
                {
                    entry.presence = AgentPresence::Offline;
                    went_offline.push(aid.clone());
                }
            }
        }
        for aid in went_offline {
            let machine_id = self.storage.get_agent(&aid).and_then(|a| a.machine_id);
            self.events.publish(
                EventPayload::AgentPresenceChanged {
                    agent_id: aid,
                    presence: AgentPresence::Offline,
                    machine_id,
                },
                None,
            );
        }
    }

    // ========================================================================
    // Managed Agent Sessions & In-Memory Active Turn Overlay
    // ========================================================================

    pub fn cache_machine_profiles(&self, machine_id: &str, items: Vec<AgentProfileInfo>) {
        self.profile_cache
            .lock()
            .unwrap()
            .insert(machine_id.to_string(), items);
    }

    pub fn get_cached_profile(
        &self,
        machine_id: &str,
        profile_id: &str,
    ) -> Option<AgentProfileInfo> {
        self.profile_cache
            .lock()
            .unwrap()
            .get(machine_id)?
            .iter()
            .find(|p| p.profile_id == profile_id)
            .cloned()
    }

    pub fn bind_session_mcp_servers(&self, session_id: &str, servers: Vec<McpServerSpec>) {
        if !servers.is_empty() {
            self.session_mcp_servers
                .lock()
                .unwrap()
                .insert(session_id.to_string(), servers);
        }
    }

    pub fn get_session_mcp_servers(&self, session_id: &str) -> Vec<McpServerSpec> {
        self.session_mcp_servers
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn clear_session_mcp_servers(&self, session_id: &str) {
        self.session_mcp_servers.lock().unwrap().remove(session_id);
    }

    pub fn overlay_session(&self, mut rec: AgentSessionRecord) -> AgentSessionRecord {
        if let Some(ov) = self.session_turns.lock().unwrap().get(&rec.session_id) {
            rec.active_turn_id = ov.active_turn_id.clone();
            rec.active_turn_state = ov.active_turn_state;
            if ov.last_turn_id.is_some() {
                rec.last_turn_id = ov.last_turn_id.clone();
                rec.last_turn_state = ov.last_turn_state;
                rec.last_turn_seq = ov.last_turn_seq;
                rec.last_turn_interrupted = ov.last_turn_interrupted;
            }
        }
        rec
    }

    /// Cloud-side fallback for `agent.turn_get` when Worker no longer holds the turn in memory
    /// or is currently unreachable.
    pub fn fallback_turn_get(
        &self,
        sess_rec: &AgentSessionRecord,
        turn_id: &str,
    ) -> Option<AgentTurnGetResult> {
        let overlaid = self.overlay_session(sess_rec.clone());
        if overlaid.active_turn_id.as_deref() == Some(turn_id) {
            return Some(AgentTurnGetResult {
                session_id: overlaid.session_id,
                turn_id: turn_id.to_string(),
                state: overlaid
                    .active_turn_state
                    .unwrap_or(AgentTurnState::Running),
                last_seq: 0,
                earliest_buffered_seq: None,
                evicted: true,
                interrupted: false,
                has_pending_permission: overlaid.active_turn_state
                    == Some(AgentTurnState::WaitingPermission),
            });
        }
        if overlaid.last_turn_id.as_deref() == Some(turn_id) {
            return Some(AgentTurnGetResult {
                session_id: overlaid.session_id,
                turn_id: turn_id.to_string(),
                state: overlaid.last_turn_state.unwrap_or(AgentTurnState::Failed),
                last_seq: overlaid.last_turn_seq.unwrap_or(0),
                earliest_buffered_seq: None,
                evicted: true,
                interrupted: overlaid.last_turn_interrupted,
                has_pending_permission: false,
            });
        }
        None
    }

    /// `agent.session_open`: pure Cloud validation + persistence (does not require Worker online).
    pub async fn session_open(
        &self,
        principal: &PrincipalRecord,
        machine_id: String,
        params: AgentSessionOpenParams,
        idempotency: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> Result<AgentSessionRecord, RpcError> {
        if params.profile_id.trim().is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "profile_id must not be empty",
            ));
        }
        self.policy.check_machine_allowed(principal, &machine_id)?;
        self.policy
            .check_agent_profile_allowed(principal, &params.profile_id)?;

        if let Some(ref aid) = params.bound_agent_id {
            let agent = self.storage.get_agent(aid).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("bound_agent_id `{aid}` not found"),
                )
            })?;
            if !self.policy.can_poll_agent(principal, &agent) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("caller is not authorized to bind session to agent `{aid}`"),
                ));
            }
        }

        let parent_session_id = params
            .parent_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let effective_access = if let Some(ref pid) = parent_session_id {
            let (parent, access) =
                crate::services::validate_child_session_chain(pid, params.access, |id| {
                    self.storage.get_agent_session(id).ok().flatten()
                })?;
            self.policy.check_agent_session_owner_with_user(
                principal,
                &parent.owner_principal_id,
                parent.owner_user_id.as_deref(),
            )?;
            access
        } else {
            params.access.unwrap_or(AgentAccessLevel::Workspace)
        };

        let session_mcps = params.mcp_servers;
        let now = self.storage.now_ms();
        let record = AgentSessionRecord {
            session_id: format!("ags_{}", ulid::Ulid::new()),
            owner_principal_id: principal.id.clone(),
            owner_user_id: principal.owner_user_id.clone(),
            machine_id: machine_id.clone(),
            profile_id: params.profile_id,
            bound_agent_id: params.bound_agent_id,
            forked_from_session_id: None,
            parent_session_id,
            parent_turn_id: params.parent_turn_id.filter(|s| !s.trim().is_empty()),
            parent_tool_call_id: params.parent_tool_call_id.filter(|s| !s.trim().is_empty()),
            role_label: params.role_label.filter(|s| !s.trim().is_empty()),
            native_session_id: params.native_session_id,
            cwd: params.cwd.filter(|s| !s.trim().is_empty()),
            extra_dirs: params.extra_dirs,
            model: params.model,
            access: effective_access,
            state: AgentSessionState::Active,
            labels: params.labels,
            created_at_ms: now,
            updated_at_ms: now,
            active_turn_id: None,
            active_turn_state: None,
            last_turn_id: None,
            last_turn_state: None,
            last_turn_seq: None,
            last_turn_interrupted: false,
        };
        let idem_val = serde_json::to_value(&record).ok();

        let res = self
            .storage
            .execute_with_idempotency(
                StorageCommand::UpsertAgentSession {
                    record,
                    caller_principal_id: principal.id.clone(),
                    caller_is_admin: principal.is_admin(),
                },
                idempotency,
                idem_val,
            )
            .await?;

        match res {
            CommandResult::IdempotentReplay(val) => serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(
                    ErrorKind::Internal,
                    format!("idempotent replay decode: {e}"),
                )
            }),
            CommandResult::AgentSession(saved) => {
                self.bind_session_mcp_servers(&saved.session_id, session_mcps);
                self.events.publish(
                    EventPayload::AgentSessionChanged {
                        machine_id: saved.machine_id.clone(),
                        session_id: saved.session_id.clone(),
                        profile_id: saved.profile_id.clone(),
                        state: saved.state,
                        parent_session_id: saved.parent_session_id.clone(),
                        parent_tool_call_id: saved.parent_tool_call_id.clone(),
                        role_label: saved.role_label.clone(),
                        native_session_id: saved.native_session_id.clone(),
                        resolved_cwd: saved.cwd.clone(),
                    },
                    trace_id,
                );
                Ok(self.overlay_session(saved))
            }
            _ => Err(RpcError::from_kind(
                ErrorKind::Internal,
                "unexpected storage result",
            )),
        }
    }

    pub fn session_get(
        &self,
        principal: &PrincipalRecord,
        params: AgentSessionGetParams,
    ) -> Result<AgentSessionRecord, RpcError> {
        let rec = self
            .storage
            .get_agent_session(&params.session_id)?
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("agent session `{}` not found", params.session_id),
                )
            })?;
        self.policy.check_agent_session_owner_with_user(
            principal,
            &rec.owner_principal_id,
            rec.owner_user_id.as_deref(),
        )?;
        Ok(self.overlay_session(rec))
    }

    pub fn session_list(
        &self,
        principal: &PrincipalRecord,
        params: AgentSessionListParams,
    ) -> Result<AgentSessionListResult, RpcError> {
        let filtered: Vec<AgentSessionRecord> = self
            .storage
            .list_agent_sessions()?
            .into_iter()
            .filter(|s| {
                if self
                    .policy
                    .check_agent_session_owner_with_user(
                        principal,
                        &s.owner_principal_id,
                        s.owner_user_id.as_deref(),
                    )
                    .is_err()
                {
                    return false;
                }
                if let Some(ref mid) = params.machine_id {
                    if &s.machine_id != mid {
                        return false;
                    }
                }
                if let Some(ref pid) = params.profile_id {
                    if &s.profile_id != pid {
                        return false;
                    }
                }
                if let Some(ref aid) = params.bound_agent_id {
                    if s.bound_agent_id.as_deref() != Some(aid.as_str()) {
                        return false;
                    }
                }
                if let Some(ref pid) = params.parent_session_id {
                    if s.parent_session_id.as_deref() != Some(pid.as_str()) {
                        return false;
                    }
                }
                if let Some(st) = params.state {
                    if s.state != st {
                        return false;
                    }
                }
                true
            })
            .map(|s| self.overlay_session(s))
            .collect();

        let (items, next_cursor) =
            paginate_sorted(filtered, params.cursor.as_deref(), params.limit, |s| {
                s.session_id.as_str()
            });
        Ok(AgentSessionListResult { items, next_cursor })
    }

    /// Marks session `Closed` in Cloud storage, clears in-memory turn overlay, and returns the record
    /// so the router can notify Worker `agent._worker_session_close`.
    pub async fn session_close_cloud(
        &self,
        principal: &PrincipalRecord,
        params: AgentSessionCloseParams,
        trace_id: Option<String>,
    ) -> Result<AgentSessionRecord, RpcError> {
        let now = self.storage.now_ms();
        let res = self
            .storage
            .execute(StorageCommand::CloseAgentSession {
                session_id: params.session_id.clone(),
                caller_principal_id: principal.id.clone(),
                caller_is_admin: principal.is_admin(),
                updated_at_ms: now,
            })
            .await?;

        let CommandResult::AgentSession(closed) = res else {
            return Err(RpcError::from_kind(
                ErrorKind::Internal,
                "unexpected storage result",
            ));
        };

        if let Some(ov) = self
            .session_turns
            .lock()
            .unwrap()
            .get_mut(&closed.session_id)
        {
            ov.active_turn_id = None;
            ov.active_turn_state = None;
        }
        self.clear_session_mcp_servers(&closed.session_id);

        self.events.publish(
            EventPayload::AgentSessionChanged {
                machine_id: closed.machine_id.clone(),
                session_id: closed.session_id.clone(),
                profile_id: closed.profile_id.clone(),
                state: closed.state,
                parent_session_id: closed.parent_session_id.clone(),
                parent_tool_call_id: closed.parent_tool_call_id.clone(),
                role_label: closed.role_label.clone(),
                native_session_id: closed.native_session_id.clone(),
                resolved_cwd: closed.cwd.clone(),
            },
            trace_id,
        );
        Ok(closed)
    }

    /// Returns `(machine_id, session_id, turn_id)` for all active descendant turns under `parent_session_id`.
    pub fn active_descendant_turns(
        &self,
        parent_session_id: &str,
    ) -> Vec<(String, String, String)> {
        let Ok(sessions) = self.storage.list_agent_sessions() else {
            return Vec::new();
        };
        let mut visited = vec![parent_session_id.to_string()];
        let mut idx = 0;
        let mut descendant_ids = Vec::new();
        while idx < visited.len() {
            let pid = visited[idx].clone();
            idx += 1;
            for s in &sessions {
                if s.parent_session_id.as_deref() == Some(pid.as_str())
                    && !visited.contains(&s.session_id)
                {
                    visited.push(s.session_id.clone());
                    descendant_ids.push(s.session_id.clone());
                }
            }
        }
        let turns = self.session_turns.lock().unwrap();
        descendant_ids
            .into_iter()
            .filter_map(|sid| {
                let ov = turns.get(&sid)?;
                let tid = ov.active_turn_id.clone()?;
                Some((ov.machine_id.clone(), sid, tid))
            })
            .collect()
    }

    /// Records a newly started turn in Cloud's zero-disk in-memory overlay.
    pub fn record_turn_started(&self, machine_id: &str, session_id: &str, turn_id: &str) {
        let mut map = self.session_turns.lock().unwrap();
        let entry = map
            .entry(session_id.to_string())
            .or_insert_with(|| SessionTurnOverlay {
                machine_id: machine_id.to_string(),
                active_turn_id: None,
                active_turn_state: None,
                last_turn_id: None,
                last_turn_state: None,
                last_turn_seq: None,
                last_turn_interrupted: false,
            });
        entry.machine_id = machine_id.to_string();
        entry.active_turn_id = Some(turn_id.to_string());
        entry.active_turn_state = Some(AgentTurnState::Running);
        entry.last_turn_id = Some(turn_id.to_string());
    }

    /// Applies `WorkerEvent::AgentSessionUpdated` with `machine_id` and `Active` guard.
    pub async fn apply_session_updated(
        &self,
        machine_id: &str,
        session_id: &str,
        native_session_id: String,
        resolved_cwd: Option<String>,
        trace_id: Option<String>,
    ) {
        let now = self.storage.now_ms();
        let res = self
            .storage
            .execute(StorageCommand::UpdateAgentSessionMeta {
                session_id: session_id.to_string(),
                machine_id: machine_id.to_string(),
                native_session_id: Some(native_session_id),
                resolved_cwd,
                updated_at_ms: now,
            })
            .await;

        if let Ok(CommandResult::AgentSession(updated)) = res {
            self.events.publish(
                EventPayload::AgentSessionChanged {
                    machine_id: updated.machine_id,
                    session_id: updated.session_id,
                    profile_id: updated.profile_id,
                    state: updated.state,
                    parent_session_id: updated.parent_session_id,
                    parent_tool_call_id: updated.parent_tool_call_id,
                    role_label: updated.role_label,
                    native_session_id: updated.native_session_id,
                    resolved_cwd: updated.cwd,
                },
                trace_id,
            );
        }
    }

    /// Applies `WorkerEvent::AgentTurnStateChanged` after validating `record.machine_id == machine_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_turn_state_changed(
        &self,
        machine_id: &str,
        session_id: &str,
        turn_id: String,
        state: AgentTurnState,
        stop_reason: Option<String>,
        last_seq: Option<u64>,
        trace_id: Option<String>,
    ) {
        let Ok(Some(rec)) = self.storage.get_agent_session(session_id) else {
            return;
        };
        if rec.machine_id != machine_id {
            return;
        }

        {
            let mut map = self.session_turns.lock().unwrap();
            let entry = map
                .entry(session_id.to_string())
                .or_insert_with(|| SessionTurnOverlay {
                    machine_id: machine_id.to_string(),
                    active_turn_id: None,
                    active_turn_state: None,
                    last_turn_id: None,
                    last_turn_state: None,
                    last_turn_seq: None,
                    last_turn_interrupted: false,
                });
            entry.last_turn_id = Some(turn_id.clone());
            if state.is_terminal() {
                if entry.active_turn_id.as_deref() == Some(turn_id.as_str()) {
                    entry.active_turn_id = None;
                    entry.active_turn_state = None;
                }
                entry.last_turn_state = Some(state);
                if last_seq.is_some() {
                    entry.last_turn_seq = last_seq;
                }
                entry.last_turn_interrupted = false;
            } else {
                entry.active_turn_id = Some(turn_id.clone());
                entry.active_turn_state = Some(state);
            }
        }

        if state.is_terminal() {
            let storage = self.storage.clone();
            let sid = session_id.to_string();
            let mid = machine_id.to_string();
            let tid = turn_id.clone();
            let now = storage.now_ms();
            tokio::spawn(async move {
                let _ = storage
                    .execute(StorageCommand::UpdateAgentSessionLastTurn {
                        session_id: sid,
                        machine_id: mid,
                        last_turn_id: tid,
                        last_turn_state: state,
                        last_turn_seq: last_seq,
                        last_turn_interrupted: false,
                        updated_at_ms: now,
                    })
                    .await;
            });
        }

        self.events.publish(
            EventPayload::AgentTurnStateChanged {
                machine_id: machine_id.to_string(),
                session_id: session_id.to_string(),
                turn_id,
                state,
                parent_session_id: rec.parent_session_id,
                stop_reason,
                last_seq,
            },
            trace_id,
        );
    }

    /// Reconciles Cloud's in-memory active turns for `machine_id` against Worker's live `active_turn_ids`
    /// upon tunnel reconnect or `--via` connect (R4: preserves turns across brief disconnects, clears
    /// stale entries after Worker restart).
    pub fn reconcile_machine_active_turns(&self, machine_id: &str, live_turn_ids: &[String]) {
        let mut stale_events = Vec::new();
        {
            let mut map = self.session_turns.lock().unwrap();
            for (sid, ov) in map.iter_mut() {
                if ov.machine_id != machine_id {
                    continue;
                }
                if let Some(ref tid) = ov.active_turn_id {
                    if !live_turn_ids.iter().any(|live| live == tid) {
                        stale_events.push((sid.clone(), tid.clone()));
                        ov.last_turn_id = Some(tid.clone());
                        ov.last_turn_state = Some(AgentTurnState::Failed);
                        ov.last_turn_interrupted = true;
                        ov.active_turn_id = None;
                        ov.active_turn_state = None;
                    }
                }
            }
        }
        for (sid, tid) in stale_events {
            let storage = self.storage.clone();
            let mid = machine_id.to_string();
            let sid_persist = sid.clone();
            let tid_persist = tid.clone();
            let now = storage.now_ms();
            tokio::spawn(async move {
                let _ = storage
                    .execute(StorageCommand::UpdateAgentSessionLastTurn {
                        session_id: sid_persist,
                        machine_id: mid,
                        last_turn_id: tid_persist,
                        last_turn_state: AgentTurnState::Failed,
                        last_turn_seq: None,
                        last_turn_interrupted: true,
                        updated_at_ms: now,
                    })
                    .await;
            });
            let parent_session_id = self
                .storage
                .get_agent_session(&sid)
                .ok()
                .flatten()
                .and_then(|r| r.parent_session_id);
            self.events.publish(
                EventPayload::AgentTurnStateChanged {
                    machine_id: machine_id.to_string(),
                    session_id: sid,
                    turn_id: tid,
                    state: AgentTurnState::Failed,
                    parent_session_id,
                    stop_reason: Some("worker_restarted".to_string()),
                    last_seq: None,
                },
                None,
            );
        }
    }
}

pub fn labels_match(
    agent_labels: &BTreeMap<String, String>,
    required: &BTreeMap<String, String>,
) -> bool {
    required
        .iter()
        .all(|(k, v)| agent_labels.get(k).is_some_and(|av| av == v))
}
