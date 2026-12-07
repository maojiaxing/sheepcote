//! `agent` namespace service (authoritative registry + zero-disk in-memory presence/heartbeat).

use crate::security::HubPolicyEngine;
use crate::services::events::EventBus;
use crate::services::paginate_sorted;
use sheepcote_core::ports::PrincipalRecord;
use sheepcote_proto::methods::{
    AgentGetParams, AgentHeartbeatParams, AgentHeartbeatResult, AgentListParams, AgentListResult,
    AgentPresence, AgentRecord, AgentRegisterParams, AgentUnregisterParams, AgentUnregisterResult,
    EventPayload,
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

/// Hub-authoritative logical agent registry with memory-only presence & heartbeat state.
#[derive(Clone)]
pub struct AgentService {
    storage: StorageHandle,
    events: EventBus,
    policy: HubPolicyEngine,
    presence: Arc<Mutex<HashMap<String, PresenceEntry>>>,
    heartbeat_timeout_ms: Arc<AtomicU64>,
}

impl AgentService {
    pub fn new(storage: StorageHandle, events: EventBus, heartbeat_timeout_s: u64) -> Self {
        Self {
            storage,
            events,
            policy: HubPolicyEngine::new(),
            presence: Arc::new(Mutex::new(HashMap::new())),
            heartbeat_timeout_ms: Arc::new(AtomicU64::new(heartbeat_timeout_s * 1000)),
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
}

pub fn labels_match(
    agent_labels: &BTreeMap<String, String>,
    required: &BTreeMap<String, String>,
) -> bool {
    required
        .iter()
        .all(|(k, v)| agent_labels.get(k).is_some_and(|av| av == v))
}
