//! `inbox` namespace service: 6-state leased queue, per-agent `Notify`, hop/fanout/rate
//! circuit breakers, atomic attachment verification, and 1s lease expiry sweep.

use crate::security::HubPolicyEngine;
use crate::services::agent::{labels_match, AgentService};
use crate::services::events::EventBus;
use crate::services::paginate_sorted;
use sheepcote_core::config::HubConfig;
use sheepcote_core::ports::{CallContext, PrincipalRecord};
use sheepcote_proto::methods::{
    AgentTarget, DeliveryItem, DeliveryStatus, EventPayload, InboxAckParams, InboxCancelParams,
    InboxCancelResult, InboxFailParams, InboxGetParams, InboxHoldParams, InboxLeaseResult,
    InboxListParams, InboxListResult, InboxMessage, InboxPollParams, InboxPollResult,
    InboxReleaseParams, InboxReleaseResult, InboxReplyParams, InboxSendParams, InboxSendResult,
    InboxState, InboxStateResult,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use sheepcote_storage::{CommandResult, IdempotencyCommit, StorageCommand, StorageHandle};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Debug, Clone)]
pub struct InboxPolicyConfig {
    pub delivery_lease_ms: u64,
    pub ack_lease_ms: u64,
    pub max_hold_extend_ms: u64,
    pub max_hold_total_ms: u64,
    pub max_retries: u32,
    pub max_releases: u32,
    pub release_base_backoff_ms: u64,
    pub release_max_backoff_ms: u64,
    pub max_hops: u32,
    pub max_fanout: u32,
    pub send_rate_per_agent_min: u32,
    pub send_rate_per_principal_min: u32,
}

impl From<&HubConfig> for InboxPolicyConfig {
    fn from(c: &HubConfig) -> Self {
        Self {
            delivery_lease_ms: c.inbox_delivery_lease_s.saturating_mul(1000),
            ack_lease_ms: c.inbox_ack_lease_s.saturating_mul(1000),
            max_hold_extend_ms: c.inbox_max_hold_extend_s.saturating_mul(1000),
            max_hold_total_ms: c.inbox_max_hold_total_s.saturating_mul(1000),
            max_retries: c.inbox_max_retries,
            max_releases: c.inbox_max_releases,
            release_base_backoff_ms: c.inbox_release_base_backoff_s.saturating_mul(1000),
            release_max_backoff_ms: c.inbox_release_max_backoff_s.saturating_mul(1000),
            max_hops: c.inbox_max_hops,
            max_fanout: c.inbox_max_fanout,
            send_rate_per_agent_min: c.inbox_send_rate_per_agent_min,
            send_rate_per_principal_min: c.inbox_send_rate_per_principal_min,
        }
    }
}

/// Sliding 60-second window rate limiter.
#[derive(Default)]
struct RateBuckets {
    windows: HashMap<String, VecDeque<Instant>>,
}

impl RateBuckets {
    fn check_and_record(&mut self, key: &str, limit_per_min: u32) -> Result<(), u64> {
        let now = Instant::now();
        let cutoff = now.checked_sub(Duration::from_secs(60)).unwrap_or(now);
        let q = self.windows.entry(key.to_string()).or_default();
        while q.front().is_some_and(|&t| t <= cutoff) {
            q.pop_front();
        }
        if q.len() as u32 >= limit_per_min {
            let oldest = q.front().copied().unwrap_or(now);
            let wait = Duration::from_secs(60)
                .saturating_sub(now.saturating_duration_since(oldest))
                .as_millis() as u64;
            return Err(wait.max(100));
        }
        q.push_back(now);
        Ok(())
    }
}

/// Hub-authoritative 6-state leased inbox service.
#[derive(Clone)]
pub struct InboxService {
    storage: StorageHandle,
    agents: AgentService,
    events: EventBus,
    policy: HubPolicyEngine,
    cfg: Arc<RwLock<InboxPolicyConfig>>,
    agent_notifiers: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
    agent_rate: Arc<Mutex<RateBuckets>>,
    principal_rate: Arc<Mutex<RateBuckets>>,
}

impl InboxService {
    pub fn new(
        storage: StorageHandle,
        agents: AgentService,
        events: EventBus,
        hub_cfg: &HubConfig,
    ) -> Self {
        Self {
            storage,
            agents,
            events,
            policy: HubPolicyEngine::new(),
            cfg: Arc::new(RwLock::new(InboxPolicyConfig::from(hub_cfg))),
            agent_notifiers: Arc::new(Mutex::new(HashMap::new())),
            agent_rate: Arc::new(Mutex::new(RateBuckets::default())),
            principal_rate: Arc::new(Mutex::new(RateBuckets::default())),
        }
    }

    pub fn update_config(&self, hub_cfg: &HubConfig) {
        *self.cfg.write().unwrap() = InboxPolicyConfig::from(hub_cfg);
    }

    fn notifier_for(&self, agent_id: &str) -> Arc<Notify> {
        let mut map = self.agent_notifiers.lock().unwrap();
        map.entry(agent_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn wake_agent(&self, agent_id: &str) {
        if let Some(n) = self.agent_notifiers.lock().unwrap().get(agent_id).cloned() {
            n.notify_waiters();
        }
    }

    pub async fn send(
        &self,
        principal: &PrincipalRecord,
        params: InboxSendParams,
        idempotency: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> Result<InboxSendResult, RpcError> {
        let now = self.storage.now_ms();
        let cfg = self.cfg.read().unwrap().clone();

        // Fast-path idempotency replay check before rate limiting
        if let Some(ref idem) = idempotency {
            if let Some(rec) =
                self.storage
                    .get_idempotency(&idem.principal_id, &idem.method, &idem.key, now)?
            {
                if rec.params_hash != idem.params_hash {
                    return Err(RpcError::from_kind(
                        ErrorKind::Conflict,
                        "idempotency_key reused with different parameters",
                    ));
                }
                return serde_json::from_value(rec.response_json).map_err(|e| {
                    RpcError::from_kind(ErrorKind::Internal, format!("replay decode: {e}"))
                });
            }
        }

        // Validate optional `sender_agent_id` ownership
        if let Some(ref sender_aid) = params.sender_agent_id {
            let sender_agent = self.storage.get_agent(sender_aid).ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("sender_agent_id `{sender_aid}` not found"),
                )
            })?;
            if !principal.is_admin() && sender_agent.owner_principal_id != principal.id {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("sender_agent_id `{sender_aid}` belongs to another principal"),
                ));
            }
        }

        // Dual-tier sliding-window rate limit:
        // Tier 1: per (principal.id, sender_agent_id | "_anonymous_") (default 60/min)
        // Tier 2: per principal.id (default 200/min)
        let agent_bucket_key = format!(
            "{}::{}",
            principal.id,
            params.sender_agent_id.as_deref().unwrap_or("_anonymous_")
        );
        if let Err(retry_ms) = self
            .agent_rate
            .lock()
            .unwrap()
            .check_and_record(&agent_bucket_key, cfg.send_rate_per_agent_min)
        {
            return Err(RpcError::from_kind(
                ErrorKind::RateLimited,
                "per-agent inbox.send rate limit exceeded",
            )
            .with_retry_after(retry_ms));
        }
        if let Err(retry_ms) = self
            .principal_rate
            .lock()
            .unwrap()
            .check_and_record(&principal.id, cfg.send_rate_per_principal_min)
        {
            return Err(RpcError::from_kind(
                ErrorKind::RateLimited,
                "per-principal inbox.send rate limit exceeded",
            )
            .with_retry_after(retry_ms));
        }

        // Resolve parent_msg_id -> thread_id inheritance & hop_count circuit breaker
        let (thread_id, hop_count) = if let Some(ref parent_id) = params.parent_msg_id {
            let parent = self.storage.get_inbox_message(parent_id)?.ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("parent_msg_id `{parent_id}` not found"),
                )
            })?;
            let next_hop = parent.hop_count.saturating_add(1);
            if next_hop > cfg.max_hops {
                return Err(RpcError::from_kind(
                    ErrorKind::QuotaExceeded,
                    format!("hop_count {next_hop} exceeds max_hops {}", cfg.max_hops),
                ));
            }
            (parent.thread_id, next_hop)
        } else {
            let tid = params
                .thread_id
                .clone()
                .unwrap_or_else(|| format!("thr_{}", ulid::Ulid::new()));
            (tid, 0u32)
        };

        // Resolve target agent(s)
        let matched_agents = match &params.target {
            AgentTarget::Id { agent_id } => {
                let agent = self.storage.get_agent(agent_id).ok_or_else(|| {
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("target agent `{agent_id}` not found"),
                    )
                })?;
                vec![agent]
            }
            AgentTarget::Selector {
                match_labels,
                machine,
                online_only,
            } => {
                let candidates: Vec<_> = self
                    .storage
                    .list_agents()
                    .into_iter()
                    .filter(|a| {
                        if let Some(ref mid) = machine {
                            if a.machine_id.as_deref() != Some(mid.as_str()) {
                                return false;
                            }
                        }
                        if *online_only && !self.agents.is_online(&a.agent_id) {
                            return false;
                        }
                        labels_match(&a.labels, match_labels)
                    })
                    .collect();
                if candidates.len() as u32 > cfg.max_fanout {
                    return Err(RpcError::from_kind(
                        ErrorKind::QuotaExceeded,
                        format!(
                            "Selector matched {} agents, exceeding max_fanout {}",
                            candidates.len(),
                            cfg.max_fanout
                        ),
                    ));
                }
                candidates
            }
        };

        if matched_agents.is_empty() {
            let empty_res = InboxSendResult {
                thread_id,
                matched: 0,
                deliveries: Vec::new(),
            };
            if let Some(idem) = idempotency {
                let _ = self
                    .storage
                    .execute_with_idempotency(
                        StorageCommand::RecordIdempotencyOnly,
                        Some(idem),
                        serde_json::to_value(&empty_res).ok(),
                    )
                    .await?;
            }
            return Ok(empty_res);
        }

        let attachments = params.attachments.unwrap_or_default();
        let attachments_to_verify: Vec<_> = attachments
            .iter()
            .map(|att| {
                let can_read = self.policy.can_read_namespace(principal, &att.namespace);
                (att.clone(), can_read)
            })
            .collect();

        let mut messages_to_insert = Vec::new();
        let mut deliveries = Vec::with_capacity(matched_agents.len());

        for agent in &matched_agents {
            if !self.policy.can_send_to_agent(principal, agent) {
                deliveries.push(DeliveryItem {
                    agent_id: agent.agent_id.clone(),
                    msg_id: None,
                    status: DeliveryStatus::RejectedAllowFrom,
                });
                continue;
            }
            let msg_id = format!("msg_{}", ulid::Ulid::new());
            messages_to_insert.push(InboxMessage {
                msg_id: msg_id.clone(),
                thread_id: thread_id.clone(),
                parent_msg_id: params.parent_msg_id.clone(),
                from_principal_id: principal.id.clone(),
                sender_agent_id: params.sender_agent_id.clone(),
                to_agent_id: agent.agent_id.clone(),
                hop_count,
                state: InboxState::Queued,
                lease_id: None,
                lease_expires_at_ms: None,
                visible_after_ms: now,
                retry_count: 0,
                release_count: 0,
                cancel_requested: false,
                payload: params.payload.clone(),
                attachments: attachments.clone(),
                reply_payload: None,
                reply_attachments: None,
                reason: None,
                trace_id: trace_id.clone(),
                created_at_ms: now,
                updated_at_ms: now,
            });
            deliveries.push(DeliveryItem {
                agent_id: agent.agent_id.clone(),
                msg_id: Some(msg_id),
                status: DeliveryStatus::Delivered,
            });
        }

        let result_obj = InboxSendResult {
            thread_id: thread_id.clone(),
            matched: matched_agents.len() as u32,
            deliveries,
        };
        let idem_val = serde_json::to_value(&result_obj).ok();

        let cmd_res = self
            .storage
            .execute_with_idempotency(
                StorageCommand::InboxSend {
                    messages: messages_to_insert.clone(),
                    attachments_to_verify,
                    now_ms: now,
                },
                idempotency,
                idem_val,
            )
            .await?;

        if let CommandResult::IdempotentReplay(v) = cmd_res {
            return serde_json::from_value(v).map_err(|e| {
                RpcError::from_kind(ErrorKind::Internal, format!("replay decode: {e}"))
            });
        }

        for msg in &messages_to_insert {
            self.events.publish(
                EventPayload::InboxStateChanged {
                    msg_id: msg.msg_id.clone(),
                    thread_id: Some(msg.thread_id.clone()),
                    agent_id: msg.to_agent_id.clone(),
                    state: InboxState::Queued,
                    reason: None,
                },
                trace_id.clone(),
            );
            self.wake_agent(&msg.to_agent_id);
        }

        Ok(result_obj)
    }

    pub async fn poll(
        &self,
        ctx: &CallContext,
        params: InboxPollParams,
        trace_id: Option<String>,
    ) -> Result<InboxPollResult, RpcError> {
        let agent = self.storage.get_agent(&params.agent_id).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("agent `{}` not found", params.agent_id),
            )
        })?;
        if !self.policy.can_poll_agent(&ctx.principal, &agent) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "principal not authorized to poll agent `{}`",
                    params.agent_id
                ),
            ));
        }

        let mut wait_ms = params.wait_ms.unwrap_or(20_000);
        if let Some(cap) = ctx.max_blocking_timeout {
            wait_ms = wait_ms.min(cap.as_millis() as u64);
        }
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        let notify = self.notifier_for(&params.agent_id);

        loop {
            let notified = notify.notified();
            let now = self.storage.now_ms();
            let lease_ms = self.cfg.read().unwrap().delivery_lease_ms;
            let lease_id = format!("ls_{}", ulid::Ulid::new());

            let claimed = match self
                .storage
                .execute(StorageCommand::InboxPollClaim {
                    agent_id: params.agent_id.clone(),
                    now_ms: now,
                    lease_duration_ms: lease_ms,
                    lease_id,
                })
                .await?
            {
                CommandResult::OptionalInboxMessage(m) => m,
                _ => None,
            };

            if let Some(msg) = claimed {
                self.events.publish(
                    EventPayload::InboxStateChanged {
                        msg_id: msg.msg_id.clone(),
                        thread_id: Some(msg.thread_id.clone()),
                        agent_id: msg.to_agent_id.clone(),
                        state: InboxState::Delivered,
                        reason: None,
                    },
                    trace_id,
                );
                return Ok(InboxPollResult { message: Some(msg) });
            }

            let now_inst = Instant::now();
            if now_inst >= deadline {
                return Ok(InboxPollResult { message: None });
            }
            let remaining = deadline
                .saturating_duration_since(now_inst)
                .min(Duration::from_millis(500));
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }

    fn verify_msg_poller(&self, principal: &PrincipalRecord, msg_id: &str) -> Result<(), RpcError> {
        if principal.is_admin() {
            return Ok(());
        }
        let Some(msg) = self.storage.get_inbox_message(msg_id)? else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("inbox message `{msg_id}` not found"),
            ));
        };
        let Some(agent) = self.storage.get_agent(&msg.to_agent_id) else {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "target agent no longer exists",
            ));
        };
        if !self.policy.can_poll_agent(principal, &agent) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "principal not authorized to operate on this agent's lease",
            ));
        }
        Ok(())
    }

    pub async fn ack(
        &self,
        principal: &PrincipalRecord,
        params: InboxAckParams,
        trace_id: Option<String>,
    ) -> Result<InboxLeaseResult, RpcError> {
        self.verify_msg_poller(principal, &params.msg_id)?;
        let ack_lease_ms = self.cfg.read().unwrap().ack_lease_ms;
        let now = self.storage.now_ms();
        let msg = match self
            .storage
            .execute(StorageCommand::InboxAck {
                msg_id: params.msg_id,
                lease_id: params.lease_id,
                now_ms: now,
                ack_lease_ms,
            })
            .await?
        {
            CommandResult::InboxMessage(m) => m,
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };
        self.events.publish(
            EventPayload::InboxStateChanged {
                msg_id: msg.msg_id,
                thread_id: Some(msg.thread_id),
                agent_id: msg.to_agent_id,
                state: msg.state,
                reason: None,
            },
            trace_id,
        );
        Ok(InboxLeaseResult {
            state: msg.state,
            lease_expires_at_ms: msg.lease_expires_at_ms.unwrap_or(now),
        })
    }

    pub async fn hold(
        &self,
        principal: &PrincipalRecord,
        params: InboxHoldParams,
    ) -> Result<InboxLeaseResult, RpcError> {
        self.verify_msg_poller(principal, &params.msg_id)?;
        let cfg = self.cfg.read().unwrap().clone();
        let now = self.storage.now_ms();
        let msg = match self
            .storage
            .execute(StorageCommand::InboxHold {
                msg_id: params.msg_id,
                lease_id: params.lease_id,
                extend_ms: params.extend_ms,
                max_extend_ms: cfg.max_hold_extend_ms,
                max_total_ms: cfg.max_hold_total_ms,
                now_ms: now,
            })
            .await?
        {
            CommandResult::InboxMessage(m) => m,
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };
        Ok(InboxLeaseResult {
            state: msg.state,
            lease_expires_at_ms: msg.lease_expires_at_ms.unwrap_or(now),
        })
    }

    pub async fn release(
        &self,
        principal: &PrincipalRecord,
        params: InboxReleaseParams,
        trace_id: Option<String>,
    ) -> Result<InboxReleaseResult, RpcError> {
        self.verify_msg_poller(principal, &params.msg_id)?;
        let cfg = self.cfg.read().unwrap().clone();
        let now = self.storage.now_ms();
        let msg = match self
            .storage
            .execute(StorageCommand::InboxRelease {
                msg_id: params.msg_id,
                lease_id: params.lease_id,
                reason: params.reason,
                now_ms: now,
                max_releases: cfg.max_releases,
                base_backoff_ms: cfg.release_base_backoff_ms,
                max_backoff_ms: cfg.release_max_backoff_ms,
            })
            .await?
        {
            CommandResult::InboxMessage(m) => m,
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };
        self.events.publish(
            EventPayload::InboxStateChanged {
                msg_id: msg.msg_id,
                thread_id: Some(msg.thread_id),
                agent_id: msg.to_agent_id.clone(),
                state: msg.state,
                reason: msg.reason,
            },
            trace_id,
        );
        Ok(InboxReleaseResult {
            state: msg.state,
            visible_after_ms: msg.visible_after_ms,
        })
    }

    pub async fn reply(
        &self,
        principal: &PrincipalRecord,
        params: InboxReplyParams,
        trace_id: Option<String>,
    ) -> Result<InboxStateResult, RpcError> {
        self.verify_msg_poller(principal, &params.msg_id)?;
        let now = self.storage.now_ms();
        let attachments = params.attachments.unwrap_or_default();
        let attachments_readable: Vec<bool> = attachments
            .iter()
            .map(|a| self.policy.can_read_namespace(principal, &a.namespace))
            .collect();

        let msg = match self
            .storage
            .execute(StorageCommand::InboxReply {
                msg_id: params.msg_id,
                lease_id: params.lease_id,
                payload: params.payload,
                attachments,
                attachments_readable,
                now_ms: now,
            })
            .await?
        {
            CommandResult::InboxMessage(m) => m,
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };
        self.events.publish(
            EventPayload::InboxStateChanged {
                msg_id: msg.msg_id,
                thread_id: Some(msg.thread_id),
                agent_id: msg.to_agent_id,
                state: msg.state,
                reason: None,
            },
            trace_id,
        );
        Ok(InboxStateResult { state: msg.state })
    }

    pub async fn fail(
        &self,
        principal: &PrincipalRecord,
        params: InboxFailParams,
        trace_id: Option<String>,
    ) -> Result<InboxStateResult, RpcError> {
        self.verify_msg_poller(principal, &params.msg_id)?;
        let now = self.storage.now_ms();
        let msg = match self
            .storage
            .execute(StorageCommand::InboxFail {
                msg_id: params.msg_id,
                lease_id: params.lease_id,
                reason: params.reason,
                now_ms: now,
            })
            .await?
        {
            CommandResult::InboxMessage(m) => m,
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };
        self.events.publish(
            EventPayload::InboxStateChanged {
                msg_id: msg.msg_id,
                thread_id: Some(msg.thread_id),
                agent_id: msg.to_agent_id,
                state: msg.state,
                reason: msg.reason,
            },
            trace_id,
        );
        Ok(InboxStateResult { state: msg.state })
    }

    pub async fn cancel(
        &self,
        principal: &PrincipalRecord,
        params: InboxCancelParams,
        trace_id: Option<String>,
    ) -> Result<InboxCancelResult, RpcError> {
        let now = self.storage.now_ms();
        let (msg, notify_cancel) = match self
            .storage
            .execute(StorageCommand::InboxCancel {
                msg_id: params.msg_id,
                caller_principal_id: principal.id.clone(),
                caller_is_admin: principal.is_admin(),
                now_ms: now,
            })
            .await?
        {
            CommandResult::InboxCancelOutcome {
                message,
                notify_cancel_requested,
            } => (message, notify_cancel_requested),
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                ));
            }
        };

        if notify_cancel {
            self.events.publish(
                EventPayload::InboxCancelRequested {
                    msg_id: msg.msg_id.clone(),
                    agent_id: msg.to_agent_id.clone(),
                },
                trace_id,
            );
        } else if msg.state == InboxState::Failed && msg.reason.as_deref() == Some("cancelled") {
            self.events.publish(
                EventPayload::InboxStateChanged {
                    msg_id: msg.msg_id.clone(),
                    thread_id: Some(msg.thread_id.clone()),
                    agent_id: msg.to_agent_id.clone(),
                    state: InboxState::Failed,
                    reason: msg.reason.clone(),
                },
                trace_id,
            );
        }

        Ok(InboxCancelResult {
            state: msg.state,
            cancel_requested: if msg.state.is_terminal() {
                false
            } else {
                msg.cancel_requested
            },
        })
    }

    pub fn get(
        &self,
        principal: &PrincipalRecord,
        params: InboxGetParams,
    ) -> Result<InboxMessage, RpcError> {
        let msg = self
            .storage
            .get_inbox_message(&params.msg_id)?
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("inbox message `{}` not found", params.msg_id),
                )
            })?;
        let target_agent = self.storage.get_agent(&msg.to_agent_id);
        if !self
            .policy
            .can_read_message_attachment(principal, &msg, target_agent.as_ref())
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "not authorized to view this inbox message",
            ));
        }
        Ok(msg)
    }

    pub fn list(
        &self,
        principal: &PrincipalRecord,
        params: InboxListParams,
    ) -> Result<InboxListResult, RpcError> {
        let include_archived = params.include_archived.unwrap_or(false);
        let all = self.storage.list_inbox_messages(include_archived)?;
        let filtered: Vec<InboxMessage> = all
            .into_iter()
            .filter(|m| {
                let target_agent = self.storage.get_agent(&m.to_agent_id);
                if !self
                    .policy
                    .can_read_message_attachment(principal, m, target_agent.as_ref())
                {
                    return false;
                }
                if let Some(ref aid) = params.agent_id {
                    if &m.to_agent_id != aid {
                        return false;
                    }
                }
                if let Some(ref tid) = params.thread_id {
                    if &m.thread_id != tid {
                        return false;
                    }
                }
                if let Some(st) = params.state {
                    if m.state != st {
                        return false;
                    }
                }
                if let Some(ref tr) = params.trace_id {
                    if m.trace_id.as_deref() != Some(tr.as_str()) {
                        return false;
                    }
                }
                true
            })
            .collect();

        let (items, next_cursor) =
            paginate_sorted(filtered, params.cursor.as_deref(), params.limit, |m| {
                m.msg_id.as_str()
            });
        Ok(InboxListResult { items, next_cursor })
    }

    /// 1s cadence lease expiry sweeper: transitions expired leases, emits `InboxStateChanged`,
    /// and wakes per-agent `Notify` for re-queued items.
    pub async fn sweep_expired_leases(&self) {
        let now = self.storage.now_ms();
        let max_retries = self.cfg.read().unwrap().max_retries;
        if let Ok(transitioned) = self.storage.sweep_expired_leases(now, max_retries).await {
            for msg in transitioned {
                self.events.publish(
                    EventPayload::InboxStateChanged {
                        msg_id: msg.msg_id,
                        thread_id: Some(msg.thread_id),
                        agent_id: msg.to_agent_id.clone(),
                        state: msg.state,
                        reason: msg.reason,
                    },
                    msg.trace_id,
                );
                if msg.state == InboxState::Queued {
                    self.wake_agent(&msg.to_agent_id);
                }
            }
        }
    }
}
