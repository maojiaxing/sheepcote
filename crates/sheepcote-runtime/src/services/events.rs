//! `events` service & bounded `(epoch_id, seq)` `EventBus` (16,384 entries / <= 32 MiB)
//! with multi-user `Principal` visibility filtering and `ResyncRequired` sentinel.

use crate::cloud_relay::CloudRelay;
use crate::security::CloudPolicyEngine;
use crate::services::agent::AgentService;
use crate::session::SessionHandle;
use sheepcote_core::ports::{CallContext, EventReceiver, PrincipalRecord};
use sheepcote_proto::frame::Frame;
use sheepcote_proto::methods::{
    clamp_list_limit, EventCursor, EventEnvelope, EventPayload, EventScope, EventsEmitParams,
    EventsPollParams, EventsPollResult, EventsSubscribeParams, EventsSubscribeResult,
    StoreEventFilter, WorkerEvent,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use sheepcote_storage::{StorageCommand, StorageHandle};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};

const MAX_EVENT_BUS_BYTES: usize = 32 * 1024 * 1024;
const RECENT_EXITED_TERMINALS_CAP: usize = 512;

struct RingEntry {
    envelope: EventEnvelope,
    approx_bytes: usize,
}

struct BusState {
    seq: u64,
    ring: VecDeque<RingEntry>,
    ring_bytes: usize,
    max_entries: usize,
    /// Retains owner_principal_id briefly after `TerminalExited` deletes `terminals_active`
    /// so non-admin owners still pass visibility checks for their own exit events.
    recent_exited_owners: HashMap<(String, String), String>,
    recent_exited_order: VecDeque<(String, String)>,
}

/// Authoritative in-memory `(epoch_id, seq)` event bus.
#[derive(Clone)]
pub struct EventBus {
    epoch_id: String,
    state: Arc<Mutex<BusState>>,
    tx: broadcast::Sender<EventEnvelope>,
    storage: StorageHandle,
    policy: CloudPolicyEngine,
}

impl EventBus {
    pub fn new(storage: StorageHandle, max_entries: usize) -> Self {
        let cap = max_entries.max(64);
        let (tx, _) = broadcast::channel(cap.min(4096));
        Self {
            epoch_id: format!("ep_{}", ulid::Ulid::new()),
            state: Arc::new(Mutex::new(BusState {
                seq: 0,
                ring: VecDeque::with_capacity(cap.min(2048)),
                ring_bytes: 0,
                max_entries: cap,
                recent_exited_owners: HashMap::new(),
                recent_exited_order: VecDeque::new(),
            })),
            tx,
            storage,
            policy: CloudPolicyEngine::new(),
        }
    }

    pub fn epoch_id(&self) -> &str {
        &self.epoch_id
    }

    pub fn current_seq(&self) -> u64 {
        self.state.lock().unwrap().seq
    }

    /// Publishes an event into the bounded ring buffer and broadcasts to live subscribers.
    pub fn publish(&self, payload: EventPayload, trace_id: Option<String>) -> EventEnvelope {
        let now_ms = self.storage.now_ms();
        let approx = serde_json::to_vec(&payload).map(|v| v.len()).unwrap_or(128) + 64;

        let env = {
            let mut st = self.state.lock().unwrap();
            st.seq = st.seq.saturating_add(1);
            let env = EventEnvelope {
                epoch_id: self.epoch_id.clone(),
                seq: st.seq,
                timestamp_ms: now_ms,
                trace_id,
                payload,
            };
            st.ring_bytes = st.ring_bytes.saturating_add(approx);
            st.ring.push_back(RingEntry {
                envelope: env.clone(),
                approx_bytes: approx,
            });
            while st.ring.len() > st.max_entries || st.ring_bytes > MAX_EVENT_BUS_BYTES {
                if let Some(evicted) = st.ring.pop_front() {
                    st.ring_bytes = st.ring_bytes.saturating_sub(evicted.approx_bytes);
                } else {
                    break;
                }
            }
            env
        };

        let _ = self.tx.send(env.clone());
        env
    }

    fn record_exited_terminal_owner(&self, machine_id: &str, terminal_id: &str, owner: String) {
        let mut st = self.state.lock().unwrap();
        let key = (machine_id.to_string(), terminal_id.to_string());
        st.recent_exited_owners.insert(key.clone(), owner);
        st.recent_exited_order.push_back(key);
        while st.recent_exited_order.len() > RECENT_EXITED_TERMINALS_CAP {
            if let Some(old) = st.recent_exited_order.pop_front() {
                st.recent_exited_owners.remove(&old);
            }
        }
    }

    fn is_visible(&self, principal: &PrincipalRecord, payload: &EventPayload) -> bool {
        self.policy.is_event_visible(
            principal,
            payload,
            |mid, tid| {
                if let Ok(Some(own)) = self.storage.get_terminal_owner(mid, tid) {
                    return Some(own.owner_principal_id);
                }
                self.state
                    .lock()
                    .unwrap()
                    .recent_exited_owners
                    .get(&(mid.to_string(), tid.to_string()))
                    .cloned()
            },
            |aid| self.storage.get_agent(aid),
            |mid| self.storage.get_inbox_message(mid).ok().flatten(),
            |sid| {
                self.storage
                    .get_agent_session(sid)
                    .ok()
                    .flatten()
                    .map(|s| s.owner_principal_id)
            },
        )
    }

    fn matches_scopes(scopes: &[EventScope], payload: &EventPayload) -> bool {
        if scopes.is_empty() {
            return true;
        }
        match payload.scope() {
            None => true, // ResyncRequired always passes
            Some(s) => scopes.contains(&s),
        }
    }

    fn matches_store_filter(filter: Option<&StoreEventFilter>, payload: &EventPayload) -> bool {
        let Some(f) = filter else {
            return true;
        };
        match payload {
            EventPayload::StoreUpdated { namespace, key, .. }
            | EventPayload::StoreDeleted { namespace, key, .. } => f.matches(namespace, key),
            _ => true,
        }
    }

    fn make_resync_envelope(&self, current_seq: u64, dropped_count: u64) -> EventEnvelope {
        EventEnvelope {
            epoch_id: self.epoch_id.clone(),
            seq: current_seq,
            timestamp_ms: self.storage.now_ms(),
            trace_id: None,
            payload: EventPayload::ResyncRequired {
                new_epoch_id: self.epoch_id.clone(),
                current_seq,
                dropped_count,
                affected_scopes: EventScope::ALL.to_vec(),
            },
        }
    }

    /// Creates a filtered live event stream (`EventReceiver`) for both Framed `events.subscribe`
    /// and HTTP SSE `GET /v1/events`.
    pub fn subscribe(
        &self,
        principal: PrincipalRecord,
        cursor: Option<EventCursor>,
        scopes: Vec<EventScope>,
    ) -> EventReceiver {
        self.subscribe_filtered(principal, cursor, scopes, None)
    }

    /// Creates a filtered live event stream with an optional `StoreEventFilter`.
    pub fn subscribe_filtered(
        &self,
        principal: PrincipalRecord,
        cursor: Option<EventCursor>,
        scopes: Vec<EventScope>,
        store_filter: Option<StoreEventFilter>,
    ) -> EventReceiver {
        let mut brx = self.tx.subscribe();
        let initial_events: Vec<EventEnvelope> = {
            let st = self.state.lock().unwrap();
            let current_seq = st.seq;
            match cursor {
                None => Vec::new(), // Tail from current_seq
                Some(c) => {
                    let oldest_seq = st
                        .ring
                        .front()
                        .map(|e| e.envelope.seq)
                        .unwrap_or(current_seq.saturating_add(1));
                    if c.epoch_id != self.epoch_id {
                        vec![self.make_resync_envelope(current_seq, current_seq)]
                    } else if c.seq > current_seq {
                        vec![self.make_resync_envelope(current_seq, 0)]
                    } else if c.seq < oldest_seq.saturating_sub(1) {
                        let dropped = oldest_seq.saturating_sub(1).saturating_sub(c.seq);
                        vec![self.make_resync_envelope(current_seq, dropped)]
                    } else {
                        st.ring
                            .iter()
                            .filter(|e| e.envelope.seq > c.seq)
                            .map(|e| e.envelope.clone())
                            .filter(|e| {
                                Self::matches_scopes(&scopes, &e.payload)
                                    && Self::matches_store_filter(store_filter.as_ref(), &e.payload)
                                    && self.is_visible(&principal, &e.payload)
                            })
                            .collect()
                    }
                }
            }
        };

        let mut last_sent_seq = initial_events
            .last()
            .map(|e| e.seq)
            .unwrap_or_else(|| self.current_seq());

        let (out_tx, out_rx) = mpsc::channel(256);
        let bus = self.clone();

        tokio::spawn(async move {
            for ev in initial_events {
                if out_tx.send(ev).await.is_err() {
                    return;
                }
            }
            loop {
                tokio::select! {
                    _ = out_tx.closed() => break,
                    res = brx.recv() => match res {
                        Ok(env) => {
                            if env.seq <= last_sent_seq {
                                continue;
                            }
                            last_sent_seq = env.seq;
                            if Self::matches_scopes(&scopes, &env.payload)
                                && Self::matches_store_filter(store_filter.as_ref(), &env.payload)
                                && bus.is_visible(&principal, &env.payload)
                                && out_tx.send(env).await.is_err()
                            {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(dropped)) => {
                            let cur = bus.current_seq();
                            last_sent_seq = cur;
                            let sentinel = bus.make_resync_envelope(cur, dropped);
                            if out_tx.send(sentinel).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });

        out_rx
    }

    /// Handles Framed `events.subscribe`: allocates `Ch >= 1` and streams 1 JSON `EventEnvelope` per `Data` frame.
    pub fn handle_subscribe_framed(
        &self,
        session: &SessionHandle,
        params: EventsSubscribeParams,
    ) -> Result<EventsSubscribeResult, RpcError> {
        let scopes = params.scopes.unwrap_or_else(|| EventScope::ALL.to_vec());
        let mut rx = self.subscribe_filtered(
            session.principal().clone(),
            params.cursor,
            scopes,
            params.store_filter,
        );
        let ch = session.alloc_channel();
        let mut inbound_rx = session.register_channel(ch, 16);
        let sess = session.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    inbound = inbound_rx.recv() => {
                        match inbound {
                            Some(f) if f.kind == sheepcote_proto::frame::FrameKind::Close => break,
                            None => break,
                            _ => {}
                        }
                    }
                    ev = rx.recv() => {
                        let Some(env) = ev else { break };
                        if sess.is_closed() {
                            break;
                        }
                        if let Ok(bytes) = serde_json::to_vec(&env) {
                            if !sess.send_frame_paced(Frame::data(ch, bytes)).await {
                                break;
                            }
                        }
                    }
                }
            }
            sess.unregister_channel(ch);
        });

        Ok(EventsSubscribeResult { channel: ch })
    }

    /// Handles `events.poll` (`LongWait`, respecting `HttpRpc` 25s max blocking timeout).
    pub async fn handle_poll(
        &self,
        ctx: &CallContext,
        params: EventsPollParams,
    ) -> Result<EventsPollResult, RpcError> {
        let limit = clamp_list_limit(params.limit);
        let mut wait_ms = params.wait_ms.unwrap_or(20_000);
        if let Some(cap) = ctx.max_blocking_timeout {
            wait_ms = wait_ms.min(cap.as_millis() as u64);
        }

        let scopes = params.scopes.unwrap_or_else(|| EventScope::ALL.to_vec());
        let mut rx = self.subscribe_filtered(
            ctx.principal.clone(),
            params.cursor,
            scopes,
            params.store_filter,
        );

        let mut collected = Vec::new();
        // First wait up to `wait_ms` for at least 1 event
        if wait_ms == 0 {
            while collected.len() < limit {
                match rx.try_recv() {
                    Ok(ev) => collected.push(ev),
                    Err(_) => break,
                }
            }
        } else {
            let first = tokio::time::timeout(Duration::from_millis(wait_ms), rx.recv()).await;
            if let Ok(Some(ev)) = first {
                collected.push(ev);
                // Drain any immediately available subsequent events up to `limit`
                while collected.len() < limit {
                    match rx.try_recv() {
                        Ok(next) => collected.push(next),
                        Err(_) => break,
                    }
                }
            }
        }

        let next_seq = collected
            .last()
            .map(|e| e.seq)
            .unwrap_or_else(|| self.current_seq());
        Ok(EventsPollResult {
            events: collected,
            next_cursor: EventCursor {
                epoch_id: self.epoch_id.clone(),
                seq: next_seq,
            },
        })
    }

    /// Unified Cloud-side processor for Worker-originated events from BOTH `events.emit`
    /// (reverse tunnel / Standalone) AND `--via` `events.subscribe` bridge (R4).
    pub async fn apply_worker_event(
        &self,
        agents: &AgentService,
        machine_id: String,
        event: WorkerEvent,
        trace_id: Option<String>,
    ) {
        match event {
            WorkerEvent::TerminalStatusChanged {
                terminal_id,
                status,
                turn,
            } => {
                self.publish(
                    EventPayload::TerminalStatusChanged {
                        machine_id,
                        terminal_id,
                        status,
                        turn,
                    },
                    trace_id,
                );
            }
            WorkerEvent::TerminalForegroundChanged {
                terminal_id,
                foreground,
            } => {
                self.publish(
                    EventPayload::TerminalForegroundChanged {
                        machine_id,
                        terminal_id,
                        foreground,
                    },
                    trace_id,
                );
            }
            WorkerEvent::TerminalExited {
                terminal_id,
                exit_code,
                signal,
            } => {
                // Capture owner before removing from terminals_active so visibility matrix sees it.
                if let Ok(Some(own)) = self.storage.get_terminal_owner(&machine_id, &terminal_id) {
                    self.record_exited_terminal_owner(
                        &machine_id,
                        &terminal_id,
                        own.owner_principal_id,
                    );
                }
                let _ = self
                    .storage
                    .execute(StorageCommand::RemoveTerminalActive {
                        machine_id: machine_id.clone(),
                        terminal_id: terminal_id.clone(),
                    })
                    .await;
                self.publish(
                    EventPayload::TerminalExited {
                        machine_id,
                        terminal_id,
                        exit_code,
                        signal,
                    },
                    trace_id,
                );
            }
            WorkerEvent::AgentSessionUpdated {
                session_id,
                native_session_id,
                resolved_cwd,
            } => {
                agents
                    .apply_session_updated(
                        &machine_id,
                        &session_id,
                        native_session_id,
                        resolved_cwd,
                        trace_id,
                    )
                    .await;
            }
            WorkerEvent::AgentTurnStateChanged {
                session_id,
                turn_id,
                state,
                stop_reason,
                last_seq,
            } => {
                agents.apply_turn_state_changed(
                    &machine_id,
                    &session_id,
                    turn_id,
                    state,
                    stop_reason,
                    last_seq,
                    trace_id,
                );
            }
            WorkerEvent::AgentProfilesChanged { profiles } => {
                agents.cache_machine_profiles(&machine_id, profiles.clone());
                self.publish(
                    EventPayload::AgentProfilesChanged {
                        machine_id,
                        profiles,
                    },
                    trace_id,
                );
            }
        }
    }

    /// Handles internal Ch 0 notification `events.emit` from authenticated `role = "node"` tunnels.
    pub async fn handle_emit(
        &self,
        session: &SessionHandle,
        relay: &CloudRelay,
        agents: &AgentService,
        params: EventsEmitParams,
        trace_id: Option<String>,
    ) -> Result<(), RpcError> {
        if !session.principal().is_node() && !session.principal().is_admin() {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "events.emit requires authenticated role=node session",
            ));
        }
        let bound_machine = relay.machine_id_for_conn(session.conn_id());
        if bound_machine.as_deref() != Some(params.machine_id.as_str()) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "events.emit machine_id `{}` does not match tunnel machine `{:?}`",
                    params.machine_id, bound_machine
                ),
            ));
        }

        self.apply_worker_event(agents, params.machine_id, params.event, trace_id)
            .await;
        Ok(())
    }
}
