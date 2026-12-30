//! Cloud multi-hop machine router, `--via` pipe supervisor, and hop-by-hop bounded channel relay.
//!
//! Enforces all §D relay invariants:
//! - Monotonic `conn_id` CAS takeover on machine reconnect (stale disconnect never evicts newer conn)
//! - Explicit distinction between cross-machine relayed streaming methods and Cloud-local methods
//! - Responder-allocated odd/even channel IDs (`result.channel` rewrite only; client `params` untouched)
//! - Exact `256 KiB` static reservation per active relay channel under global `128 MiB` hard cap (`Busy`)
//! - Strict hop-by-hop `Credit` forwarding (never grants upstream credit until downstream returns credit)
//! - FIFO `ClosePayload` pass-through after buffered `Data`, plus RAII peer-Close on abrupt disconnect

use crate::session::{
    spawn_framed_session, SessionConfig, SessionHandle, SessionHandler, SessionRegistry,
};
use sheepcote_core::ports::{PrincipalRecord, TransportDialer};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind, INITIAL_CHANNEL_CREDIT};
use sheepcote_proto::methods::{AgentProfileInfo, FeatureFlag, MachineSelector};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcRequest, RpcResponse};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Static memory reservation charged per active relay channel (256 KiB).
pub const RELAY_RESERVATION_PER_CHANNEL: u64 = INITIAL_CHANNEL_CREDIT as u64;

/// Streaming methods relayed across Cloud between client and worker.
pub fn is_cross_machine_stream_method(method: &str) -> bool {
    matches!(
        method,
        "terminal.attach"
            | "filesystem.upload_begin"
            | "filesystem.download_begin"
            | "machine.exec_stream"
            | "agent._worker_turn_attach"
            | "agent._worker_session_attach"
            | "agent._worker_exec.watch"
            | "agent._worker_exec.output_attach"
    )
}

/// The exact 3 streaming methods terminated directly on Cloud.
pub fn is_cloud_local_stream_method(method: &str) -> bool {
    matches!(
        method,
        "store.stream_put_begin" | "store.stream_get_begin" | "events.subscribe"
    )
}

/// Connected machine tunnel entry.
#[derive(Clone)]
pub struct ConnectedMachine {
    pub machine_id: String,
    pub conn_id: u64,
    pub session: SessionHandle,
    pub capabilities: Vec<FeatureFlag>,
    pub os: String,
    pub arch: String,
    pub labels: BTreeMap<String, String>,
    pub owner_user_id: Option<String>,
    pub agent_profiles: Vec<AgentProfileInfo>,
    pub is_via: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct EndpointKey {
    conn_id: u64,
    channel: u32,
}

struct RelayPeer {
    peer_conn_id: u64,
    peer_channel: u32,
    peer_session: SessionHandle,
    /// Pending early frames arriving from peer before the response is written to client.
    held_until_ready: Option<VecDeque<Frame>>,
    buffered_bytes: usize,
    /// Set true on the primary direction so the 256 KiB global reservation is freed exactly once.
    owns_reservation: bool,
    /// If true, receiving `FrameKind::Close` in this direction is a half-close (e.g. `exec_stream`
    /// client stdin EOF) and keeps the reverse direction open until the worker closes.
    close_is_half_close: bool,
    /// If true, rewrite `FrameKind::Stderr` -> `FrameKind::Data` for clients without `ExecStderrFrame`.
    downgrade_stderr_to_data: bool,
    /// If true, drop `FrameKind::Resize` frames in worker -> client direction when the client did
    /// not negotiate `FeatureFlag::ResizeNotifications`.
    drop_outbound_resize: bool,
}

struct RelayState {
    machines: HashMap<String, ConnectedMachine>,
    conn_to_machine: HashMap<u64, String>,
    routes: HashMap<EndpointKey, RelayPeer>,
    // A worker subscription is live until its Close, even after the client route is gone.
    exec_channels: HashMap<u64, HashSet<u32>>,
    via_supervisors: HashMap<String, tokio::task::JoinHandle<()>>,
}

/// Cloud multi-hop machine routing & bounded channel relay engine.
#[derive(Clone)]
pub struct CloudRelay {
    state: Arc<Mutex<RelayState>>,
    reserved_bytes: Arc<AtomicU64>,
    global_limit_bytes: Arc<AtomicU64>,
}

impl CloudRelay {
    pub fn new(global_limit_bytes: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(RelayState {
                machines: HashMap::new(),
                conn_to_machine: HashMap::new(),
                routes: HashMap::new(),
                exec_channels: HashMap::new(),
                via_supervisors: HashMap::new(),
            })),
            reserved_bytes: Arc::new(AtomicU64::new(0)),
            global_limit_bytes: Arc::new(AtomicU64::new(global_limit_bytes)),
        }
    }

    pub fn update_global_limit(&self, new_limit_bytes: u64) {
        self.global_limit_bytes
            .store(new_limit_bytes, Ordering::Relaxed);
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes.load(Ordering::Relaxed)
    }

    pub fn active_tunnels_count(&self) -> u32 {
        self.state.lock().unwrap().machines.len() as u32
    }

    /// Rejects cross-tenant `machine_id` hijacking when an online tunnel is already owned by a
    /// different `owner_user_id`.
    pub fn check_machine_owner_conflict(
        &self,
        machine_id: &str,
        caller_owner_user_id: Option<&str>,
    ) -> Result<(), RpcError> {
        let Some(caller_uid) = caller_owner_user_id else {
            return Ok(());
        };
        let guard = self.state.lock().unwrap();
        if let Some(existing) = guard.machines.get(machine_id) {
            if let Some(existing_uid) = existing.owner_user_id.as_deref() {
                if existing_uid != caller_uid {
                    return Err(RpcError::from_kind(
                        ErrorKind::Forbidden,
                        format!("machine `{machine_id}` is already registered to another user"),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Selects the best online machine matching `selector` that `principal` is allowed to access.
    pub fn select_machine(
        &self,
        principal: &PrincipalRecord,
        selector: &MachineSelector,
        policy: &crate::security::CloudPolicyEngine,
    ) -> Option<String> {
        let guard = self.state.lock().unwrap();
        let mut candidates: Vec<&ConnectedMachine> = guard
            .machines
            .values()
            .filter(|m| {
                // Tenant isolation + machine allowlist check
                if !principal.is_admin() {
                    if let (Some(p_uid), Some(m_uid)) = (
                        principal.owner_user_id.as_deref(),
                        m.owner_user_id.as_deref(),
                    ) {
                        if p_uid != m_uid {
                            return false;
                        }
                    } else if policy
                        .check_machine_allowed(principal, &m.machine_id)
                        .is_err()
                    {
                        return false;
                    }
                }
                if let Some(ref os) = selector.os {
                    if !m.os.eq_ignore_ascii_case(os) {
                        return false;
                    }
                }
                if let Some(ref arch) = selector.arch {
                    if !m.arch.eq_ignore_ascii_case(arch) {
                        return false;
                    }
                }
                for (k, v) in &selector.labels {
                    if m.labels.get(k) != Some(v) {
                        return false;
                    }
                }
                if let Some(ref prof) = selector.agent_profile {
                    if !m
                        .agent_profiles
                        .iter()
                        .any(|p| p.profile_id == *prof && p.available)
                    {
                        return false;
                    }
                }
                true
            })
            .collect();
        // Deterministic ordering: prefer most recently connected (`conn_id` descending)
        candidates.sort_by_key(|a| std::cmp::Reverse(a.conn_id));
        candidates.first().map(|m| m.machine_id.clone())
    }

    pub fn active_relay_pairs_count(&self) -> usize {
        self.state.lock().unwrap().routes.len() / 2
    }

    /// Registers (or CAS-replaces by monotonic `conn_id`) a machine tunnel.
    pub fn register_machine(&self, entry: ConnectedMachine) -> Option<ConnectedMachine> {
        let mut st = self.state.lock().unwrap();
        let old = if let Some(prev_conn_id) = st.machines.get(&entry.machine_id).map(|p| p.conn_id)
        {
            if entry.conn_id < prev_conn_id {
                return None;
            }
            st.conn_to_machine.remove(&prev_conn_id);
            st.machines.remove(&entry.machine_id)
        } else {
            None
        };
        st.conn_to_machine
            .insert(entry.conn_id, entry.machine_id.clone());
        st.machines.insert(entry.machine_id.clone(), entry);
        old
    }

    /// Looks up which `machine_id` (if any) is bound to `conn_id` (used to validate `events.emit`).
    pub fn machine_id_for_conn(&self, conn_id: u64) -> Option<String> {
        self.state
            .lock()
            .unwrap()
            .conn_to_machine
            .get(&conn_id)
            .cloned()
    }

    pub fn is_machine_online(&self, machine_id: &str) -> bool {
        self.get_machine(machine_id).is_some()
    }

    pub fn get_machine(&self, machine_id: &str) -> Option<ConnectedMachine> {
        self.state.lock().unwrap().machines.get(machine_id).cloned()
    }

    pub fn list_connected_machines(&self) -> Vec<ConnectedMachine> {
        self.state
            .lock()
            .unwrap()
            .machines
            .values()
            .cloned()
            .collect()
    }

    /// Atomically reserves `256 KiB` against the Cloud global relay buffer hard cap (`128 MiB`).
    fn try_reserve_relay_slot(&self) -> Result<(), RpcError> {
        let limit = self.global_limit_bytes.load(Ordering::Relaxed);
        loop {
            let cur = self.reserved_bytes.load(Ordering::Acquire);
            let next = cur.saturating_add(RELAY_RESERVATION_PER_CHANNEL);
            if next > limit {
                return Err(RpcError::from_kind(
                    ErrorKind::Busy,
                    format!("Cloud global relay buffer hard cap reached ({cur} / {limit} bytes)"),
                )
                .with_retry_after(200));
            }
            if self
                .reserved_bytes
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    fn release_relay_slot(&self) {
        loop {
            let cur = self.reserved_bytes.load(Ordering::Acquire);
            let next = cur.saturating_sub(RELAY_RESERVATION_PER_CHANNEL);
            if self
                .reserved_bytes
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
    }

    /// Forwards an RPC request from `client_session` to target `machine_id`.
    ///
    /// For the 4 cross-machine streaming methods:
    /// 1. Pre-reserves `256 KiB` against Cloud global `128 MiB` hard cap (`ErrorKind::Busy` if full).
    /// 2. Allocates `client_ch` on `client_session` (responder parity) without altering client `params`.
    /// 3. Forwards RPC to worker, obtains `worker_ch` from `result.channel`, installs bidirectional
    ///    `(client_conn, client_ch) <-> (worker_conn, worker_ch)` relay with early-frame holding.
    /// 4. Rewrites `result.channel = client_ch` and returns the response; schedules early-frame drain
    ///    right after the response is queued on Ch 0!
    pub async fn forward_rpc(
        &self,
        client_session: Option<&SessionHandle>,
        machine_id: &str,
        mut req: RpcRequest,
    ) -> (RpcResponse, Duration) {
        let t0 = Instant::now();
        let Some(machine) = self.get_machine(machine_id) else {
            return (
                RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(
                        ErrorKind::Unavailable,
                        format!("machine `{machine_id}` is offline"),
                    ),
                ),
                t0.elapsed(),
            );
        };

        if req.method.starts_with("agent._worker_exec.")
            && (machine.is_via
                || machine.owner_user_id.is_none()
                || client_session.is_none_or(|client| {
                    client.principal().owner_user_id != machine.owner_user_id
                        || client.conn_id() == machine.conn_id
                }))
        {
            return (
                RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::Forbidden, "execution tunnel owner mismatch"),
                ),
                t0.elapsed(),
            );
        }

        if req.method == "filesystem.download_abort" {
            if let (Some(cs), Some(c_ch)) = (
                client_session,
                req.params.get("channel").and_then(|v| v.as_u64()),
            ) {
                let st = self.state.lock().unwrap();
                let key = EndpointKey {
                    conn_id: cs.conn_id(),
                    channel: c_ch as u32,
                };
                if let Some(peer) = st.routes.get(&key) {
                    if peer.peer_conn_id == machine.conn_id {
                        if let Some(obj) = req.params.as_object_mut() {
                            obj.insert("channel".to_string(), serde_json::json!(peer.peer_channel));
                        }
                    }
                }
            }
        }

        let is_stream = is_cross_machine_stream_method(&req.method);
        let exec_stream = is_stream && req.method.starts_with("agent._worker_exec.");
        if is_stream {
            if client_session.is_none() {
                return (
                    RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::UnsupportedMode,
                            format!(
                                "streaming method `{}` requires a framed connection",
                                req.method
                            ),
                        ),
                    ),
                    t0.elapsed(),
                );
            }
            // Bound outstanding acknowledgements even if a worker never closes its streams.
            if exec_stream
                && self
                    .state
                    .lock()
                    .unwrap()
                    .exec_channels
                    .get(&machine.conn_id)
                    .is_some_and(|channels| {
                        channels.len() as u64
                            >= self.global_limit_bytes.load(Ordering::Relaxed)
                                / RELAY_RESERVATION_PER_CHANNEL
                    })
            {
                let err =
                    RpcError::from_kind(ErrorKind::Busy, "too many pending subscription closes")
                        .with_retry_after(200);
                return (RpcResponse::err(Some(req.id), err), t0.elapsed());
            }
            if let Err(err) = self.try_reserve_relay_slot() {
                return (RpcResponse::err(Some(req.id), err), t0.elapsed());
            }
        }

        let worker_resp = machine
            .session
            .call_rpc(req.method.clone(), req.params)
            .await;

        let mut resp = match worker_resp {
            Ok(mut r) => {
                r.id = Some(req.id);
                r
            }
            Err(err) => {
                if is_stream {
                    self.release_relay_slot();
                }
                return (RpcResponse::err(Some(req.id), err), t0.elapsed());
            }
        };

        if is_stream {
            if resp.error.is_some() {
                self.release_relay_slot();
                return (resp, t0.elapsed());
            }

            let worker_ch = resp
                .result
                .as_ref()
                .and_then(|v| v.get("channel"))
                .and_then(|c| c.as_u64())
                .and_then(|c| u32::try_from(c).ok())
                .filter(|ch| *ch != 0);

            let (Some(client_sess), Some(w_ch)) = (client_session, worker_ch) else {
                self.release_relay_slot();
                return (
                    RpcResponse::err(
                        resp.id,
                        RpcError::from_kind(
                            ErrorKind::Internal,
                            "worker streaming response missing result.channel",
                        ),
                    ),
                    t0.elapsed(),
                );
            };

            let c_ch = client_sess.alloc_channel();
            machine.session.scheduler().open_channel(w_ch);

            // Install bidirectional remap table BEFORE rewriting & returning response,
            // and capture any frames that arrived from worker before the Ch 0 response was processed.
            {
                let mut st = self.state.lock().unwrap();
                let client_key = EndpointKey {
                    conn_id: client_sess.conn_id(),
                    channel: c_ch,
                };
                let worker_key = EndpointKey {
                    conn_id: machine.conn_id,
                    channel: w_ch,
                };
                let unavailable =
                    machine.session.is_closed() || st.routes.contains_key(&worker_key);
                let early = if unavailable {
                    VecDeque::new()
                } else {
                    let frames = machine.session.take_early_frames(w_ch);
                    if exec_stream && !frames.iter().any(|f| f.kind == FrameKind::Close) {
                        st.exec_channels
                            .entry(machine.conn_id)
                            .or_default()
                            .insert(w_ch);
                    }
                    frames
                };
                if client_sess.is_closed() || unavailable {
                    drop(st);
                    client_sess.scheduler().remove_channel(c_ch);
                    if !unavailable {
                        machine.session.send_close(w_ch, None);
                    }
                    self.release_relay_slot();
                    return (
                        RpcResponse::err(
                            resp.id,
                            RpcError::from_kind(
                                ErrorKind::Unavailable,
                                "relay endpoint no longer available",
                            ),
                        ),
                        t0.elapsed(),
                    );
                }
                let client_half_close = req.method == "machine.exec_stream";
                let downgrade_stderr = req.method == "machine.exec_stream"
                    && !client_sess.has_feature(&FeatureFlag::ExecStderrFrame);
                let drop_outbound_resize = req.method == "terminal.attach"
                    && !client_sess.has_feature(&FeatureFlag::ResizeNotifications);
                st.routes.insert(
                    client_key,
                    RelayPeer {
                        peer_conn_id: machine.conn_id,
                        peer_channel: w_ch,
                        peer_session: machine.session.clone(),
                        held_until_ready: None,
                        buffered_bytes: 0,
                        owns_reservation: true,
                        close_is_half_close: client_half_close,
                        downgrade_stderr_to_data: false,
                        drop_outbound_resize: false,
                    },
                );
                st.routes.insert(
                    worker_key,
                    RelayPeer {
                        peer_conn_id: client_sess.conn_id(),
                        peer_channel: c_ch,
                        peer_session: client_sess.clone(),
                        held_until_ready: Some(VecDeque::new()),
                        buffered_bytes: 0,
                        owns_reservation: false,
                        close_is_half_close: false,
                        downgrade_stderr_to_data: downgrade_stderr,
                        drop_outbound_resize,
                    },
                );
                if !early.is_empty() {
                    if let Some(route) = st.routes.get_mut(&worker_key) {
                        if let Some(ref mut held) = route.held_until_ready {
                            let mut combined = early;
                            combined.append(held);
                            route.buffered_bytes = combined.iter().map(|f| f.payload.len()).sum();
                            *held = combined;
                        }
                    }
                }
            }

            // Rewrite ONLY result.channel
            if let Some(obj) = resp.result.as_mut().and_then(|v| v.as_object_mut()) {
                obj.insert("channel".to_string(), serde_json::json!(c_ch));
            }

            // Release any early frames from worker right after this RPC response is enqueued on Ch 0.
            // Because Ch 0 response is Tier 1 and Ch >= 1 frames are Tier 2, releasing them in the
            // next tick guarantees the client receives result.channel on Ch 0 first!
            let relay_c = self.clone();
            let w_conn = machine.conn_id;
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                relay_c.mark_worker_channel_ready(w_conn, w_ch);
            });
        }

        (resp, t0.elapsed())
    }

    /// Marks the worker->client direction ready and flushes any early-buffered frames to client.
    pub fn mark_worker_channel_ready(&self, worker_conn_id: u64, worker_ch: u32) {
        let mut st = self.state.lock().unwrap();
        let key = EndpointKey {
            conn_id: worker_conn_id,
            channel: worker_ch,
        };
        let Some(route) = st.routes.get_mut(&key) else {
            return;
        };
        let Some(frames) = route.held_until_ready.take() else {
            return;
        };
        route.buffered_bytes = 0;
        // Keep the barrier until the entire prefix is enqueued, or live data can overtake it.
        for mut f in frames {
            if route.drop_outbound_resize && f.kind == FrameKind::Resize {
                continue;
            }
            f.channel = route.peer_channel;
            if route.downgrade_stderr_to_data && f.kind == FrameKind::Stderr {
                f.kind = FrameKind::Data;
            }
            let close = f.kind == FrameKind::Close;
            route.peer_session.send_frame(f);
            if close {
                drop(st);
                self.teardown_route_pair(worker_conn_id, worker_ch);
                break;
            }
        }
    }

    /// Intercepts an inbound `Ch >= 1` frame on `session`.
    ///
    /// Returns `None` if the frame belongs to an active relay route (and was forwarded/buffered),
    /// or `Some(frame)` if the channel is local to Cloud (`store.*`, `events.subscribe`).
    pub fn intercept_frame(&self, session: &SessionHandle, mut frame: Frame) -> Option<Frame> {
        let key = EndpointKey {
            conn_id: session.conn_id(),
            channel: frame.channel,
        };

        enum Action {
            Forward {
                peer_sess: SessionHandle,
                frame: Frame,
                teardown: bool,
            },
            CreditReturn {
                peer_sess: SessionHandle,
                peer_ch: u32,
                delta: u32,
            },
            Buffered,
            CreditViolation {
                peer_sess: SessionHandle,
                peer_ch: u32,
            },
        }

        let action = {
            let mut st = self.state.lock().unwrap();
            let subscription = st
                .exec_channels
                .get_mut(&key.conn_id)
                .is_some_and(|channels| {
                    if frame.kind == FrameKind::Close {
                        channels.remove(&key.channel)
                    } else {
                        channels.contains(&key.channel)
                    }
                });
            let Some(route) = st.routes.get_mut(&key) else {
                if subscription {
                    return None;
                }
                if frame.kind != FrameKind::Credit && st.conn_to_machine.contains_key(&key.conn_id)
                {
                    // Serialize early delivery with take_early_frames during route installation.
                    session.deliver_inbound_channel_frame(frame);
                    return None;
                }
                return Some(frame);
            };

            if frame.kind == FrameKind::Credit {
                // Hop-by-hop credit pass-through:
                // 1) Replenish local outbound scheduler credit on THIS session so Cloud can send more to it;
                // 2) Forward the exact Credit delta upstream to the peer so the peer can resume sending!
                if let Ok(delta) = frame.parse_credit() {
                    session.scheduler().add_credit(frame.channel, delta);
                    Action::CreditReturn {
                        peer_sess: route.peer_session.clone(),
                        peer_ch: route.peer_channel,
                        delta,
                    }
                } else {
                    Action::Buffered
                }
            } else if let Some(ref mut held) = route.held_until_ready {
                let add = frame.payload.len();
                if route.buffered_bytes + add > INITIAL_CHANNEL_CREDIT as usize {
                    Action::CreditViolation {
                        peer_sess: route.peer_session.clone(),
                        peer_ch: route.peer_channel,
                    }
                } else {
                    route.buffered_bytes += add;
                    held.push_back(frame);
                    Action::Buffered
                }
            } else if route.drop_outbound_resize && frame.kind == FrameKind::Resize {
                Action::Buffered
            } else {
                // Enforce hard per-channel 256 KiB queued cap on peer outbound scheduler
                if !frame.kind.is_control()
                    && route
                        .peer_session
                        .scheduler()
                        .queued_bytes(route.peer_channel)
                        + frame.payload.len()
                        > (INITIAL_CHANNEL_CREDIT as usize) * 2
                {
                    Action::CreditViolation {
                        peer_sess: route.peer_session.clone(),
                        peer_ch: route.peer_channel,
                    }
                } else {
                    let teardown = frame.kind == FrameKind::Close && !route.close_is_half_close;
                    if route.downgrade_stderr_to_data && frame.kind == FrameKind::Stderr {
                        frame.kind = FrameKind::Data;
                    }
                    frame.channel = route.peer_channel;
                    Action::Forward {
                        peer_sess: route.peer_session.clone(),
                        frame,
                        teardown,
                    }
                }
            }
        };

        match action {
            Action::Buffered => None,
            Action::CreditReturn {
                peer_sess,
                peer_ch,
                delta,
            } => {
                peer_sess.send_credit(peer_ch, delta);
                None
            }
            Action::Forward {
                peer_sess,
                frame,
                teardown,
            } => {
                peer_sess.send_frame(frame);
                if teardown {
                    self.teardown_route_pair(key.conn_id, key.channel);
                }
                None
            }
            Action::CreditViolation { peer_sess, peer_ch } => {
                let close = ClosePayload {
                    code: Some(ErrorKind::QuotaExceeded.rpc_code()),
                    reason: Some("relay channel credit/buffer violation".into()),
                    ..Default::default()
                };
                peer_sess.send_close(peer_ch, Some(&close));
                session.send_close(key.channel, Some(&close));
                self.teardown_route_pair(key.conn_id, key.channel);
                None
            }
        }
    }

    fn teardown_route_pair(&self, conn_id: u64, channel: u32) {
        let mut freed_slot = false;
        {
            let mut st = self.state.lock().unwrap();
            let k1 = EndpointKey { conn_id, channel };
            if let Some(r1) = st.routes.remove(&k1) {
                if r1.owns_reservation {
                    freed_slot = true;
                }
                let k2 = EndpointKey {
                    conn_id: r1.peer_conn_id,
                    channel: r1.peer_channel,
                };
                if let Some(r2) = st.routes.remove(&k2) {
                    r2.peer_session.scheduler().remove_channel(channel);
                    if r2.owns_reservation {
                        freed_slot = true;
                    }
                }
            }
        }
        if freed_slot {
            self.release_relay_slot();
        }
    }

    /// RAII cleanup when ANY session (client or worker) disconnects:
    /// - Removes machine mapping ONLY if `conn_id` still matches (monotonic CAS)
    /// - Injects `FrameKind::Close` to every surviving relayed peer channel
    /// - Releases all global relay buffer reservations for torn-down pairs
    pub fn on_session_closed(&self, conn_id: u64) -> Option<String> {
        let mut disconnected_machine: Option<String> = None;
        let mut peer_closes: Vec<(SessionHandle, u32)> = Vec::new();
        let mut slots_to_free = 0u64;

        {
            let mut st = self.state.lock().unwrap();

            st.exec_channels.remove(&conn_id);
            // Monotonic CAS machine cleanup
            if let Some(mid) = st.conn_to_machine.remove(&conn_id) {
                if st.machines.get(&mid).is_some_and(|m| m.conn_id == conn_id) {
                    st.machines.remove(&mid);
                    disconnected_machine = Some(mid);
                }
            }

            // Cascade close all relay routes touching `conn_id`
            let keys: Vec<EndpointKey> = st
                .routes
                .keys()
                .filter(|k| k.conn_id == conn_id)
                .copied()
                .collect();

            for k in keys {
                if let Some(r1) = st.routes.remove(&k) {
                    if r1.owns_reservation {
                        slots_to_free += 1;
                    }
                    let peer_key = EndpointKey {
                        conn_id: r1.peer_conn_id,
                        channel: r1.peer_channel,
                    };
                    if let Some(r2) = st.routes.remove(&peer_key) {
                        if r2.owns_reservation {
                            slots_to_free += 1;
                        }
                    }
                    peer_closes.push((r1.peer_session, r1.peer_channel));
                }
            }
        }

        for _ in 0..slots_to_free {
            self.release_relay_slot();
        }

        let close_payload = ClosePayload {
            code: Some(ErrorKind::Unavailable.rpc_code()),
            reason: Some("relay peer disconnected".into()),
            ..Default::default()
        };
        for (peer_sess, peer_ch) in peer_closes {
            peer_sess.scheduler().remove_channel(peer_ch);
            peer_sess.send_close(peer_ch, Some(&close_payload));
        }

        disconnected_machine
    }

    /// Starts (or replaces) a supervised `--via` external pipe task for `machine_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn start_via_supervisor(
        &self,
        machine_id: String,
        via_command: String,
        via_args: Vec<String>,
        dialer: Arc<dyn TransportDialer>,
        handler: Arc<dyn SessionHandler>,
        registry: SessionRegistry,
        on_connected: Option<Arc<dyn Fn(String, SessionHandle) + Send + Sync>>,
    ) {
        self.stop_via_supervisor(&machine_id);
        let relay = self.clone();
        let mid_key = machine_id.clone();

        let task = tokio::spawn(async move {
            let backoffs = [
                Duration::from_secs(2),
                Duration::from_secs(5),
                Duration::from_secs(30),
            ];
            let mut attempt = 0usize;

            loop {
                match dialer.spawn_via_pipe(&via_command, &via_args).await {
                    Ok(transport) => {
                        attempt = 0;
                        // ViaPipe convention: Cloud is initiator (odd channels), remote stdio is acceptor (even).
                        let cfg = SessionConfig {
                            is_initiator: true,
                            immediate_concurrency: 64,
                            long_wait_concurrency: 16,
                            enable_keepalive: true,
                            keepalive_interval: Duration::from_secs(15),
                            keepalive_dead_timeout: Duration::from_secs(45),
                        };
                        let sess = spawn_framed_session(
                            PrincipalRecord::local_admin(),
                            transport,
                            Arc::clone(&handler),
                            registry.clone(),
                            cfg,
                        );
                        let _ = sess
                            .call_rpc(
                                "system.hello",
                                serde_json::json!({
                                    "features": [
                                        FeatureFlag::FramedBinary,
                                        FeatureFlag::AutomaticInput,
                                        FeatureFlag::ResizeNotifications,
                                        FeatureFlag::ExecStderrFrame
                                    ]
                                }),
                            )
                            .await;
                        relay.register_machine(ConnectedMachine {
                            machine_id: machine_id.clone(),
                            conn_id: sess.conn_id(),
                            session: sess.clone(),
                            capabilities: vec![FeatureFlag::FramedBinary],
                            os: std::env::consts::OS.to_string(),
                            arch: std::env::consts::ARCH.to_string(),
                            labels: BTreeMap::new(),
                            owner_user_id: None,
                            agent_profiles: Vec::new(),
                            is_via: true,
                        });
                        if let Some(ref cb) = on_connected {
                            cb(machine_id.clone(), sess.clone());
                        }

                        // Wait until session closes before restarting
                        while !sess.is_closed() {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(machine_id = %machine_id, error = %e, "--via pipe connect failed");
                    }
                }

                let base = backoffs[attempt.min(backoffs.len() - 1)];
                attempt = attempt.saturating_add(1);
                let jitter_ms = rand::random::<u64>() % 500;
                tokio::time::sleep(base + Duration::from_millis(jitter_ms)).await;
            }
        });

        self.state
            .lock()
            .unwrap()
            .via_supervisors
            .insert(mid_key, task);
    }

    pub fn stop_via_supervisor(&self, machine_id: &str) {
        let mut st = self.state.lock().unwrap();
        if let Some(jh) = st.via_supervisors.remove(machine_id) {
            jh.abort();
        }
        if let Some(m) = st.machines.get(machine_id) {
            if m.is_via {
                m.session.close();
            }
        }
    }

    /// Shuts down all `--via` supervisors, registered machine tunnels, and relay routes.
    pub fn shutdown(&self) {
        let (machines, supervisors, peer_closes) = {
            let mut st = self.state.lock().unwrap();
            let sups: Vec<tokio::task::JoinHandle<()>> =
                st.via_supervisors.drain().map(|(_, h)| h).collect();
            let macs: Vec<ConnectedMachine> = st.machines.drain().map(|(_, m)| m).collect();
            st.conn_to_machine.clear();
            st.exec_channels.clear();
            let peers: Vec<(SessionHandle, u32)> = st
                .routes
                .drain()
                .map(|(_, p)| (p.peer_session, p.peer_channel))
                .collect();
            (macs, sups, peers)
        };
        for h in supervisors {
            h.abort();
        }
        for (sess, ch) in peer_closes {
            sess.send_close(ch, None);
        }
        for m in machines {
            m.session.close();
        }
        self.reserved_bytes.store(0, Ordering::Release);
    }
}
