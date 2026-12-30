//! Full-duplex framed session driver:
//! - Split read/write tasks with RAII disconnect cleanup
//! - Channel 0 bidirectional Request / Notification / Response dispatch
//! - Responder-allocated odd/even channel IDs (`ChannelAllocator`)
//! - 2-tier inbound concurrency (`Immediate` / `LongWait`, `system.ping` bypass)
//! - Early `Ch >= 1` frame buffering + `30s` stream completion barrier
//! - 15s Channel 0 `system.ping` keepalive with 45s dead-peer eviction

use crate::scheduler::{InboundConcurrency, OutboundScheduler};
use async_trait::async_trait;
use sheepcote_core::local_transport::LocalPeerCred;
use sheepcote_core::ports::{CallContext, PrincipalRecord, SessionTransport, TransportKind};
use sheepcote_proto::frame::{
    ClosePayload, Frame, FrameKind, DEFAULT_STREAM_CHUNK_LEN, INITIAL_CHANNEL_CREDIT,
};
use sheepcote_proto::methods::{FeatureFlag, HelloResult};
use sheepcote_proto::rpc::{
    ErrorKind, RpcError, RpcId, RpcMessage, RpcNotification, RpcRequest, RpcResponse,
};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// Default stream completion barrier timeout (30s).
pub const STREAM_BARRIER_TIMEOUT: Duration = Duration::from_secs(30);
/// Default Channel 0 `system.ping` keepalive interval (15s).
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Default dead-peer timeout (3 keepalive windows = 45s).
pub const KEEPALIVE_DEAD_TIMEOUT: Duration = Duration::from_secs(45);
/// Maximum distinct unbound channels allowed in `EarlyBuffer` per session.
const MAX_EARLY_BUFFER_CHANNELS: usize = 16;
/// Maximum combined bytes buffered across all unbound `EarlyBuffer` channels per session.
const MAX_EARLY_BUFFER_TOTAL_BYTES: usize = 1024 * 1024;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

pub fn next_conn_id() -> u64 {
    NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed)
}

/// Allocates responder-side channel IDs with strict odd/even parity so concurrent
/// channel opens from both ends of a link never collide.
#[derive(Debug)]
pub struct ChannelAllocator {
    next: AtomicU32,
}

impl ChannelAllocator {
    /// Initiator allocates odd channels (`1, 3, 5...`); acceptor allocates even (`2, 4, 6...`).
    pub fn new(is_initiator: bool) -> Self {
        Self {
            next: AtomicU32::new(if is_initiator { 1 } else { 2 }),
        }
    }

    pub fn alloc(&self) -> u32 {
        self.next.fetch_add(2, Ordering::Relaxed)
    }
}

/// Callback interface handled by Cloud or Worker for incoming Channel 0 RPCs, notifications,
/// relayed `Ch >= 1` frames, and session disconnect cleanup.
#[async_trait]
pub trait SessionHandler: Send + Sync + 'static {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse;

    async fn handle_notification(&self, _session: SessionHandle, _notif: RpcNotification) {}

    /// Returns `true` if the handler consumed this `Ch >= 1` frame (e.g. Cloud multi-hop relay).
    async fn intercept_channel_frame(
        &self,
        _session: &SessionHandle,
        _frame: Frame,
    ) -> Option<Frame> {
        Some(_frame)
    }

    async fn on_session_closed(&self, _conn_id: u64, _principal_id: &str) {}
}

#[derive(Default)]
struct BoundOverflow {
    frames: VecDeque<Frame>,
    bytes: usize,
    draining: bool,
}

#[derive(Clone)]
struct BoundChannelSink {
    tx: mpsc::Sender<Frame>,
    overflow: Arc<Mutex<BoundOverflow>>,
}

enum ChannelSink {
    Bound(BoundChannelSink),
    EarlyBuffer {
        frames: VecDeque<Frame>,
        buffered_bytes: usize,
    },
}

struct SessionInner {
    conn_id: u64,
    principal: PrincipalRecord,
    transport_kind: TransportKind,
    #[cfg(feature = "worker")]
    authenticated_cloud: bool,
    peer_cred: Option<LocalPeerCred>,
    scheduler: OutboundScheduler,
    channel_alloc: ChannelAllocator,
    next_rpc_id: AtomicU64,
    pending_rpcs: Mutex<HashMap<String, oneshot::Sender<RpcResponse>>>,
    channel_sinks: Mutex<HashMap<u32, ChannelSink>>,
    negotiated_features: Mutex<Vec<FeatureFlag>>,
    closed: AtomicBool,
    close_signal: tokio::sync::Notify,
    last_rx_instant: Mutex<Instant>,
}

/// Cheap cloneable handle to a live full-duplex framed session.
#[derive(Clone)]
pub struct SessionHandle {
    inner: Arc<SessionInner>,
}

impl SessionHandle {
    pub fn conn_id(&self) -> u64 {
        self.inner.conn_id
    }

    pub fn principal(&self) -> &PrincipalRecord {
        &self.inner.principal
    }

    pub fn transport_kind(&self) -> TransportKind {
        self.inner.transport_kind
    }

    #[cfg(feature = "worker")]
    pub(crate) fn authenticated_cloud(&self) -> bool {
        self.inner.authenticated_cloud && !self.is_closed()
    }

    pub fn peer_credentials(&self) -> Option<LocalPeerCred> {
        self.inner.peer_cred
    }

    pub fn call_context(&self) -> CallContext {
        let mut ctx = CallContext::new(
            self.inner.principal.clone(),
            self.inner.transport_kind,
            self.inner.conn_id,
        );
        if let Some(cred) = self.inner.peer_cred {
            ctx.peer_pid = cred.pid;
            ctx.peer_uid = cred.uid;
        }
        ctx
    }

    pub fn alloc_channel(&self) -> u32 {
        let ch = self.inner.channel_alloc.alloc();
        self.inner.scheduler.open_channel(ch);
        ch
    }

    pub fn scheduler(&self) -> &OutboundScheduler {
        &self.inner.scheduler
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    pub fn set_negotiated_features(&self, features: Vec<FeatureFlag>) {
        *self.inner.negotiated_features.lock().unwrap() = features;
    }

    pub fn has_feature(&self, flag: &FeatureFlag) -> bool {
        self.inner
            .negotiated_features
            .lock()
            .unwrap()
            .contains(flag)
    }

    /// Sends `FrameKind::Close` carrying a stable `ClosePayload.reason` on all open `Ch >= 1`
    /// channels and Channel 0, then closes the session (draining queued Close frames before EOF).
    pub fn close_with_reason(&self, reason: &str) {
        if self.is_closed() {
            return;
        }
        let payload = ClosePayload {
            code: Some(0),
            reason: Some(reason.to_string()),
            exit_code: None,
            signal: None,
            sha256: None,
        };
        for ch in self.inner.scheduler.open_channel_ids() {
            self.send_close(ch, Some(&payload));
        }
        self.send_close(0, Some(&payload));
        self.close();
    }

    /// Triggers graceful/forced session shutdown (e.g. `system.principal_revoke` eviction).
    pub fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            self.inner.scheduler.close();
            self.inner.close_signal.notify_waiters();
            let mut pending = self.inner.pending_rpcs.lock().unwrap();
            for (_, tx) in pending.drain() {
                let _ = tx.send(RpcResponse::err(
                    None,
                    RpcError::from_kind(ErrorKind::Unavailable, "session closed"),
                ));
            }
            let mut sinks = self.inner.channel_sinks.lock().unwrap();
            sinks.clear();
        }
    }

    /// Sends a raw frame immediately into the 2-tier outbound scheduler.
    pub fn send_frame(&self, frame: Frame) -> bool {
        self.inner.scheduler.enqueue(frame)
    }

    /// Sends a `Ch >= 1` data frame paced to `<= 256 KiB` queued memory on this channel.
    pub async fn send_frame_paced(&self, frame: Frame) -> bool {
        self.inner
            .scheduler
            .enqueue_paced(frame, INITIAL_CHANNEL_CREDIT as usize)
            .await
    }

    /// Sends a `Ch >= 1` payload chunked into `16 KiB` frames paced by credit.
    pub async fn send_bytes_chunked(&self, channel: u32, kind: FrameKind, data: &[u8]) -> bool {
        for chunk in data.chunks(DEFAULT_STREAM_CHUNK_LEN) {
            let f = Frame::new(channel, kind, bytes::Bytes::copy_from_slice(chunk));
            if !self.send_frame_paced(f).await {
                return false;
            }
        }
        true
    }

    /// Replenishes peer flow-control credit on `channel`.
    pub fn send_credit(&self, channel: u32, bytes: u32) {
        if bytes > 0 {
            self.send_frame(Frame::credit(channel, bytes));
        }
    }

    /// Sends a `FrameKind::Close` (FIFO-ordered after any queued data on `channel`).
    pub fn send_close(&self, channel: u32, payload: Option<&ClosePayload>) {
        if let Ok(f) = Frame::close(channel, payload) {
            self.send_frame(f);
        }
    }

    /// Sends a Channel 0 JSON-RPC Notification.
    pub fn send_notification(&self, method: impl Into<String>, params: serde_json::Value) -> bool {
        let notif = RpcNotification::new(method, params);
        match RpcMessage::Notification(notif).to_vec() {
            Ok(bytes) => self.send_frame(Frame::data(0, bytes)),
            Err(_) => false,
        }
    }

    /// Sends a Channel 0 JSON-RPC Request and awaits its correlated Response.
    pub async fn call_rpc(
        &self,
        method: impl Into<String>,
        params: serde_json::Value,
    ) -> Result<RpcResponse, RpcError> {
        if self.is_closed() {
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "session is closed",
            ));
        }
        let method: String = method.into();
        let is_hello = method == "system.hello";
        let exec_forward = method.starts_with("agent._worker_exec.");
        let seq = self.inner.next_rpc_id.fetch_add(1, Ordering::Relaxed);
        let id_str = format!("f{seq}");
        let req = RpcRequest::new(RpcId::String(id_str.clone()), method, params);
        let payload = RpcMessage::Request(req)
            .to_vec()
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;

        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.inner.pending_rpcs.lock().unwrap();
            if self.is_closed() {
                return Err(RpcError::from_kind(
                    ErrorKind::Unavailable,
                    "session closed",
                ));
            }
            pending.insert(id_str.clone(), tx);
        }

        if !self.send_frame(Frame::data(0, payload)) {
            self.inner.pending_rpcs.lock().unwrap().remove(&id_str);
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "failed to enqueue RPC frame",
            ));
        }

        let reply = if exec_forward {
            match tokio::time::timeout(Duration::from_secs(30), rx).await {
                Ok(reply) => reply,
                Err(_) => {
                    self.inner.pending_rpcs.lock().unwrap().remove(&id_str);
                    return Err(RpcError::from_kind(
                        ErrorKind::Unavailable,
                        "execution response timeout",
                    ));
                }
            }
        } else {
            rx.await
        };
        let resp = reply.map_err(|_| {
            RpcError::from_kind(
                ErrorKind::Unavailable,
                "session disconnected while awaiting RPC reply",
            )
        })?;
        if is_hello && resp.error.is_none() {
            if let Some(ref res_val) = resp.result {
                if let Ok(hello) = serde_json::from_value::<HelloResult>(res_val.clone()) {
                    self.set_negotiated_features(hello.features);
                }
            }
        }
        Ok(resp)
    }

    /// Registers a receiver for inbound `Ch >= 1` frames on `channel`, immediately draining
    /// any early-arrived frames buffered before registration in strict FIFO order.
    pub fn register_channel(&self, channel: u32, capacity: usize) -> mpsc::Receiver<Frame> {
        self.inner.scheduler.open_channel(channel);
        let mut sinks = self.inner.channel_sinks.lock().unwrap();
        let early = match sinks.remove(&channel) {
            Some(ChannelSink::EarlyBuffer { frames, .. }) => frames,
            _ => VecDeque::new(),
        };
        let cap = capacity.max(early.len() + 32);
        let (tx, rx) = mpsc::channel(cap);
        for f in early {
            let _ = tx.try_send(f);
        }
        sinks.insert(
            channel,
            ChannelSink::Bound(BoundChannelSink {
                tx,
                overflow: Arc::new(Mutex::new(BoundOverflow::default())),
            }),
        );
        rx
    }

    /// Drains any early-arrived `Ch >= 1` frames buffered on `channel` prior to binding/relaying.
    pub fn take_early_frames(&self, channel: u32) -> VecDeque<Frame> {
        let mut sinks = self.inner.channel_sinks.lock().unwrap();
        if matches!(sinks.get(&channel), Some(ChannelSink::EarlyBuffer { .. })) {
            if let Some(ChannelSink::EarlyBuffer { frames, .. }) = sinks.remove(&channel) {
                return frames;
            }
        }
        VecDeque::new()
    }

    /// Unregisters the inbound sink for `channel` without wiping queued outbound frames
    /// (the outbound scheduler removes channel state automatically once `FrameKind::Close` drains).
    pub fn unregister_channel(&self, channel: u32) {
        self.inner.channel_sinks.lock().unwrap().remove(&channel);
    }

    pub(crate) fn deliver_inbound_channel_frame(&self, frame: Frame) {
        let ch = frame.channel;
        let bound_sink = {
            let mut sinks = self.inner.channel_sinks.lock().unwrap();
            let (early_channels, early_total_bytes) =
                sinks.values().fold((0usize, 0usize), |acc, s| {
                    if let ChannelSink::EarlyBuffer { buffered_bytes, .. } = s {
                        (acc.0 + 1, acc.1 + *buffered_bytes)
                    } else {
                        acc
                    }
                });

            match sinks.get_mut(&ch) {
                Some(ChannelSink::Bound(sink)) => Some((sink.clone(), frame)),
                Some(ChannelSink::EarlyBuffer {
                    frames,
                    buffered_bytes,
                }) => {
                    let add = frame.payload.len();
                    if *buffered_bytes + add <= INITIAL_CHANNEL_CREDIT as usize
                        && early_total_bytes + add <= MAX_EARLY_BUFFER_TOTAL_BYTES
                    {
                        *buffered_bytes += add;
                        frames.push_back(frame);
                    }
                    None
                }
                None => {
                    let add = frame.payload.len();
                    if early_channels < MAX_EARLY_BUFFER_CHANNELS
                        && add <= INITIAL_CHANNEL_CREDIT as usize
                        && early_total_bytes + add <= MAX_EARLY_BUFFER_TOTAL_BYTES
                    {
                        let mut q = VecDeque::new();
                        q.push_back(frame);
                        sinks.insert(
                            ch,
                            ChannelSink::EarlyBuffer {
                                frames: q,
                                buffered_bytes: add,
                            },
                        );
                    } else {
                        tracing::warn!(
                            conn_id = self.inner.conn_id,
                            channel = ch,
                            early_channels,
                            early_total_bytes,
                            "dropping frame for unbound channel: EarlyBuffer session cap reached"
                        );
                    }
                    None
                }
            }
        };

        if let Some((sink, frame)) = bound_sink {
            let add = frame.payload.len();
            let mut ov = sink.overflow.lock().unwrap();
            if !ov.frames.is_empty() || ov.draining {
                if ov.bytes + add <= INITIAL_CHANNEL_CREDIT as usize {
                    ov.bytes += add;
                    ov.frames.push_back(frame);
                } else {
                    tracing::warn!(
                        conn_id = self.inner.conn_id,
                        channel = ch,
                        "dropping inbound frame: bound channel overflow exceeded credit cap"
                    );
                }
                return;
            }
            match sink.tx.try_send(frame) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(f)) => {
                    if ov.bytes + add <= INITIAL_CHANNEL_CREDIT as usize {
                        ov.bytes += add;
                        ov.frames.push_back(f);
                        ov.draining = true;
                        let tx = sink.tx.clone();
                        let overflow = Arc::clone(&sink.overflow);
                        tokio::spawn(async move {
                            loop {
                                let next = {
                                    let mut g = overflow.lock().unwrap();
                                    match g.frames.pop_front() {
                                        Some(fr) => {
                                            g.bytes = g.bytes.saturating_sub(fr.payload.len());
                                            Some(fr)
                                        }
                                        None => {
                                            g.draining = false;
                                            None
                                        }
                                    }
                                };
                                let Some(fr) = next else {
                                    break;
                                };
                                if tx.send(fr).await.is_err() {
                                    let mut g = overflow.lock().unwrap();
                                    g.frames.clear();
                                    g.bytes = 0;
                                    g.draining = false;
                                    break;
                                }
                            }
                        });
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
    }
}

/// Active session registry enabling `system.status` counts, `system.inspect` stalled counts,
/// and immediate `system.principal_revoke` eviction.
#[derive(Default, Clone)]
pub struct SessionRegistry {
    sessions: Arc<Mutex<HashMap<u64, SessionHandle>>>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, handle: SessionHandle) {
        self.sessions
            .lock()
            .unwrap()
            .insert(handle.conn_id(), handle);
    }

    pub fn remove(&self, conn_id: u64) {
        self.sessions.lock().unwrap().remove(&conn_id);
    }

    pub fn get(&self, conn_id: u64) -> Option<SessionHandle> {
        self.sessions.lock().unwrap().get(&conn_id).cloned()
    }

    pub fn count(&self) -> u32 {
        self.sessions.lock().unwrap().len() as u32
    }

    pub fn credit_stalled_channels(&self) -> u32 {
        self.sessions
            .lock()
            .unwrap()
            .values()
            .map(|s| s.scheduler().stalled_channels_count())
            .sum()
    }

    pub fn broadcast_maintenance(&self, reason: &str) {
        let targets: Vec<SessionHandle> = self.sessions.lock().unwrap().values().cloned().collect();
        for s in targets {
            let _ = s.send_notification(
                "system.maintenance",
                serde_json::json!({ "reason": reason }),
            );
        }
    }

    /// Immediately closes all active sessions belonging to `principal_id` and returns count.
    pub fn evict_principal(&self, principal_id: &str) -> u32 {
        let targets: Vec<SessionHandle> = {
            let map = self.sessions.lock().unwrap();
            map.values()
                .filter(|s| s.principal().id == principal_id)
                .cloned()
                .collect()
        };
        let n = targets.len() as u32;
        for s in targets {
            s.close();
        }
        n
    }

    /// Closes every active session currently registered.
    pub fn close_all(&self) {
        let targets: Vec<SessionHandle> = {
            let map = self.sessions.lock().unwrap();
            map.values().cloned().collect()
        };
        for s in targets {
            s.close();
        }
    }

    /// Closes all active sessions (optionally excluding `exclude_conn_id`, e.g. the calling
    /// Supervisor connection) after enqueueing `ClosePayload { reason }` on open channels.
    pub fn close_all_with_reason(&self, reason: &str, exclude_conn_id: Option<u64>) {
        let targets: Vec<SessionHandle> = {
            let map = self.sessions.lock().unwrap();
            map.values()
                .filter(|s| exclude_conn_id.is_none_or(|ex| s.conn_id() != ex))
                .cloned()
                .collect()
        };
        for s in targets {
            s.close_with_reason(reason);
        }
    }
}

/// Configuration knobs for spawning a full-duplex `FramedSession`.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub is_initiator: bool,
    pub immediate_concurrency: usize,
    pub long_wait_concurrency: usize,
    pub enable_keepalive: bool,
    pub keepalive_interval: Duration,
    pub keepalive_dead_timeout: Duration,
}

impl SessionConfig {
    pub fn server_default(immediate: usize, long_wait: usize) -> Self {
        Self {
            is_initiator: false,
            immediate_concurrency: immediate,
            long_wait_concurrency: long_wait,
            enable_keepalive: true,
            keepalive_interval: KEEPALIVE_INTERVAL,
            keepalive_dead_timeout: KEEPALIVE_DEAD_TIMEOUT,
        }
    }

    pub fn client_default() -> Self {
        Self {
            is_initiator: true,
            immediate_concurrency: 64,
            long_wait_concurrency: 16,
            enable_keepalive: true,
            keepalive_interval: KEEPALIVE_INTERVAL,
            keepalive_dead_timeout: KEEPALIVE_DEAD_TIMEOUT,
        }
    }
}

/// Spawns split read/write tasks and keepalive loop for a `SessionTransport`, returning
/// its `SessionHandle` immediately. Runs RAII cleanup on disconnect.
pub fn spawn_framed_session(
    principal: PrincipalRecord,
    transport: Box<dyn SessionTransport>,
    handler: Arc<dyn SessionHandler>,
    registry: SessionRegistry,
    cfg: SessionConfig,
) -> SessionHandle {
    let conn_id = next_conn_id();
    let transport_kind = transport.kind();
    #[cfg(feature = "worker")]
    let authenticated_cloud = cfg.is_initiator && transport.authenticated_cloud();
    let peer_cred = transport.peer_credentials();
    let mut initial_features = transport.initial_features();
    if !initial_features.contains(&FeatureFlag::FramedBinary) {
        initial_features.push(FeatureFlag::FramedBinary);
    }
    let (mut reader, mut writer) = transport.into_split();

    let handle = SessionHandle {
        inner: Arc::new(SessionInner {
            conn_id,
            principal: principal.clone(),
            transport_kind,
            #[cfg(feature = "worker")]
            authenticated_cloud,
            peer_cred,
            scheduler: OutboundScheduler::new(),
            channel_alloc: ChannelAllocator::new(cfg.is_initiator),
            next_rpc_id: AtomicU64::new(1),
            pending_rpcs: Mutex::new(HashMap::new()),
            channel_sinks: Mutex::new(HashMap::new()),
            negotiated_features: Mutex::new(initial_features),
            closed: AtomicBool::new(false),
            close_signal: tokio::sync::Notify::new(),
            last_rx_instant: Mutex::new(Instant::now()),
        }),
    };

    registry.insert(handle.clone());

    // Writer task: strictly drains Tier 1 (control) before Tier 2 (credit-gated data)
    let write_handle = handle.clone();
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = write_handle.inner.scheduler.next_frame().await {
            if let Err(e) = writer.write_frame(frame).await {
                tracing::debug!(conn_id, error = %e, "session writer error");
                break;
            }
            if let Err(e) = writer.flush().await {
                tracing::debug!(conn_id, error = %e, "session flush error");
                break;
            }
        }
        write_handle.close();
    });

    // Keepalive task: 15s Ch 0 `system.ping`, evict after 45s dead peer
    let ping_handle = handle.clone();
    let keepalive_task = if cfg.enable_keepalive {
        let interval = cfg.keepalive_interval;
        let dead_timeout = cfg.keepalive_dead_timeout;
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = ping_handle.inner.close_signal.notified() => break,
                    _ = ticker.tick() => {
                        if ping_handle.is_closed() {
                            break;
                        }
                        let last = *ping_handle.inner.last_rx_instant.lock().unwrap();
                        if last.elapsed() >= dead_timeout {
                            tracing::warn!(conn_id, "keepalive timeout ({dead_timeout:?}); closing session");
                            ping_handle.close();
                            break;
                        }
                        let ph = ping_handle.clone();
                        tokio::spawn(async move {
                            let _ = tokio::time::timeout(
                                interval,
                                ph.call_rpc("system.ping", serde_json::json!({})),
                            )
                            .await;
                        });
                    }
                }
            }
        }))
    } else {
        None
    };

    // Reader task with RAII cleanup guard
    let read_handle = handle.clone();
    let concurrency = InboundConcurrency::new(cfg.immediate_concurrency, cfg.long_wait_concurrency);
    tokio::spawn(async move {
        let mut active_tasks = Vec::new();
        loop {
            let next_res = tokio::select! {
                _ = read_handle.inner.close_signal.notified() => break,
                res = reader.next_frame() => res,
            };
            let frame = match next_res {
                Ok(Some(f)) => f,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!(conn_id, error = %e, "session reader error");
                    break;
                }
            };

            *read_handle.inner.last_rx_instant.lock().unwrap() = Instant::now();

            if frame.channel == 0 {
                if frame.kind != FrameKind::Data {
                    continue;
                }
                match RpcMessage::parse_slice(&frame.payload) {
                    Ok(RpcMessage::Request(req)) => {
                        let method = req.method.clone();
                        let h = Arc::clone(&handler);
                        let sh = read_handle.clone();
                        let conc = concurrency.clone();
                        let jh = tokio::spawn(async move {
                            let _permit = conc.acquire(&method).await;
                            let resp = h.handle_request(sh.clone(), req).await;
                            if let Ok(bytes) = RpcMessage::Response(resp).to_vec() {
                                sh.send_frame(Frame::data(0, bytes));
                            }
                        });
                        active_tasks.push(jh);
                        if active_tasks.len() > 256 {
                            active_tasks.retain(|t: &tokio::task::JoinHandle<()>| !t.is_finished());
                        }
                    }
                    Ok(RpcMessage::Notification(notif)) => {
                        let h = Arc::clone(&handler);
                        let sh = read_handle.clone();
                        tokio::spawn(async move {
                            h.handle_notification(sh, notif).await;
                        });
                    }
                    Ok(RpcMessage::Response(resp)) => {
                        if let Some(ref id) = resp.id {
                            let key = id.to_string();
                            let sender =
                                read_handle.inner.pending_rpcs.lock().unwrap().remove(&key);
                            if let Some(tx) = sender {
                                let _ = tx.send(resp);
                            }
                        }
                    }
                    Err(err) => {
                        let resp = RpcResponse::err(None, err);
                        if let Ok(bytes) = RpcMessage::Response(resp).to_vec() {
                            read_handle.send_frame(Frame::data(0, bytes));
                        }
                    }
                }
            } else {
                // Ch >= 1: allow relay hook first, else apply Credit or deliver to local channel sink
                if let Some(remaining) = handler.intercept_channel_frame(&read_handle, frame).await
                {
                    if remaining.kind == FrameKind::Credit {
                        if let Ok(delta) = remaining.parse_credit() {
                            read_handle
                                .inner
                                .scheduler
                                .add_credit(remaining.channel, delta);
                        }
                    } else {
                        read_handle.deliver_inbound_channel_frame(remaining);
                    }
                }
            }
        }

        // RAII disconnect cleanup
        read_handle.close();
        if let Some(k) = keepalive_task {
            k.abort();
        }
        let _ = writer_task.await;
        registry.remove(conn_id);
        handler.on_session_closed(conn_id, &principal.id).await;
    });

    handle
}

/// Stream completion barrier helper: waits up to `timeout` (default 30s) for `FrameKind::Close`
/// to arrive on `Ch >= 1`, returning its `ClosePayload` or `ErrorKind::Unavailable` on timeout.
pub async fn await_stream_barrier(
    barrier_rx: oneshot::Receiver<Result<Option<ClosePayload>, RpcError>>,
    timeout: Duration,
) -> Result<Option<ClosePayload>, RpcError> {
    match tokio::time::timeout(timeout, barrier_rx).await {
        Ok(Ok(res)) => res,
        Ok(Err(_)) => Err(RpcError::from_kind(
            ErrorKind::Unavailable,
            "stream upload channel closed unexpectedly before Close frame",
        )),
        Err(_) => Err(RpcError::from_kind(
            ErrorKind::Unavailable,
            "stream completion barrier timed out waiting for Ch >= 1 Close frame",
        )),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn test_session_handle() -> SessionHandle {
        SessionHandle {
            inner: Arc::new(SessionInner {
                conn_id: 1,
                principal: PrincipalRecord {
                    id: "u1".into(),
                    owner_user_id: None,
                    roles: vec!["member".into()],
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                    token_hashes: vec![],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: Default::default(),
                    allowed_machines: vec!["*".into()],
                    allowed_agent_profiles: None,
                },
                transport_kind: TransportKind::Local,
                #[cfg(feature = "worker")]
                authenticated_cloud: false,
                peer_cred: None,
                scheduler: OutboundScheduler::new(),
                channel_alloc: ChannelAllocator::new(false),
                next_rpc_id: AtomicU64::new(1),
                pending_rpcs: Mutex::new(HashMap::new()),
                channel_sinks: Mutex::new(HashMap::new()),
                negotiated_features: Mutex::new(vec![]),
                closed: AtomicBool::new(false),
                close_signal: tokio::sync::Notify::new(),
                last_rx_instant: Mutex::new(Instant::now()),
            }),
        }
    }

    #[tokio::test]
    async fn bound_channel_overflow_preserves_strict_fifo_order() {
        let sess = test_session_handle();
        let mut rx = sess.register_channel(2, 1);

        // Deliver more frames than mpsc capacity (32) while consumer hasn't started reading.
        let total = 80u32;
        for i in 0..total {
            sess.deliver_inbound_channel_frame(Frame::data(2, i.to_le_bytes().to_vec()));
        }

        let mut received = Vec::with_capacity(total as usize);
        while received.len() < total as usize {
            let f = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("timed out waiting for frame")
                .expect("channel closed early");
            let val = u32::from_le_bytes(f.payload.as_ref().try_into().unwrap());
            received.push(val);
        }
        let expected: Vec<u32> = (0..total).collect();
        assert_eq!(received, expected);
    }

    #[test]
    fn early_buffer_enforces_max_channel_cap() {
        let sess = test_session_handle();
        for ch in 1..=(MAX_EARLY_BUFFER_CHANNELS as u32 + 10) {
            sess.deliver_inbound_channel_frame(Frame::data(ch, b"hi".as_slice()));
        }
        let sinks = sess.inner.channel_sinks.lock().unwrap();
        assert_eq!(sinks.len(), MAX_EARLY_BUFFER_CHANNELS);
    }
}
