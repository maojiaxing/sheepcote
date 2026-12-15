//! Stage 2 built-in stub/echo Cloud & Worker services driving `parity_stage2_stub` and
//! `backpressure_relay` before Stage 3 real kernel services are wired.

use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sheepcote_core::ports::{
    Authenticator, CallContext, EnrollmentResult, EventReceiver, EventStreamSource,
    HealthMetricsSource, HealthSnapshot, PrincipalRecord, RpcDispatcher, SessionAcceptor,
    SessionTransport,
};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind};
use sheepcote_proto::methods::{
    EventCursor, EventEnvelope, EventPayload, EventScope, FeatureFlag, HelloParams,
    MachineRegisterTunnelParams,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcRequest, RpcResponse};
use sheepcote_runtime::{
    await_stream_barrier, is_cross_machine_stream_method, spawn_framed_session, CloudRelay,
    ConnectedMachine, SessionConfig, SessionHandle, SessionHandler, SessionRegistry,
    STREAM_BARRIER_TIMEOUT,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, oneshot};

/// Stub Cloud combining `CloudRelay`, `SessionRegistry`, event broadcast, and auth map.
#[derive(Clone)]
pub struct StubHub {
    pub epoch_id: String,
    pub relay: CloudRelay,
    pub registry: SessionRegistry,
    pub principals_by_pubkey: Arc<Mutex<HashMap<String, PrincipalRecord>>>,
    pub principals_by_token: Arc<Mutex<HashMap<String, PrincipalRecord>>>,
    pub event_tx: broadcast::Sender<EventEnvelope>,
    pub event_seq: Arc<AtomicU64>,
    pub forward_latencies_us: Arc<Mutex<Vec<u64>>>,
    pub started_at: Instant,
}

impl StubHub {
    pub fn new(global_relay_limit_bytes: u64) -> Self {
        let (event_tx, _) = broadcast::channel(1024);
        Self {
            epoch_id: format!("ep-{}", ulid::Ulid::new()),
            relay: CloudRelay::new(global_relay_limit_bytes),
            registry: SessionRegistry::new(),
            principals_by_pubkey: Arc::new(Mutex::new(HashMap::new())),
            principals_by_token: Arc::new(Mutex::new(HashMap::new())),
            event_tx,
            event_seq: Arc::new(AtomicU64::new(0)),
            forward_latencies_us: Arc::new(Mutex::new(Vec::new())),
            started_at: Instant::now(),
        }
    }

    pub fn add_principal(
        &self,
        principal: PrincipalRecord,
        pubkey_fp: Option<&str>,
        raw_token: Option<&str>,
    ) {
        if let Some(fp) = pubkey_fp {
            self.principals_by_pubkey
                .lock()
                .unwrap()
                .insert(fp.to_string(), principal.clone());
        }
        if let Some(tok) = raw_token {
            self.principals_by_token
                .lock()
                .unwrap()
                .insert(tok.to_string(), principal);
        }
    }

    pub fn emit_event(&self, payload: EventPayload) -> EventEnvelope {
        let seq = self.event_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let env = EventEnvelope {
            epoch_id: self.epoch_id.clone(),
            seq,
            timestamp_ms: 1_700_000_000_000 + seq,
            trace_id: None,
            payload,
        };
        let _ = self.event_tx.send(env.clone());
        env
    }

    async fn dispatch_inner(
        &self,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        req: RpcRequest,
    ) -> RpcResponse {
        match req.method.as_str() {
            "system.hello" => {
                let params: HelloParams =
                    serde_json::from_value(sheepcote_proto::rpc::strip_meta(&req.params))
                        .unwrap_or_default();
                let mut features = params.features.clone();
                if params.wants_framed() && !features.contains(&FeatureFlag::FramedBinary) {
                    features.push(FeatureFlag::FramedBinary);
                }
                if let Some(s) = session {
                    s.set_negotiated_features(features.clone());
                }
                RpcResponse::ok(
                    req.id,
                    json!({
                        "server_version": env!("CARGO_PKG_VERSION"),
                        "protocol_generation": 1,
                        "features": features,
                        "epoch_id": self.epoch_id,
                    }),
                )
            }
            "system.ping" => RpcResponse::ok(req.id, json!({ "ts_ms": 1_700_000_000_000u64 })),
            "system.status" => RpcResponse::ok(
                req.id,
                json!({
                    "role": "cloud",
                    "uptime_s": self.started_at.elapsed().as_secs(),
                    "active_sessions": self.registry.count(),
                    "active_tunnels": self.relay.active_tunnels_count(),
                    "active_terminals": 0,
                }),
            ),
            "rpc.discover" => RpcResponse::ok(req.id, sheepcote_proto::generate_openrpc_document()),
            "machine.register_tunnel" => {
                let Some(sess) = session else {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed tunnel"),
                    );
                };
                let parsed: MachineRegisterTunnelParams =
                    match serde_json::from_value(sheepcote_proto::rpc::strip_meta(&req.params)) {
                        Ok(p) => p,
                        Err(e) => {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(ErrorKind::InvalidParams, e.to_string()),
                            );
                        }
                    };
                self.relay.register_machine(ConnectedMachine {
                    machine_id: parsed.machine_id,
                    conn_id: sess.conn_id(),
                    session: sess.clone(),
                    capabilities: parsed.capabilities,
                    os: parsed.os,
                    arch: parsed.arch,
                    labels: parsed.labels,
                    owner_user_id: None,
                    agent_profiles: parsed.agent_profiles,
                    is_via: false,
                });
                RpcResponse::ok(
                    req.id,
                    json!({ "registered": true, "pruned_terminal_ids": [] }),
                )
            }
            "events.subscribe" => {
                if !ctx.is_framed {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::UnsupportedMode,
                            "events.subscribe requires framed transport",
                        ),
                    );
                }
                let Some(sess) = session.cloned() else {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                    );
                };
                let ch = sess.alloc_channel();
                let mut rx = self.event_tx.subscribe();
                tokio::spawn(async move {
                    while let Ok(env) = rx.recv().await {
                        if sess.is_closed() {
                            break;
                        }
                        if let Ok(bytes) = serde_json::to_vec(&env) {
                            if !sess.send_frame(Frame::data(ch, bytes)) {
                                break;
                            }
                        }
                    }
                });
                RpcResponse::ok(req.id, json!({ "channel": ch }))
            }
            method => {
                // Route machine-targeted RPCs through CloudRelay
                let machine_id = req
                    .params
                    .get("machine")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                if let Some(mid) = machine_id {
                    if !ctx.is_framed && is_cross_machine_stream_method(method) {
                        return RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::UnsupportedMode,
                                "streaming method unsupported on non-framed HTTP",
                            ),
                        );
                    }
                    let (resp, dur) = self.relay.forward_rpc(session, &mid, req).await;
                    self.forward_latencies_us
                        .lock()
                        .unwrap()
                        .push(dur.as_micros() as u64);
                    resp
                } else {
                    RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            format!("unhandled stub method `{method}`"),
                        ),
                    )
                }
            }
        }
    }
}

#[async_trait]
impl RpcDispatcher for StubHub {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        self.dispatch_inner(None, ctx, req).await
    }
}

#[async_trait]
impl SessionAcceptor for StubHub {
    async fn accept_session(
        &self,
        principal: PrincipalRecord,
        transport: Box<dyn SessionTransport>,
    ) {
        let cfg = SessionConfig {
            is_initiator: false,
            immediate_concurrency: 64,
            long_wait_concurrency: 16,
            enable_keepalive: false,
            keepalive_interval: Duration::from_secs(15),
            keepalive_dead_timeout: Duration::from_secs(45),
        };
        let _ = spawn_framed_session(
            principal,
            transport,
            Arc::new(self.clone()),
            self.registry.clone(),
            cfg,
        );
    }
}

#[async_trait]
impl SessionHandler for StubHub {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        let ctx = session.call_context();
        self.dispatch_inner(Some(&session), &ctx, req).await
    }

    async fn intercept_channel_frame(
        &self,
        session: &SessionHandle,
        frame: Frame,
    ) -> Option<Frame> {
        self.relay.intercept_frame(session, frame)
    }

    async fn on_session_closed(&self, conn_id: u64, _principal_id: &str) {
        let _ = self.relay.on_session_closed(conn_id);
    }
}

#[async_trait]
impl Authenticator for StubHub {
    async fn verify_ssh_pubkey(&self, fp: &str) -> Result<Option<PrincipalRecord>> {
        Ok(self.principals_by_pubkey.lock().unwrap().get(fp).cloned())
    }

    async fn verify_bearer_token(&self, raw: &str) -> Result<Option<PrincipalRecord>> {
        Ok(self.principals_by_token.lock().unwrap().get(raw).cloned())
    }

    async fn verify_mtls_cert(&self, _der_sha256: &str) -> Result<Option<PrincipalRecord>> {
        Ok(None)
    }

    async fn enroll_with_token(
        &self,
        _raw: &str,
        machine_id: &str,
        _ssh_pubkey: &str,
    ) -> Result<EnrollmentResult> {
        Ok(EnrollmentResult {
            principal_id: format!("node-{machine_id}"),
            bearer_token: "stub-token".into(),
        })
    }
}

#[async_trait]
impl EventStreamSource for StubHub {
    async fn subscribe_events(
        &self,
        _principal: &PrincipalRecord,
        _cursor: Option<EventCursor>,
        _scopes: Vec<EventScope>,
    ) -> Result<EventReceiver> {
        let mut brx = self.event_tx.subscribe();
        let (tx, rx) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            while let Ok(env) = brx.recv().await {
                if tx.send(env).await.is_err() {
                    break;
                }
            }
        });
        Ok(rx)
    }
}

impl HealthMetricsSource for StubHub {
    fn health_status(&self) -> HealthSnapshot {
        HealthSnapshot {
            ok: true,
            role: "cloud-stub".into(),
            uptime_s: self.started_at.elapsed().as_secs(),
            active_sessions: self.registry.count(),
            active_tunnels: self.relay.active_tunnels_count(),
            active_terminals: 0,
        }
    }

    fn render_prometheus_metrics(&self) -> String {
        format!(
            "sheepcote_relay_buffer_reserved_bytes {}\n",
            self.relay.reserved_bytes()
        )
    }
}

// ---- Stub Worker for Stage 2 Multi-Hop Relay & Backpressure ----

struct UploadState {
    barrier_rx: oneshot::Receiver<Result<Option<ClosePayload>, RpcError>>,
    computed_sha: Arc<Mutex<Option<(String, u64)>>>,
}

#[derive(Clone)]
pub struct StubWorker {
    pub machine_id: String,
    uploads: Arc<Mutex<HashMap<String, UploadState>>>,
    /// Size in bytes streamed for `filesystem.download_begin` when path is `"synthetic://<bytes>"`
    pub default_download_bytes: usize,
}

impl StubWorker {
    pub fn new(machine_id: impl Into<String>) -> Self {
        Self {
            machine_id: machine_id.into(),
            uploads: Arc::new(Mutex::new(HashMap::new())),
            default_download_bytes: 256 * 1024,
        }
    }
}

#[async_trait]
impl RpcDispatcher for StubWorker {
    async fn dispatch(&self, _ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        match req.method.as_str() {
            "system.hello" => RpcResponse::ok(
                req.id,
                json!({
                    "server_version": env!("CARGO_PKG_VERSION"),
                    "protocol_generation": 1,
                    "features": [FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame],
                    "epoch_id": "worker-stub"
                }),
            ),
            "system.ping" => RpcResponse::ok(req.id, json!({ "ts_ms": 1u64 })),
            "system.status" => RpcResponse::ok(
                req.id,
                json!({
                    "role": "worker-stub",
                    "uptime_s": 1,
                    "active_sessions": 1,
                    "active_tunnels": 1,
                    "active_terminals": 0,
                }),
            ),
            _ => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::UnsupportedMode, "plain worker stub"),
            ),
        }
    }
}

#[async_trait]
impl SessionAcceptor for StubWorker {
    async fn accept_session(
        &self,
        principal: PrincipalRecord,
        transport: Box<dyn SessionTransport>,
    ) {
        let cfg = SessionConfig {
            is_initiator: false,
            immediate_concurrency: 64,
            long_wait_concurrency: 16,
            enable_keepalive: false,
            keepalive_interval: Duration::from_secs(15),
            keepalive_dead_timeout: Duration::from_secs(45),
        };
        let _ = spawn_framed_session(
            principal,
            transport,
            Arc::new(self.clone()),
            SessionRegistry::new(),
            cfg,
        );
    }
}

#[async_trait]
impl SessionHandler for StubWorker {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        match req.method.as_str() {
            "system.hello" => RpcResponse::ok(
                req.id,
                json!({
                    "server_version": env!("CARGO_PKG_VERSION"),
                    "protocol_generation": 1,
                    "features": [FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame],
                    "epoch_id": "worker-stub"
                }),
            ),
            "system.ping" => RpcResponse::ok(req.id, json!({ "ts_ms": 1u64 })),
            "system.status" => RpcResponse::ok(
                req.id,
                json!({
                    "role": "worker-stub",
                    "machine_id": self.machine_id,
                    "uptime_s": 1,
                    "active_sessions": 1,
                    "active_tunnels": 1,
                    "active_terminals": 0,
                }),
            ),
            "machine.exec" => {
                let argv = req
                    .params
                    .get("argv")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .unwrap_or_default();
                let out = format!("echo:{}:{argv}", self.machine_id);
                use base64::Engine;
                RpcResponse::ok(
                    req.id,
                    json!({
                        "exit_code": 0,
                        "stdout_b64": base64::engine::general_purpose::STANDARD.encode(out.as_bytes()),
                        "stderr_b64": "",
                        "truncated": false
                    }),
                )
            }
            "machine.exec_stream" => {
                let ch = session.alloc_channel();
                let mut rx = session.register_channel(ch, 64);
                let sess = session.clone();
                tokio::spawn(async move {
                    let mut collected = Vec::new();
                    while let Some(frame) = rx.recv().await {
                        match frame.kind {
                            FrameKind::Data => {
                                let n = frame.payload.len() as u32;
                                collected.extend_from_slice(&frame.payload);
                                sess.send_credit(ch, n);
                            }
                            FrameKind::Close => break,
                            _ => {}
                        }
                    }
                    sess.send_bytes_chunked(ch, FrameKind::Data, &collected)
                        .await;
                    sess.send_bytes_chunked(ch, FrameKind::Stderr, b"stub-stderr")
                        .await;
                    sess.send_close(
                        ch,
                        Some(&ClosePayload {
                            code: Some(0),
                            reason: Some("exited".into()),
                            exit_code: Some(42),
                            signal: None,
                            sha256: None,
                        }),
                    );
                    sess.unregister_channel(ch);
                });
                RpcResponse::ok(req.id, json!({ "channel": ch }))
            }
            "filesystem.download_begin" => {
                let path = req.params.get("path").and_then(Value::as_str).unwrap_or("");
                let total_bytes: usize = path
                    .strip_prefix("synthetic://")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(self.default_download_bytes);

                let ch = session.alloc_channel();
                let mut rx = session.register_channel(ch, 16);
                let sess = session.clone();
                tokio::spawn(async move {
                    let mut hasher = Sha256::new();
                    let chunk_buf = vec![0x5Au8; 16 * 1024];
                    let mut sent = 0usize;
                    let mut cancelled = false;

                    while sent < total_bytes {
                        // Check if peer aborted/closed channel
                        while let Ok(f) = rx.try_recv() {
                            if f.kind == FrameKind::Close {
                                cancelled = true;
                                break;
                            }
                        }
                        if cancelled || sess.is_closed() {
                            break;
                        }
                        let take = (total_bytes - sent).min(chunk_buf.len());
                        hasher.update(&chunk_buf[..take]);
                        if !sess
                            .send_frame_paced(Frame::data(
                                ch,
                                bytes::Bytes::copy_from_slice(&chunk_buf[..take]),
                            ))
                            .await
                        {
                            cancelled = true;
                            break;
                        }
                        sent += take;
                    }

                    if !cancelled {
                        let sha = hex::encode(hasher.finalize());
                        sess.send_close(
                            ch,
                            Some(&ClosePayload {
                                code: Some(0),
                                reason: Some("eof".into()),
                                exit_code: None,
                                signal: None,
                                sha256: Some(sha),
                            }),
                        );
                    }
                    sess.unregister_channel(ch);
                });

                RpcResponse::ok(
                    req.id,
                    json!({ "channel": ch, "size_bytes": total_bytes as u64 }),
                )
            }
            "filesystem.upload_begin" => {
                let upload_id = format!("up-{}", ulid::Ulid::new());
                let ch = session.alloc_channel();
                let mut rx = session.register_channel(ch, 64);
                let (barrier_tx, barrier_rx) = oneshot::channel();
                let computed = Arc::new(Mutex::new(None));
                let computed_c = Arc::clone(&computed);
                let sess = session.clone();

                tokio::spawn(async move {
                    let mut hasher = Sha256::new();
                    let mut total = 0u64;
                    let mut close_payload = None;
                    let mut got_close = false;
                    while let Some(frame) = rx.recv().await {
                        match frame.kind {
                            FrameKind::Data => {
                                hasher.update(&frame.payload);
                                total += frame.payload.len() as u64;
                                sess.send_credit(ch, frame.payload.len() as u32);
                            }
                            FrameKind::Close => {
                                close_payload = frame.parse_close().ok().flatten();
                                got_close = true;
                                break;
                            }
                            _ => {}
                        }
                    }
                    let sha = hex::encode(hasher.finalize());
                    *computed_c.lock().unwrap() = Some((sha, total));
                    if got_close {
                        let _ = barrier_tx.send(Ok(close_payload));
                    } else {
                        let _ = barrier_tx.send(Err(RpcError::from_kind(
                            ErrorKind::Unavailable,
                            "upload stream disconnected before Close",
                        )));
                    }
                    sess.unregister_channel(ch);
                });

                self.uploads.lock().unwrap().insert(
                    upload_id.clone(),
                    UploadState {
                        barrier_rx,
                        computed_sha: computed,
                    },
                );
                RpcResponse::ok(req.id, json!({ "upload_id": upload_id, "channel": ch }))
            }
            "filesystem.upload_finish" => {
                let upload_id = req
                    .params
                    .get("upload_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let expected_sha = req
                    .params
                    .get("sha256")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let Some(up) = self.uploads.lock().unwrap().remove(&upload_id) else {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(ErrorKind::NotFound, "upload_id not found"),
                    );
                };
                match await_stream_barrier(up.barrier_rx, STREAM_BARRIER_TIMEOUT).await {
                    Ok(_close) => {
                        let (actual_sha, total) =
                            up.computed_sha.lock().unwrap().clone().unwrap_or_default();
                        if actual_sha != expected_sha {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::InvalidParams,
                                    format!("sha256 mismatch: expected {expected_sha}, got {actual_sha}"),
                                ),
                            );
                        }
                        RpcResponse::ok(
                            req.id,
                            json!({
                                "path": "/stub/uploaded",
                                "bytes_written": total,
                                "sha256": actual_sha
                            }),
                        )
                    }
                    Err(err) => RpcResponse::err(Some(req.id), err),
                }
            }
            other => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("unknown stub method `{other}`"),
                ),
            ),
        }
    }
}

/// Simple client-side SessionHandler (answers Ch 0 `system.ping`).
#[derive(Clone, Default)]
pub struct ClientStubHandler;

#[async_trait]
impl SessionHandler for ClientStubHandler {
    async fn handle_request(&self, _session: SessionHandle, req: RpcRequest) -> RpcResponse {
        if req.method == "system.ping" {
            RpcResponse::ok(req.id, json!({ "ts_ms": 1u64 }))
        } else {
            RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::NotFound, "client does not serve RPCs"),
            )
        }
    }
}
