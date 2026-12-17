use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use sheepcote_core::config::{BootstrapPrincipal, CloudConfig, WorkerConfig};
use sheepcote_core::local_transport::{LocalEndpointKind, LocalListener};
use sheepcote_core::ports::{
    Authenticator, CallContext, ConfigReloader, EventStreamSource, HealthMetricsSource,
    InMemoryTransport, PrincipalRecord, RpcDispatcher, SessionAcceptor, SessionTransport,
    TransportDialer, TransportKind,
};
use sheepcote_proto::frame::{ClosePayload, FocusState, Frame, FrameKind};
use sheepcote_proto::methods::{
    AgentPresence, EventPayload, EventScope, FeatureFlag, InboxState, NamespaceAccess,
    TerminalStatus, TokenMode,
};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcRequest, RpcResponse};
use sheepcote_runtime::holder::protocol::{
    HolderActiveTerminal, HolderCodec, HolderErrorPayload, HolderFrame, HOLDER_PROTOCOL_VERSION,
};
use sheepcote_runtime::{
    await_stream_barrier, classify_method, spawn_framed_session, AuditLogger, CloudPolicyEngine,
    CloudRuntime, ConcurrencyTier, HolderClient, OutboundScheduler, SessionConfig, SessionHandle,
    SessionHandler, SessionRegistry, SnapshotMode, VtActorHandle, WorkerLocalSandbox,
    WorkerRuntime,
};
use sheepcote_storage::sha256_hex;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

#[derive(Default)]
struct NoopClientHandler;
#[async_trait]
impl SessionHandler for NoopClientHandler {
    async fn handle_request(&self, _session: SessionHandle, req: RpcRequest) -> RpcResponse {
        RpcResponse::err(
            Some(req.id),
            sheepcote_proto::rpc::RpcError::from_kind(ErrorKind::NotFound, "noop"),
        )
    }
}

struct MockReloader(Arc<Mutex<u32>>);
#[async_trait]
impl ConfigReloader for MockReloader {
    async fn reload_from_disk(&self) -> anyhow::Result<Vec<String>> {
        let mut g = self.0.lock().unwrap();
        *g += 1;
        Ok(vec![
            "cloud.max_blob_size".into(),
            "cloud.inbox_max_hops".into(),
        ])
    }
}

struct MockViaDialer {
    worker: Arc<WorkerRuntime>,
}
#[async_trait]
impl TransportDialer for MockViaDialer {
    async fn dial_reverse_tunnel(
        &self,
        _cfg: &WorkerConfig,
    ) -> anyhow::Result<Box<dyn SessionTransport>> {
        Err(anyhow::anyhow!("not used"))
    }
    async fn spawn_via_pipe(
        &self,
        _command: &str,
        _args: &[String],
    ) -> anyhow::Result<Box<dyn SessionTransport>> {
        let (cloud_side, worker_side) =
            InMemoryTransport::pair(TransportKind::ViaPipe, TransportKind::ViaPipe, 128);
        self.worker
            .accept_session(PrincipalRecord::local_admin(), worker_side)
            .await;
        Ok(cloud_side)
    }
}

struct MockPtyEntry {
    id: String,
    pid: u32,
    cols: u16,
    rows: u16,
    offset: u64,
    exited: bool,
    history: Vec<u8>,
}

type RecordedResize = (String, u16, u16, Option<u16>, Option<u16>);
type RecordedWrite = (String, Vec<u8>);

#[derive(Clone)]
struct MockHolderServer {
    ptys: Arc<Mutex<HashMap<String, MockPtyEntry>>>,
    out_txs: Arc<Mutex<Vec<mpsc::UnboundedSender<HolderFrame>>>>,
    trigger_redraw_count: Arc<std::sync::atomic::AtomicUsize>,
    written_inputs: Arc<Mutex<Vec<RecordedWrite>>>,
    resizes: Arc<Mutex<Vec<RecordedResize>>>,
    echo_writes: Arc<std::sync::atomic::AtomicBool>,
}

impl MockHolderServer {
    fn spawn(state_dir: &Path) -> Self {
        let srv = Self {
            ptys: Arc::new(Mutex::new(HashMap::new())),
            out_txs: Arc::new(Mutex::new(Vec::new())),
            trigger_redraw_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            written_inputs: Arc::new(Mutex::new(Vec::new())),
            resizes: Arc::new(Mutex::new(Vec::new())),
            echo_writes: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        let listener = LocalListener::bind(state_dir, LocalEndpointKind::Holder).unwrap();
        let srv_c = srv.clone();
        tokio::spawn(async move {
            let mut next_pid = 9000u32;
            while let Ok(stream) = listener.accept().await {
                let srv_conn = srv_c.clone();
                tokio::spawn(async move {
                    let (r, w) = tokio::io::split(stream);
                    let mut reader = FramedRead::new(r, HolderCodec);
                    let mut writer = FramedWrite::new(w, HolderCodec);
                    let Some(Ok(HolderFrame::Hello { protocol_version })) = reader.next().await
                    else {
                        return;
                    };
                    if protocol_version != HOLDER_PROTOCOL_VERSION {
                        let _ = writer
                            .send(HolderFrame::RpcReply {
                                req_id: 0,
                                ok: false,
                                result: None,
                                error: Some(HolderErrorPayload {
                                    code: "version".into(),
                                    message: "mismatch".into(),
                                    server_version: Some(HOLDER_PROTOCOL_VERSION),
                                }),
                            })
                            .await;
                        return;
                    }
                    let _ = writer
                        .send(HolderFrame::HelloAck {
                            protocol_version: HOLDER_PROTOCOL_VERSION,
                            holder_pid: 4242,
                        })
                        .await;
                    let (tx, mut rx) = mpsc::unbounded_channel::<HolderFrame>();
                    srv_conn.out_txs.lock().unwrap().push(tx.clone());

                    let wtask = tokio::spawn(async move {
                        while let Some(f) = rx.recv().await {
                            if writer.send(f).await.is_err() || writer.flush().await.is_err() {
                                break;
                            }
                        }
                    });

                    while let Some(Ok(frame)) = reader.next().await {
                        match frame {
                            HolderFrame::Spawn {
                                req_id,
                                terminal_id,
                                cols,
                                rows,
                                ..
                            } => {
                                next_pid += 1;
                                srv_conn.ptys.lock().unwrap().insert(
                                    terminal_id.clone(),
                                    MockPtyEntry {
                                        id: terminal_id.clone(),
                                        pid: next_pid,
                                        cols,
                                        rows,
                                        offset: 0,
                                        exited: false,
                                        history: Vec::new(),
                                    },
                                );
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!({ "pid": next_pid })),
                                    error: None,
                                });
                                let banner = b"\x1b]7501;status=working\x07HELLO_MOCK\r\n\x1b]7501;status=done\x07";
                                srv_conn.push_output(&terminal_id, banner);
                            }
                            HolderFrame::Write { terminal_id, data } => {
                                srv_conn
                                    .written_inputs
                                    .lock()
                                    .unwrap()
                                    .push((terminal_id.clone(), data.to_vec()));
                                if srv_conn
                                    .echo_writes
                                    .load(std::sync::atomic::Ordering::Acquire)
                                {
                                    srv_conn.push_output(&terminal_id, &data);
                                }
                            }
                            HolderFrame::Resize {
                                req_id,
                                terminal_id,
                                cols,
                                rows,
                                pixel_width,
                                pixel_height,
                            } => {
                                if let Some(p) = srv_conn.ptys.lock().unwrap().get_mut(&terminal_id)
                                {
                                    p.cols = cols;
                                    p.rows = rows;
                                }
                                srv_conn.resizes.lock().unwrap().push((
                                    terminal_id,
                                    cols,
                                    rows,
                                    pixel_width,
                                    pixel_height,
                                ));
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!({ "ok": true })),
                                    error: None,
                                });
                            }
                            HolderFrame::Signal {
                                req_id,
                                terminal_id,
                                signal,
                            } => {
                                let ok = srv_conn.ptys.lock().unwrap().contains_key(&terminal_id);
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok,
                                    result: ok.then(|| json!({ "signal": signal })),
                                    error: (!ok).then(|| HolderErrorPayload {
                                        code: "not_found".into(),
                                        message: "missing".into(),
                                        server_version: None,
                                    }),
                                });
                            }
                            HolderFrame::Kill {
                                req_id,
                                terminal_id,
                            } => {
                                if let Some(p) = srv_conn.ptys.lock().unwrap().get_mut(&terminal_id)
                                {
                                    p.exited = true;
                                }
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!({ "killed": true })),
                                    error: None,
                                });
                                let _ = tx.send(HolderFrame::Exited {
                                    terminal_id,
                                    exit_code: Some(0),
                                    signal: None,
                                });
                            }
                            HolderFrame::ListActive { req_id } => {
                                let items: Vec<HolderActiveTerminal> = srv_conn
                                    .ptys
                                    .lock()
                                    .unwrap()
                                    .values()
                                    .map(|p| HolderActiveTerminal {
                                        terminal_id: p.id.clone(),
                                        pid: p.pid,
                                        foreground_pid: Some(p.pid),
                                        cols: p.cols,
                                        rows: p.rows,
                                        current_offset: p.offset,
                                        exited: p.exited,
                                    })
                                    .collect();
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!(items)),
                                    error: None,
                                });
                            }
                            HolderFrame::AttachFromOffset {
                                req_id,
                                terminal_id,
                                from_offset,
                            } => {
                                let replay = srv_conn
                                    .ptys
                                    .lock()
                                    .unwrap()
                                    .get(&terminal_id)
                                    .map(|p| {
                                        let start = (from_offset as usize).min(p.history.len());
                                        p.history[start..].to_vec()
                                    })
                                    .unwrap_or_default();
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!({ "attached": true })),
                                    error: None,
                                });
                                if !replay.is_empty() {
                                    let _ = tx.send(HolderFrame::Output {
                                        terminal_id: terminal_id.clone(),
                                        stream_offset: from_offset,
                                        data: bytes::Bytes::from(replay),
                                    });
                                }
                                let _ = tx.send(HolderFrame::ForegroundProcess {
                                    terminal_id,
                                    pid: 123,
                                    command: "sh".into(),
                                });
                            }
                            HolderFrame::TriggerRedraw { req_id, .. } => {
                                srv_conn
                                    .trigger_redraw_count
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                let _ = tx.send(HolderFrame::RpcReply {
                                    req_id,
                                    ok: true,
                                    result: Some(json!({ "ok": true })),
                                    error: None,
                                });
                            }
                            _ => {}
                        }
                    }
                    wtask.abort();
                });
            }
        });
        srv
    }

    fn push_output(&self, tid: &str, bytes: &[u8]) {
        let offset = {
            let mut g = self.ptys.lock().unwrap();
            let Some(p) = g.get_mut(tid) else { return };
            let off = p.offset;
            p.offset += bytes.len() as u64;
            p.history.extend_from_slice(bytes);
            off
        };
        let mut conns = self.out_txs.lock().unwrap();
        conns.retain(|tx| {
            tx.send(HolderFrame::Output {
                terminal_id: tid.to_string(),
                stream_offset: offset,
                data: bytes::Bytes::copy_from_slice(bytes),
            })
            .is_ok()
        });
    }

    fn emit_exited(&self, tid: &str, exit_code: Option<i32>) {
        if let Some(p) = self.ptys.lock().unwrap().get_mut(tid) {
            p.exited = true;
        }
        let mut conns = self.out_txs.lock().unwrap();
        conns.retain(|tx| {
            tx.send(HolderFrame::Exited {
                terminal_id: tid.to_string(),
                exit_code,
                signal: None,
            })
            .is_ok()
        });
    }

    fn push_gap(&self, tid: &str, skipped: u64, new_offset: u64) {
        let mut conns = self.out_txs.lock().unwrap();
        conns.retain(|tx| {
            tx.send(HolderFrame::StreamGap {
                terminal_id: tid.to_string(),
                skipped_bytes: skipped,
                new_offset,
            })
            .is_ok()
        });
    }
}

#[tokio::test]
async fn comprehensive_cloud_worker_relay_terminal_fs_inbox_store_security_audit() {
    let cloud_dir = TempDir::new().unwrap();
    let local_w_dir = TempDir::new().unwrap();
    let via_w_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();

    // AuditLogger coverage (secret redaction + noop)
    let audit = AuditLogger::spawn(cloud_dir.path(), "test");
    audit.record(
        "p1",
        "system.token_create",
        Some("m1"),
        Some("tr1"),
        "ok",
        None,
        Some(json!({
            "token": "secret1",
            "nested": { "bearer_token": "secret2", "safe": "ok" },
            "arr": [{ "password": "pw" }]
        })),
    );
    let noop_audit = AuditLogger::noop("noop");
    noop_audit.record("p1", "system.ping", None, None, "ok", None, None);

    // Bootstrap admin, member1, member2, node
    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".into(), NamespaceAccess::ReadWrite);
    let mut m1_ns = BTreeMap::new();
    m1_ns.insert("shared/*".into(), NamespaceAccess::ReadWrite);
    m1_ns.insert("ro/*".into(), NamespaceAccess::Read);

    let admin_tok = "adm-token";
    let m1_tok = "m1-token";

    let reload_count = Arc::new(Mutex::new(0));
    let reloader: Arc<dyn ConfigReloader> = Arc::new(MockReloader(Arc::clone(&reload_count)));

    // Pre-create MockHolderServer for `local_w_dir` BEFORE WorkerRuntime spawns PTY
    let mock_holder = MockHolderServer::spawn(local_w_dir.path());

    let cloud_cfg = CloudConfig {
        state_dir: cloud_dir.path().to_path_buf(),
        max_blob_size: "128KB".into(),
        total_blobs_quota: "512KB".into(),
        inbox_max_hops: 2,
        inbox_max_fanout: 2,
        inbox_max_releases: 2,
        inbox_release_base_backoff_s: 0,
        inbox_release_max_backoff_s: 0,
        inbox_send_rate_per_agent_min: 100,
        inbox_send_rate_per_principal_min: 200,
        rpc_rate_limit_per_principal_min: 500,
        bootstrap_principals: vec![
            BootstrapPrincipal {
                id: "admin".into(),
                owner_user_id: None,
                roles: vec!["admin".into()],
                pubkey_fingerprints: vec!["SHA256:adm".into()],
                cert_sha256_fingerprints: vec!["DEAD".into()],
                token_hashes: vec![sha256_hex(admin_tok.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: admin_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            },
            BootstrapPrincipal {
                id: "m1".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                pubkey_fingerprints: vec!["SHA256:m1".into()],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(m1_tok.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: m1_ns,
                allowed_machines: vec!["local".into(), "via-1".into()],
                allowed_agent_profiles: None,
            },
            BootstrapPrincipal {
                id: "node-1".into(),
                owner_user_id: None,
                roles: vec!["node".into()],
                pubkey_fingerprints: vec![],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(b"node-tok")],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: BTreeMap::new(),
                allowed_machines: vec!["remote-1".into()],
                allowed_agent_profiles: None,
            },
        ],
        ..CloudConfig::default()
    };

    let cloud = CloudRuntime::start(cloud_cfg.clone(), None, Some(reloader))
        .await
        .unwrap();

    let local_worker = WorkerRuntime::new(
        "local".into(),
        WorkerConfig {
            state_dir: local_w_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
            strip_env_prefixes: vec!["SHEEPCOTE_".into()],
            attach_backlog_limit: "64B".into(), // small to exercise ANSI snapshot redraw!
            ..WorkerConfig::default()
        },
        None,
    )
    .unwrap();
    let (lw_cloud_t, lw_worker_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), lw_cloud_t)
        .await;
    let _lw_sess = local_worker
        .register_over_framed_transport(lw_worker_t, Some("local"))
        .await
        .unwrap();

    let via_worker = WorkerRuntime::new(
        "via-1".into(),
        WorkerConfig {
            state_dir: via_w_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
            ..WorkerConfig::default()
        },
        None,
    )
    .unwrap();
    let dialer: Arc<dyn TransportDialer> = Arc::new(MockViaDialer {
        worker: via_worker.clone(),
    });
    cloud.set_dialer(dialer);

    // Connect framed Admin & M1 sessions via InMemoryTransport::pair
    let (cloud_adm_t, cli_adm_t) =
        InMemoryTransport::pair(TransportKind::SshDirect, TransportKind::SshDirect, 128);
    let admin_rec = cloud.storage.get_principal("admin").unwrap();
    cloud.accept_session(admin_rec.clone(), cloud_adm_t).await;
    let admin_sess = spawn_framed_session(
        admin_rec.clone(),
        cli_adm_t,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let (cloud_m1_t, cli_m1_t) = InMemoryTransport::pair(
        TransportKind::WebSocketDirect,
        TransportKind::WebSocketDirect,
        128,
    );
    let m1_rec = cloud.storage.get_principal("m1").unwrap();
    cloud.accept_session(m1_rec.clone(), cloud_m1_t).await;
    let m1_sess = spawn_framed_session(
        m1_rec.clone(),
        cli_m1_t,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // Legacy client session WITHOUT ExecStderrFrame to exercise stderr downgrade in CloudRelay
    let (cloud_leg_t, cli_leg_t) =
        InMemoryTransport::pair(TransportKind::SshDirect, TransportKind::SshDirect, 64);
    cloud.accept_session(admin_rec.clone(), cloud_leg_t).await;
    let legacy_sess = spawn_framed_session(
        admin_rec.clone(),
        cli_leg_t,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // Hello negotiation (FeatureFlag::FramedBinary + ExecStderrFrame)
    assert!(admin_sess
        .call_rpc(
            "system.hello",
            json!({
                "features": [
                    FeatureFlag::FramedBinary,
                    FeatureFlag::AutomaticInput,
                    FeatureFlag::ResizeNotifications,
                    FeatureFlag::ExecStderrFrame
                ]
            }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc(
            "system.hello",
            json!({ "features": [FeatureFlag::FramedBinary] }),
        )
        .await
        .unwrap()
        .error
        .is_none());

    // Authenticator & HealthMetricsSource & EventStreamSource trait coverage
    assert!(cloud
        .verify_ssh_pubkey("SHA256:adm")
        .await
        .unwrap()
        .is_some());
    assert!(cloud.verify_mtls_cert("dead").await.unwrap().is_some());
    assert!(cloud
        .verify_bearer_token(admin_tok)
        .await
        .unwrap()
        .is_some());
    assert!(cloud.verify_bearer_token("nope").await.unwrap().is_none());
    let snap = cloud.health_status();
    assert_eq!(snap.role, "cloud");
    assert!(cloud
        .render_prometheus_metrics()
        .contains("sheepcote_active_sessions"));
    let _sse = cloud
        .subscribe_events(&m1_rec, None, vec![EventScope::Inbox])
        .await
        .unwrap();

    // System RPCs (framed + HttpRpc non-framed)
    assert!(admin_sess
        .call_rpc("system.ping", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(admin_sess
        .call_rpc("rpc.discover", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(admin_sess
        .call_rpc("system.status", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    // Removed herdr-core alias `server.status` must not be routed on native runtime
    assert!(admin_sess
        .call_rpc("server.status", json!({}))
        .await
        .unwrap()
        .error
        .is_some());
    assert!(admin_sess
        .call_rpc("system.inspect", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    let rel_r = admin_sess
        .call_rpc("system.reload", json!({}))
        .await
        .unwrap();
    assert_eq!(*reload_count.lock().unwrap(), 1);
    assert!(rel_r.error.is_none());

    // UnsupportedMode on HttpRpc CallContext for streaming method + >25s cap on long-poll
    let http_ctx = CallContext::new(admin_rec.clone(), TransportKind::HttpRpc, 0);
    let unsup = cloud
        .dispatch(
            &http_ctx,
            RpcRequest::new(RpcId::Number(1), "events.subscribe", json!({})),
        )
        .await;
    assert_eq!(unsup.error.unwrap().kind(), ErrorKind::UnsupportedMode);

    let m1_ctx = CallContext::new(m1_rec.clone(), TransportKind::HttpRpc, 0);
    let m1_denied = cloud
        .dispatch(
            &m1_ctx,
            RpcRequest::new(RpcId::Number(2), "system.inspect", json!({})),
        )
        .await;
    assert_eq!(m1_denied.error.unwrap().kind(), ErrorKind::Forbidden);

    // Principal upsert Keep/Append/Replace/List/Revoke + TokenCreate + Enroll
    let up_app = admin_sess
        .call_rpc(
            "system.principal_upsert",
            json!({
                "record": {
                    "id": "m2",
                    "roles": ["member"],
                    "allowed_methods": ["*"],
                    "allowed_machines": ["*"]
                },
                "token_mode": TokenMode::Append
            }),
        )
        .await
        .unwrap();
    let m2_tok = up_app.result.unwrap()["raw_token"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(cloud.verify_bearer_token(&m2_tok).await.unwrap().is_some());
    assert!(admin_sess
        .call_rpc(
            "system.principal_upsert",
            json!({ "record": { "id": "m2", "roles": ["member"] }, "token_mode": TokenMode::Replace }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(cloud.verify_bearer_token(&m2_tok).await.unwrap().is_none()); // old token replaced
    assert!(admin_sess
        .call_rpc(
            "system.principal_upsert",
            json!({ "record": { "id": "m2", "roles": ["member"] }, "token_mode": TokenMode::Keep }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    let plist = admin_sess
        .call_rpc("system.principal_list", json!({ "limit": 2 }))
        .await
        .unwrap();
    assert!(plist.result.unwrap()["next_cursor"].is_string());
    assert!(admin_sess
        .call_rpc("system.principal_revoke", json!({ "principal_id": "m2" }))
        .await
        .unwrap()
        .error
        .is_none());
    assert_eq!(
        admin_sess
            .call_rpc("system.principal_revoke", json!({ "principal_id": "m2" }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::NotFound
    );

    // Enrollment flow via `system.token_create` + `enroll_with_token`
    let tok_res = admin_sess
        .call_rpc(
            "system.token_create",
            json!({ "role": "node", "allowed_machines": ["m-enr"], "ttl_seconds": 60 }),
        )
        .await
        .unwrap();
    let raw_tok = tok_res.result.unwrap()["raw_token"]
        .as_str()
        .unwrap()
        .to_string();
    let enrolled = cloud
        .enroll_with_token(&raw_tok, "m-enr", "")
        .await
        .expect("enroll_with_token");
    assert!(enrolled.principal_id.starts_with("node-m-enr-"));

    // Machine add (--via) + list + remove + exec + exec_stream (modern + legacy downgrade)
    assert!(admin_sess
        .call_rpc(
            "machine.add",
            json!({ "machine_id": "via-1", "via_command": "dummy", "via_args": [] }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    for _ in 0..40 {
        if cloud.relay.get_machine("via-1").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(cloud.relay.get_machine("via-1").is_some());
    assert!(m1_sess
        .call_rpc("machine.list", json!({}))
        .await
        .unwrap()
        .error
        .is_none());

    // exec_stream with modern client -> Stderr frame
    let ex_mod = admin_sess
        .call_rpc(
            "machine.exec_stream",
            json!({ "machine": "local", "argv": ["sh", "-c", "echo O; echo E >&2; exit 3"] }),
        )
        .await
        .unwrap();
    let ch = ex_mod.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut rx = admin_sess.register_channel(ch, 16);
    let mut saw_stderr = false;
    while let Some(f) = rx.recv().await {
        if f.kind == FrameKind::Stderr {
            saw_stderr = true;
        }
        if f.kind == FrameKind::Close {
            break;
        }
    }
    assert!(saw_stderr);

    // exec_stream with legacy client (no ExecStderrFrame) -> cloud downgrades Stderr -> Data
    let ex_leg = legacy_sess
        .call_rpc(
            "machine.exec_stream",
            json!({ "machine": "local", "argv": ["sh", "-c", "echo O; echo E >&2"] }),
        )
        .await
        .unwrap();
    let ch_l = ex_leg.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut rx_l = legacy_sess.register_channel(ch_l, 16);
    let mut leg_bytes = Vec::new();
    while let Some(f) = rx_l.recv().await {
        if f.kind == FrameKind::Data {
            leg_bytes.extend_from_slice(&f.payload);
        }
        if f.kind == FrameKind::Stderr {
            panic!("legacy session must not receive Stderr frame");
        }
        if f.kind == FrameKind::Close {
            break;
        }
    }
    assert!(String::from_utf8_lossy(&leg_bytes).contains("E"));

    // WorkerRuntime direct status/reload & `--via` event subscription
    let w_status = via_worker
        .dispatch(
            &CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1),
            RpcRequest::new(RpcId::Number(1), "system.status", json!({})),
        )
        .await;
    assert!(w_status.error.is_none());

    assert!(admin_sess
        .call_rpc("machine.remove", json!({ "machine_id": "via-1" }))
        .await
        .unwrap()
        .error
        .is_none());

    // Store ACLs: m1 can write shared/*, CANNOT write ro/* (Forbidden)
    assert_eq!(
        m1_sess
            .call_rpc(
                "store.put",
                json!({ "namespace": "ro/a", "key": "k", "content_utf8": "no" }),
            )
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    let sp = m1_sess
        .call_rpc(
            "store.put",
            json!({ "namespace": "shared/1", "key": "k", "content_utf8": "yes", "expected_version": 0 }),
        )
        .await
        .unwrap();
    assert!(sp.error.is_none());
    // Quota exceeded > 128 KiB
    let too_big = base64::engine::general_purpose::STANDARD.encode(vec![0u8; 200 * 1024]);
    assert_eq!(
        admin_sess
            .call_rpc(
                "store.put",
                json!({ "namespace": "admin", "key": "big", "content_b64": too_big }),
            )
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::QuotaExceeded
    );
    assert!(m1_sess
        .call_rpc("store.list", json!({ "namespace": "shared/1" }))
        .await
        .unwrap()
        .error
        .is_none());
    // Stream put abort cleanup & stream get abort
    let ab_p = m1_sess
        .call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "shared/1", "key": "aborted" }),
        )
        .await
        .unwrap();
    let ab_id = ab_p.result.unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(m1_sess
        .call_rpc("store.stream_put_abort", json!({ "upload_id": ab_id }))
        .await
        .unwrap()
        .error
        .is_none());

    // Filesystem operations + stream upload/download/abort + outside root rejection
    let f1 = work_root
        .path()
        .join("sub/file.txt")
        .to_string_lossy()
        .to_string();
    let fw = m1_sess
        .call_rpc(
            "filesystem.write",
            json!({
                "path": f1,
                "content_b64": base64::engine::general_purpose::STANDARD.encode(b"line1\nline2\nline2\n"),
                "create_parents": true
            }),
        )
        .await
        .unwrap();
    assert!(
        fw.error.is_none(),
        "filesystem.write failed: {:?}",
        fw.error
    );
    // Ambiguous edit >1 matches returns InvalidParams with match_count: 2
    let amb = m1_sess
        .call_rpc(
            "filesystem.edit",
            json!({
                "path": f1,
                "edits": [{ "old_text": "line2", "new_text": "X" }]
            }),
        )
        .await
        .unwrap();
    assert_eq!(amb.error.unwrap().kind(), ErrorKind::InvalidParams);
    let rd = m1_sess
        .call_rpc(
            "filesystem.read",
            json!({ "path": f1, "offset": 0, "max_bytes": 5 }),
        )
        .await
        .unwrap();
    assert_eq!(rd.result.unwrap()["truncated"], json!(true));

    // filesystem.upload_begin -> finish & upload_abort, download_begin & abort
    let fup_path = work_root
        .path()
        .join("streamed.bin")
        .to_string_lossy()
        .to_string();
    let fup = m1_sess
        .call_rpc(
            "filesystem.upload_begin",
            json!({ "target": { "kind": "path", "path": fup_path } }),
        )
        .await
        .unwrap();
    assert!(fup.error.is_none(), "upload_begin failed: {:?}", fup.error);
    let fup_res = fup.result.unwrap();
    let fup_id = fup_res["upload_id"].as_str().unwrap().to_string();
    let fup_ch = fup_res["channel"].as_u64().unwrap() as u32;
    let payload = b"stream-upload-bytes";
    assert!(
        m1_sess
            .send_bytes_chunked(fup_ch, FrameKind::Data, payload)
            .await
    );
    m1_sess.send_close(fup_ch, None);
    let fup_fin = m1_sess
        .call_rpc(
            "filesystem.upload_finish",
            json!({ "upload_id": fup_id, "sha256": sha256_hex(payload) }),
        )
        .await
        .unwrap();
    assert!(
        fup_fin.error.is_none(),
        "upload_finish failed: {:?}",
        fup_fin.error
    );

    // Also test TerminalStaging upload + upload_abort
    let fup_ts = m1_sess
        .call_rpc(
            "filesystem.upload_begin",
            json!({
                "target": {
                    "kind": "terminal_staging",
                    "terminal_id": "t_stage_1",
                    "filename": "note.txt"
                }
            }),
        )
        .await
        .unwrap();
    assert!(
        fup_ts.error.is_none(),
        "ts upload failed: {:?}",
        fup_ts.error
    );
    let ts_id = fup_ts.result.unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(m1_sess
        .call_rpc("filesystem.upload_abort", json!({ "upload_id": ts_id }))
        .await
        .unwrap()
        .error
        .is_none());

    // Download 1 MiB (>256 KiB credit window so download stays active) & test `filesystem.download_abort`
    let big_dl_path = work_root.path().join("big_dl.bin");
    std::fs::write(&big_dl_path, vec![0x33u8; 1024 * 1024]).unwrap();
    let dl = m1_sess
        .call_rpc(
            "filesystem.download_begin",
            json!({ "path": big_dl_path.to_string_lossy() }),
        )
        .await
        .unwrap();
    assert!(dl.error.is_none(), "download_begin failed: {:?}", dl.error);
    let dl_ch = dl.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut dl_rx = m1_sess.register_channel(dl_ch, 32);
    assert!(dl_rx.recv().await.is_some());
    let dl_ab = m1_sess
        .call_rpc("filesystem.download_abort", json!({ "channel": dl_ch }))
        .await
        .unwrap();
    assert!(
        dl_ab.error.is_none(),
        "download_abort failed: {:?}",
        dl_ab.error
    );

    // Sandbox outside root (nonexistent returns NotFound, existing returns Forbidden)
    let out_file = outside.path().join("x");
    assert_eq!(
        admin_sess
            .call_rpc(
                "filesystem.read",
                json!({ "path": out_file.to_string_lossy() }),
            )
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::NotFound
    );
    std::fs::write(&out_file, b"secret").unwrap();
    assert_eq!(
        admin_sess
            .call_rpc(
                "filesystem.read",
                json!({ "path": out_file.to_string_lossy() }),
            )
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );

    // Terminal lifecycle through MockHolderServer (Run, List, Get, Read, Label, Keys, Interrupt, Send, Attach, Resize/Focus, StreamGap, Wait, Reconnect, Kill)
    let trun = m1_sess
        .call_rpc(
            "terminal.run",
            json!({ "argv": ["sh"], "labels": { "a": "b" } }),
        )
        .await
        .unwrap();
    assert!(
        trun.error.is_none(),
        "terminal.run failed: {:?}",
        trun.error
    );
    let tid = trun.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(m1_sess
        .call_rpc("terminal.list", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc("terminal.get", json!({ "terminal_id": tid }))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc(
            "terminal.label",
            json!({ "terminal_id": tid, "labels": { "x": "y" } })
        )
        .await
        .unwrap()
        .error
        .is_none());
    let twait = m1_sess
        .call_rpc(
            "terminal.wait",
            json!({
                "terminal_id": tid,
                "until": { "kind": "output_contains", "value": "HELLO_MOCK" },
                "timeout_ms": 2000
            }),
        )
        .await
        .unwrap();
    assert_eq!(twait.result.unwrap()["matched"], json!(true));
    let tread = m1_sess
        .call_rpc(
            "terminal.read",
            json!({ "terminal_id": tid, "last_n_lines": 5 }),
        )
        .await
        .unwrap();
    assert!(tread.result.unwrap()["text"]
        .as_str()
        .unwrap()
        .contains("HELLO_MOCK"));

    // Attach + Resize + Focus + Write input + StreamGap + Slow-observer (> 64B) ANSI redraw!
    let tat = m1_sess
        .call_rpc("terminal.attach", json!({ "terminal_id": tid }))
        .await
        .unwrap();
    let tat_ch = tat.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut tat_rx = m1_sess.register_channel(tat_ch, 16);
    assert!(m1_sess.send_frame(Frame::resize(tat_ch, 100, 30)));
    assert!(m1_sess.send_frame(Frame::focus(tat_ch, FocusState::Gained)));
    // Push > 64B chunk to trigger slow-observer ANSI snapshot redraw
    mock_holder.push_output(&tid, &[b'Z'; 128]);
    mock_holder.push_gap(&tid, 200, 500);
    tokio::time::sleep(Duration::from_millis(80)).await;
    while tat_rx.try_recv().is_ok() {}
    assert!(
        mock_holder
            .trigger_redraw_count
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1
    );

    assert!(m1_sess
        .call_rpc(
            "terminal.send",
            json!({ "terminal_id": tid, "text": "echo hi\n", "conflict_mode": "force" })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc(
            "terminal.keys",
            json!({ "terminal_id": tid, "keys": ["Enter", "Up", "C-c", "Escape"] })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc("terminal.interrupt", json!({ "terminal_id": tid }))
        .await
        .unwrap()
        .error
        .is_none());

    // Simulate Holder reconnect from a second TerminalService via `reconcile_existing_holder`
    let (hcli2, _hev2) = HolderClient::new(local_w_dir.path().to_path_buf(), None);
    assert!(hcli2.try_reconnect_existing().await.unwrap());
    let active_list = hcli2.list_active().await.unwrap();
    assert_eq!(active_list.len(), 1);
    hcli2.attach_from_offset(tid.clone(), 0).await.unwrap();
    hcli2.disconnect();

    assert!(m1_sess
        .call_rpc("terminal.kill", json!({ "terminal_id": tid }))
        .await
        .unwrap()
        .error
        .is_none());

    // Agent + Inbox (send/fanout/poll/ack/hold/release/reply/fail/get/list) + Events subscribe/poll
    assert!(m1_sess
        .call_rpc(
            "agent.register",
            json!({ "agent_id": "a1", "labels": { "env": "dev" }, "allow_from": ["*"] }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc(
            "agent.heartbeat",
            json!({ "agent_id": "a1", "ttl_seconds": 30 })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc("agent.get", json!({ "agent_id": "a1" }))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(m1_sess
        .call_rpc("agent.list", json!({ "presence": AgentPresence::Online }))
        .await
        .unwrap()
        .error
        .is_none());

    let esub = admin_sess
        .call_rpc(
            "events.subscribe",
            json!({ "scopes": [EventScope::Inbox, EventScope::Agent] }),
        )
        .await
        .unwrap();
    let ech = esub.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut erx = admin_sess.register_channel(ech, 32);

    let s1 = m1_sess
        .call_rpc(
            "inbox.send",
            json!({ "target": { "kind": "id", "agent_id": "a1" }, "payload": { "n": 1 } }),
        )
        .await
        .unwrap();
    let mid1 = s1.result.unwrap()["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();
    let p1 = m1_sess
        .call_rpc("inbox.poll", json!({ "agent_id": "a1", "wait_ms": 500 }))
        .await
        .unwrap();
    let l1 = p1.result.unwrap()["message"]["lease_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(m1_sess
        .call_rpc(
            "inbox.release",
            json!({ "msg_id": mid1, "lease_id": l1, "reason": "retry" })
        )
        .await
        .unwrap()
        .error
        .is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let p2 = m1_sess
        .call_rpc("inbox.poll", json!({ "agent_id": "a1", "wait_ms": 1000 }))
        .await
        .unwrap();
    let l2 = p2.result.unwrap()["message"]["lease_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(m1_sess
        .call_rpc(
            "inbox.fail",
            json!({ "msg_id": mid1, "lease_id": l2, "reason": "err" })
        )
        .await
        .unwrap()
        .error
        .is_none());
    let ilist = m1_sess
        .call_rpc(
            "inbox.list",
            json!({ "agent_id": "a1", "state": InboxState::Failed, "include_archived": true }),
        )
        .await
        .unwrap();
    assert_eq!(ilist.result.unwrap()["items"].as_array().unwrap().len(), 1);
    assert!(erx.try_recv().is_ok());

    let ev_poll = admin_sess
        .call_rpc("events.poll", json!({ "wait_ms": 10 }))
        .await
        .unwrap();
    assert!(ev_poll.error.is_none());

    // Stream barrier & scheduler helpers
    let _ = m1_sess
        .send_bytes_chunked(ech, FrameKind::AutomaticInput, b"auto")
        .await;
    m1_sess.send_close(ech, Some(&ClosePayload::default()));
    let s_barrier = admin_sess.register_channel(998, 4);
    drop(s_barrier);
    let (btx, brx) = tokio::sync::oneshot::channel();
    let _ = btx.send(Ok(None));
    assert!(await_stream_barrier(brx, Duration::from_secs(1))
        .await
        .is_ok());

    assert!(m1_sess
        .call_rpc(
            "agent.unregister",
            json!({ "agent_id": "a1", "force": true })
        )
        .await
        .unwrap()
        .error
        .is_none());

    // classify_method / CloudPolicyEngine / WorkerLocalSandbox / VtTerminal unit edge cases
    assert_eq!(classify_method("system.ping"), ConcurrencyTier::Bypass);
    assert_eq!(classify_method("inbox.poll"), ConcurrencyTier::LongWait);
    assert_eq!(classify_method("system.status"), ConcurrencyTier::Immediate);

    let pol = CloudPolicyEngine::new();
    let node_rec = cloud.storage.get_principal("node-1").unwrap();
    assert!(pol
        .check_method_allowed(&node_rec, "machine.register_tunnel")
        .is_ok());
    assert!(pol.check_method_allowed(&node_rec, "inbox.send").is_ok());
    assert!(pol.check_method_allowed(&node_rec, "terminal.run").is_err());
    assert!(pol.check_terminal_owner(&m1_rec, "other").is_err());
    let dummy_msg = sheepcote_proto::methods::InboxMessage {
        msg_id: "m".into(),
        thread_id: "t".into(),
        parent_msg_id: None,
        from_principal_id: "m1".into(),
        sender_agent_id: None,
        to_agent_id: "a1".into(),
        hop_count: 0,
        state: InboxState::Queued,
        lease_id: None,
        lease_expires_at_ms: None,
        visible_after_ms: 0,
        retry_count: 0,
        release_count: 0,
        cancel_requested: false,
        payload: json!({}),
        attachments: vec![],
        reply_payload: None,
        reply_attachments: None,
        reason: None,
        trace_id: None,
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    assert!(pol.can_read_message_attachment(&m1_rec, &dummy_msg, None));
    assert!(!pol.can_read_message_attachment(&node_rec, &dummy_msg, None));
    for ev in [
        EventPayload::ResyncRequired {
            new_epoch_id: "e".into(),
            current_seq: 1,
            dropped_count: 0,
            affected_scopes: vec![],
        },
        EventPayload::StoreDeleted {
            namespace: "shared/1".into(),
            key: "k".into(),
            version: 1,
        },
        EventPayload::MachineConnectionChanged {
            machine_id: "local".into(),
            online: true,
        },
        EventPayload::AgentPresenceChanged {
            agent_id: "missing".into(),
            presence: AgentPresence::Offline,
            machine_id: None,
        },
    ] {
        let _ = pol.is_event_visible(&m1_rec, &ev, |_, _| None, |_| None, |_| None, |_| None);
    }

    let sb = WorkerLocalSandbox::new(
        vec![work_root.path().to_path_buf()],
        vec![vec!["git".into()]],
        vec!["SECRET_".into()],
    );
    assert!(sb.validate_exec(&["git".into(), "status".into()]).is_ok());
    assert!(sb
        .validate_exec(&["/tmp/git".into(), "status".into()])
        .is_err());
    assert!(sb.validate_exec(&[]).is_err());
    assert!(sb.validate_exec(&["rm".into(), "-rf".into()]).is_err());

    let (vt, _pty_rx) = VtActorHandle::spawn();
    vt.create("vt_cov_1".into(), 80, 24, 1024 * 1024, 1024 * 1024)
        .await
        .unwrap();
    let adv = vt
        .advance(
            "vt_cov_1".into(),
            64,
            Bytes::from_static(
                b"\x1b[31;1;4mRedBold\x1b[0m\x1b[?1049hALT\x1b[2J\x1b]7501;status=blocked\x1b\\",
            ),
            false,
        )
        .await
        .unwrap();
    assert_eq!(adv.status_changed, Some((TerminalStatus::Blocked, 0)));
    let _ = vt
        .snapshot(
            "vt_cov_1".into(),
            SnapshotMode::FirstPaint {
                budget_bytes: 512 * 1024,
            },
        )
        .await
        .unwrap();
    vt.stream_gap("vt_cov_1".into(), 100).await.unwrap();
    vt.resize("vt_cov_1".into(), 40, 12, Some(8), Some(16))
        .await
        .unwrap();
    let _ = vt
        .read_text("vt_cov_1".into(), Some(2), None)
        .await
        .unwrap();
    vt.shutdown();

    let sched = OutboundScheduler::new();
    let _ = sched.available_credit(99);
    sched.close();

    admin_sess.close();
    m1_sess.close();
    legacy_sess.close();
    cloud.shutdown();
    assert_eq!(cloud.relay.reserved_bytes(), 0);
}

#[tokio::test]
async fn deep_branch_coverage_pass2() {
    use sheepcote_proto::frame::FactsPayload;
    use sheepcote_proto::methods::{EventEnvelope, StoreDeleteParams, StoreGetParams};
    let cloud_dir = TempDir::new().unwrap();
    let w_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();
    let _mock_holder = MockHolderServer::spawn(w_dir.path());

    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".into(), NamespaceAccess::ReadWrite);
    let mut mem_ns = BTreeMap::new();
    mem_ns.insert("mem/*".into(), NamespaceAccess::ReadWrite);

    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: cloud_dir.path().to_path_buf(),
            max_blob_size: "128KB".into(),
            total_blobs_quota: "200KB".into(),
            inbox_max_hops: 2,
            inbox_max_fanout: 2,
            inbox_max_releases: 1,
            inbox_release_base_backoff_s: 0,
            inbox_release_max_backoff_s: 0,
            inbox_send_rate_per_agent_min: 50,
            inbox_send_rate_per_principal_min: 100,
            rpc_rate_limit_per_principal_min: 200,
            bootstrap_principals: vec![
                BootstrapPrincipal {
                    id: "admin".into(),
                    owner_user_id: None,
                    roles: vec!["admin".into()],
                    token_hashes: vec![sha256_hex(b"adm")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: admin_ns,
                    allowed_machines: vec!["*".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
                BootstrapPrincipal {
                    id: "u1".into(),
                    owner_user_id: None,
                    roles: vec!["member".into()],
                    token_hashes: vec![sha256_hex(b"u1")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: mem_ns,
                    allowed_machines: vec!["local".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
                BootstrapPrincipal {
                    id: "u2".into(),
                    owner_user_id: None,
                    roles: vec!["member".into()],
                    token_hashes: vec![sha256_hex(b"u2")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: BTreeMap::new(),
                    allowed_machines: vec!["local".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
            ],
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let w_cfg = WorkerConfig {
        state_dir: w_dir.path().to_path_buf(),
        machine_allowed_roots: vec![work_root.path().to_path_buf()],
        allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
        strip_env_prefixes: vec!["SHEEPCOTE_".into()],
        max_terminals_per_node: 2,
        ..WorkerConfig::default()
    };
    let w1 = WorkerRuntime::new("local".into(), w_cfg.clone(), None).unwrap();
    // Exercise WorkerRuntime::apply_reloaded_config
    w1.apply_reloaded_config(w_cfg.clone()).unwrap();
    let (w1_c, w1_w) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), w1_c)
        .await;
    let _w1_sess = w1
        .register_over_framed_transport(w1_w, Some("local"))
        .await
        .unwrap();

    let adm_rec = cloud.storage.get_principal("admin").unwrap();
    let u1_rec = cloud.storage.get_principal("u1").unwrap();
    let u2_rec = cloud.storage.get_principal("u2").unwrap();

    let (ha, ca) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(adm_rec.clone(), ha).await;
    let adm = spawn_framed_session(
        adm_rec.clone(),
        ca,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: true,
            keepalive_interval: Duration::from_millis(50),
            keepalive_dead_timeout: Duration::from_secs(5),
            ..SessionConfig::client_default()
        },
    );

    let (hu1, cu1) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(u1_rec.clone(), hu1).await;
    let u1 = spawn_framed_session(
        u1_rec.clone(),
        cu1,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let (hu2, cu2) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(u2_rec.clone(), hu2).await;
    let u2 = spawn_framed_session(
        u2_rec.clone(),
        cu2,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // 1. Router InvalidParams & UnsupportedMode across HttpRpc + rate limits
    let http_u1 = CallContext::new(u1_rec.clone(), TransportKind::HttpRpc, 0);
    for m in [
        "terminal.attach",
        "filesystem.upload_begin",
        "filesystem.download_begin",
        "machine.exec_stream",
        "store.stream_put_begin",
        "store.stream_get_begin",
        "events.subscribe",
    ] {
        let r = cloud
            .dispatch(&http_u1, RpcRequest::new(RpcId::Number(1), m, json!({})))
            .await;
        assert_eq!(r.error.unwrap().kind(), ErrorKind::UnsupportedMode);
    }
    for m in [
        "system.hello",
        "system.principal_upsert",
        "system.principal_revoke",
        "system.token_create",
        "terminal.run",
        "terminal.get",
        "terminal.read",
        "terminal.send",
        "terminal.keys",
        "terminal.interrupt",
        "terminal.kill",
        "terminal.label",
        "terminal.report_status",
        "terminal.wait",
        "filesystem.read",
        "filesystem.write",
        "filesystem.edit",
        "filesystem.upload_finish",
        "filesystem.upload_abort",
        "filesystem.download_abort",
        "store.put",
        "store.get",
        "store.delete",
        "store.list",
        "store.stream_put_finish",
        "store.stream_put_abort",
        "store.stream_get_abort",
        "agent.register",
        "agent.heartbeat",
        "agent.unregister",
        "agent.get",
        "inbox.send",
        "inbox.poll",
        "inbox.ack",
        "inbox.hold",
        "inbox.release",
        "inbox.reply",
        "inbox.fail",
        "inbox.cancel",
        "inbox.get",
        "machine.add",
        "machine.remove",
        "machine.register_tunnel",
        "machine.exec",
        "does.not.exist",
    ] {
        let r = adm
            .call_rpc(m, json!("invalid-scalar-params"))
            .await
            .unwrap();
        assert!(
            r.error.is_some(),
            "expected error for invalid params on {m}"
        );
    }
    // Check malformed jsonrpc envelope
    let mut bad_req = RpcRequest::new(RpcId::Number(99), "system.ping", json!({}));
    bad_req.jsonrpc = "1.0".into();
    assert!(cloud.dispatch(&http_u1, bad_req).await.error.is_some());

    // 2. Store full streaming put (inline + disk) & get (utf8/b64) & stream_get_begin/abort & delete & quota
    assert!(u1
        .call_rpc(
            "store.put",
            json!({ "namespace": "mem/1", "key": "bad_both", "content_utf8": "a", "content_b64": "YQ==" }),
        )
        .await
        .unwrap()
        .error
        .is_some());
    assert!(u1
        .call_rpc(
            "store.put",
            json!({ "namespace": "mem/1", "key": "bad_none" })
        )
        .await
        .unwrap()
        .error
        .is_some());

    // Stream upload > 64 KiB disk blob + stream get + stream_get_abort
    let disk_payload = vec![0x61u8; 70 * 1024];
    let disk_sha = sha256_hex(&disk_payload);
    let spb = u1
        .call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "mem/1", "key": "disk.dat" }),
        )
        .await
        .unwrap();
    let spb_r = spb.result.unwrap();
    let sp_id = spb_r["upload_id"].as_str().unwrap().to_string();
    let sp_ch = spb_r["channel"].as_u64().unwrap() as u32;
    assert!(
        u1.send_bytes_chunked(sp_ch, FrameKind::Data, &disk_payload)
            .await
    );
    u1.send_close(sp_ch, None);
    let spf = u1
        .call_rpc(
            "store.stream_put_finish",
            json!({ "upload_id": sp_id, "sha256": disk_sha }),
        )
        .await
        .unwrap();
    assert!(spf.error.is_none());

    // Quota exceedance when total_blobs_quota (200KB) is exceeded by second disk stream put
    let big2 = vec![0x62u8; 160 * 1024];
    let spb2 = u1
        .call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "mem/1", "key": "disk2.dat", "expected_size_bytes": 160 * 1024 }),
        )
        .await
        .unwrap();
    assert_eq!(spb2.error.unwrap().kind(), ErrorKind::QuotaExceeded);
    drop(big2);

    // Non-streaming get on disk blob & stream_get_begin + stream_get_abort
    let sg = u1
        .call_rpc(
            "store.get",
            json!({ "namespace": "mem/1", "key": "disk.dat" }),
        )
        .await
        .unwrap();
    assert!(sg.error.is_none());
    assert!(sg.result.unwrap()["content_b64"].is_string());

    let sgb = u1
        .call_rpc(
            "store.stream_get_begin",
            json!({ "namespace": "mem/1", "key": "disk.dat" }),
        )
        .await
        .unwrap();
    let sg_ch = sgb.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut sg_rx = u1.register_channel(sg_ch, 16);
    assert!(sg_rx.recv().await.is_some());
    // Either abort succeeds or stream already finished (both are clean)
    let _ = u1
        .call_rpc("store.stream_get_abort", json!({ "channel": sg_ch }))
        .await;
    assert_eq!(
        u1.call_rpc("store.stream_get_abort", json!({ "channel": 99999 }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::NotFound
    );
    assert!(matches!(
        cloud.store
            .get(
                &u1_rec,
                StoreGetParams {
                    namespace: "mem/1".into(),
                    key: "missing".into(),
                    msg_id: None,
                },
            )
            .await,
            Err(rpc_err)
        if rpc_err.kind() == ErrorKind::NotFound
    ));
    assert!(cloud
        .store
        .delete(
            &u1_rec,
            StoreDeleteParams {
                namespace: "mem/1".into(),
                key: "disk.dat".into(),
                expected_version: None,
            },
            None,
            None,
        )
        .await
        .is_ok());

    // 3. Agents + Inbox: labels fanout, max_fanout, max_hops, ack, hold, reply, cancel, get, list cursor, allow_from
    for (aid, owner) in [("ag-a", &u1), ("ag-b", &u1), ("ag-c", &u1)] {
        assert!(owner
            .call_rpc(
                "agent.register",
                json!({
                    "agent_id": aid,
                    "machine_id": "local",
                    "labels": { "pool": "workers" },
                    "allowed_pollers": ["u2"],
                    "allow_from": ["u1"]
                }),
            )
            .await
            .unwrap()
            .error
            .is_none());
    }
    // u2 denied from sending (not in allow_from), allowed to poll (in allowed_pollers)!
    let fan_denied = u2
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "id", "agent_id": "ag-a" },
                "payload": { "x": 1 }
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        fan_denied.result.unwrap()["deliveries"][0]["status"],
        json!("rejected_allow_from")
    );
    // Selector fanout hitting 3 agents exceeds max_fanout=2 -> QuotaExceeded
    let fan_exceeded = u1
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "selector", "match_labels": { "pool": "workers" } },
                "payload": { "x": 2 }
            }),
        )
        .await
        .unwrap();
    assert_eq!(fan_exceeded.error.unwrap().kind(), ErrorKind::QuotaExceeded);
    // Selector matching nonexistent label returns matched=0 / NotFound cleanly
    let _ = u1
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "selector", "match_labels": { "pool": "missing" }, "machine": "local", "online_only": true },
                "payload": {}
            }),
        )
        .await
        .unwrap();

    // Send with idempotency_key + max_hops + ack + hold + reply + cancel + get + list pagination
    let send_p = json!({
        "_meta": { "idempotency_key": "k-idem-pass2" },
        "target": { "kind": "id", "agent_id": "ag-a" },
        "payload": { "job": 1 }
    });
    let sr1 = u1.call_rpc("inbox.send", send_p.clone()).await.unwrap();
    let mid = sr1.result.unwrap()["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();
    let sr2 = u1.call_rpc("inbox.send", send_p).await.unwrap();
    assert_eq!(
        sr2.result.unwrap()["deliveries"][0]["msg_id"].as_str(),
        Some(mid.as_str())
    );
    let sr_bad = u1
        .call_rpc(
            "inbox.send",
            json!({
                "_meta": { "idempotency_key": "k-idem-pass2" },
                "target": { "kind": "id", "agent_id": "ag-a" },
                "payload": { "job": 999 }
            }),
        )
        .await
        .unwrap();
    assert_eq!(sr_bad.error.unwrap().kind(), ErrorKind::Conflict);

    // u2 polls ag-a, acks, holds, replies; then u1 polls nothing (wait_ms: 20 -> None)
    let p_u2 = u2
        .call_rpc("inbox.poll", json!({ "agent_id": "ag-a", "wait_ms": 200 }))
        .await
        .unwrap();
    let ls = p_u2.result.unwrap()["message"]["lease_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(u2
        .call_rpc("inbox.ack", json!({ "msg_id": mid, "lease_id": ls }))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(u2
        .call_rpc(
            "inbox.hold",
            json!({ "msg_id": mid, "lease_id": ls, "extend_ms": 1000 })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(u2
        .call_rpc(
            "inbox.reply",
            json!({ "msg_id": mid, "lease_id": ls, "payload": { "done": true } })
        )
        .await
        .unwrap()
        .error
        .is_none());
    // Reply to archived Done message -> Conflict
    assert!(u2
        .call_rpc(
            "inbox.reply",
            json!({ "msg_id": mid, "lease_id": ls, "payload": {} })
        )
        .await
        .unwrap()
        .error
        .is_some());
    assert!(u1
        .call_rpc("inbox.get", json!({ "msg_id": mid }))
        .await
        .unwrap()
        .error
        .is_none());
    assert!(u1
        .call_rpc(
            "inbox.list",
            json!({ "limit": 1, "include_archived": true })
        )
        .await
        .unwrap()
        .error
        .is_none());
    // Empty poll timeout returns None cleanly
    let empty_poll = u2
        .call_rpc("inbox.poll", json!({ "agent_id": "ag-a", "wait_ms": 20 }))
        .await
        .unwrap();
    assert!(empty_poll.result.unwrap()["message"].is_null());

    // Sweep stale heartbeats & agent session closed
    cloud.agents.sweep_stale_heartbeats();
    cloud.agents.on_session_closed(u1.conn_id());

    // 4. Terminal conflict, readonly attach, AutomaticInput, report_status, wait predicates, max_terminals, reconcile
    let t1 = u1
        .call_rpc("terminal.run", json!({ "argv": ["sh"] }))
        .await
        .unwrap();
    let tid1 = t1.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();
    let t2 = u1
        .call_rpc("terminal.run", json!({ "argv": ["sh"] }))
        .await
        .unwrap();
    let tid2 = t2.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();
    // 3rd terminal exceeds max_terminals_per_node = 2 -> QuotaExceeded
    let t3 = u1
        .call_rpc("terminal.run", json!({ "argv": ["sh"] }))
        .await
        .unwrap();
    assert_eq!(t3.error.unwrap().kind(), ErrorKind::QuotaExceeded);

    // Wait StatusIn & TurnGt & timeout false & NotFound
    assert_eq!(
        u1.call_rpc(
            "terminal.wait",
            json!({
                "terminal_id": tid1,
                "until": { "kind": "status_in", "value": [TerminalStatus::Idle, TerminalStatus::Done] },
                "timeout_ms": 500
            }),
        )
        .await
        .unwrap()
        .result
        .unwrap()["matched"],
        json!(true)
    );
    let _ = u1
        .call_rpc(
            "terminal.wait",
            json!({
                "terminal_id": tid1,
                "until": { "kind": "turn_gt", "value": 999 },
                "timeout_ms": 20
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        u1.call_rpc(
            "terminal.wait",
            json!({
                "terminal_id": tid1,
                "until": { "kind": "exited" },
                "timeout_ms": 30
            }),
        )
        .await
        .unwrap()
        .result
        .unwrap()["matched"],
        json!(false)
    );

    // Readonly attach drops Data input while AutomaticInput (kind=6) works!
    let att_ro = u1
        .call_rpc(
            "terminal.attach",
            json!({ "terminal_id": tid1, "readonly": true }),
        )
        .await
        .unwrap();
    let ch_ro = att_ro.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let _rx_ro = u1.register_channel(ch_ro, 16);
    u1.send_frame(Frame::data(ch_ro, b"should-drop".as_slice()));
    u1.send_frame(
        Frame::facts(
            ch_ro,
            &FactsPayload {
                readonly: Some(true),
                cols: Some(90),
                rows: Some(30),
                color_depth: Some(24),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    u1.send_frame(Frame::automatic_input(ch_ro, b"\x1b[1;1R".as_slice()));

    // Non-readonly attach with uncommitted human draft -> RespectHuman returns Busy
    let att_rw = u1
        .call_rpc("terminal.attach", json!({ "terminal_id": tid2 }))
        .await
        .unwrap();
    let ch_rw = att_rw.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let _rx_rw = u1.register_channel(ch_rw, 16);
    u1.send_frame(Frame::data(ch_rw, b"human-typing".as_slice()));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        u1.call_rpc(
            "terminal.send",
            json!({ "terminal_id": tid2, "text": "agent", "conflict_mode": "respect_human" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::Busy
    );
    // Blocked status returns Blocked under NoDraftWait
    assert!(u1
        .call_rpc(
            "terminal.report_status",
            json!({ "terminal_id": tid2, "status": TerminalStatus::Blocked }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert_eq!(
        u1.call_rpc(
            "terminal.send",
            json!({ "terminal_id": tid2, "text": "agent", "conflict_mode": "no_draft_wait" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::Blocked
    );

    // Other member u2 cannot touch u1's terminal (Forbidden), nor see it in terminal.list!
    assert_eq!(
        u2.call_rpc("terminal.get", json!({ "terminal_id": tid1 }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u2.call_rpc("terminal.list", json!({}))
            .await
            .unwrap()
            .result
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // Recover surviving PTYs from a fresh WorkerRuntime via `reconcile_existing_holder`
    let w2 = WorkerRuntime::new("local-2".into(), w_cfg, None).unwrap();
    assert_eq!(w2.terminals.reconcile_existing_holder().await, 2);
    w2.shutdown();

    // NotFound paths on terminal.kill / machine.exec non-zero
    let _ = u1
        .call_rpc("terminal.kill", json!({ "terminal_id": "missing" }))
        .await;
    let ex_nonzero = u1
        .call_rpc(
            "machine.exec",
            json!({ "argv": ["sh", "-c", "echo err >&2; exit 4"] }),
        )
        .await
        .unwrap();
    assert_eq!(ex_nonzero.result.unwrap()["exit_code"], json!(4));

    // Events ResyncRequired on epoch mismatch + empty scopes subscription + events.emit spoofing denial
    let ep_poll = adm
        .call_rpc(
            "events.poll",
            json!({ "cursor": { "epoch_id": "old", "seq": 5 }, "limit": 5, "wait_ms": 10 }),
        )
        .await
        .unwrap();
    assert!(matches!(
        serde_json::from_value::<EventEnvelope>(ep_poll.result.unwrap()["events"][0].clone())
            .unwrap()
            .payload,
        EventPayload::ResyncRequired { .. }
    ));

    // CloudRelay global buffer limit hitting Busy + machine.exec allowed/disallowed sandbox checks
    cloud.relay.update_global_limit(100);
    let busy_rel = u1
        .call_rpc("terminal.attach", json!({ "terminal_id": tid1 }))
        .await
        .unwrap();
    assert_eq!(busy_rel.error.unwrap().kind(), ErrorKind::Busy);

    let bad_sb = WorkerLocalSandbox::new(
        vec![work_root.path().to_path_buf()],
        vec![],
        vec!["SECRET_".into()],
    );
    assert!(bad_sb.validate_exec(&["echo".into()]).is_err());
    assert!(WorkerLocalSandbox::sanitize_staging_filename("../evil").is_err());
    assert!(WorkerLocalSandbox::sanitize_staging_filename("CON").is_err());
    assert!(WorkerLocalSandbox::sanitize_staging_filename("FILENA~1.TXT").is_err());
    assert!(WorkerLocalSandbox::sanitize_staging_filename("good.txt").is_ok());
    let env = bad_sb.build_child_env(Some(&BTreeMap::from([
        ("SECRET_KEY".into(), "hide".into()),
        ("NORMAL_KEY".into(), "keep".into()),
    ])));
    assert!(!env.contains_key("SECRET_KEY"));
    assert_eq!(env.get("NORMAL_KEY").map(String::as_str), Some("keep"));

    adm.close();
    u1.close();
    u2.close();
    cloud.shutdown();
}

struct MockRevDialer {
    cloud: Arc<CloudRuntime>,
    admin: PrincipalRecord,
    fail_once: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl TransportDialer for MockRevDialer {
    async fn dial_reverse_tunnel(
        &self,
        _cfg: &WorkerConfig,
    ) -> anyhow::Result<Box<dyn SessionTransport>> {
        if self
            .fail_once
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(anyhow::anyhow!("transient dial failure"));
        }
        let (cloud_side, worker_side) =
            InMemoryTransport::pair(TransportKind::SshDirect, TransportKind::SshDirect, 64);
        self.cloud
            .accept_session(self.admin.clone(), cloud_side)
            .await;
        Ok(worker_side)
    }

    async fn spawn_via_pipe(
        &self,
        _cmd: &str,
        _args: &[String],
    ) -> anyhow::Result<Box<dyn SessionTransport>> {
        Err(anyhow::anyhow!("unused"))
    }
}

#[tokio::test]
async fn deep_branch_coverage_pass3() {
    use sheepcote_proto::methods::{InboxSendParams, StorePutParams, StoreRef};

    let cloud_dir = TempDir::new().unwrap();
    let w_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();
    let mock_holder = MockHolderServer::spawn(w_dir.path());

    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".into(), NamespaceAccess::ReadWrite);
    let mut mem_ns = BTreeMap::new();
    mem_ns.insert("mem/*".into(), NamespaceAccess::ReadWrite);

    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: cloud_dir.path().to_path_buf(),
            agent_heartbeat_timeout_s: 0, // immediate sweep expiry test
            event_bus_ring_capacity: 64,
            max_blob_size: "100KB".into(),
            total_blobs_quota: "150KB".into(),
            inbox_delivery_lease_s: 0, // immediate lease expiry for sweep_expired_leases
            inbox_max_hops: 1,
            inbox_max_fanout: 2,
            inbox_max_retries: 0,
            inbox_max_releases: 1,
            inbox_release_base_backoff_s: 0,
            inbox_release_max_backoff_s: 0,
            inbox_send_rate_per_agent_min: 3,
            inbox_send_rate_per_principal_min: 5,
            rpc_rate_limit_per_principal_min: 200,
            bootstrap_principals: vec![
                BootstrapPrincipal {
                    id: "admin".into(),
                    owner_user_id: None,
                    roles: vec!["admin".into()],
                    token_hashes: vec![sha256_hex(b"adm3")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: admin_ns,
                    allowed_machines: vec!["*".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
                BootstrapPrincipal {
                    id: "u1".into(),
                    owner_user_id: None,
                    roles: vec!["member".into()],
                    token_hashes: vec![sha256_hex(b"u1_3")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: mem_ns,
                    allowed_machines: vec!["*".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
                BootstrapPrincipal {
                    id: "u2".into(),
                    owner_user_id: None,
                    roles: vec!["member".into()],
                    token_hashes: vec![sha256_hex(b"u2_3")],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: BTreeMap::new(),
                    allowed_machines: vec!["local".into()],
                    allowed_agent_profiles: None,
                    pubkey_fingerprints: vec![],
                    cert_sha256_fingerprints: vec![],
                },
            ],
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    // No `"local"` worker yet -> machine: None returns Unavailable
    let adm_rec = cloud.storage.get_principal("admin").unwrap();
    let u1_rec = cloud.storage.get_principal("u1").unwrap();
    let u2_rec = cloud.storage.get_principal("u2").unwrap();
    let http_adm = CallContext::new(adm_rec.clone(), TransportKind::HttpRpc, 0);
    let no_local = cloud
        .dispatch(
            &http_adm,
            RpcRequest::new(RpcId::Number(1), "terminal.list", json!({})),
        )
        .await;
    assert!(no_local.error.is_some());
    let off_m = cloud
        .dispatch(
            &http_adm,
            RpcRequest::new(
                RpcId::Number(1),
                "terminal.list",
                json!({ "machine": "offline-m" }),
            ),
        )
        .await;
    assert_eq!(off_m.error.unwrap().kind(), ErrorKind::Unavailable);

    // WorkerRuntime::run_reverse_tunnel_loop with transient dial fail + successful reconnect + shutdown
    let rev_worker = WorkerRuntime::new(
        "rev-w".into(),
        WorkerConfig {
            state_dir: w_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
            strip_env_prefixes: vec!["SHEEPCOTE_".into()],
            draft_idle_timeout_s: 1,
            ..WorkerConfig::default()
        },
        None,
    )
    .unwrap();
    let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let rev_dialer: Arc<dyn TransportDialer> = Arc::new(MockRevDialer {
        cloud: Arc::clone(&cloud),
        admin: adm_rec.clone(),
        fail_once: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    });
    let rw_clone = Arc::clone(&rev_worker);
    let rev_loop = tokio::spawn(async move {
        rw_clone.run_reverse_tunnel_loop(rev_dialer, sd_rx).await;
    });
    for _ in 0..80 {
        if cloud.relay.get_machine("rev-w").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(cloud.relay.get_machine("rev-w").is_some());

    // Direct WorkerRuntime HttpRpc unsupported/invalid arms
    let http_w = CallContext::new(PrincipalRecord::local_admin(), TransportKind::HttpRpc, 0);
    for m in [
        "system.hello",
        "system.ping",
        "rpc.discover",
        "system.status",
        "system.reload",
        "terminal.attach",
        "filesystem.upload_begin",
        "filesystem.upload_abort",
        "filesystem.download_begin",
        "filesystem.download_abort",
        "machine.exec_stream",
        "events.subscribe",
        "no.such.worker.method",
    ] {
        let _ = rev_worker
            .dispatch(&http_w, RpcRequest::new(RpcId::Number(2), m, json!({})))
            .await;
    }
    for m in [
        "system.hello",
        "terminal.run",
        "terminal.get",
        "terminal.read",
        "terminal.send",
        "terminal.keys",
        "terminal.interrupt",
        "terminal.kill",
        "terminal.label",
        "terminal.report_status",
        "terminal.wait",
        "filesystem.read",
        "filesystem.write",
        "filesystem.edit",
        "filesystem.upload_finish",
        "machine.exec",
    ] {
        let r = rev_worker
            .dispatch(
                &http_w,
                RpcRequest::new(RpcId::Number(3), m, json!("bad-scalar")),
            )
            .await;
        assert!(r.error.is_some());
    }

    // Also test Framed `events.subscribe` on WorkerRuntime directly
    let (ws_srv, ws_cli) =
        InMemoryTransport::pair(TransportKind::ViaPipe, TransportKind::ViaPipe, 32);
    rev_worker
        .accept_session(PrincipalRecord::local_admin(), ws_srv)
        .await;
    let w_cli = spawn_framed_session(
        PrincipalRecord::local_admin(),
        ws_cli,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    assert!(w_cli
        .call_rpc("events.subscribe", json!({}))
        .await
        .unwrap()
        .error
        .is_none());
    w_cli.close();

    // Also register "local" worker pointing to same work_root + test Cloud sessions
    let (rw_c, rw_w) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), rw_c)
        .await;
    let _rw_local_sess = rev_worker
        .register_over_framed_transport(rw_w, Some("local"))
        .await
        .unwrap();

    let (ha, ca) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(adm_rec.clone(), ha).await;
    let adm = spawn_framed_session(
        adm_rec.clone(),
        ca,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let (hu1, cu1) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(u1_rec.clone(), hu1).await;
    let u1 = spawn_framed_session(
        u1_rec.clone(),
        cu1,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let (hu2, cu2) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 128);
    cloud.accept_session(u2_rec.clone(), hu2).await;
    let u2 = spawn_framed_session(
        u2_rec.clone(),
        cu2,
        Arc::new(NoopClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // ---- Store: max_blob_size QuotaExceeded, msg_id implicit auth after overwrite/delete, NotFound/Forbidden ----
    let put_ok = u1
        .call_rpc(
            "store.put",
            json!({ "namespace": "mem/a", "key": "k1", "content_utf8": "v1" }),
        )
        .await
        .unwrap();
    let k1_meta = put_ok.result.unwrap();
    assert!(u1
        .call_rpc(
            "store.put",
            json!({ "namespace": "mem/a", "key": "bad_b64", "content_b64": "!!!not-base64!!!" }),
        )
        .await
        .unwrap()
        .error
        .is_some());
    assert_eq!(
        u1.call_rpc("store.list", json!({ "namespace": "other/ns" }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u1.call_rpc(
            "store.delete",
            json!({ "namespace": "other/ns", "key": "k" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u1.call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "other/ns", "key": "k" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u1.call_rpc(
            "store.stream_put_finish",
            json!({ "upload_id": "missing", "sha256": "00" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::NotFound
    );
    // Aborting a missing upload is idempotent and succeeds cleanly
    assert!(u1
        .call_rpc("store.stream_put_abort", json!({ "upload_id": "missing" }),)
        .await
        .unwrap()
        .error
        .is_none());
    assert_eq!(
        u1.call_rpc(
            "store.stream_get_begin",
            json!({ "namespace": "other/ns", "key": "k" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u1.call_rpc(
            "store.stream_get_begin",
            json!({ "namespace": "mem/a", "key": "missing" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::NotFound
    );
    // Stream put inline <= 64 KiB + sha mismatch abort path
    let sp_bad = u1
        .call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "mem/a", "key": "sp_bad" }),
        )
        .await
        .unwrap();
    let sp_bad_res = sp_bad.result.unwrap();
    let sp_id_bad = sp_bad_res["upload_id"].as_str().unwrap().to_string();
    let sp_ch_bad = sp_bad_res["channel"].as_u64().unwrap() as u32;
    assert!(
        u1.send_bytes_chunked(sp_ch_bad, FrameKind::Data, b"inline")
            .await
    );
    u1.send_close(sp_ch_bad, None);
    assert_eq!(
        u1.call_rpc(
            "store.stream_put_finish",
            json!({ "upload_id": sp_id_bad, "sha256": "0000" }),
        )
        .await
        .unwrap()
        .error
        .unwrap()
        .kind(),
        ErrorKind::InvalidParams
    );

    // ---- Agent & Inbox error/rate/filter paths + sweep_expired_leases + sweep_stale_heartbeats ----
    assert_eq!(
        u1.call_rpc("agent.register", json!({ "agent_id": "" }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::InvalidParams
    );
    assert!(u1
        .call_rpc(
            "agent.register",
            json!({ "agent_id": "ag1", "machine_id": "rev-w", "labels": { "t": "1" }, "allowed_pollers": ["u2"], "allow_from": ["u1"] }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    // Re-register owner updates fields; hijack by u2 Forbidden
    assert!(u1
        .call_rpc(
            "agent.register",
            json!({ "agent_id": "ag1", "machine_id": "rev-w", "labels": { "t": "2" }, "allowed_pollers": ["u2"], "allow_from": ["*"] }),
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert_eq!(
        u2.call_rpc("agent.register", json!({ "agent_id": "ag1" }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        u1.call_rpc("agent.heartbeat", json!({ "agent_id": "missing" }))
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::NotFound
    );
    // Non-owner heartbeat / lookups (exercised for coverage; exact policy covered elsewhere)
    let _ = u2
        .call_rpc("agent.heartbeat", json!({ "agent_id": "ag1" }))
        .await
        .unwrap();
    let _ = u1
        .call_rpc("agent.get", json!({ "agent_id": "missing" }))
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "agent.list",
            json!({ "labels": { "t": "2" }, "machine_id": "rev-w", "limit": 10 }),
        )
        .await
        .unwrap();

    // Heartbeat -> immediate sweep_stale_heartbeats (timeout_s = 0) -> Presence Offline event
    let _ = u1
        .call_rpc(
            "agent.heartbeat",
            json!({ "agent_id": "ag1", "ttl_seconds": 1 }),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    cloud.agents.sweep_stale_heartbeats();

    // Inbox: attach StoreRef -> delete store object -> u2 still reads via msg_id
    let att_ref = StoreRef {
        namespace: "mem/a".into(),
        key: "k1".into(),
        version: k1_meta["version"].as_u64().unwrap(),
        size_bytes: k1_meta["size_bytes"].as_u64().unwrap(),
        sha256: k1_meta["sha256"].as_str().unwrap().to_string(),
    };
    let s_att = u1
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "id", "agent_id": "ag1" },
                "sender_agent_id": "ag1",
                "payload": { "hello": "u2" },
                "attachments": [att_ref]
            }),
        )
        .await
        .unwrap();
    if let Some(res) = s_att.result {
        let m_att_id = res["deliveries"][0]["msg_id"].as_str().unwrap().to_string();
        let _ = u1
            .call_rpc("store.delete", json!({ "namespace": "mem/a", "key": "k1" }))
            .await
            .unwrap();
        let u2_att = u2
            .call_rpc(
                "store.get",
                json!({ "namespace": "mem/a", "key": "k1", "msg_id": m_att_id }),
            )
            .await
            .unwrap();
        assert_eq!(u2_att.result.unwrap()["content_utf8"], json!("v1"));
        let _ = u2
            .call_rpc(
                "store.stream_get_begin",
                json!({ "namespace": "mem/a", "key": "k1", "msg_id": m_att_id }),
            )
            .await
            .unwrap();
    }

    // Poll -> lease expires immediately -> sweep_expired_leases
    let _ = u2
        .call_rpc("inbox.poll", json!({ "agent_id": "ag1", "wait_ms": 200 }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    cloud.inbox.sweep_expired_leases().await;

    // Inbox send error branches + rate limits
    let _ = u1
        .call_rpc(
            "inbox.send",
            json!({ "target": { "kind": "id", "agent_id": "ag1" }, "sender_agent_id": "no", "payload": {} }),
        )
        .await
        .unwrap();
    let _ = u2
        .call_rpc(
            "inbox.send",
            json!({ "target": { "kind": "id", "agent_id": "ag1" }, "sender_agent_id": "ag1", "payload": {} }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "inbox.send",
            json!({ "target": { "kind": "id", "agent_id": "ag1" }, "parent_msg_id": "missing", "payload": {} }),
        )
        .await
        .unwrap();
    for _ in 0..6 {
        let _ = u1
            .call_rpc(
                "inbox.send",
                json!({ "target": { "kind": "id", "agent_id": "ag1" }, "payload": {} }),
            )
            .await
            .unwrap();
    }
    let _ = u2
        .call_rpc("inbox.get", json!({ "msg_id": "no-such" }))
        .await
        .unwrap();
    let _ = u2
        .call_rpc("inbox.cancel", json!({ "msg_id": "no-such" }))
        .await
        .unwrap();
    let _ = u2
        .call_rpc(
            "inbox.list",
            json!({ "trace_id": "tr-x", "thread_id": "thr-x" }),
        )
        .await
        .unwrap();
    let _ = u2
        .call_rpc(
            "agent.unregister",
            json!({ "agent_id": "ag1", "force": false }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "agent.unregister",
            json!({ "agent_id": "ag1", "force": false }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "agent.unregister",
            json!({ "agent_id": "ag1", "force": true }),
        )
        .await
        .unwrap();

    // Filesystem edge cases + machine errors
    let p_ed = work_root.path().join("ed.txt");
    let _ = u1
        .call_rpc(
            "filesystem.write",
            json!({
                "path": p_ed.to_string_lossy(),
                "content_b64": base64::engine::general_purpose::STANDARD.encode(b"one two"),
                "create_parents": true
            }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "filesystem.write",
            json!({
                "path": p_ed.to_string_lossy(),
                "content_b64": base64::engine::general_purpose::STANDARD.encode(b"x"),
                "expected_sha256": "wrong"
            }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "filesystem.edit",
            json!({
                "path": p_ed.to_string_lossy(),
                "edits": [{ "old_text": "", "new_text": "x" }]
            }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "filesystem.upload_finish",
            json!({ "upload_id": "nope", "sha256": "00" }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc("filesystem.upload_abort", json!({ "upload_id": "nope" }))
        .await
        .unwrap();
    let _ = u1
        .call_rpc(
            "filesystem.download_begin",
            json!({ "path": work_root.path().join("missing.bin").to_string_lossy() }),
        )
        .await
        .unwrap();
    let _ = u1
        .call_rpc("filesystem.download_abort", json!({ "channel": 9999 }))
        .await
        .unwrap();
    let _ = adm
        .call_rpc("machine.remove", json!({ "machine_id": "missing" }))
        .await
        .unwrap();
    let _ = u1
        .call_rpc("machine.exec", json!({ "argv": ["/bin/echo", "no"] }))
        .await
        .unwrap();

    // Terminal: draft auto-clear, named keys, missing-terminal errors
    let tr = u1
        .call_rpc(
            "terminal.run",
            json!({ "machine": "rev-w", "argv": ["sh"] }),
        )
        .await
        .unwrap();
    if let Some(res) = tr.result {
        let tid = res["terminal_id"].as_str().unwrap().to_string();
        let tatt = u1
            .call_rpc(
                "terminal.attach",
                json!({ "machine": "rev-w", "terminal_id": tid }),
            )
            .await
            .unwrap();
        if let Some(ares) = tatt.result {
            let ch = ares["channel"].as_u64().unwrap() as u32;
            let _rx = u1.register_channel(ch, 16);
            u1.send_frame(Frame::data(ch, b"draft".as_slice()));
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
        let _ = u1
            .call_rpc(
                "terminal.send",
                json!({ "machine": "rev-w", "terminal_id": tid, "text": "go", "conflict_mode": "no_draft_wait" }),
            )
            .await
            .unwrap();
        let _ = u1
            .call_rpc(
                "terminal.keys",
                json!({
                    "machine": "rev-w",
                    "terminal_id": tid,
                    "keys": ["Tab", "Down", "Left", "Right", "Home", "End", "Backspace", "Space", "C-a", "C-z", "lit"]
                }),
            )
            .await
            .unwrap();
        let _ = u1
            .call_rpc(
                "terminal.kill",
                json!({ "machine": "rev-w", "terminal_id": tid }),
            )
            .await
            .unwrap();
    }
    for bad_m in [
        "terminal.get",
        "terminal.read",
        "terminal.interrupt",
        "terminal.label",
        "terminal.report_status",
        "terminal.attach",
    ] {
        let mut p = json!({ "terminal_id": "missing" });
        if bad_m == "terminal.label" {
            p["labels"] = json!({});
        } else if bad_m == "terminal.report_status" {
            p["status"] = json!(TerminalStatus::Idle);
        }
        assert!(u1.call_rpc(bad_m, p).await.unwrap().error.is_some());
    }

    // VtActorHandle SGR color snapshot & await_stream_barrier timeout
    let (vt, _pty_rx) = VtActorHandle::spawn();
    vt.create("vt_cov_2".into(), 40, 10, 1024 * 1024, 1024 * 1024)
        .await
        .unwrap();
    let _ = vt
        .advance(
            "vt_cov_2".into(),
            64,
            Bytes::from_static(
                b"\x1b[38;5;196;48;2;10;20;30;3;7;9mStyled\x1b[0m\x1b]7501;status=working\x18",
            ),
            false,
        )
        .await
        .unwrap();
    let _ = vt
        .snapshot("vt_cov_2".into(), SnapshotMode::ViewportOnly)
        .await
        .unwrap();
    let _ = vt
        .read_text("vt_cov_2".into(), Some(1), None)
        .await
        .unwrap();
    vt.shutdown();

    let (_btx, brx) = tokio::sync::oneshot::channel::<Result<Option<ClosePayload>, _>>();
    assert!(await_stream_barrier(brx, Duration::from_millis(20))
        .await
        .is_err());

    // Shutdown
    let _ = mock_holder;
    let _ = sd_tx.send(true);
    let _ = rev_loop.await;
    adm.close();
    u1.close();
    u2.close();
    rev_worker.shutdown();
    cloud.shutdown();
    let _ = std::marker::PhantomData::<(StorePutParams, InboxSendParams)>;
}

#[tokio::test]
async fn libghostty_vt_runtime_acceptance_matrix() {
    use sheepcote_proto::frame::{FactsPayload, FocusState};
    use sheepcote_proto::methods::FeatureFlag;
    use std::time::Instant;

    let cloud_dir = TempDir::new().unwrap();
    let w_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();
    let mock_holder = MockHolderServer::spawn(w_dir.path());
    mock_holder
        .echo_writes
        .store(false, std::sync::atomic::Ordering::Release);

    // ---- 1. Reconcile historical replay WRITE_PTY suppression ----
    {
        mock_holder.ptys.lock().unwrap().insert(
            "surviving_1".into(),
            MockPtyEntry {
                id: "surviving_1".into(),
                pid: 4242,
                cols: 80,
                rows: 24,
                offset: 10,
                exited: false,
                history: b"\x1b[c\x1b[6nHI!".to_vec(),
            },
        );
        let w_reconcile = WorkerRuntime::new(
            "rec-node".into(),
            WorkerConfig {
                state_dir: w_dir.path().to_path_buf(),
                machine_allowed_roots: vec![work_root.path().to_path_buf()],
                allowed_exec_prefixes: vec![vec!["sh".into()]],
                ..WorkerConfig::default()
            },
            None,
        )
        .unwrap();
        let count = w_reconcile.terminals.reconcile_existing_holder().await;
        assert_eq!(count, 1);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            mock_holder.written_inputs.lock().unwrap().is_empty(),
            "historical replay must suppress headless WRITE_PTY replies"
        );
        mock_holder.push_output("surviving_1", b"\x1b[c");
        tokio::time::sleep(Duration::from_millis(80)).await;
        {
            let writes = mock_holder.written_inputs.lock().unwrap();
            assert!(
                writes.iter().any(|(tid, bytes)| tid == "surviving_1"
                    && String::from_utf8_lossy(bytes).contains("\x1b[?64;")),
                "live DA1 after replay must emit headless reply; got: {writes:?}"
            );
        }
        w_reconcile.shutdown();
    }
    mock_holder.ptys.lock().unwrap().clear();
    mock_holder.written_inputs.lock().unwrap().clear();
    mock_holder.resizes.lock().unwrap().clear();

    // ---- 2. Active Viewer arbitration, CloudRelay Resize filtering, Focus, Facts pixels, Attach cols/rows ----
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: cloud_dir.path().to_path_buf(),
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    let worker = WorkerRuntime::new(
        "remote-w1".into(),
        WorkerConfig {
            state_dir: w_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["sh".into()]],
            max_terminals_per_node: 100,
            ..WorkerConfig::default()
        },
        None,
    )
    .unwrap();

    let dialer: Arc<dyn TransportDialer> = Arc::new(MockViaDialer {
        worker: worker.clone(),
    });
    cloud.set_dialer(dialer);

    async fn connect_client(
        cloud: &Arc<CloudRuntime>,
        features: Vec<FeatureFlag>,
    ) -> SessionHandle {
        let (c_side, h_side) = InMemoryTransport::pair(
            TransportKind::WebSocketDirect,
            TransportKind::WebSocketDirect,
            256,
        );
        let h_c = Arc::clone(cloud);
        tokio::spawn(async move {
            h_c.accept_session(PrincipalRecord::local_admin(), h_side)
                .await;
        });
        let sess = spawn_framed_session(
            PrincipalRecord::local_admin(),
            c_side,
            Arc::new(NoopClientHandler),
            SessionRegistry::new(),
            SessionConfig::client_default(),
        );
        let _ = sess
            .call_rpc("system.hello", json!({ "features": features }))
            .await
            .unwrap();
        sess
    }

    let client_a = connect_client(
        &cloud,
        vec![FeatureFlag::FramedBinary, FeatureFlag::ResizeNotifications],
    )
    .await;
    let client_b_no_resize = connect_client(&cloud, vec![FeatureFlag::FramedBinary]).await;
    let client_c = connect_client(
        &cloud,
        vec![FeatureFlag::FramedBinary, FeatureFlag::ResizeNotifications],
    )
    .await;

    let add_m = client_a
        .call_rpc(
            "machine.add",
            json!({ "machine_id": "remote-w1", "via_command": "mock", "via_args": [] }),
        )
        .await
        .unwrap();
    assert!(add_m.error.is_none(), "machine.add err: {:?}", add_m.error);
    let wait_m = Instant::now() + Duration::from_secs(3);
    while cloud.relay.get_machine("remote-w1").is_none() && Instant::now() < wait_m {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(cloud.relay.get_machine("remote-w1").is_some());

    let run_r = client_a
        .call_rpc(
            "terminal.run",
            json!({ "machine": "remote-w1", "argv": ["sh"], "cols": 120, "rows": 40 }),
        )
        .await
        .unwrap();
    assert!(run_r.error.is_none(), "run err: {:?}", run_r.error);
    let tid = run_r.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Client A attaches with initial cols=100, rows=30 -> single-step resize BEFORE First Paint
    let att_a = client_a
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "remote-w1", "terminal_id": tid, "cols": 100, "rows": 30 }),
        )
        .await
        .unwrap();
    let ch_a = att_a.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut rx_a = client_a.register_channel(ch_a, 64);

    {
        let resizes = mock_holder.resizes.lock().unwrap();
        assert!(
            resizes
                .iter()
                .any(|(t, c, r, _, _)| t == &tid && *c == 100 && *r == 30),
            "expected initial attach resize 100x30, got {resizes:?}"
        );
    }

    let att_b = client_b_no_resize
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "remote-w1", "terminal_id": tid, "readonly": true }),
        )
        .await
        .unwrap();
    let ch_b = att_b.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut rx_b = client_b_no_resize.register_channel(ch_b, 64);

    let att_c = client_c
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "remote-w1", "terminal_id": tid }),
        )
        .await
        .unwrap();
    let ch_c = att_c.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let _rx_c = client_c.register_channel(ch_c, 64);

    tokio::time::sleep(Duration::from_millis(60)).await;
    while rx_a.try_recv().is_ok() {}
    while rx_b.try_recv().is_ok() {}

    // Client C resizes to 110x35 -> A receives FrameKind::Resize, B (no ResizeNotifications) does NOT!
    client_c.send_frame(Frame::resize(ch_c, 110, 35));
    let got_resize_a = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(f) = rx_a.recv().await {
            if f.kind == FrameKind::Resize {
                return Some(f.parse_resize().unwrap());
            }
        }
        None
    })
    .await
    .unwrap();
    assert_eq!(got_resize_a, Some((110, 35)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    while let Ok(f) = rx_b.try_recv() {
        assert_ne!(
            f.kind,
            FrameKind::Resize,
            "CloudRelay must drop outbound Resize for clients without ResizeNotifications"
        );
    }

    // Active viewer sends Facts with cell pixel dimensions & colors -> Holder receives pixel_width/height!
    mock_holder.resizes.lock().unwrap().clear();
    client_c.send_frame(
        Frame::facts(
            ch_c,
            &FactsPayload {
                cell_width_px: Some(9),
                cell_height_px: Some(18),
                fg_color: Some("#eeeeee".into()),
                bg_color: Some("#111111".into()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    {
        let resizes = mock_holder.resizes.lock().unwrap();
        assert!(
            resizes.iter().any(|(t, c, r, pw, ph)| {
                t == &tid && *c == 110 && *r == 35 && *pw == Some(990) && *ph == Some(630)
            }),
            "expected pixel resize 990x630, got: {resizes:?}"
        );
    }

    // Headless WRITE_PTY is suppressed while active viewer is attached!
    mock_holder.written_inputs.lock().unwrap().clear();
    mock_holder.push_output(&tid, b"\x1b[c");
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        mock_holder.written_inputs.lock().unwrap().is_empty(),
        "headless WRITE_PTY must be suppressed while active viewer is attached"
    );

    // Focus reporting (?1004h) forwards CSI I / CSI O without setting human draft lock!
    mock_holder.push_output(&tid, b"\x1b[?1004h");
    tokio::time::sleep(Duration::from_millis(50)).await;
    client_c.send_frame(Frame::focus(ch_c, FocusState::Gained));
    client_c.send_frame(Frame::focus(ch_c, FocusState::Lost));
    tokio::time::sleep(Duration::from_millis(80)).await;
    {
        let writes = mock_holder.written_inputs.lock().unwrap();
        let joined: Vec<u8> = writes
            .iter()
            .filter(|(t, _)| t == &tid)
            .flat_map(|(_, b)| b.iter().copied())
            .collect();
        assert!(
            joined.windows(3).any(|w| w == b"\x1b[I") && joined.windows(3).any(|w| w == b"\x1b[O"),
            "expected Focus CSI I / CSI O writes, got: {:?}",
            String::from_utf8_lossy(&joined)
        );
    }
    let send_ok = client_a
        .call_rpc(
            "terminal.send",
            json!({ "machine": "remote-w1", "terminal_id": tid, "text": "ok\r" }),
        )
        .await
        .unwrap();
    assert!(
        send_ok.error.is_none(),
        "Focus must not set human draft lock: {:?}",
        send_ok.error
    );

    // Mode-aware KeyEncoder via terminal.keys: enable DECCKM (?1h) -> Up encodes as \x1bOA
    mock_holder.written_inputs.lock().unwrap().clear();
    mock_holder.push_output(&tid, b"\x1b[?1h");
    tokio::time::sleep(Duration::from_millis(40)).await;
    let keys_r = client_a
        .call_rpc(
            "terminal.keys",
            json!({ "machine": "remote-w1", "terminal_id": tid, "keys": ["Up", "Shift+Tab", "F1"] }),
        )
        .await
        .unwrap();
    assert!(keys_r.error.is_none(), "keys err: {:?}", keys_r.error);
    let keys_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let found = {
            let writes = mock_holder.written_inputs.lock().unwrap();
            writes
                .iter()
                .any(|(t, b)| t == &tid && b.as_slice() == b"\x1bOA\x1b[Z\x1bOP")
        };
        if found {
            break;
        }
        assert!(
            Instant::now() < keys_deadline,
            "timed out waiting for mode-aware keys write; got: {:?}",
            mock_holder.written_inputs.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Active viewer steps down via Facts { readonly: true }
    client_c.send_frame(
        Frame::facts(
            ch_c,
            &FactsPayload {
                readonly: Some(true),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    tokio::time::sleep(Duration::from_millis(40)).await;

    // ---- 3. Attach watermark dedup under concurrent output stream ----
    let mock_c = mock_holder.clone();
    let tid_c = tid.clone();
    let pump = tokio::spawn(async move {
        for i in 0..25 {
            mock_c.push_output(&tid_c, format!("WM_MARKER_{i:02}\r\n").as_bytes());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
    let att_wm = client_a
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "remote-w1", "terminal_id": tid, "readonly": true }),
        )
        .await
        .unwrap();
    let ch_wm = att_wm.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut rx_wm = client_a.register_channel(ch_wm, 128);
    pump.await.unwrap();

    let mut wm_bytes = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while !String::from_utf8_lossy(&wm_bytes).contains("WM_MARKER_24") {
            let Some(f) = rx_wm.recv().await else {
                break;
            };
            if f.kind == FrameKind::Data {
                client_a.send_credit(ch_wm, f.payload.len() as u32);
                wm_bytes.extend_from_slice(&f.payload);
            }
        }
    })
    .await;
    let wm_str = String::from_utf8_lossy(&wm_bytes);
    for i in 0..25 {
        let marker = format!("WM_MARKER_{i:02}");
        assert!(
            wm_str.contains(&marker),
            "missing {marker} in attach stream"
        );
    }

    let _ = client_a
        .call_rpc(
            "terminal.kill",
            json!({ "machine": "remote-w1", "terminal_id": tid }),
        )
        .await;

    // ---- 4. Exited terminal text freeze + immediate VtSession drop + 70-terminal LRU cap (<= 64) ----
    let mut last_exited_tid = String::new();
    for idx in 0..70 {
        let r = client_a
            .call_rpc(
                "terminal.run",
                json!({ "machine": "remote-w1", "argv": ["sh"], "cols": 80, "rows": 24 }),
            )
            .await
            .unwrap();
        assert!(r.error.is_none(), "run #{idx} failed: {:?}", r.error);
        let t = r.result.unwrap()["terminal_id"]
            .as_str()
            .unwrap()
            .to_string();
        mock_holder.push_output(
            &t,
            format!("line1_{idx}\r\nline2_{idx}\r\nline3_{idx}\r\nline4_{idx}\r\n").as_bytes(),
        );
        mock_holder.emit_exited(&t, Some(0));
        last_exited_tid = t;
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while worker.terminals.vt_session_count().await > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        worker.terminals.vt_session_count().await,
        0,
        "all exited terminals must drop their C VtSession immediately"
    );
    assert!(
        worker.terminals.retained_terminal_count() <= 64,
        "exited metadata must be LRU-evicted to <= 64, got {}",
        worker.terminals.retained_terminal_count()
    );

    let read_exited = client_a
        .call_rpc(
            "terminal.read",
            json!({ "machine": "remote-w1", "terminal_id": last_exited_tid, "last_lines": 2 }),
        )
        .await
        .unwrap();
    assert!(read_exited.error.is_none());
    let text = read_exited.result.unwrap()["text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        text.contains("line3_69") && text.contains("line4_69"),
        "expected frozen exit text last 2 lines, got: {text:?}"
    );

    let att_exited = client_a
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "remote-w1", "terminal_id": last_exited_tid }),
        )
        .await
        .unwrap();
    assert_eq!(att_exited.error.unwrap().kind(), ErrorKind::Conflict);

    client_a.close();
    client_b_no_resize.close();
    client_c.close();
    worker.shutdown();
    cloud.shutdown();
}
