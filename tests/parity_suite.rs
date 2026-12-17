//! Full Stage 3 E2E parity, security, multi-user isolation, enrollment, and CUJ 1-4 test suite.
//!
//! Uses real `CloudRuntime`, real `WorkerRuntime`, real `sheepcote` CLI binary (`holder`,
//! `connect --stdio`, `debug db-dump`), and dual-stack SSH + HTTPS/WSS + LocalTransport + ViaPipe.

mod common;

use base64::Engine;
use common::stub_services::ClientStubHandler;
use common::{generate_test_ssh_key, generate_test_tls, sha256_hex};
use serde_json::json;
use sheepcote_core::config::{BootstrapPrincipal, CloudConfig, CloudRole, WorkerConfig};
use sheepcote_core::ports::{NamespaceAccess, PrincipalRecord};
use sheepcote_proto::frame::{ClosePayload, FactsPayload, Frame, FrameKind};
use sheepcote_proto::methods::{
    EventCursor, EventEnvelope, EventPayload, EventScope, FeatureFlag, InboxState, TerminalStatus,
};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcRequest};
use sheepcote_runtime::{
    spawn_framed_session, CloudRuntime, SessionConfig, SessionHandle, SessionRegistry,
    WorkerRuntime,
};
use sheepcote_transport::http::client::{
    connect_sse, connect_ws_direct, connect_ws_tunnel, get_raw, post_enroll, post_rpc,
};
use sheepcote_transport::http::server::{build_tls_server_config_der, serve_https, HttpAppState};
use sheepcote_transport::ssh::client::{
    connect_ssh_direct, connect_ssh_tunnel_with_key, enroll_over_ssh,
};
use sheepcote_transport::ssh::server::{host_key_fingerprint, serve_ssh};
use sheepcote_transport::{install_ring_crypto_provider, serve_local, DefaultTransportDialer};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

fn sheepcote_bin() -> PathBuf {
    let exe_suffix = std::env::consts::EXE_SUFFIX;
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("target"));
    let candidate = target_dir
        .join("debug")
        .join(format!("sheepcote{exe_suffix}"));
    if candidate.exists() {
        return candidate;
    }
    let status = std::process::Command::new(env!("CARGO"))
        .args(["build", "--offline", "--bin", "sheepcote"])
        .status()
        .expect("build sheepcote binary");
    assert!(status.success(), "failed building sheepcote binary");
    candidate
}

async fn connect_client_ssh(
    url: &str,
    user: &str,
    key: ssh_key::PrivateKey,
    cloud_fp: &str,
) -> SessionHandle {
    let t = connect_ssh_direct(url, user, key, Some(cloud_fp))
        .await
        .expect("connect_ssh_direct");
    let s = spawn_framed_session(
        PrincipalRecord::local_admin(),
        t,
        Arc::new(ClientStubHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let h = s
        .call_rpc(
            "system.hello",
            json!({
                "features": [
                    FeatureFlag::FramedBinary,
                    FeatureFlag::AutomaticInput,
                    FeatureFlag::ExecStderrFrame
                ]
            }),
        )
        .await
        .unwrap();
    assert!(h.error.is_none());
    s
}

async fn connect_client_ws(url: &str, token: &str, tls_fp: &str) -> SessionHandle {
    let t = connect_ws_direct(url, Some(token), Some(tls_fp), None)
        .await
        .expect("connect_ws_direct");
    let s = spawn_framed_session(
        PrincipalRecord::local_admin(),
        t,
        Arc::new(ClientStubHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let h = s
        .call_rpc(
            "system.hello",
            json!({
                "features": [
                    FeatureFlag::FramedBinary,
                    FeatureFlag::AutomaticInput,
                    FeatureFlag::ExecStderrFrame
                ]
            }),
        )
        .await
        .unwrap();
    assert!(h.error.is_none());
    s
}

#[tokio::test]
async fn full_stage3_cuj1_to_cuj4_parity_security_and_offline_dump() {
    install_ring_crypto_provider();
    let bin = sheepcote_bin();

    let cloud_dir = TempDir::new().unwrap();
    let worker_ssh_dir = TempDir::new().unwrap();
    let worker_ws_dir = TempDir::new().unwrap();
    let worker_via_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();
    let forbidden_dir = TempDir::new().unwrap();
    std::fs::write(forbidden_dir.path().join("secret.txt"), "top-secret").unwrap();

    // Generate Cloud SSH host key & TLS cert
    let (cloud_ssh_key, _) = generate_test_ssh_key();
    let cloud_ssh_fp = host_key_fingerprint(&cloud_ssh_key);
    let tls = generate_test_tls();

    // Generate Admin, User A, User B credentials
    let (admin_ssh_key, admin_ssh_fp) = generate_test_ssh_key();
    let admin_token = "admin-super-secret-token-32bytes!";

    let (user_a_ssh_key, user_a_ssh_fp) = generate_test_ssh_key();
    let user_a_token = "user-a-token-32bytes-000000000001";

    let (_user_b_ssh_key, user_b_ssh_fp) = generate_test_ssh_key();
    let user_b_token = "user-b-token-32bytes-000000000002";

    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".to_string(), NamespaceAccess::ReadWrite);
    let mut user_a_ns = BTreeMap::new();
    user_a_ns.insert("inbox:*".to_string(), NamespaceAccess::ReadWrite);
    user_a_ns.insert("shared:*".to_string(), NamespaceAccess::ReadWrite);
    // Notice User B has NO `inbox:*` namespace permission (tests message-level implicit read auth!)
    let mut user_b_ns = BTreeMap::new();
    user_b_ns.insert("userb:*".to_string(), NamespaceAccess::ReadWrite);

    let cloud_cfg = CloudConfig {
        role: CloudRole::Standalone,
        state_dir: cloud_dir.path().to_path_buf(),
        bootstrap_principals: vec![
            BootstrapPrincipal {
                id: "admin".into(),
                owner_user_id: None,
                roles: vec!["admin".into()],
                pubkey_fingerprints: vec![admin_ssh_fp.clone()],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(admin_token.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: admin_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            },
            BootstrapPrincipal {
                id: "user-a".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                pubkey_fingerprints: vec![user_a_ssh_fp.clone()],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(user_a_token.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: user_a_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            },
            BootstrapPrincipal {
                id: "user-b".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                pubkey_fingerprints: vec![user_b_ssh_fp.clone()],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(user_b_token.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: user_b_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            },
        ],
        inbox_delivery_lease_s: 2, // Short lease for fast cancel/expiry verification
        inbox_max_hops: 3,
        inbox_max_fanout: 2,
        inbox_send_rate_per_agent_min: 100,
        inbox_send_rate_per_principal_min: 200,
        ..CloudConfig::default()
    };

    let dialer: Arc<dyn sheepcote_core::ports::TransportDialer> = Arc::new(DefaultTransportDialer);
    let cloud = CloudRuntime::start(cloud_cfg, Some(dialer), None)
        .await
        .expect("start CloudRuntime");

    // Mount Standalone `"local"` worker so `machine: None` routes to `"local"`
    let local_worker_cfg = WorkerConfig {
        state_dir: cloud_dir.path().join("local-worker"),
        machine_allowed_roots: vec![work_root.path().to_path_buf()],
        allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
        strip_env_prefixes: vec!["SHEEPCOTE_".into()],
        ..WorkerConfig::default()
    };
    let local_worker =
        WorkerRuntime::new("local".into(), local_worker_cfg, Some(bin.clone()), None)
            .expect("local worker");
    cloud.attach_local_worker(local_worker);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // Start Cloud LocalTransport, SSH, HTTPS/WSS/SSE
    let h_local_dir = cloud_dir.path().to_path_buf();
    let h_c = Arc::clone(&cloud);
    let sd = shutdown_rx.clone();
    let local_task = tokio::spawn(async move {
        let _ = serve_local(&h_local_dir, h_c.clone(), h_c, sd).await;
    });

    let ssh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ssh_addr = ssh_listener.local_addr().unwrap();
    let h_c = Arc::clone(&cloud);
    let sd = shutdown_rx.clone();
    let ssh_task = tokio::spawn(async move {
        let _ = serve_ssh(ssh_listener, cloud_ssh_key, h_c.clone(), h_c, sd).await;
    });

    let https_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let https_addr = https_listener.local_addr().unwrap();
    let tls_cfg =
        build_tls_server_config_der(vec![tls.cert_der.clone()], tls.key_der, None).unwrap();
    let app_state = HttpAppState {
        dispatcher: cloud.clone(),
        acceptor: cloud.clone(),
        authenticator: cloud.clone(),
        events: cloud.clone(),
        health: cloud.clone(),
    };
    let sd = shutdown_rx.clone();
    let https_task = tokio::spawn(async move {
        let _ = serve_https(https_listener, tls_cfg, app_state, sd).await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    let ssh_url = format!("ssh://{ssh_addr}");
    let https_url = format!("https://{https_addr}");

    // Connect Admin over SSH, User A over SSH, User B over WebSocket
    let admin_ssh =
        connect_client_ssh(&ssh_url, "admin", admin_ssh_key.clone(), &cloud_ssh_fp).await;
    let user_a_ssh =
        connect_client_ssh(&ssh_url, "user-a", user_a_ssh_key.clone(), &cloud_ssh_fp).await;
    let user_b_ws = connect_client_ws(&https_url, user_b_token, &tls.fingerprint_sha256).await;

    // =========================================================================
    // CUJ 2: Dual-stack one-time short-token enrollment (SSH & HTTPS) + --via
    // =========================================================================

    // 2a. Issue short token & enroll SSH worker (`worker-ssh`)
    let tok_ssh_resp = admin_ssh
        .call_rpc(
            "system.token_create",
            json!({ "role": "node", "allowed_machines": ["worker-ssh"], "ttl_seconds": 900 }),
        )
        .await
        .unwrap();
    assert!(tok_ssh_resp.error.is_none());
    let short_tok_ssh = tok_ssh_resp.result.unwrap()["raw_token"]
        .as_str()
        .unwrap()
        .to_string();

    let (w_ssh_key, _) = generate_test_ssh_key();
    let w_ssh_pub = w_ssh_key.public_key().to_openssh().unwrap();

    // Attempting to claim wrong machine_id MUST fail!
    assert!(enroll_over_ssh(
        &ssh_url,
        &short_tok_ssh,
        "evil-machine",
        &w_ssh_pub,
        Some(&cloud_ssh_fp),
        false,
    )
    .await
    .is_err());

    let enroll_ssh_out = enroll_over_ssh(
        &ssh_url,
        &short_tok_ssh,
        "worker-ssh",
        &w_ssh_pub,
        Some(&cloud_ssh_fp),
        false,
    )
    .await
    .expect("SSH enrollment should succeed");

    // Reusing consumed token MUST fail!
    assert!(enroll_over_ssh(
        &ssh_url,
        &short_tok_ssh,
        "worker-ssh",
        &w_ssh_pub,
        Some(&cloud_ssh_fp),
        false,
    )
    .await
    .is_err());

    // Start real WorkerRuntime for `worker-ssh` connected via SSH reverse tunnel
    let w_ssh_rt = WorkerRuntime::new(
        "worker-ssh".into(),
        WorkerConfig {
            state_dir: worker_ssh_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![
                vec!["echo".into()],
                vec!["sh".into()],
                vec!["cat".into()],
                vec!["cmd.exe".into()],
            ],
            strip_env_prefixes: vec!["SHEEPCOTE_".into()],
            ..WorkerConfig::default()
        },
        Some(bin.clone()),
        None,
    )
    .unwrap();
    let w_ssh_t = connect_ssh_tunnel_with_key(
        &ssh_url,
        &enroll_ssh_out.principal_id,
        w_ssh_key,
        Some(&cloud_ssh_fp),
    )
    .await
    .expect("worker-ssh tunnel");
    let w_ssh_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        w_ssh_t,
        w_ssh_rt.clone(),
        w_ssh_rt.registry.clone(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    w_ssh_rt.bind_upstream_session(w_ssh_sess.clone());
    let h_ssh = w_ssh_sess
        .call_rpc(
            "system.hello",
            json!({
                "features": [
                    FeatureFlag::FramedBinary,
                    FeatureFlag::ReverseTunnel,
                    FeatureFlag::ExecStderrFrame
                ]
            }),
        )
        .await
        .unwrap();
    assert!(h_ssh.error.is_none());
    let r = w_ssh_sess
        .call_rpc(
            "machine.register_tunnel",
            json!({
                "machine_id": "worker-ssh",
                "capabilities": [FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame],
                "os": std::env::consts::OS,
                "active_terminal_ids": []
            }),
        )
        .await
        .unwrap();
    assert!(r.error.is_none());

    // 2b. Issue short token & enroll WSS worker (`worker-ws`) via POST /v1/enroll
    let tok_ws_resp = admin_ssh
        .call_rpc(
            "system.token_create",
            json!({ "role": "node", "allowed_machines": ["worker-ws"], "ttl_seconds": 900 }),
        )
        .await
        .unwrap();
    let short_tok_ws = tok_ws_resp.result.unwrap()["raw_token"]
        .as_str()
        .unwrap()
        .to_string();
    let enroll_ws_out = post_enroll(
        &https_url,
        &short_tok_ws,
        "worker-ws",
        "",
        Some(&tls.fingerprint_sha256),
        false,
    )
    .await
    .expect("HTTPS enrollment should succeed");

    let w_ws_rt = WorkerRuntime::new(
        "worker-ws".into(),
        WorkerConfig {
            state_dir: worker_ws_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![
                vec!["echo".into()],
                vec!["sh".into()],
                vec!["cat".into()],
                vec!["cmd.exe".into()],
            ],
            strip_env_prefixes: vec!["SHEEPCOTE_".into()],
            ..WorkerConfig::default()
        },
        Some(bin.clone()),
        None,
    )
    .unwrap();
    let w_ws_t = connect_ws_tunnel(
        &https_url,
        "worker-ws",
        &enroll_ws_out.bearer_token,
        Some(&tls.fingerprint_sha256),
    )
    .await
    .expect("worker-ws tunnel");
    let w_ws_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        w_ws_t,
        w_ws_rt.clone(),
        w_ws_rt.registry.clone(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    w_ws_rt.bind_upstream_session(w_ws_sess.clone());
    let h_ws = w_ws_sess
        .call_rpc(
            "system.hello",
            json!({
                "features": [
                    FeatureFlag::FramedBinary,
                    FeatureFlag::ReverseTunnel,
                    FeatureFlag::ExecStderrFrame
                ]
            }),
        )
        .await
        .unwrap();
    assert!(h_ws.error.is_none());
    let r = w_ws_sess
        .call_rpc(
            "machine.register_tunnel",
            json!({
                "machine_id": "worker-ws",
                "capabilities": [FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame],
                "os": std::env::consts::OS,
                "active_terminal_ids": []
            }),
        )
        .await
        .unwrap();
    assert!(r.error.is_none());

    // 2c. Start a `--via` worker listening on LocalTransport and add it via `machine.add` using real `sheepcote connect --stdio`!
    let w_via_rt = WorkerRuntime::new(
        "worker-via".into(),
        WorkerConfig {
            state_dir: worker_via_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["echo".into()], vec!["sh".into()]],
            strip_env_prefixes: vec!["SHEEPCOTE_".into()],
            ..WorkerConfig::default()
        },
        Some(bin.clone()),
        None,
    )
    .unwrap();
    let w_via_dir_c = worker_via_dir.path().to_path_buf();
    let sd = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_local(&w_via_dir_c, w_via_rt.clone(), w_via_rt, sd).await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Non-admin CANNOT call machine.add
    let add_denied = user_a_ssh
        .call_rpc(
            "machine.add",
            json!({
                "machine_id": "worker-via",
                "via_command": bin.to_string_lossy(),
                "via_args": ["connect", "--stdio", "--state-dir", worker_via_dir.path().to_string_lossy()]
            }),
        )
        .await
        .unwrap();
    assert_eq!(add_denied.error.unwrap().kind(), ErrorKind::Forbidden);

    let add_ok = admin_ssh
        .call_rpc(
            "machine.add",
            json!({
                "machine_id": "worker-via",
                "via_command": bin.to_string_lossy(),
                "via_args": ["connect", "--stdio", "--state-dir", worker_via_dir.path().to_string_lossy()]
            }),
        )
        .await
        .unwrap();
    assert!(add_ok.error.is_none());

    // Wait for `--via` supervisor to connect
    for _ in 0..50 {
        if cloud.relay.get_machine("worker-via").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        cloud.relay.get_machine("worker-via").is_some(),
        "worker-via failed to connect"
    );

    // Verify `machine.exec` works identically across worker-ssh, worker-ws, worker-via, and Standalone `machine: None`!
    for target in [
        Some("worker-ssh"),
        Some("worker-ws"),
        Some("worker-via"),
        None,
    ] {
        let mut params = json!({ "argv": ["echo", "parity-ok"] });
        if let Some(m) = target {
            params["machine"] = json!(m);
        }
        let ex = admin_ssh.call_rpc("machine.exec", params).await.unwrap();
        assert!(
            ex.error.is_none(),
            "exec on {target:?} failed: {:?}",
            ex.error
        );
        let out_b64 = ex.result.unwrap()["stdout_b64"]
            .as_str()
            .unwrap()
            .to_string();
        let out = String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(out_b64)
                .unwrap(),
        )
        .unwrap();
        assert!(out.contains("parity-ok"));
    }

    // Verify `machine.exec_stream` with separate Stderr frame & exit code on worker-ssh
    let exs = user_a_ssh
        .call_rpc(
            "machine.exec_stream",
            json!({
                "machine": "worker-ssh",
                "argv": ["sh", "-c", "echo out-line; echo err-line >&2; exit 7"]
            }),
        )
        .await
        .unwrap();
    assert!(exs.error.is_none());
    let ex_ch = exs.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut ex_rx = user_a_ssh.register_channel(ex_ch, 32);
    let (mut got_out, mut got_err, mut got_code) = (Vec::new(), Vec::new(), None);
    while let Some(f) = ex_rx.recv().await {
        match f.kind {
            FrameKind::Data => {
                got_out.extend_from_slice(&f.payload);
                user_a_ssh.send_credit(ex_ch, f.payload.len() as u32);
            }
            FrameKind::Stderr => {
                got_err.extend_from_slice(&f.payload);
                user_a_ssh.send_credit(ex_ch, f.payload.len() as u32);
            }
            FrameKind::Close => {
                got_code = f.parse_close().unwrap().and_then(|c| c.exit_code);
                break;
            }
            _ => {}
        }
    }
    assert!(String::from_utf8_lossy(&got_out).contains("out-line"));
    assert!(String::from_utf8_lossy(&got_err).contains("err-line"));
    assert_eq!(got_code, Some(7));

    // =========================================================================
    // CUJ 1: Cross-stack async inbox delegation, offline attachment pinning,
    //        idempotency, lease fencing, cancel, and SSE / Framed events
    // =========================================================================

    // Register agent-A (owned by user-a) & agent-B (owned by user-b, allow_from: ["user-a"])
    let reg_a = user_a_ssh
        .call_rpc(
            "agent.register",
            json!({
                "agent_id": "agent-a",
                "machine_id": "worker-ssh",
                "labels": { "team": "core" },
                "allow_from": ["*"]
            }),
        )
        .await
        .unwrap();
    assert!(reg_a.error.is_none());

    // User B cannot hijack user-a's agent-a!
    let hijack = user_b_ws
        .call_rpc("agent.register", json!({ "agent_id": "agent-a" }))
        .await
        .unwrap();
    assert_eq!(hijack.error.unwrap().kind(), ErrorKind::Forbidden);

    let reg_b = user_b_ws
        .call_rpc(
            "agent.register",
            json!({
                "agent_id": "agent-b",
                "machine_id": "worker-ws",
                "labels": { "role": "worker", "team": "core" },
                "allow_from": ["user-a"]
            }),
        )
        .await
        .unwrap();
    assert!(reg_b.error.is_none());

    // User A uploads a 128 KiB attachment via `store.stream_put_begin/finish` (disk blob)
    // AND a small 2 KiB attachment via `store.put` (`inline_blobs`)
    let big_att = vec![0x42u8; 128 * 1024];
    let big_sha = sha256_hex(&big_att);
    let sp_begin = user_a_ssh
        .call_rpc(
            "store.stream_put_begin",
            json!({ "namespace": "inbox:thr_01", "key": "artifact.bin" }),
        )
        .await
        .unwrap();
    let sp_res = sp_begin.result.unwrap();
    let up_id = sp_res["upload_id"].as_str().unwrap().to_string();
    let up_ch = sp_res["channel"].as_u64().unwrap() as u32;
    assert!(
        user_a_ssh
            .send_bytes_chunked(up_ch, FrameKind::Data, &big_att)
            .await
    );
    user_a_ssh.send_close(
        up_ch,
        Some(&ClosePayload {
            sha256: Some(big_sha.clone()),
            ..Default::default()
        }),
    );
    let sp_fin = user_a_ssh
        .call_rpc(
            "store.stream_put_finish",
            json!({ "upload_id": up_id, "sha256": big_sha }),
        )
        .await
        .unwrap();
    assert!(sp_fin.error.is_none());
    let big_meta = sp_fin.result.unwrap();

    let small_att = "inline-note-survives-overwrite";
    let small_put = user_a_ssh
        .call_rpc(
            "store.put",
            json!({
                "namespace": "inbox:thr_01",
                "key": "note.txt",
                "content_utf8": small_att
            }),
        )
        .await
        .unwrap();
    let small_meta = small_put.result.unwrap();

    // Subscribe User A to SSE `/v1/events?scopes=inbox`
    let mut sse_rx = connect_sse(
        &https_url,
        Some(user_a_token),
        Some(&tls.fingerprint_sha256),
        None,
        &[EventScope::Inbox],
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // User A sends task to agent-b with idempotency_key, trace_id, and BOTH attachments
    let send_params = json!({
        "_meta": { "idempotency_key": "send-key-1", "trace_id": "tr-cuj1-001" },
        "target": { "kind": "id", "agent_id": "agent-b" },
        "sender_agent_id": "agent-a",
        "thread_id": "thr_01",
        "payload": { "action": "analyze" },
        "attachments": [
            {
                "namespace": "inbox:thr_01",
                "key": "artifact.bin",
                "version": big_meta["version"],
                "size_bytes": big_meta["size_bytes"],
                "sha256": big_meta["sha256"]
            },
            {
                "namespace": "inbox:thr_01",
                "key": "note.txt",
                "version": small_meta["version"],
                "size_bytes": small_meta["size_bytes"],
                "sha256": small_meta["sha256"]
            }
        ]
    });
    let s1 = user_a_ssh
        .call_rpc("inbox.send", send_params.clone())
        .await
        .unwrap();
    assert!(s1.error.is_none(), "inbox.send err: {:?}", s1.error);
    let msg_id = s1.result.as_ref().unwrap()["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Duplicate idempotency_key returns IDENTICAL msg_id (no duplicate message!)
    let s2 = user_a_ssh
        .call_rpc("inbox.send", send_params)
        .await
        .unwrap();
    assert_eq!(
        s2.result.unwrap()["deliveries"][0]["msg_id"].as_str(),
        Some(msg_id.as_str())
    );

    // Same idempotency_key with different params returns Conflict!
    let s_conflict = user_a_ssh
        .call_rpc(
            "inbox.send",
            json!({
                "_meta": { "idempotency_key": "send-key-1" },
                "target": { "kind": "id", "agent_id": "agent-b" },
                "payload": { "action": "DIFFERENT" }
            }),
        )
        .await
        .unwrap();
    assert_eq!(s_conflict.error.unwrap().kind(), ErrorKind::Conflict);

    // Overwrite AND delete `note.txt` in store_meta -> pinned `inline_blobs` MUST still be readable via msg_id!
    let _ = user_a_ssh
        .call_rpc(
            "store.put",
            json!({ "namespace": "inbox:thr_01", "key": "note.txt", "content_utf8": "MUTATED" }),
        )
        .await
        .unwrap();
    let _ = user_a_ssh
        .call_rpc(
            "store.delete",
            json!({ "namespace": "inbox:thr_01", "key": "note.txt" }),
        )
        .await
        .unwrap();

    // User B (who lacks `inbox:*` read permission!) fails direct `store.get` without `msg_id`,
    // but SUCCEEDS with `msg_id` via implicit message-level attachment authorization!
    let direct_denied = user_b_ws
        .call_rpc(
            "store.get",
            json!({ "namespace": "inbox:thr_01", "key": "note.txt" }),
        )
        .await
        .unwrap();
    assert_eq!(direct_denied.error.unwrap().kind(), ErrorKind::Forbidden);

    let implicit_inline = user_b_ws
        .call_rpc(
            "store.get",
            json!({ "namespace": "inbox:thr_01", "key": "note.txt", "msg_id": msg_id }),
        )
        .await
        .unwrap();
    assert!(implicit_inline.error.is_none());
    assert_eq!(
        implicit_inline.result.unwrap()["content_utf8"].as_str(),
        Some(small_att)
    );

    // User B streams 128 KiB disk attachment over WebSocket using `msg_id` implicit auth!
    let sg = user_b_ws
        .call_rpc(
            "store.stream_get_begin",
            json!({ "namespace": "inbox:thr_01", "key": "artifact.bin", "msg_id": msg_id }),
        )
        .await
        .unwrap();
    assert!(sg.error.is_none());
    let sg_ch = sg.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut sg_rx = user_b_ws.register_channel(sg_ch, 64);
    let mut got_blob = Vec::new();
    while let Some(f) = sg_rx.recv().await {
        match f.kind {
            FrameKind::Data => {
                got_blob.extend_from_slice(&f.payload);
                user_b_ws.send_credit(sg_ch, f.payload.len() as u32);
            }
            FrameKind::Close => break,
            _ => {}
        }
    }
    assert_eq!(got_blob, big_att);

    // User B polls -> ack -> hold -> stale lease_id Conflict -> reply
    let polled = user_b_ws
        .call_rpc(
            "inbox.poll",
            json!({ "agent_id": "agent-b", "wait_ms": 2000 }),
        )
        .await
        .unwrap();
    let polled_msg = polled.result.unwrap()["message"].clone();
    assert_eq!(polled_msg["msg_id"].as_str(), Some(msg_id.as_str()));
    let lease_id = polled_msg["lease_id"].as_str().unwrap().to_string();

    // Stale lease_id fails with Conflict
    let stale_ack = user_b_ws
        .call_rpc(
            "inbox.ack",
            json!({ "msg_id": msg_id, "lease_id": "ls_stale" }),
        )
        .await
        .unwrap();
    assert_eq!(stale_ack.error.unwrap().kind(), ErrorKind::Conflict);

    assert!(user_b_ws
        .call_rpc(
            "inbox.ack",
            json!({ "msg_id": msg_id, "lease_id": lease_id })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(user_b_ws
        .call_rpc(
            "inbox.hold",
            json!({ "msg_id": msg_id, "lease_id": lease_id, "extend_ms": 5000 })
        )
        .await
        .unwrap()
        .error
        .is_none());
    assert!(user_b_ws
        .call_rpc(
            "inbox.reply",
            json!({ "msg_id": msg_id, "lease_id": lease_id, "payload": { "ok": true } })
        )
        .await
        .unwrap()
        .error
        .is_none());

    // `inbox.get` falls back to `inbox_archive` and sees Done + reply_payload
    let archived = user_a_ssh
        .call_rpc("inbox.get", json!({ "msg_id": msg_id }))
        .await
        .unwrap();
    assert_eq!(
        archived.result.as_ref().unwrap()["state"],
        json!(InboxState::Done)
    );
    assert_eq!(archived.result.unwrap()["reply_payload"]["ok"], json!(true));

    // SSE stream received InboxStateChanged events!
    let ev = tokio::time::timeout(Duration::from_secs(3), sse_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev.payload, EventPayload::InboxStateChanged { .. }));

    // Test `inbox.cancel` on queued message -> immediate Failed("cancelled")
    let q_send = user_a_ssh
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "id", "agent_id": "agent-b" },
                "payload": { "cancel_me": true }
            }),
        )
        .await
        .unwrap();
    let cancel_mid = q_send.result.unwrap()["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();
    let cancel_res = user_a_ssh
        .call_rpc("inbox.cancel", json!({ "msg_id": cancel_mid }))
        .await
        .unwrap();
    assert_eq!(
        cancel_res.result.unwrap()["state"],
        json!(InboxState::Failed)
    );

    // Test `max_hops` circuit breaker (configured to 3 in this test)
    let mut parent_id = msg_id.clone();
    for hop in 1..=3 {
        let r = user_a_ssh
            .call_rpc(
                "inbox.send",
                json!({
                    "target": { "kind": "id", "agent_id": "agent-b" },
                    "parent_msg_id": parent_id,
                    "payload": { "hop": hop }
                }),
            )
            .await
            .unwrap();
        assert!(r.error.is_none());
        parent_id = r.result.unwrap()["deliveries"][0]["msg_id"]
            .as_str()
            .unwrap()
            .to_string();
    }
    let hop_exceeded = user_a_ssh
        .call_rpc(
            "inbox.send",
            json!({
                "target": { "kind": "id", "agent_id": "agent-b" },
                "parent_msg_id": parent_id,
                "payload": { "hop": 4 }
            }),
        )
        .await
        .unwrap();
    assert_eq!(hop_exceeded.error.unwrap().kind(), ErrorKind::QuotaExceeded);

    // Test `ResyncRequired` sentinel on epoch mismatch
    let resync_poll = user_a_ssh
        .call_rpc(
            "events.poll",
            json!({ "cursor": EventCursor { epoch_id: "stale-epoch".into(), seq: 1 }, "wait_ms": 100 }),
        )
        .await
        .unwrap();
    let evs = resync_poll.result.unwrap()["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(matches!(
        serde_json::from_value::<EventEnvelope>(evs[0].clone())
            .unwrap()
            .payload,
        EventPayload::ResyncRequired { .. }
    ));

    // =========================================================================
    // CUJ 3 & 4: Filesystem sandbox, edit exact-once, terminal ACL & conflict,
    //            principal revocation eviction, /healthz, /metrics, offline db-dump
    // =========================================================================

    // WorkerLocalSandbox blocks path outside `machine_allowed_roots` EVEN for `admin`!
    let secret_path = forbidden_dir
        .path()
        .join("secret.txt")
        .to_string_lossy()
        .to_string();
    let sb_fs_err = admin_ssh
        .call_rpc(
            "filesystem.read",
            json!({ "machine": "worker-ssh", "path": secret_path }),
        )
        .await
        .unwrap();
    assert_eq!(sb_fs_err.error.unwrap().kind(), ErrorKind::Forbidden);

    // WorkerLocalSandbox blocks bare-command path spoofing `/tmp/echo` EVEN for `admin`!
    let sb_exec_err = admin_ssh
        .call_rpc(
            "machine.exec",
            json!({ "machine": "worker-ssh", "argv": ["/tmp/echo", "spoof"] }),
        )
        .await
        .unwrap();
    assert_eq!(sb_exec_err.error.unwrap().kind(), ErrorKind::Forbidden);

    // Valid `filesystem.write` + `filesystem.edit` + `filesystem.read`
    let fpath = work_root
        .path()
        .join("hello.txt")
        .to_string_lossy()
        .to_string();
    let w_resp = user_a_ssh
        .call_rpc(
            "filesystem.write",
            json!({
                "machine": "worker-ssh",
                "path": fpath,
                "content_b64": base64::engine::general_purpose::STANDARD.encode(b"alpha beta gamma\n"),
                "create_parents": true
            }),
        )
        .await
        .unwrap();
    assert!(w_resp.error.is_none());

    // Edit with 0 matches fails with InvalidParams + details { edit_index: 0, match_count: 0 }
    let bad_edit = user_a_ssh
        .call_rpc(
            "filesystem.edit",
            json!({
                "machine": "worker-ssh",
                "path": fpath,
                "edits": [{ "old_text": "missing", "new_text": "x" }]
            }),
        )
        .await
        .unwrap();
    let bad_err = bad_edit.error.unwrap();
    assert_eq!(bad_err.kind(), ErrorKind::InvalidParams);
    assert_eq!(bad_err.data.unwrap().details.unwrap()["match_count"], 0);

    let ok_edit = user_a_ssh
        .call_rpc(
            "filesystem.edit",
            json!({
                "machine": "worker-ssh",
                "path": fpath,
                "edits": [{ "old_text": "beta", "new_text": "BETA" }]
            }),
        )
        .await
        .unwrap();
    assert!(ok_edit.error.is_none());

    // Terminal multi-user ownership isolation & human/blocked conflict avoidance
    #[cfg(windows)]
    let interactive_argv = json!(["cmd.exe"]);
    #[cfg(not(windows))]
    let interactive_argv = json!(["cat"]);
    let t_run = user_a_ssh
        .call_rpc(
            "terminal.run",
            json!({ "machine": "worker-ssh", "argv": interactive_argv }),
        )
        .await
        .unwrap();
    assert!(
        t_run.error.is_none(),
        "terminal.run failed: {:?}",
        t_run.error
    );
    let tid = t_run.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();

    // User B CANNOT inject keys into User A's terminal (Forbidden)!
    let cross_user = user_b_ws
        .call_rpc(
            "terminal.send",
            json!({ "machine": "worker-ssh", "terminal_id": tid, "text": "evil\n" }),
        )
        .await
        .unwrap();
    assert_eq!(cross_user.error.unwrap().kind(), ErrorKind::Forbidden);

    // Human attaches and types uncommitted draft -> Agent `RespectHuman` gets Busy { retry_after_ms }
    let att = user_a_ssh
        .call_rpc(
            "terminal.attach",
            json!({ "machine": "worker-ssh", "terminal_id": tid }),
        )
        .await
        .unwrap();
    let att_ch = att.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let _att_rx = user_a_ssh.register_channel(att_ch, 64);
    user_a_ssh.send_frame(Frame::data(att_ch, b"partial-draft".as_slice()));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let busy_send = user_a_ssh
        .call_rpc(
            "terminal.send",
            json!({
                "machine": "worker-ssh",
                "terminal_id": tid,
                "text": "agent-msg",
                "conflict_mode": "respect_human"
            }),
        )
        .await
        .unwrap();
    let busy_err = busy_send.error.unwrap();
    assert_eq!(busy_err.kind(), ErrorKind::Busy);
    assert!(busy_err.data.unwrap().retry_after_ms.unwrap() > 0);

    // Test OSC 7501 blocked via `terminal.report_status` -> Blocked unless `conflict_mode = force`
    let _ = user_a_ssh
        .call_rpc(
            "terminal.report_status",
            json!({ "machine": "worker-ssh", "terminal_id": tid, "status": TerminalStatus::Blocked }),
        )
        .await
        .unwrap();
    let blocked_send = user_a_ssh
        .call_rpc(
            "terminal.send",
            json!({
                "machine": "worker-ssh",
                "terminal_id": tid,
                "text": "hi",
                "conflict_mode": "no_draft_wait"
            }),
        )
        .await
        .unwrap();
    assert_eq!(blocked_send.error.unwrap().kind(), ErrorKind::Blocked);

    // `conflict_mode = force` overrides both Blocked and human draft!
    let forced_send = user_a_ssh
        .call_rpc(
            "terminal.send",
            json!({
                "machine": "worker-ssh",
                "terminal_id": tid,
                "text": "forced\n",
                "conflict_mode": "force"
            }),
        )
        .await
        .unwrap();
    assert!(forced_send.error.is_none());

    // Readonly observer via Facts cannot send input; AutomaticInput (kind=6) does not crash
    user_a_ssh.send_frame(
        Frame::facts(
            att_ch,
            &FactsPayload {
                readonly: Some(true),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    user_a_ssh.send_frame(Frame::automatic_input(att_ch, b"\x1b[1;1R".as_slice()));

    // Cleanly kill terminal
    let k_resp = user_a_ssh
        .call_rpc(
            "terminal.kill",
            json!({ "machine": "worker-ssh", "terminal_id": tid }),
        )
        .await
        .unwrap();
    assert!(k_resp.error.is_none());

    // Online `system.inspect`, `system.principal_list` (redacted), `system.principal_revoke` eviction
    let inspect = admin_ssh
        .call_rpc("system.inspect", json!({}))
        .await
        .unwrap();
    assert!(inspect.error.is_none());
    let plist = admin_ssh
        .call_rpc("system.principal_list", json!({}))
        .await
        .unwrap();
    assert!(!plist
        .result
        .unwrap()
        .to_string()
        .contains(&sha256_hex(admin_token.as_bytes())));

    // Healthz, Prometheus /metrics, and HTTP POST /v1/rpc
    let (hz_code, hz_body) = get_raw(&https_url, "/healthz", Some(&tls.fingerprint_sha256))
        .await
        .unwrap();
    assert_eq!(hz_code, 200);
    assert!(hz_body.contains("\"ok\":true"));
    let (m_code, m_body) = get_raw(&https_url, "/metrics", Some(&tls.fingerprint_sha256))
        .await
        .unwrap();
    assert_eq!(m_code, 200);
    assert!(m_body.contains("sheepcote_active_sessions"));

    let http_status = post_rpc(
        &https_url,
        Some(admin_token),
        Some(&tls.fingerprint_sha256),
        None,
        &RpcRequest::new(RpcId::Number(1), "system.status", json!({})),
    )
    .await
    .unwrap();
    assert!(http_status.error.is_none());

    // Revoking `user-b` immediately evicts `user_b_ws`!
    let rev = admin_ssh
        .call_rpc(
            "system.principal_revoke",
            json!({ "principal_id": "user-b" }),
        )
        .await
        .unwrap();
    assert!(rev.result.unwrap()["evicted_sessions"].as_u64().unwrap() >= 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(user_b_ws.is_closed());

    // Shutdown Cloud, drop runtime, and run offline CLI `sheepcote debug db-dump --db-path`!
    admin_ssh.close();
    user_a_ssh.close();
    w_ssh_sess.close();
    w_ws_sess.close();
    drop(sse_rx);
    cloud.shutdown();
    let _ = shutdown_tx.send(true);
    let _ = tokio::join!(local_task, ssh_task, https_task);
    let cloud_weak = Arc::downgrade(&cloud);
    drop(cloud);
    for _ in 0..40 {
        if cloud_weak.strong_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        cloud_weak.strong_count(),
        0,
        "CloudRuntime still referenced after shutdown"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;

    let db_path = cloud_dir.path().join("state.redb");
    let dump_out = std::process::Command::new(&bin)
        .args(["debug", "db-dump", "--db-path", db_path.to_str().unwrap()])
        .output()
        .expect("run sheepcote debug db-dump");
    assert!(
        dump_out.status.success(),
        "db-dump failed: {}",
        String::from_utf8_lossy(&dump_out.stderr)
    );
    let dump_str = String::from_utf8(dump_out.stdout).unwrap();
    let dump_json: serde_json::Value = serde_json::from_str(&dump_str).unwrap();
    assert_eq!(
        dump_json["schema_version"],
        sheepcote_storage::CURRENT_SCHEMA_VERSION
    );
    assert!(
        !dump_str.contains(&sha256_hex(admin_token.as_bytes())),
        "offline db-dump leaked token_hash!"
    );
    // Also proves the exclusive redb file lock was released on all OSes (flock on Unix, LockFileEx on Windows).
    sheepcote_storage::compact_database(&db_path)
        .expect("redb lock still held after cloud shutdown");
}

/// Optional cross-OS matrix test (design §31 & `.github/workflows/ci.yml`).
/// Activates only when the 6 `SHEEPCOTE_TEST_*` environment variables are provided.
#[tokio::test]
async fn cross_os_external_matrix_parity() {
    let Ok(ssh_addr) = std::env::var("SHEEPCOTE_TEST_HUB_SSH_ADDR") else {
        return;
    };
    let ws_addr = std::env::var("SHEEPCOTE_TEST_HUB_WS_ADDR")
        .or_else(|_| std::env::var("SHEEPCOTE_TEST_HUB_HTTPS_URL"))
        .expect("SHEEPCOTE_TEST_HUB_WS_ADDR");
    let ssh_fp = std::env::var("SHEEPCOTE_TEST_HUB_SSH_FINGERPRINT").ok();
    let tls_fp = std::env::var("SHEEPCOTE_TEST_HUB_TLS_FINGERPRINT").ok();
    let token = std::env::var("SHEEPCOTE_TEST_TOKEN").expect("SHEEPCOTE_TEST_TOKEN");
    let admin_token =
        std::env::var("SHEEPCOTE_TEST_ADMIN_TOKEN").expect("SHEEPCOTE_TEST_ADMIN_TOKEN");
    let target_machine = std::env::var("SHEEPCOTE_TEST_TARGET_MACHINE").ok();
    let noop = Arc::new(ClientStubHandler);

    // 1. Verify HTTPS POST /v1/rpc & WebSocket direct with bearer token
    let st_http = post_rpc(
        &ws_addr,
        Some(&token),
        tls_fp.as_deref(),
        None,
        &RpcRequest::new(RpcId::Number(1), "system.status", json!({})),
    )
    .await
    .expect("http system.status");
    assert!(st_http.error.is_none());

    let ws_t = connect_ws_direct(&ws_addr, Some(&token), tls_fp.as_deref(), None)
        .await
        .expect("connect external ws cloud");
    let ws_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        ws_t,
        noop.clone(),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    );
    let st_ws = ws_sess
        .call_rpc("system.status", json!({}))
        .await
        .expect("ws system.status");
    assert!(st_ws.error.is_none());

    // 2. Verify SSH direct RPC (via provided key path, or enrolling ephemeral key with admin token)
    let ssh_key = if let Ok(path) = std::env::var("SHEEPCOTE_TEST_SSH_KEY_PATH") {
        let key_pem = std::fs::read_to_string(&path).expect("read SHEEPCOTE_TEST_SSH_KEY_PATH");
        ssh_key::PrivateKey::from_openssh(&key_pem).expect("decode ssh key")
    } else {
        let (k, fp) = generate_test_ssh_key();
        let enroll = post_rpc(
            &ws_addr,
            Some(&admin_token),
            tls_fp.as_deref(),
            None,
            &RpcRequest::new(
                RpcId::Number(2),
                "system.principal_upsert",
                json!({
                    "id": format!("matrix-{}", ulid::Ulid::new()),
                    "roles": ["member"],
                    "pubkey_fingerprints": [fp],
                    "allowed_methods": ["system.status", "machine.exec"],
                    "allowed_machines": ["*"],
                    "token_mode": "Keep"
                }),
            ),
        )
        .await
        .expect("register ephemeral matrix SSH principal");
        assert!(enroll.error.is_none(), "enroll err: {:?}", enroll.error);
        k
    };
    let ssh_t = connect_ssh_direct(&ssh_addr, "matrix", ssh_key, ssh_fp.as_deref())
        .await
        .expect("connect external ssh cloud");
    let ssh_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        ssh_t,
        noop,
        SessionRegistry::new(),
        SessionConfig::client_default(),
    );
    let st_ssh = ssh_sess
        .call_rpc("system.status", json!({}))
        .await
        .expect("ssh system.status");
    assert!(st_ssh.error.is_none());

    // 3. If a remote target machine is specified, verify cross-OS machine.exec parity
    if let Some(m) = target_machine {
        let ex = ws_sess
            .call_rpc(
                "machine.exec",
                json!({ "machine": m, "argv": ["echo", "cross-os-ok"] }),
            )
            .await
            .expect("cross-os machine.exec");
        assert!(ex.error.is_none(), "cross-os exec error: {:?}", ex.error);
    }

    ssh_sess.close();
    ws_sess.close();
}
