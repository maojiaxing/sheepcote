//! Stage 2 dual-stack transport parity & Cloud multi-hop relay gate (`parity_stage2_stub`).
//!
//! Parameterized over all 6 framed connection modes + `POST /v1/rpc` + SSE `GET /v1/events`:
//! 1. LocalTransport (Plain -> Framed lossless upgrade)
//! 2. SshDirect (`russh` `sheepcote-connect`)
//! 3. SshReverseTunnel (`russh` `sheepcote-tunnel`)
//! 4. WebSocketDirect (`/v1/websocket`)
//! 5. WebSocketReverseTunnel (`/v1/tunnel/{machine}`)
//! 6. ViaPipe (`examples/stdio_bridge.rs` Plain -> Framed)
//! + HTTP `POST /v1/rpc` & SSE `GET /v1/events`

mod common;

use common::stub_services::{ClientStubHandler, StubHub, StubWorker};
use common::{generate_test_ssh_key, generate_test_tls, sha256_hex};
use serde_json::json;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream, PrefixedStream};
use sheepcote_core::ports::{PrincipalRecord, SessionTransport, TransportKind};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind};
use sheepcote_proto::methods::{EventPayload, EventScope, FeatureFlag};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcMessage, RpcRequest};
use sheepcote_runtime::{
    spawn_framed_session, ConnectedMachine, SessionConfig, SessionHandle, SessionRegistry,
};
use sheepcote_transport::http::client::{
    connect_sse, connect_ws_direct, connect_ws_tunnel, post_rpc,
};
use sheepcote_transport::http::server::{build_tls_server_config_der, serve_https, HttpAppState};
use sheepcote_transport::ssh::client::{connect_ssh_direct, connect_ssh_tunnel_with_key};
use sheepcote_transport::ssh::server::{host_key_fingerprint, serve_ssh};
use sheepcote_transport::ssh::via::spawn_via_pipe;
use sheepcote_transport::{install_ring_crypto_provider, serve_local, FramedStreamTransport};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Opens a LocalTransport client connection and upgrades from Plain -> Framed via `system.hello` (`framed_binary`).
async fn connect_local_framed(state_dir: &Path) -> Box<dyn SessionTransport> {
    let mut stream = LocalStream::connect(state_dir, LocalEndpointKind::Rpc)
        .await
        .expect("connect LocalTransport");

    // Verify Plain RPC works BEFORE framing upgrade
    let status_req = RpcRequest::new(RpcId::Number(1), "system.status", json!({}));
    let mut line = serde_json::to_vec(&status_req).unwrap();
    line.push(b'\n');
    stream.write_all(&line).await.unwrap();

    let mut buf = bytes::BytesMut::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let resp_line = loop {
        if let Some(p) = buf.iter().position(|&b| b == b'\n') {
            break buf.split_to(p + 1);
        }
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&tmp[..n]);
    };
    let RpcMessage::Response(resp) =
        RpcMessage::parse_slice(resp_line.as_ref().trim_ascii()).unwrap()
    else {
        panic!("expected response");
    };
    assert!(resp.error.is_none());
    assert_eq!(resp.result.unwrap()["role"], "cloud");

    // Now upgrade via `system.hello` with `FeatureFlag::FramedBinary`
    let hello_req = RpcRequest::new(
        RpcId::Number(2),
        "system.hello",
        json!({ "features": [FeatureFlag::FramedBinary] }),
    );
    let mut hline = serde_json::to_vec(&hello_req).unwrap();
    hline.push(b'\n');
    stream.write_all(&hline).await.unwrap();

    let hresp_line = loop {
        if let Some(p) = buf.iter().position(|&b| b == b'\n') {
            break buf.split_to(p + 1);
        }
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&tmp[..n]);
    };
    let RpcMessage::Response(hresp) =
        RpcMessage::parse_slice(hresp_line.as_ref().trim_ascii()).unwrap()
    else {
        panic!("expected hello response");
    };
    assert!(hresp.error.is_none());

    Box::new(FramedStreamTransport::new(
        TransportKind::Local,
        PrefixedStream::new(buf, stream),
    ))
}

/// Runs the full Stage 2 parity assertions against a connected client session targeting `target_machine`.
async fn assert_parity_on_session(client: &SessionHandle, target_machine: &str, cloud: &StubHub) {
    // 1. system.hello with FramedBinary + ExecStderrFrame
    let hello = client
        .call_rpc(
            "system.hello",
            json!({
                "client_name": "parity-client",
                "protocol_generation": 1,
                "features": [FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame]
            }),
        )
        .await
        .unwrap();
    assert!(hello.error.is_none(), "hello failed: {:?}", hello.error);

    // 2. Native `system.status`
    let s1 = client.call_rpc("system.status", json!({})).await.unwrap();
    assert_eq!(s1.result.unwrap()["role"], "cloud");

    // 3. Relayed non-streaming RPC (`machine.exec`)
    let exec_resp = client
        .call_rpc(
            "machine.exec",
            json!({ "machine": target_machine, "argv": ["hello", "world"] }),
        )
        .await
        .unwrap();
    assert!(exec_resp.error.is_none(), "exec err: {:?}", exec_resp.error);
    use base64::Engine;
    let out_b64 = exec_resp.result.unwrap()["stdout_b64"]
        .as_str()
        .unwrap()
        .to_string();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(out_b64)
        .unwrap();
    assert_eq!(
        String::from_utf8(decoded).unwrap(),
        format!("echo:{target_machine}:hello world")
    );

    // 4. Relayed streaming upload + stream completion barrier (`filesystem.upload_begin` -> Ch >= 1 Close -> `upload_finish`)
    let payload = vec![0x77u8; 96 * 1024];
    let expected_sha = sha256_hex(&payload);
    let up_begin = client
        .call_rpc(
            "filesystem.upload_begin",
            json!({
                "machine": target_machine,
                "target": { "kind": "path", "path": "/stub/file" }
            }),
        )
        .await
        .unwrap();
    assert!(
        up_begin.error.is_none(),
        "upload_begin err: {:?}",
        up_begin.error
    );
    let up_res = up_begin.result.unwrap();
    let upload_id = up_res["upload_id"].as_str().unwrap().to_string();
    let up_ch = up_res["channel"].as_u64().unwrap() as u32;

    assert!(
        client
            .send_bytes_chunked(up_ch, FrameKind::Data, &payload)
            .await
    );
    client.send_close(
        up_ch,
        Some(&ClosePayload {
            sha256: Some(expected_sha.clone()),
            ..Default::default()
        }),
    );

    let up_fin = client
        .call_rpc(
            "filesystem.upload_finish",
            json!({
                "machine": target_machine,
                "upload_id": upload_id,
                "sha256": expected_sha
            }),
        )
        .await
        .unwrap();
    assert!(
        up_fin.error.is_none(),
        "upload_finish err: {:?}",
        up_fin.error
    );
    assert_eq!(
        up_fin.result.unwrap()["bytes_written"],
        payload.len() as u64
    );

    // 5. Relayed streaming download + FIFO ClosePayload { sha256 }
    let dl_size = 128 * 1024usize;
    let dl_begin = client
        .call_rpc(
            "filesystem.download_begin",
            json!({
                "machine": target_machine,
                "path": format!("synthetic://{dl_size}")
            }),
        )
        .await
        .unwrap();
    let dl_ch = dl_begin.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut dl_rx = client.register_channel(dl_ch, 64);
    let mut received = Vec::with_capacity(dl_size);
    let mut close_sha = None;
    while let Some(frame) = dl_rx.recv().await {
        match frame.kind {
            FrameKind::Data => {
                received.extend_from_slice(&frame.payload);
                client.send_credit(dl_ch, frame.payload.len() as u32);
            }
            FrameKind::Close => {
                close_sha = frame.parse_close().unwrap().and_then(|c| c.sha256);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(received.len(), dl_size);
    assert_eq!(close_sha.as_deref(), Some(sha256_hex(&received).as_str()));

    // 6. Relayed bidirectional `machine.exec_stream` (Data + Stderr + ClosePayload { exit_code: 42 })
    let ex_begin = client
        .call_rpc(
            "machine.exec_stream",
            json!({ "machine": target_machine, "argv": ["cat"] }),
        )
        .await
        .unwrap();
    let ex_ch = ex_begin.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut ex_rx = client.register_channel(ex_ch, 64);
    client.send_frame(Frame::data(ex_ch, b"ping-stdio".as_slice()));
    client.send_close(ex_ch, None);

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    let mut exit_code = None;
    while let Some(frame) = ex_rx.recv().await {
        match frame.kind {
            FrameKind::Data => {
                stdout_buf.extend_from_slice(&frame.payload);
                client.send_credit(ex_ch, frame.payload.len() as u32);
            }
            FrameKind::Stderr => {
                stderr_buf.extend_from_slice(&frame.payload);
                client.send_credit(ex_ch, frame.payload.len() as u32);
            }
            FrameKind::Close => {
                exit_code = frame.parse_close().unwrap().and_then(|c| c.exit_code);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(stdout_buf, b"ping-stdio");
    assert_eq!(stderr_buf, b"stub-stderr");
    assert_eq!(exit_code, Some(42));

    // 7. Cloud-local `events.subscribe` on Ch >= 1
    let sub = client
        .call_rpc("events.subscribe", json!({}))
        .await
        .unwrap();
    let ev_ch = sub.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut ev_rx = client.register_channel(ev_ch, 32);
    cloud.emit_event(EventPayload::MachineConnectionChanged {
        machine_id: target_machine.to_string(),
        online: true,
    });
    let ev_frame = tokio::time::timeout(Duration::from_secs(3), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let env: sheepcote_proto::methods::EventEnvelope =
        serde_json::from_slice(&ev_frame.payload).unwrap();
    assert!(matches!(
        env.payload,
        EventPayload::MachineConnectionChanged { online: true, .. }
    ));
}

#[tokio::test]
async fn parity_stage2_all_transports_and_multi_hop_relay() {
    install_ring_crypto_provider();
    let cloud_dir = TempDir::new().unwrap();
    let via_worker_dir = TempDir::new().unwrap();

    let cloud = Arc::new(StubHub::new(128 * 1024 * 1024));
    let (cloud_ssh_host_key, _) = generate_test_ssh_key();
    let cloud_ssh_fp = host_key_fingerprint(&cloud_ssh_host_key);
    let tls = generate_test_tls();

    let (client_ssh_key, client_ssh_fp) = generate_test_ssh_key();
    let bearer_token = "test-admin-bearer-token-32bytes!";
    let admin = PrincipalRecord::local_admin();
    cloud.add_principal(admin.clone(), Some(&client_ssh_fp), Some(bearer_token));

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // Start Cloud LocalTransport
    let cloud_local_dir = cloud_dir.path().to_path_buf();
    let cloud_c = Arc::clone(&cloud);
    let sd_rx = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_local(&cloud_local_dir, cloud_c.clone(), cloud_c, sd_rx).await;
    });

    // Start Cloud SSH server
    let ssh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ssh_addr = ssh_listener.local_addr().unwrap();
    let cloud_c = Arc::clone(&cloud);
    let sd_rx = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_ssh(
            ssh_listener,
            cloud_ssh_host_key,
            cloud_c.clone(),
            cloud_c,
            sd_rx,
        )
        .await;
    });

    // Start Cloud HTTPS/WSS/SSE server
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
    let sd_rx = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_https(https_listener, tls_cfg, app_state, sd_rx).await;
    });

    // Give listeners a moment to start accepting
    tokio::time::sleep(Duration::from_millis(100)).await;

    let ssh_url = format!("ssh://{ssh_addr}");
    let https_url = format!("https://{https_addr}");

    // A valid client credential alone does not authenticate the upstream Cloud.
    assert!(connect_ssh_tunnel_with_key(
        &ssh_url,
        "node",
        client_ssh_key.clone(),
        Some(&client_ssh_fp),
    )
    .await
    .is_err());
    assert!(connect_ws_tunnel(
        &https_url,
        "worker-ws",
        bearer_token,
        Some(&"00".repeat(32)),
    )
    .await
    .is_err());
    assert!(
        !connect_ssh_tunnel_with_key(&ssh_url, "node", client_ssh_key.clone(), None)
            .await
            .unwrap()
            .authenticated_cloud()
    );
    assert!(
        !connect_ws_tunnel(&https_url, "worker-ws", bearer_token, None)
            .await
            .unwrap()
            .authenticated_cloud()
    );

    // ---- Connect Worker 1 via SSH Reverse Tunnel (`SshReverseTunnel`) ----
    let w_ssh_transport = connect_ssh_tunnel_with_key(
        &ssh_url,
        "node",
        client_ssh_key.clone(),
        Some(&cloud_ssh_fp),
    )
    .await
    .expect("worker ssh reverse tunnel");
    assert!(w_ssh_transport.authenticated_cloud());
    let w_ssh_sess = spawn_framed_session(
        admin.clone(),
        w_ssh_transport,
        Arc::new(StubWorker::new("worker-ssh")),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let reg1 = w_ssh_sess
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
    assert!(reg1.error.is_none());

    // ---- Connect Worker 2 via WebSocket Reverse Tunnel (`WebSocketReverseTunnel`) ----
    let w_ws_transport = connect_ws_tunnel(
        &https_url,
        "worker-ws",
        bearer_token,
        Some(&tls.fingerprint_sha256),
    )
    .await
    .expect("worker ws reverse tunnel");
    assert!(w_ws_transport.authenticated_cloud());
    let w_ws_sess = spawn_framed_session(
        admin.clone(),
        w_ws_transport,
        Arc::new(StubWorker::new("worker-ws")),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let reg2 = w_ws_sess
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
    assert!(reg2.error.is_none());

    // ---- Connect Worker 3 via `--via` Pipe (`ViaPipe` + `examples/stdio_bridge`) ----
    let via_worker = Arc::new(StubWorker::new("worker-via"));
    let via_dir_c = via_worker_dir.path().to_path_buf();
    let sd_rx = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_local(&via_dir_c, via_worker.clone(), via_worker, sd_rx).await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Locate built `stdio_bridge` example binary or build it cleanly via env/target path
    let bridge_bin = find_or_build_stdio_bridge();
    let via_transport = spawn_via_pipe(
        bridge_bin.to_str().unwrap(),
        &[
            "--state-dir".to_string(),
            via_worker_dir.path().to_string_lossy().to_string(),
        ],
    )
    .await
    .expect("spawn_via_pipe with stdio_bridge");
    assert!(!via_transport.authenticated_cloud());
    let via_sess = spawn_framed_session(
        admin.clone(),
        via_transport,
        cloud.clone(),
        cloud.registry.clone(),
        SessionConfig {
            is_initiator: true, // ViaPipe convention: Cloud = initiator (odd), stdio_bridge = acceptor (even)
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    cloud.relay.register_machine(ConnectedMachine {
        machine_id: "worker-via".into(),
        conn_id: via_sess.conn_id(),
        session: via_sess.clone(),
        capabilities: vec![FeatureFlag::FramedBinary, FeatureFlag::ExecStderrFrame],
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        labels: Default::default(),
        owner_user_id: None,
        agent_profiles: Vec::new(),
        is_via: true,
    });

    // ---- Run parameterized parity across Client modes: LocalTransport, SshDirect, WebSocketDirect ----
    // targeting ALL 3 worker modes (SshReverseTunnel, WebSocketReverseTunnel, ViaPipe)!
    let client_modes: Vec<(&str, Box<dyn SessionTransport>)> = vec![
        (
            "LocalTransport",
            connect_local_framed(cloud_dir.path()).await,
        ),
        (
            "SshDirect",
            connect_ssh_direct(
                &ssh_url,
                "admin",
                client_ssh_key.clone(),
                Some(&cloud_ssh_fp),
            )
            .await
            .expect("client SshDirect"),
        ),
        (
            "WebSocketDirect",
            connect_ws_direct(
                &https_url,
                Some(bearer_token),
                Some(&tls.fingerprint_sha256),
                None,
            )
            .await
            .expect("client WebSocketDirect"),
        ),
    ];

    let workers = ["worker-ssh", "worker-ws", "worker-via"];
    for (mode_name, transport) in client_modes {
        assert!(!transport.authenticated_cloud(), "{mode_name}");
        let client = spawn_framed_session(
            admin.clone(),
            transport,
            Arc::new(ClientStubHandler),
            SessionRegistry::new(),
            SessionConfig {
                is_initiator: true,
                enable_keepalive: false,
                ..SessionConfig::client_default()
            },
        );
        for w in &workers {
            println!("Testing parity: client={mode_name} -> worker={w}");
            assert_parity_on_session(&client, w, &cloud).await;
        }
        client.close();
    }

    // ---- HTTP degraded entrypoints: POST /v1/rpc & SSE GET /v1/events ----
    let rpc_ok = post_rpc(
        &https_url,
        Some(bearer_token),
        Some(&tls.fingerprint_sha256),
        None,
        &RpcRequest::new(RpcId::Number(10), "system.status", json!({})),
    )
    .await
    .unwrap();
    assert!(rpc_ok.error.is_none());
    assert_eq!(rpc_ok.result.unwrap()["role"], "cloud");

    // Streaming method on POST /v1/rpc MUST return UnsupportedMode
    let rpc_stream_err = post_rpc(
        &https_url,
        Some(bearer_token),
        Some(&tls.fingerprint_sha256),
        None,
        &RpcRequest::new(
            RpcId::Number(11),
            "filesystem.download_begin",
            json!({ "machine": "worker-ssh", "path": "synthetic://1024" }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        rpc_stream_err.error.unwrap().kind(),
        ErrorKind::UnsupportedMode
    );

    // SSE GET /v1/events
    let mut sse_rx = connect_sse(
        &https_url,
        Some(bearer_token),
        Some(&tls.fingerprint_sha256),
        None,
        &[EventScope::Machine],
    )
    .await
    .expect("SSE connect");
    tokio::time::sleep(Duration::from_millis(50)).await;
    cloud.emit_event(EventPayload::MachineConnectionChanged {
        machine_id: "worker-ws".into(),
        online: true,
    });
    let sse_ev = tokio::time::timeout(Duration::from_secs(3), sse_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        sse_ev.payload,
        EventPayload::MachineConnectionChanged { online: true, .. }
    ));

    // Verify zero leaked relay reservations
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    assert_eq!(cloud.relay.active_relay_pairs_count(), 0);

    let _ = shutdown_tx.send(true);
}

fn find_or_build_stdio_bridge() -> std::path::PathBuf {
    let exe_suffix = std::env::consts::EXE_SUFFIX;
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("target"));
    let candidate = target_dir
        .join("debug")
        .join("examples")
        .join(format!("stdio_bridge{exe_suffix}"));
    if candidate.exists() {
        return candidate;
    }
    let status = std::process::Command::new(env!("CARGO"))
        .args([
            "build",
            "--offline",
            "--locked",
            "--package",
            "sheepcote-transport",
            "--example",
            "stdio_bridge",
        ])
        .status()
        .expect("build stdio_bridge example");
    assert!(status.success(), "failed building stdio_bridge example");
    assert!(
        candidate.exists(),
        "stdio_bridge not found at {}",
        candidate.display()
    );
    candidate
}
