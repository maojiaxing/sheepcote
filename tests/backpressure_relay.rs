//! Backpressure & HoL-blocking isolation gate (`backpressure_relay`).
//!
//! Runs against real `CloudRuntime` + real `WorkerRuntime`: Client A downloads a real file
//! (default `24 MiB` for PR CI, or `200 MiB` via `SHEEPCOTE_BACKPRESSURE_BYTES=209715200`)
//! through `shaper.rs` (`10 Mbps` / `50 ms` RTT), while Client B executes concurrent control
//! RPCs (`system.status`, `agent.list`, `machine.exec`) over the SAME Cloud <-> Worker tunnel.

mod common;

use common::shaper::spawn_shaped_proxy;
use common::stub_services::ClientStubHandler;
use common::{generate_test_ssh_key, generate_test_tls, sha256_hex};
use serde_json::json;
use sheepcote_core::config::{BootstrapPrincipal, CloudConfig, WorkerConfig};
use sheepcote_core::ports::{NamespaceAccess, PrincipalRecord};
use sheepcote_proto::frame::{FrameKind, INITIAL_CHANNEL_CREDIT};
use sheepcote_proto::methods::FeatureFlag;
use sheepcote_proto::rpc::ErrorKind;
use sheepcote_runtime::{
    spawn_framed_session, CloudRuntime, SessionConfig, SessionRegistry, WorkerRuntime,
    RELAY_RESERVATION_PER_CHANNEL,
};
use sheepcote_transport::http::client::{connect_ws_direct, connect_ws_tunnel};
use sheepcote_transport::http::server::{build_tls_server_config_der, serve_https, HttpAppState};
use sheepcote_transport::install_ring_crypto_provider;
use sheepcote_transport::ssh::client::connect_ssh_direct;
use sheepcote_transport::ssh::server::{host_key_fingerprint, serve_ssh};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backpressure_slow_reader_isolation_p95_and_abrupt_disconnect_cleanup() {
    install_ring_crypto_provider();

    let download_bytes: usize = std::env::var("SHEEPCOTE_BACKPRESSURE_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(24 * 1024 * 1024);

    let cloud_dir = TempDir::new().unwrap();
    let worker_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();

    // Write real file on worker disk for `filesystem.download_begin`
    let big_file = work_root.path().join("payload.bin");
    let mut file_bytes = vec![0x5Au8; download_bytes];
    for (i, b) in file_bytes.iter_mut().enumerate().step_by(4096) {
        *b = (i % 251) as u8;
    }
    let expected_sha = sha256_hex(&file_bytes);
    std::fs::write(&big_file, &file_bytes).unwrap();
    drop(file_bytes);

    let (cloud_ssh_host_key, _) = generate_test_ssh_key();
    let cloud_ssh_fp = host_key_fingerprint(&cloud_ssh_host_key);
    let tls = generate_test_tls();

    let (client_ssh_key, client_ssh_fp) = generate_test_ssh_key();
    let bearer_token = "backpressure-admin-token-32bytes";

    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".to_string(), NamespaceAccess::ReadWrite);
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: cloud_dir.path().to_path_buf(),
            rpc_rate_limit_per_principal_min: 5000, // allow high-frequency Client B probe loop
            bootstrap_principals: vec![BootstrapPrincipal {
                id: "admin".into(),
                owner_user_id: None,
                roles: vec!["admin".into()],
                pubkey_fingerprints: vec![client_ssh_fp],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![sha256_hex(bearer_token.as_bytes())],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: admin_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            }],
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let ssh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ssh_addr = ssh_listener.local_addr().unwrap();
    let h_c = Arc::clone(&cloud);
    let sd = shutdown_rx.clone();
    tokio::spawn(async move {
        let _ = serve_ssh(ssh_listener, cloud_ssh_host_key, h_c.clone(), h_c, sd).await;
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
    tokio::spawn(async move {
        let _ = serve_https(https_listener, tls_cfg, app_state, sd).await;
    });

    tokio::time::sleep(Duration::from_millis(80)).await;

    // Shaped TCP proxy: 10 Mbps (1.25 MB/s) + 25 ms each way (50 ms RTT)
    let (shaped_https_addr, shaper_task) =
        spawn_shaped_proxy(https_addr, 1_250_000, Duration::from_millis(25)).await;

    // Connect real WorkerRuntime via WebSocket Reverse Tunnel
    let worker_rt = WorkerRuntime::new(
        "linux-worker".into(),
        WorkerConfig {
            state_dir: worker_dir.path().to_path_buf(),
            machine_allowed_roots: vec![work_root.path().to_path_buf()],
            allowed_exec_prefixes: vec![vec!["echo".into()]],
            ..WorkerConfig::default()
        },
        None,
        None,
    )
    .unwrap();
    let w_transport = connect_ws_tunnel(
        &format!("https://{https_addr}"),
        "linux-worker",
        bearer_token,
        Some(&tls.fingerprint_sha256),
    )
    .await
    .expect("worker reverse tunnel");
    let worker_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        w_transport,
        worker_rt.clone(),
        worker_rt.registry.clone(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    worker_rt.bind_upstream_session(worker_sess.clone());
    let reg = worker_sess
        .call_rpc(
            "machine.register_tunnel",
            json!({
                "machine_id": "linux-worker",
                "capabilities": [FeatureFlag::FramedBinary],
                "os": "linux",
                "active_terminal_ids": []
            }),
        )
        .await
        .unwrap();
    assert!(reg.error.is_none());

    // Client A over shaped proxy
    let client_a_t = connect_ws_direct(
        &format!("https://{shaped_https_addr}"),
        Some(bearer_token),
        Some(&tls.fingerprint_sha256),
        None,
    )
    .await
    .unwrap();
    let client_a = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_a_t,
        Arc::new(ClientStubHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // Client B over SSH hitting the SAME Cloud <-> Worker tunnel
    let client_b_t = connect_ssh_direct(
        &format!("ssh://{ssh_addr}"),
        "admin",
        client_ssh_key,
        Some(&cloud_ssh_fp),
    )
    .await
    .unwrap();
    let client_b = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_b_t,
        Arc::new(ClientStubHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let big_path_str = big_file.to_string_lossy().to_string();
    let dl_begin = client_a
        .call_rpc(
            "filesystem.download_begin",
            json!({ "machine": "linux-worker", "path": big_path_str }),
        )
        .await
        .unwrap();
    assert!(
        dl_begin.error.is_none(),
        "dl_begin err: {:?}",
        dl_begin.error
    );
    let dl_ch = dl_begin.result.unwrap()["channel"].as_u64().unwrap() as u32;
    let mut dl_rx = client_a.register_channel(dl_ch, 32);

    assert_eq!(cloud.relay.reserved_bytes(), RELAY_RESERVATION_PER_CHANNEL);

    let done_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_b = Arc::clone(&done_flag);
    let cloud_b = Arc::clone(&cloud);
    let client_b_task = tokio::spawn(async move {
        let mut count = 0usize;
        while !done_b.load(std::sync::atomic::Ordering::Relaxed) {
            let s = client_b.call_rpc("system.status", json!({})).await.unwrap();
            assert!(s.error.is_none());
            let al = client_b.call_rpc("agent.list", json!({})).await.unwrap();
            assert!(al.error.is_none());
            let ex = client_b
                .call_rpc(
                    "machine.exec",
                    json!({ "machine": "linux-worker", "argv": ["echo", "ok"] }),
                )
                .await
                .unwrap();
            assert!(ex.error.is_none());
            assert!(cloud_b.relay.reserved_bytes() <= 128 * 1024 * 1024);
            count += 1;
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        count
    });

    let mut total_received = 0usize;
    let mut hasher = sha2::Sha256::new();
    use sha2::Digest;
    let mut close_sha = None;

    while let Some(frame) = dl_rx.recv().await {
        match frame.kind {
            FrameKind::Data => {
                hasher.update(&frame.payload);
                total_received += frame.payload.len();
                client_a.send_credit(dl_ch, frame.payload.len() as u32);
            }
            FrameKind::Close => {
                close_sha = frame.parse_close().unwrap().and_then(|c| c.sha256);
                break;
            }
            _ => {}
        }
    }

    done_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    let client_b_iters = client_b_task.await.unwrap();

    assert_eq!(total_received, download_bytes);
    assert_eq!(close_sha.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(hex::encode(hasher.finalize()), expected_sha);

    let mut cloud_lats = cloud.forward_latencies_us();
    cloud_lats.sort_unstable();
    assert!(!cloud_lats.is_empty());
    let p95_ms = (cloud_lats[(cloud_lats.len() * 95) / 100] as f64) / 1000.0;
    println!(
        "backpressure_relay(real services): downloaded={} MiB forward_samples={} cloud_forward_p95={:.2}ms client_b_iters={}",
        download_bytes / (1024 * 1024),
        cloud_lats.len(),
        p95_ms,
        client_b_iters
    );
    let max_p95_ms: f64 = std::env::var("SHEEPCOTE_BACKPRESSURE_MAX_P95_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(250.0);
    assert!(
        p95_ms < max_p95_ms,
        "Cloud internal forwarding P95 {:.2}ms exceeded {:.0} ms budget",
        p95_ms,
        max_p95_ms
    );

    // Verify global relay cap (`Busy`) + abrupt Client A disconnect RAII cleanup
    cloud
        .relay
        .update_global_limit(2 * INITIAL_CHANNEL_CREDIT as u64);
    let c1 = client_a
        .call_rpc(
            "filesystem.download_begin",
            json!({ "machine": "linux-worker", "path": big_path_str }),
        )
        .await
        .unwrap();
    assert!(c1.error.is_none());
    let c2 = client_a
        .call_rpc(
            "filesystem.download_begin",
            json!({ "machine": "linux-worker", "path": big_path_str }),
        )
        .await
        .unwrap();
    assert!(c2.error.is_none());
    let c3 = client_a
        .call_rpc(
            "filesystem.download_begin",
            json!({ "machine": "linux-worker", "path": big_path_str }),
        )
        .await
        .unwrap();
    assert_eq!(c3.error.unwrap().kind(), ErrorKind::Busy);

    client_a.close();
    let deadline = Instant::now() + Duration::from_secs(5);
    while cloud.relay.reserved_bytes() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    assert_eq!(cloud.relay.active_relay_pairs_count(), 0);
    assert_eq!(cloud.relay.active_tunnels_count(), 1);

    shaper_task.abort();
    let _ = shutdown_tx.send(true);
}
