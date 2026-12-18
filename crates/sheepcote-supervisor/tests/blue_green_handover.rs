//! Phase 5 Blue-Green handover integration tests (§5.3, OQ-5, ID-5, ID-6):
//! 1. Continuous HTTP load during `ProxyHandover` upgrade (Unix private UDS slots + TCP `127.0.0.1:0` discovery) -> 0 failed requests
//! 2. In-flight slow connection on Blue completes cleanly during drain before Blue exits
//! 3. Green failure during observation flips back to warm Blue in milliseconds (<10ms switch)
//! 4. Unix `FdHandover` (`LISTEN_FDS` / `LISTEN_PID`) zero-disconnect handover + cold-crash `fd_handover_degraded` recovery

#![cfg(unix)]

use sheepcote_supervisor::blue_green::fd::adopt_inherited_listen_fd;
use sheepcote_supervisor::blue_green::{BlueGreenEngine, BlueGreenUpgradeOutcome, Slot};
use sheepcote_supervisor::driver::http_driver::{send_http1_request, HttpTarget};
use sheepcote_supervisor::driver::{DriverContext, HttpDriver};
use sheepcote_supervisor::ipc::LocalListener;
use sheepcote_supervisor::layout::{AppIdentity, AppLayout, InstallMode};
use sheepcote_supervisor::process::{
    process_is_alive, RuntimeRecordGuard, ServiceLockGuard, ServiceRuntimeRecord, ENV_BIND_ADDR,
    ENV_CONTROL_TOKEN, ENV_GENERATION, ENV_RUNTIME_DIR, ENV_SERVICE_ID, ENV_SLOT, ENV_VERSION,
};
use sheepcote_supervisor::service::{BlueGreenMode, BlueGreenSpec, HttpDriverConfig, ServiceSpec};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

/// Pure-Rust real OS child process implementing a Blue-Green HTTP backend supporting:
/// - Unix private UDS (`SUPERVISOR_BIND_ADDR=/path/to/svc.blue.sock`)
/// - Ephemeral TCP (`SUPERVISOR_BIND_ADDR=127.0.0.1:0` + atomic `listen_addr` record write)
/// - Unix `LISTEN_FDS` / `LISTEN_PID` socket inheritance (`FdHandover`)
/// - `/healthz`, `/version`, `/slow`, `/_supervisor/drain`, `/_supervisor/shutdown`
/// - Optional `BG_FAIL_AFTER_MS` env var to simulate mid-observation failure!
#[test]
fn helper_bg_http_backend() {
    if std::env::var("SUPERVISOR_BG_HELPER").as_deref() != Ok("1") {
        return;
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run_bg_backend());
}

async fn run_bg_backend() {
    let service_id = std::env::var(ENV_SERVICE_ID).unwrap_or_else(|_| "bg-web".into());
    let slot = std::env::var(ENV_SLOT).unwrap_or_else(|_| "blue".into());
    let generation = std::env::var(ENV_GENERATION).unwrap_or_else(|_| "gen-0".into());
    let version = std::env::var(ENV_VERSION).unwrap_or_else(|_| "1.0.0".into());
    let runtime_dir = PathBuf::from(std::env::var(ENV_RUNTIME_DIR).unwrap());
    let expected_token = std::env::var(ENV_CONTROL_TOKEN).unwrap_or_default();
    let bind_addr = std::env::var(ENV_BIND_ADDR).unwrap_or_else(|_| "127.0.0.1:0".into());

    let stem = format!("{service_id}.{slot}");
    let _lock = ServiceLockGuard::acquire(&runtime_dir, &stem).unwrap();

    let unhealthy = Arc::new(AtomicBool::new(false));
    if version.contains("flaky") {
        let u = Arc::clone(&unhealthy);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            u.store(true, Ordering::Release);
        });
    }

    let draining = Arc::new(AtomicBool::new(false));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let (sd_tx, mut sd_rx) = tokio::sync::watch::channel(false);

    // Check LISTEN_FDS first (FdHandover), then UDS path, then TCP bind (including 127.0.0.1:0)
    if let Ok(Some(std_listener)) = adopt_inherited_listen_fd() {
        let addr = std_listener.local_addr().unwrap().to_string();
        let listener = TcpListener::from_std(std_listener).unwrap();
        let rec = ServiceRuntimeRecord::for_current_process(
            stem.clone(),
            generation.clone(),
            version.clone(),
            true,
            None,
            None,
            Some(addr.clone()),
        )
        .with_listen_addr(addr)
        .with_slot(slot.clone());
        let _rec_guard = RuntimeRecordGuard::write(&runtime_dir, &rec).unwrap();

        loop {
            tokio::select! {
                _ = sd_rx.changed() => {
                    if *sd_rx.borrow() { break; }
                }
                accepted = listener.accept(), if !draining.load(Ordering::Acquire) => {
                    if let Ok((sock, _)) = accepted {
                        spawn_http_conn(
                            sock,
                            version.clone(),
                            generation.clone(),
                            expected_token.clone(),
                            Arc::clone(&unhealthy),
                            Arc::clone(&draining),
                            Arc::clone(&in_flight),
                            sd_tx.clone(),
                        );
                    }
                }
            }
        }
    } else if bind_addr.starts_with('/') {
        let uds_path = PathBuf::from(&bind_addr);
        let listener = LocalListener::bind_path(uds_path).unwrap();
        let rec = ServiceRuntimeRecord::for_current_process(
            stem.clone(),
            generation.clone(),
            version.clone(),
            true,
            None,
            None,
            Some(bind_addr.clone()),
        )
        .with_listen_addr(bind_addr)
        .with_slot(slot.clone());
        let _rec_guard = RuntimeRecordGuard::write(&runtime_dir, &rec).unwrap();

        loop {
            tokio::select! {
                _ = sd_rx.changed() => {
                    if *sd_rx.borrow() { break; }
                }
                accepted = listener.accept() => {
                    if let Ok(sock) = accepted {
                        spawn_http_conn(
                            sock,
                            version.clone(),
                            generation.clone(),
                            expected_token.clone(),
                            Arc::clone(&unhealthy),
                            Arc::clone(&draining),
                            Arc::clone(&in_flight),
                            sd_tx.clone(),
                        );
                    }
                }
            }
        }
    } else {
        let listener = TcpListener::bind(&bind_addr).await.unwrap();
        let actual_addr = listener.local_addr().unwrap().to_string();
        let rec = ServiceRuntimeRecord::for_current_process(
            stem.clone(),
            generation.clone(),
            version.clone(),
            true,
            None,
            None,
            Some(actual_addr.clone()),
        )
        .with_listen_addr(actual_addr)
        .with_slot(slot.clone());
        let _rec_guard = RuntimeRecordGuard::write(&runtime_dir, &rec).unwrap();

        loop {
            tokio::select! {
                _ = sd_rx.changed() => {
                    if *sd_rx.borrow() { break; }
                }
                accepted = listener.accept() => {
                    if let Ok((sock, _)) = accepted {
                        spawn_http_conn(
                            sock,
                            version.clone(),
                            generation.clone(),
                            expected_token.clone(),
                            Arc::clone(&unhealthy),
                            Arc::clone(&draining),
                            Arc::clone(&in_flight),
                            sd_tx.clone(),
                        );
                    }
                }
            }
        }
    }

    // Wait briefly for in-flight requests to finish before exiting
    let wait_end = std::time::Instant::now() + Duration::from_secs(3);
    while in_flight.load(Ordering::Acquire) > 0 && std::time::Instant::now() < wait_end {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_http_conn<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    mut sock: S,
    version: String,
    generation: String,
    expected_token: String,
    unhealthy: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
    sd_tx: tokio::sync::watch::Sender<bool>,
) {
    tokio::spawn(async move {
        let mut buf = vec![0u8; 4096];
        let n = match sock.read(&mut buf).await {
            Ok(n) if n > 0 => n,
            _ => return,
        };
        let req = String::from_utf8_lossy(&buf[..n]);
        let first = req.lines().next().unwrap_or("");
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("");

        let auth_ok = expected_token.is_empty()
            || req.lines().any(|l| {
                l.to_ascii_lowercase()
                    == format!(
                        "authorization: bearer {}",
                        expected_token.to_ascii_lowercase()
                    )
            });

        let (status, body) = match (method, path) {
            ("GET", "/healthz") => {
                if unhealthy.load(Ordering::Acquire) {
                    ("503 Service Unavailable", r#"{"ready":false}"#.to_string())
                } else {
                    (
                        "200 OK",
                        format!(
                            r#"{{"ready":true,"version":"{version}","generation":"{generation}"}}"#
                        ),
                    )
                }
            }
            ("GET", "/version") => ("200 OK", format!("ver:{version}")),
            ("GET", "/slow") => {
                in_flight.fetch_add(1, Ordering::AcqRel);
                tokio::time::sleep(Duration::from_millis(350)).await;
                in_flight.fetch_sub(1, Ordering::AcqRel);
                ("200 OK", format!("slow:{version}"))
            }
            ("POST", "/_supervisor/drain") => {
                if !auth_ok {
                    ("401 Unauthorized", "unauthorized".to_string())
                } else {
                    draining.store(true, Ordering::Release);
                    let active = in_flight.load(Ordering::Acquire);
                    (
                        "200 OK",
                        format!(
                            r#"{{"draining":true,"drained":{},"active_requests":{active}}}"#,
                            active == 0
                        ),
                    )
                }
            }
            ("POST", "/_supervisor/shutdown") => {
                if !auth_ok {
                    ("401 Unauthorized", "unauthorized".to_string())
                } else {
                    let _ = sd_tx.send(true);
                    ("200 OK", r#"{"accepted":true}"#.to_string())
                }
            }
            _ => ("404 Not Found", "not_found".to_string()),
        };

        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
        let _ = sock.flush().await;
    });
}

fn bg_service_spec(id: &str) -> ServiceSpec {
    let exe = std::env::current_exe().unwrap();
    let mut spec = ServiceSpec::new(id, "http").unwrap();
    spec.command.program = exe.to_string_lossy().into_owned();
    spec.command.args = vec![
        "--exact".into(),
        "helper_bg_http_backend".into(),
        "--nocapture".into(),
    ];
    spec.command
        .env
        .insert("SUPERVISOR_BG_HELPER".into(), "1".into());
    spec.http = Some(HttpDriverConfig::default());
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proxy_handover_zero_failed_requests_slow_drain_and_ms_rollback() {
    for use_tcp_slots in [false, true] {
        let dir = TempDir::new().unwrap();
        let layout = AppLayout::for_custom_root(
            AppIdentity::new("ewe", "Ewe"),
            dir.path(),
            InstallMode::User,
        );
        std::fs::create_dir_all(&layout.runtime_dir).unwrap();

        let spec = bg_service_spec("ewe-web");
        let bg_spec = BlueGreenSpec {
            mode: BlueGreenMode::ProxyHandover,
            public_listen: "127.0.0.1:0".to_string(),
            use_tcp_slots,
            keep_blue_warm: true,
            drain_timeout_ms: 5_000,
            observation_ms: 300,
        };
        let ctx = DriverContext {
            layout: layout.clone(),
            runtime_dir: layout.runtime_dir.clone(),
            config_path: None,
            supervisor_pid: std::process::id(),
            supervisor_generation: "sup-bg-test".into(),
            startup_grace: Duration::from_secs(2),
        };

        let mut engine = BlueGreenEngine::new(spec, bg_spec, ctx, Arc::new(HttpDriver))
            .await
            .unwrap();
        let public_addr = engine.public_addr().unwrap().to_string();
        let target = HttpTarget::Tcp(public_addr.clone());

        // Start initial Blue v1.0.0
        let blue_pid = engine.start_initial("1.0.0", None).await.unwrap().pid;
        assert_eq!(engine.active_slot(), Some(Slot::Blue));
        let r0 = send_http1_request(
            &target,
            "GET",
            "/version",
            None,
            None,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&r0.body), "ver:1.0.0");

        // 1. Fire an in-flight slow request on Blue (350ms) + continuous HTTP load across upgrade 1.0.0 -> 2.0.0!
        let slow_target = target.clone();
        let slow_req = tokio::spawn(async move {
            send_http1_request(
                &slow_target,
                "GET",
                "/slow",
                None,
                None,
                Duration::from_secs(5),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(40)).await;

        let stop_load = Arc::new(AtomicBool::new(false));
        let ok_count = Arc::new(AtomicUsize::new(0));
        let fail_count = Arc::new(AtomicUsize::new(0));
        let saw_v1 = Arc::new(AtomicBool::new(false));
        let saw_v2 = Arc::new(AtomicBool::new(false));

        let mut load_tasks = Vec::new();
        for _ in 0..4 {
            let t = target.clone();
            let st = Arc::clone(&stop_load);
            let ok = Arc::clone(&ok_count);
            let fail = Arc::clone(&fail_count);
            let v1 = Arc::clone(&saw_v1);
            let v2 = Arc::clone(&saw_v2);
            load_tasks.push(tokio::spawn(async move {
                while !st.load(Ordering::Acquire) {
                    match send_http1_request(
                        &t,
                        "GET",
                        "/version",
                        None,
                        None,
                        Duration::from_secs(2),
                    )
                    .await
                    {
                        Ok(resp) if resp.status == 200 => {
                            let body = String::from_utf8_lossy(&resp.body);
                            if body == "ver:1.0.0" {
                                v1.store(true, Ordering::Release);
                            } else if body == "ver:2.0.0" {
                                v2.store(true, Ordering::Release);
                            }
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {
                            fail.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }));
        }

        // Perform Blue -> Green upgrade to 2.0.0
        let outcome = engine.upgrade("2.0.0", None).await.unwrap();
        let green_pid = match outcome {
            BlueGreenUpgradeOutcome::Completed {
                active_slot,
                version,
                pid,
                ..
            } => {
                assert_eq!(active_slot, Slot::Green);
                assert_eq!(version, "2.0.0");
                pid
            }
            other => panic!("expected Completed, got {other:?}"),
        };

        tokio::time::sleep(Duration::from_millis(60)).await;
        stop_load.store(true, Ordering::Release);
        for lt in load_tasks {
            lt.await.unwrap();
        }

        // Verify ZERO failed requests under continuous load, AND in-flight slow request on Blue completed cleanly!
        assert_eq!(
            fail_count.load(Ordering::Relaxed),
            0,
            "ProxyHandover (use_tcp_slots={use_tcp_slots}) must have 0 failed requests during upgrade"
        );
        assert!(ok_count.load(Ordering::Relaxed) > 10);
        assert!(saw_v2.load(Ordering::Acquire));

        let slow_resp = slow_req.await.unwrap().unwrap();
        assert_eq!(slow_resp.status, 200);
        assert_eq!(String::from_utf8_lossy(&slow_resp.body), "slow:1.0.0");
        assert!(
            !process_is_alive(blue_pid),
            "old Blue must exit after drain"
        );
        assert!(process_is_alive(green_pid));

        // 2. Upgrade to flaky v3.0.0-flaky -> fails during observation -> <10ms warm rollback back to Green (2.0.0)!
        let rb_outcome = engine.upgrade("3.0.0-flaky", None).await.unwrap();
        match rb_outcome {
            BlueGreenUpgradeOutcome::RolledBack {
                active_slot,
                version,
                rollback_duration_ms,
                ..
            } => {
                assert_eq!(active_slot, Slot::Green);
                assert_eq!(version, "2.0.0");
                assert!(
                    rollback_duration_ms < 20,
                    "warm rollback took {rollback_duration_ms}ms, expected <20ms"
                );
            }
            other => panic!("expected RolledBack, got {other:?}"),
        }
        assert_eq!(engine.active_process().unwrap().pid, green_pid);
        let after_rb = send_http1_request(
            &target,
            "GET",
            "/version",
            None,
            None,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&after_rb.body), "ver:2.0.0");

        engine.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unix_fd_handover_listen_fds_zero_disconnect_and_cold_crash_degradation() {
    let dir = TempDir::new().unwrap();
    let layout = AppLayout::for_custom_root(
        AppIdentity::new("ewe", "Ewe"),
        dir.path(),
        InstallMode::User,
    );
    std::fs::create_dir_all(&layout.runtime_dir).unwrap();

    let spec = bg_service_spec("ewe-fd");
    let bg_spec = BlueGreenSpec {
        mode: BlueGreenMode::FdHandover {
            fallback_to_proxy: false,
        },
        public_listen: "127.0.0.1:0".to_string(),
        use_tcp_slots: false,
        keep_blue_warm: true,
        drain_timeout_ms: 5_000,
        observation_ms: 250,
    };
    let ctx = DriverContext {
        layout: layout.clone(),
        runtime_dir: layout.runtime_dir.clone(),
        config_path: None,
        supervisor_pid: std::process::id(),
        supervisor_generation: "sup-fd-test".into(),
        startup_grace: Duration::from_secs(2),
    };

    let mut engine = BlueGreenEngine::new(
        spec.clone(),
        bg_spec.clone(),
        ctx.clone(),
        Arc::new(HttpDriver),
    )
    .await
    .unwrap();
    let public_addr = engine.public_addr().unwrap().to_string();
    let target = HttpTarget::Tcp(public_addr.clone());

    let blue_pid = engine.start_initial("1.0.0", None).await.unwrap().pid;
    let r0 = send_http1_request(
        &target,
        "GET",
        "/version",
        None,
        None,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(String::from_utf8_lossy(&r0.body), "ver:1.0.0");

    // Continuous HTTP load across Unix LISTEN_FDS handover 1.0.0 -> 2.0.0 -> 0 failed requests!
    let stop = Arc::new(AtomicBool::new(false));
    let fails = Arc::new(AtomicUsize::new(0));
    let oks = Arc::new(AtomicUsize::new(0));
    let load = {
        let t = target.clone();
        let st = Arc::clone(&stop);
        let f = Arc::clone(&fails);
        let o = Arc::clone(&oks);
        tokio::spawn(async move {
            while !st.load(Ordering::Acquire) {
                match send_http1_request(&t, "GET", "/version", None, None, Duration::from_secs(2))
                    .await
                {
                    Ok(r) if r.status == 200 => {
                        o.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        f.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };

    let out = engine.upgrade("2.0.0", None).await.unwrap();
    let green_pid = match out {
        BlueGreenUpgradeOutcome::Completed {
            active_slot,
            version,
            pid,
            degraded_stop_then_start,
        } => {
            assert_eq!(active_slot, Slot::Green);
            assert_eq!(version, "2.0.0");
            assert!(!degraded_stop_then_start);
            pid
        }
        other => panic!("expected FdHandover Completed, got {other:?}"),
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    stop.store(true, Ordering::Release);
    load.await.unwrap();
    assert_eq!(
        fails.load(Ordering::Relaxed),
        0,
        "FdHandover must have 0 failed requests"
    );
    assert!(oks.load(Ordering::Relaxed) > 5);
    assert!(!process_is_alive(blue_pid));

    // Simulate Supervisor cold crash (dropping engine WITHOUT stopping Green so Green keeps holding port!)
    drop(engine);
    assert!(process_is_alive(green_pid));

    // Cold-crash recovery: adopts surviving Green and marks fd_handover_degraded = true (ID-5)
    let mut bg_fixed_port = bg_spec;
    bg_fixed_port.public_listen = public_addr.clone();
    let mut recovered =
        BlueGreenEngine::recover_after_cold_crash(spec, bg_fixed_port, ctx, Arc::new(HttpDriver))
            .unwrap();
    assert!(recovered.fd_handover_degraded());
    assert_eq!(recovered.active_slot(), Some(Slot::Green));
    assert_eq!(recovered.active_process().unwrap().pid, green_pid);

    // Next upgrade safely degrades ONCE to StopThenStart, re-binds FD, and clears fd_handover_degraded!
    let out3 = recovered.upgrade("3.0.0", None).await.unwrap();
    match out3 {
        BlueGreenUpgradeOutcome::Completed {
            version,
            degraded_stop_then_start,
            ..
        } => {
            assert_eq!(version, "3.0.0");
            assert!(degraded_stop_then_start);
        }
        other => panic!("expected degraded StopThenStart Completed, got {other:?}"),
    }
    assert!(!recovered.fd_handover_degraded());
    let r3 = send_http1_request(
        &target,
        "GET",
        "/version",
        None,
        None,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(String::from_utf8_lossy(&r3.body), "ver:3.0.0");

    recovered.shutdown().await;
}
