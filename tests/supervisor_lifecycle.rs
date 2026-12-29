//! Real-process end-to-end acceptance tests for Supervisor, Launcher, Standalone local registration,
//! process adoption, `holder.ensure` coalescing, idle exit, and signed Runtime updates & rollback (§9).

#![cfg(unix)]

mod common;

use ed25519_dalek::{Signer, SigningKey};
use serde_json::{json, Value};
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest, RpcResponse};
use sheepcote_runtime::supervisor::daemon::{run_supervisor_daemon, SupervisorDaemonOptions};
use sheepcote_runtime::supervisor::update::{
    current_target_triple, sha256_file_hex, ReleaseArtifact, ReleaseManifest, TrustedReleaseKeys,
};
use sheepcote_runtime::supervisor::{
    InstallMode, ManagedService, ServiceState, ShutdownIntent, StandardPaths, SupervisorClient,
    UpdateStartParams, VersionState, RUNTIME_BIN_NAME,
};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn call_local_endpoint(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    method: &str,
    params: Value,
) -> RpcResponse {
    let stream = LocalStream::connect_in_dir(runtime_dir, kind)
        .await
        .expect("connect local endpoint");
    let (r, mut w) = tokio::io::split(stream);
    let req = RpcRequest::new(RpcId::Number(1), method, params);
    let mut line = serde_json::to_vec(&req).unwrap();
    line.push(b'\n');
    w.write_all(&line).await.unwrap();
    w.flush().await.unwrap();
    let mut reader = BufReader::new(r);
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).await.unwrap();
    match RpcMessage::parse_slice(resp_line.trim().as_bytes()).unwrap() {
        RpcMessage::Response(resp) => resp,
        other => panic!("expected RpcResponse, got {other:?}"),
    }
}

fn pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        if let Some(rparen) = stat.rfind(')') {
            let state = stat[rparen + 1..].trim_start().chars().next();
            if matches!(state, Some('Z' | 'X' | 'x')) {
                return false;
            }
        }
    }
    unsafe { nix::libc::kill(pid as i32, 0) == 0 }
}

fn kill_pid_if_alive(pid: u32) {
    if pid > 0 {
        unsafe {
            let _ = nix::libc::kill(pid as i32, nix::libc::SIGKILL);
        }
    }
}

fn setup_versioned_runtime(paths: &StandardPaths, version: &str, src_bin: &Path) -> PathBuf {
    let vdir = paths.versions_dir().join(version);
    std::fs::create_dir_all(&vdir).unwrap();
    let dst = vdir.join(RUNTIME_BIN_NAME);
    std::fs::copy(src_bin, &dst).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o755)).unwrap();
    dst
}

fn write_test_config(
    paths: &StandardPaths,
    cloud_enabled: bool,
    worker_enabled: bool,
    work_root: &Path,
) {
    let content = format!(
        r#"[cloud]
enabled = {cloud_enabled}
ssh_listen = "127.0.0.1:0"
http_listen = "127.0.0.1:0"
state_dir = "{cloud_dir}"
ssh_host_key = "{cloud_dir}/ssh_host_ed25519"

[worker]
enabled = {worker_enabled}
state_dir = "{worker_dir}"
machine_allowed_roots = ["{work_root}"]
allowed_exec_prefixes = [["sh"], ["echo"], ["sleep"]]

[update]
mode = "notify"
check_interval = "24h"
drain_timeout = "10s"
"#,
        cloud_dir = paths.cloud_data_dir.display(),
        worker_dir = paths.worker_data_dir.display(),
        work_root = work_root.display(),
    );
    std::fs::write(&paths.config_file, content).unwrap();
}

async fn wait_supervisor_ready(client: &SupervisorClient) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if client.status().await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for Supervisor readiness");
}

#[test]
fn launcher_real_binary_validates_install_path_state_json_and_execs_runtime() {
    let launcher_src = common::launcher_bin();
    let runtime_src = common::runtime_bin();
    let dir = TempDir::new().unwrap();

    // 1. Running Launcher from an unrecognized path MUST fail clearly
    let bad_path = dir.path().join("random-sheepcote");
    std::fs::copy(&launcher_src, &bad_path).unwrap();
    let out = Command::new(&bad_path)
        .env("HOME", dir.path())
        .arg("--version")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("unrecognized installation path"),
        "unexpected stderr: {stderr}"
    );

    // 2. Install Launcher at standard user location `$HOME/.local/bin/sheepcote`
    let bin_dir = dir.path().join(".local/bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let installed_launcher = bin_dir.join("sheepcote");
    std::fs::copy(&launcher_src, &installed_launcher).unwrap();

    let data_home = dir.path().join("xdg-data");
    let runtime_root = common::user_launcher_runtime_root(dir.path(), &data_home);
    std::fs::create_dir_all(&runtime_root).unwrap();

    // Missing state.json -> error
    let out_missing = Command::new(&installed_launcher)
        .env("HOME", dir.path())
        .env("XDG_DATA_HOME", &data_home)
        .arg("--version")
        .output()
        .unwrap();
    assert!(!out_missing.status.success());
    assert!(String::from_utf8_lossy(&out_missing.stderr).contains("state.json"));

    // Corrupt state.json -> error
    std::fs::write(runtime_root.join("state.json"), b"not-json").unwrap();
    let out_corrupt = Command::new(&installed_launcher)
        .env("HOME", dir.path())
        .env("XDG_DATA_HOME", &data_home)
        .arg("--version")
        .output()
        .unwrap();
    assert!(!out_corrupt.status.success());
    assert!(
        String::from_utf8_lossy(&out_corrupt.stderr).contains("corrupt state.json"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&out_corrupt.stderr)
    );

    // Valid state.json + real Runtime binary -> transparent exec!
    let vdir = runtime_root.join("versions/1.0.0");
    std::fs::create_dir_all(&vdir).unwrap();
    std::fs::copy(&runtime_src, vdir.join(RUNTIME_BIN_NAME)).unwrap();
    std::fs::write(
        runtime_root.join("state.json"),
        r#"{"current":"1.0.0","unknown_future":123}"#,
    )
    .unwrap();

    let out_ok = Command::new(&installed_launcher)
        .env("HOME", dir.path())
        .env("XDG_DATA_HOME", &data_home)
        .args(["schema", "--namespace", "system"])
        .output()
        .unwrap();
    assert!(
        out_ok.status.success(),
        "launcher exec failed: {}",
        String::from_utf8_lossy(&out_ok.stderr)
    );
    let stdout = String::from_utf8_lossy(&out_ok.stdout);
    assert!(stdout.contains("\"system.hello\""));
    assert!(stdout.contains("\"system.drain\""));
}

#[tokio::test]
async fn supervisor_four_enabled_combos_and_standalone_local_registration() {
    let runtime_src = common::runtime_bin();

    for (cloud_en, worker_en) in [(false, false), (true, false), (false, true), (true, true)] {
        let dir = TempDir::new().unwrap();
        let work_root = dir.path().join("work");
        std::fs::create_dir_all(&work_root).unwrap();
        let paths = StandardPaths::for_custom_root(dir.path(), InstallMode::User);
        setup_versioned_runtime(&paths, "1.0.0", &runtime_src);
        VersionState {
            current: "1.0.0".into(),
            previous: None,
        }
        .write_atomic(&paths.state_json_path())
        .unwrap();
        write_test_config(&paths, cloud_en, worker_en, &work_root);

        let mut opts =
            SupervisorDaemonOptions::for_paths(paths.clone(), Some(paths.config_file.clone()));
        opts.check_cross_deployment = false;
        opts.allow_in_place_exec = false;
        opts.running_version = "1.0.0".into();

        let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
        let sup_task = tokio::spawn(run_supervisor_daemon(opts, sd_rx));
        let client = SupervisorClient::new(paths.runtime_dir.clone());
        wait_supervisor_ready(&client).await;

        let st = client.status().await.unwrap();
        assert_eq!(
            st.holder.state,
            ServiceState::Stopped,
            "Holder must NOT be pre-started"
        );
        assert!(st.holder.pid.is_none());

        let cloud_st = &st.services["cloud"];
        let worker_st = &st.services["worker"];
        assert_eq!(cloud_st.enabled, cloud_en);
        assert_eq!(worker_st.enabled, worker_en);
        assert_eq!(
            cloud_st.state == ServiceState::Running,
            cloud_en,
            "combo ({cloud_en},{worker_en}) cloud state={:?}",
            cloud_st.state
        );
        assert_eq!(
            worker_st.state == ServiceState::Running,
            worker_en,
            "combo ({cloud_en},{worker_en}) worker state={:?}",
            worker_st.state
        );

        if cloud_en && worker_en {
            // Standalone: Cloud and Worker MUST be distinct OS processes!
            assert_ne!(cloud_st.pid, worker_st.pid);
            // Wait for local Worker registration as `machine_id = "local"` over cloud.sock
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut local_ready = false;
            while Instant::now() < deadline {
                let resp = call_local_endpoint(
                    &paths.runtime_dir,
                    LocalEndpointKind::CloudRpc,
                    "system.status",
                    json!({}),
                )
                .await;
                if resp
                    .result
                    .as_ref()
                    .and_then(|v| v.get("local_route_ready"))
                    .and_then(Value::as_bool)
                    == Some(true)
                {
                    local_ready = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            assert!(
                local_ready,
                "Standalone local worker did not register on Cloud"
            );
        }

        let _ = client
            .stop(Some("stop-combo".into()), Some(ShutdownIntent::Stop))
            .await;
        let _ = sd_tx.send(true);
        let _ = sup_task.await;
    }
}

#[tokio::test]
async fn supervisor_adoption_security_guards_crash_restart_and_holder_survival() {
    let runtime_src = common::runtime_bin();
    let dir = TempDir::new().unwrap();
    let work_root = dir.path().join("work");
    std::fs::create_dir_all(&work_root).unwrap();
    let paths = StandardPaths::for_custom_root(dir.path(), InstallMode::User);
    setup_versioned_runtime(&paths, "1.0.0", &runtime_src);
    VersionState {
        current: "1.0.0".into(),
        previous: None,
    }
    .write_atomic(&paths.state_json_path())
    .unwrap();
    write_test_config(&paths, true, true, &work_root);

    let mut opts =
        SupervisorDaemonOptions::for_paths(paths.clone(), Some(paths.config_file.clone()));
    opts.check_cross_deployment = false;
    opts.allow_in_place_exec = false;
    opts.running_version = "1.0.0".into();

    let (sd_tx1, sd_rx1) = tokio::sync::watch::channel(false);
    let sup_task1 = tokio::spawn(run_supervisor_daemon(opts.clone(), sd_rx1));
    let client = SupervisorClient::new(paths.runtime_dir.clone());
    wait_supervisor_ready(&client).await;

    // Wait for Standalone local route
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let r = call_local_endpoint(
            &paths.runtime_dir,
            LocalEndpointKind::CloudRpc,
            "system.status",
            json!({}),
        )
        .await;
        if r.result
            .as_ref()
            .and_then(|v| v.get("local_route_ready"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // 1. Security guard: non-Worker caller calling `holder.ensure` MUST be rejected (§4.1)
    assert!(
        client.holder_ensure(None).await.is_err(),
        "non-Worker caller must not be allowed to call holder.ensure"
    );

    // 2. Security guard: non-Supervisor caller calling `system.drain`/`system.shutdown` MUST be rejected (§4.1)
    let bad_drain = call_local_endpoint(
        &paths.runtime_dir,
        LocalEndpointKind::WorkerRpc,
        "system.drain",
        json!({}),
    )
    .await;
    assert!(
        bad_drain.error.is_some(),
        "non-Supervisor caller must be forbidden from system.drain"
    );

    // 3. Spawn a live PTY through Cloud -> Standalone Worker -> Supervisor `holder.ensure` -> Holder!
    let run_resp = call_local_endpoint(
        &paths.runtime_dir,
        LocalEndpointKind::CloudRpc,
        "terminal.run",
        json!({ "argv": ["sh", "-c", "echo SUP_PTY_READY; while true; do sleep 1; done"] }),
    )
    .await;
    assert!(
        run_resp.error.is_none(),
        "terminal.run failed: {:?}",
        run_resp.error
    );
    let pty_pid = run_resp.result.as_ref().unwrap()["pid"].as_u64().unwrap() as u32;
    assert!(pty_pid > 0 && pid_alive(pty_pid));

    let st1 = client.status().await.unwrap();
    let cloud_pid1 = st1.services["cloud"].pid.unwrap();
    let worker_pid1 = st1.services["worker"].pid.unwrap();
    let holder_pid1 = st1.holder.pid.unwrap();
    assert!(pid_alive(holder_pid1));

    // 4. Operation ID idempotency: same ID+params succeeds; same ID+different params fails (§4.1)
    let r1 = client
        .service_start(ManagedService::Worker, Some("idem-1".into()))
        .await
        .unwrap();
    let r2 = client
        .service_start(ManagedService::Worker, Some("idem-1".into()))
        .await
        .unwrap();
    assert_eq!(r1.operation_id, r2.operation_id);
    assert!(
        client
            .service_stop(ManagedService::Worker, Some("idem-1".into()))
            .await
            .is_err(),
        "reusing operation_id with different method/params must be rejected"
    );

    // 5. Supervisor handoff/restart (Upgrade intent) -> NEW Supervisor MUST adopt ALL PIDs unchanged! (§3.1, §3.2)
    client
        .stop(Some("handoff-1".into()), Some(ShutdownIntent::Upgrade))
        .await
        .unwrap();
    let _ = sd_tx1.send(true);
    let _ = sup_task1.await;

    // Verify all 3 processes + PTY survived Supervisor exit
    assert!(pid_alive(cloud_pid1));
    assert!(pid_alive(worker_pid1));
    assert!(pid_alive(holder_pid1));
    assert!(pid_alive(pty_pid));

    let (sd_tx2, sd_rx2) = tokio::sync::watch::channel(false);
    let sup_task2 = tokio::spawn(run_supervisor_daemon(opts, sd_rx2));
    wait_supervisor_ready(&client).await;

    let st2 = client.status().await.unwrap();
    assert_eq!(
        st2.services["cloud"].pid,
        Some(cloud_pid1),
        "Cloud PID must be preserved on adoption"
    );
    assert_eq!(
        st2.services["worker"].pid,
        Some(worker_pid1),
        "Worker PID must be preserved on adoption"
    );
    assert_eq!(
        st2.holder.pid,
        Some(holder_pid1),
        "Holder PID must be preserved on adoption"
    );

    // 6. Unexpected Worker crash -> Supervisor restarts Worker automatically while Cloud & Holder stay untouched!
    kill_pid_if_alive(worker_pid1);
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut restarted_pid = None;
    while Instant::now() < deadline {
        if let Ok(st) = client.status().await {
            if st.services["worker"].state == ServiceState::Running {
                if let Some(pid) = st.services["worker"].pid {
                    if pid != worker_pid1 {
                        restarted_pid = Some(pid);
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let worker_pid2 = restarted_pid.expect("Supervisor did not auto-restart crashed Worker");
    assert_ne!(worker_pid2, worker_pid1);
    let st3 = client.status().await.unwrap();
    assert_eq!(st3.services["cloud"].pid, Some(cloud_pid1));
    assert_eq!(st3.holder.pid, Some(holder_pid1));
    assert!(pid_alive(pty_pid));

    // 7. `supervisor.stop` stops Worker & Cloud, but leaves Holder + live PTY ALIVE (§3.3)
    client
        .stop(Some("stop-node".into()), Some(ShutdownIntent::Stop))
        .await
        .unwrap();
    let _ = sd_tx2.send(true);
    let _ = sup_task2.await;

    assert!(!pid_alive(cloud_pid1), "Cloud must exit on supervisor stop");
    assert!(
        !pid_alive(worker_pid2),
        "Worker must exit on supervisor stop"
    );
    assert!(
        pid_alive(holder_pid1),
        "Holder MUST survive supervisor stop"
    );
    assert!(pid_alive(pty_pid), "Live PTY MUST survive supervisor stop");

    // Cleanup surviving test holder + shell
    kill_pid_if_alive(pty_pid);
    kill_pid_if_alive(holder_pid1);
}

#[tokio::test]
async fn supervisor_signed_update_preserves_pty_and_auto_rolls_back_broken_candidate() {
    let runtime_src = common::runtime_bin();
    let dir = TempDir::new().unwrap();
    let work_root = dir.path().join("work");
    std::fs::create_dir_all(&work_root).unwrap();
    let paths = StandardPaths::for_custom_root(dir.path(), InstallMode::User);
    setup_versioned_runtime(&paths, "1.0.0", &runtime_src);
    VersionState {
        current: "1.0.0".into(),
        previous: None,
    }
    .write_atomic(&paths.state_json_path())
    .unwrap();
    write_test_config(&paths, true, true, &work_root);

    let signing_key = SigningKey::from_bytes(&[99u8; 32]);
    let mut release_keys = TrustedReleaseKeys::empty();
    release_keys.insert_key("test-rel-1", signing_key.verifying_key().to_bytes());

    let mut opts =
        SupervisorDaemonOptions::for_paths(paths.clone(), Some(paths.config_file.clone()));
    opts.check_cross_deployment = false;
    opts.allow_in_place_exec = false;
    opts.running_version = "1.0.0".into();
    opts.release_keys = release_keys;
    opts.observation_duration_ms = 600; // fast deterministic observation window for test

    let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let sup_task = tokio::spawn(run_supervisor_daemon(opts, sd_rx));
    let client = SupervisorClient::new(paths.runtime_dir.clone());
    wait_supervisor_ready(&client).await;

    // Wait for local Worker registration
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let r = call_local_endpoint(
            &paths.runtime_dir,
            LocalEndpointKind::CloudRpc,
            "system.status",
            json!({}),
        )
        .await;
        if r.result
            .as_ref()
            .and_then(|v| v.get("local_route_ready"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Spawn live PTY before updating
    let run_resp = call_local_endpoint(
        &paths.runtime_dir,
        LocalEndpointKind::CloudRpc,
        "terminal.run",
        json!({ "argv": ["sh", "-c", "echo PRE_UPDATE_SHELL; while true; do sleep 1; done"] }),
    )
    .await;
    assert!(run_resp.error.is_none(), "{:?}", run_resp.error);
    let terminal_id = run_resp.result.as_ref().unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();
    let pty_pid = run_resp.result.as_ref().unwrap()["pid"].as_u64().unwrap() as u32;
    let holder_pid_before = client.status().await.unwrap().holder.pid.unwrap();

    // Helper to stage a signed candidate inside `<runtime_root>/staging/<ver>/`
    let stage_candidate = |ver: &str, bin_src: &Path, tamper_sig: bool| -> PathBuf {
        let sdir = paths.staging_dir().join(ver);
        std::fs::create_dir_all(&sdir).unwrap();
        let sbin = sdir.join(RUNTIME_BIN_NAME);
        std::fs::copy(bin_src, &sbin).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&sbin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let bin_sha = sha256_file_hex(&sbin).unwrap();
        let manifest = ReleaseManifest {
            version: ver.into(),
            key_id: "test-rel-1".into(),
            min_supervisor_version: "1.0.0".into(),
            holder_protocol_version: 1,
            cloud_schema_version: Some(2),
            min_rollback_schema_version: Some(2),
            artifacts: vec![ReleaseArtifact {
                target: current_target_triple().into(),
                file: format!("sheepcote-{ver}.tar.gz"),
                size: 0,
                sha256: String::new(),
                runtime_sha256: bin_sha,
            }],
        };
        let raw = serde_json::to_vec_pretty(&manifest).unwrap();
        let mut sig = signing_key.sign(&raw).to_bytes().to_vec();
        if tamper_sig {
            sig[0] ^= 0xFF;
        }
        std::fs::write(sdir.join("manifest.json"), &raw).unwrap();
        std::fs::write(sdir.join("manifest.sig"), &sig).unwrap();
        sdir
    };

    // 1. Tampered signature MUST be rejected before drain
    let bad_sig_dir = stage_candidate("1.0.9", &runtime_src, true);
    assert!(
        client
            .update_start(&UpdateStartParams {
                operation_id: Some("upd-bad-sig".into()),
                version: Some("1.0.9".into()),
                staged_dir: Some(bad_sig_dir.display().to_string()),
                manifest_path: None,
                signature_path: None,
            })
            .await
            .is_err(),
        "tampered signature must be rejected"
    );

    // 2. Valid signed `1.1.0` update commits cleanly while preserving Holder & live PTY!
    let good_dir = stage_candidate("1.1.0", &runtime_src, false);
    let acc = client
        .update_start(&UpdateStartParams {
            operation_id: Some("upd-1.1.0".into()),
            version: Some("1.1.0".into()),
            staged_dir: Some(good_dir.display().to_string()),
            manifest_path: None,
            signature_path: None,
        })
        .await
        .unwrap();
    assert!(acc.accepted);

    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let ust = client.update_status().await.unwrap();
        if !ust.active {
            assert!(
                ust.last_error.is_none(),
                "1.1.0 update unexpectedly failed: {:?}",
                ust.last_error
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for 1.1.0 update"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let state_after = VersionState::read_file(&paths.state_json_path()).unwrap();
    assert_eq!(state_after.current, "1.1.0");
    assert_eq!(state_after.previous.as_deref(), Some("1.0.0"));

    let st_after = client.status().await.unwrap();
    assert_eq!(
        st_after.services["cloud"].running_version.as_deref(),
        Some("1.1.0")
    );
    assert_eq!(
        st_after.services["worker"].running_version.as_deref(),
        Some("1.1.0")
    );
    assert_eq!(
        st_after.holder.pid,
        Some(holder_pid_before),
        "Holder PID must NOT change during update"
    );
    assert!(pid_alive(pty_pid), "Live PTY PID must survive update");

    // Verify recovered terminal is visible on the updated Worker!
    let list_resp = call_local_endpoint(
        &paths.runtime_dir,
        LocalEndpointKind::WorkerRpc,
        "terminal.list",
        json!({}),
    )
    .await;
    let items = list_resp.result.unwrap()["items"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        items.iter().any(|t| t["terminal_id"] == terminal_id),
        "updated Worker must recover existing PTY from surviving Holder"
    );

    // 3. Broken signed `1.2.0` candidate (exits immediately) -> MUST automatically roll back to `1.1.0`!
    let broken_script = dir.path().join("broken-runtime");
    std::fs::write(&broken_script, b"#!/bin/sh\nexit 1\n").unwrap();
    let broken_dir = stage_candidate("1.2.0", &broken_script, false);
    let acc2 = client
        .update_start(&UpdateStartParams {
            operation_id: Some("upd-1.2.0-broken".into()),
            version: Some("1.2.0".into()),
            staged_dir: Some(broken_dir.display().to_string()),
            manifest_path: None,
            signature_path: None,
        })
        .await
        .unwrap();
    assert!(acc2.accepted);

    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let ust = client.update_status().await.unwrap();
        if !ust.active {
            assert!(
                ust.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("rolled back")),
                "expected automatic rollback, got: {ust:?}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for rollback");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let state_rb = VersionState::read_file(&paths.state_json_path()).unwrap();
    assert_eq!(
        state_rb.current, "1.1.0",
        "state.json must remain at 1.1.0 after rollback"
    );
    let st_rb = client.status().await.unwrap();
    assert_eq!(
        st_rb.services["cloud"].running_version.as_deref(),
        Some("1.1.0")
    );
    assert_eq!(
        st_rb.services["worker"].running_version.as_deref(),
        Some("1.1.0")
    );
    assert_eq!(
        st_rb.holder.pid,
        Some(holder_pid_before),
        "Holder must stay alive through rollback"
    );
    assert!(
        pid_alive(pty_pid),
        "Live PTY must stay alive through rollback"
    );

    let _ = client
        .stop(Some("cleanup-stop".into()), Some(ShutdownIntent::Stop))
        .await;
    let _ = sd_tx.send(true);
    let _ = sup_task.await;
    kill_pid_if_alive(pty_pid);
    kill_pid_if_alive(holder_pid_before);
}

#[tokio::test]
async fn holder_exits_after_idle_timeout_and_supervisor_does_not_auto_restart_it() {
    let runtime_src = common::runtime_bin();
    let dir = TempDir::new().unwrap();
    let work_root = dir.path().join("work");
    std::fs::create_dir_all(&work_root).unwrap();
    let paths = StandardPaths::for_custom_root(dir.path(), InstallMode::User);
    setup_versioned_runtime(&paths, "1.0.0", &runtime_src);
    VersionState {
        current: "1.0.0".into(),
        previous: None,
    }
    .write_atomic(&paths.state_json_path())
    .unwrap();
    write_test_config(&paths, false, true, &work_root);

    let mut opts =
        SupervisorDaemonOptions::for_paths(paths.clone(), Some(paths.config_file.clone()));
    opts.check_cross_deployment = false;
    opts.allow_in_place_exec = false;
    opts.running_version = "1.0.0".into();
    opts.holder_idle_timeout_ms = Some(350);

    let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let sup_task = tokio::spawn(run_supervisor_daemon(opts, sd_rx));
    let client = SupervisorClient::new(paths.runtime_dir.clone());
    wait_supervisor_ready(&client).await;

    // Initially no Holder exists
    assert_eq!(
        client.status().await.unwrap().holder.state,
        ServiceState::Stopped
    );

    // Run a short-lived PTY command on Worker -> triggers `holder.ensure` -> Holder starts
    let run_resp = call_local_endpoint(
        &paths.runtime_dir,
        LocalEndpointKind::WorkerRpc,
        "terminal.run",
        json!({ "argv": ["sh", "-c", "echo QUICK_DONE"] }),
    )
    .await;
    assert!(run_resp.error.is_none(), "{:?}", run_resp.error);

    let holder_pid = client
        .status()
        .await
        .unwrap()
        .holder
        .pid
        .expect("Holder should be running after terminal.run");

    // Once the short command exits and 350ms idle window elapses, Holder exits naturally and MUST NOT be restarted!
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        if client.status().await.unwrap().holder.state == ServiceState::Stopped
            && !pid_alive(holder_pid)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert_eq!(
        client.status().await.unwrap().holder.state,
        ServiceState::Stopped
    );
    assert!(!pid_alive(holder_pid));

    // Confirm Supervisor does NOT auto-restart the idle-exited Holder
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        client.status().await.unwrap().holder.state,
        ServiceState::Stopped
    );

    let _ = client
        .stop(Some("stop-idle-test".into()), Some(ShutdownIntent::Stop))
        .await;
    let _ = sd_tx.send(true);
    let _ = sup_task.await;
}
