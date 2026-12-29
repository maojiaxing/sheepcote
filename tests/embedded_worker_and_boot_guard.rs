//! Phase 3 end-to-end integration tests:
//! 1. Mode B embedded `WorkerRuntime` + `EmbeddedSupervisor` + `EmbeddedHolderEnsurer` (zero
//!    external Supervisor daemon): spawns detached Holder, creates live PTY, restarts Worker,
//!    and seamlessly recovers the exact same live PTY and Holder PID.
//! 2. Launcher `boot_guard.json` automatic crash rollback to `previous` version (ID-9).
//! 3. `ConnectionMode::Auto` external daemon detection (OQ-3).

#![cfg(unix)]

mod common;

use ed25519_dalek::{Signer, SigningKey};
use sheepcote_core::config::WorkerConfig;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalListener};
use sheepcote_proto::methods::TerminalRunParams;
use sheepcote_runtime::{
    register_sheepcote_holder_on_embedded, EmbeddedHolderEnsurer, HolderEnsurer, WorkerRuntime,
};
use sheepcote_supervisor::embedded::{
    resolve_connection_mode, ConnectionMode, EmbeddedSupervisor, EmbeddedSupervisorConfig,
    ResolvedConnectionMode,
};
use sheepcote_supervisor::layout::{AppIdentity, AppLayout, VersionState};
use sheepcote_supervisor::process::{process_is_alive, ServiceRuntimeRecord};
use sheepcote_supervisor::update::{
    current_target_triple, sha256_file_hex, ArtifactKind, ReleaseArtifact, ReleaseManifest,
    TrustedReleaseKeys, UpdateMode,
};
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;

fn kill_pid(pid: u32) {
    if pid > 0 {
        unsafe {
            let _ = nix::libc::kill(pid as i32, nix::libc::SIGKILL);
        }
    }
}

#[tokio::test]
async fn mode_b_embedded_worker_spawns_detached_holder_and_recovers_pty_after_restart() {
    let runtime_bin = common::runtime_bin();
    let dir = TempDir::new().unwrap();
    let work_root = dir.path().join("work");
    std::fs::create_dir_all(&work_root).unwrap();

    // Private Mode B embedded runtime_dir (strictly isolated from system/user sheepcote, OQ-3)
    let embedded_rdir = dir.path().join("ewe-embedded-run");
    let layout = AppLayout::for_embedded(
        AppIdentity::new("ewe", "Ewe"),
        dir.path().join("ewe-data"),
        embedded_rdir.clone(),
        dir.path().join("ewe.toml"),
    );

    let embedded1 = Arc::new(EmbeddedSupervisor::new(EmbeddedSupervisorConfig::new(
        layout.clone(),
        "1.0.0",
    )));
    assert_eq!(embedded1.update_mode(), UpdateMode::Notify);

    register_sheepcote_holder_on_embedded(&embedded1, &runtime_bin, None, None)
        .await
        .unwrap();

    let wcfg = WorkerConfig {
        state_dir: dir.path().join("worker-state"),
        machine_allowed_roots: vec![work_root.clone()],
        allowed_exec_prefixes: vec![vec!["sh".into()], vec!["sleep".into()]],
        ..Default::default()
    };

    let ensurer1: Arc<dyn HolderEnsurer> =
        Arc::new(EmbeddedHolderEnsurer::new(Arc::clone(&embedded1)));
    let worker1 = WorkerRuntime::new_embedded(
        "ewe-local".into(),
        wcfg.clone(),
        embedded_rdir.clone(),
        ensurer1,
    )
    .unwrap();

    // No external supervisor.sock exists!
    assert!(!embedded_rdir.join("supervisor.sock").exists());

    // Spawn a live PTY directly via embedded WorkerRuntime -> EmbeddedHolderEnsurer -> detached Holder
    let run_res = worker1
        .terminals
        .run(
            "local-admin",
            TerminalRunParams {
                argv: vec![
                    "sh".into(),
                    "-c".into(),
                    "echo EMBEDDED_PTY_OK; while true; do sleep 1; done".into(),
                ],
                cwd: Some(work_root.to_string_lossy().into_owned()),
                cols: Some(80),
                rows: Some(24),
                env: Some(BTreeMap::new()),
                labels: Some(BTreeMap::new()),
                machine: None,
                machine_selector: None,
            },
        )
        .await
        .expect("embedded worker terminal.run must succeed without external supervisor");
    let tid = run_res.terminal_id.clone();
    let pty_pid = run_res.pid.expect("spawned PTY must have a PID");
    assert!(pty_pid > 0 && process_is_alive(pty_pid));

    let holder_rec = ServiceRuntimeRecord::read_from(&embedded_rdir, "holder")
        .unwrap()
        .expect("holder.json written by detached Holder");
    let holder_pid = holder_rec.pid;
    assert!(process_is_alive(holder_pid));

    // Simulate Ewe Desktop restart: shut down worker1 cleanly (disconnects from Holder without killing PTYs)
    worker1.terminals.shutdown();
    drop(worker1);
    drop(embedded1);

    assert!(
        process_is_alive(holder_pid),
        "detached Holder must survive embedded Worker restart"
    );
    assert!(
        process_is_alive(pty_pid),
        "live PTY must survive embedded Worker restart"
    );

    // Boot fresh EmbeddedSupervisor + fresh embedded WorkerRuntime on the same private runtime_dir
    let embedded2 = Arc::new(EmbeddedSupervisor::new(EmbeddedSupervisorConfig::new(
        layout, "1.0.0",
    )));
    register_sheepcote_holder_on_embedded(&embedded2, &runtime_bin, None, None)
        .await
        .unwrap();
    let ensurer2: Arc<dyn HolderEnsurer> =
        Arc::new(EmbeddedHolderEnsurer::new(Arc::clone(&embedded2)));
    let worker2 =
        WorkerRuntime::new_embedded("ewe-local".into(), wcfg, embedded_rdir.clone(), ensurer2)
            .unwrap();

    let recovered = worker2.reconcile_holder_on_startup().await;
    assert_eq!(
        recovered, 1,
        "restarted embedded Worker must recover live PTY"
    );
    let items = worker2.terminals.list().items;
    assert!(items.iter().any(|t| t.terminal_id == tid));

    // Ensuring holder again adopts the exact same Holder PID
    let ensured = embedded2.ensure_on_demand("holder").await.unwrap();
    assert_eq!(ensured.pid, holder_pid);

    worker2.terminals.shutdown();
    kill_pid(pty_pid);
    kill_pid(holder_pid);
}

#[test]
fn launcher_boot_guard_auto_rolls_back_crashing_manual_update_real_binary() {
    let launcher_src = common::launcher_bin();
    let runtime_src = common::runtime_bin();
    let dir = TempDir::new().unwrap();

    // Install real `sheepcote` launcher in fake user home
    let bin_dir = dir.path().join(".local/bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let installed_launcher = bin_dir.join("sheepcote");
    std::fs::copy(&launcher_src, &installed_launcher).unwrap();

    let data_home = dir.path().join("xdg-data");
    let runtime_root = common::user_launcher_runtime_root(dir.path(), &data_home);
    let v1_dir = runtime_root.join("versions/1.0.0");
    std::fs::create_dir_all(&v1_dir).unwrap();
    let v1_bin = v1_dir.join("sheepcote-runtime");
    std::fs::copy(&runtime_src, &v1_bin).unwrap();

    VersionState {
        current: "1.0.0".into(),
        previous: None,
    }
    .write_atomic(&runtime_root.join("state.json"))
    .unwrap();

    // Configure EmbeddedSupervisor pointing at the exact same runtime_root
    let signing = SigningKey::from_bytes(&[77u8; 32]);
    let mut keys = TrustedReleaseKeys::empty();
    keys.insert_key("desk-k1", signing.verifying_key().to_bytes());

    let mut layout = AppLayout::for_embedded(
        AppIdentity::sheepcote(),
        dir.path().join("unused"),
        dir.path().join("run"),
        dir.path().join("sheepcote.toml"),
    );
    layout.runtime_root = runtime_root.clone();

    let mut ecfg = EmbeddedSupervisorConfig::new(layout.clone(), "1.0.0");
    ecfg.release_keys = keys;
    ecfg.boot_guard_attempts = 2;
    let embedded = EmbeddedSupervisor::new(ecfg);

    // Stage a signed broken v2.0.0 binary that crashes immediately with exit 1
    let staged = dir.path().join("staged-2.0.0");
    std::fs::create_dir_all(&staged).unwrap();
    let broken_bin = staged.join("sheepcote-runtime");
    std::fs::write(&broken_bin, b"#!/bin/sh\nexit 1\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&broken_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let sha = sha256_file_hex(&broken_bin).unwrap();

    let manifest = ReleaseManifest {
        version: "2.0.0".into(),
        key_id: "desk-k1".into(),
        track_id: None,
        kind: ArtifactKind::Binary,
        artifacts: vec![ReleaseArtifact {
            target: current_target_triple().into(),
            file: "sheepcote-2.0.0.tar.gz".into(),
            size: 0,
            sha256: String::new(),
            runtime_sha256: sha,
        }],
        extra: BTreeMap::new(),
    };
    let raw = serde_json::to_vec_pretty(&manifest).unwrap();
    let sig = signing.sign(&raw).to_bytes();
    std::fs::write(staged.join("manifest.json"), &raw).unwrap();
    std::fs::write(staged.join("manifest.sig"), sig).unwrap();

    // User clicks "Update & Restart" -> promotes 2.0.0, writes boot_guard.json (attempts=2), swaps state.json
    let vs = embedded
        .apply_manual_update_with_boot_guard(&staged)
        .unwrap();
    assert_eq!(vs.current, "2.0.0");
    assert!(layout.boot_guard_path().exists());

    let run_once = || {
        Command::new(&installed_launcher)
            .env("HOME", dir.path())
            .env("XDG_DATA_HOME", &data_home)
            .args(["schema", "--namespace", "system"])
            .output()
            .unwrap()
    };

    // Launch 1 & 2: broken v2.0.0 crashes before confirming boot health (attempts 2->1->0)
    assert!(!run_once().status.success());
    assert!(!run_once().status.success());

    // Launch 3: boot_guard attempts exhausted -> Launcher auto-rolls back state.json to 1.0.0 and executes v1.0.0!
    let out3 = run_once();
    assert!(
        out3.status.success(),
        "expected Launcher to auto-rollback and succeed with v1.0.0, stderr: {}",
        String::from_utf8_lossy(&out3.stderr)
    );
    assert!(String::from_utf8_lossy(&out3.stdout).contains("\"system.hello\""));
    assert_eq!(
        VersionState::read_file(&layout.state_json_path())
            .unwrap()
            .current,
        "1.0.0"
    );
    assert!(!layout.boot_guard_path().exists());

    // Desktop UI reads & clears last_boot_rollback.json
    let rb = embedded
        .take_last_boot_rollback()
        .unwrap()
        .expect("last_boot_rollback.json must be recorded");
    assert_eq!(rb.failed_version, "2.0.0");
    assert_eq!(rb.restored_version, "1.0.0");
    assert!(embedded.take_last_boot_rollback().unwrap().is_none());
}

#[tokio::test]
async fn connection_mode_auto_detects_external_daemon_and_avoids_embedded_conflict() {
    let dir = TempDir::new().unwrap();
    let rdir = dir.path().join("std-run");
    std::fs::create_dir_all(&rdir).unwrap();

    // Absent external daemon -> Auto selects EmbeddedLocal
    assert_eq!(
        resolve_connection_mode(ConnectionMode::Auto, &rdir).await,
        ResolvedConnectionMode::EmbeddedLocal
    );

    // Active supervisor.sock -> Auto selects ManagedExternal (never spawns conflicting embedded Worker!)
    let _listener = LocalListener::bind_in_dir(&rdir, LocalEndpointKind::Supervisor).unwrap();
    assert_eq!(
        resolve_connection_mode(ConnectionMode::Auto, &rdir).await,
        ResolvedConnectionMode::ManagedExternal
    );
    assert_eq!(
        resolve_connection_mode(ConnectionMode::Embedded, &rdir).await,
        ResolvedConnectionMode::EmbeddedLocal
    );
}
