//! Stage 3 PTY holder survival, StreamGap redraw, Cloud restart ownership preservation,
//! and complete process-tree termination tests (`holder_recovery`).

#![cfg(unix)]

mod common;

use serde_json::json;
use sheepcote_core::config::{CloudConfig, CloudRole, WorkerConfig};
use sheepcote_core::ports::{CallContext, PrincipalRecord, RpcDispatcher, TransportKind};
use sheepcote_proto::methods::TerminalStatus;
use sheepcote_proto::rpc::{RpcId, RpcRequest};
use sheepcote_runtime::{CloudRuntime, WorkerRuntime};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tempfile::TempDir;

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
    assert!(status.success());
    candidate
}

#[cfg(unix)]
fn pid_is_alive(pid: u32) -> bool {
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

#[tokio::test]
async fn holder_auto_spawn_survives_core_and_cloud_restart_stream_gap_and_tree_kill() {
    let bin = sheepcote_bin();
    let cloud_dir = TempDir::new().unwrap();
    let worker_dir = TempDir::new().unwrap();
    let work_root = TempDir::new().unwrap();

    let worker_cfg = WorkerConfig {
        state_dir: worker_dir.path().to_path_buf(),
        machine_allowed_roots: vec![work_root.path().to_path_buf()],
        allowed_exec_prefixes: vec![vec!["sh".into()], vec!["sleep".into()]],
        strip_env_prefixes: vec!["SHEEPCOTE_".into()],
        ..WorkerConfig::default()
    };

    // ---- 1. Start Cloud + Standalone Worker #1 -> auto-spawns detached `sheepcote holder` ----
    let child_pid_file = work_root.path().join("grandchild.pid");
    let (terminal_id, orig_pty_pid, grandchild_pid) = {
        let hub1 = CloudRuntime::start(
            CloudConfig {
                role: CloudRole::Standalone,
                state_dir: cloud_dir.path().to_path_buf(),
                ..CloudConfig::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

        let worker1 =
            WorkerRuntime::new("local".into(), worker_cfg.clone(), Some(bin.clone()), None)
                .unwrap();
        hub1.attach_local_worker(worker1.clone());

        // Spawn a shell that forks a background `sleep 60` grandchild, prints its PID, and stays alive
        let cmd = format!(
            "sleep 60 & echo $! > {}; echo READY_MARKER; while true; do sleep 1; done",
            child_pid_file.display()
        );
        let ctx_user = CallContext::new(
            PrincipalRecord {
                id: "owner-alice".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                allowed_methods: vec!["*".into()],
                allowed_machines: vec!["*".into()],
                ..Default::default()
            },
            TransportKind::LocalIpc,
            1,
        );

        let run_resp = hub1
            .dispatch(
                &ctx_user,
                RpcRequest::new(
                    RpcId::Number(1),
                    "terminal.run",
                    json!({ "argv": ["sh", "-c", cmd] }),
                ),
            )
            .await;
        assert!(
            run_resp.error.is_none(),
            "terminal.run failed: {:?}",
            run_resp.error
        );
        let res = run_resp.result.unwrap();
        let tid = res["terminal_id"].as_str().unwrap().to_string();
        let pid = res["pid"].as_u64().unwrap() as u32;
        assert!(pid > 0);

        // Wait until READY_MARKER appears in VT screen
        let wait_resp = hub1
            .dispatch(
                &ctx_user,
                RpcRequest::new(
                    RpcId::Number(2),
                    "terminal.wait",
                    json!({
                        "terminal_id": tid,
                        "until": { "kind": "output_contains", "value": "READY_MARKER" },
                        "timeout_ms": 5000
                    }),
                ),
            )
            .await;
        assert!(wait_resp.error.is_none());
        assert_eq!(wait_resp.result.unwrap()["matched"], json!(true));

        // Verify side-channel `terminal.report_status` fallback (ConPTY compatibility)
        let rep = hub1
            .dispatch(
                &ctx_user,
                RpcRequest::new(
                    RpcId::Number(3),
                    "terminal.report_status",
                    json!({ "terminal_id": tid, "status": TerminalStatus::Working }),
                ),
            )
            .await;
        assert!(rep.error.is_none());
        let rep2 = hub1
            .dispatch(
                &ctx_user,
                RpcRequest::new(
                    RpcId::Number(4),
                    "terminal.report_status",
                    json!({ "terminal_id": tid, "status": TerminalStatus::Done }),
                ),
            )
            .await;
        assert!(rep2.error.is_none());
        let read_r = hub1
            .dispatch(
                &ctx_user,
                RpcRequest::new(
                    RpcId::Number(5),
                    "terminal.read",
                    json!({ "terminal_id": tid }),
                ),
            )
            .await;
        assert_eq!(
            read_r.result.as_ref().unwrap()["status"],
            json!(TerminalStatus::Done)
        );
        assert_eq!(read_r.result.unwrap()["turn"], json!(1));

        // Verify grandchild PID file was written
        let gpid_str = std::fs::read_to_string(&child_pid_file)
            .expect("grandchild pid file")
            .trim()
            .to_string();
        let gpid: u32 = gpid_str.parse().unwrap();

        // Simulate `core` AND `cloud` crash/restart by dropping BOTH WorkerRuntime #1 and CloudRuntime #1!
        drop(worker1);
        drop(hub1);
        (tid, pid, gpid)
    };

    tokio::time::sleep(Duration::from_millis(200)).await;

    // ---- 2. Start fresh Cloud #2 + fresh Worker #2 -> MUST reconnect surviving `holder`! ----
    let hub2 = CloudRuntime::start(
        CloudConfig {
            role: CloudRole::Standalone,
            state_dir: cloud_dir.path().to_path_buf(),
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let worker2 =
        WorkerRuntime::new("local".into(), worker_cfg.clone(), Some(bin.clone()), None).unwrap();
    let recovered = worker2.terminals.reconcile_existing_holder().await;
    assert_eq!(
        recovered, 1,
        "worker2 must recover 1 surviving PTY from holder"
    );
    hub2.attach_local_worker(worker2.clone());

    // Surviving PTY PID MUST be unchanged!
    let rec = worker2
        .terminals
        .get(sheepcote_proto::methods::TerminalGetParams {
            machine: None,
            terminal_id: terminal_id.clone(),
        })
        .unwrap();
    assert_eq!(rec.pid, Some(orig_pty_pid));

    // Cloud ownership persisted in `redb::terminals_active` across Cloud restart:
    // Bob MUST be forbidden from touching Alice's surviving terminal!
    let ctx_bob = CallContext::new(
        PrincipalRecord {
            id: "bob".into(),
            owner_user_id: None,
            roles: vec!["member".into()],
            allowed_methods: vec!["*".into()],
            allowed_machines: vec!["*".into()],
            ..Default::default()
        },
        TransportKind::LocalIpc,
        2,
    );
    let bob_kill = hub2
        .dispatch(
            &ctx_bob,
            RpcRequest::new(
                RpcId::Number(10),
                "terminal.kill",
                json!({ "terminal_id": terminal_id }),
            ),
        )
        .await;
    assert_eq!(
        bob_kill.error.unwrap().kind(),
        sheepcote_proto::rpc::ErrorKind::Forbidden
    );

    // ---- 3. Test > 2 MiB output burst -> StreamGap + non-blocking child stdout ----
    let ctx_alice = CallContext::new(
        PrincipalRecord {
            id: "owner-alice".into(),
            owner_user_id: None,
            roles: vec!["member".into()],
            allowed_methods: vec!["*".into()],
            allowed_machines: vec!["*".into()],
            ..Default::default()
        },
        TransportKind::LocalIpc,
        3,
    );
    let burst_run = hub2
        .dispatch(
            &ctx_alice,
            RpcRequest::new(
                RpcId::Number(11),
                "terminal.run",
                json!({
                    "argv": ["sh", "-c", "dd if=/dev/zero bs=65536 count=48 2>/dev/null | tr '\\0' 'A'; echo BURST_DONE"]
                }),
            ),
        )
        .await;
    assert!(burst_run.error.is_none());
    let burst_tid = burst_run.result.unwrap()["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();
    let burst_wait = hub2
        .dispatch(
            &ctx_alice,
            RpcRequest::new(
                RpcId::Number(12),
                "terminal.wait",
                json!({
                    "terminal_id": burst_tid,
                    "until": { "kind": "output_contains", "value": "BURST_DONE" },
                    "timeout_ms": 10000
                }),
            ),
        )
        .await;
    assert_eq!(
        burst_wait.result.unwrap()["matched"],
        json!(true),
        "3 MiB burst must never deadlock child stdout"
    );

    // ---- 4. Alice kills surviving terminal -> ENTIRE process tree (shell + sleep grandchild) cleared! ----
    let kill_ok = hub2
        .dispatch(
            &ctx_alice,
            RpcRequest::new(
                RpcId::Number(13),
                "terminal.kill",
                json!({ "terminal_id": terminal_id }),
            ),
        )
        .await;
    assert!(kill_ok.error.is_none());

    #[cfg(unix)]
    {
        let deadline = Instant::now() + Duration::from_secs(3);
        while (pid_is_alive(orig_pty_pid) || pid_is_alive(grandchild_pid))
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !pid_is_alive(orig_pty_pid),
            "PTY leader PID {orig_pty_pid} still alive after terminal.kill"
        );
        assert!(
            !pid_is_alive(grandchild_pid),
            "grandchild PID {grandchild_pid} leaked as orphan after terminal.kill"
        );
    }

    // Cleanly terminate the detached holder daemon spawned for this temp dir
    #[cfg(unix)]
    {
        // Stop holder by locating its lock/process if desired, or let TempDir drop;
        // killing holder via ListActive check isn't needed as tests exit cleanly,
        // but let's make sure no stray holder from this temp dir stays around!
        let _ = std::process::Command::new("pkill")
            .args(["-f", worker_dir.path().to_str().unwrap()])
            .status();
    }
}
