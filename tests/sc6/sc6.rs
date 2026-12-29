//! Compiled only inside the temporary ewe-bridges copy (see run.py).
use super::{Control, Scope, new_id};
use crate::sheepcote::{exec_v1::runtime::AgentRuntime, transport::connect_local_ipc_framed};
use anyhow::{Context, Result, ensure};
use ewe_core::turn_scheduler::{
    Command, PermissionState, RunState, SessionSpec, Snapshot, StopReason, TurnScheduler, Uuid,
};
use serde_json::{Value, json};
use sheepcote_core::ports::{
    FrameReader, FrameWriter, PrincipalRecord, SessionTransport, TransportKind,
};
use sheepcote_proto::{RpcRequest, RpcResponse, frame::Frame};
use sheepcote_runtime::{
    SessionConfig, SessionHandle, SessionHandler, SessionRegistry, spawn_framed_session,
};
use std::{env, fs, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{process::Command as Process, time::timeout};

struct Client;

#[async_trait::async_trait]
impl SessionHandler for Client {
    async fn handle_request(&self, _: SessionHandle, _: RpcRequest) -> RpcResponse {
        panic!("unexpected reverse RPC")
    }
}

// Lose the first accepted Start on the wire, without losing the authenticated connection.
struct LoseStart<T>(T, Arc<tokio::sync::OnceCell<String>>);

impl SessionTransport for LoseStart<Box<dyn SessionTransport>> {
    fn kind(&self) -> TransportKind {
        self.0.kind()
    }
    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (rx, tx) = self.0.into_split();
        (Box::new(LoseStart(rx, self.1)), tx)
    }
}

#[async_trait::async_trait]
impl FrameReader for LoseStart<Box<dyn FrameReader>> {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        while let Some(frame) = self.0.next_frame().await? {
            if frame.channel == 0 && self.1.get().is_none() {
                let msg: Value = serde_json::from_slice(&frame.payload)?;
                let result = &msg["result"];
                if result["status"] == "accepted" && result.get("execution").is_none() {
                    self.1.set(
                        result["operation_id"]
                            .as_str()
                            .context("missing Start ID")?
                            .into(),
                    )?;
                    continue;
                }
            }
            return Ok(Some(frame));
        }
        Ok(None)
    }
}

#[tokio::test]
async fn stop_then_continue() -> Result<()> {
    let root = env::var("SC6_ROOT")?;
    let root = Path::new(&root);
    let fixture = env::var("SC6_MODE")? == "fixture";
    let store = TurnScheduler::open(&root.join("ewe.db"))?;
    let domain = store.domain_id();
    let profile: Value = serde_json::from_slice(&fs::read(root.join("profile.json"))?)?;
    let config = json!({"worker": {
        "machine_allowed_roots": [root.join("cwd")], "max_concurrent_agent_turns": 1,
        "exec_domain_owners": {(domain.to_string()): "default"}, "agent_profiles": {"sc6": profile},
        "agent_max_turn_duration_s": 90, "agent_cancel_grace_s": 3
    }});
    fs::write(root.join("worker.toml"), toml::to_string(&config)?)?;
    let mut worker = Process::new(env::var("SC6_WORKER")?)
        .current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("PATH", env::var_os("PATH").unwrap())
        .args([
            "--config",
            "worker.toml",
            "_run-worker",
            "--machine-id",
            "local",
            "--generation",
            "sc6",
        ])
        .arg("--state-dir")
        .arg(root.join("state"))
        .arg("--runtime-dir")
        .arg(root.join("ipc"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    timeout(Duration::from_secs(10), async {
        while !root.join("ipc/worker.json").exists() {
            ensure!(
                worker.try_wait()?.is_none(),
                "Worker exited before readiness"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let result = timeout(
        Duration::from_secs(if fixture { 30 } else { 120 }),
        exercise(root, store, fixture),
    )
    .await;
    ensure!(
        Process::new("kill")
            .arg("-TERM")
            .arg(worker.id().unwrap().to_string())
            .status()
            .await?
            .success()
    );
    ensure!(
        timeout(Duration::from_secs(15), worker.wait())
            .await??
            .success()
    );
    result??;
    fs::write(root.join("finished"), "ok")?;
    Ok(())
}

async fn check_session(
    client: &SessionHandle,
    scope: &Scope,
    binding: &Value,
    active: &Value,
) -> Result<()> {
    let inspection = client
        .call_rpc(
            "agent.exec.inspect_session",
            json!({"scope":scope, "binding":binding}),
        )
        .await?
        .result
        .context("inspect denied")?;
    ensure!(inspection["binding"] == *binding && inspection["active_start_id"] == *active);
    ensure!(inspection["pending_permissions"] == json!([]));
    Ok(())
}

async fn wait_for(
    runtime: &AgentRuntime,
    thread: Uuid,
    ready: impl Fn(&Snapshot) -> bool,
) -> Result<Snapshot> {
    let mut revisions = runtime.subscribe();
    loop {
        let snapshot = runtime.snapshot(thread).await?;
        if ready(&snapshot) {
            return Ok(snapshot);
        }
        ensure!(revisions.borrow().is_some(), "ewe runtime stopped");
        revisions.changed().await?;
    }
}

async fn exercise(root: &Path, store: TurnScheduler, fixture: bool) -> Result<()> {
    let (transport, _) = connect_local_ipc_framed(&root.join("ipc"), "sc6").await?;
    let lost = Arc::new(tokio::sync::OnceCell::new());
    let client = spawn_framed_session(
        PrincipalRecord::local_admin(),
        Box::new(LoseStart(transport, lost.clone())),
        Arc::new(Client),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    );
    let domain = store.domain_id();
    let control = Control::acquire(client.clone(), "local", "sc6", domain, store.runtime_id())
        .await
        .map_err(|why| anyhow::anyhow!("control: {why:?}"))?;
    let scope = control.scope.clone();
    let caps = control.capabilities();
    println!(
        "features={} lease_ms={} window_ms={}",
        caps.features.join(","),
        caps.lease_ms,
        caps.window_ms
    );
    let spec = SessionSpec {
        machine_id: scope.machine_id.clone(),
        worker_store_id: scope.worker_store_id.parse()?,
        profile_id: "sc6".into(),
        cwd: root.join("cwd").to_string_lossy().into_owned(),
        context_fingerprint: "sc6-read-only".into(),
    };
    let watch = client
        .call_rpc(
            "agent.exec.watch",
            json!({"scope":scope,"after_cursor":"0"}),
        )
        .await?
        .result
        .context("watch denied")?;
    let channel = watch["channel"].as_u64().context("missing watch channel")? as u32;
    let mut events = client.register_channel(channel, 64);
    let authorized = spec.clone();
    let runtime = AgentRuntime::spawn(store, control, move |_, subject| {
        subject.is_none().then(|| authorized.clone())
    })?;
    let thread = runtime
        .submit(
            domain,
            "operator",
            new_id()?,
            &Command::CreateThread { spec },
        )
        .await?
        .target_id;
    let submit = |prompt: &str, after_stop| Command::Submit {
        thread_id: thread,
        prompt: prompt.into(),
        after_stop,
    };
    let (a, b) = if fixture {
        fs::write(root.join("evidence/hold_release"), "")?;
        ("permission", "done")
    } else {
        (
            "Without tools, list the first 200 prime numbers.",
            "Without tools, answer with only OK.",
        )
    };
    let run = runtime
        .submit(domain, "operator", new_id()?, &submit(a, None))
        .await?
        .target_id;
    let mut binding = Value::Null;
    let mut turn_ids = [Value::Null, Value::Null];
    let mut starts = [Value::Null, Value::Null];
    let mut slot = 0;
    let mut cursor = 0;
    let mut stopped = false;
    let mut finished = false;
    let mut pending = None;
    while slot < 2 {
        let frame = events.recv().await.context("watch closed")?;
        client.send_credit(channel, frame.payload.len() as u32);
        let event: Value = serde_json::from_slice(&frame.payload)?;
        cursor += 1;
        ensure!(
            event["cursor"] == cursor.to_string()
                && event["domain_id"] == scope.domain_id
                && event["worker_store_id"] == scope.worker_store_id,
            "watch gap or wrong scope"
        );
        let p = &event["payload"];
        let kind = event["kind"].as_str().context("event kind")?;
        if starts[slot].is_null() {
            ensure!(p["phase"] == "preparing" && p["binding"].is_object());
            starts[slot] = p["start_id"].clone();
            turn_ids[slot] = p["turn_id"].clone();
            if slot == 0 {
                binding = p["binding"].clone();
            } else {
                ensure!(starts[0] != starts[1] && turn_ids[0] != turn_ids[1]);
            }
        }
        ensure!(
            starts[slot] == p["start_id"] && turn_ids[slot] == p["turn_id"],
            "overlapping or stale execution"
        );
        let label = ["A", "B"][slot];
        let state = if kind == "permission_changed" {
            let state = p["state"].as_str().context("permission state")?;
            match state {
                "pending" => {
                    ensure!(pending.is_none());
                    pending = Some(p["permission_id"].clone());
                }
                "revoked" => ensure!(pending.take().as_ref() == Some(&p["permission_id"])),
                _ => anyhow::bail!("unexpected permission decision"),
            }
            state
        } else {
            ensure!(p["binding"] == binding, "session binding changed");
            p["phase"].as_str().context("execution phase")?
        };
        let state = p["stop_reason"].as_str().unwrap_or(state);
        let cancel = if p["cancel_requested"] == true {
            " cancel"
        } else {
            ""
        };
        let ack = if p["input_ack"] == true { " ack" } else { "" };
        println!("{cursor} {label} {kind} {state}{cancel}{ack}");
        let ready = if fixture {
            pending.is_some()
        } else {
            p["input_ack"] == true
        };
        if !stopped && ready {
            if fixture {
                // The lost Start must be recovered by E2, not by feeding watch data into Core.
                let snapshot = wait_for(&runtime, thread, |s| !s.permissions.is_empty()).await?;
                let permission = &snapshot.permissions[0];
                ensure!(permission.state == PermissionState::Pending);
                ensure!(Some(json!(permission.key.permission_id)) == pending);
            }
            let stop = new_id()?;
            runtime
                .submit(
                    domain,
                    "operator",
                    stop,
                    &Command::Stop {
                        thread_id: thread,
                        run_id: run,
                    },
                )
                .await?;
            let command = submit(b, Some(stop));
            let id = new_id()?;
            let receipt = runtime.submit(domain, "operator", id, &command).await?;
            ensure!(runtime.submit(domain, "operator", id, &command).await? == receipt);
            stopped = true;
        }
        if kind == "turn_finished" {
            ensure!(!finished && stopped && p["released"] == false && pending.is_none());
            ensure!(p["stop_reason"] == ["cancelled", "completed"][slot]);
            finished = true;
            if slot == 0 {
                ensure!(p["cancel_reason"] == "user_stop");
                if fixture {
                    while !root.join("evidence/holding").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    runtime
                        .operation_changed(domain, starts[0].as_str().context("start ID")?.parse()?)
                        .await?;
                    let snapshot =
                        wait_for(&runtime, thread, |s| s.runs[0].stop_reason.is_some()).await?;
                    ensure!(snapshot.permissions[0].state == PermissionState::Revoked);
                    ensure!(
                        snapshot.runs[0].state == RunState::Settling && !snapshot.runs[0].released
                    );
                    ensure!(
                        snapshot.runs[1].state == RunState::Queued
                            && snapshot.runs[1].start_id.is_none()
                    );
                    check_session(&client, &scope, &binding, &starts[0]).await?;
                    fs::remove_file(root.join("evidence/hold_release"))?;
                }
            }
        } else if kind == "execution_released" {
            ensure!(finished && p["released"] == true);
            runtime
                .operation_changed(domain, starts[slot].as_str().context("start ID")?.parse()?)
                .await?;
            slot += 1;
            finished = false;
        }
    }
    ensure!(
        lost.get().map(String::as_str) == starts[0].as_str(),
        "Start A response not dropped"
    );
    let snapshot = wait_for(&runtime, thread, |s| s.runs[1].released).await?;
    ensure!(snapshot.runs.len() == 2 && snapshot.runs[0].released);
    ensure!(
        snapshot.runs[0].state == RunState::Stopped
            && snapshot.runs[0].stop_reason == Some(StopReason::Cancelled)
    );
    ensure!(
        snapshot.runs[1].state == RunState::Succeeded
            && snapshot.runs[1].stop_reason == Some(StopReason::Completed)
    );
    for (i, run) in snapshot.runs.iter().enumerate() {
        ensure!(json!(run.start_id) == starts[i] && json!(run.turn_id) == turn_ids[i]);
    }
    check_session(&client, &scope, &binding, &Value::Null).await?;
    runtime.shutdown().await?;
    Ok(())
}
