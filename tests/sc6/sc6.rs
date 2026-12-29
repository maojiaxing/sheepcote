//! Compiled only inside the temporary ewe-bridges copy (see run.py).
use super::{Control, Reason, Scope, new_id};
use crate::sheepcote::{exec_v1::runtime::AgentRuntime, transport::connect_local_ipc_framed};
use anyhow::{Context, Result, ensure};
use ewe_core::turn_scheduler::{
    Command, Disposition, PermissionState, RunState, SessionSpec, Snapshot, StopReason,
    TurnScheduler, Uuid,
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
use tokio::{
    process::{Child, Command as Process},
    time::timeout,
};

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
    let mode = env::var("SC6_MODE")?;
    ensure!(matches!(mode.as_str(), "cancel" | "complete" | "pi"));
    let store = TurnScheduler::open(&root.join("ewe.db"))?;
    configure(root, store.domain_id())?;
    let worker = start_worker(root, "ipc").await?;
    let result = timeout(
        Duration::from_secs(if mode == "pi" { 120 } else { 30 }),
        exercise(root, store, &mode),
    )
    .await;
    shutdown(worker).await?;
    result??;
    fs::write(root.join("finished"), "ok")?;
    Ok(())
}

#[tokio::test]
async fn worker_crash() -> Result<()> {
    ensure!(env::var("SC6_MODE")? == "crash");
    let root = env::var("SC6_ROOT")?;
    let root = Path::new(&root);
    timeout(Duration::from_secs(30), crash_and_recover(root)).await??;
    fs::write(root.join("finished"), "ok")?;
    Ok(())
}

async fn crash_and_recover(root: &Path) -> Result<()> {
    use std::os::unix::process::ExitStatusExt;
    let domain = new_id()?;
    configure(root, domain)?;
    let mut first = start_worker(root, "ipc").await?;
    let (transport, _) = connect_local_ipc_framed(&root.join("ipc"), "sc6").await?;
    let client = connect(transport);
    let old = acquire(&client, domain, new_id()?).await?;
    let profile: Value = serde_json::from_slice(&fs::read(root.join("profile.json"))?)?;
    let evidence = root.join("evidence");
    fs::write(evidence.join("hold_orphan"), "")?;
    let opened = client
        .call_rpc(
            "agent.exec.session_open",
            json!({
                "scope":old.scope, "window_id":old.delivery.window_id, "operation_id":new_id()?,
                "profile_id":"sc6", "cwd":root.join("cwd"), "extra_dirs":[],
                "mcp_servers":[{"transport":"stdio", "name":"probe", "command":profile["binary"],
                    "args":[profile["args"][0],"--mcp"], "env":{"FIXTURE_TOKEN":"sc6-probe"}}],
                "access":"read_only"
            }),
        )
        .await?
        .result
        .context("open denied")?;
    let binding = &opened["value"]["binding"];
    let mut start = json!({
        "scope":old.scope, "window_id":old.delivery.window_id, "operation_id":new_id()?, "binding":binding,
        "prompt":[{"type":"text","text":"permission"}], "access":"read_only", "approval_mode":"interactive"
    });
    let accepted = client
        .call_rpc("agent.exec.start", start.clone())
        .await?
        .result
        .context("start denied")?;
    let id = &accepted["operation_id"];
    let turn = &accepted["value"]["turn_id"];
    ensure!(id == &start["operation_id"] && turn.is_string());
    loop {
        let before = inspect(&client, &old.scope, binding).await?;
        if before["execution"]["input_ack"] == true
            && before["pending_permissions"][0]["state"] == "pending"
        {
            ensure!(
                before["healthy"] == true && before["execution"]["phase"] == "waiting_permission"
            );
            ensure!(before["active_start_id"] == *id && before["execution"]["turn_id"] == *turn);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    first.start_kill()?;
    ensure!(first.wait().await?.signal() == Some(9));

    // Fresh readiness record and framed connection, but exactly the same Worker store.
    let second = start_worker(root, "ipc2").await?;
    let (transport, _) = connect_local_ipc_framed(&root.join("ipc2"), "sc6").await?;
    let client = connect(transport);
    let current = acquire(&client, domain, new_id()?).await?;
    let scope = &current.scope;
    ensure!(
        scope.worker_store_id == old.scope.worker_store_id
            && scope.control_generation != old.scope.control_generation
    );
    ensure!(current.delivery.window_id != old.delivery.window_id);
    let receipt = client
        .call_rpc(
            "agent.exec.get_operation",
            json!({"scope":scope,"operation_id":id}),
        )
        .await?
        .result
        .context("lost Start receipt")?;
    let state = &receipt["execution"];
    ensure!(receipt["operation_id"] == *id && receipt["value"] == accepted["value"]);
    ensure!(state["start_id"] == *id && state["turn_id"] == *turn && state["binding"] == *binding);
    ensure!(
        state["phase"] == "unknown" && state["effects"] == "unknown" && state["released"] == false
    );
    ensure!(state["input_ack"] == true && state["stop_reason"].is_null());
    let denied = async |request, reason| {
        let response = client.call_rpc("agent.exec.start", request).await?;
        ensure!(super::decode_control_response::<Value>(response) == Err(reason));
        Ok::<_, anyhow::Error>(())
    };
    denied(start.clone(), Reason::StaleControl).await?;
    start["scope"] = json!(scope);
    start["window_id"] = json!(current.delivery.window_id);
    denied(start.clone(), Reason::OperationConflict).await?;
    start["operation_id"] = json!(new_id()?);
    start["prompt"][0]["text"] = json!("done");
    denied(start.clone(), Reason::SessionBusy).await?;
    let after = check_session(&client, scope, binding, id).await?;
    ensure!(after["healthy"] == false && after["execution"] == *state);
    // The leader is gone but a stdio MCP descendant still holds the process group.
    let proc_dir = |name| -> Result<_> {
        let pid = fs::read_to_string(evidence.join(name))?.parse::<u32>()?;
        ensure!(pid > 1);
        Ok(Path::new("/proc").join(pid.to_string()))
    };
    let leader = proc_dir("holding")?;
    while leader.try_exists()? || !evidence.join("orphan").try_exists()? {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let orphan = proc_dir("orphan")?;
    let mut cancel = json!({"scope":scope,"window_id":current.delivery.window_id,"operation_id":new_id()?,
        "target_start_id":id,"binding":binding,"reason":"user_stop"});
    let stop = client
        .call_rpc("agent.exec.cancel", cancel.clone())
        .await?
        .result
        .context("cancel denied")?;
    ensure!(stop["value"]["disposition"] == "requested");
    let held = check_session(&client, scope, binding, id).await?;
    ensure!(
        held["execution"]["cancel_requested"] == true && held["execution"]["phase"] == "unknown"
    );
    ensure!(held["execution"]["released"] == false && orphan.try_exists()?);
    let fresh = client.call_rpc("agent.exec.session_open", json!({
        "scope":scope,"window_id":current.delivery.window_id,"operation_id":new_id()?,
        "profile_id":"sc6","cwd":root.join("cwd"),"extra_dirs":[],"mcp_servers":[],"access":"read_only"
    })).await?.result.context("fresh open denied")?;
    let mut b = start.clone();
    b["binding"] = fresh["value"]["binding"].clone();
    b["operation_id"] = json!(new_id()?);
    denied(b.clone(), Reason::Capacity).await?;
    println!("SIGKILL: same Start/Turn, unknown, pending=0, ACP gone, MCP alive, B blocked");
    fs::remove_file(evidence.join("hold_orphan"))?;
    while orphan.try_exists()? {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Replaying a committed operation must not run another check.
    ensure!(
        client
            .call_rpc("agent.exec.cancel", cancel.clone())
            .await?
            .result
            == Some(stop)
    );
    ensure!(check_session(&client, scope, binding, id).await? == held);
    cancel["operation_id"] = json!(new_id()?);
    ensure!(
        client
            .call_rpc("agent.exec.cancel", cancel)
            .await?
            .result
            .is_some()
    );
    let released = inspect(&client, scope, binding).await?;
    let result = &released["execution"];
    ensure!(result["start_id"] == *id && result["turn_id"] == *turn && result["released"] == true);
    ensure!(result["phase"] == "finished" && result["stop_reason"] == "interrupted");
    ensure!(result["effects"] == "unknown" && released["healthy"] == false);
    let ack = client
        .call_rpc(
            "agent.exec.ack",
            json!({"scope":scope,"window_id":current.delivery.window_id,
        "operation_id":new_id()?,"target_operation_id":id}),
        )
        .await?;
    ensure!(super::decode_control_response::<Value>(ack) == Err(Reason::ExecutionUnknown));
    // The old binding lost its volatile MCP configuration. Only a fresh explicit B can run.
    start["operation_id"] = json!(new_id()?);
    denied(start, Reason::BindingConflict).await?;
    denied(b.clone(), Reason::Capacity).await?;
    b["operation_id"] = json!(new_id()?);
    let accepted_b = client
        .call_rpc("agent.exec.start", b.clone())
        .await?
        .result
        .context("fresh B denied")?;
    ensure!(accepted_b["operation_id"] == b["operation_id"]);
    loop {
        let b_state = inspect(&client, scope, &b["binding"]).await?;
        if b_state["execution"]["released"] == true {
            ensure!(b_state["execution"]["stop_reason"] == "completed");
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    println!(
        "MCP gone: targeted recheck released A, interrupted, effects unknown, ack denied, fresh B completed"
    );
    shutdown(second).await
}

fn configure(root: &Path, domain: Uuid) -> Result<()> {
    let profile: Value = serde_json::from_slice(&fs::read(root.join("profile.json"))?)?;
    let mut config = json!({"worker": {
        "machine_allowed_roots": [root.join("cwd")], "max_concurrent_agent_turns": 1,
        "exec_domain_owners": {(domain.to_string()): "default"}, "agent_profiles": {"sc6": profile},
        "agent_max_turn_duration_s": 90, "agent_cancel_grace_s": 3
    }});
    if env::var("SC6_MODE")? == "crash" {
        config["worker"]["allowed_exec_prefixes"] =
            json!([[profile["binary"], profile["args"][0], "--mcp"]]);
    }
    fs::write(root.join("worker.toml"), toml::to_string(&config)?)?;
    Ok(())
}

async fn start_worker(root: &Path, generation: &str) -> Result<Child> {
    let ipc = root.join(generation);
    // Keep the same PID through exec so SIGKILL tests kill the Worker, not a wrapper.
    let mut worker = Process::new("unshare")
        .args(["--user", "--map-root-user", "--mount", "--propagation", "private", "--", "sh", "-ec",
            r#"mount --bind cwd cwd
               mount -o remount,bind,ro cwd
               exec setpriv --no-new-privs --bounding-set=-all --inh-caps=-all --ambient-caps=-all "$@""#,
            "sc6-read-only"])
        .arg(env::var("SC6_WORKER")?)
        .current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("PATH", "/usr/bin:/bin")
        .args([
            "--config",
            "worker.toml",
            "_run-worker",
            "--machine-id",
            "local",
            "--generation",
            generation,
        ])
        .arg("--state-dir")
        .arg(root.join("state"))
        .arg("--runtime-dir")
        .arg(&ipc)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    timeout(Duration::from_secs(10), async {
        while !ipc.join("worker.json").exists() {
            ensure!(
                worker.try_wait()?.is_none(),
                "Worker exited before readiness (check unprivileged user/mount namespaces and util-linux)"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(worker)
}

async fn shutdown(mut worker: Child) -> Result<()> {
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
    Ok(())
}

async fn inspect(client: &SessionHandle, scope: &Scope, binding: &Value) -> Result<Value> {
    client
        .call_rpc(
            "agent.exec.inspect_session",
            json!({"scope":scope, "binding":binding}),
        )
        .await?
        .result
        .context("inspect denied")
}

async fn check_session(
    client: &SessionHandle,
    scope: &Scope,
    binding: &Value,
    active: &Value,
) -> Result<Value> {
    let inspection = inspect(client, scope, binding).await?;
    ensure!(inspection["binding"] == *binding && inspection["active_start_id"] == *active);
    ensure!(inspection["pending_permissions"] == json!([]));
    Ok(inspection)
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

fn connect(transport: Box<dyn SessionTransport>) -> SessionHandle {
    spawn_framed_session(
        PrincipalRecord::local_admin(),
        transport,
        Arc::new(Client),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    )
}

async fn acquire(client: &SessionHandle, domain: Uuid, runtime: Uuid) -> Result<Control> {
    Control::acquire(client.clone(), "local", "sc6", domain, runtime)
        .await
        .map_err(|why| anyhow::anyhow!("control: {why:?}"))
}

async fn exercise(root: &Path, store: TurnScheduler, mode: &str) -> Result<()> {
    let fixture = mode != "pi";
    let outcome = if mode == "complete" {
        StopReason::Completed
    } else {
        StopReason::Cancelled
    };
    let (transport, _) = connect_local_ipc_framed(&root.join("ipc"), "sc6").await?;
    let lost = Arc::new(tokio::sync::OnceCell::new());
    let client = connect(Box::new(LoseStart(transport, lost.clone())));
    let domain = store.domain_id();
    let control = acquire(&client, domain, store.runtime_id()).await?;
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
        } else if !stopped && p["phase"] == "running" && p["input_ack"] != true {
            // Tachikoma returns session/prompt after idle. Its live backend trace can precede the ACK.
            loop {
                let current = inspect(&client, &scope, &binding).await?;
                ensure!(
                    current["active_start_id"] == starts[0],
                    "A ended before Stop"
                );
                if current["execution"]["input_ack"] == true {
                    break;
                }
                let trace = fs::read_to_string(root.join("evidence/trace")).unwrap_or_default();
                if trace
                    .lines()
                    .filter_map(|s| serde_json::from_str::<Value>(s).ok())
                    .any(|e| {
                        e["kind"] == "prompt" && e["slot"] == "A" && e["backend"] == "tachikoma-acp"
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            true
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
            let receipt = runtime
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
            ensure!(receipt.disposition == Disposition::Accepted);
            let command = submit(b, Some(stop));
            let id = new_id()?;
            let receipt = runtime.submit(domain, "operator", id, &command).await?;
            ensure!(runtime.submit(domain, "operator", id, &command).await? == receipt);
            stopped = true;
        }
        if matches!(kind, "turn_finished" | "execution_released") {
            ensure!(p["stop_reason"] == json!([outcome, StopReason::Completed][slot]));
            if fixture {
                ensure!(p["effects"] == "confirmed" && p["cancel_requested"] == (slot == 0));
            }
        }
        if kind == "turn_finished" {
            ensure!(!finished && stopped && p["released"] == false && pending.is_none());
            finished = true;
            if slot == 0 {
                ensure!(p["cancel_reason"] == "user_stop");
                ensure!(
                    fixture || p["input_ack"] == true,
                    "missing final Pi input ACK"
                );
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
            && snapshot.runs[0].stop_reason == Some(outcome)
            && snapshot.runs[0].turns.len() == 1
            && snapshot.runs[0].turns[0].stop_reason == Some(outcome)
    );
    ensure!(
        snapshot.runs[1].state == RunState::Succeeded
            && snapshot.runs[1].stop_reason == Some(StopReason::Completed)
    );
    for (i, run) in snapshot.runs.iter().enumerate() {
        ensure!(json!(run.start_id) == starts[i] && json!(run.turn_id) == turn_ids[i]);
    }
    if fixture {
        let late = runtime
            .submit(
                domain,
                "operator",
                new_id()?,
                &Command::Stop {
                    thread_id: thread,
                    run_id: snapshot.runs[1].id,
                },
            )
            .await?;
        ensure!(late.disposition == Disposition::AlreadyDone);
        ensure!(json!(runtime.snapshot(thread).await?.runs) == json!(snapshot.runs));
    }
    check_session(&client, &scope, &binding, &Value::Null).await?;
    runtime.shutdown().await?;
    Ok(())
}
