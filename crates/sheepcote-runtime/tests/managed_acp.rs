//! Real Worker RPCs with a controllable ACP subprocess or an opt-in, loopback-only Pi.
#![cfg(unix)]
use serde_json::{json, Value};
use sheepcote_core::config::{AgentProfileConfig, WorkerConfig};
use sheepcote_core::ports::{
    CallContext, InMemoryTransport, PrincipalRecord, RpcDispatcher, SessionAcceptor, TransportKind,
};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::methods::AgentAccessLevel;
use sheepcote_proto::{RpcId, RpcRequest};
use sheepcote_runtime::{
    spawn_framed_session, SessionConfig, SessionHandle, SessionHandler, SessionRegistry,
    WorkerRuntime,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

const ACP: &str = include_str!("fixtures/managed_acp.cjs");

fn id() -> Value {
    static NEXT: AtomicI64 = AtomicI64::new(1);
    json!(format!(
        "32fd025b-b9a1-4db8-974e-{:012x}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

struct Client;

#[async_trait::async_trait]
impl SessionHandler for Client {
    async fn handle_request(
        &self,
        _: SessionHandle,
        _: RpcRequest,
    ) -> sheepcote_proto::RpcResponse {
        panic!("unexpected reverse RPC")
    }
}

async fn connect(worker: &WorkerRuntime, principal: PrincipalRecord) -> SessionHandle {
    let (client, server) = InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    worker.accept_session(principal.clone(), server).await;
    spawn_framed_session(
        principal,
        client,
        Arc::new(Client),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    )
}

struct Subscription {
    channel: u32,
    rx: tokio::sync::mpsc::Receiver<Frame>,
}

impl Subscription {
    async fn recv(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(5), self.rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn event(&mut self) -> Value {
        let frame = self.recv().await;
        assert_eq!(frame.kind, FrameKind::Data, "{frame:?}");
        serde_json::from_slice(&frame.payload).unwrap()
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    client: SessionHandle,
    worker: Arc<WorkerRuntime>,
    ctx: CallContext,
    scope: Value,
    window: Value,
    binding: Value,
    access: AgentAccessLevel,
    requests: Value,
}

impl Fixture {
    async fn new(stage: &str, limit: usize) -> Option<Self> {
        let node = std::process::Command::new("node")
            .arg("--version")
            .output()
            .ok()?;
        assert!(node.status.success());
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fixture.js");
        std::fs::write(&script, ACP).unwrap();
        let profile = AgentProfileConfig {
            binary: Some("node".into()),
            args: vec![script.to_string_lossy().into_owned()],
            managed_execution: true,
            exclusive_workspace: stage != "no_exclusive_writer",
            allowed_session_mcp_names: vec!["probe".into()],
            default_model: (stage == "session/set_config_option").then(|| "fixture-model".into()),
            access_args: sheepcote_core::config::AgentAccessArgsConfig {
                read_only: vec!["--read-only".into()],
                workspace: vec!["--workspace".into()],
                full: vec![],
            },
            env: [
                (
                    "FIXTURE_ROOT".into(),
                    dir.path().to_string_lossy().into_owned(),
                ),
                ("FIXTURE_STAGE".into(), stage.into()),
            ]
            .into(),
            ..Default::default()
        };
        let cwd = dir.path().to_owned();
        Some(Self::with_profile(dir, cwd, profile, limit).await)
    }

    async fn with_profile(
        dir: tempfile::TempDir,
        cwd: PathBuf,
        profile: AgentProfileConfig,
        limit: usize,
    ) -> Self {
        let cases: Value = serde_json::from_str(include_str!(
            "../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
        ))
        .unwrap();
        let access = profile.max_access;
        let cancel_grace = if profile.preset.as_deref() == Some("pi") {
            5
        } else {
            1
        };
        let worker = WorkerRuntime::new(
            "test-worker".into(),
            WorkerConfig {
                state_dir: dir.path().join("state"),
                machine_allowed_roots: vec![cwd.clone()],
                allowed_exec_prefixes: vec![vec![
                    "node".into(),
                    dir.path().join("fixture.js").to_string_lossy().into_owned(),
                    "--mcp".into(),
                ]],
                strip_env_prefixes: vec!["PRIVATE_".into()],
                agent_profiles: [("fixture".into(), profile)].into(),
                exec_domain_owners: [(
                    cases["requests"]["start_a"]["params"]["scope"]["domain_id"]
                        .as_str()
                        .unwrap()
                        .into(),
                    "default".into(),
                )]
                .into(),
                max_concurrent_agent_turns: limit,
                agent_turn_event_buffer: "384KiB".into(),
                agent_total_event_buffer: "384KiB".into(),
                agent_attach_stall_timeout_s: 1,
                agent_cancel_grace_s: cancel_grace,
                agent_max_turn_duration_s: 20,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);
        let mut f = Self {
            dir,
            client: connect(&worker, ctx.principal.clone()).await,
            worker,
            ctx,
            scope: Value::Null,
            window: Value::Null,
            binding: Value::Null,
            access,
            requests: cases["requests"].clone(),
        };
        let caps = f
            .ok(
                "capabilities",
                json!({"machine_id":"test-worker","profile_id":"fixture"}),
            )
            .await;
        assert!(caps["features"]
            .as_array()
            .unwrap()
            .contains(&json!("release_evidence")));
        assert!(caps["features"]
            .as_array()
            .unwrap()
            .contains(&json!("replay")));
        let mut acquire = f.requests["start_a"]["params"]["scope"].clone();
        acquire["worker_store_id"] = caps["worker_store_id"].clone();
        acquire
            .as_object_mut()
            .unwrap()
            .remove("control_generation");
        acquire["request_id"] = id();
        let grant = f.ok("control_acquire", acquire.clone()).await;
        acquire.as_object_mut().unwrap().remove("request_id");
        acquire["control_generation"] = grant["control_generation"].clone();
        f.scope = acquire;
        f.window = grant["window_id"].clone();
        f.binding = f.open(cwd).await;
        f
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let r = self
            .client
            .call_rpc(format!("agent.exec.{method}"), params)
            .await
            .unwrap();
        serde_json::to_value(r).unwrap()
    }

    async fn subscribe(&self, method: &str, params: Value) -> (Value, Subscription) {
        let result = self.ok(method, params).await;
        let channel = result["channel"].as_u64().unwrap() as u32;
        let rx = self.client.register_channel(channel, 64);
        (result, Subscription { channel, rx })
    }

    async fn ok(&self, method: &str, params: Value) -> Value {
        let r = self.call(method, params).await;
        assert!(r["error"].is_null(), "{method}: {r}");
        r["result"].clone()
    }

    async fn denied(&self, method: &str, params: Value, reason: &str) {
        let r = self.call(method, params).await;
        assert_eq!(r["error"]["data"]["details"]["reason"], reason, "{r}");
    }

    async fn open(&self, cwd: PathBuf) -> Value {
        self.ok("session_open",json!({"scope":self.scope,"window_id":self.window,"operation_id":id(),"profile_id":"fixture","cwd":cwd,"extra_dirs":[],"mcp_servers":[],"access":self.access})).await["value"]["binding"].clone()
    }

    fn mcp_open(&self) -> Value {
        json!({
            "scope":self.scope,"window_id":self.window,"operation_id":id(),"profile_id":"fixture",
            "cwd":self.dir.path(),"extra_dirs":[],"access":"workspace",
            "mcp_servers":[{"transport":"stdio","name":"probe","command":"node",
                "args":[self.dir.path().join("fixture.js"),"--mcp"],"env":{"FIXTURE_TOKEN":"volatile-mcp-secret"}}]
        })
    }

    fn request(&self, name: &str) -> Value {
        let mut p = self.requests[name]["params"].clone();
        p["scope"] = self.scope.clone();
        if p.get("window_id").is_some() {
            p["window_id"] = self.window.clone();
        }
        if p.get("binding").is_some() {
            p["binding"] = self.binding.clone();
        }
        p
    }

    async fn get(&self) -> Value {
        self.ok("get_operation", self.request("get_a")).await
    }

    async fn inspect(&self) -> Value {
        self.ok(
            "inspect_session",
            json!({"scope":self.scope,"binding":self.binding}),
        )
        .await
    }

    async fn request_write(&self, mut start: Value) -> Value {
        start["access"] = json!("workspace");
        start["prompt"] = json!([{"type":"text","text":"permission"}]);
        let a = self.ok("start", start).await;
        let pending = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let p = self.inspect().await;
                if let Some(pending) = p["pending_permissions"].get(0) {
                    break pending.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pending["tool_summary"], "edit");
        assert_eq!(pending["start_id"], a["operation_id"]);
        assert_eq!(pending["turn_id"], a["value"]["turn_id"]);
        json!({
            "scope":self.scope, "window_id":self.window, "operation_id":id(),
            "start_id":pending["start_id"], "turn_id":pending["turn_id"],
            "permission_id":pending["permission_id"], "permission_revision":pending["permission_revision"],
            "decision":"allow"
        })
    }

    async fn released(&self, start: &Value) {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let p = self
                    .ok(
                        "get_operation",
                        json!({"scope":self.scope,"operation_id":start}),
                    )
                    .await;
                if p["execution"]["released"] == true {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("start {start} not released: {:?}", self.events()));
    }

    fn events(&self) -> Vec<Value> {
        std::fs::read_to_string(self.dir.path().join("trace"))
            .unwrap_or_default()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }

    async fn stage(&self, kind: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(event) = self.events().into_iter().find(|v| v["kind"] == kind) {
                    break event;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("stage {kind}: {:?}", self.events()))
    }

    async fn state(&self, key: &str, value: Value) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let r = self.get().await;
                if r["execution"][key] == value {
                    return r;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("state {key}={value}: {:?}", self.events()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_requires_replay_and_mode_specific_approval_rights() {
    let Some(mut f) = Fixture::new("", 2).await else {
        return;
    };
    let mut member = PrincipalRecord::local_admin();
    member.roles = vec!["member".into()];
    member.allowed_agent_profiles = Some(vec!["fixture".into()]);
    member.allowed_methods = [
        "capabilities",
        "control_*",
        "start",
        "cancel",
        "session_*",
        "inspect_session",
        "get_operation",
        "ack",
        "list_unsettled",
        "watch",
    ]
    .map(|m| format!("agent.exec.{m}"))
    .into();
    for replay in [false, true] {
        f.ok(
            "control_release",
            json!({"scope":f.scope,"request_id":id()}),
        )
        .await;
        if replay {
            member
                .allowed_methods
                .push("agent.exec.output_attach".into());
        }
        f.client = connect(&f.worker, member.clone()).await;
        let caps = f
            .client
            .call_rpc(
                "agent.exec.capabilities",
                json!({"machine_id":"test-worker","profile_id":"fixture"}),
            )
            .await
            .unwrap()
            .result
            .unwrap();
        let features = caps["features"].as_array().unwrap();
        assert!(features.contains(&json!("managed_session")));
        assert_eq!(features.contains(&json!("replay")), replay);
        assert!(!features.contains(&json!("scoped_approval")));
        let mut acquire = f.scope.clone();
        acquire
            .as_object_mut()
            .unwrap()
            .remove("control_generation");
        acquire["request_id"] = id();
        let grant = f.ok("control_acquire", acquire).await;
        f.scope["control_generation"] = grant["control_generation"].clone();
        f.window = grant["window_id"].clone();
        if replay {
            let mut open = json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),
                "profile_id":"fixture","cwd":f.dir.path(),"extra_dirs":[],"mcp_servers":[],"access":"read_only"});
            let readonly = f.ok("session_open", open.clone()).await;
            let mut start = f.request("start_b");
            start["binding"] = readonly["value"]["binding"].clone();
            start["approval_mode"] = json!("policy");
            start["access"] = json!("workspace");
            f.denied("start", start, "access_denied").await;

            // A client cannot assert a parent or override the authenticated profile grant.
            open["operation_id"] = id();
            open["parent_session_id"] = f.binding["session_id"].clone();
            f.denied("session_open", open, "invalid_spec").await;
            let mut forged = f.request("retry_b");
            forged["profile_id"] = json!("fixture");
            f.denied("start", forged, "invalid_spec").await;
            assert!(f.events().is_empty());
        }
        for mode in ["interactive", "hybrid", "policy"] {
            let mut start = f.request("start_a");
            start["operation_id"] = id();
            start["approval_mode"] = json!(mode);
            start["prompt"] = json!([{"type":"text","text":"done"}]);
            if replay && mode == "policy" {
                assert!(f.events().is_empty());
                f.ok("start", start.clone()).await;
                f.released(&start["operation_id"]).await;
            } else {
                f.denied("start", start.clone(), "access_denied").await;
                f.denied("start", start.clone(), "access_denied").await;
                let receipt = f
                    .ok(
                        "get_operation",
                        json!({"scope":f.scope,"operation_id":start["operation_id"]}),
                    )
                    .await;
                assert_eq!(receipt["value"]["outcome"], "not_started");
            }
        }
    }
    assert_eq!(
        f.events().iter().filter(|e| e["kind"] == "prompt").count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_replays_commits_and_follows_live_permissions_until_handoff() {
    let Some(f) = Fixture::new("", 2).await else {
        return;
    };
    let snapshot = f.ok("list_unsettled", json!({"scope":f.scope})).await;
    assert_eq!(snapshot["snapshot_cursor"], "0");
    let watch = |after: &str| json!({"scope": f.scope, "after_cursor":after});
    f.denied("watch", watch("1"), "cursor_gap").await;
    f.denied("watch", watch("18446744073709551616"), "cursor_gap")
        .await;
    let (_, mut live) = f.subscribe("watch", watch("0")).await;
    let mut start = f.request("start_a");
    start["access"] = json!("workspace");
    start["prompt"] = json!([{"type":"text","text":"permission"}]);
    let a = f.ok("start", start).await;
    let mut events = vec![];
    loop {
        let event = live.event().await;
        assert_eq!(event["cursor"], (events.len() + 1).to_string());
        assert_eq!(event["domain_id"], f.scope["domain_id"]);
        assert_eq!(event["worker_store_id"], f.scope["worker_store_id"]);
        assert_eq!(event["payload"]["start_id"], a["operation_id"]);
        let pending = event["kind"] == "permission_changed";
        events.push(event);
        if pending {
            break;
        }
    }
    assert_eq!(events[0]["payload"]["phase"], "preparing");
    let snapshot = f.inspect().await;
    assert_eq!(
        snapshot["pending_permissions"][0],
        events.last().unwrap()["payload"]
    );
    let (_, mut replay) = f.subscribe("watch", watch("1")).await;
    for event in &events[1..] {
        assert_eq!(replay.event().await, *event);
    }
    f.ok("control_renew", json!({"scope":f.scope,"request_id":id()}))
        .await;
    f.ok("cancel", f.request("cancel_a")).await;
    let mut kinds = Vec::new();
    loop {
        let event = live.event().await;
        assert_eq!(event, replay.event().await);
        assert_eq!(event["cursor"], (events.len() + 1).to_string());
        let kind = event["kind"].as_str().unwrap().to_owned();
        if kind == "permission_changed" {
            assert_eq!(event["payload"]["state"], "revoked");
        }
        events.push(event);
        if kind == "execution_released" {
            break;
        }
        if kind != "execution_changed" {
            kinds.push(kind);
        }
    }
    assert_eq!(kinds, ["permission_changed", "turn_finished"]);
    assert_eq!(events.last().unwrap()["payload"]["released"], true);
    let mut last = 0;
    for event in &events {
        if event["kind"] != "permission_changed" {
            let state = &event["payload"];
            let seq = state["last_seq"].as_str().unwrap().parse::<u64>().unwrap();
            assert!(seq >= last);
            if state["phase"] == "waiting_permission" {
                assert!(seq > 0);
            }
            last = seq;
        }
    }
    assert_eq!(last.to_string(), f.get().await["execution"]["last_seq"]);
    let latest = f.ok("list_unsettled", json!({"scope":f.scope})).await;
    assert_eq!(latest["snapshot_cursor"], events.len().to_string());
    let other = connect(&f.worker, PrincipalRecord::local_admin()).await;
    let denied = other
        .call_rpc("agent.exec.watch", watch("0"))
        .await
        .unwrap();
    assert_eq!(
        denied.error.unwrap().data.unwrap().details.unwrap()["reason"],
        "stale_control"
    );
    f.ok(
        "control_release",
        json!({"scope":f.scope,"request_id":id()}),
    )
    .await;
    for mut reader in [live, replay] {
        let close = reader.recv().await.parse_close().unwrap().unwrap();
        assert_eq!(close.reason.as_deref(), Some("stale_control"));
    }
    let mut acquire = f.scope.clone();
    acquire
        .as_object_mut()
        .unwrap()
        .remove("control_generation");
    acquire["runtime_id"] = id();
    acquire["request_id"] = id();
    let grant = other
        .call_rpc("agent.exec.control_acquire", acquire.clone())
        .await
        .unwrap()
        .result
        .unwrap();
    acquire.as_object_mut().unwrap().remove("request_id");
    acquire["control_generation"] = grant["control_generation"].clone();
    let result = other
        .call_rpc(
            "agent.exec.watch",
            json!({"scope":acquire,"after_cursor":"0"}),
        )
        .await
        .unwrap()
        .result
        .unwrap();
    let channel = result["channel"].as_u64().unwrap() as u32;
    let mut reconnected = Subscription {
        channel,
        rx: other.register_channel(channel, 64),
    };
    for event in events {
        assert_eq!(reconnected.event().await, event);
    }
    other.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_readers_are_independent_read_only_and_report_evicted_prefix() {
    let Some(f) = Fixture::new("", 2).await else {
        return;
    };
    let attach =
        |start: &Value, after: &str| json!({"scope":f.scope,"start_id":start,"after_seq":after});
    f.denied("output_attach", attach(&id(), "0"), "not_found")
        .await;
    let a = f.ok("start", f.request("start_a")).await;
    let start = &a["operation_id"];
    let (headers, mut first) = f.subscribe("output_attach", attach(start, "0")).await;
    assert_eq!(headers["earliest_seq"], "1");
    assert_eq!(headers["truncated"], false);
    let (_, mut second) = f.subscribe("output_attach", attach(start, "0")).await;
    assert_ne!(first.channel, second.channel);
    let mut seen = vec![];
    loop {
        let frame = first.event().await;
        assert_eq!(second.event().await, frame);
        assert_eq!(frame["seq"], (seen.len() + 1).to_string());
        let answer = frame["event"]["text"] == "answer";
        seen.push(frame);
        if answer {
            break;
        }
    }
    assert_eq!(
        f.get().await["execution"]["last_seq"],
        seen.len().to_string()
    );
    let snapshot = f.ok("list_unsettled", json!({"scope":f.scope})).await;
    let item = snapshot["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["operation_id"] == *start)
        .unwrap();
    assert_eq!(item["execution"]["last_seq"], seen.len().to_string());
    f.client
        .send_frame(Frame::data(first.channel, br#"{"type":"cancel"}"#.to_vec()));
    let close = first.recv().await.parse_close().unwrap().unwrap();
    assert_eq!(close.reason.as_deref(), Some("access_denied"));
    f.client.send_close(second.channel, None);
    assert_eq!(second.recv().await.kind, FrameKind::Close);
    assert_eq!(f.get().await["execution"]["cancel_requested"], false);
    f.ok("cancel", f.request("cancel_a")).await;
    f.released(start).await;
    let (headers, mut replay) = f.subscribe("output_attach", attach(start, "1")).await;
    for event in &seen[1..] {
        assert_eq!(replay.event().await, *event);
    }
    let last: usize = headers["last_seq"].as_str().unwrap().parse().unwrap();
    for seq in seen.len() + 1..=last {
        assert_eq!(replay.event().await["seq"], seq.to_string());
    }
    assert_eq!(replay.recv().await.kind, FrameKind::Close);
    f.denied(
        "output_attach",
        attach(start, &(last + 1).to_string()),
        "cursor_gap",
    )
    .await;
    let mut b = f.request("start_b");
    b["prompt"] = json!([{"type":"text","text":"flood"}]);
    let b = f.ok("start", b).await;
    f.released(&b["operation_id"]).await;
    let (headers, mut tail) = f
        .subscribe("output_attach", attach(&b["operation_id"], "0"))
        .await;
    assert_eq!(headers["truncated"], true);
    let earliest: u64 = headers["earliest_seq"].as_str().unwrap().parse().unwrap();
    let last: u64 = headers["last_seq"].as_str().unwrap().parse().unwrap();
    assert!(earliest > 1 && earliest <= last);
    for seq in earliest..=last {
        let frame = tail.recv().await;
        assert_eq!(frame.kind, FrameKind::Data);
        f.client
            .send_credit(tail.channel, frame.payload.len() as u32);
        let event: Value = serde_json::from_slice(&frame.payload).unwrap();
        assert_eq!(event["seq"], seq.to_string());
    }
    assert_eq!(tail.recv().await.kind, FrameKind::Close);
    assert_eq!(
        f.events().iter().filter(|e| e["kind"] == "prompt").count(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_stall_and_global_eviction_do_not_lose_terminal_evidence() {
    let Some(f) = Fixture::new("", 2).await else {
        return;
    };
    let flood = |name| {
        let mut p = f.request(name);
        p["prompt"] = json!([{"type":"text","text":"flood"}]);
        p
    };
    let a = f.ok("start", flood("start_a")).await;
    f.released(&a["operation_id"]).await;
    let query = json!({"scope":f.scope,"start_id":a["operation_id"],"after_seq":"0"});
    let (headers, mut slow) = f.subscribe("output_attach", query.clone()).await;
    let last = headers["last_seq"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    // Withhold Credit. The unsent tail is smaller than a full scheduler queue.
    loop {
        let frame = slow.recv().await;
        if frame.kind == FrameKind::Close {
            let close = frame.parse_close().unwrap().unwrap();
            assert_eq!(close.reason.as_deref(), Some("slow_consumer"));
            break;
        }
    }
    let b = f.ok("start", flood("start_b")).await;
    f.released(&b["operation_id"]).await;
    let (evicted, mut empty) = f.subscribe("output_attach", query).await;
    assert_eq!(evicted["truncated"], true);
    assert_eq!(evicted["earliest_seq"], (last + 1).to_string());
    assert_eq!(evicted["last_seq"], last.to_string());
    assert_eq!(empty.recv().await.kind, FrameKind::Close);
    let state = &f.get().await["execution"];
    assert_eq!(state["last_seq"], last.to_string());
    assert_eq!(state["released"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_merges_partial_reply_but_not_resume_history() {
    let Some(f) = Fixture::new("usage", 1).await else {
        return;
    };
    f.ok("start", f.request("start_a")).await;
    let a = f.state("released", json!(true)).await;
    assert_eq!(
        a["execution"]["usage"],
        json!({
            "input_tokens":"7", "output_tokens":"3", "context_tokens":"12", "context_limit":"128"
        })
    );
    let mut b = f.request("start_b");
    b["prompt"] = json!([{"type":"text","text":"done"}]);
    f.ok("start", b.clone()).await;
    f.released(&b["operation_id"]).await;
    assert!(f.events().iter().any(|e| e["kind"] == "session/resume"));
    let result = f
        .ok(
            "get_operation",
            json!({"scope":f.scope,"operation_id":b["operation_id"]}),
        )
        .await;
    assert!(result["execution"].get("usage").is_none(), "{result}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_retry_cancel_finish_release_then_b_and_historical_busy() {
    let Some(f) = Fixture::new("", 2).await else {
        eprintln!("SKIP: node required");
        return;
    };
    let a = f.ok("start", f.request("start_a")).await;
    f.stage("prompt").await;
    assert_eq!(f.ok("start", f.request("start_a")).await, a);
    f.denied("start", f.request("changed_a"), "operation_conflict")
        .await;
    f.state("input_ack", json!(true)).await;
    std::fs::write(f.dir.path().join("hold_release"), "").unwrap();
    let cancelled = f.ok("cancel", f.request("cancel_a")).await;
    assert_eq!(cancelled["value"]["disposition"], "requested");
    assert_eq!(f.ok("cancel", f.request("cancel_a")).await, cancelled);
    let terminal = f.state("phase", json!("finished")).await;
    assert_eq!(terminal["execution"]["released"], false);
    assert_eq!(terminal["execution"]["stop_reason"], "cancelled");
    f.denied("start", f.request("start_b"), "session_busy")
        .await;
    std::fs::remove_file(f.dir.path().join("hold_release")).unwrap();
    f.state("released", json!(true)).await;
    f.denied("start", f.request("start_b"), "session_busy")
        .await;
    let b = f.ok("start", f.request("retry_b")).await;
    assert_ne!(a["value"]["turn_id"], b["value"]["turn_id"]);
    tokio::time::timeout(Duration::from_secs(8), async {
        while f.events().iter().filter(|e| e["kind"] == "prompt").count() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.inspect().await["active_start_id"], b["operation_id"]);
    let mut old = f.request("cancel_a");
    old["operation_id"] = id();
    assert_eq!(
        f.ok("cancel", old).await["value"]["disposition"],
        "already_finished"
    );
    assert_eq!(f.inspect().await["active_start_id"], b["operation_id"]);
    let prompts: Vec<_> = f
        .events()
        .into_iter()
        .filter(|e| e["kind"] == "prompt")
        .collect();
    assert_eq!(
        prompts
            .iter()
            .map(|p| p["text"].clone())
            .collect::<Vec<_>>(),
        vec![json!("A"), json!("B")]
    );
    assert_eq!(prompts[0]["sid"], prompts[1]["sid"]);
    assert_ne!(prompts[0]["pid"], prompts[1]["pid"]);
    let alias = f.worker.dispatch(&f.ctx, RpcRequest::new(RpcId::Number(1), "agent.session_open", json!({"profile_id":"fixture","cwd":f.dir.path(),"native_session_id":prompts[0]["sid"]}))).await;
    assert!(alias.error.is_some());
    f.ok("cancel",json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"target_start_id":b["operation_id"],"reason":"shutdown"})).await;
    f.released(&b["operation_id"]).await;
}

async fn stop_after_live_input(f: &Fixture) {
    for (slot, token, reason) in [("A", "HOLD", "cancelled"), ("B", "OK", "completed")] {
        let request = f.request(if slot == "A" { "start_a" } else { "start_b" });
        let start = f.ok("start", request.clone()).await;
        assert_eq!(f.ok("start", request).await, start);
        let id = &start["operation_id"];
        let (header, mut output) = f
            .subscribe(
                "output_attach",
                json!({
                    "scope":f.scope,"start_id":id,"after_seq":"0"
                }),
            )
            .await;
        assert_eq!(header["truncated"], false);
        let mut input = false;
        let mut reply = String::new();
        // Do not wait for input_ack to stop: Tachikoma returns session/prompt after idle.
        while !input || reply != token {
            let frame = tokio::time::timeout(Duration::from_secs(20), output.rx.recv())
                .await
                .expect("no Pi output")
                .expect("output channel ended");
            assert_eq!(
                frame.kind,
                FrameKind::Data,
                "{slot}: missing live prompt or reply"
            );
            f.client
                .send_credit(output.channel, frame.payload.len() as u32);
            let event: Value = serde_json::from_slice(&frame.payload).unwrap();
            if !event["scope_session_id"].is_null() || !event["scope_tool_call_id"].is_null() {
                continue;
            }
            let e = &event["event"];
            match e["type"].as_str() {
                Some("user_message") => {
                    assert!(!input && e["text"] == slot);
                    assert!(e["message_id"].as_str().is_some_and(|s| !s.is_empty()));
                    input = true;
                }
                Some("text_delta") => {
                    reply.push_str(e["text"].as_str().unwrap());
                    assert!(token.starts_with(&reply), "unexpected model output");
                }
                _ => {}
            }
        }
        if slot == "A" {
            let cancel = f.ok("cancel", f.request("cancel_a")).await;
            assert_eq!(cancel["value"]["disposition"], "requested");
        }
        f.released(id).await;
        let result = f
            .ok("get_operation", json!({"scope":f.scope,"operation_id":id}))
            .await;
        let state = &result["execution"];
        assert_eq!(state["input_ack"], true);
        assert_eq!(state["effects"], "confirmed");
        assert_eq!(state["stop_reason"], reason);
        assert_eq!(state["cancel_requested"], slot == "A");
        eprintln!("{slot}: input_ack=true stop_reason={reason} released=true");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_before_prompt_response_then_resume() {
    let Some(f) = Fixture::new("delayed_ack", 1).await else {
        return;
    };
    stop_after_live_input(&f).await;
    let prompts: Vec<_> = f
        .events()
        .into_iter()
        .filter(|e| e["kind"] == "prompt")
        .collect();
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[0]["sid"], prompts[1]["sid"]);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "operator only: run tests/sc6/pi_local.py with an isolated Pi home and loopback model"]
async fn real_pi_acp_stop_then_continue() {
    let root = PathBuf::from(std::env::var_os("SC6_PI_ROOT").expect("run tests/sc6/pi_local.py"));
    let profile = AgentProfileConfig {
        preset: Some("pi".into()),
        binary: Some("/usr/bin/unshare".into()),
        args: ["--user", "--map-root-user", "--mount", "--propagation", "private", "--", "/bin/sh", "-ec"]
            .map(String::from).into(),
        managed_execution: true,
        max_access: AgentAccessLevel::ReadOnly,
        access_args: sheepcote_core::config::AgentAccessArgsConfig {
            read_only: vec![r#"mount --bind "$PWD" "$PWD"
                mount -o remount,bind,ro "$PWD"
                cd "$PWD"
                echo $$ >> "$SC6_PI_ROOT/groups"
                exec setpriv --no-new-privs --bounding-set=-all --inh-caps=-all --ambient-caps=-all "$PI_ACP_PI_COMMAND" --mode rpc --acp"#.into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let f = Fixture::with_profile(tempfile::tempdir().unwrap(), root.join("cwd"), profile, 1).await;
    stop_after_live_input(&f).await;
    std::fs::write(root.join("finished"), "ok").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_before_start_never_launches_the_prevented_operation() {
    let Some(f) = Fixture::new("", 1).await else {
        eprintln!("SKIP: node required");
        return;
    };
    assert_eq!(
        f.ok("cancel", f.request("cancel_a")).await["value"]["disposition"],
        "prevented"
    );
    f.denied("start", f.request("start_a"), "start_prevented")
        .await;
    assert_eq!(f.get().await["status"], "prevented");
    let mut start = f.request("retry_b");
    start["prompt"] = json!([{"type":"text","text":"done"}]);
    let b = f.ok("start", start).await;
    f.released(&b["operation_id"]).await;
    let events = f.events();
    assert_eq!(events.iter().filter(|e| e["kind"] == "spawn").count(), 1);
    assert_eq!(
        events.iter().find(|e| e["kind"] == "prompt").unwrap()["text"],
        "done"
    );
}

fn assert_mcp_reaped(f: &Fixture, count: usize) {
    use nix::{
        errno::Errno,
        sys::signal::{kill, killpg},
        unistd::Pid,
    };
    let events = f.events();
    for kind in ["spawn", "mcp_initialize", "mcp_term"] {
        let matching: Vec<_> = events.iter().filter(|e| e["kind"] == kind).collect();
        assert_eq!(matching.len(), count, "{events:?}");
        for e in matching {
            let pid = Pid::from_raw(e["pid"].as_i64().unwrap() as i32);
            assert_eq!(kill(pid, None), Err(Errno::ESRCH));
            if kind == "spawn" {
                assert_eq!(killpg(pid, None), Err(Errno::ESRCH));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_mcp_is_volatile_scoped_and_reaped_before_release() {
    let Some(mut f) = Fixture::new("mcp", 1).await else {
        return;
    };
    let open = f.mcp_open();
    let result = f.ok("session_open", open.clone()).await;
    assert_eq!(f.ok("session_open", open).await, result);
    assert!(!result.to_string().contains("volatile-mcp-secret"));
    assert!(f.events().is_empty());
    let plain = std::mem::replace(&mut f.binding, result["value"]["binding"].clone());
    let mut close =
        json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"binding":f.binding});
    let a = f.ok("start", f.request("start_a")).await;
    f.stage("mcp_ready").await;
    f.stage("prompt").await;
    assert_eq!(f.ok("start", f.request("start_a")).await, a);
    f.denied("session_close", close.clone(), "session_busy")
        .await;
    f.ok("cancel", f.request("cancel_a")).await;
    f.released(&a["operation_id"]).await;
    assert_mcp_reaped(&f, 1);
    let mut b = f.request("start_b");
    b["prompt"][0]["text"] = json!("done");
    f.ok("start", b.clone()).await;
    f.released(&b["operation_id"]).await;
    assert_mcp_reaped(&f, 2);
    let events = f.events();
    for (kind, n) in [
        ("session/new", 1),
        ("session/resume", 1),
        ("prompt", 2),
        ("mcp_ready", 2),
    ] {
        assert_eq!(events.iter().filter(|e| e["kind"] == kind).count(), n);
    }
    close["operation_id"] = id();
    f.ok("session_close", close).await;
    f.denied("start", f.request("retry_b"), "binding_conflict")
        .await;
    b["binding"] = plain;
    b["operation_id"] = id();
    f.ok("start", b.clone()).await;
    f.released(&b["operation_id"]).await;
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| e["kind"] == "mcp_initialize")
            .count(),
        2
    );
    let db = std::fs::read(f.dir.path().join("state/worker_sessions.redb")).unwrap();
    let token = b"volatile-mcp-secret";
    assert!(!db.windows(token.len()).any(|w| w == token));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_mcp_rejects_invalid_specs_and_never_falls_back() {
    let Some(mut f) = Fixture::new("", 1).await else {
        return;
    };
    for (field, value, reason) in [
        ("name", json!("other"), "access_denied"),
        ("args", json!(["-e", "not permitted"]), "access_denied"),
        ("env", json!({"PRIVATE_KEY":"x"}), "access_denied"),
        ("env", json!({"node_options":"x"}), "access_denied"),
        ("env", json!({"PATH=x":"y"}), "invalid_spec"),
    ] {
        let mut open = f.mcp_open();
        open["mcp_servers"][0][field] = value;
        f.denied("session_open", open, reason).await;
    }
    let mut duplicate = f.mcp_open();
    let spec = &duplicate["mcp_servers"][0];
    duplicate["mcp_servers"] = json!([spec, spec]);
    f.denied("session_open", duplicate, "invalid_spec").await;
    f.binding = f.ok("session_open", f.mcp_open()).await["value"]["binding"].clone();
    assert!(f.events().is_empty());
    f.ok("start", f.request("start_a")).await;
    let result = f.state("released", json!(true)).await;
    assert_eq!(result["execution"]["stop_reason"], "failed");
    assert!(f.events().iter().all(|e| !matches!(
        e["kind"].as_str(),
        Some("session/new" | "prompt" | "mcp_initialize")
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_during_mcp_handshake_reaps_child_without_prompt() {
    let Some(mut f) = Fixture::new("mcp_wait", 1).await else {
        return;
    };
    f.binding = f.ok("session_open", f.mcp_open()).await["value"]["binding"].clone();
    f.ok("start", f.request("start_a")).await;
    f.stage("mcp_initialize").await;
    f.ok("cancel", f.request("cancel_a")).await;
    let result = f.state("released", json!(true)).await;
    assert_eq!(result["execution"]["stop_reason"], "cancelled");
    assert_eq!(result["execution"]["effects"], "unknown");
    assert_mcp_reaped(&f, 1);
    assert!(!f.events().iter().any(|e| e["kind"] == "prompt"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_during_initialize_binding_and_model_never_dispatches_prompt() {
    for stage in ["initialize", "session/new", "session/set_config_option"] {
        let Some(f) = Fixture::new(stage, 1).await else {
            eprintln!("SKIP: node required");
            return;
        };
        f.ok("start", f.request("start_a")).await;
        f.stage(stage).await;
        f.ok("cancel", f.request("cancel_a")).await;
        let result = f.state("released", json!(true)).await;
        assert_eq!(result["execution"]["stop_reason"], "cancelled");
        assert!(!f.events().iter().any(|e| e["kind"] == "prompt"), "{stage}");
        f.worker.harness.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_during_cold_resume_or_load_never_sends_a_second_prompt() {
    for stage in ["session/resume", "session/load"] {
        let Some(f) = Fixture::new(stage, 1).await else {
            return;
        };
        let mut a = f.request("start_a");
        a["prompt"] = json!([{"type":"text","text":"done"}]);
        f.ok("start", a.clone()).await;
        f.released(&a["operation_id"]).await;
        let b = f.ok("start", f.request("start_b")).await;
        f.stage(stage).await;
        let mut cancel = f.request("cancel_a");
        cancel["target_start_id"] = b["operation_id"].clone();
        f.ok("cancel", cancel).await;
        f.released(&b["operation_id"]).await;
        let events = f.events();
        for (method, count) in [("prompt", 1), ("spawn", 2), (stage, 1), ("session/new", 1)] {
            assert_eq!(
                events.iter().filter(|e| e["kind"] == method).count(),
                count,
                "{stage}: {events:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_requires_explicit_writer_exclusion_even_with_launcher_flags() {
    let Some(f) = Fixture::new("no_exclusive_writer", 1).await else {
        return;
    };
    let caps = f
        .ok(
            "capabilities",
            json!({"machine_id":"test-worker","profile_id":"fixture"}),
        )
        .await;
    let features = caps["features"].as_array().unwrap();
    assert!(!features.contains(&json!("workspace_exclusion")));
    assert!(features.contains(&json!("enforced_read_only")));
    let mut start = f.request("start_a");
    start["access"] = json!("workspace");
    f.denied("start", start, "unsupported").await;
    assert!(f.events().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_capacity_and_old_start_share_the_reservation() {
    let Some(f) = Fixture::new("", 2).await else {
        eprintln!("SKIP: node required");
        return;
    };
    let same = f.open(f.dir.path().into()).await;
    let other = f.dir.path().join("other");
    std::fs::create_dir(&other).unwrap();
    // The directory is nested, so use a hard read-only execution to isolate capacity.
    let other = f.open(other).await;
    let mut start = f.request("start_a");
    start["access"] = json!("workspace");
    f.ok("start", start).await;
    f.stage("prompt").await;
    let mut busy = f.request("start_b");
    busy["binding"] = same;
    busy["access"] = json!("workspace");
    f.denied("start", busy, "workspace_busy").await;
    let legacy = f
        .worker
        .dispatch(
            &f.ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "agent.session_open",
                json!({"profile_id":"fixture","cwd":f.dir.path()}),
            ),
        )
        .await
        .result
        .unwrap();
    let response=f.worker.dispatch(&f.ctx,RpcRequest::new(RpcId::Number(1),"agent.turn_start",json!({"session_id":legacy["session_id"],"prompt":[{"type":"text","text":"bypass"}]}))).await;
    assert_eq!(
        response.error.unwrap().message,
        "workspace reserved by another execution"
    );
    let mut read = f.request("retry_b");
    read["binding"] = other;
    let reader = f.ok("start", read.clone()).await;
    read["binding"] = f.open(f.dir.path().into()).await;
    read["operation_id"] = id();
    f.denied("start", read, "capacity").await;
    f.ok("cancel", f.request("cancel_a")).await;
    f.state("released", json!(true)).await;
    f.ok("cancel", json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"target_start_id":reader["operation_id"],"reason":"shutdown"})).await;
    f.released(&reader["operation_id"]).await;
    assert!(!f.events().iter().any(|e| e["text"] == "bypass"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_before_cancel_is_immutable_until_and_after_release() {
    let Some(f) = Fixture::new("", 1).await else {
        eprintln!("SKIP: node required");
        return;
    };
    let hold = f.dir.path().join("hold_release");
    std::fs::write(&hold, "").unwrap();
    let mut start = f.request("start_a");
    start["prompt"] = json!([{"type":"text","text":"done"}]);
    f.ok("start", start).await;
    f.stage("term").await;
    let mut terminal = f.get().await;
    assert_eq!(terminal["execution"]["stop_reason"], "completed");
    assert_eq!(terminal["execution"]["cancel_requested"], false);
    assert_eq!(terminal["execution"]["released"], false);
    let cursor = f.inspect().await["cursor"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let late = f.ok("cancel", f.request("cancel_a")).await;
    assert_eq!(late["value"]["disposition"], "already_finished");
    assert_eq!(f.get().await, terminal);
    std::fs::remove_file(hold).unwrap();
    terminal["execution"]["released"] = json!(true);
    assert_eq!(f.state("released", json!(true)).await, terminal);
    assert_eq!(f.ok("cancel", f.request("cancel_a")).await, late);
    assert_eq!(f.get().await, terminal);
    // Only the release may advance the durable event cursor after completion.
    assert_eq!(f.inspect().await["cursor"], (cursor + 1).to_string());
    assert!(!f.events().iter().any(|e| e["kind"] == "session/cancel"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_writer_holds_workspace_and_slot_until_exit() {
    use nix::{errno::Errno, sys::signal::killpg, unistd::Pid};
    let Some(f) = Fixture::new("writer", 1).await else {
        eprintln!("SKIP: node required");
        return;
    };
    let mut b = f.request("start_b");
    b["binding"] = f.open(f.dir.path().into()).await;
    let hold = f.dir.path().join("hold_release");
    std::fs::write(&hold, "").unwrap();
    let mut reply = f.request_write(f.request("start_a")).await;
    let allowed = f.ok("permission_reply", reply.clone()).await;
    assert_eq!(allowed["value"]["disposition"], "allowed");
    let writer = f.stage("write").await;
    let group = Pid::from_raw(writer["pid"].as_i64().unwrap() as i32);
    f.ok("cancel", f.request("cancel_a")).await;
    assert_eq!(f.stage("term").await["pid"], writer["pid"]);
    assert_eq!(f.ok("permission_reply", reply.clone()).await, allowed);
    reply["operation_id"] = id();
    f.denied("permission_reply", reply, "permission_stale")
        .await;
    let active = f.inspect().await;
    assert_eq!(active["pending_permissions"], json!([]));
    assert_eq!(active["execution"]["stop_reason"], "cancelled");
    assert_eq!(active["execution"]["effects"], "unknown");
    assert_eq!(active["execution"]["released"], false);
    f.denied("start", b.clone(), "capacity").await;
    b["operation_id"] = id();
    b["access"] = json!("workspace");
    f.denied("start", b.clone(), "workspace_busy").await;
    killpg(group, None).unwrap();
    std::fs::remove_file(hold).unwrap();
    let released = f.state("released", json!(true)).await;
    assert_eq!(released["execution"]["effects"], "unknown");
    assert_eq!(killpg(group, None), Err(Errno::ESRCH));
    b["operation_id"] = id();
    b["prompt"] = json!([{"type":"text","text":"done"}]);
    let next = f.ok("start", b).await;
    f.released(&next["operation_id"]).await;
    assert_eq!(std::fs::read(f.dir.path().join("writes")).unwrap(), b"x");
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| e["kind"] == "permission_answer")
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cancel_and_approval_resolve_once() {
    let Some(f) = Fixture::new("writer", 1).await else {
        eprintln!("SKIP: node required");
        return;
    };
    let reply = f.request_write(f.request("start_a")).await;
    let status = || f.client.call_rpc("system.status", json!({}));
    let before = status().await.unwrap().result.unwrap();
    assert_eq!(before["active_agent_turns"], 1);
    assert_eq!(before["pending_approvals"], 1);
    let (answer, cancel) = tokio::join!(
        f.call("permission_reply", reply.clone()),
        f.ok("cancel", f.request("cancel_a")),
    );
    assert_eq!(cancel["value"]["disposition"], "requested");
    let retry = f.call("permission_reply", reply.clone()).await;
    assert_eq!(retry["result"], answer["result"]);
    assert_eq!(retry["error"]["data"], answer["error"]["data"]);
    let (_, mut watch) = f
        .subscribe("watch", json!({"scope":f.scope,"after_cursor":"0"}))
        .await;
    let mut states = vec![];
    let settled = loop {
        let event = watch.event().await;
        if event["kind"] == "permission_changed" {
            assert_eq!(event["payload"]["permission_id"], reply["permission_id"]);
            states.push(event["payload"]["state"].clone());
        } else if event["kind"] == "execution_released" {
            break event["payload"].clone();
        }
    };
    assert_eq!(settled["stop_reason"], "cancelled");
    assert_eq!(
        status().await.unwrap().result.unwrap()["pending_approvals"],
        0
    );
    assert_eq!(f.inspect().await["pending_permissions"], json!([]));
    let writes = f.dir.path().join("writes");
    if answer["result"]["value"]["disposition"] == "allowed" {
        assert_eq!(states, ["pending", "allowed"]);
        // Cancel can still win the final tool check after the decision commits.
        if writes.exists() {
            assert_eq!(std::fs::read(writes).unwrap(), b"x");
            assert_eq!(settled["effects"], "unknown");
        }
    } else {
        assert_eq!(
            answer["error"]["data"]["details"]["reason"],
            "permission_stale"
        );
        assert_eq!(states, ["pending", "revoked"]);
        assert!(!writes.exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_permissions_are_revision_bound_and_revoked_by_cancel_or_handoff() {
    let Some(mut f) = Fixture::new("", 2).await else {
        eprintln!("SKIP: node required");
        return;
    };
    for action in ["allow", "cancel", "handoff"] {
        let mut start = f.request("start_a");
        start["operation_id"] = id();
        let mut reply = f.request_write(start).await;
        let start_id = reply["start_id"].clone();
        let revision = reply["permission_revision"].clone();
        reply["permission_revision"] = json!("999");
        f.denied("permission_reply", reply.clone(), "permission_stale")
            .await;
        reply["operation_id"] = id();
        reply["permission_revision"] = revision;
        if action == "cancel" {
            f.ok("cancel",json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"target_start_id":start_id,"reason":"user_stop"})).await;
            f.denied("permission_reply", reply, "permission_stale")
                .await;
        } else if action == "handoff" {
            let (_, mut output) = f
                .subscribe(
                    "output_attach",
                    json!({
                        "scope":f.scope, "start_id":start_id, "after_seq":"0"
                    }),
                )
                .await;
            f.ok(
                "control_release",
                json!({"scope":f.scope,"request_id":id()}),
            )
            .await;
            loop {
                let frame = output.recv().await;
                if frame.kind == FrameKind::Close {
                    let close = frame.parse_close().unwrap().unwrap();
                    assert_eq!(close.reason.as_deref(), Some("stale_control"));
                    break;
                }
            }
            f.denied("permission_reply", reply.clone(), "stale_control")
                .await;
            let mut acquire = f.scope.clone();
            acquire
                .as_object_mut()
                .unwrap()
                .remove("control_generation");
            acquire["runtime_id"] = id();
            acquire["request_id"] = id();
            let grant = f.ok("control_acquire", acquire.clone()).await;
            acquire.as_object_mut().unwrap().remove("request_id");
            acquire["control_generation"] = grant["control_generation"].clone();
            f.denied("start", f.request("start_b"), "stale_control")
                .await;
            let mut cancel = f.request("cancel_a");
            cancel["target_start_id"] = f.request("start_b")["operation_id"].clone();
            f.denied("cancel", cancel, "stale_control").await;
            f.denied("permission_reply", reply.clone(), "stale_control")
                .await;
            f.scope = acquire;
            f.window = grant["window_id"].clone();
            reply["scope"] = f.scope.clone();
            reply["window_id"] = f.window.clone();
            f.denied("permission_reply", reply, "permission_stale")
                .await;
        } else {
            let receipt = f.ok("permission_reply", reply.clone()).await;
            assert_eq!(receipt["value"]["disposition"], "allowed");
            assert_eq!(f.ok("permission_reply", reply.clone()).await, receipt);
            reply["operation_id"] = id();
            reply["decision"] = json!("deny");
            f.denied("permission_reply", reply, "permission_stale")
                .await;
        }
        f.released(&start_id).await;
    }
    // The stale Start and Cancel must not have consumed or prevented B's ID.
    let mut next = f.request("start_b");
    next["prompt"][0]["text"] = json!("done");
    let b = f.ok("start", next).await;
    f.released(&b["operation_id"]).await;
    assert_eq!(f.inspect().await["execution"]["stop_reason"], "completed");
    assert_eq!(
        std::fs::read_to_string(f.dir.path().join("writes")).unwrap(),
        "x"
    );
}
