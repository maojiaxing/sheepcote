//! Real framed Cloud -> Worker routes with a disposable store and a controlled ACP process.
use super::*;
use sheepcote_core::config::{AgentAccessArgsConfig, AgentProfileConfig};
use sheepcote_core::ports::InMemoryTransport;
use std::path::Path;
use tokio::time::{sleep, timeout};

const CASES: &str =
    include_str!("../../../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json");

fn id(n: u32) -> Value {
    json!(format!("b1f266dc-158b-4e9b-9f80-{n:012x}"))
}

struct Client;
#[async_trait]
impl SessionHandler for Client {
    async fn handle_request(&self, _: SessionHandle, _: RpcRequest) -> RpcResponse {
        panic!("unexpected request to client")
    }
}

async fn client(cloud: &CloudRuntime, principal: PrincipalRecord) -> SessionHandle {
    let kind = TransportKind::WebSocketDirect;
    let (server, client) = InMemoryTransport::pair(kind, kind, 64);
    cloud.accept_session(principal, server).await;
    spawn_framed_session(
        PrincipalRecord::local_admin(),
        client,
        Arc::new(Client),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    )
}

async fn call(client: &SessionHandle, method: &str, params: Value) -> Value {
    let response = timeout(Duration::from_secs(5), client.call_rpc(method, params))
        .await
        .unwrap()
        .unwrap();
    serde_json::to_value(response).unwrap()
}

async fn ok(client: &SessionHandle, method: &str, params: Value) -> Value {
    let r = call(client, &format!("agent.exec.{method}"), params).await;
    assert!(r["error"].is_null(), "{method}: {r}");
    r["result"].clone()
}

fn config(root: &Path, owner: &str, domain: &str) -> WorkerConfig {
    let script = root.join("fixture.cjs");
    std::fs::write(
        &script,
        include_str!("../../../tests/fixtures/managed_acp.cjs"),
    )
    .unwrap();
    WorkerConfig {
        state_dir: root.join("worker"),
        machine_allowed_roots: vec![root.to_owned()],
        exec_domain_owners: [(domain.to_owned(), owner.to_owned())].into(),
        agent_profiles: [(
            "fixture".into(),
            AgentProfileConfig {
                binary: Some("node".into()),
                args: vec![script.display().to_string()],
                managed_execution: true,
                access_args: AgentAccessArgsConfig {
                    read_only: vec!["--read-only".into()],
                    ..Default::default()
                },
                env: [
                    ("FIXTURE_ROOT".into(), root.display().to_string()),
                    ("FIXTURE_STAGE".into(), "vectors".into()),
                ]
                .into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    }
}

async fn tunnel(cloud: &CloudRuntime, worker: &Arc<WorkerRuntime>, owner: &str) -> SessionHandle {
    let kind = TransportKind::SshReverseTunnel;
    let (server, peer) = InMemoryTransport::pair(kind, kind, 64);
    let mut principal = PrincipalRecord::local_admin();
    principal.owner_user_id = Some(owner.into());
    cloud.accept_session(principal, server).await;
    worker
        .register_over_framed_transport(peer, None)
        .await
        .unwrap()
}

async fn acquire(client: &SessionHandle, domain: &Value, n: u32) -> (Value, Value) {
    let caps = ok(
        client,
        "capabilities",
        json!({"machine_id":"test-worker","profile_id":"fixture"}),
    )
    .await;
    let mut scope = json!({"machine_id":"test-worker","worker_store_id":caps["worker_store_id"],"domain_id":domain,"runtime_id":id(n)});
    let mut req = scope.clone();
    req["request_id"] = id(n + 1);
    let grant = ok(client, "control_acquire", req).await;
    scope["control_generation"] = grant["control_generation"].clone();
    (scope, grant["window_id"].clone())
}

async fn open(client: &SessionHandle, root: &Path, scope: &Value, window: &Value) -> Value {
    ok(client,"session_open",json!({"scope":scope,"window_id":window,"operation_id":id(10),"profile_id":"fixture","cwd":root,"access":"read_only","extra_dirs":[],"mcp_servers":[]})).await["value"]["binding"].clone()
}

fn prompts(root: &Path) -> Vec<Value> {
    std::fs::read_to_string(root.join("trace"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["kind"] == "prompt")
        .map(|event| event["text"].clone())
        .collect()
}

async fn wait_for(
    client: &SessionHandle,
    scope: &Value,
    start: &Value,
    field: &str,
    expected: Value,
) -> Value {
    timeout(Duration::from_secs(8), async {
        loop {
            let receipt = ok(
                client,
                "get_operation",
                json!({"scope":scope,"operation_id":start}),
            )
            .await;
            if receipt["execution"][field] == expected {
                return receipt;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloud_v01_through_v08_with_real_worker() {
    if std::process::Command::new("node")
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }
    let vectors: Value = serde_json::from_str(CASES).unwrap();
    let sample = &vectors["requests"]["start_a"]["params"];
    let domain = &sample["scope"]["domain_id"];
    for case in vectors["cases"].as_array().unwrap() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let cloud = CloudRuntime::start(
            CloudConfig {
                state_dir: root.join("cloud"),
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
        let mut cfg = config(root, "default", domain.as_str().unwrap());
        let mut worker = WorkerRuntime::new("test-worker".into(), cfg.clone(), None).unwrap();
        let mut upstream = tunnel(&cloud, &worker, "default").await;
        let c = client(&cloud, PrincipalRecord::local_admin()).await;
        let mut controller = c.clone();
        let (mut scope, mut window) = acquire(&c, domain, 1).await;
        let binding = open(&c, root, &scope, &window).await;
        let mut ids = std::collections::HashMap::from([(
            sample["binding"]["session_id"].as_str().unwrap().to_owned(),
            binding["session_id"].clone(),
        )]);
        let mut requests = vectors["requests"].clone();
        for req in requests.as_object_mut().unwrap().values_mut() {
            let p = &mut req["params"];
            p["scope"] = scope.clone();
            if p.get("window_id").is_some() {
                p["window_id"] = window.clone();
            }
            if p.get("binding").is_some() {
                p["binding"] = binding.clone();
            }
        }
        let a = &sample["operation_id"];
        let mut active = None;
        let mut cancelled = false;
        let hold = root.join("hold_release");
        let steps = case["steps"].as_array().unwrap();
        if steps
            .iter()
            .any(|s| s["harness"] == "finish_a_hold_release")
        {
            std::fs::write(&hold, "").unwrap();
        }
        for step in steps {
            if let Some(name) = step["request"].as_str() {
                let req = &requests[name];
                let actual = call(&c, req["method"].as_str().unwrap(), req["params"].clone()).await;
                exec::projection(&step["expect"], &actual, &mut ids);
                if actual["result"]["status"] == "accepted" && req["method"] == "agent.exec.start" {
                    active = Some(actual["result"]["operation_id"].clone());
                }
                cancelled |= actual["result"]["value"]["disposition"] == "requested";
                continue;
            }
            match step["harness"].as_str().unwrap() {
                "prompt_a" | "prompt_b" => {
                    wait_for(
                        &c,
                        &scope,
                        active.as_ref().unwrap(),
                        "input_ack",
                        json!(true),
                    )
                    .await;
                }
                "finish_a_hold_release" => {
                    if !cancelled {
                        std::fs::write(root.join("finish_a"), "").unwrap();
                    }
                    let r = wait_for(&c, &scope, a, "phase", json!("finished")).await;
                    assert_eq!(r["execution"]["released"], false);
                    assert_eq!(
                        r["execution"]["stop_reason"],
                        if cancelled { "cancelled" } else { "completed" }
                    );
                }
                "release_a" => {
                    std::fs::remove_file(&hold).unwrap();
                    wait_for(&c, &scope, a, "released", json!(true)).await;
                    active = None;
                }
                "replay_a_terminal" => {
                    let ch = ok(&c, "watch", json!({"scope":scope,"after_cursor":"0"})).await
                        ["channel"]
                        .as_u64()
                        .unwrap() as u32;
                    let mut rx = c.register_channel(ch, 32);
                    loop {
                        let frame = timeout(Duration::from_secs(3), rx.recv())
                            .await
                            .unwrap()
                            .unwrap();
                        let event: Value = serde_json::from_slice(&frame.payload).unwrap();
                        if event["kind"] == "turn_finished" && event["payload"]["start_id"] == *a {
                            break;
                        }
                    }
                    c.send_close(ch, None);
                    assert_eq!(
                        ok(
                            &c,
                            "inspect_session",
                            json!({"scope":scope,"binding":binding})
                        )
                        .await["active_start_id"],
                        *active.as_ref().unwrap()
                    );
                }
                "replace_controller" => {
                    worker
                        .local_sessions
                        .elapse_exec_time(Duration::from_secs(31));
                    controller = client(&cloud, PrincipalRecord::local_admin()).await;
                    (scope, window) = acquire(&controller, domain, 3).await;
                    let stale = call(
                        &c,
                        "agent.exec.get_operation",
                        json!({"scope":scope,"operation_id":a}),
                    )
                    .await;
                    assert_eq!(stale["error"]["data"]["details"]["reason"], "stale_control");
                }
                "expire_window_keep_control" => {
                    worker
                        .local_sessions
                        .elapse_exec_time(Duration::from_secs(10));
                    ok(
                        &c,
                        "control_renew",
                        json!({"scope":scope,"request_id":id(5)}),
                    )
                    .await;
                    worker
                        .local_sessions
                        .elapse_exec_time(Duration::from_secs(20));
                }
                "rebuild_worker_store" => {
                    upstream.close();
                    worker.harness.shutdown().await;
                    cfg.state_dir = root.join("rebuild");
                    worker = WorkerRuntime::new("test-worker".into(), cfg.clone(), None).unwrap();
                    upstream = tunnel(&cloud, &worker, "default").await;
                }
                other => panic!("unknown barrier {other}"),
            }
        }
        if let Some(start) = active {
            ok(&controller,"cancel",json!({"scope":scope,"window_id":window,"operation_id":id(20),"target_start_id":start,"reason":"shutdown"})).await;
            wait_for(&controller, &scope, &start, "released", json!(true)).await;
        }
        assert_eq!(
            json!(prompts(root)),
            case["expected_prompt_texts"],
            "{}",
            case["id"]
        );
        upstream.close();
        worker.harness.shutdown().await;
        cloud.shutdown();
    }
}

// Disconnect only after the real Worker committed the original Start.
struct LoseAccepted(Arc<WorkerRuntime>);

#[async_trait]
impl SessionHandler for LoseAccepted {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        let start = req.method == "agent._worker_exec.start";
        let response = self.0.handle_request(session.clone(), req).await;
        if start
            && response
                .result
                .as_ref()
                .is_some_and(|v| v["status"] == "accepted")
        {
            session.close();
        }
        response
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_commit_reconciles_locally_then_reconnects_without_reexecution() {
    if std::process::Command::new("node")
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: root.join("cloud"),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    let vectors: Value = serde_json::from_str(CASES).unwrap();
    let mut start = vectors["requests"]["start_a"]["params"].clone();
    let domain = start["scope"]["domain_id"].clone();
    let mut cfg = config(root, "alice", domain.as_str().unwrap());
    cfg.exec_local_owner_user_id = Some("unbound".into());
    assert!(cfg.validate().is_err());
    cfg.exec_local_owner_user_id = Some("alice".into());
    cfg.validate().unwrap();
    let worker = WorkerRuntime::new("test-worker".into(), cfg.clone(), None).unwrap();
    let mut p = PrincipalRecord::local_admin();
    p.owner_user_id = Some("alice".into());
    let c = client(&cloud, p.clone()).await;
    let kind = TransportKind::WebSocketReverseTunnel;
    let (server, peer) = InMemoryTransport::pair(kind, kind, 64);
    cloud.accept_session(p.clone(), server).await;
    let upstream = spawn_framed_session(
        PrincipalRecord::local_admin(),
        peer,
        Arc::new(LoseAccepted(worker.clone())),
        worker.registry.clone(),
        SessionConfig::client_default(),
    );
    worker.bind_upstream_session(upstream.clone());
    let reg = call(&upstream,"machine.register_tunnel",json!({"machine_id":"test-worker","os":"test","arch":"test","capabilities":["framed_binary"]})).await;
    assert!(reg["error"].is_null(), "{reg}");
    let (scope, window) = acquire(&c, &domain, 1).await;
    start["binding"] = open(&c, root, &scope, &window).await;
    start["scope"] = scope.clone();
    start["window_id"] = window;
    let op = start["operation_id"].clone();
    let lost = call(&c, "agent.exec.start", start.clone()).await;
    assert_eq!(
        lost["error"]["data"]["details"]["outcome"], "unknown",
        "{lost}"
    );
    assert_eq!(lost["error"]["data"]["details"]["operation_id"], op);
    timeout(Duration::from_secs(5), async {
        while prompts(root).is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let rpc = |name: &str, params| {
        RpcRequest::new(
            sheepcote_proto::RpcId::Number(1),
            format!("agent.exec.{name}"),
            params,
        )
    };
    let mut local = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 100);
    let mut acquire_local = scope.clone();
    acquire_local
        .as_object_mut()
        .unwrap()
        .remove("control_generation");
    acquire_local["runtime_id"] = id(30);
    acquire_local["request_id"] = id(31);
    let request = rpc("control_acquire", acquire_local.clone());
    assert_eq!(
        worker
            .dispatch(&local, request.clone())
            .await
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    local.peer_uid = Some(1000);
    assert_eq!(
        worker
            .dispatch(&local, request.clone())
            .await
            .error
            .unwrap()
            .kind(),
        ErrorKind::Conflict
    );
    worker
        .local_sessions
        .elapse_exec_time(Duration::from_secs(31));
    let grant = worker.dispatch(&local, request).await.result.unwrap();
    let mut local_scope = acquire_local;
    local_scope.as_object_mut().unwrap().remove("request_id");
    local_scope["control_generation"] = grant["control_generation"].clone();
    let get = rpc(
        "get_operation",
        json!({"scope":local_scope,"operation_id":op}),
    );
    let receipt = worker.dispatch(&local, get.clone()).await.result.unwrap();
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(receipt["value"]["binding"], start["binding"]);
    let mut supervisor = local.clone();
    supervisor.peer_pid = Some(std::process::id());
    *worker.control.supervisor_pid.write().unwrap() = supervisor.peer_pid;
    let lifecycle = |method| RpcRequest::new(sheepcote_proto::RpcId::Number(2), method, json!({}));
    let draining = worker
        .dispatch(&supervisor, lifecycle("system.drain"))
        .await
        .result
        .unwrap();
    assert_eq!(draining["active_agent_turns"], 1);
    assert_eq!(draining["drained"], false);
    assert!(!draining["blocking_reasons"].as_array().unwrap().is_empty());
    assert_eq!(
        worker
            .dispatch(&supervisor, lifecycle("system.resume"))
            .await
            .result
            .unwrap()["resumed"],
        true
    );
    let cancel = rpc(
        "cancel",
        json!({"scope":local_scope,"window_id":grant["window_id"],"operation_id":id(32),"target_start_id":op,"reason":"handoff"}),
    );
    assert_eq!(
        worker.dispatch(&local, cancel).await.result.unwrap()["value"]["disposition"],
        "requested"
    );
    cfg.exec_local_owner_user_id = None;
    worker.apply_reloaded_config(cfg).unwrap();
    assert_eq!(
        worker.dispatch(&local, get).await.error.unwrap().kind(),
        ErrorKind::Forbidden
    );

    for round in 0..3 {
        let peer = tunnel(&cloud, &worker, "alice").await;
        let (scope, _) = acquire(&c, &domain, 40 + round * 2).await;
        let r = wait_for(&c, &scope, &op, "released", json!(true)).await;
        assert_eq!(r["value"], receipt["value"]);
        assert_eq!(
            call(&c, "agent.exec.start", start.clone()).await["error"]["data"]["details"]["reason"],
            "stale_control"
        );
        let watch = ok(&c, "watch", json!({"scope":scope,"after_cursor":"0"})).await;
        let mut rx = c.register_channel(watch["channel"].as_u64().unwrap() as u32, 32);
        assert_eq!(cloud.relay.active_relay_pairs_count(), 1);
        if round == 1 {
            worker
                .local_sessions
                .elapse_exec_time(Duration::from_secs(31));
            timeout(Duration::from_secs(3), async {
                while let Some(frame) = rx.recv().await {
                    if frame.kind == sheepcote_proto::frame::FrameKind::Close {
                        assert_eq!(
                            frame.parse_close().unwrap().unwrap().reason.as_deref(),
                            Some("stale_control")
                        );
                        return;
                    }
                }
                panic!("missing lease close");
            })
            .await
            .unwrap();
        }
        peer.close();
        timeout(Duration::from_secs(3), async {
            while cloud.relay.active_relay_pairs_count() != 0 || cloud.relay.reserved_bytes() != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        worker
            .local_sessions
            .elapse_exec_time(Duration::from_secs(31));
    }
    let peer = tunnel(&cloud, &worker, "alice").await;
    p.roles = vec!["member".into()];
    p.allowed_agent_profiles = Some(vec!["other".into()]);
    let limited = client(&cloud, p).await;
    let mut req = scope;
    req.as_object_mut().unwrap().remove("control_generation");
    req["request_id"] = id(90);
    let grant = ok(&limited, "control_acquire", req.clone()).await;
    req.as_object_mut().unwrap().remove("request_id");
    req["control_generation"] = grant["control_generation"].clone();
    // A new lease for the same owner does not delegate the old controller's Profile.
    start["scope"] = req.clone();
    start["window_id"] = grant["window_id"].clone();
    start["operation_id"] = id(91);
    let denied = call(&limited, "agent.exec.start", start).await;
    assert_eq!(
        denied["error"]["data"]["details"]["reason"],
        "access_denied"
    );
    let denied = call(
        &limited,
        "agent.exec.watch",
        json!({"scope":req,"after_cursor":"0"}),
    )
    .await;
    assert_eq!(
        denied["error"]["data"]["details"]["reason"],
        "access_denied"
    );
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    assert_eq!(prompts(root), vec![json!("A")]);
    peer.close();
    worker.harness.shutdown().await;
    cloud.shutdown();
}

#[tokio::test]
async fn cloud_limits_and_drain_preserve_unknown_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().into(),
            rpc_rate_limit_per_principal_min: 1,
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    let c = client(&cloud, PrincipalRecord::local_admin()).await;
    cloud.control.draining.store(true, AtomicOrdering::Release);
    let params = json!({"operation_id":id(1),"target_start_id":id(2)});
    let drain = call(&c, "agent.exec.start", params.clone()).await;
    assert_eq!(drain["error"]["data"]["details"]["outcome"], "unknown");
    let limited = call(&c, "agent.exec.cancel", params.clone()).await;
    let data = &limited["error"]["data"];
    assert_eq!(data["kind"], "rate_limited");
    assert!(data["retry_after_ms"].as_u64().unwrap() > 0);
    assert_eq!(
        data["details"],
        json!({"reason":"capacity","outcome":"unknown","operation_id":id(1),"target_start_id":id(2)})
    );
    cloud
        .config
        .write()
        .unwrap()
        .rpc_rate_limit_per_principal_min = 0;
    assert_eq!(
        call(&c, "agent.exec.session_open", params.clone()).await["error"]["data"]["details"]
            ["reason"],
        "capacity"
    );
    assert_eq!(
        call(&c, "agent.exec.cancel", params).await["error"]["data"]["details"]["reason"],
        "invalid_spec"
    );
    cloud.shutdown();
}
