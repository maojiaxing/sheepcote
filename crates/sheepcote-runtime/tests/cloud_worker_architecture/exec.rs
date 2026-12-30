use super::*;
use serde_json::Value;
use sheepcote_proto::frame::FrameKind;
use sheepcote_runtime::{SessionHandle, SessionRegistry};
use std::time::Duration;
use tokio::time::timeout;

fn id(n: u32) -> Value {
    json!(format!("32fd025b-b9a1-4db8-974e-{n:012x}"))
}

async fn connect(cloud: &CloudRuntime, p: PrincipalRecord) -> SessionHandle {
    let (server, client) = InMemoryTransport::pair(
        TransportKind::WebSocketDirect,
        TransportKind::WebSocketDirect,
        64,
    );
    cloud.accept_session(p, server).await;
    spawn_framed_session(
        PrincipalRecord::local_admin(),
        client,
        Arc::new(NoopHandler),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    )
}

async fn call(client: &SessionHandle, method: &str, params: Value) -> Value {
    let r = timeout(
        Duration::from_secs(5),
        client.call_rpc(format!("agent.exec.{method}"), params),
    )
    .await
    .unwrap()
    .unwrap();
    if let Some(err) = r.error {
        return json!({"error":err.data.unwrap().details.unwrap()});
    }
    r.result.unwrap()
}

async fn cloud(path: &std::path::Path) -> Arc<CloudRuntime> {
    CloudRuntime::start(
        CloudConfig {
            state_dir: path.join("cloud"),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap()
}

struct LostReply(
    tokio::sync::mpsc::UnboundedSender<RpcRequest>,
    tokio::sync::mpsc::UnboundedSender<u32>,
);

#[async_trait::async_trait]
impl SessionHandler for LostReply {
    async fn handle_request(
        &self,
        session: SessionHandle,
        req: RpcRequest,
    ) -> sheepcote_proto::RpcResponse {
        let id = req.id.clone();
        let output = req.method == "agent._worker_exec.output_attach";
        if req.method == "agent._worker_exec.watch"
            || (output && req.params["params"]["after_seq"] == "0")
        {
            let channel = session.alloc_channel();
            self.1.send(channel).unwrap();
            return sheepcote_proto::RpcResponse::ok(id, json!({"channel":channel}));
        }
        self.0.send(req).unwrap();
        if output {
            let channel = session.alloc_channel();
            session.send_frame(sheepcote_proto::frame::Frame::data(
                channel,
                b"first".as_slice(),
            ));
            session.send_close(
                channel,
                Some(&sheepcote_proto::frame::ClosePayload {
                    reason: Some("cursor_gap".into()),
                    ..Default::default()
                }),
            );
            // Ensure both frames leave the scheduler before the RPC installs the route.
            while session.scheduler().open_channel_ids().contains(&channel) {
                tokio::task::yield_now().await;
            }
            sheepcote_proto::RpcResponse::ok(
                id,
                json!({"channel":channel,"earliest_seq":"7","last_seq":"9","truncated":true}),
            )
        } else {
            session.close();
            sheepcote_proto::RpcResponse::ok(id, json!({"status":"accepted"}))
        }
    }
}

#[tokio::test]
async fn forwarded_truncation_and_lost_start_response_do_not_imply_a_retry() {
    let dir = tempfile::tempdir().unwrap();
    let cloud = cloud(dir.path()).await;
    let mut principal = PrincipalRecord::local_admin();
    principal.token_hashes = vec!["never-forward-credentials".into()];
    let client = connect(&cloud, principal).await;
    let (server, tunnel) = InMemoryTransport::pair(
        TransportKind::SshReverseTunnel,
        TransportKind::SshReverseTunnel,
        64,
    );
    cloud
        .accept_session(PrincipalRecord::local_admin(), server)
        .await;
    let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let (opened, mut channels) = tokio::sync::mpsc::unbounded_channel();
    let peer = spawn_framed_session(
        PrincipalRecord::local_admin(),
        tunnel,
        Arc::new(LostReply(sent, opened)),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    );
    let register=peer.call_rpc("machine.register_tunnel",json!({"machine_id":"test-worker","os":"test","arch":"test","capabilities":["framed_binary"]})).await.unwrap();
    assert!(register.error.is_none(), "{register:?}");
    let cases: Value = serde_json::from_str(include_str!(
        "../../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
    ))
    .unwrap();
    let start = &cases["requests"]["start_a"]["params"];
    let machine = cloud.relay.get_machine("test-worker").unwrap();
    let mut closed = Vec::new();
    timeout(Duration::from_secs(10), async {
        for n in 0..17 {
            let result = if n % 2 == 0 {
                call(&client, "watch", json!({"scope":start["scope"],"after_cursor":"0"})).await
            } else {
                call(&client, "output_attach", json!({"scope":start["scope"],"start_id":start["operation_id"],"after_seq":"0"})).await
            };
            let ch = result["channel"].as_u64().unwrap() as u32;
            let worker_ch = channels.recv().await.unwrap();
            let mut inbound = peer.register_channel(worker_ch, 1);
            client.send_close(ch, None);
            assert_eq!(inbound.recv().await.unwrap().kind, FrameKind::Close);
            peer.unregister_channel(worker_ch);
            assert_eq!(cloud.relay.active_relay_pairs_count(), 0);
            peer.send_frame(sheepcote_proto::frame::Frame::data(worker_ch, b"late".as_slice()));
            peer.send_close(worker_ch, None);
            closed.push(worker_ch);
        }
        while !peer.scheduler().open_channel_ids().is_empty() {
            tokio::task::yield_now().await;
        }
        // The tunnel reader must have processed all preceding tails before this response.
        peer.call_rpc("system.ping", json!({})).await.unwrap();
    }).await.unwrap();
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    let out = call(
        &client,
        "output_attach",
        json!({"scope":start["scope"],"start_id":start["operation_id"],"after_seq":"1"}),
    )
    .await;
    assert_eq!(out["earliest_seq"], "7", "{out}");
    assert_eq!(out["last_seq"], "9");
    assert_eq!(out["truncated"], true);
    let mut stream = client.register_channel(out["channel"].as_u64().unwrap() as u32, 8);
    let first = timeout(Duration::from_secs(2), stream.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.kind, FrameKind::Data);
    assert_eq!(first.payload.as_ref(), b"first");
    let close = timeout(Duration::from_secs(2), stream.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        close.parse_close().unwrap().unwrap().reason.as_deref(),
        Some("cursor_gap")
    );
    for ch in closed {
        assert!(
            machine.session.take_early_frames(ch).is_empty(),
            "orphan channel {ch}"
        );
    }
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    assert_eq!(
        seen.recv().await.unwrap().method,
        "agent._worker_exec.output_attach"
    );
    let err = call(&client, "start", start.clone()).await;
    assert_eq!(err["error"]["outcome"], "unknown", "{err}");
    assert_eq!(err["error"]["operation_id"], start["operation_id"]);
    let forwarded = seen.recv().await.unwrap();
    assert_eq!(forwarded.method, "agent._worker_exec.start");
    assert_eq!(forwarded.params["params"], *start);
    assert!(!forwarded
        .params
        .to_string()
        .contains("never-forward-credentials"));
    assert!(seen.try_recv().is_err());
    cloud.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authenticated_controller_routes_original_vectors_and_independent_readers() {
    let dir = tempfile::tempdir().unwrap();
    let cloud = cloud(dir.path()).await;
    let cases: Value = serde_json::from_str(include_str!(
        "../../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
    ))
    .unwrap();
    let mut start = cases["requests"]["start_a"]["params"].clone();
    let mut cancel = cases["requests"]["cancel_a"]["params"].clone();
    let mut scope = start["scope"].clone();
    let script = dir.path().join("fixture.cjs");
    std::fs::write(&script, include_str!("../fixtures/managed_acp.cjs")).unwrap();
    let worker = WorkerRuntime::new(
        "test-worker".into(),
        WorkerConfig {
            state_dir: dir.path().join("worker"),
            machine_allowed_roots: vec![dir.path().into()],
            exec_domain_owners: [(
                scope["domain_id"].as_str().unwrap().into(),
                "default".into(),
            )]
            .into(),
            agent_profiles: [(
                "fixture".into(),
                AgentProfileConfig {
                    binary: Some("node".into()),
                    args: vec![script.display().to_string()],
                    managed_execution: true,
                    access_args: sheepcote_core::config::AgentAccessArgsConfig {
                        read_only: vec!["--read-only".into()],
                        ..Default::default()
                    },
                    env: [("FIXTURE_ROOT".into(), dir.path().display().to_string())].into(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let (server, tunnel) = InMemoryTransport::pair(
        TransportKind::WebSocketReverseTunnel,
        TransportKind::WebSocketReverseTunnel,
        64,
    );
    cloud
        .accept_session(PrincipalRecord::local_admin(), server)
        .await;
    let upstream = worker
        .register_over_framed_transport(tunnel, None)
        .await
        .unwrap();
    let p = PrincipalRecord::local_admin();
    let client = connect(&cloud, p.clone()).await;
    let discover = json!({"machine_id":"test-worker","profile_id":"fixture"});
    let caps = call(&client, "capabilities", discover.clone()).await;
    assert_eq!(caps["protocol"], cases["protocol"], "{caps}");
    let mut other = p.clone();
    other.owner_user_id = Some("other".into());
    let stranger = connect(&cloud, other).await;
    assert_eq!(
        call(&stranger, "capabilities", discover.clone()).await["error"]["reason"],
        "access_denied"
    );
    let mut limited = p.clone();
    limited.roles = vec!["member".into()];
    limited.allowed_methods = vec!["agent.exec.capabilities".into()];
    let limited = connect(&cloud, limited).await;
    assert_eq!(
        call(&limited, "capabilities", discover.clone()).await["features"],
        json!([])
    );
    assert_eq!(
        call(&limited, "start", start.clone()).await["error"]["reason"],
        "access_denied"
    );
    let forged = RpcRequest::new(
        RpcId::Number(1),
        "agent._worker_exec.capabilities",
        json!({"owner":"default","principal":"local-admin","client":1,"methods":["*"],"params":discover}),
    );
    assert_eq!(
        worker
            .dispatch(
                &CallContext::new(p.clone(), TransportKind::Local, upstream.conn_id()),
                forged.clone()
            )
            .await
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    assert_eq!(
        client
            .call_rpc(forged.method, forged.params)
            .await
            .unwrap()
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    scope["worker_store_id"] = caps["worker_store_id"].clone();
    scope.as_object_mut().unwrap().remove("control_generation");
    let mut acquire = scope.clone();
    acquire["request_id"] = id(1);
    let grant = call(&client, "control_acquire", acquire.clone()).await;
    scope["control_generation"] = grant["control_generation"].clone();
    let window = &grant["window_id"];
    let watch = json!({"scope":scope,"after_cursor":"0"});
    let second = connect(&cloud, p.clone()).await;
    assert_eq!(
        call(&second, "watch", watch.clone()).await["error"]["reason"],
        "stale_control"
    );
    assert_eq!(
        call(&client, "watch", json!({"scope":scope,"after_cursor":"1"})).await["error"]["reason"],
        "cursor_gap"
    );
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    let mut readers = vec![];
    for _ in 0..2 {
        let opened = call(&client, "watch", watch.clone()).await;
        let ch = opened["channel"].as_u64().unwrap() as u32;
        readers.push((ch, client.register_channel(ch, 64)));
    }
    assert_eq!(cloud.relay.active_relay_pairs_count(), 2);
    client.send_close(readers[0].0, None);
    let open=call(&client,"session_open",json!({"operation_id":id(2),"scope":scope,"window_id":window,"profile_id":"fixture","cwd":dir.path(),"extra_dirs":[],"access":"read_only","mcp_servers":[]})).await;
    start["scope"] = scope.clone();
    start["window_id"] = window.clone();
    start["binding"] = open["value"]["binding"].clone();
    cancel["scope"] = scope.clone();
    cancel["window_id"] = window.clone();
    cancel["binding"] = start["binding"].clone();
    let mut prevented = cancel.clone();
    prevented["operation_id"] = id(3);
    prevented["target_start_id"] = id(4);
    assert_eq!(
        call(&client, "cancel", prevented).await["value"]["disposition"],
        "prevented"
    );
    let mut late = start.clone();
    late["operation_id"] = id(4);
    assert_eq!(
        call(&client, "start", late).await["error"]["reason"],
        "start_prevented"
    );
    if cfg!(unix)
        && std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok()
    {
        let a = call(&client, "start", start.clone()).await;
        assert_eq!(a["status"], "accepted", "{a}");
        assert_eq!(call(&client, "start", start.clone()).await, a);
        let event = timeout(Duration::from_secs(3), readers[1].1.recv())
            .await
            .unwrap()
            .unwrap();
        let event: Value = serde_json::from_slice(&event.payload).unwrap();
        assert_eq!(event["cursor"], "1");
        assert_eq!(event["payload"]["start_id"], start["operation_id"]);
        let output = json!({"scope":scope,"start_id":a["operation_id"],"after_seq":"0"});
        let mut first = None;
        for _ in 0..2 {
            let opened = call(&client, "output_attach", output.clone()).await;
            assert_eq!(opened["truncated"], false, "{opened}");
            let ch = opened["channel"].as_u64().unwrap() as u32;
            let mut rx = client.register_channel(ch, 32);
            let frame = timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let v: Value = serde_json::from_slice(&frame.payload).unwrap();
            assert_eq!(v["seq"], "1");
            assert_eq!(&v, first.get_or_insert(v.clone()));
            client.send_close(ch, None);
        }
        let get = json!({"scope":scope,"operation_id":a["operation_id"]});
        assert_eq!(
            call(&client, "get_operation", get.clone()).await["execution"]["cancel_requested"],
            false
        );
        assert_eq!(
            call(&client, "cancel", cancel).await["value"]["disposition"],
            "requested"
        );
        timeout(Duration::from_secs(8), async {
            loop {
                if call(&client, "get_operation", get.clone()).await["execution"]["released"]
                    == true
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(
        call(
            &client,
            "control_release",
            json!({"scope":scope,"request_id":id(5)})
        )
        .await["released"],
        true
    );
    timeout(Duration::from_secs(3), async {
        loop {
            let frame = readers[1].1.recv().await.unwrap();
            if frame.kind == FrameKind::Close {
                assert_eq!(
                    frame.parse_close().unwrap().unwrap().reason.as_deref(),
                    Some("stale_control")
                );
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        call(&client, "control_acquire", acquire).await["error"]["reason"],
        "stale_control"
    );
    assert_eq!(
        call(&client, "start", start).await["error"]["reason"],
        "stale_control"
    );
    assert_eq!(cloud.relay.active_relay_pairs_count(), 0);
    assert_eq!(cloud.relay.reserved_bytes(), 0);
    upstream.close();
    worker.harness.shutdown().await;
    cloud.shutdown();
}
