//! Linux process and real transport checks; deliberately independent of any external client.
#![cfg(target_os = "linux")]

mod common;

use common::stub_services::ClientStubHandler;
use common::{generate_test_ssh_key, generate_test_tls, sha256_hex};
use serde_json::{json, Value};
use sheepcote_core::config::CloudConfig;
use sheepcote_core::config::{AgentAccessArgsConfig, AgentProfileConfig, WorkerConfig};
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use sheepcote_core::ports::{
    HealthMetricsSource, PrincipalRecord, SessionTransport, TransportKind,
};
use sheepcote_proto::frame::{FrameKind, INITIAL_CHANNEL_CREDIT};
use sheepcote_proto::rpc::{RpcId, RpcRequest, RpcResponse};
use sheepcote_runtime::CloudRuntime;
use sheepcote_runtime::{
    spawn_framed_session, SessionConfig, SessionHandle, SessionRegistry, WorkerRuntime,
};
use sheepcote_transport::http::client::{connect_ws_direct, connect_ws_tunnel};
use sheepcote_transport::http::server::{build_tls_server_config_der, serve_https, HttpAppState};
use sheepcote_transport::ssh::client::{connect_ssh_direct, connect_ssh_tunnel_with_key};
use sheepcote_transport::ssh::server::serve_ssh;
use sheepcote_transport::{serve_local_kind, FramedStreamTransport};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

const DOMAIN: &str = "b57e8729-4ca5-4c30-a5ca-757b2d4cc14b";
const WAIT: Duration = Duration::from_secs(10);

fn id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    format!(
        "b1f266dc-158b-4e9b-9f80-{:012x}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn config(root: &Path) -> WorkerConfig {
    WorkerConfig {
        state_dir: root.join("worker"),
        machine_allowed_roots: vec![root.into()],
        exec_local_owner_user_id: Some("alice".into()),
        exec_domain_owners: [(DOMAIN.into(), "alice".into())].into(),
        max_concurrent_agent_turns: 1,
        agent_cancel_grace_s: 1,
        agent_attach_stall_timeout_s: 1,
        agent_turn_event_buffer: "384KiB".into(),
        agent_total_event_buffer: "384KiB".into(),
        agent_profiles: [(
            "fixture".into(),
            AgentProfileConfig {
                binary: Some("node".into()),
                args: vec![concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/crates/sheepcote-runtime/tests/fixtures/managed_acp.cjs"
                )
                .into()],
                managed_execution: true,
                access_args: AgentAccessArgsConfig {
                    read_only: vec!["--read-only".into()],
                    ..Default::default()
                },
                env: [("FIXTURE_ROOT".into(), root.display().to_string())].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    }
}

fn client(transport: Box<dyn SessionTransport>) -> SessionHandle {
    spawn_framed_session(
        PrincipalRecord::local_admin(),
        transport,
        Arc::new(ClientStubHandler),
        SessionRegistry::new(),
        SessionConfig::client_default(),
    )
}

async fn local(root: &Path) -> SessionHandle {
    timeout(WAIT, async {
        let mut sock = loop {
            match LocalStream::connect(root, LocalEndpointKind::WorkerRpc).await {
                Ok(sock) => break BufReader::new(sock),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    sleep(Duration::from_millis(10)).await
                }
                Err(e) => panic!("connect worker: {e}"),
            }
        };
        let hello = RpcRequest::new(
            RpcId::Number(1),
            "system.hello",
            json!({"features":["framed_binary"]}),
        );
        sock.write_all(format!("{}\n", json!(hello)).as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        sock.read_line(&mut line).await.unwrap();
        let response: RpcResponse = serde_json::from_str(&line).unwrap();
        assert!(response.error.is_none(), "{line}");
        client(Box::new(FramedStreamTransport::new(
            TransportKind::Local,
            sock,
        )))
    })
    .await
    .expect("Worker IPC not ready")
}

async fn call(c: &SessionHandle, method: &str, params: Value) -> Result<Value, Value> {
    let r = timeout(WAIT, c.call_rpc(format!("agent.exec.{method}"), params))
        .await
        .unwrap()
        .unwrap();
    match r.error {
        Some(e) => Err(json!(e)["data"]["details"]["reason"].clone()),
        None => Ok(r.result.unwrap()),
    }
}

struct Control {
    c: SessionHandle,
    scope: Value,
    window: Value,
}

impl Control {
    async fn acquire(c: SessionHandle) -> Self {
        let caps = call(
            &c,
            "capabilities",
            json!({"machine_id":"worker","profile_id":"fixture"}),
        )
        .await
        .unwrap();
        let mut scope = json!({"machine_id":"worker", "worker_store_id":caps["worker_store_id"], "domain_id":DOMAIN,"runtime_id":id()});
        let mut params = scope.clone();
        params["request_id"] = json!(id());
        let grant = call(&c, "control_acquire", params).await.unwrap();
        scope["control_generation"] = grant["control_generation"].clone();
        Self {
            c,
            scope,
            window: grant["window_id"].clone(),
        }
    }

    async fn write(&self, method: &str, mut p: Value) -> Value {
        p["operation_id"] = json!(id());
        p["scope"] = self.scope.clone();
        p["window_id"] = self.window.clone();
        call(&self.c, method, p).await.unwrap()
    }

    async fn open(&self, root: &Path) -> Value {
        self.write("session_open",json!({"profile_id":"fixture","cwd":root,"access":"read_only","extra_dirs":[],"mcp_servers":[]})).await["value"]["binding"].clone()
    }

    async fn start(&self, binding: &Value, text: &str) -> Value {
        self.write("start",json!({"binding":binding,"prompt":[{"type":"text","text":text}],"access":"read_only","approval_mode":"interactive"})).await["operation_id"].clone()
    }

    async fn wait_for(&self, op: &Value, field: &str) -> Value {
        timeout(WAIT, async {
            loop {
                let r = call(
                    &self.c,
                    "get_operation",
                    json!({"scope":self.scope,"operation_id":op}),
                )
                .await
                .unwrap();
                if r["execution"][field] == true {
                    return r;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {field} for {op}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pinned_tunnels_execute_and_reconcile_over_real_sessions() {
    sheepcote_transport::install_ring_crypto_provider();
    for ssh in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (key, fp) = generate_test_ssh_key();
        let token = id();
        let cloud = CloudRuntime::start(
            CloudConfig {
                state_dir: root.join("cloud"),
                bootstrap_principals: vec![serde_json::from_value(json!({
                    "id":"controller", "roles":["admin"], "owner_user_id":"alice",
                    "pubkey_fingerprints":[fp], "token_hashes":[sha256_hex(token.as_bytes())],
                    "allowed_machines":["*"], "allowed_methods":["*"]
                }))
                .unwrap()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
        let worker = WorkerRuntime::new("worker".into(), config(root), None).unwrap();
        let (stop, rx) = tokio::sync::watch::channel(false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (task, reverse, direct) = if ssh {
            let url = format!("ssh://{addr}");
            let (host, pin) = generate_test_ssh_key();
            let task = tokio::spawn(serve_ssh(listener, host, cloud.clone(), cloud.clone(), rx));
            let reverse = connect_ssh_tunnel_with_key(&url, "controller", key.clone(), Some(&pin))
                .await
                .unwrap();
            let direct = connect_ssh_direct(&url, "controller", key, Some(&pin))
                .await
                .unwrap();
            (task, reverse, direct)
        } else {
            let url = format!("https://{addr}");
            let tls = generate_test_tls();
            let pin = Some(tls.fingerprint_sha256.as_str());
            let cfg = build_tls_server_config_der(vec![tls.cert_der], tls.key_der, None).unwrap();
            let task = tokio::spawn(serve_https(
                listener,
                cfg,
                HttpAppState {
                    dispatcher: cloud.clone(),
                    acceptor: cloud.clone(),
                    authenticator: cloud.clone(),
                    events: cloud.clone(),
                    health: cloud.clone(),
                },
                rx,
            ));
            let reverse = connect_ws_tunnel(&url, "worker", &token, pin)
                .await
                .unwrap();
            let direct = connect_ws_direct(&url, Some(&token), pin, None)
                .await
                .unwrap();
            (task, reverse, direct)
        };
        let peer = worker
            .register_over_framed_transport(reverse, None)
            .await
            .unwrap();
        let ctl = Control::acquire(client(direct)).await;
        let watch = |cursor: &str| {
            call(
                &ctl.c,
                "watch",
                json!({"scope":ctl.scope,"after_cursor":cursor}),
            )
        };
        let ch = watch("0").await.unwrap()["channel"].as_u64().unwrap() as u32;
        let mut rx = ctl.c.register_channel(ch, 32);
        let binding = ctl.open(root).await;
        let op = ctl.start(&binding, "A").await;
        let accepted = ctl.wait_for(&op, "input_ack").await;
        let cancel = ctl
            .write(
                "cancel",
                json!({"target_start_id":op,"binding":binding,"reason":"user_stop"}),
            )
            .await;
        assert_eq!(cancel["value"]["disposition"], "requested");
        let receipt = ctl.wait_for(&op, "released").await;
        assert_eq!(receipt["value"], accepted["value"]);
        assert_eq!(receipt["execution"]["stop_reason"], "cancelled");
        let mut finished = false;
        for cursor in 1.. {
            let frame = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
            assert_eq!(frame.kind, FrameKind::Data);
            let event: Value = serde_json::from_slice(&frame.payload).unwrap();
            assert_eq!(event["cursor"], cursor.to_string());
            assert_eq!(event["payload"]["start_id"], op);
            if event["kind"] == "execution_released" {
                assert!(finished);
                break;
            }
            finished |= event["kind"] == "turn_finished";
        }
        ctl.c.send_close(ch, None);
        let drained = || async {
            while cloud.relay.reserved_bytes() != 0 || cloud.relay.active_relay_pairs_count() != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(WAIT, drained()).await.unwrap();

        let flood = ctl.start(&binding, "flood").await;
        let done = ctl.wait_for(&flood, "released").await;
        assert_eq!(done["execution"]["stop_reason"], "completed");
        let query = json!({"scope":ctl.scope,"start_id":flood,"after_seq":"0"});
        let attach = || call(&ctl.c, "output_attach", query.clone());
        let read = |header: Value, replenish: bool| {
            assert_eq!(header["last_seq"], done["execution"]["last_seq"]);
            let channel = header["channel"].as_u64().unwrap() as u32;
            let mut frames = ctl.c.register_channel(channel, 64);
            let c = &ctl.c;
            async move {
                assert_eq!(header["truncated"], true);
                let last = header["last_seq"].as_str().unwrap().parse::<u64>().unwrap();
                let mut seq = header["earliest_seq"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                assert!(seq > 1 && seq <= last);
                let mut bytes = 0;
                loop {
                    let frame = frames.recv().await.unwrap();
                    if frame.kind == FrameKind::Close {
                        let close = frame.parse_close().unwrap();
                        if replenish {
                            assert!(close.is_none());
                            assert_eq!(seq, last + 1);
                            assert!(bytes > INITIAL_CHANNEL_CREDIT);
                        } else {
                            assert_eq!(close.unwrap().reason.as_deref(), Some("slow_consumer"));
                            assert!(seq <= last && (1..=INITIAL_CHANNEL_CREDIT).contains(&bytes));
                        }
                        break;
                    }
                    assert_eq!(frame.kind, FrameKind::Data);
                    let event: Value = serde_json::from_slice(&frame.payload).unwrap();
                    assert_eq!(event["seq"], seq.to_string());
                    seq += 1;
                    bytes += frame.payload.len() as u32;
                    if replenish {
                        c.send_credit(channel, frame.payload.len() as u32);
                    }
                }
            }
        };
        let slow = read(attach().await.unwrap(), false);
        let fast = read(attach().await.unwrap(), true);
        timeout(WAIT, async {
            tokio::join!(slow, fast);
        })
        .await
        .unwrap();
        timeout(WAIT, drained()).await.unwrap();
        assert_eq!(ctl.wait_for(&flood, "released").await, done);

        // An idle Watch cannot close on EOF or slow-reader timeout and mask a leaked route.
        let snapshot = call(&ctl.c, "list_unsettled", json!({"scope":ctl.scope}))
            .await
            .unwrap();
        watch(snapshot["snapshot_cursor"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(cloud.relay.active_relay_pairs_count(), 1);
        assert_eq!(
            cloud.relay.reserved_bytes(),
            u64::from(INITIAL_CHANNEL_CREDIT)
        );
        assert!(cloud
            .render_prometheus_metrics()
            .contains("sheepcote_active_relay_pairs 1\n"));
        ctl.c.close();
        timeout(WAIT, drained()).await.unwrap();
        assert!(cloud
            .render_prometheus_metrics()
            .contains("sheepcote_active_relay_pairs 0\n"));
        assert!(!peer.is_closed());
        peer.close();
        worker.shutdown();
        cloud.shutdown();
        stop.send(true).unwrap();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_owner_handoff_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut cfg = config(root);
    let worker = WorkerRuntime::new("worker".into(), cfg.clone(), None).unwrap();
    let (stop, rx) = tokio::sync::watch::channel(false);
    let server = worker.clone();
    let path = root.to_owned();
    let task = tokio::spawn(async move {
        serve_local_kind(
            &path,
            LocalEndpointKind::WorkerRpc,
            server.clone(),
            server,
            rx,
        )
        .await
        .unwrap();
    });
    let a = Control::acquire(local(root).await).await;
    let binding = a.open(root).await;
    let start = json!({"scope":a.scope,"window_id":a.window,"operation_id":id(),"binding":binding,
        "prompt":[{"type":"text","text":"A"}],"access":"read_only","approval_mode":"interactive"});
    let cancel = json!({"scope":a.scope,"window_id":a.window,"operation_id":id(),"binding":binding,
        "target_start_id":start["operation_id"],"reason":"user_stop"});
    let (first, retry, stop_result) = tokio::join!(
        call(&a.c, "start", start.clone()),
        call(&a.c, "start", start.clone()),
        call(&a.c, "cancel", cancel.clone()),
    );
    assert_eq!(first, retry);
    assert_eq!(stop_result, call(&a.c, "cancel", cancel).await);
    let disposition = &stop_result.unwrap()["value"]["disposition"];
    let accepted = first.is_ok();
    if accepted {
        assert_eq!(disposition, "requested");
        let receipt = a.wait_for(&start["operation_id"], "released").await;
        assert_eq!(receipt["value"], first.unwrap()["value"]);
        assert_eq!(receipt["execution"]["stop_reason"], "cancelled");
    } else {
        assert_eq!(first.unwrap_err(), "start_prevented");
        assert_eq!(disposition, "prevented");
    }
    let trace = root.join("trace");
    if trace.try_exists().unwrap() {
        let trace = std::fs::read_to_string(trace).unwrap();
        assert!(trace.matches("\"kind\":\"prompt\"").count() <= usize::from(accepted));
    }

    let other = local(root).await;
    let inspect = json!({"scope":a.scope,"binding":binding});
    assert_eq!(
        call(&other, "inspect_session", inspect.clone())
            .await
            .unwrap_err(),
        "stale_control"
    );
    cfg.exec_local_owner_user_id = None;
    let renew = json!({"scope":a.scope,"request_id":id()});
    let (renewed, reloaded) = tokio::join!(call(&a.c, "control_renew", renew.clone()), async {
        worker.apply_reloaded_config(cfg.clone())
    },);
    reloaded.unwrap();
    if let Err(reason) = renewed {
        assert_eq!(reason, "access_denied");
    }
    assert_eq!(
        call(&a.c, "inspect_session", inspect.clone())
            .await
            .unwrap_err(),
        "access_denied"
    );
    cfg.exec_local_owner_user_id = Some("alice".into());
    worker.apply_reloaded_config(cfg).unwrap();
    assert_eq!(
        call(&a.c, "inspect_session", inspect).await.unwrap_err(),
        "stale_control"
    );
    assert_eq!(
        call(&a.c, "control_renew", renew).await.unwrap_err(),
        "stale_control"
    );
    let mut acquire = a.scope.clone();
    acquire
        .as_object_mut()
        .unwrap()
        .remove("control_generation");
    acquire["runtime_id"] = json!(id());
    acquire["request_id"] = json!(id());
    let mut rival = acquire.clone();
    rival["request_id"] = json!(id());
    let (one, two) = tokio::join!(
        call(&a.c, "control_acquire", acquire.clone()),
        call(&other, "control_acquire", rival),
    );
    let (winner, grant, loser) = if one.is_ok() {
        (&a.c, one, two)
    } else {
        (&other, two, one)
    };
    assert_eq!(loser.unwrap_err(), "control_conflict");
    acquire.as_object_mut().unwrap().remove("request_id");
    acquire["control_generation"] = grant.unwrap()["control_generation"].clone();
    assert_ne!(a.scope["control_generation"], acquire["control_generation"]);
    call(
        winner,
        "control_release",
        json!({"scope":acquire,"request_id":id()}),
    )
    .await
    .unwrap();
    let b = Control::acquire(other).await;
    assert_ne!(a.scope["control_generation"], b.scope["control_generation"]);
    assert!(call(
        &b.c,
        "inspect_session",
        json!({"scope":b.scope,"binding":binding})
    )
    .await
    .is_ok());
    stop.send(true).unwrap();
    task.await.unwrap();
    worker.shutdown();
}

const CHILD: &str = "SC_EXEC_TEST_WORKER_ROOT";

fn spawn_worker(root: &Path) -> tokio::process::Child {
    tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "worker_sigkill_reconciles_without_reprompt"])
        .env(CHILD, root)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn repeated_reconnect_cancel_and_restart_bound_worker_resources() {
    use nix::{errno::Errno, sys::signal::killpg, unistd::Pid};
    const ROUNDS: usize = 12;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut binding = Value::Null;
    for epoch in 0..2 {
        let mut worker = spawn_worker(root);
        let proc = std::path::PathBuf::from(format!("/proc/{}", worker.id().unwrap()));
        let mut samples = Vec::new();
        for round in 0..ROUNDS {
            let ctl = Control::acquire(local(root).await).await;
            if binding.is_null() {
                binding = ctl.open(root).await;
            }
            let cancel = round % 2 == 0;
            let op = ctl.start(&binding, if cancel { "A" } else { "done" }).await;
            if cancel {
                ctl.wait_for(&op, "input_ack").await;
                let result = ctl
                    .write(
                        "cancel",
                        json!({"target_start_id":op,"binding":binding,"reason":"user_stop"}),
                    )
                    .await;
                assert_eq!(result["value"]["disposition"], "requested");
            }
            let done = ctl.wait_for(&op, "released").await;
            assert_eq!(
                done["execution"]["stop_reason"],
                if cancel { "cancelled" } else { "completed" }
            );
            let trace = std::fs::read_to_string(root.join("trace")).unwrap();
            let groups: Vec<_> = trace
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .filter(|event| event["kind"] == "prompt")
                .collect();
            assert_eq!(groups.len(), epoch * ROUNDS + round + 1);
            let group = Pid::from_raw(groups.last().unwrap()["pid"].as_i64().unwrap() as i32);
            assert!(group.as_raw() > 1);
            assert_eq!(killpg(group, None), Err(Errno::ESRCH));
            call(
                &ctl.c,
                "control_release",
                json!({"scope":ctl.scope,"request_id":id()}),
            )
            .await
            .unwrap();
            ctl.c.close();
            if round >= 2 {
                let fds = std::fs::read_dir(proc.join("fd")).unwrap().count();
                let status = std::fs::read_to_string(proc.join("status")).unwrap();
                let rss = status
                    .lines()
                    .find_map(|line| line.strip_prefix("VmRSS:"))
                    .unwrap()
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                samples.push((fds, rss));
            }
        }
        eprintln!("worker {epoch} (fds, RSS KiB) after warmup: {samples:?}");
        // Allow transient socket teardown, redb page cache and allocator high-water marks.
        for (fds, rss) in &samples {
            assert!(*fds <= samples[0].0 + 3, "{samples:?}");
            assert!(*rss <= samples[0].1 + 32 * 1024, "{samples:?}");
        }
        worker.kill().await.unwrap();
    }
}

#[tokio::test]
async fn worker_sigkill_reconciles_without_reprompt() {
    if let Some(root) = std::env::var_os(CHILD) {
        let root = Path::new(&root);
        let worker = WorkerRuntime::new("worker".into(), config(root), None).unwrap();
        let (_stop, rx) = tokio::sync::watch::channel(false);
        serve_local_kind(
            root,
            LocalEndpointKind::WorkerRpc,
            worker.clone(),
            worker,
            rx,
        )
        .await
        .unwrap();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut child = spawn_worker(root);
    let a = Control::acquire(local(root).await).await;
    let binding = a.open(root).await;
    let op = a.start(&binding, "tail").await;
    let first = a.wait_for(&op, "input_ack").await;
    // Emit output strictly after the last durable control fact, then crash before finish.
    std::fs::write(root.join("emit_tail"), "").unwrap();
    let live_seq = timeout(WAIT, async {
        loop {
            let live = a.wait_for(&op, "input_ack").await;
            if live["execution"]["last_seq"] != first["execution"]["last_seq"] {
                break live["execution"]["last_seq"].clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let trace = root.join("trace");
    let event: Value = serde_json::from_str(
        std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let group = nix::unistd::Pid::from_raw(event["pid"].as_i64().unwrap() as i32);
    assert!(group.as_raw() > 1);
    nix::sys::signal::killpg(group, None).unwrap();
    child.kill().await.unwrap();
    timeout(WAIT, async {
        while nix::sys::signal::killpg(group, None) != Err(nix::errno::Errno::ESRCH) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut child = spawn_worker(root);
    let b = Control::acquire(local(root).await).await;
    assert_eq!(a.scope["worker_store_id"], b.scope["worker_store_id"]);
    assert_ne!(a.scope["control_generation"], b.scope["control_generation"]);
    let recovered = b.wait_for(&op, "released").await;
    assert_eq!(recovered["value"], first["value"]);
    assert_eq!(recovered["execution"]["stop_reason"], "interrupted");
    assert_eq!(recovered["execution"]["effects"], "unknown");
    let last = &recovered["execution"]["last_seq"];
    assert_ne!(last, &live_seq);
    let attach = |after: &Value| {
        call(
            &b.c,
            "output_attach",
            json!({
                "scope":b.scope,"start_id":op,"after_seq":after
            }),
        )
    };
    assert_eq!(attach(last).await.unwrap()["truncated"], true);
    assert_eq!(attach(&live_seq).await.unwrap_err(), "cursor_gap");
    let next = b.start(&b.open(root).await, "done").await;
    assert_eq!(
        b.wait_for(&next, "released").await["execution"]["stop_reason"],
        "completed"
    );
    assert_eq!(
        std::fs::read_to_string(trace)
            .unwrap()
            .matches("\"kind\":\"prompt\"")
            .count(),
        2
    );
    child.kill().await.unwrap();
}
