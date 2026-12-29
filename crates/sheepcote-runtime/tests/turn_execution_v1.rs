//! Worker-local control, staged sessions and durable receipts, without ACP execution.
use serde_json::{json, Value};
use sheepcote_core::config::{AgentProfileConfig, WorkerConfig};
use sheepcote_core::ports::{CallContext, PrincipalRecord, RpcDispatcher, TransportKind};
use sheepcote_proto::{RpcId, RpcRequest};
use sheepcote_runtime::WorkerRuntime;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

#[derive(Clone)]
struct Client(Arc<WorkerRuntime>, CallContext);

impl Client {
    async fn call(&self, method: &str, params: &Value) -> Result<Value, Value> {
        static NEXT: AtomicI64 = AtomicI64::new(1);
        let id = RpcId::Number(NEXT.fetch_add(1, Ordering::Relaxed));
        let req = RpcRequest::new(id, format!("agent.exec.{method}"), params.clone());
        let response = self.0.dispatch(&self.1, req).await;
        match response.error {
            Some(e) => Err(e.data.unwrap().details.unwrap()),
            None => Ok(response.result.unwrap()),
        }
    }

    async fn denied(&self, method: &str, params: &Value, reason: &str) -> Value {
        let details = self.call(method, params).await.unwrap_err();
        assert_eq!(details["reason"], reason, "{method}: {details}");
        details
    }

    async fn retry(&self, method: &str, params: &Value) -> Value {
        let first = self.call(method, params).await.unwrap();
        let again = self.call(method, params).await.unwrap();
        assert_eq!(first["window_id"], again["window_id"]);
        assert_eq!(
            first.get("control_generation"),
            again.get("control_generation")
        );
        for key in ["lease_ms", "window_ms"] {
            assert!(again[key].as_u64().unwrap() <= first[key].as_u64().unwrap());
        }
        first
    }
}

fn id(n: u32) -> Value {
    json!(format!("32fd025b-b9a1-4db8-974e-{n:012x}"))
}

fn scope(acquire: &Value, grant: &Value) -> Value {
    let mut scope = acquire.clone();
    scope.as_object_mut().unwrap().remove("request_id");
    scope["control_generation"] = grant["control_generation"].clone();
    scope
}

fn generation(grant: &Value) -> u64 {
    grant["control_generation"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_controller_and_receipts_survive_handoff_and_restart() {
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
    ))
    .unwrap();
    let requests = &fixtures["requests"];
    let sample = &requests["start_a"]["params"]["scope"];
    let domain = sample["domain_id"].as_str().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let profile = AgentProfileConfig {
            preset: Some("pi".into()),
            ..Default::default()
        };
        WorkerConfig {
            agent_profiles: [("pi".into(), profile)].into(),
            state_dir: dir.path().join("worker"),
            machine_allowed_roots: vec![dir.path().into()],
            exec_domain_owners: [(domain.into(), "default".into())].into(),
            ..Default::default()
        }
    };
    let boot = || {
        let worker = WorkerRuntime::new("test-worker".into(), config(), None).unwrap();
        Client(
            worker,
            CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1),
        )
    };
    let c = boot();
    let discover = json!({"machine_id":"test-worker", "profile_id":"pi"});
    let caps = c.call("capabilities", &discover).await.unwrap();
    let acquire = json!({
        "machine_id":caps["machine_id"], "worker_store_id":caps["worker_store_id"],
        "domain_id":domain, "runtime_id":sample["runtime_id"], "request_id":id(1)
    });
    let mut unknown = acquire.clone();
    unknown["domain_id"] = id(2);
    c.denied("control_acquire", &unknown, "access_denied").await;
    {
        let mut other = c.clone();
        other.1.principal.owner_user_id = Some("other".into());
        other
            .denied("control_acquire", &acquire, "access_denied")
            .await;
    }
    let first = c.retry("control_acquire", &acquire).await;
    let mut next = acquire.clone();
    next["runtime_id"] = id(3);
    next["request_id"] = id(4);
    c.denied("control_acquire", &next, "control_conflict").await;
    let current = scope(&acquire, &first);
    let renew = json!({"scope":current, "request_id":id(5)});
    let renewed = c.retry("control_renew", &renew).await;
    assert_ne!(first["window_id"], renewed["window_id"]);
    let write = |name: &str| {
        let mut params = requests[name]["params"].clone();
        params["scope"] = current.clone();
        params["window_id"] = renewed["window_id"].clone();
        params
    };
    let cancel = write("cancel_a");
    {
        let mut other = c.clone();
        other.1.conn_id += 1;
        other.denied("cancel", &cancel, "stale_control").await;
        other.1 = c.1.clone();
        other.1.principal.id = "another-admin".into();
        other.denied("cancel", &cancel, "stale_control").await;
    }

    // V01: race two deliveries of the same cancellation before Start.
    // The shared V01 snapshot predates the optional stop reason on both receipts.
    let mut steps = fixtures["cases"][0]["steps"].clone();
    for step in [0, 2] {
        steps[step]["expect"]["result"]["value"]["reason"] = cancel["reason"].clone();
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let submit = || {
        let (client, params, ready) = (c.clone(), cancel.clone(), barrier.clone());
        tokio::spawn(async move {
            ready.wait().await;
            client.call("cancel", &params).await.unwrap()
        })
    };
    let (a, b) = tokio::join!(submit(), submit());
    let receipt = a.unwrap();
    assert_eq!(receipt, b.unwrap());
    assert_eq!(receipt, steps[0]["expect"]["result"]);
    assert_eq!(c.call("cancel", &cancel).await.unwrap(), receipt);
    let late = c
        .denied("start", &write("start_a"), "start_prevented")
        .await;
    assert_eq!(late["outcome"], "not_started");
    let mut get = requests["get_a"]["params"].clone();
    get["scope"] = current.clone();
    let prevented = c.call("get_operation", &get).await.unwrap();
    assert_eq!(prevented, steps[2]["expect"]["result"]);

    let mut open = json!({
        "scope":current, "window_id":renewed["window_id"], "operation_id":id(11),
        "profile_id":"pi", "cwd":dir.path(), "extra_dirs":[], "access":"read_only", "mcp_servers":[]
    });
    let opened = c.call("session_open", &open).await.unwrap();
    assert_eq!(opened, c.call("session_open", &open).await.unwrap());
    let binding = &opened["value"]["binding"];
    assert_eq!(binding["binding_generation"], "1");
    let mut inspect = json!({"scope":current,"binding":binding});
    let staged = c.call("inspect_session", &inspect).await.unwrap();
    assert_eq!(staged["binding"], *binding);
    assert_eq!(
        staged["effective_cwd"],
        json!(dunce::canonicalize(dir.path()).unwrap())
    );
    assert_eq!(staged["effective_access"], "read_only");
    assert_eq!(staged["healthy"], true);
    assert_eq!(staged["cursor"], "0");
    assert!(staged.get("execution").is_none());
    for method in [
        "agent.turn_start",
        "agent._worker_turn_start",
        "agent.session_attach",
        "agent._worker_session_close",
    ] {
        let req = RpcRequest::new(
            RpcId::Number(42),
            method,
            json!({"session_id":binding["session_id"]}),
        );
        let err = c.0.dispatch(&c.1, req).await.error.unwrap();
        assert_eq!(
            err.kind(),
            sheepcote_proto::ErrorKind::Forbidden,
            "{method}"
        );
    }
    open["access"] = json!("full");
    c.denied("session_open", &open, "operation_conflict").await;
    open["operation_id"] = id(12);
    c.denied("session_open", &open, "access_denied").await;
    open["access"] = json!("workspace");
    open["operation_id"] = id(13);
    open["extra_dirs"] = json!([dir.path().parent().unwrap()]);
    c.denied("session_open", &open, "access_denied").await;
    open["extra_dirs"] = json!([]);
    open["operation_id"] = id(14);
    open["model"] = json!("unsupported-model");
    c.denied("session_open", &open, "unsupported").await;

    let mut start = write("start_b");
    let mut bad = start.clone();
    bad["operation_id"] = id(15);
    c.denied("start", &bad, "binding_conflict").await;
    bad["binding"] = binding.clone();
    bad["access"] = json!("workspace");
    bad["operation_id"] = id(16);
    c.denied("start", &bad, "access_denied").await;
    start["binding"] = binding.clone();
    // Direct dispatch has no framed SessionHandle for replay.
    let refusal = c.denied("start", &start, "access_denied").await;
    assert_eq!(refusal["outcome"], "not_started");
    let mut changed = start.clone();
    changed["prompt"] = write("changed_a")["prompt"].clone();
    c.denied("start", &changed, "operation_conflict").await;
    get["operation_id"] = start["operation_id"].clone();
    let rejected = c.call("get_operation", &get).await.unwrap();
    assert_eq!(rejected["status"], "rejected");
    assert_eq!(rejected["value"], refusal);
    let ack = json!({"scope":current, "window_id":renewed["window_id"],
        "operation_id":id(6), "target_operation_id":cancel["operation_id"]});
    assert_eq!(
        c.call("ack", &ack).await.unwrap()["value"]["acknowledged"],
        true
    );

    let list = c
        .call("list_unsettled", &json!({"scope":current}))
        .await
        .unwrap();
    assert_eq!(list["snapshot_cursor"], "0");
    let items = list["items"].as_array().unwrap();
    assert!(items.contains(&opened) && items.contains(&rejected) && items.contains(&prevented));
    assert!(!items.contains(&receipt));
    assert!(!items
        .iter()
        .any(|r| r["operation_id"] == ack["operation_id"]));

    let release = json!({"scope":current, "request_id":id(7)});
    let released = c.call("control_release", &release).await.unwrap();
    assert_eq!(released["released"], true);
    next["request_id"] = id(8);
    let second = c.call("control_acquire", &next).await.unwrap();
    assert!(generation(&second) > generation(&first));
    assert_eq!(c.call("control_release", &release).await.unwrap(), released);
    c.denied("start", &start, "stale_control").await;
    get["scope"] = scope(&next, &second);
    assert_eq!(c.call("get_operation", &get).await.unwrap(), rejected);
    start["scope"] = get["scope"].clone();
    start["window_id"] = second["window_id"].clone();
    c.denied("start", &start, "operation_conflict").await;

    drop(c);
    let c = boot();
    let after = c.call("capabilities", &discover).await.unwrap();
    assert_eq!(caps["worker_store_id"], after["worker_store_id"]);
    c.denied("control_acquire", &next, "stale_control").await;
    next["request_id"] = id(9);
    next["runtime_id"] = id(10);
    let third = c.call("control_acquire", &next).await.unwrap();
    assert!(generation(&third) > generation(&second));
    get["scope"] = scope(&next, &third);
    inspect["scope"] = get["scope"].clone();
    assert_eq!(c.call("inspect_session", &inspect).await.unwrap(), staged);
    let mut changed = config();
    changed.agent_profiles.get_mut("pi").unwrap().default_model = Some("new-model".into());
    changed
        .exec_domain_owners
        .insert(id(2).as_str().unwrap().into(), "default".into());
    c.0.apply_reloaded_config(changed).unwrap();
    assert_eq!(
        c.call("inspect_session", &inspect).await.unwrap()["healthy"],
        false
    );
    let grant = c.call("control_acquire", &unknown).await.unwrap();
    let other = scope(&unknown, &grant);
    c.denied(
        "inspect_session",
        &json!({"scope":other, "binding":binding}),
        "binding_conflict",
    )
    .await;
    assert_eq!(
        c.call("list_unsettled", &json!({"scope":other}))
            .await
            .unwrap()["items"],
        json!([])
    );
    c.denied("session_close", &json!({"scope":other, "binding":binding, "window_id":grant["window_id"], "operation_id":id(17)}), "binding_conflict").await;
    let close = json!({"scope":get["scope"],"binding":binding,"window_id":third["window_id"],"operation_id":id(17)});
    let closed = c.call("session_close", &close).await.unwrap();
    assert_eq!(closed["value"]["closed"], true);
    assert_eq!(closed, c.call("session_close", &close).await.unwrap());
    c.denied("inspect_session", &inspect, "binding_conflict")
        .await;
    assert_eq!(c.call("get_operation", &get).await.unwrap(), rejected);
    get["operation_id"] = cancel["target_start_id"].clone();
    assert_eq!(c.call("get_operation", &get).await.unwrap(), prevented);
    let mut revoked = config();
    revoked.exec_domain_owners.clear();
    c.0.apply_reloaded_config(revoked).unwrap();
    c.denied("get_operation", &get, "access_denied").await;
    c.0.apply_reloaded_config(config()).unwrap();
    c.denied("get_operation", &get, "stale_control").await;
}
