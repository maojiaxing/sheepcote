//! Real Worker RPCs and a controllable ACP subprocess; never needs model credentials.
#![cfg(unix)]
use serde_json::{json, Value};
use sheepcote_core::config::{AgentProfileConfig, WorkerConfig};
use sheepcote_core::ports::{CallContext, PrincipalRecord, RpcDispatcher, TransportKind};
use sheepcote_proto::{RpcId, RpcRequest};
use sheepcote_runtime::WorkerRuntime;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

const ACP: &str = r#"
const fs = require('fs');
const rl = require('readline').createInterface({ input: process.stdin });
const root = process.env.FIXTURE_ROOT;
const stage = process.env.FIXTURE_STAGE;
const event = (kind, extra = {}) => fs.appendFileSync(root+'/trace', JSON.stringify({kind,pid:process.pid,...extra})+'\n');
const send = x => process.stdout.write(JSON.stringify({jsonrpc:'2.0',...x})+'\n');
let sid, text;
const idle = reason => send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'state_update',state:'idle',stopReason:reason,background:[]}}});
process.on('SIGTERM', () => {
  event('term');
  if (fs.existsSync(root+'/hold_release')) {
    const timer = setInterval(() => { if (!fs.existsSync(root+'/hold_release')) {clearInterval(timer);process.exit(0)} },10);
  } else process.exit(0);
});
event('spawn');
rl.on('line', line => {
  const m = JSON.parse(line), p = m.params || {};
  if (!m.method) {
    event('permission_answer',{outcome:m.result?.outcome});
    if (m.result?.outcome?.optionId === 'once') fs.appendFileSync(root+'/writes','x');
    return idle('end_turn');
  }
  event(m.method);
  const reply = result => send({id:m.id,result});
  if (stage === m.method) return;
  if (m.method === 'initialize') return reply({protocolVersion:2,info:{name:'fixture'},capabilities:{session:{additionalDirectories:true}}});
  if (m.method === 'session/new' || m.method === 'session/resume') {
    sid = p.sessionId || 'fixture-native-'+process.pid;
    return reply({sessionId:sid});
  }
  if (m.method === 'session/set_config_option') return reply({});
  if (m.method === 'session/prompt') {
    text = p.prompt.map(b=>b.text||'').join('');
    event('prompt',{text,sid});
    reply({messageId:'msg-'+process.pid});
    if (text === 'permission') return send({id:900,method:'session/request_permission',params:{sessionId:sid,subject:{type:'tool_call',toolCall:{toolCallId:'tool',title:'secret full command',kind:'edit',locations:[{path:process.cwd()+'/file'}]}},options:[{optionId:'once',kind:'allow_once',name:'Allow once'},{optionId:'forever',kind:'allow_always',name:'Always'}]}});
    if (text === 'done') return idle('end_turn');
    return;
  }
  if (m.method === 'session/cancel') return idle('cancelled');
  if (m.id !== undefined) reply({});
});
"#;

fn id() -> Value {
    static NEXT: AtomicI64 = AtomicI64::new(1);
    json!(format!(
        "32fd025b-b9a1-4db8-974e-{:012x}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

struct Fixture {
    dir: tempfile::TempDir,
    worker: Arc<WorkerRuntime>,
    ctx: CallContext,
    scope: Value,
    window: Value,
    binding: Value,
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
        let cases: Value = serde_json::from_str(include_str!(
            "../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
        ))
        .unwrap();
        let profile = AgentProfileConfig {
            binary: Some("node".into()),
            args: vec![script.to_string_lossy().into_owned()],
            managed_execution: true,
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
        let worker = WorkerRuntime::new(
            "test-worker".into(),
            WorkerConfig {
                state_dir: dir.path().join("state"),
                machine_allowed_roots: vec![dir.path().into()],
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
                agent_cancel_grace_s: 1,
                agent_max_turn_duration_s: 20,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);
        let mut f = Self {
            dir,
            worker,
            ctx,
            scope: Value::Null,
            window: Value::Null,
            binding: Value::Null,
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
        assert!(!caps["features"]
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
        f.binding = f.open(f.dir.path().into()).await;
        Some(f)
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let r = self
            .worker
            .dispatch(
                &self.ctx,
                RpcRequest::new(RpcId::Number(42), format!("agent.exec.{method}"), params),
            )
            .await;
        serde_json::to_value(r).unwrap()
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
        self.ok("session_open",json!({"scope":self.scope,"window_id":self.window,"operation_id":id(),"profile_id":"fixture","cwd":cwd,"extra_dirs":[],"mcp_servers":[],"access":"workspace"})).await["value"]["binding"].clone()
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

    async fn stage(&self, kind: &str) {
        tokio::time::timeout(Duration::from_secs(8), async {
            while !self.events().iter().any(|v| v["kind"] == kind) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("stage {kind}: {:?}", self.events()));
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
    let inspect = f
        .ok(
            "inspect_session",
            json!({"scope":f.scope,"binding":f.binding}),
        )
        .await;
    assert_eq!(inspect["active_start_id"], b["operation_id"]);
    let mut old = f.request("cancel_a");
    old["operation_id"] = id();
    assert_eq!(
        f.ok("cancel", old).await["value"]["disposition"],
        "already_finished"
    );
    let inspect = f
        .ok(
            "inspect_session",
            json!({"scope":f.scope,"binding":f.binding}),
        )
        .await;
    assert_eq!(inspect["active_start_id"], b["operation_id"]);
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
        "workspace reserved by managed execution"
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
async fn scoped_permissions_are_revision_bound_and_revoked_by_cancel_or_handoff() {
    let Some(mut f) = Fixture::new("", 2).await else {
        eprintln!("SKIP: node required");
        return;
    };
    for action in ["allow", "cancel", "handoff"] {
        let mut start = f.request("start_a");
        start["operation_id"] = id();
        start["access"] = json!("workspace");
        start["prompt"] = json!([{"type":"text","text":"permission"}]);
        let a = f.ok("start", start).await;
        let pending = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let p = f
                    .ok(
                        "inspect_session",
                        json!({"scope":f.scope,"binding":f.binding}),
                    )
                    .await;
                if !p["pending_permissions"].as_array().unwrap().is_empty() {
                    break p["pending_permissions"][0].clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pending["tool_summary"], "edit");
        let mut reply = json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"start_id":a["operation_id"],"turn_id":a["value"]["turn_id"],"permission_id":pending["permission_id"],"permission_revision":"999","decision":"allow"});
        f.denied("permission_reply", reply.clone(), "permission_stale")
            .await;
        reply["operation_id"] = id();
        reply["permission_revision"] = pending["permission_revision"].clone();
        if action == "cancel" {
            f.ok("cancel",json!({"scope":f.scope,"window_id":f.window,"operation_id":id(),"target_start_id":a["operation_id"],"reason":"user_stop"})).await;
            f.denied("permission_reply", reply, "permission_stale")
                .await;
        } else if action == "handoff" {
            f.ok(
                "control_release",
                json!({"scope":f.scope,"request_id":id()}),
            )
            .await;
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
        f.released(&a["operation_id"]).await;
    }
    assert_eq!(
        std::fs::read_to_string(f.dir.path().join("writes")).unwrap(),
        "x"
    );
}
