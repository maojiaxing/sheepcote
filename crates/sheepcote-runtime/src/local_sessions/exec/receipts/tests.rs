//! SC2 exercises real control and redb commits with a fake, barrier-driven executor.
use super::*;
use crate::local_sessions::{exec::Worker, LocalSessionStore};
use crate::security::WorkerLocalSandbox;
use sheepcote_core::config::{AgentProfileConfig, WorkerConfig};
use sheepcote_core::ports::{CallContext, PrincipalRecord, TransportKind};
use sheepcote_proto::{RpcId, RpcRequest};
use std::collections::HashMap;
use std::time::Duration;

const OWNER: &str = "default";
const MACHINE: &str = "test-worker";

struct Fixture {
    store: LocalSessionStore,
    dir: tempfile::TempDir,
    ctx: CallContext,
    session: Option<crate::session::SessionHandle>,
    now: Instant,
    scope: Value,
    window: Value,
    requests: Value,
    pending: Vec<ExecStartParams>,
    prompts: Vec<String>,
    draining: bool,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cases: Value = serde_json::from_str(include_str!(
            "../../../../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
        ))
        .unwrap();
        let mut f = Self {
            store: LocalSessionStore::open_with_lock_policy(dir.path(), true).unwrap(),
            dir,
            ctx: CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1),
            session: None,
            now: Instant::now(),
            scope: cases["requests"]["start_a"]["params"]["scope"].clone(),
            window: Value::Null,
            requests: cases["requests"].clone(),
            pending: vec![],
            prompts: vec![],
            draining: false,
        };
        f.acquire();
        let open = f.call("agent.exec.session_open", json!({
            "scope": f.scope, "window_id": f.window, "operation_id": new_exec_id(),
            "profile_id":"pi", "cwd":f.dir.path(), "access":"read_only", "extra_dirs":[], "mcp_servers":[]
        }));
        let binding = &open["result"]["value"]["binding"];
        assert!(!binding.is_null(), "{open}");
        for request in f.requests.as_object_mut().unwrap().values_mut() {
            if request["params"].get("binding").is_some() {
                request["params"]["binding"] = binding.clone();
            }
        }
        f
    }

    fn domain(&self) -> &str {
        self.scope["domain_id"].as_str().unwrap()
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        let req = RpcRequest::new(RpcId::Number(1), method, params);
        let config = WorkerConfig {
            exec_domain_owners: [(self.domain().to_owned(), OWNER.to_owned())].into(),
            agent_profiles: [(
                "pi".into(),
                AgentProfileConfig {
                    preset: Some("pi".into()),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let sandbox = WorkerLocalSandbox::new(vec![self.dir.path().into()], vec![], vec![]);
        let mut accepted = None;
        match self.store.dispatch(
            &Worker {
                ctx: &self.ctx,
                machine: MACHINE,
                config: &config,
                sandbox: &sandbox,
                draining: self.draining,
                harness: None,
                session: self.session.as_ref(),
            },
            &req,
            || self.now,
            |p| {
                accepted = Some(p.clone());
                Ok(())
            },
        ) {
            Ok(result) => {
                self.pending.extend(accepted);
                json!({"result": result})
            }
            Err(error) => json!({"error": error}),
        }
    }

    fn acquire(&mut self) {
        self.scope["worker_store_id"] = json!(self.store.worker_store_id().unwrap());
        self.scope["runtime_id"] = json!(new_exec_id());
        let mut params = self.scope.clone();
        params.as_object_mut().unwrap().remove("control_generation");
        params["request_id"] = json!(new_exec_id());
        let grant = self.call("agent.exec.control_acquire", params);
        assert!(grant.get("error").is_none(), "{grant}");
        self.scope["control_generation"] = grant["result"]["control_generation"].clone();
        self.window = grant["result"]["window_id"].clone();
    }

    fn prepare(&self, name: &str) -> Value {
        let mut req = self.requests[name].clone();
        req["params"]["scope"] = self.scope.clone();
        if req["params"].get("window_id").is_some() {
            req["params"]["window_id"] = self.window.clone();
        }
        req
    }

    fn request(&mut self, name: &str) -> Value {
        let req = self.prepare(name);
        self.call(req["method"].as_str().unwrap(), req["params"].clone())
    }

    fn reopen(&mut self, rebuild: bool) {
        let path = self.dir.path();
        // Drop the last database handle before reopening the same store.
        self.store.inner.lock().unwrap().db.take();
        if rebuild {
            std::fs::remove_file(path.join("worker_sessions.redb")).unwrap();
        }
        self.store = LocalSessionStore::open_with_lock_policy(path, true).unwrap();
    }

    fn edit_record(&self, id: &Value, edit: impl FnOnce(&mut Value)) {
        let inner = self.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
        let key = (OWNER, self.domain(), id.as_str().unwrap());
        let mut records = tx.open_table(OPERATIONS).unwrap();
        let mut raw: Value =
            serde_json::from_slice(records.get(key).unwrap().unwrap().value()).unwrap();
        edit(&mut raw);
        records
            .insert(key, serde_json::to_vec(&raw).unwrap().as_slice())
            .unwrap();
        drop(records);
        tx.commit().unwrap();
    }

    fn change(&self, name: &str, update: impl FnOnce(&mut ExecExecution)) -> Result<bool> {
        let inner = self.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_write()?;
        let domain: ExecId = parse(&self.scope["domain_id"])?;
        let id = parse(&self.requests[name]["params"]["operation_id"])?;
        let lease = inner
            .control
            .leases
            .get(&domain)
            .map(|lease| (lease, self.now));
        let changed = transition(&tx, (OWNER, self.domain()), &id, lease, None, update)?;
        tx.commit()?;
        Ok(changed)
    }

    fn prompt(&mut self, name: &str) {
        let id = &self.requests[name]["params"]["operation_id"];
        let index = self
            .pending
            .iter()
            .position(|p| json!(p.operation_id) == *id)
            .unwrap();
        let p = self.pending.remove(index);
        if self
            .change(name, |s| s.phase = ExecPhase::Invoking)
            .unwrap()
        {
            let AgentPromptBlock::Text { text } = &p.prompt[0] else {
                panic!()
            };
            self.prompts.push(text.clone());
            assert!(self.change(name, |s| s.phase = ExecPhase::Running).unwrap());
        }
    }

    fn finish(&self, name: &str) -> bool {
        self.change(name, |s| {
            s.phase = ExecPhase::Finished;
            s.stop_reason = Some(if s.cancel_requested {
                ExecStopReason::Cancelled
            } else {
                ExecStopReason::Completed
            });
            s.effects = ExecEffects::Confirmed;
        })
        .unwrap()
    }

    fn release(&self, name: &str) -> bool {
        self.change(name, |s| s.released = true).unwrap()
    }

    fn claimed(&self) -> Option<String> {
        let session = self.requests["start_a"]["params"]["binding"]["session_id"]
            .as_str()
            .unwrap();
        let inner = self.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_read().unwrap();
        tx.open_table(CLAIMS)
            .unwrap()
            .get(session)
            .unwrap()
            .map(|v| v.value().2.to_owned())
    }
}

pub(crate) fn projection(expected: &Value, actual: &Value, turns: &mut HashMap<String, Value>) {
    if let Some(map) = expected.as_object() {
        for (k, v) in map {
            let got = actual
                .get(k)
                .unwrap_or_else(|| panic!("missing {k} in {actual}"));
            if k == "session_id" {
                assert_eq!(got, &turns[v.as_str().unwrap()]);
            } else if k == "turn_id" {
                parse::<ExecId>(got).unwrap();
                assert_eq!(
                    turns
                        .entry(v.as_str().unwrap().into())
                        .or_insert_with(|| got.clone()),
                    got
                );
            } else {
                projection(v, got, turns);
            }
        }
    } else {
        assert_eq!(expected, actual);
    }
}

#[test]
fn v01_through_v08_real_transactions_fake_executor() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
    ))
    .unwrap();
    for case in vectors["cases"].as_array().unwrap() {
        let mut f = Fixture::new();
        let requests: HashMap<_, _> = f
            .requests
            .as_object()
            .unwrap()
            .keys()
            .map(|name| (name.clone(), f.prepare(name)))
            .collect();
        let sample = &vectors["requests"]["start_a"]["params"]["binding"];
        let mut turns = HashMap::from([(
            sample["session_id"].as_str().unwrap().to_owned(),
            requests["start_a"]["params"]["binding"]["session_id"].clone(),
        )]);
        let mut b = "start_b";
        for step in case["steps"].as_array().unwrap() {
            if let Some(name) = step["request"].as_str() {
                let req = &requests[name];
                let actual = f.call(req["method"].as_str().unwrap(), req["params"].clone());
                projection(&step["expect"], &actual, &mut turns);
                if name == "retry_b" {
                    b = "retry_b";
                }
                continue;
            }
            match step["harness"].as_str().unwrap() {
                "prompt_a" => f.prompt("start_a"),
                "prompt_b" => f.prompt(b),
                "finish_a_hold_release" => assert!(f.finish("start_a")),
                "release_a" => assert!(f.release("start_a")),
                "replay_a_terminal" => {
                    assert!(!f.finish("start_a"));
                    assert!(!f.release("start_a"));
                    assert_eq!(json!(f.claimed()), requests[b]["params"]["operation_id"]);
                }
                "replace_controller" => {
                    f.now += Duration::from_secs(31);
                    f.ctx.conn_id += 1;
                    f.acquire();
                }
                "expire_window_keep_control" => {
                    f.now += Duration::from_secs(10);
                    let renewed = f.call(
                        "agent.exec.control_renew",
                        json!({"scope":f.scope, "request_id":new_exec_id()}),
                    );
                    assert!(renewed.get("result").is_some());
                    f.now += Duration::from_secs(20);
                }
                "rebuild_worker_store" => f.reopen(true),
                other => panic!("unknown barrier {other}"),
            }
        }
        assert_eq!(
            json!(f.prompts),
            case["expected_prompt_texts"],
            "{}",
            case["id"]
        );
        assert!(f.pending.is_empty(), "unexpected additional admission");
        if let Some(id) = f.claimed() {
            let name = if requests[b]["params"]["operation_id"] == id {
                b
            } else {
                "start_a"
            };
            assert!(f.finish(name));
            assert!(f.release(name));
        }
    }
}

#[test]
fn handoff_does_not_grant_another_profiles_receipts_or_binding() {
    let mut f = Fixture::new();
    let a = f.request("start_a")["result"].clone();
    f.prompt("start_a");
    assert!(f.finish("start_a") && f.release("start_a"));
    f.now += Duration::from_secs(31);
    f.ctx.principal.roles = vec!["member".into()];
    f.ctx.principal.allowed_agent_profiles = Some(vec!["other".into()]);
    f.ctx.conn_id += 1;
    f.acquire();
    let binding = &a["value"]["binding"];
    let start = &a["operation_id"];
    let mut close = json!({"scope": f.scope, "window_id": f.window, "operation_id":new_exec_id(),"binding":binding});
    for (method, params) in [
        (
            "get_operation",
            json!({"scope":f.scope,"operation_id":start}),
        ),
        ("list_unsettled", json!({"scope":f.scope})),
        ("watch", json!({"scope":f.scope,"after_cursor":"0"})),
        (
            "output_attach",
            json!({"scope":f.scope,"start_id":start,"after_seq":"0"}),
        ),
        (
            "inspect_session",
            json!({"scope":f.scope,"binding":binding}),
        ),
        (
            "ack",
            json!({"scope":f.scope,"window_id":f.window,"operation_id":new_exec_id(),"target_operation_id":start}),
        ),
        ("cancel", f.prepare("cancel_a")["params"].clone()),
        ("session_close", close.clone()),
    ] {
        let r = f.call(&format!("agent.exec.{method}"), params);
        assert_eq!(
            r["error"]["data"]["details"]["reason"], "access_denied",
            "{method}: {r}"
        );
    }
    f.ctx.principal.allowed_agent_profiles = Some(vec!["pi".into()]);
    close["operation_id"] = json!(new_exec_id());
    assert_eq!(
        f.call("agent.exec.session_close", close)["result"]["value"]["closed"],
        true
    );
    assert_eq!(f.request("get_a")["result"]["operation_id"], *start);
    f.ctx.principal.allowed_agent_profiles = Some(vec![]);
    assert_eq!(
        f.request("get_a")["error"]["data"]["details"]["reason"],
        "access_denied"
    );
}

#[test]
fn unbound_prevention_does_not_bypass_binding_acl() {
    let mut f = Fixture::new();
    assert_eq!(
        f.request("cancel_a")["result"]["value"]["disposition"],
        "prevented"
    );
    f.ctx.principal.roles = vec!["member".into()];
    f.ctx.principal.allowed_agent_profiles = Some(vec!["other".into()]);
    assert_eq!(f.request("get_a")["result"]["status"], "prevented");
    assert_eq!(
        f.request("start_a")["error"]["data"]["details"]["reason"],
        "access_denied"
    );
    f.ctx.principal.allowed_agent_profiles = Some(vec!["pi".into()]);
    assert_eq!(
        f.request("start_a")["error"]["data"]["details"]["reason"],
        "start_prevented"
    );
}

#[test]
fn legacy_receipt_needs_profile_evidence_after_restart() {
    for active in [true, false] {
        let mut f = Fixture::new();
        let a = f.request("start_a")["result"].clone();
        if !active {
            assert!(f.finish("start_a") && f.release("start_a"));
        }
        f.edit_record(&a["operation_id"], |old| {
            let fields = old.as_object_mut().unwrap();
            for field in ["visibility", "before_spawn", "start_generation"] {
                fields.remove(field).unwrap();
            }
        });
        f.reopen(false);
        f.ctx.principal.roles = vec!["member".into()];
        f.ctx.principal.allowed_agent_profiles = Some(vec!["pi".into()]);
        f.acquire();
        let read = f.request("get_a");
        let list = f.call("agent.exec.list_unsettled", json!({"scope":f.scope}));
        if active {
            assert_eq!(read["result"]["operation_id"], a["operation_id"]);
            assert_eq!(read["result"]["execution"]["phase"], "unknown");
            assert_eq!(read["result"]["execution"]["released"], false);
            assert!(list["result"]["items"]
                .as_array()
                .unwrap()
                .contains(&read["result"]));
        } else {
            for response in [read, list] {
                assert_eq!(
                    response["error"]["data"]["details"]["reason"],
                    "access_denied"
                );
            }
        }
        f.ctx.principal.allowed_agent_profiles = Some(vec!["other".into()]);
        assert_eq!(
            f.request("get_a")["error"]["data"]["details"]["reason"],
            "access_denied"
        );
    }
}

#[test]
fn legacy_prevention_reason_and_unsettled_receipts_survive_restart() {
    let mut f = Fixture::new();
    let stop = f.request("cancel_a");
    let start = &stop["result"]["value"]["target_start_id"];
    let cancel = &stop["result"]["operation_id"];
    for id in [start, cancel] {
        f.edit_record(id, |old| {
            let reason = old["receipt"]["value"]
                .as_object_mut()
                .unwrap()
                .remove("reason")
                .unwrap();
            if id == start {
                old["prevention_reason"] = reason;
            }
            old.as_object_mut().unwrap().remove("visibility");
            old.as_object_mut().unwrap().remove("before_spawn");
        });
    }
    f.reopen(false);
    f.acquire();
    let target = &f.request("get_a")["result"];
    assert_eq!(target["value"]["reason"], "user_stop");
    assert_eq!(
        f.request("start_a")["error"]["data"]["details"]["reason"],
        "start_prevented"
    );
    let list = f.call("agent.exec.list_unsettled", json!({"scope":f.scope}));
    let items = list["result"]["items"].as_array().unwrap();
    assert!(items.contains(target));
    let old = items.iter().find(|v| v["operation_id"] == *cancel).unwrap();
    assert_eq!(old["value"]["disposition"], "prevented");
    assert!(old["value"].get("reason").is_none());
    assert!(f.pending.is_empty());
}

#[test]
fn retained_storage_after_renew_start_and_ack() {
    use crate::local_sessions::exec::HANDSHAKES;
    use redb::ReadableTableMetadata;
    const TURNS: u64 = 32;
    let mut f = Fixture::new();
    for _ in 0..TURNS {
        let grant = f.call(
            "agent.exec.control_renew",
            json!({"scope":f.scope,"request_id":new_exec_id()}),
        );
        f.window = grant["result"]["window_id"].clone();
        f.requests["start_a"]["params"]["operation_id"] = json!(new_exec_id());
        let a = f.request("start_a");
        f.prompt("start_a");
        assert!(f.finish("start_a") && f.release("start_a"));
        let ack = f.call(
            "agent.exec.ack",
            json!({"scope":f.scope,"operation_id":new_exec_id(),
            "window_id":f.window,"target_operation_id":a["result"]["operation_id"]}),
        );
        assert_eq!(ack["result"]["value"]["acknowledged"], true);
    }
    let stats = |table: &dyn ReadableTableMetadata, count: u64| {
        assert_eq!(table.len().unwrap(), count);
        table.stats().unwrap().stored_bytes()
    };
    let full = {
        let inner = f.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_read().unwrap();
        stats(&tx.open_table(OPERATIONS).unwrap(), 2 * TURNS + 1)
    };
    f.now += Duration::from_secs(31);
    // 64 acknowledged operations plus the unsettled SessionOpen span two passes.
    f.store.sweep_exec_leases(f.now);
    f.store.sweep_exec_leases(f.now);
    f.reopen(false);
    let inner = f.store.inner.lock().unwrap();
    let tx = inner.db.as_ref().unwrap().begin_read().unwrap();
    let remaining = stats(&tx.open_table(OPERATIONS).unwrap(), 1);
    let retired = stats(&tx.open_table(RETIRED).unwrap(), 2 * TURNS);
    let handshakes = stats(&tx.open_table(HANDSHAKES).unwrap(), TURNS + 1);
    let events = stats(&tx.open_table(EVENTS).unwrap(), 5 * TURNS);
    assert!(retired > 0 && retired + remaining < full);
    eprintln!("redb stored_bytes: turns={TURNS} receipts={full} remaining={remaining} retired={retired} handshakes={handshakes} events={events}");
}

#[test]
fn watch_history_is_durable_bounded_and_domain_scoped() {
    let mut f = Fixture::new();
    let a = f.request("start_a")["result"].clone();
    f.prompt("start_a");
    assert!(f.finish("start_a"));
    assert!(f.release("start_a"));
    f.reopen(false);
    f.acquire();
    let key = (OWNER, f.domain());
    {
        let inner = f.store.inner.lock().unwrap();
        let db = inner.db.as_ref().unwrap();
        let events = streams::batch(db.begin_read().unwrap(), key, 0, None)
            .unwrap()
            .unwrap();
        assert!(
            matches!(events.last(), Some(ExecControlPayload::ExecutionReleased(e)) if json!(e.start_id) == a["operation_id"])
        );
        for other in [("other", key.1), (OWNER, "other")] {
            assert!(streams::batch(db.begin_read().unwrap(), other, 0, None)
                .unwrap()
                .unwrap()
                .is_empty());
        }
        let tx = db.begin_write().unwrap();
        for _ in events.len() as u64..=streams::HISTORY {
            publish_event(&tx, key, events[0].clone()).unwrap();
        }
        tx.commit().unwrap();
        let tx = db.begin_read().unwrap();
        use redb::ReadableTableMetadata;
        let history = tx.open_table(EVENTS).unwrap();
        assert_eq!(history.len().unwrap(), streams::HISTORY);
        eprintln!(
            "redb history stored_bytes={}",
            history.stats().unwrap().stored_bytes()
        );
        assert!(tx
            .open_table(EVENTS)
            .unwrap()
            .get((key.0, key.1, 1))
            .unwrap()
            .is_none());
        assert_eq!(
            streams::batch(tx, key, streams::HISTORY, None)
                .unwrap()
                .unwrap(),
            events[..1]
        );
    }
    let gap = f.call(
        "agent.exec.watch",
        json!({"scope":f.scope,"after_cursor":"0"}),
    );
    assert_eq!(gap["error"]["data"]["details"]["reason"], "cursor_gap");
    assert_eq!(gap["error"]["data"]["details"]["outcome"], "unknown");
    let snapshot = f.call("agent.exec.list_unsettled", json!({"scope":f.scope}));
    assert_eq!(
        snapshot["result"]["snapshot_cursor"],
        (streams::HISTORY + 1).to_string()
    );
    assert_eq!(f.request("get_a")["result"]["execution"]["released"], true);
}

#[test]
fn commit_failure_lost_response_and_restart_never_reinvoke() {
    let mut f = Fixture::new();
    ABORT_BEFORE_COMMIT.set(true);
    let failure = f.request("cancel_a");
    assert_eq!(
        failure["error"]["data"]["details"]["reason"],
        "storage_unavailable"
    );
    assert_eq!(
        f.request("get_a")["error"]["data"]["details"]["reason"],
        "not_found"
    );
    let accepted = f.request("start_a");
    assert_eq!(f.request("start_a"), accepted);
    assert_eq!(f.pending.len(), 1);
    assert!(f
        .change("start_a", |s| s.phase = ExecPhase::Invoking)
        .unwrap());
    f.reopen(false);
    f.acquire();
    let recovered = f.request("get_a");
    let state = &recovered["result"]["execution"];
    assert_eq!(state["phase"], "unknown");
    assert_eq!(state["effects"], "unknown");
    let snapshot = f.call(
        "agent.exec.inspect_session",
        json!({"scope":f.scope,"binding":state["binding"]}),
    );
    assert_eq!(snapshot["result"]["healthy"], false);
    assert_eq!(snapshot["result"]["active_start_id"], state["start_id"]);
    assert_eq!(state["released"], false);
    assert_eq!(
        f.request("start_b")["error"]["data"]["details"]["reason"],
        "session_busy"
    );
    assert_eq!(
        f.request("start_a")["error"]["data"]["details"]["reason"],
        "operation_conflict"
    );
    assert_eq!(
        f.request("cancel_a")["result"]["value"]["disposition"],
        "requested"
    );
    assert!(!f
        .change("start_a", |s| s.phase = ExecPhase::Invoking)
        .unwrap());
    assert_eq!(f.request("get_a")["result"]["execution"]["released"], false);
}

#[cfg(target_os = "linux")]
#[test]
fn failed_redb_writes_do_not_launch_or_release() {
    use redb::backends::FileBackend;
    use std::io;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    #[derive(Debug)]
    struct Fault(FileBackend, Arc<AtomicBool>);
    impl redb::StorageBackend for Fault {
        fn len(&self) -> io::Result<u64> {
            self.0.len()
        }
        fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
            self.0.read(offset, len)
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            self.0.set_len(len)
        }
        fn sync_data(&self, eventual: bool) -> io::Result<()> {
            self.0.sync_data(eventual)
        }
        fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
            if self.1.swap(false, Ordering::SeqCst) {
                return Err(io::Error::from_raw_os_error(nix::libc::ENOSPC));
            }
            self.0.write(offset, data)
        }
    }

    for stage in ["start", "terminal", "release"] {
        let mut f = Fixture::new();
        let armed = Arc::new(AtomicBool::new(false));
        {
            let mut inner = f.store.inner.lock().unwrap();
            inner.db.take();
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(f.dir.path().join("worker_sessions.redb"))
                .unwrap();
            let backend = Fault(FileBackend::new(file).unwrap(), armed.clone());
            inner.db = Some(Database::builder().create_with_backend(backend).unwrap());
        }
        if stage != "start" {
            f.request("start_a");
            f.prompt("start_a");
            if stage == "release" {
                assert!(f.finish("start_a"));
            }
        }
        armed.store(true, Ordering::SeqCst);
        if stage == "start" {
            let error = &f.request("start_a")["error"]["data"]["details"];
            assert_eq!(error["reason"], "storage_unavailable");
            assert_eq!(error["outcome"], "unknown");
            assert!(f.pending.is_empty() && f.prompts.is_empty());
        } else {
            f.change("start_a", |s| {
                if stage == "release" {
                    s.released = true;
                } else {
                    s.phase = ExecPhase::Finished;
                    s.stop_reason = Some(ExecStopReason::Completed);
                    s.effects = ExecEffects::Confirmed;
                }
            })
            .unwrap_err();
        }
        assert!(!armed.load(Ordering::SeqCst));
        f.reopen(false);
        f.acquire();
        let reply = f.request("get_a");
        if stage == "start" {
            assert!(f.claimed().is_none());
            assert_eq!(reply["error"]["data"]["details"]["reason"], "not_found");
            assert_eq!(f.request("start_a")["result"]["status"], "accepted");
            assert_eq!(f.pending.len(), 1);
        } else {
            let s = &reply["result"]["execution"];
            assert_eq!(s["phase"], "unknown");
            assert_eq!(s["released"], false);
            assert_eq!(f.claimed().as_deref(), s["start_id"].as_str());
            assert_eq!(
                f.request("start_b")["error"]["data"]["details"]["reason"],
                "session_busy"
            );
            assert_eq!(f.prompts.len(), 1);
            if stage == "release" {
                assert_eq!(s["stop_reason"], "completed");
                assert_eq!(s["effects"], "confirmed");
            } else {
                assert!(s["stop_reason"].is_null());
                assert_eq!(s["effects"], "unknown");
            }
        }
    }
}

#[test]
fn aborted_terminal_and_release_keep_the_original_claim() {
    let mut f = Fixture::new();
    f.request("start_a");
    f.prompt("start_a");
    let id = parse(&f.requests["start_a"]["params"]["operation_id"]).unwrap();
    for release in [false, true] {
        {
            let inner = f.store.inner.lock().unwrap();
            let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
            assert!(transition(&tx, (OWNER, f.domain()), &id, None, None, |s| {
                if release {
                    s.released = true;
                } else {
                    s.phase = ExecPhase::Finished;
                    s.stop_reason = Some(ExecStopReason::Completed);
                }
            })
            .unwrap());
            tx.abort().unwrap();
        }
        let state = &f.request("get_a")["result"]["execution"];
        assert_eq!(state["released"], false);
        assert_eq!(state["phase"], if release { "finished" } else { "running" });
        assert!(f.claimed().is_some());
        if release {
            assert!(f.release("start_a"));
        } else {
            assert!(f.finish("start_a"));
        }
    }
    f.reopen(false);
    f.acquire();
    assert!(f.claimed().is_none());
    assert_eq!(f.request("get_a")["result"]["execution"]["released"], true);
    assert_eq!(f.prompts.len(), 1);
}

#[test]
fn recovery_releases_only_proven_unspawned_starts_and_rolls_back_atomically() {
    for legacy in [false, true] {
        let mut f = Fixture::new();
        f.request("start_a");
        let id = f.pending[0].operation_id.clone();
        {
            let inner = f.store.inner.lock().unwrap();
            let db = inner.db.as_ref().unwrap();
            let tx = db.begin_write().unwrap();
            if legacy {
                let mut raw = json!(load(&tx, (OWNER, f.domain()), &id).unwrap().unwrap());
                raw.as_object_mut().unwrap().remove("before_spawn");
                tx.open_table(OPERATIONS)
                    .unwrap()
                    .insert(
                        (OWNER, f.domain(), id.as_str()),
                        serde_json::to_vec(&raw).unwrap().as_slice(),
                    )
                    .unwrap();
                tx.commit().unwrap();
            } else {
                recover(&tx).unwrap();
                assert!(tx
                    .open_table(CLAIMS)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .next()
                    .is_none());
                tx.abort().unwrap();
            }
        }
        assert!(f.claimed().is_some());
        f.reopen(false);
        f.acquire();
        let s = &f.request("get_a")["result"]["execution"];
        assert_eq!(s["released"], !legacy);
        assert_eq!(f.claimed().is_some(), legacy);
        if legacy {
            assert_eq!(s["phase"], "unknown");
        } else {
            assert_eq!(s["stop_reason"], "interrupted");
            assert_eq!(s["effects"], "none");
            assert!(f.request("start_b").get("result").is_some());
        }
        assert!(f.prompts.is_empty());
    }
}

#[tokio::test]
async fn managed_spawning_log_starts_only_after_commit_and_lost_output_is_unknown() {
    use crate::harness::{
        acp::AcpHarness,
        event_log::{TurnEventLog, TurnEventLogSink},
        manager::HarnessManager,
        permission::{CompositePermissionBroker, PendingPermissionRegistry},
        TurnRequest,
    };
    use std::sync::{Arc, Mutex, RwLock};

    for admitted in [false, true] {
        let mut f = Fixture::new();
        let accepted = f.request("start_a");
        let turn: ExecId = parse(&accepted["result"]["value"]["turn_id"]).unwrap();
        let run = Execution::new(f.store.clone(), OWNER, &f.pending[0], turn.clone());
        let id = run.key.2.clone();
        let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![f.dir.path().into()],
            vec![],
            vec![],
        )));
        let manager =
            HarnessManager::new(MACHINE.into(), &WorkerConfig::default(), sandbox.clone());
        // Simulate a crash at the first real log append: no subsequent receipt can commit.
        let store = f.store.clone();
        let log = TurnEventLog::managed(
            65536,
            Arc::new(move |delta| {
                if delta > 0 {
                    store.inner.lock().unwrap().db.take();
                }
            }),
        );
        if admitted {
            let mut active = Active::new(
                manager.reserve_execution(None, false).unwrap(),
                run.cancel.clone(),
            );
            active.output = Arc::downgrade(&log);
            let mut inner = f.store.inner.lock().unwrap();
            inner.control.active.insert(run.key.clone(), active);
        }
        let permissions = CompositePermissionBroker::new(
            sandbox,
            AgentAccessLevel::ReadOnly,
            ApprovalMode::Policy,
            1000,
            TurnEventLogSink::new(log.clone(), None),
            PendingPermissionRegistry::new(),
            Arc::new(Mutex::new(Vec::new())),
            None,
        );
        let req = TurnRequest {
            turn_id: turn.as_str().to_owned(),
            session_id: f.pending[0].binding.session_id.as_str().to_owned(),
            native_session_id: None,
            prompt: vec![],
            cwd: f.dir.path().to_owned(),
            extra_dirs: vec![],
            model: None,
            effort: None,
            mode: None,
            config_overrides: Default::default(),
            access: AgentAccessLevel::ReadOnly,
            env: Default::default(),
            mcp_servers: vec![],
            resume_replay: AgentResumeReplayMode::None,
        };
        let launcher = f.dir.path().join("missing-launcher");
        let profile = AgentProfileConfig {
            binary: Some(launcher.display().to_string()),
            ..Default::default()
        };
        AcpHarness::new("pi".into(), profile, 1, 1, 1024)
            .run_managed(
                launcher,
                req,
                run,
                log.clone(),
                permissions,
                Duration::from_secs(5),
            )
            .await;
        assert_eq!(log.latest_seq(), u64::from(admitted));
        if admitted {
            let first = log.next_output(0).await.unwrap().unwrap();
            assert!(matches!(
                first.event,
                AgentTurnStreamEvent::PhaseChanged {
                    phase: AgentTurnPhase::Spawning,
                    ..
                }
            ));
        }
        drop(log);
        f.reopen(false);
        f.acquire();
        f.session = Some(crate::session::tests::test_session_handle());
        let attached = f.call(
            "agent.exec.output_attach",
            json!({"scope": f.scope, "start_id": id, "after_seq": "0"}),
        );
        assert_eq!(attached["result"]["last_seq"], "0", "{attached}");
        assert_eq!(attached["result"]["truncated"], admitted, "{attached}");
        let inner = f.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
        let record = load(&tx, (OWNER, f.domain()), &id).unwrap().unwrap();
        assert_eq!(record.before_spawn, !admitted);
        let (state, tail_unknown) = record.output_state().unwrap();
        assert_eq!(state.last_seq, 0.into());
        assert_eq!(tail_unknown, admitted);
    }
}

#[test]
fn restart_keeps_known_output_end_for_unspawned_and_live_interrupted_turns() {
    for spawned in [false, true] {
        let mut f = Fixture::new();
        let accepted = f.request("start_a");
        let id = &accepted["result"]["operation_id"];
        if spawned {
            f.edit_record(id, |r| r["before_spawn"] = json!(false));
            f.prompt("start_a");
            assert!(f
                .change("start_a", |s| {
                    s.phase = ExecPhase::Finished;
                    s.stop_reason = Some(ExecStopReason::Interrupted);
                    s.last_seq = 7.into();
                })
                .unwrap());
            assert!(f.release("start_a"));
        }
        f.reopen(false);
        let inner = f.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
        let record = load(&tx, (OWNER, f.domain()), &parse(id).unwrap())
            .unwrap()
            .unwrap();
        let (state, tail_unknown) = record.output_state().unwrap();
        assert_eq!(state.stop_reason, Some(ExecStopReason::Interrupted));
        assert_eq!(state.last_seq, if spawned { 7.into() } else { 0.into() });
        assert!(!tail_unknown);
    }
}

#[test]
fn emergency_source_and_disposition_survive_restart_without_overwriting_target() {
    for (prior, disposition) in [
        ("none", "prevented"),
        ("cancel", "requested"),
        ("finished", "already_finished"),
    ] {
        let mut f = Fixture::new();
        if prior != "none" {
            f.request("start_a");
            f.prompt("start_a");
            if prior == "cancel" {
                f.request("cancel_a");
            } else {
                assert!(f.finish("start_a"));
                assert!(f.release("start_a"));
            }
        }
        let mut stop = f.prepare("cancel_a")["params"].clone();
        stop["operation_id"] = json!(new_exec_id());
        stop["reason"] = json!("emergency");
        ABORT_BEFORE_COMMIT.set(true);
        let err = f.call("agent.exec.cancel", stop.clone());
        let details = &err["error"]["data"]["details"];
        assert_eq!(details["reason"], "storage_unavailable");
        assert_eq!(details["outcome"], "unknown");
        let result = f.call("agent.exec.cancel", stop.clone());
        assert_eq!(result["result"]["value"]["disposition"], disposition);
        f.reopen(false);
        f.acquire();
        let snapshot = f.call("agent.exec.list_unsettled", json!({"scope":f.scope}));
        let receipt = snapshot["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["operation_id"] == stop["operation_id"])
            .unwrap();
        assert_eq!(receipt["value"]["reason"], "emergency");
        assert_eq!(receipt["value"]["target_start_id"], stop["target_start_id"]);
        assert_eq!(receipt["value"]["disposition"], disposition);
        let target = &f.request("get_a")["result"];
        match prior {
            "none" => assert_eq!(target["value"]["reason"], "emergency"),
            "cancel" => assert_eq!(target["execution"]["cancel_reason"], "user_stop"),
            _ => assert_eq!(target["execution"]["stop_reason"], "completed"),
        }
    }
}

#[test]
fn draining_replays_open_and_persists_new_refusals() {
    let mut f = Fixture::new();
    let mut open = json!({"scope": f.scope, "window_id": f.window, "operation_id": new_exec_id(),
        "profile_id":"pi", "cwd":f.dir.path(), "access":"read_only", "extra_dirs":[], "mcp_servers":[]});
    let result = f.call("agent.exec.session_open", open.clone());
    assert_eq!(result["result"]["status"], "committed");
    f.draining = true;
    assert_eq!(f.call("agent.exec.session_open", open.clone()), result);
    open["operation_id"] = json!(new_exec_id());
    let denied = f.call("agent.exec.session_open", open.clone());
    assert_eq!(denied["error"]["data"]["details"]["reason"], "capacity");
    f.draining = false;
    assert_eq!(f.call("agent.exec.session_open", open), denied);
}

#[test]
fn snapshot_holds_terminal_claim_until_release_and_follows_new_owner() {
    let mut f = Fixture::new();
    let a = f.request("start_a")["result"].clone();
    let query = json!({"scope":f.scope, "binding":a["value"]["binding"]});
    let mut close = query.clone();
    close["window_id"] = f.window.clone();
    close["operation_id"] = json!(new_exec_id());
    f.prompt("start_a");
    assert!(f.finish("start_a"));
    let held = f.call("agent.exec.inspect_session", query.clone());
    assert_eq!(held["result"]["active_start_id"], a["operation_id"]);
    assert_eq!(held["result"]["execution"]["phase"], "finished");
    assert_eq!(held["result"]["cursor"], "4");
    let busy = f.call("agent.exec.session_close", close.clone());
    assert_eq!(busy["error"]["data"]["details"]["reason"], "session_busy");
    assert!(f.release("start_a"));
    assert_eq!(f.call("agent.exec.session_close", close), busy);
    let released = f.call("agent.exec.inspect_session", query.clone());
    assert!(released["result"].get("active_start_id").is_none());
    assert_eq!(released["result"]["execution"]["released"], true);
    assert_eq!(released["result"]["cursor"], "5");
    let b = f.request("start_b")["result"].clone();
    assert!(!f.release("start_a"));
    let current = f.call("agent.exec.inspect_session", query);
    assert_eq!(current["result"]["active_start_id"], b["operation_id"]);
    assert_eq!(
        current["result"]["execution"]["turn_id"],
        b["value"]["turn_id"]
    );
    assert!(f.finish("start_b"));
    assert!(f.release("start_b"));
}

#[test]
fn unsettled_pages_keep_the_original_snapshot_across_ack_and_new_start() {
    let mut f = Fixture::new();
    let mut cancel = f.prepare("cancel_a")["params"].clone();
    for i in 0..33 {
        // The ack target must be on page two, not an item the caller already saw.
        cancel["operation_id"] = if i == 32 {
            json!("ffffffff-ffff-4fff-bfff-ffffffffffff")
        } else {
            json!(new_exec_id())
        };
        cancel["target_start_id"] = json!(new_exec_id());
        assert!(f
            .call("agent.exec.cancel", cancel.clone())
            .get("result")
            .is_some());
    }
    let query = json!({"scope":f.scope});
    let first = f.call("agent.exec.list_unsettled", query.clone());
    let page = &first["result"];
    assert_eq!(page["items"].as_array().unwrap().len(), 64);
    assert_eq!(page["snapshot_cursor"], "0");
    let next = json!({"scope":f.scope, "page_token":page["next_page_token"]});
    let bad = f.call(
        "agent.exec.list_unsettled",
        json!({"scope":f.scope,"page_token":"invalid"}),
    );
    assert_eq!(bad["error"]["data"]["details"]["reason"], "cursor_gap");
    let a = f.request("start_a")["result"].clone();
    let ack = json!({"scope":f.scope,"operation_id":new_exec_id(),"window_id":f.window,"target_operation_id":cancel["operation_id"]});
    assert!(f.call("agent.exec.ack", ack).get("result").is_some());
    let second = f.call("agent.exec.list_unsettled", next.clone());
    let tail = &second["result"];
    assert_eq!(tail["snapshot_cursor"], "0");
    assert!(tail.get("next_page_token").is_none());
    let mut items = page["items"].as_array().unwrap().clone();
    items.extend_from_slice(tail["items"].as_array().unwrap());
    assert_eq!(items.len(), 67);
    assert!(items
        .windows(2)
        .all(|pair| pair[0]["operation_id"].as_str() < pair[1]["operation_id"].as_str()));
    assert!(items
        .iter()
        .any(|i| i["operation_id"] == cancel["operation_id"]));
    assert!(!items.iter().any(|i| i["operation_id"] == a["operation_id"]));
    let stale = f.call("agent.exec.list_unsettled", next);
    assert_eq!(stale["error"]["data"]["details"]["reason"], "cursor_gap");
    let new_page = f.call("agent.exec.list_unsettled", query);
    assert_eq!(new_page["result"]["snapshot_cursor"], "1");
    let token = &new_page["result"]["next_page_token"];
    assert!(token.is_string());
    f.now += Duration::from_secs(10);
    let renew = f.call(
        "agent.exec.control_renew",
        json!({"scope":f.scope, "request_id":new_exec_id()}),
    );
    assert!(renew.get("result").is_some());
    f.now += Duration::from_secs(20);
    f.store.sweep_exec_leases(f.now);
    let expired = f.call(
        "agent.exec.list_unsettled",
        json!({"scope":f.scope,"page_token":token}),
    );
    assert_eq!(expired["error"]["data"]["details"]["reason"], "cursor_gap");
    assert!(f.finish("start_a"));
    assert!(f.release("start_a"));
}

#[tokio::test]
async fn parameter_change_revokes_pending_reply_and_lease_timeout_blocks_tool_entry() {
    use crate::harness::manager::HarnessManager;
    use std::sync::{Arc, RwLock};
    let mut f = Fixture::new();
    let manager = HarnessManager::new(
        MACHINE.into(),
        &WorkerConfig::default(),
        Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![f.dir.path().into()],
            vec![],
            vec![],
        ))),
    );
    let a = f.request("start_a");
    let run = Execution::new(
        f.store.clone(),
        OWNER,
        &f.pending[0],
        parse(&a["result"]["value"]["turn_id"]).unwrap(),
    );
    f.store.inner.lock().unwrap().control.active.insert(
        run.key.clone(),
        Active::new(
            manager.reserve_execution(None, false).unwrap(),
            run.cancel.clone(),
        ),
    );
    assert!(run.enter("session/prompt", &Value::Null).await);
    let prompt = |input| {
        crate::harness::acp::mapper::parse_permission_request(
            "id".into(),
            input,
            &json!({"toolCall":{"toolCallId":"call","rawInput":input}}),
        )
    };
    let delayed = prompt(1);
    let old = run.register_tool(&prompt(2)).await.unwrap();
    let waiting = run.clone();
    let response = tokio::spawn(async move {
        waiting
            .ask(&old, "edit".into(), Duration::from_secs(5))
            .await
    });
    let query = json!({"scope":f.scope,"binding":a["result"]["value"]["binding"]});
    let pending = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let inspect = f.call("agent.exec.inspect_session", query.clone());
            if let Some(p) = inspect["result"]["pending_permissions"].get(0) {
                break p.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The earlier request reaches the transaction after the newer one is already pending.
    assert!(run.register_tool(&delayed).await.is_none());
    let inspect = f.call("agent.exec.inspect_session", query.clone());
    assert_eq!(inspect["result"]["pending_permissions"], json!([pending]));
    assert!(!response.is_finished());
    let new = run.register_tool(&prompt(3)).await.unwrap();
    assert!(!response.await.unwrap());
    let reply = json!({"scope":f.scope,"window_id":f.window,"operation_id":new_exec_id(),"start_id":pending["start_id"],"turn_id":pending["turn_id"],"permission_id":pending["permission_id"],"permission_revision":pending["permission_revision"],"decision":"allow"});
    assert_eq!(
        f.call("agent.exec.permission_reply", reply)["error"]["data"]["details"]["reason"],
        "permission_stale"
    );
    {
        let mut inner = f.store.inner.lock().unwrap();
        let lease = inner.control.leases.values_mut().next().unwrap();
        lease.expires = Instant::now() + Duration::from_millis(100);
        lease.expiry.send_replace(lease.expires);
    }
    assert!(!run.ask(&new, "edit".into(), Duration::from_secs(5)).await);
    assert!(!run.allow_tool(new, true).await);
    assert!(f.claimed().is_some());
    f.now += Duration::from_secs(31);
    f.acquire();
    assert_eq!(
        f.call(
            "agent.exec.inspect_session",
            json!({"scope":f.scope,"binding":query["binding"]})
        )["result"]["pending_permissions"],
        json!([])
    );
}

#[tokio::test]
async fn unknown_tree_keeps_workspace_and_capacity_across_restart_and_reload() {
    use crate::harness::manager::HarnessManager;
    use std::sync::{Arc, RwLock};
    let mut f = Fixture::new();
    let cfg = WorkerConfig {
        max_concurrent_agent_turns: 1,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        vec![f.dir.path().into()],
        vec![],
        vec![],
    )));
    let manager = HarnessManager::new(MACHINE.into(), &cfg, sandbox.clone());
    let open = f.call("agent.exec.session_open", json!({
        "scope": f.scope, "window_id": f.window, "operation_id": new_exec_id(),
        "profile_id":"pi", "cwd":f.dir.path(), "access":"workspace", "extra_dirs":[], "mcp_servers":[]
    }));
    let mut start = f.prepare("start_a")["params"].clone();
    start["access"] = json!("workspace");
    start["binding"] = open["result"]["value"]["binding"].clone();
    let accepted = f.call("agent.exec.start", start);
    let turn = parse(&accepted["result"]["value"]["turn_id"]).unwrap();
    let run = Execution::new(f.store.clone(), OWNER, &f.pending[0], turn);
    let scope = WriteScope::resolve(f.dir.path(), &[]).unwrap();
    let reservation = manager
        .reserve_execution(Some(scope.clone()), false)
        .unwrap();
    f.store.inner.lock().unwrap().control.active.insert(
        run.key.clone(),
        Active::new(reservation, run.cancel.clone()),
    );
    assert!(run.enter("session/prompt", &Value::Null).await);
    run.running(false).await.unwrap();
    let prompt = |received_seq, secret| {
        crate::harness::acp::mapper::parse_permission_request(
            "request".into(),
            received_seq,
            &json!({"toolCall":{"toolCallId":"sensitive-id","rawInput":secret}}),
        )
    };
    let old = run.register_tool(&prompt(1, "old-secret")).await.unwrap();
    let new = run.register_tool(&prompt(2, "new-secret")).await.unwrap();
    assert!(!run.allow_tool(old, true).await);
    assert!(
        !run.ask(&new, "edit".into(), Duration::from_millis(30))
            .await
    );
    assert!(!run.allow_tool(new, false).await);
    let auto = run
        .register_tool(&prompt(3, "policy-secret"))
        .await
        .unwrap();
    // Only the current revision may cross the external call boundary.
    assert!(run.allow_tool(auto, true).await);
    assert!(run
        .register_tool(&prompt(4, "policy-secret"))
        .await
        .is_none());
    {
        let inner = f.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
        let raw = json!(load(&tx, (OWNER, f.domain()), &run.key.2).unwrap().unwrap());
        let tool = raw["tools"].as_object().unwrap().values().next().unwrap();
        assert_eq!(tool["revision"], 3);
        assert_eq!(tool["entered"], true);
        assert!(!raw.to_string().contains("secret") && !raw.to_string().contains("sensitive-id"));
    }
    assert_eq!(
        f.request("get_a")["result"]["execution"]["phase"],
        "running"
    );
    assert!(run
        .finish(ExecStopReason::Completed, None, 1, true)
        .await
        .unwrap());
    run.settle(false).await.unwrap();
    let state = &f.request("get_a")["result"]["execution"];
    assert_eq!(state["phase"], "unknown");
    assert_eq!(state["released"], false);
    manager.update_config(&cfg);
    assert!(matches!(
        manager.reserve_execution(None, false),
        Err(Reason::Capacity)
    ));
    assert!(matches!(
        manager.reserve_execution(Some(scope.clone()), false),
        Err(Reason::WorkspaceBusy)
    ));
    drop(run);
    f.reopen(false);
    let manager = HarnessManager::new(MACHINE.into(), &cfg, sandbox);
    f.store.restore_reservations(&manager).unwrap();
    f.acquire();
    assert_eq!(
        f.request("cancel_a")["result"]["value"]["disposition"],
        "already_finished"
    );
    assert_eq!(f.request("get_a")["result"]["execution"]["released"], false);
    assert!(matches!(
        manager.reserve_execution(None, false),
        Err(Reason::Capacity)
    ));
    assert!(matches!(
        manager.reserve_execution(Some(scope), false),
        Err(Reason::WorkspaceBusy)
    ));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn orphan_recheck_needs_every_registration_and_commits_before_releasing() {
    use crate::harness::{acp::codec::AcpConn, manager::HarnessManager};
    use std::sync::{Arc, RwLock};
    for case in [
        "incomplete",
        "mixed",
        "boot",
        "namespace",
        "finished",
        "invoking",
    ] {
        let incomplete = case == "incomplete";
        let mut f = Fixture::new();
        let cfg = WorkerConfig {
            max_concurrent_agent_turns: 1,
            ..Default::default()
        };
        let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            vec![f.dir.path().into()],
            vec![],
            vec![],
        )));
        let manager = HarnessManager::new(MACHINE.into(), &cfg, sandbox);
        let accepted = f.request("start_a");
        let turn = parse(&accepted["result"]["value"]["turn_id"]).unwrap();
        let run = Execution::new(f.store.clone(), OWNER, &f.pending[0], turn);
        let reservation = manager.reserve_execution(None, false).unwrap();
        f.store.inner.lock().unwrap().control.active.insert(
            run.key.clone(),
            Active::new(reservation, run.cancel.clone()),
        );
        assert!(run.begin_spawn().await);
        let spawn = || {
            AcpConn::spawn(
                "/bin/sleep",
                &["60".into()],
                f.dir.path(),
                &Default::default(),
                vec![],
            )
            .unwrap()
        };
        if case == "mixed" {
            let previous = spawn();
            run.track(&previous).unwrap();
            assert!(previous.terminate_and_wait().await);
            assert!(run.begin_spawn().await);
        }
        let child = spawn();
        run.track(&child).unwrap();
        if case != "mixed" {
            assert!(child.terminate_and_wait().await);
        }
        if incomplete {
            // Crash during a v1 fallback, after the first group has definitely exited.
            assert!(run.begin_spawn().await);
        } else {
            f.prompt("start_a");
            if case != "invoking" {
                assert!(f.finish("start_a"));
            }
        }
        drop(run);
        if matches!(case, "boot" | "namespace") {
            f.edit_record(&accepted["result"]["operation_id"], |record| {
                let space = &mut record["groups"][0]["space"];
                space[case] = if case == "boot" {
                    json!(new_exec_id())
                } else {
                    json!(space[case].as_u64().unwrap() ^ 1)
                };
            });
        }
        if matches!(case, "finished" | "invoking") {
            let inner = f.store.inner.lock().unwrap();
            let tx = inner.db.as_ref().unwrap().begin_write().unwrap();
            recover(&tx).unwrap();
            assert!(tx
                .open_table(CLAIMS)
                .unwrap()
                .iter()
                .unwrap()
                .next()
                .is_none());
            tx.abort().unwrap();
            drop(inner);
            assert!(f.claimed().is_some());
        }
        f.reopen(false);
        f.store.restore_reservations(&manager).unwrap();
        f.acquire();
        if matches!(case, "finished" | "invoking") {
            let state = &f.request("get_a")["result"]["execution"];
            assert_eq!(state["released"], true);
            assert_eq!(
                state["stop_reason"],
                if case == "finished" {
                    "completed"
                } else {
                    "interrupted"
                }
            );
            assert_eq!(
                state["effects"],
                if case == "finished" {
                    "confirmed"
                } else {
                    "unknown"
                }
            );
            assert!(f.claimed().is_none());
            assert!(manager.reserve_execution(None, false).is_ok());
            continue;
        }
        if case != "mixed" {
            assert_eq!(
                f.request("get_a")["result"]["execution"]["phase"],
                "unknown"
            );
            assert_eq!(
                f.request("cancel_a")["result"]["value"]["disposition"],
                if incomplete {
                    "requested"
                } else {
                    "already_finished"
                }
            );
            assert!(f.claimed().is_some());
            assert_eq!(f.request("get_a")["result"]["execution"]["released"], false);
            assert!(matches!(
                manager.reserve_execution(None, false),
                Err(Reason::Capacity)
            ));
            continue;
        }
        assert_eq!(f.request("get_a")["result"]["execution"]["released"], false);
        let mut probe = f.prepare("cancel_a")["params"].clone();
        probe["operation_id"] = json!(new_exec_id());
        assert_eq!(
            f.call("agent.exec.cancel", probe)["result"]["value"]["disposition"],
            "already_finished"
        );
        assert!(f.claimed().is_some());
        assert!(child.terminate_and_wait().await);
        let mut wrong = f.prepare("cancel_a")["params"].clone();
        wrong["operation_id"] = json!(new_exec_id());
        wrong["binding"] = accepted["result"]["value"]["binding"].clone();
        wrong["binding"]["binding_generation"] = json!("2");
        assert_eq!(
            f.call("agent.exec.cancel", wrong)["error"]["data"]["details"]["reason"],
            "binding_conflict"
        );
        ABORT_BEFORE_COMMIT.set(true);
        assert_eq!(
            f.request("cancel_a")["error"]["data"]["details"]["reason"],
            "storage_unavailable"
        );
        assert_eq!(f.request("get_a")["result"]["execution"]["released"], false);
        assert!(f.claimed().is_some());
        assert!(matches!(
            manager.reserve_execution(None, false),
            Err(Reason::Capacity)
        ));
        let cancel = f.request("cancel_a");
        assert_eq!(cancel["result"]["value"]["disposition"], "already_finished");
        assert!(manager.reserve_execution(None, false).is_ok());
        let state = &f.request("get_a")["result"]["execution"];
        assert_eq!(state["stop_reason"], "completed");
        assert_eq!(state["effects"], "confirmed");
        assert_eq!(state["cancel_requested"], false);
        assert_eq!(state["released"], true);
        let b = f.request("start_b");
        assert_eq!(b["result"]["status"], "accepted");
        assert_eq!(f.request("cancel_a"), cancel);
        let mut late = f.prepare("cancel_a")["params"].clone();
        late["operation_id"] = json!(new_exec_id());
        assert_eq!(
            f.call("agent.exec.cancel", late)["result"]["value"]["disposition"],
            "already_finished"
        );
        assert_eq!(f.claimed().as_deref(), b["result"]["operation_id"].as_str());
        f.reopen(false);
        f.acquire();
        assert_eq!(f.request("get_a")["result"]["execution"], *state);
    }
}

#[test]
fn cancellation_precedes_prompt_and_ack_waits_for_release() {
    let mut f = Fixture::new();
    let accepted = f.request("start_a");
    let mut bad = f.prepare("cancel_a")["params"].clone();
    bad["operation_id"] = json!(new_exec_id());
    bad["binding"] = accepted["result"]["value"]["binding"].clone();
    bad["binding"]["binding_generation"] = json!("99");
    assert_eq!(
        f.call("agent.exec.cancel", bad)["error"]["data"]["details"]["reason"],
        "binding_conflict"
    );
    assert_eq!(
        f.request("get_a")["result"]["execution"]["cancel_requested"],
        false
    );
    assert_eq!(
        f.request("cancel_a")["result"]["value"]["disposition"],
        "requested"
    );
    f.prompt("start_a");
    assert!(f.prompts.is_empty());
    assert!(f.finish("start_a"));
    let mut ack = json!({"scope":f.scope,"operation_id":new_exec_id(),"window_id":f.window,"target_operation_id":accepted["result"]["operation_id"]});
    assert_eq!(
        f.call("agent.exec.ack", ack.clone())["error"]["data"]["details"]["reason"],
        "execution_unknown"
    );
    assert!(f.release("start_a"));
    ack["operation_id"] = json!(new_exec_id());
    assert_eq!(
        f.call("agent.exec.ack", ack)["result"]["value"]["acknowledged"],
        true
    );
    f.store.sweep_exec_leases(f.now);
    assert_eq!(f.request("start_a"), accepted);
    f.now += Duration::from_secs(31);
    f.store.sweep_exec_leases(f.now);
    {
        let inner = f.store.inner.lock().unwrap();
        let tx = inner.db.as_ref().unwrap().begin_read().unwrap();
        let key = (
            OWNER,
            f.domain(),
            accepted["result"]["operation_id"].as_str().unwrap(),
        );
        assert!(tx
            .open_table(OPERATIONS)
            .unwrap()
            .get(key)
            .unwrap()
            .is_none());
        assert!(tx.open_table(RETIRED).unwrap().get(key).unwrap().is_some());
    }
    f.acquire();
    f.ctx.principal.roles = vec!["member".into()];
    f.ctx.principal.allowed_agent_profiles = Some(vec!["pi".into()]);
    let watch = f.call(
        "agent.exec.watch",
        json!({"scope": f.scope, "after_cursor":"0"}),
    );
    assert_eq!(watch["error"]["data"]["details"]["reason"], "cursor_gap");
    assert_eq!(
        f.request("get_a")["error"]["data"]["details"]["reason"],
        "receipt_retired"
    );
    assert_eq!(
        f.request("start_a")["error"]["data"]["details"]["reason"],
        "receipt_retired"
    );
}
