//! End-to-end tests for Cloud / Worker architecture:
//! - Phase 2: Worker offline `LocalEventRing` (`events.poll`), `AgentDiscovery`, local `agent.*` facade
//! - Phase 3: `machine.register_tunnel` bidirectional Adopt (terminals + sessions + agent_profiles)
//! - Phase 4: Multi-user `owner_user_id` cross-device access, `machine_id` anti-hijack, `machine_selector`

use serde_json::json;
use sheepcote_core::config::{AgentProfileConfig, BootstrapPrincipal, CloudConfig, WorkerConfig};
use sheepcote_core::ports::{
    CallContext, InMemoryTransport, PrincipalRecord, RpcDispatcher, SessionAcceptor, TransportKind,
};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentHarnessCapabilities, AgentProfileInfo, AgentProfileSource,
    AgentSessionListResult, AgentSessionRecord, AgentSessionState, EventPayload, EventsPollResult,
    FeatureFlag, MachineListResult, MachineRegisterTunnelResult, MachineSelector, TerminalSummary,
    WorkerSessionSummary,
};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcRequest};
use sheepcote_runtime::harness::acp::presets::discover_acp_profiles;
use sheepcote_runtime::{
    spawn_framed_session, CloudRuntime, SessionConfig, SessionHandler, WorkerRuntime,
};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

#[path = "cloud_worker_architecture/exec.rs"]
mod exec;

struct NoopHandler;
#[async_trait::async_trait]
impl SessionHandler for NoopHandler {
    async fn handle_request(
        &self,
        _session: sheepcote_runtime::SessionHandle,
        req: RpcRequest,
    ) -> sheepcote_proto::rpc::RpcResponse {
        sheepcote_proto::rpc::RpcResponse::ok(req.id, json!({}))
    }
}

#[tokio::test]
async fn exec_v1_fails_closed_on_worker_and_cloud() {
    let dir = tempfile::tempdir().unwrap();
    let worker = WorkerRuntime::new(
        "test-worker".into(),
        WorkerConfig {
            agent_profiles: BTreeMap::from([(
                "pi".into(),
                AgentProfileConfig {
                    preset: Some("pi".into()),
                    ..Default::default()
                },
            )]),
            state_dir: dir.path().join("worker"),
            machine_allowed_roots: vec![dir.path().to_path_buf()],
            ..WorkerConfig::default()
        },
        None,
    )
    .unwrap();
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().join("cloud"),
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);
    let cases: serde_json::Value = serde_json::from_str(include_str!(
        "../../sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json"
    ))
    .unwrap();
    let requests = &cases["requests"];
    let discover = |machine, profile| {
        RpcRequest::new(
            RpcId::Number(1),
            "agent.exec.capabilities",
            json!({"machine_id": machine, "profile_id": profile}),
        )
    };
    let request = discover("test-worker", "pi");
    let response = worker.dispatch(&ctx, request.clone()).await;
    let caps: sheepcote_proto::methods::ExecCapabilitiesResult =
        serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(json!(caps.protocol), cases["protocol"]);
    assert_eq!(caps.machine_id, "test-worker");
    assert!(caps.features.is_empty());
    assert_eq!((caps.lease_ms, caps.window_ms), (30_000, 30_000));
    assert_eq!(
        cloud
            .dispatch(&ctx, request.clone())
            .await
            .error
            .unwrap()
            .kind(),
        ErrorKind::UnsupportedMode
    );
    for bad in [discover("other", "pi"), discover("test-worker", "other")] {
        assert_eq!(
            worker.dispatch(&ctx, bad).await.error.unwrap().kind(),
            ErrorKind::NotFound
        );
    }
    let mut denied = ctx.clone();
    denied.principal.roles = vec!["member".into()];
    denied.principal.allowed_agent_profiles = Some(vec![]);
    assert_eq!(
        worker
            .dispatch(&denied, request)
            .await
            .error
            .unwrap()
            .kind(),
        ErrorKind::Forbidden
    );
    for (method, params) in [
        ("agent.exec.start", requests["start_a"]["params"].clone()),
        ("agent.exec.cancel", requests["cancel_a"]["params"].clone()),
    ] {
        let request = RpcRequest::new(RpcId::Number(42), method, params.clone());
        for (response, kind, reason) in [
            (
                worker.dispatch(&ctx, request.clone()).await,
                ErrorKind::Forbidden,
                "access_denied",
            ),
            (
                cloud.dispatch(&ctx, request).await,
                ErrorKind::UnsupportedMode,
                "unsupported",
            ),
        ] {
            assert_eq!(response.id, Some(RpcId::Number(42)));
            assert!(response.result.is_none());
            let error = response.error.unwrap();
            assert_eq!(error.kind(), kind);
            let details = error.data.unwrap().details.unwrap();
            assert_eq!(details["reason"], reason);
            assert_eq!(details["outcome"], "unknown");
            for key in ["operation_id", "target_start_id"] {
                assert_eq!(details.get(key), params.get(key));
            }
        }
    }
}

#[tokio::test]
async fn worker_offline_local_agent_facade_and_event_ring_poll() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = WorkerConfig {
        state_dir: dir.path().join("worker"),
        machine_allowed_roots: vec![dir.path().to_path_buf()],
        ..WorkerConfig::default()
    };
    let worker = WorkerRuntime::new("m_offline_1".into(), cfg.clone(), None).unwrap();
    let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);

    // 1. Offline `agent.profile_list` works directly on WorkerRuntime without Cloud
    let resp = worker
        .dispatch(
            &ctx,
            RpcRequest::new(RpcId::Number(1), "agent.profile_list", json!({})),
        )
        .await;
    assert!(
        resp.error.is_none(),
        "profile_list failed: {:?}",
        resp.error
    );

    // 2. Offline `agent.session_open` / `session_get` / `session_list`
    let open_resp = worker
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(2),
                "agent.session_open",
                json!({ "profile_id": "pi", "cwd": dir.path().to_str().unwrap() }),
            ),
        )
        .await;
    assert!(
        open_resp.error.is_none(),
        "session_open failed: {:?}",
        open_resp.error
    );
    let opened: AgentSessionRecord = serde_json::from_value(open_resp.result.unwrap()).unwrap();
    assert_eq!(opened.machine_id, "m_offline_1");
    assert_eq!(opened.state, AgentSessionState::Active);

    let list_resp = worker
        .dispatch(
            &ctx,
            RpcRequest::new(RpcId::Number(3), "agent.session_list", json!({})),
        )
        .await;
    let listed: AgentSessionListResult = serde_json::from_value(list_resp.result.unwrap()).unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].session_id, opened.session_id);

    // 3. `events.poll` returns valid cursor and `ResyncRequired` on mismatched epoch
    let tail_resp = worker
        .dispatch(
            &ctx,
            RpcRequest::new(RpcId::Number(4), "events.poll", json!({})),
        )
        .await;
    let tail: EventsPollResult = serde_json::from_value(tail_resp.result.unwrap()).unwrap();
    assert!(tail.events.is_empty());
    assert!(tail.next_cursor.epoch_id.starts_with("wep_"));

    let bad_epoch_resp = worker
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(5),
                "events.poll",
                json!({ "cursor": { "epoch_id": "stale_epoch", "seq": 0 } }),
            ),
        )
        .await;
    let resync: EventsPollResult = serde_json::from_value(bad_epoch_resp.result.unwrap()).unwrap();
    assert_eq!(resync.events.len(), 1);
    assert!(matches!(
        resync.events[0].payload,
        EventPayload::ResyncRequired { .. }
    ));

    worker.shutdown();
    drop(worker);

    // 4. Persisted sessions survive WorkerRuntime restart via worker_sessions.redb
    let worker2 = WorkerRuntime::new("m_offline_1".into(), cfg.clone(), None).unwrap();
    let get_resp = worker2
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(6),
                "agent.session_get",
                json!({ "session_id": opened.session_id }),
            ),
        )
        .await;
    assert!(
        get_resp.error.is_none(),
        "session_get after restart failed: {:?}",
        get_resp.error
    );
    let recovered: AgentSessionRecord = serde_json::from_value(get_resp.result.unwrap()).unwrap();
    assert_eq!(recovered.session_id, opened.session_id);
    assert_eq!(recovered.profile_id, "pi");
    assert_eq!(recovered.state, AgentSessionState::Active);
    assert_eq!(worker2.active_local_sessions().len(), 1);

    let close_resp = worker2
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(7),
                "agent.session_close",
                json!({ "session_id": opened.session_id }),
            ),
        )
        .await;
    assert!(
        close_resp.error.is_none(),
        "session_close failed: {:?}",
        close_resp.error
    );
    worker2.shutdown();
    drop(worker2);

    let worker3 = WorkerRuntime::new("m_offline_1".into(), cfg, None).unwrap();
    let get_closed = worker3
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(8),
                "agent.session_get",
                json!({ "session_id": opened.session_id }),
            ),
        )
        .await;
    let closed_rec: AgentSessionRecord =
        serde_json::from_value(get_closed.result.unwrap()).unwrap();
    assert_eq!(closed_rec.state, AgentSessionState::Closed);
    assert!(worker3.active_local_sessions().is_empty());
    worker3.shutdown();
}

#[cfg(unix)]
#[tokio::test]
async fn agent_discovery_finds_extra_dir_binary_and_respects_configured_precedence() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fake_pi = bin_dir.join("pi-acp");
    std::fs::write(&fake_pi, "#!/bin/sh\necho 'pi-acp 1.2.3'\n").unwrap();
    std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

    // 1. Discovers pi-acp from extra_dirs even with empty PATH
    let found =
        discover_acp_profiles(&HashSet::new(), Some(""), std::slice::from_ref(&bin_dir)).await;
    let pi = found
        .iter()
        .find(|(id, _, _)| id == "pi")
        .expect("pi should be discovered");
    assert_eq!(pi.2.source, AgentProfileSource::AutoDiscovered);
    assert_eq!(pi.2.version.as_deref(), Some("pi-acp 1.2.3"));
    assert_eq!(pi.1.max_access, AgentAccessLevel::Workspace);
    assert!(
        pi.1.inbox_bridge.is_none(),
        "auto-discovered agents must never auto-enable inbox_bridge"
    );

    // 2. Configured profile ID takes precedence (skipped from auto-discovery)
    let mut configured = HashSet::new();
    configured.insert("pi".to_string());
    let found_after = discover_acp_profiles(&configured, Some(""), &[bin_dir]).await;
    assert!(!found_after.iter().any(|(id, _, _)| id == "pi"));
}

#[tokio::test]
async fn cloud_adopt_cross_device_isolation_anti_hijack_and_machine_selector() {
    let dir = tempfile::tempdir().unwrap();
    let mk_principal =
        |id: &str, owner: &str, role: &str, machines: Vec<String>| BootstrapPrincipal {
            id: id.into(),
            owner_user_id: Some(owner.into()),
            roles: vec![role.into()],
            pubkey_fingerprints: vec![],
            cert_sha256_fingerprints: vec![],
            token_hashes: vec![],
            allowed_methods: vec!["*".into()],
            allowed_namespaces: BTreeMap::new(),
            allowed_machines: machines,
            allowed_agent_profiles: None,
        };

    let alice_dev = mk_principal("dev_alice", "usr_alice", "node", vec!["m_alice_mac".into()]);
    let alice_web = mk_principal("web_alice", "usr_alice", "member", vec!["*".into()]);
    let bob_dev = mk_principal("dev_bob", "usr_bob", "node", vec!["*".into()]);
    let bob_web = mk_principal("web_bob", "usr_bob", "member", vec!["*".into()]);

    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().join("cloud"),
            bootstrap_principals: vec![
                alice_dev.clone(),
                alice_web.clone(),
                bob_dev.clone(),
                bob_web.clone(),
            ],
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    // Connect Alice's device tunnel and report offline terminal + session + agent profile
    let (cloud_side_a, dev_side_a) = InMemoryTransport::pair(
        TransportKind::WebSocketReverseTunnel,
        TransportKind::WebSocketReverseTunnel,
        64,
    );
    cloud
        .accept_session(PrincipalRecord::from(alice_dev.clone()), cloud_side_a)
        .await;
    let dev_a_sess = spawn_framed_session(
        PrincipalRecord::from(alice_dev.clone()),
        dev_side_a,
        Arc::new(NoopHandler),
        sheepcote_runtime::SessionRegistry::new(),
        SessionConfig::client_default(),
    );

    let reg_resp = dev_a_sess
        .call_rpc(
            "machine.register_tunnel",
            json!({
                "machine_id": "m_alice_mac",
                "os": "macos",
                "arch": "aarch64",
                "labels": { "env": "dev" },
                "capabilities": [FeatureFlag::FramedBinary],
                "agent_profiles": [AgentProfileInfo {
                    profile_id: "claude".into(),
                    kind: "acp".into(),
                    display_name: Some("Claude Code (ACP)".into()),
                    preset: Some("claude".into()),
                    source: AgentProfileSource::AutoDiscovered,
                    auth_status: sheepcote_proto::methods::AgentAuthStatus::Ready,
                    bin_path: Some("/opt/homebrew/bin/claude-code-acp".into()),
                    max_access: AgentAccessLevel::Workspace,
                    default_model: None,
                    mcp_refs: vec![],
                    available: true,
                    version: Some("1.0.0".into()),
                    available_models: None,
                    available_commands: None,
                    capabilities: AgentHarnessCapabilities::default(),
                }],
                "active_terminals": [TerminalSummary {
                    terminal_id: "term_offline_1".into(),
                    labels: BTreeMap::from([("pane".into(), "main".into())]),
                }],
                "active_sessions": [WorkerSessionSummary {
                    session_id: "as_offline_1".into(),
                    profile_id: "claude".into(),
                    cwd: Some("/tmp".into()),
                    extra_dirs: vec![],
                    model: None,
                    access: AgentAccessLevel::Workspace,
                    native_session_id: Some("nat_1".into()),
                    labels: BTreeMap::new(),
                    active_turn_id: None,
                    active_turn_state: None,
                    created_at_ms: 1000,
                }]
            }),
        )
        .await
        .unwrap();
    assert!(
        reg_resp.error.is_none(),
        "register_tunnel failed: {:?}",
        reg_resp.error
    );
    let reg: MachineRegisterTunnelResult =
        serde_json::from_value(reg_resp.result.unwrap()).unwrap();
    assert!(reg.registered);
    assert_eq!(reg.adopted_terminal_ids, vec!["term_offline_1"]);
    assert_eq!(reg.adopted_session_ids, vec!["as_offline_1"]);

    // 1. Anti-hijack: Bob's device MUST be rejected when trying to register Alice's machine_id
    let (cloud_side_b, dev_side_b) = InMemoryTransport::pair(
        TransportKind::WebSocketReverseTunnel,
        TransportKind::WebSocketReverseTunnel,
        64,
    );
    cloud
        .accept_session(PrincipalRecord::from(bob_dev.clone()), cloud_side_b)
        .await;
    let dev_b_sess = spawn_framed_session(
        PrincipalRecord::from(bob_dev.clone()),
        dev_side_b,
        Arc::new(NoopHandler),
        sheepcote_runtime::SessionRegistry::new(),
        SessionConfig::client_default(),
    );
    let hijack_resp = dev_b_sess
        .call_rpc(
            "machine.register_tunnel",
            json!({
                "machine_id": "m_alice_mac",
                "os": "linux",
                "capabilities": [FeatureFlag::FramedBinary]
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        hijack_resp.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden),
        "cross-tenant machine_id hijack must be rejected"
    );

    // 2. Cross-device same-user access: Alice's browser sees Alice's adopted session & machine
    let alice_web_ctx =
        CallContext::new(PrincipalRecord::from(alice_web), TransportKind::HttpRpc, 10);
    let alice_sessions_resp = cloud
        .dispatch(
            &alice_web_ctx,
            RpcRequest::new(RpcId::Number(1), "agent.session_list", json!({})),
        )
        .await;
    let alice_sessions: AgentSessionListResult =
        serde_json::from_value(alice_sessions_resp.result.unwrap()).unwrap();
    assert_eq!(alice_sessions.items.len(), 1);
    assert_eq!(alice_sessions.items[0].session_id, "as_offline_1");

    // 3. Cross-tenant isolation: Bob's browser sees NEITHER Alice's adopted session NOR Alice's machine
    let bob_web_ctx = CallContext::new(PrincipalRecord::from(bob_web), TransportKind::HttpRpc, 11);
    let bob_sessions_resp = cloud
        .dispatch(
            &bob_web_ctx,
            RpcRequest::new(RpcId::Number(2), "agent.session_list", json!({})),
        )
        .await;
    let bob_sessions: AgentSessionListResult =
        serde_json::from_value(bob_sessions_resp.result.unwrap()).unwrap();
    assert!(bob_sessions.items.is_empty());

    let bob_machines_resp = cloud
        .dispatch(
            &bob_web_ctx,
            RpcRequest::new(RpcId::Number(3), "machine.list", json!({})),
        )
        .await;
    let bob_machines: MachineListResult =
        serde_json::from_value(bob_machines_resp.result.unwrap()).unwrap();
    assert!(bob_machines.items.is_empty());

    // 4. `machine_selector` routes Alice's `agent.session_open` by os + label + agent_profile
    let sel_resp = cloud
        .dispatch(
            &alice_web_ctx,
            RpcRequest::new(
                RpcId::Number(4),
                "agent.session_open",
                json!({
                    "profile_id": "claude",
                    "machine_selector": MachineSelector {
                        os: Some("macos".into()),
                        arch: Some("aarch64".into()),
                        labels: BTreeMap::from([("env".into(), "dev".into())]),
                        agent_profile: Some("claude".into()),
                        prefer_online: true,
                    }
                }),
            ),
        )
        .await;
    assert!(
        sel_resp.error.is_none(),
        "selector session_open failed: {:?}",
        sel_resp.error
    );
    let opened: AgentSessionRecord = serde_json::from_value(sel_resp.result.unwrap()).unwrap();
    assert_eq!(opened.machine_id, "m_alice_mac");

    cloud.shutdown();
}
