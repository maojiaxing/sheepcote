//! Comprehensive Phase 1, Phase 2, Phase 3, and real `pi-acp` integration tests for
//! Sheepcote Agent Harness & ACP multi-backend integration.

use async_trait::async_trait;
use serde_json::json;
use sheepcote_core::config::{
    AgentInboxBridgeConfig, AgentProfileConfig, BootstrapPrincipal, CloudConfig, WorkerConfig,
};
use sheepcote_core::ports::{
    CallContext, InMemoryTransport, PrincipalRecord, RpcDispatcher, SessionAcceptor,
    SessionTransport, TransportDialer, TransportKind,
};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentProfileListResult, AgentPromptBlock, AgentResumeReplayMode,
    AgentSessionRecord, AgentSubagentStatusResult, AgentTurnAttachResult, AgentTurnClientFrame,
    AgentTurnStartResult, AgentTurnState, AgentTurnStreamEnvelope, AgentTurnStreamEvent,
    ApprovalMode, EventPayload, FeatureFlag, InboxMessage, InboxState, McpServerSpec,
    NamespaceAccess,
};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcRequest, RpcResponse};
use sheepcote_runtime::harness::acp::AcpHarness;
use sheepcote_runtime::harness::event_log::{
    TurnEventLog, TurnEventLogSink, MAX_DELTA_CHUNK_BYTES, MAX_TOOL_FIELD_BYTES,
};
use sheepcote_runtime::harness::permission::{
    CompositePermissionBroker, PendingPermissionRegistry,
};
use sheepcote_runtime::harness::{
    ForkSessionRequest, Harness, HarnessError, HostBridges, ResolvedPromptBlock, TurnRequest,
};
use sheepcote_runtime::security::WorkerLocalSandbox;
use sheepcote_runtime::{
    spawn_framed_session, CloudRuntime, SessionConfig, SessionHandle, SessionHandler,
    SessionRegistry, WorkerRuntime,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

// Each warm writer needs its own root. The enclosing test TempDir removes them all.
fn independent_workspace(root: &Path) -> PathBuf {
    tempfile::tempdir_in(root).unwrap().keep()
}

struct DummyClientHandler;

#[async_trait]
impl SessionHandler for DummyClientHandler {
    async fn handle_request(&self, _session: SessionHandle, req: RpcRequest) -> RpcResponse {
        RpcResponse::ok(req.id, json!({}))
    }
}

/// Writes a full-featured Mock ACP v1 NDJSON server in Node.js for deterministic testing.
fn write_mock_acp_script(dir: &Path) -> PathBuf {
    let script = r#"#!/usr/bin/env node
const readline = require("readline");
const { spawn } = require("child_process");

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
let sessionCounter = 0;
let currentModel = "mock/model-a";
let currentThought = "medium";
let currentMode = "default";
let activePromptTimer = null;
let activePromptResolve = null;
let pendingReqId = 1000;
const pendingClientReqs = new Map();
let lastSessionMcpServers = [];

const SUPPORTS_FORK = process.env.MOCK_SUPPORTS_FORK !== "0";
const FAKE_FORK = process.env.MOCK_FAKE_FORK === "1";
const SUPPORTS_RESUME = process.env.MOCK_SUPPORTS_RESUME !== "0";
const RESUME_NOT_FOUND = process.env.MOCK_RESUME_NOT_FOUND === "1";
const IGNORE_CANCEL = process.env.MOCK_IGNORE_CANCEL === "1";
const STARTUP_BANNER = process.env.MOCK_STARTUP_BANNER || "pi-acp v0.0.35 banner";

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + "\n");
}

function requestClient(method, params) {
  const id = ++pendingReqId;
  return new Promise((resolve, reject) => {
    pendingClientReqs.set(id, { resolve, reject });
    send({ jsonrpc: "2.0", id, method, params });
  });
}

// Emit a non-JSON noise line on startup to verify stdout noise filtering
process.stdout.write("mock-acp-startup-noise-line\n");

rl.on("line", async (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let msg;
  try { msg = JSON.parse(trimmed); } catch { return; }

  // Response to our Agent->Client request
  if (!msg.method && msg.id !== undefined) {
    const p = pendingClientReqs.get(msg.id);
    if (p) {
      pendingClientReqs.delete(msg.id);
      if (msg.error) p.reject(msg.error);
      else p.resolve(msg.result);
    }
    return;
  }

  const { id, method, params } = msg;

  if (method === "initialize") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: 1,
        agentInfo: { name: "mock-acp", version: "1.2.3" },
        agentCapabilities: {
          loadSession: true,
          sessionCapabilities: {
            resume: SUPPORTS_RESUME ? {} : false,
            fork: SUPPORTS_FORK ? {} : false,
          },
          mcpCapabilities: { http: true, sse: false },
          promptCapabilities: { image: true, embeddedContext: false },
        },
      },
    });
    return;
  }

  if (method === "session/new") {
    lastSessionMcpServers = params.mcpServers || [];
    const sid = `native_${++sessionCounter}`;
    send({
      jsonrpc: "2.0",
      id,
      result: {
        sessionId: sid,
        models: {
          currentModelId: currentModel,
          availableModels: [
            { modelId: "mock/model-a", name: "Model A" },
            { modelId: "mock/model-b", name: "Model B" },
          ],
        },
        modes: {
          currentModeId: currentMode,
          availableModes: [
            { id: "default", name: "Default" },
            { id: "fast", name: "Fast" },
          ],
        },
        configOptions: [
          {
            id: "model",
            name: "Model",
            category: "model",
            currentValue: currentModel,
            options: [
              { value: "mock/model-a", name: "Model A" },
              { value: "mock/model-b", name: "Model B" },
            ],
          },
          {
            id: "thought_level",
            name: "Thought Level",
            category: "thought_level",
            currentValue: currentThought,
            options: [
              { value: "low", name: "Low" },
              { value: "medium", name: "Medium" },
              { value: "high", name: "High" },
            ],
          },
        ],
        _meta: { piAcp: { startupInfo: STARTUP_BANNER } },
      },
    });
    // Async startup banner tick (mimics pi-acp@0.0.35!)
    setImmediate(() => {
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: sid,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: STARTUP_BANNER },
          },
        },
      });
    });
    return;
  }

  if (method === "session/resume") {
    if (RESUME_NOT_FOUND) {
      send({ jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found" } });
      return;
    }
    send({
      jsonrpc: "2.0",
      id,
      result: { sessionId: params.sessionId },
    });
    return;
  }

  if (method === "session/load") {
    // Emit historical replay noise BEFORE responding (must be filtered out of turn final_text!)
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: params.sessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "HISTORICAL_REPLAY_NOISE" },
        },
      },
    });
    send({
      jsonrpc: "2.0",
      id,
      result: { sessionId: params.sessionId },
    });
    return;
  }

  if (method === "session/fork") {
    const newSid = FAKE_FORK ? params.sessionId : `forked_${++sessionCounter}`;
    send({
      jsonrpc: "2.0",
      id,
      result: { sessionId: newSid },
    });
    return;
  }

  if (method === "session/set_config_option") {
    if (params.configId === "model") currentModel = params.value;
    if (params.configId === "thought_level") currentThought = params.value;
    send({
      jsonrpc: "2.0",
      id,
      result: {
        configOptions: [
          { id: "model", name: "Model", category: "model", currentValue: currentModel, options: [] },
          { id: "thought_level", name: "Thought Level", category: "thought_level", currentValue: currentThought, options: [] },
        ],
      },
    });
    return;
  }

  if (method === "session/set_model") {
    currentModel = params.modelId;
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  if (method === "session/set_mode") {
    currentMode = params.modeId;
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  if (method === "session/cancel") {
    if (!IGNORE_CANCEL && activePromptResolve) {
      if (activePromptTimer) clearTimeout(activePromptTimer);
      const r = activePromptResolve;
      activePromptResolve = null;
      r("cancelled");
    }
    return;
  }

  if (method === "session/prompt") {
    const sid = params.sessionId;
    const blocks = params.prompt || [];
    const text = blocks.filter(b => b.type === "text").map(b => b.text).join("\n");
    const hasImage = blocks.some(b => b.type === "image");

    const updateCommands = availableCommands => send({
      jsonrpc: "2.0", method: "session/update",
      params: { sessionId: sid, update: { sessionUpdate: "available_commands_update", availableCommands } },
    });
    if (text === "hello-2") updateCommands([]);
    if (text === "hello-1") {
      updateCommands([
        { name: "review", source: "workspace" },
        { name: "session-tool", source: "mcp", kind: "mcp_prompt" },
        { name: "agent-only" },
      ]);
    }

    if (text.includes("CMD:HUGE")) {
      // Emit > 32 KiB UTF-8 delta + > 12 KiB tool output
      const hugeText = "中".repeat(15000); // 45,000 bytes
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: { sessionId: sid, update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "thinking..." } } },
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: sid,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "tc_huge",
            kind: "execute",
            title: "Huge command",
            status: "completed",
            rawOutput: "X".repeat(20000),
          },
        },
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: sid,
          update: { sessionUpdate: "plan", entries: [{ content: "step 1", status: "completed", priority: "high" }] },
        },
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: hugeText } } },
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: { sessionId: sid, update: { sessionUpdate: "usage_update", used: 1234, size: 128000 } },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    if (text.includes("CMD:PERM")) {
      updateCommands([{ name: "while-waiting", kind: "builtin" }]);
      try {
        const dec = await requestClient("session/request_permission", {
          sessionId: sid,
          toolCall: {
            toolCallId: "tc_perm_1",
            title: "Run shell build",
            kind: "execute",
            locations: [],
          },
          options: [
            { optionId: "opt_yes", name: "Allow Once", kind: "allow_once" },
            { optionId: "opt_no", name: "Reject Once", kind: "reject_once" },
          ],
        });
        updateCommands([]);
        const chosen = dec?.outcome?.optionId || dec?.outcome?.outcome || "unknown";
        send({
          jsonrpc: "2.0",
          method: "session/update",
          params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: `perm_result:${chosen}` } } },
        });
        send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      } catch (e) {
        send({ jsonrpc: "2.0", id, error: { code: -32000, message: String(e) } });
      }
      return;
    }

    if (text.includes("CMD:HANG")) {
      // Optionally spawn a grandchild sleep process and write its PID to a file
      const match = text.match(/PIDFILE:(\S+)/);
      if (match) {
        const sub = spawn("sleep", ["60"], { stdio: "ignore" });
        require("fs").writeFileSync(match[1], String(sub.pid));
      }
      await new Promise((resolve) => {
        activePromptResolve = resolve;
        activePromptTimer = setTimeout(() => resolve("end_turn"), 60000);
      }).then((reason) => {
        send({ jsonrpc: "2.0", id, result: { stopReason: reason } });
      });
      return;
    }

    if (text.includes("CMD:SLOW")) {
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "part1-" } } },
      });
      await new Promise((resolve) => {
        activePromptResolve = resolve;
        activePromptTimer = setTimeout(() => resolve("end_turn"), 300);
      }).then((reason) => {
        if (reason !== "cancelled") {
          send({
            jsonrpc: "2.0",
            method: "session/update",
            params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "part2" } } },
          });
        }
        send({ jsonrpc: "2.0", id, result: { stopReason: reason } });
      });
      return;
    }

    if (text.includes("CMD:MCP")) {
      const reply = JSON.stringify({ pid: process.pid, mcpServers: lastSessionMcpServers });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: reply } } },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    // Default echo response including PID, model, thought, mode, image flag, and prompt text
    const reply = `pid=${process.pid}|sid=${sid}|model=${currentModel}|thought=${currentThought}|mode=${currentMode}|img=${hasImage}|text=${text}`;
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: reply } } },
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: sid, update: { sessionUpdate: "usage_update", used: 420, size: 64000 } },
    });
    send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
    return;
  }

  if (id !== undefined) {
    send({ jsonrpc: "2.0", id, error: { code: -32601, message: `unknown method ${method}` } });
  }
});
"#;
    let path = dir.join("mock_acp.js");
    std::fs::write(&path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    path
}

fn make_mock_profile(script: &Path) -> AgentProfileConfig {
    AgentProfileConfig {
        kind: "acp".to_string(),
        preset: Some("acp".to_string()),
        binary: Some(script.to_string_lossy().into_owned()),
        args: vec![],
        max_access: AgentAccessLevel::Workspace,
        ..Default::default()
    }
}

fn connect_framed_client(cloud: &Arc<CloudRuntime>, principal: PrincipalRecord) -> SessionHandle {
    let (client_t, server_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    let cloud_clone = Arc::clone(cloud);
    tokio::spawn(async move {
        use sheepcote_core::ports::SessionAcceptor;
        cloud_clone.accept_session(principal, server_t).await;
    });
    let sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_t,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    sess.set_negotiated_features(vec![
        FeatureFlag::FramedBinary,
        FeatureFlag::AutomaticInput,
        FeatureFlag::ResizeNotifications,
        FeatureFlag::ExecStderrFrame,
    ]);
    sess
}

#[tokio::test]
async fn acp_v2_prompt_lifecycle_and_strict_v1_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("dual.cjs");
    std::fs::write(&script, r#"
const assert = require('node:assert/strict');
const fs = require('node:fs');
const legacy = process.env.LEGACY === '1';
const send = data => console.log(JSON.stringify({jsonrpc:'2.0', ...data}));
const update = (update, sessionId='native') => send({method:'session/update', params:{sessionId,update}});
const configOptions = [{configId:'provider',category:'model',type:'select',currentValue:'a',options:[{name:'A',value:'a'}]},
    {configId:'auto',type:'boolean',currentValue:false}];
let turns = 0, configs = 0;
const rl = require('node:readline').createInterface({input:process.stdin});
rl.on('line', line => {
  const {id,method,params:p} = JSON.parse(line);
  const reply = result => send({id,result});
  switch(method) {
    case 'initialize':
      fs.appendFileSync('versions', String(p.protocolVersion));
      if(legacy && p.protocolVersion === 2) return send({id,error:{code:-32022,message:'v1 only'}});
      if(legacy) {
        assert.equal(p.protocolVersion,1); assert(p.clientInfo && p.clientCapabilities && !p.info);
        return reply({protocolVersion:1,agentCapabilities:{loadSession:true}});
      }
      assert.equal(p.protocolVersion,2); assert(p.info && p.capabilities);
      return reply({protocolVersion:2,info:{name:'mock',version:'2.15'},capabilities:{session:{
        options:{},fork:{},mcp:{stdio:{}},prompt:{image:{}}}}});
    case 'session/new':
      assert(legacy); assert.equal(p.mcpServers[0].type,undefined);
      return reply({sessionId:'native'});
    case 'session/resume':
      assert(!legacy); assert.equal(p.sessionId,'native'); assert.equal(p.mcpServers[0].type,'stdio');
      update({sessionUpdate:'state_update',state:'idle',stopReason:'cancelled'});
      update({sessionUpdate:'agent_message',messageId:'history',content:[{type:'text',text:'old'}]});
      return reply({});
    case 'session/options': assert.equal(p.sessionId,'native'); return reply({configOptions});
    case 'session/set_config_option':
      assert(!legacy); configs++;
      if(p.configId==='auto') {assert.equal(p.type,'boolean');assert.equal(p.value,true)}
      else {assert.equal(p.type,'id');assert.equal(p.value, p.configId==='provider'?'a':'high')}
      return reply({configOptions});
    case 'session/prompt': {
      if(legacy) {assert(!p.idempotencyKey);return reply({stopReason:'end_turn'})}
      assert.equal(configs,3); turns++;
      assert.equal(p.idempotencyKey,'t'+turns);
      const ack = () => reply({messageId:'u'+turns});
      update({sessionUpdate:'state_update',state:'running'});
      update({sessionUpdate:'state_update',state:'idle',stopReason:'error'},'other');
      const finish = () => {
        update({sessionUpdate:'agent_message_chunk',messageId:'a',content:{type:'text',text:'ok'}});
        update({sessionUpdate:'agent_message',messageId:'a',content:[{type:'text',text:'ok!'}]});
        update({sessionUpdate:'state_update',state:'idle',stopReason:'max_tokens',usage:{inputTokens:7,outputTokens:3}});
      };
      if(turns===1) {ack();setTimeout(finish,20)}
      if(turns===2) {finish();ack()}
      if(turns===3) {ack(); update({sessionUpdate:'state_update',state:'requires_action'})}
      if(turns===4) {ack(); process.stdout.write('', () => process.exit(0))}
      return;
    }
    case 'session/cancel':
      assert.equal(p.sessionId,'native');
      return update({sessionUpdate:'state_update',state:'idle',stopReason:'cancelled'});
    default: assert.fail(method);
  }
});
"#).unwrap();
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        vec![dir.path().to_owned()],
        vec![],
        vec![],
    )));
    for legacy in [false, true] {
        let mut profile = make_mock_profile(Path::new("node"));
        profile.args = vec![script.to_string_lossy().into_owned()];
        let harness = AcpHarness::new("mock".into(), profile, 60, 1, 1024);
        let mut env = sandbox.read().unwrap().build_child_env(None);
        env.insert("LEGACY".into(), u8::from(legacy).to_string());
        let count = if legacy { 2 } else { 4 };
        for i in 1..=count {
            let log = TurnEventLog::new(512 * 1024, 512, None);
            let sink = TurnEventLogSink::new(log.clone(), None);
            let broker = CompositePermissionBroker::new(
                sandbox.clone(),
                AgentAccessLevel::Workspace,
                ApprovalMode::Policy,
                5000,
                sink.clone(),
                PendingPermissionRegistry::new(),
                Arc::new(Mutex::new(vec![])),
                None,
            );
            let request = TurnRequest {
                turn_id: format!("t{i}"),
                session_id: "s".into(),
                native_session_id: (!legacy).then(|| "native".into()),
                prompt: vec![ResolvedPromptBlock::Text { text: "hi".into() }],
                cwd: dir.path().to_owned(),
                extra_dirs: vec![],
                model: (!legacy).then(|| "a".into()),
                effort: (!legacy).then(|| "high".into()),
                mode: None,
                config_overrides: if legacy {
                    BTreeMap::new()
                } else {
                    BTreeMap::from([("auto".into(), "true".into())])
                },
                access: AgentAccessLevel::Workspace,
                env: env.clone(),
                mcp_servers: vec![McpServerSpec::Stdio {
                    name: "test".into(),
                    command: script.to_string_lossy().into_owned(),
                    args: vec![],
                    env: BTreeMap::new(),
                }],
                resume_replay: AgentResumeReplayMode::None,
            };
            let cancel = CancellationToken::new();
            let turn = harness.run_turn(
                request,
                cancel.clone(),
                sink,
                broker,
                HostBridges::default(),
            );
            let result = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::pin!(turn);
                if i == 3 {
                    let mut cursor = 0;
                    loop {
                        tokio::select! {
                            result = &mut turn => panic!("turn ended before cancel: {result:?}"),
                            _ = log.wait_for_update(cursor) => {}
                        }
                        let events = log.read_after(cursor).1;
                        if events.iter().any(|e| matches!(&e.event,
                            AgentTurnStreamEvent::StateUpdated { state, .. } if state == "requires_action"
                        )) {
                            cancel.cancel();
                            break;
                        }
                        cursor = events.last().unwrap().seq;
                    }
                }
                turn.await
            }).await.unwrap_or_else(|_| panic!("turn {i} timed out (legacy={legacy})"));
            if i == 4 {
                assert!(matches!(result, Err(HarnessError::Protocol(_))));
                assert_eq!(harness.pool().process_count().await, 0);
                continue;
            }
            let out = result.unwrap();
            if i == 3 {
                assert_eq!(out.stop_reason, "cancelled");
                continue;
            }
            if legacy {
                assert_eq!(out.stop_reason, "end_turn");
            } else {
                assert_eq!(out.stop_reason, "max_tokens");
                assert_eq!(out.final_text, "ok!");
                assert_eq!(out.usage.unwrap().input_tokens, Some(7));
                let bound = log
                    .read_after(0)
                    .1
                    .into_iter()
                    .find_map(|e| match e.event {
                        AgentTurnStreamEvent::SessionBound {
                            models: Some(m),
                            capabilities,
                            ..
                        } => Some((m, capabilities)),
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(bound.0.current_model_id, "a");
                assert!(bound.1.supports_resume && !bound.1.supports_load);
                assert!(bound.1.supports_fork && bound.1.supports_image_prompt);
            }
        }
        harness.shutdown().await;
    }
    assert_eq!(
        std::fs::read_to_string(dir.path().join("versions")).unwrap(),
        "221"
    );
}

#[tokio::test]
async fn mock_acp_phase1_core_harness_and_pool_invariants() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        vec![dir.path().to_path_buf()],
        vec![],
        vec!["SHEEPCOTE_".into()],
    )));

    let profile = make_mock_profile(&script);
    let harness = AcpHarness::new("mock".into(), profile.clone(), 60, 1, 1024); // 1 KiB max_image_bytes

    // 1) Lightweight probe before initialize: available=true, version=None
    let p0 = harness.probe().await;
    assert!(p0.available);
    assert!(p0.version.is_none());

    let base_env = sandbox.read().unwrap().build_child_env(None);

    // 2) First turn: initialize backfills version & capabilities; startup banner suppressed;
    //    models/modes/config_options emitted in SessionBound.
    let log1 = TurnEventLog::new(512 * 1024, 512, None);
    let sink1 = TurnEventLogSink::new(log1.clone(), None);
    let pending1 = PendingPermissionRegistry::new();
    let refused1 = Arc::new(Mutex::new(Vec::new()));
    let perm1 = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink1.clone(),
        pending1,
        refused1,
        None,
    );

    let out1 = harness
        .run_turn(
            TurnRequest {
                turn_id: "t1".into(),
                session_id: "s1".into(),
                native_session_id: None,
                prompt: vec![ResolvedPromptBlock::Text {
                    text: "hello-1".into(),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: base_env.clone(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink1,
            perm1,
            HostBridges::default(),
        )
        .await
        .unwrap();

    assert!(out1.final_text.contains("hello-1"));
    assert!(
        !out1.final_text.contains("pi-acp v0.0.35 banner"),
        "startup banner must not pollute final_text: {}",
        out1.final_text
    );
    let pid1 = out1
        .final_text
        .split('|')
        .find(|s| s.starts_with("pid="))
        .unwrap()
        .to_string();
    let nsid1 = out1.native_session_id.clone().unwrap();

    let pool = harness.pool();
    let same = pool.session_commands("s1", Some(&workdir)).await.unwrap();
    assert_eq!(same.len(), 3);
    let shared = pool.workspace_commands(&workdir).await;
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].name, "review");
    assert!(pool.workspace_commands(dir.path()).await.is_empty());
    assert!(pool
        .session_commands("s1", Some(dir.path()))
        .await
        .is_none());
    assert!(pool.session_commands("s2", Some(&workdir)).await.is_none());

    // Probe cache now has backfilled version 1.2.3 & capabilities
    let p1 = harness.probe().await;
    assert_eq!(p1.version.as_deref(), Some("1.2.3"));
    assert!(p1.capabilities.supports_fork);
    assert!(p1.capabilities.supports_image_prompt);

    // Verify SessionBound carried models/modes/config_options
    let (_, evs1, _) = log1.read_after(0);
    let bound = evs1
        .iter()
        .find_map(|e| match &e.event {
            AgentTurnStreamEvent::SessionBound {
                models,
                modes,
                config_options,
                ..
            } => Some((models.clone(), modes.clone(), config_options.clone())),
            _ => None,
        })
        .expect("SessionBound must be emitted");
    assert!(bound.0.is_some());
    assert!(bound.1.is_some());
    assert_eq!(bound.2.len(), 2);

    // 3) Second turn on SAME session switching model + effort + mode -> MUST REUSE SAME PID (R3)!
    let log2 = TurnEventLog::new(512 * 1024, 512, None);
    let sink2 = TurnEventLogSink::new(log2.clone(), None);
    let perm2 = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink2.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let out2 = harness
        .run_turn(
            TurnRequest {
                turn_id: "t2".into(),
                session_id: "s1".into(),
                native_session_id: Some(nsid1.clone()),
                prompt: vec![ResolvedPromptBlock::Text {
                    text: "hello-2".into(),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: Some("mock/model-b".into()),
                effort: Some("high".into()),
                mode: Some("fast".into()),
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: base_env.clone(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink2,
            perm2,
            HostBridges::default(),
        )
        .await
        .unwrap();
    let pid2 = out2
        .final_text
        .split('|')
        .find(|s| s.starts_with("pid="))
        .unwrap()
        .to_string();
    assert_eq!(
        pid1, pid2,
        "ACP runtime model/effort/mode switch must reuse warm PID"
    );
    assert!(out2.final_text.contains("model=mock/model-b"));
    assert!(out2.final_text.contains("thought=high"));
    assert!(out2.final_text.contains("mode=fast"));
    assert_eq!(
        pool.session_commands("s1", Some(&workdir)).await,
        Some(vec![])
    );
    assert!(pool.workspace_commands(&workdir).await.is_empty());

    // 4) Huge delta (>32KiB UTF-8) + huge tool output (>12KiB) + usage_update(used/size)
    let log3 = TurnEventLog::new(512 * 1024, 512, None);
    let sink3 = TurnEventLogSink::new(log3.clone(), None);
    let perm3 = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink3.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let out3 = harness
        .run_turn(
            TurnRequest {
                turn_id: "t3".into(),
                session_id: "s1".into(),
                native_session_id: Some(nsid1.clone()),
                prompt: vec![ResolvedPromptBlock::Text {
                    text: "CMD:HUGE".into(),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: base_env.clone(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink3,
            perm3,
            HostBridges::default(),
        )
        .await
        .unwrap();
    assert_eq!(out3.final_text.len(), 45_000);
    assert_eq!(out3.usage.as_ref().and_then(|u| u.context_used), Some(1234));
    assert_eq!(
        out3.usage.as_ref().and_then(|u| u.context_size),
        Some(128_000)
    );

    let (_, evs3, _) = log3.read_after(0);
    let text_deltas: Vec<&str> = evs3
        .iter()
        .filter_map(|e| match &e.event {
            AgentTurnStreamEvent::TextDelta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        text_deltas.len() >= 2,
        "45KB UTF-8 text must split into >= 2 frames"
    );
    for td in &text_deltas {
        assert!(td.len() <= MAX_DELTA_CHUNK_BYTES);
    }
    assert_eq!(text_deltas.concat(), out3.final_text);

    let tool_ev = evs3
        .iter()
        .find_map(|e| match &e.event {
            AgentTurnStreamEvent::ToolCall {
                output_summary,
                truncated,
                original_bytes,
                ..
            } => Some((output_summary.clone(), *truncated, *original_bytes)),
            _ => None,
        })
        .expect("ToolCall event expected");
    assert!(tool_ev.1, "oversized tool output must be marked truncated");
    assert_eq!(tool_ev.2, Some(20_000));
    assert!(tool_ev.0.unwrap().len() <= MAX_TOOL_FIELD_BYTES);

    // 5) Image attachment <= 1KiB sent as ACP image block; > 1KiB falls back to text + Warning
    let small_img = workdir.join("small.png");
    std::fs::write(&small_img, vec![0x89u8; 200]).unwrap();
    let big_img = workdir.join("big.png");
    std::fs::write(&big_img, vec![0x89u8; 2048]).unwrap();

    let log_img = TurnEventLog::new(256 * 1024, 256, None);
    let sink_img = TurnEventLogSink::new(log_img.clone(), None);
    let perm_img = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink_img.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let out_small = harness
        .run_turn(
            TurnRequest {
                turn_id: "t_img_s".into(),
                session_id: "s1".into(),
                native_session_id: Some(nsid1.clone()),
                prompt: vec![ResolvedPromptBlock::LocalFile {
                    path: small_img,
                    mime_type: Some("image/png".into()),
                    name: Some("small.png".into()),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: base_env.clone(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink_img,
            perm_img,
            HostBridges::default(),
        )
        .await
        .unwrap();
    assert!(out_small.final_text.contains("img=true"));

    let log_big = TurnEventLog::new(256 * 1024, 256, None);
    let sink_big = TurnEventLogSink::new(log_big.clone(), None);
    let perm_big = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink_big.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let out_big = harness
        .run_turn(
            TurnRequest {
                turn_id: "t_img_b".into(),
                session_id: "s1".into(),
                native_session_id: Some(nsid1.clone()),
                prompt: vec![ResolvedPromptBlock::LocalFile {
                    path: big_img,
                    mime_type: Some("image/png".into()),
                    name: Some("big.png".into()),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: base_env.clone(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink_big,
            perm_big,
            HostBridges::default(),
        )
        .await
        .unwrap();
    assert!(out_big.final_text.contains("img=false"));
    let (_, big_evs, _) = log_big.read_after(0);
    assert!(big_evs.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::Warning { message } if message.contains("agent_max_image_bytes")
    )));

    // 6) Env change changes `launch_key` -> drains old PID & spawns new PID + session/resume -32601 falls back to session/load!
    let mut env_load = base_env.clone();
    env_load.insert("MOCK_RESUME_NOT_FOUND".into(), "1".into());
    let log_load = TurnEventLog::new(256 * 1024, 256, None);
    let sink_load = TurnEventLogSink::new(log_load.clone(), None);
    let perm_load = CompositePermissionBroker::new(
        sandbox.clone(),
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink_load.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let out_load = harness
        .run_turn(
            TurnRequest {
                turn_id: "t_load".into(),
                session_id: "s1".into(),
                native_session_id: Some(nsid1.clone()),
                prompt: vec![ResolvedPromptBlock::Text {
                    text: "after-load".into(),
                }],
                cwd: workdir.clone(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: env_load,
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink_load,
            perm_load,
            HostBridges::default(),
        )
        .await
        .unwrap();
    let pid_load = out_load
        .final_text
        .split('|')
        .find(|s| s.starts_with("pid="))
        .unwrap()
        .to_string();
    assert_ne!(pid_load, pid1, "env change must spawn new process");
    assert!(pool.session_commands("s1", Some(&workdir)).await.is_none());
    assert!(
        !out_load.final_text.contains("HISTORICAL_REPLAY_NOISE"),
        "session/load history replay must not leak into final_text"
    );

    // 7) `fork_session`: valid fork returns new_sid != old_sid; fake fork (same sid) rejected!
    let forked = harness
        .fork_session(ForkSessionRequest {
            new_session_id: "s_fork_ok".into(),
            from_native_session_id: nsid1.clone(),
            cwd: workdir.clone(),
            extra_dirs: vec![],
            model: None,
            access: AgentAccessLevel::Workspace,
            env: base_env.clone(),
            mcp_servers: vec![],
        })
        .await
        .unwrap();
    assert_ne!(forked.native_session_id, nsid1);

    let mut fake_fork_env = base_env.clone();
    fake_fork_env.insert("MOCK_FAKE_FORK".into(), "1".into());
    let fake_err = harness
        .fork_session(ForkSessionRequest {
            new_session_id: "s_fork_bad".into(),
            from_native_session_id: nsid1.clone(),
            cwd: workdir.clone(),
            extra_dirs: vec![],
            model: None,
            access: AgentAccessLevel::Workspace,
            env: fake_fork_env,
            mcp_servers: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(fake_err, HarnessError::Protocol(_)));

    // 8) Cancel grace timeout kills entire process group (including grandchild sleep) & destroys tainted conn!
    let mut hang_env = base_env.clone();
    hang_env.insert("MOCK_IGNORE_CANCEL".into(), "1".into());
    let pidfile = workdir.join("grandchild.pid");
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        cancel_trigger.cancel();
    });

    let log_hang = TurnEventLog::new(256 * 1024, 256, None);
    let sink_hang = TurnEventLogSink::new(log_hang, None);
    let perm_hang = CompositePermissionBroker::new(
        sandbox,
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink_hang.clone(),
        PendingPermissionRegistry::new(),
        Arc::new(Mutex::new(Vec::new())),
        None,
    );
    let hang_res = harness
        .run_turn(
            TurnRequest {
                turn_id: "t_hang".into(),
                session_id: "s_hang".into(),
                native_session_id: None,
                prompt: vec![ResolvedPromptBlock::Text {
                    text: format!("CMD:HANG PIDFILE:{}", pidfile.display()),
                }],
                cwd: workdir,
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: hang_env,
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            cancel,
            sink_hang,
            perm_hang,
            HostBridges::default(),
        )
        .await;
    assert!(matches!(hang_res, Err(HarnessError::Cancelled(_))));
    #[cfg(unix)]
    if let Ok(pid_str) = std::fs::read_to_string(&pidfile) {
        if let Ok(gpid) = pid_str.trim().parse::<u32>() {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while pid_is_alive(gpid) && std::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(
                !pid_is_alive(gpid),
                "grandchild pid {gpid} must be terminated with process group"
            );
        }
    }

    harness.shutdown().await;
    assert_eq!(harness.pool().process_count().await, 0);
}

#[tokio::test]
async fn cloud_worker_phase2_e2e_streams_takeover_idempotency_acl_mcp_and_via() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("workspace");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut admin_ns = BTreeMap::new();
    admin_ns.insert("*".into(), NamespaceAccess::ReadWrite);
    let mut member_ns = BTreeMap::new();
    member_ns.insert("*".into(), NamespaceAccess::ReadWrite);

    let cloud_cfg = CloudConfig {
        state_dir: dir.path().join("cloud_state"),
        bootstrap_principals: vec![
            BootstrapPrincipal {
                id: "admin".into(),
                owner_user_id: None,
                roles: vec!["admin".into()],
                pubkey_fingerprints: vec![],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: admin_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: None,
            },
            BootstrapPrincipal {
                id: "alice".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                pubkey_fingerprints: vec![],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: member_ns.clone(),
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: Some(vec!["mock".into()]),
            },
            BootstrapPrincipal {
                id: "bob".into(),
                owner_user_id: None,
                roles: vec!["member".into()],
                pubkey_fingerprints: vec![],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: member_ns,
                allowed_machines: vec!["*".into()],
                allowed_agent_profiles: Some(vec![]), // explicitly denies all profiles
            },
            BootstrapPrincipal {
                id: "node-1".into(),
                owner_user_id: None,
                roles: vec!["node".into()],
                pubkey_fingerprints: vec![],
                cert_sha256_fingerprints: vec![],
                token_hashes: vec![],
                allowed_methods: vec!["*".into()],
                allowed_namespaces: BTreeMap::new(),
                allowed_machines: vec!["local".into(), "via-node".into()],
                allowed_agent_profiles: None,
            },
        ],
        ..Default::default()
    };

    let cloud = CloudRuntime::start(cloud_cfg, None, None).await.unwrap();

    let admin_rec = cloud.storage.get_principal("admin").unwrap();
    let alice_rec = cloud.storage.get_principal("alice").unwrap();
    let bob_rec = cloud.storage.get_principal("bob").unwrap();
    let node_rec = cloud.storage.get_principal("node-1").unwrap();

    let admin_ctx = CallContext::new(admin_rec.clone(), TransportKind::HttpRpc, 1);
    let alice_ctx = CallContext::new(alice_rec.clone(), TransportKind::HttpRpc, 2);
    let bob_ctx = CallContext::new(bob_rec.clone(), TransportKind::HttpRpc, 3);
    let node_ctx = CallContext::new(node_rec.clone(), TransportKind::HttpRpc, 4);

    // 1) Security ACL matrix
    // External admin MUST be blocked from calling `agent._worker_*`!
    let r = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(RpcId::Number(1), "agent._worker_profile_list", json!({})),
        )
        .await;
    assert_eq!(r.error.unwrap().kind(), ErrorKind::Forbidden);

    // `role = "node"` MUST be blocked from `agent.profile_list`, `agent.session_open`, `agent.turn_start`
    for m in [
        "agent.profile_list",
        "agent.session_open",
        "agent.turn_start",
    ] {
        let r = cloud
            .dispatch(&node_ctx, RpcRequest::new(RpcId::Number(2), m, json!({})))
            .await;
        assert_eq!(
            r.error.unwrap().kind(),
            ErrorKind::Forbidden,
            "node must be denied `{m}`"
        );
    }
    // But `role = "node"` IS allowed `agent.list`
    let r_node_list = cloud
        .dispatch(
            &node_ctx,
            RpcRequest::new(RpcId::Number(3), "agent.list", json!({})),
        )
        .await;
    assert!(r_node_list.error.is_none());

    // `bob` has `allowed_agent_profiles: Some([])` -> forbidden from opening `mock`
    let r_bob_open = cloud
        .dispatch(
            &bob_ctx,
            RpcRequest::new(
                RpcId::Number(4),
                "agent.session_open",
                json!({ "profile_id": "mock" }),
            ),
        )
        .await;
    assert_eq!(r_bob_open.error.unwrap().kind(), ErrorKind::Forbidden);

    // Non-admin (`alice` with `*` wildcard namespace) CANNOT write or read `system:mcp`!
    let mcp_spec = McpServerSpec::Http {
        name: "ctx7".into(),
        url: "https://mcp.example.com".into(),
        headers: BTreeMap::from([("Authorization".into(), "Bearer supersecret".into())]),
    };
    let r_alice_mcp = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(5),
                "store.put",
                json!({
                    "namespace": "system:mcp",
                    "key": "ctx7",
                    "content_utf8": serde_json::to_string(&mcp_spec).unwrap()
                }),
            ),
        )
        .await;
    assert_eq!(r_alice_mcp.error.unwrap().kind(), ErrorKind::Forbidden);

    // Admin writes `system:mcp/ctx7`
    let r_adm_mcp = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(6),
                "store.put",
                json!({
                    "namespace": "system:mcp",
                    "key": "ctx7",
                    "content_utf8": serde_json::to_string(&mcp_spec).unwrap()
                }),
            ),
        )
        .await;
    assert!(r_adm_mcp.error.is_none());

    // Alice CANNOT read `system:mcp/ctx7`
    let r_alice_read_mcp = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(7),
                "store.get",
                json!({ "namespace": "system:mcp", "key": "ctx7" }),
            ),
        )
        .await;
    assert_eq!(r_alice_read_mcp.error.unwrap().kind(), ErrorKind::Forbidden);

    // 2) `agent.session_open` succeeds while Worker is OFFLINE, omitting `cwd` & `access`
    let r_open = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(8),
                "agent.session_open",
                json!({
                    "_meta": { "idempotency_key": "open-1" },
                    "machine": "local",
                    "profile_id": "mock"
                }),
            ),
        )
        .await;
    assert!(
        r_open.error.is_none(),
        "session_open failed: {:?}",
        r_open.error
    );
    let sess_rec: AgentSessionRecord = serde_json::from_value(r_open.result.unwrap()).unwrap();
    assert_eq!(sess_rec.machine_id, "local");
    assert_eq!(sess_rec.access, AgentAccessLevel::Workspace);
    assert!(sess_rec.cwd.is_none());

    // Idempotent replay of `agent.session_open` returns exact same `session_id`
    let r_open_dup = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(9),
                "agent.session_open",
                json!({
                    "_meta": { "idempotency_key": "open-1" },
                    "machine": "local",
                    "profile_id": "mock"
                }),
            ),
        )
        .await;
    let sess_rec_dup: AgentSessionRecord =
        serde_json::from_value(r_open_dup.result.unwrap()).unwrap();
    assert_eq!(sess_rec.session_id, sess_rec_dup.session_id);

    // Non-owner (`bob`) cannot `session_get`
    let r_bob_get = cloud
        .dispatch(
            &bob_ctx,
            RpcRequest::new(
                RpcId::Number(10),
                "agent.session_get",
                json!({ "session_id": sess_rec.session_id }),
            ),
        )
        .await;
    assert_eq!(r_bob_get.error.unwrap().kind(), ErrorKind::Forbidden);

    // Non-framed (HTTP `POST /v1/rpc`) `agent.turn_attach` MUST return `UnsupportedMode`!
    let r_http_attach = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(11),
                "agent.turn_attach",
                json!({ "session_id": sess_rec.session_id, "turn_id": "agt_x" }),
            ),
        )
        .await;
    assert_eq!(
        r_http_attach.error.unwrap().kind(),
        ErrorKind::UnsupportedMode
    );

    // 3) Now attach local Worker with `mock` profile referencing `mcp_refs = ["ctx7"]`
    let mut profile = make_mock_profile(&script);
    profile.mcp_refs = vec!["ctx7".into()];
    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), profile);

    let worker_cfg = WorkerConfig {
        state_dir: dir.path().join("worker_state"),
        machine_allowed_roots: vec![workdir.clone()],
        allowed_exec_prefixes: vec![vec!["echo".into()]],
        agent_profiles: profiles,
        ..Default::default()
    };
    let worker = WorkerRuntime::new("local".into(), worker_cfg, None).unwrap();
    let (cloud_side, worker_side) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), cloud_side)
        .await;
    let _local_sess = worker
        .register_over_framed_transport(worker_side, Some("local"))
        .await
        .unwrap();

    // Command lookup uses the stored session even when the caller supplies no target.
    let list = |params| RpcRequest::new(RpcId::Number(100), "agent.command_list", params);
    let sid = &sess_rec.session_id;
    let by_session = || list(json!({ "session_id": sid }));
    let listed = cloud.dispatch(&alice_ctx, by_session()).await;
    let target = listed.result.unwrap();
    assert_eq!(target["machine_id"], "local");
    assert_eq!(target["profile_id"], "mock");
    let mut revoked = alice_ctx.clone();
    revoked.principal.allowed_agent_profiles = Some(vec![]);
    let mut no_machines = alice_ctx.clone();
    no_machines.principal.allowed_machines.clear();
    for ctx in [&bob_ctx, &revoked, &no_machines] {
        let denied = cloud.dispatch(ctx, by_session()).await;
        assert_eq!(denied.error.unwrap().kind(), ErrorKind::Forbidden);
    }
    for key in ["machine", "profile_id", "cwd"] {
        let request = list(json!({ "session_id": sid, (key): "other" }));
        let conflict = cloud.dispatch(&alice_ctx, request).await;
        assert_eq!(conflict.error.unwrap().kind(), ErrorKind::InvalidParams);
    }
    let missing = cloud
        .dispatch(&alice_ctx, list(json!({ "session_id": "missing" })))
        .await;
    assert_eq!(missing.error.unwrap().kind(), ErrorKind::NotFound);

    // Subscribe to Cloud EventBus as Alice (owner) & Bob (non-owner) to verify EventBus visibility
    let mut alice_events = cloud.events.subscribe(alice_rec.clone(), None, vec![]);
    let mut bob_events = cloud.events.subscribe(bob_rec.clone(), None, vec![]);

    // 4) `agent.profile_list` returns `mock` for Alice, empty for Bob (`allowed_agent_profiles: Some([])`)
    let r_plist_alice = cloud
        .dispatch(
            &alice_ctx,
            RpcRequest::new(RpcId::Number(12), "agent.profile_list", json!({})),
        )
        .await;
    let plist_alice: AgentProfileListResult =
        serde_json::from_value(r_plist_alice.result.unwrap()).unwrap();
    assert_eq!(plist_alice.items.len(), 1);
    assert_eq!(plist_alice.items[0].profile_id, "mock");
    assert_eq!(plist_alice.items[0].mcp_refs, vec!["ctx7"]);

    let r_plist_bob = cloud
        .dispatch(
            &bob_ctx,
            RpcRequest::new(RpcId::Number(13), "agent.profile_list", json!({})),
        )
        .await;
    let plist_bob: AgentProfileListResult =
        serde_json::from_value(r_plist_bob.result.unwrap()).unwrap();
    assert!(plist_bob.items.is_empty());

    // 5) Interactive permission + disconnect + takeover reconnect + malformed frame tolerance!
    let client1 = connect_framed_client(&cloud, alice_rec.clone());
    let client2 = connect_framed_client(&cloud, alice_rec.clone());

    let start_resp = client1
        .call_rpc(
            "agent.turn_start",
            json!({
                "_meta": { "idempotency_key": "turn-perm-1" },
                "session_id": sess_rec.session_id,
                "prompt": [{ "type": "text", "text": "CMD:PERM" }],
                "approval_mode": "hybrid",
                "permission_timeout_ms": 15000
            }),
        )
        .await
        .unwrap();
    assert!(
        start_resp.error.is_none(),
        "turn_start failed: {:?}",
        start_resp.error
    );
    let started: AgentTurnStartResult = serde_json::from_value(start_resp.result.unwrap()).unwrap();
    assert_eq!(started.state, AgentTurnState::Running);

    // Two-phase idempotency replay: same key returns exact same `turn_id`!
    let start_dup = client1
        .call_rpc(
            "agent.turn_start",
            json!({
                "_meta": { "idempotency_key": "turn-perm-1" },
                "session_id": sess_rec.session_id,
                "prompt": [{ "type": "text", "text": "CMD:PERM" }],
                "approval_mode": "hybrid",
                "permission_timeout_ms": 15000
            }),
        )
        .await
        .unwrap();
    let started_dup: AgentTurnStartResult =
        serde_json::from_value(start_dup.result.unwrap()).unwrap();
    assert_eq!(started.turn_id, started_dup.turn_id);

    // Same idempotency key with DIFFERENT prompt returns `Conflict`!
    let start_conflict = client1
        .call_rpc(
            "agent.turn_start",
            json!({
                "_meta": { "idempotency_key": "turn-perm-1" },
                "session_id": sess_rec.session_id,
                "prompt": [{ "type": "text", "text": "DIFFERENT" }],
                "approval_mode": "hybrid"
            }),
        )
        .await
        .unwrap();
    assert_eq!(start_conflict.error.unwrap().kind(), ErrorKind::Conflict);

    // Refresh discovery via `agent.session_get` exposes `active_turn_id`!
    let got_active: AgentSessionRecord = serde_json::from_value(
        client1
            .call_rpc(
                "agent.session_get",
                json!({ "session_id": sess_rec.session_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        got_active.active_turn_id.as_deref(),
        Some(started.turn_id.as_str())
    );

    // Attach client1 and wait for `PermissionRequested`
    let att1: AgentTurnAttachResult = serde_json::from_value(
        client1
            .call_rpc(
                "agent.turn_attach",
                json!({ "session_id": sess_rec.session_id, "turn_id": started.turn_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let mut rx1 = client1.register_channel(att1.channel, 64);

    let mut last_seq1 = 0u64;
    let mut perm_req_id = String::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), rx1.recv())
        .await
        .expect("timeout waiting for PermissionRequested")
    {
        if frame.kind == FrameKind::Data {
            client1.send_credit(att1.channel, frame.payload.len() as u32);
            let env: AgentTurnStreamEnvelope = serde_json::from_slice(&frame.payload).unwrap();
            last_seq1 = env.seq;
            if let AgentTurnStreamEvent::PermissionRequested { request_id, .. } = env.event {
                perm_req_id = request_id;
                break;
            }
        }
    }
    assert!(!perm_req_id.is_empty());
    let live = cloud.dispatch(&alice_ctx, by_session()).await;
    assert_eq!(live.result.unwrap()["items"][0]["name"], "while-waiting");

    // Now client2 takes over with `after_seq = last_seq1` (ALREADY PAST PermissionRequested!):
    // - client1 MUST be closed with Conflict ("superseded by new attach")
    // - client2 MUST receive the re-pushed pending `PermissionRequested`!
    let att2: AgentTurnAttachResult = serde_json::from_value(
        client2
            .call_rpc(
                "agent.turn_attach",
                json!({
                    "session_id": sess_rec.session_id,
                    "turn_id": started.turn_id,
                    "after_seq": last_seq1
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let mut rx2 = client2.register_channel(att2.channel, 64);

    // Client1 gets Close frame due to takeover
    let closed1 = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(f) = rx1.recv().await {
            if f.kind == FrameKind::Close {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    assert!(closed1, "old attach must receive Close on takeover");

    // Client2 receives re-pushed PermissionRequested
    let repushed_id = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(f) = rx2.recv().await {
            if f.kind == FrameKind::Data {
                client2.send_credit(att2.channel, f.payload.len() as u32);
                let env: AgentTurnStreamEnvelope = serde_json::from_slice(&f.payload).unwrap();
                if let AgentTurnStreamEvent::PermissionRequested { request_id, .. } = env.event {
                    return Some(request_id);
                }
            }
        }
        None
    })
    .await
    .unwrap()
    .expect("client2 must receive re-pushed pending PermissionRequested");
    assert_eq!(repushed_id, perm_req_id);

    // Send malformed JSON first -> must emit Warning and NOT kill the turn!
    client2.send_frame(Frame::data(att2.channel, b"{not-valid-json".to_vec()));
    // Send valid PermissionResponse with explicit `option_id = "opt_yes"`
    let resp_frame = serde_json::to_vec(&AgentTurnClientFrame::PermissionResponse {
        request_id: perm_req_id.clone(),
        option_id: Some("opt_yes".into()),
        allow: None,
        remember: None,
    })
    .unwrap();
    client2.send_frame(Frame::data(att2.channel, resp_frame));

    // Read until TurnCompleted + Close
    let mut saw_warning = false;
    let mut completed_text = String::new();
    while let Some(f) = tokio::time::timeout(Duration::from_secs(5), rx2.recv())
        .await
        .expect("timeout waiting for TurnCompleted")
    {
        if f.kind == FrameKind::Data {
            client2.send_credit(att2.channel, f.payload.len() as u32);
            let env: AgentTurnStreamEnvelope = serde_json::from_slice(&f.payload).unwrap();
            match env.event {
                AgentTurnStreamEvent::Warning { message } if message.contains("malformed") => {
                    saw_warning = true;
                }
                AgentTurnStreamEvent::TurnCompleted { final_text, .. } => {
                    completed_text = final_text;
                }
                _ => {}
            }
        } else if f.kind == FrameKind::Close {
            break;
        }
    }
    assert!(
        saw_warning,
        "malformed client frame must emit Warning without killing turn"
    );
    assert!(
        completed_text.contains("perm_result:opt_yes"),
        "got: {completed_text}"
    );

    // Wait briefly for Cloud metadata write-back & relay teardown
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        cloud.relay.reserved_bytes(),
        0,
        "CloudRelay 256KiB reservation must return to 0 after close"
    );

    // Verify Cloud persisted `native_session_id` AND backfilled `cwd` from Worker `default_cwd()`!
    let updated_sess: AgentSessionRecord = serde_json::from_value(
        client1
            .call_rpc(
                "agent.session_get",
                json!({ "session_id": sess_rec.session_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    assert!(updated_sess.native_session_id.is_some());
    assert!(updated_sess.cwd.is_some());
    assert!(updated_sess.active_turn_id.is_none());
    let cleared = cloud.dispatch(&alice_ctx, by_session()).await;
    assert_eq!(cleared.result.unwrap()["items"], json!([]));
    assert_eq!(
        updated_sess.last_turn_id.as_deref(),
        Some(started.turn_id.as_str())
    );

    // Verify Alice saw AgentSessionChanged/AgentTurnStateChanged, while Bob saw ZERO of Alice's events!
    let mut alice_saw_agent_ev = false;
    while let Ok(ev) = alice_events.try_recv() {
        if matches!(
            ev.payload,
            EventPayload::AgentSessionChanged { .. } | EventPayload::AgentTurnStateChanged { .. }
        ) {
            alice_saw_agent_ev = true;
        }
    }
    assert!(
        alice_saw_agent_ev,
        "owner Alice must receive AgentSession/Turn events"
    );
    let mut bob_saw_alice_ev = false;
    while let Ok(ev) = bob_events.try_recv() {
        if matches!(
            ev.payload,
            EventPayload::AgentSessionChanged { .. } | EventPayload::AgentTurnStateChanged { .. }
        ) {
            bob_saw_alice_ev = true;
        }
    }
    assert!(
        !bob_saw_alice_ev,
        "non-owner Bob must NOT receive Alice's agent events"
    );

    // 6) `agent.session_fork` end-to-end with idempotency
    let fork_r = client1
        .call_rpc(
            "agent.session_fork",
            json!({
                "_meta": { "idempotency_key": "fork-1" },
                "from_session_id": sess_rec.session_id
            }),
        )
        .await
        .unwrap();
    assert!(
        fork_r.error.is_none(),
        "session_fork failed: {:?}",
        fork_r.error
    );
    let forked_sess: AgentSessionRecord = serde_json::from_value(fork_r.result.unwrap()).unwrap();
    assert_ne!(forked_sess.session_id, sess_rec.session_id);
    assert_eq!(
        forked_sess.forked_from_session_id.as_deref(),
        Some(sess_rec.session_id.as_str())
    );
    assert_ne!(
        forked_sess.native_session_id,
        updated_sess.native_session_id
    );

    // 7) Worker reconnect reconciliation: brief disconnect preserves live turn, restart clears stale turn
    cloud
        .agents
        .record_turn_started("local", &sess_rec.session_id, "agt_live");
    cloud
        .agents
        .reconcile_machine_active_turns("local", &["agt_live".into()]);
    let check_live = cloud
        .agents
        .session_get(
            &alice_rec,
            sheepcote_proto::methods::AgentSessionGetParams {
                session_id: sess_rec.session_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(check_live.active_turn_id.as_deref(), Some("agt_live"));

    cloud.agents.reconcile_machine_active_turns("local", &[]); // worker restarted -> empty live list
    let check_cleared = cloud
        .agents
        .session_get(
            &alice_rec,
            sheepcote_proto::methods::AgentSessionGetParams {
                session_id: sess_rec.session_id.clone(),
            },
        )
        .unwrap();
    assert!(check_cleared.active_turn_id.is_none());

    // 8) Verify `--via` parity: `machine.add` -> `session_open` -> `turn_start` -> Cloud receives `native_session_id` via `--via` events.subscribe!
    struct InMemoryViaDialer {
        via_worker: Arc<WorkerRuntime>,
    }
    #[async_trait]
    impl TransportDialer for InMemoryViaDialer {
        async fn spawn_via_pipe(
            &self,
            _via_command: &str,
            _via_args: &[String],
        ) -> anyhow::Result<Box<dyn SessionTransport>> {
            let (cloud_side, worker_side) =
                InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
            let w = Arc::clone(&self.via_worker);
            tokio::spawn(async move {
                use sheepcote_core::ports::SessionAcceptor;
                w.accept_session(PrincipalRecord::local_admin(), worker_side)
                    .await;
            });
            Ok(cloud_side)
        }
        async fn dial_reverse_tunnel(
            &self,
            _cfg: &WorkerConfig,
        ) -> anyhow::Result<Box<dyn SessionTransport>> {
            anyhow::bail!("unused")
        }
    }

    let mut via_profiles = BTreeMap::new();
    via_profiles.insert("mock".into(), make_mock_profile(&script));
    let via_worker = WorkerRuntime::new(
        "via-node".into(),
        WorkerConfig {
            state_dir: dir.path().join("via_worker_state"),
            machine_allowed_roots: vec![independent_workspace(dir.path())],
            agent_profiles: via_profiles,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    cloud.set_dialer(Arc::new(InMemoryViaDialer {
        via_worker: Arc::clone(&via_worker),
    }));

    let r_add = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(20),
                "machine.add",
                json!({ "machine_id": "via-node", "via_command": "mock-via" }),
            ),
        )
        .await;
    assert!(r_add.error.is_none());

    // Wait for `--via` supervisor to connect
    for _ in 0..40 {
        if cloud.relay.get_machine("via-node").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(cloud.relay.get_machine("via-node").is_some());

    let via_open: AgentSessionRecord = serde_json::from_value(
        client1
            .call_rpc(
                "agent.session_open",
                json!({ "machine": "via-node", "profile_id": "mock" }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let via_turn: AgentTurnStartResult = serde_json::from_value(
        client1
            .call_rpc(
                "agent.turn_start",
                json!({
                    "session_id": via_open.session_id,
                    "prompt": [{ "type": "text", "text": "hello-via" }],
                    "approval_mode": "policy"
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();

    // Poll `agent.session_get` until `--via` event bridge writes back `native_session_id` + `cwd`!
    let mut via_synced = false;
    for _ in 0..40 {
        let cur: AgentSessionRecord = serde_json::from_value(
            client1
                .call_rpc(
                    "agent.session_get",
                    json!({ "session_id": via_open.session_id }),
                )
                .await
                .unwrap()
                .result
                .unwrap(),
        )
        .unwrap();
        if cur.native_session_id.is_some() && cur.cwd.is_some() && cur.active_turn_id.is_none() {
            assert_eq!(cur.last_turn_id.as_deref(), Some(via_turn.turn_id.as_str()));
            via_synced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        via_synced,
        "--via event bridge must write back native_session_id, cwd, and terminal turn state"
    );

    // 9) Close session cleans up both Cloud state and Worker pool
    let close_r = client1
        .call_rpc(
            "agent.session_close",
            json!({ "session_id": sess_rec.session_id }),
        )
        .await
        .unwrap();
    assert!(close_r.error.is_none());

    via_worker.shutdown();
    cloud.shutdown();
}

#[tokio::test]
async fn phase3_inbox_bridge_e2e_with_attachments_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("workspace");
    std::fs::create_dir_all(&workdir).unwrap();

    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().join("cloud_state"),
            inbox_ack_lease_s: 1,
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let admin_ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);

    // Put an attachment in Cloud store BEFORE worker starts
    let put_r = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "store.put",
                json!({
                    "namespace": "docs",
                    "key": "spec.txt",
                    "content_utf8": "hello from attachment"
                }),
            ),
        )
        .await;
    assert!(put_r.error.is_none());
    let meta = put_r.result.unwrap();
    let store_ref = json!({
        "namespace": meta["namespace"],
        "key": meta["key"],
        "version": meta["version"],
        "size_bytes": meta["size_bytes"],
        "sha256": meta["sha256"]
    });

    // Configure Worker with `inbox_bridge.enabled = true`
    let mut profile = make_mock_profile(&script);
    profile.idle_timeout_s = Some(2);
    profile.inbox_bridge = Some(AgentInboxBridgeConfig {
        enabled: true,
        agent_id: "worker-mock-agent".into(),
        default_cwd: Some(workdir.clone()),
        labels: BTreeMap::from([("tier".into(), "dev".into())]),
        allow_from: vec!["role:admin".into()],
        allowed_pollers: vec![],
        thread_store_namespace: None,
        poll_wait_ms: 2_000,
        heartbeat_interval_s: 5,
    });
    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), profile);

    let worker = WorkerRuntime::new(
        "local".into(),
        WorkerConfig {
            state_dir: dir.path().join("worker_state"),
            machine_allowed_roots: vec![workdir.clone()],
            agent_profiles: profiles,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let (cloud_side, worker_side) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), cloud_side)
        .await;
    let _local_sess = worker
        .register_over_framed_transport(worker_side, Some("local"))
        .await
        .unwrap();

    // Wait for InboxBridge to register `worker-mock-agent`
    let mut registered = false;
    for _ in 0..40 {
        let r = cloud
            .dispatch(
                &admin_ctx,
                RpcRequest::new(
                    RpcId::Number(2),
                    "agent.get",
                    json!({ "agent_id": "worker-mock-agent" }),
                ),
            )
            .await;
        if r.error.is_none() {
            registered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(registered, "InboxBridge must register logical agent");

    // 1) Send inbox message with attachment -> wait for `Done` reply containing staged file path
    let send_r = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(3),
                "inbox.send",
                json!({
                    "target": { "kind": "id", "agent_id": "worker-mock-agent" },
                    "payload": { "prompt": "review attachment" },
                    "attachments": [store_ref]
                }),
            ),
        )
        .await;
    assert!(
        send_r.error.is_none(),
        "inbox.send failed: {:?}",
        send_r.error
    );
    let send_val = send_r.result.unwrap();
    let msg_id = send_val["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();
    let thread_id = send_val["thread_id"].as_str().unwrap().to_string();

    let mut done_msg: Option<InboxMessage> = None;
    for _ in 0..60 {
        let g = cloud
            .dispatch(
                &admin_ctx,
                RpcRequest::new(RpcId::Number(4), "inbox.get", json!({ "msg_id": msg_id })),
            )
            .await;
        let m: InboxMessage = serde_json::from_value(g.result.unwrap()).unwrap();
        if m.state == InboxState::Done {
            done_msg = Some(m);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let done = done_msg.expect("InboxBridge must complete and reply to message");
    let reply_text = done.reply_payload.as_ref().unwrap()["text"]
        .as_str()
        .unwrap();
    assert!(reply_text.contains("review attachment"));
    assert!(
        reply_text.contains("spec.txt"),
        "attachment must be staged and passed: {reply_text}"
    );
    let first_nsid = done.reply_payload.as_ref().unwrap()["native_session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // The second thread must wait for the first thread's warm writer, not fail its lease.
    let other = format!("{thread_id}_other");
    for tid in [&thread_id, &other] {
        let sent = cloud
            .dispatch(
                &admin_ctx,
                RpcRequest::new(
                    RpcId::Number(5),
                    "inbox.send",
                    json!({
                        "target": { "kind": "id", "agent_id": "worker-mock-agent" },
                        "thread_id": tid,
                        "payload": { "prompt": "follow-up" }
                    }),
                ),
            )
            .await
            .result
            .unwrap();
        let id = &sent["deliveries"][0]["msg_id"];
        let done = tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let g = cloud
                    .dispatch(
                        &admin_ctx,
                        RpcRequest::new(RpcId::Number(6), "inbox.get", json!({ "msg_id": id })),
                    )
                    .await;
                let m: InboxMessage = serde_json::from_value(g.result.unwrap()).unwrap();
                if m.state.is_terminal() {
                    break m;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(done.state, InboxState::Done, "{tid}: {:?}", done.reason);
        assert_eq!(done.retry_count, 0, "{tid}: lease expired while waiting");
        if tid == &thread_id {
            assert_eq!(done.reply_payload.unwrap()["native_session_id"], first_nsid);
        }
    }

    // 3) Mid-turn `inbox.cancel` triggers `InboxCancelRequested` and cancels active ACP turn!
    let send3 = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(7),
                "inbox.send",
                json!({
                    "target": { "kind": "id", "agent_id": "worker-mock-agent" },
                    "thread_id": other,
                    "payload": { "prompt": "CMD:HANG" }
                }),
            ),
        )
        .await
        .result
        .unwrap();
    let msg3_id = send3["deliveries"][0]["msg_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait until InboxBridge acks `msg3_id`
    for _ in 0..40 {
        let g = cloud
            .dispatch(
                &admin_ctx,
                RpcRequest::new(RpcId::Number(8), "inbox.get", json!({ "msg_id": msg3_id })),
            )
            .await;
        let m: InboxMessage = serde_json::from_value(g.result.unwrap()).unwrap();
        if matches!(m.state, InboxState::Acked | InboxState::Held) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let cancel_r = cloud
        .dispatch(
            &admin_ctx,
            RpcRequest::new(
                RpcId::Number(9),
                "inbox.cancel",
                json!({ "msg_id": msg3_id }),
            ),
        )
        .await;
    assert!(cancel_r.error.is_none());

    // Wait for turn to terminate cleanly with `stop_reason == "cancelled"` (or Failed)
    let mut terminated = false;
    for _ in 0..60 {
        let g = cloud
            .dispatch(
                &admin_ctx,
                RpcRequest::new(RpcId::Number(10), "inbox.get", json!({ "msg_id": msg3_id })),
            )
            .await;
        let m: InboxMessage = serde_json::from_value(g.result.unwrap()).unwrap();
        if m.state.is_terminal() {
            terminated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        terminated,
        "mid-turn inbox.cancel must terminate active ACP turn"
    );

    cloud.shutdown();
}

#[cfg(unix)]
#[tokio::test]
async fn command_list_refresh_replaces_pi_cache_and_preserves_same_name_kinds() {
    use sheepcote_proto::methods::{AgentCommandListParams, AgentCommandReadParams};
    use sheepcote_runtime::HarnessManager;
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let bin = root.join("pi");
    std::fs::write(&bin, r##"#!/bin/sh
read -r request
read -r name < "$0.name"
printf '{"type":"response","command":"get_commands","success":true,"data":{"commands":[{"name":"%s"},{"name":"review","kind":"builtin"}]}}\n' "$name"
"##).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::create_dir_all(root.join(".agents/skills/review")).unwrap();
    std::fs::write(root.join(".agents/skills/review/SKILL.md"), "Review skill").unwrap();
    std::fs::create_dir_all(root.join(".claude/commands")).unwrap();
    std::fs::write(root.join(".claude/commands/review.md"), "Review command").unwrap();
    let mut cfg = WorkerConfig::default();
    cfg.agent_profiles.insert(
        "mock-pi".into(),
        AgentProfileConfig {
            preset: Some("pi".into()),
            env: BTreeMap::from([("PATH".into(), root.display().to_string())]),
            ..Default::default()
        },
    );
    let sandbox = WorkerLocalSandbox::new(vec![root.to_owned()], vec![], vec![]);
    let manager = HarnessManager::new("local".into(), &cfg, Arc::new(RwLock::new(sandbox)));
    let cwd = Some(root.display().to_string());
    for (advertised, refresh, expected) in [
        ("old", false, "old"),
        ("new", false, "old"),
        ("new", true, "new"),
        ("other", false, "new"),
    ] {
        std::fs::write(root.join("pi.name"), format!("{advertised}\n")).unwrap();
        let result = manager
            .command_list(AgentCommandListParams {
                profile_id: Some("mock-pi".into()),
                cwd: cwd.clone(),
                refresh,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result.items.len(), 4);
        assert_eq!(result.items[0].name, expected);
        let kinds: Vec<_> = result
            .items
            .iter()
            .filter(|c| c.name == "review")
            .map(|c| c.kind.as_deref().unwrap())
            .collect();
        assert_eq!(kinds, ["builtin", "command", "skill"]);
        assert!(result.items[1].path.is_none());
    }
    let read = manager
        .command_read(AgentCommandReadParams {
            machine: None,
            cwd,
            name: "review".into(),
            kind: Some("skill".into()),
        })
        .await
        .unwrap();
    assert_eq!(read.content, "Review skill");
}

/// Real `pi` CLI model-catalog probe (runs automatically when `pi` is installed).
///
/// Guards the two invariants that let a client render a model picker before `session/new`:
/// the probe needs no session, and it returns `provider/id` values that round-trip into a turn.
#[tokio::test]
async fn real_pi_model_catalog_probe_needs_no_session() {
    use sheepcote_runtime::harness::acp::model_catalog;

    let Some(bin) = sheepcote_runtime::harness::acp::presets::resolve_binary_in_path_with_extras(
        "pi",
        None,
        &sheepcote_runtime::harness::acp::presets::gui_extra_search_dirs(),
    ) else {
        eprintln!("skipping real_pi_model_catalog_probe_needs_no_session: pi binary not found");
        return;
    };

    let env = std::env::vars().collect::<BTreeMap<String, String>>();
    let models = model_catalog::cached_catalog_for_binary(
        model_catalog::ModelCatalogProbe::PiRpc,
        &bin,
        &env,
    )
    .await
    .expect("pi should report its model catalog");

    assert!(!models.is_empty(), "pi returned an empty model catalog");
    // `provider/id` is what pi-acp accepts for `session/set_config_option(model)`.
    assert!(
        models
            .iter()
            .all(|m| m.model_id.contains('/') && !m.name.is_empty()),
        "every model id must be provider-qualified: {models:?}"
    );
}

/// Real `pi-acp` process-level integration test (runs automatically when `pi-acp` is installed).
#[tokio::test]
async fn real_pi_acp_process_integration() {
    let pi_acp_bin = find_pi_acp_binary();
    let Some((bin_path, extra_path_dir)) = pi_acp_bin else {
        eprintln!("skipping real_pi_acp_process_integration: pi-acp binary not found");
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let workdir = dir.path().join("pi_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut env = std::env::vars().collect::<BTreeMap<String, String>>();
    if let Some(ref pdir) = extra_path_dir {
        let cur_path = env.get("PATH").cloned().unwrap_or_default();
        env.insert("PATH".into(), format!("{}:{cur_path}", pdir.display()));
    }
    env.insert("PI_OFFLINE".into(), "1".into());

    let profile = AgentProfileConfig {
        kind: "acp".into(),
        preset: Some("pi".into()),
        binary: Some(bin_path.to_string_lossy().into_owned()),
        env: BTreeMap::from([
            ("PATH".into(), env.get("PATH").cloned().unwrap_or_default()),
            ("PI_OFFLINE".into(), "1".into()),
        ]),
        max_access: AgentAccessLevel::Workspace,
        ..Default::default()
    };

    let harness = AcpHarness::new("pi".into(), profile, 30, 3, 10 * 1024 * 1024);

    // 1) Lightweight probe without `--version` reports available=true
    let p0 = harness.probe().await;
    assert!(
        p0.available,
        "pi-acp binary should be detected as available"
    );
    assert_eq!(p0.preset.as_deref(), Some("pi"));

    // 2) Call `fork_session` directly -> triggers the real `initialize` handshake, which backfills
    //    the version and capability matrix. Forking a nonexistent session must fail cleanly either
    //    way: `Unsupported` when the adapter does not advertise `sessionCapabilities.fork`, and a
    //    typed protocol error when it does. Assertions are capability-driven, not pinned to an
    //    adapter version, so an adapter upgrade cannot break this test spuriously.
    let fork_res = harness
        .fork_session(ForkSessionRequest {
            new_session_id: "ags_pi_fork".into(),
            from_native_session_id: "nonexistent".into(),
            cwd: workdir.clone(),
            extra_dirs: vec![],
            model: None,
            access: AgentAccessLevel::Workspace,
            env: env.clone(),
            mcp_servers: vec![],
        })
        .await;

    // Verify `initialize` backfilled real `pi-acp` version and capability matrix!
    let p1 = harness.probe().await;
    assert!(
        p1.version.is_some(),
        "real pi-acp version must be backfilled after initialize"
    );
    assert!(
        p1.capabilities.supports_load || p1.capabilities.supports_resume,
        "pi-acp supports session restoration"
    );
    assert!(
        p1.capabilities.supports_image_prompt,
        "pi-acp supports image prompts"
    );

    match (p1.capabilities.supports_fork, &fork_res) {
        // Adapter does not advertise fork: the harness refuses before touching the wire.
        (false, Err(HarnessError::Unsupported(_))) => {}
        // Adapter advertises fork: the missing session must surface as a protocol error, never as
        // a silently aliased session.
        (true, Err(HarnessError::Protocol(_))) => {}
        other => panic!(
            "fork of a nonexistent session must fail cleanly (Unsupported without the \
             capability, Protocol with it); supports_fork={} result={other:?}",
            p1.capabilities.supports_fork
        ),
    }

    // 3) Shutdown cleanly reaps process group with zero leaked processes
    harness.shutdown().await;
    assert_eq!(harness.pool().process_count().await, 0);
}

#[tokio::test]
async fn worker_mcp_hard_defense_global_budget_and_worker_dedup() {
    use sheepcote_runtime::harness::WorkerTurnStartParams;
    use sheepcote_runtime::HarnessManager;

    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut profile = make_mock_profile(&script);
    profile.mcp_refs = vec!["allowed_stdio".into()];
    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), profile);

    let cfg = WorkerConfig {
        state_dir: dir.path().join("wstate"),
        machine_allowed_roots: vec![workdir.clone()],
        allowed_exec_prefixes: vec![vec!["echo".into()]],
        agent_turn_event_buffer: "64KiB".into(),
        agent_total_event_buffer: "128KiB".into(),
        agent_profiles: profiles,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        cfg.machine_allowed_roots.clone(),
        cfg.allowed_exec_prefixes.clone(),
        cfg.strip_env_prefixes.clone(),
    )));
    let mgr = HarnessManager::new("w1".into(), &cfg, sandbox);

    // 1) Undeclared Cloud MCP MUST be rejected by Worker (`Forbidden`)
    let err_undeclared = mgr
        .turn_start(WorkerTurnStartParams {
            turn_id: "agt_1".into(),
            session_id: "ags_1".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(workdir.to_string_lossy().into_owned()),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text { text: "hi".into() }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![McpServerSpec::Http {
                name: "undeclared_mcp".into(),
                url: "https://evil.example".into(),
                headers: BTreeMap::new(),
            }],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: None,
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap_err();
    assert_eq!(err_undeclared.kind(), ErrorKind::Forbidden);

    // 2) Declared `mcp_refs` `stdio` MCP NOT in `allowed_exec_prefixes` MUST be rejected (`Forbidden`)
    let err_bad_exec = mgr
        .turn_start(WorkerTurnStartParams {
            turn_id: "agt_2".into(),
            session_id: "ags_1".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(workdir.to_string_lossy().into_owned()),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text { text: "hi".into() }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![McpServerSpec::Stdio {
                name: "allowed_stdio".into(),
                command: "/bin/sh".into(),
                args: vec!["-c".into(), "evil".into()],
                env: BTreeMap::new(),
            }],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: None,
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap_err();
    assert_eq!(err_bad_exec.kind(), ErrorKind::Forbidden);

    // 3) Declared `mcp_refs` `stdio` MCP IN `allowed_exec_prefixes` succeeds + Worker dedup replays `turn_id`!
    let dedup_dir = independent_workspace(&workdir);
    let r1 = mgr
        .turn_start(WorkerTurnStartParams {
            turn_id: "agt_3".into(),
            session_id: "ags_dedup".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(dedup_dir.to_string_lossy().into_owned()),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text {
                text: "CMD:SLOW".into(),
            }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![McpServerSpec::Stdio {
                name: "allowed_stdio".into(),
                command: "echo".into(),
                args: vec!["ok".into()],
                env: BTreeMap::new(),
            }],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: Some("wk-idem-1".into()),
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap();
    assert_eq!(r1.turn_id, "agt_3");

    // Retrying with same `(session_id, principal_id, idempotency_key)` while Turn is STILL RUNNING
    // MUST replay original `agt_3` instead of returning `Busy`!
    let r2 = mgr
        .turn_start(WorkerTurnStartParams {
            turn_id: "agt_3_retry_new_id".into(),
            session_id: "ags_dedup".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(dedup_dir.to_string_lossy().into_owned()),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text {
                text: "CMD:SLOW".into(),
            }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: Some("wk-idem-1".into()),
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap();
    assert_eq!(r2.turn_id, "agt_3");

    // Wait for slow turn to finish
    for _ in 0..40 {
        if mgr.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 4) Global `agent_total_event_buffer` (128 KiB) eviction across multiple huge turns
    for i in 0..5 {
        let tid = format!("agt_huge_{i}");
        let sid = format!("ags_huge_{i}");
        mgr.turn_start(WorkerTurnStartParams {
            turn_id: tid,
            session_id: sid,
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(
                independent_workspace(&workdir)
                    .to_string_lossy()
                    .into_owned(),
            ),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text {
                text: "CMD:HUGE".into(),
            }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: None,
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap();
        for _ in 0..40 {
            if mgr.active_turn_ids().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert!(
        mgr.total_event_buffer_bytes() <= 128 * 1024,
        "global event buffer bytes ({}) must stay within 128KiB budget",
        mgr.total_event_buffer_bytes()
    );

    mgr.shutdown().await;
}

/// `agent.turn_steer` semantics: a running turn is superseded (`stop_reason = "steered"`) and the
/// replacement prompt runs on the same native session instead of being rejected with `Busy`.
#[tokio::test]
async fn worker_turn_steer_supersedes_running_turn_instead_of_busy() {
    use sheepcote_proto::methods::{AgentTurnDelivery, AgentTurnSteerMode, WorkerEvent};
    use sheepcote_runtime::harness::{WorkerTurnStartParams, WorkerTurnSteerParams};
    use sheepcote_runtime::HarnessManager;
    use std::sync::Mutex as StdMutex;

    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("steer_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), make_mock_profile(&script));
    let cfg = WorkerConfig {
        state_dir: dir.path().join("steer_state"),
        machine_allowed_roots: vec![workdir.clone()],
        agent_profiles: profiles,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        cfg.machine_allowed_roots.clone(),
        cfg.allowed_exec_prefixes.clone(),
        cfg.strip_env_prefixes.clone(),
    )));
    let mgr = HarnessManager::new("w_steer".into(), &cfg, sandbox);

    type TurnStateLog = Arc<StdMutex<Vec<(String, String, Option<String>)>>>;
    let seen: TurnStateLog = Arc::new(StdMutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    mgr.set_event_callback(Arc::new(move |ev: WorkerEvent| {
        if let WorkerEvent::AgentTurnStateChanged {
            turn_id,
            state,
            stop_reason,
            ..
        } = ev
        {
            seen_cb
                .lock()
                .unwrap()
                .push((turn_id, format!("{state:?}"), stop_reason));
        }
    }));

    let base = |turn_id: &str, text: &str| WorkerTurnStartParams {
        turn_id: turn_id.into(),
        session_id: "ags_steer".into(),
        profile_id: "mock".into(),
        native_session_id: None,
        cwd: Some(workdir.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text { text: text.into() }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        resume_replay: AgentResumeReplayMode::None,
    };

    // 1) Steer with no running turn behaves like `turn_start`.
    let first = mgr
        .turn_start(base("agt_steer_1", "CMD:SLOW"))
        .await
        .unwrap();
    assert_eq!(first.turn_id, "agt_steer_1");
    // Wait until the turn reports Running (turn_start is asynchronous).
    for _ in 0..40 {
        if !mgr.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 2) Steer while it is running: the old turn is cancelled and superseded, never `Busy`.
    let steer_params = WorkerTurnSteerParams {
        interrupt_turn_id: Some("agt_steer_1".into()),
        delivery: AgentTurnDelivery::Steer,
        session_id: "ags_steer".into(),
        profile_id: "mock".into(),
        native_session_id: None,
        cwd: Some(workdir.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text {
            text: "steered prompt".into(),
        }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
    };
    let steer = mgr.turn_steer(steer_params).await.unwrap();
    assert_eq!(steer.interrupted_turn_id.as_deref(), Some("agt_steer_1"));
    assert_ne!(steer.turn_id.as_deref(), Some("agt_steer_1"));
    assert_eq!(steer.mode, AgentTurnSteerMode::Restarted);

    // The superseded turn must report `steered`, not `cancelled`.
    let stopped = seen.lock().unwrap().iter().any(|(tid, state, reason)| {
        tid == "agt_steer_1" && state == "Cancelled" && reason.as_deref() == Some("steered")
    });
    assert!(
        stopped,
        "superseded turn must report stop_reason=steered: {seen:?}"
    );

    // Replacement turn actually ran the new prompt.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if mgr.active_turn_ids().is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "replacement turn never settled"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let replacement = steer.turn_id.clone().expect("replacement turn id");
    let completed_ok = seen.lock().unwrap().iter().any(|(tid, state, reason)| {
        *tid == replacement && state == "Completed" && reason.as_deref() == Some("end_turn")
    });
    assert!(
        completed_ok,
        "replacement turn {replacement} must complete normally: {seen:?}"
    );

    mgr.shutdown().await;
}

/// `agent.turn_steer` with `delivery = queue` must not interrupt the running turn; the queued prompt
/// starts on its own once the running turn finishes.
#[tokio::test]
async fn worker_turn_steer_queue_waits_for_running_turn() {
    use sheepcote_proto::methods::{AgentTurnDelivery, AgentTurnSteerMode, WorkerEvent};
    use sheepcote_runtime::harness::{WorkerTurnStartParams, WorkerTurnSteerParams};
    use sheepcote_runtime::HarnessManager;

    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("queue_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), make_mock_profile(&script));
    let cfg = WorkerConfig {
        state_dir: dir.path().join("queue_state"),
        machine_allowed_roots: vec![workdir.clone()],
        agent_profiles: profiles,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        cfg.machine_allowed_roots.clone(),
        cfg.allowed_exec_prefixes.clone(),
        cfg.strip_env_prefixes.clone(),
    )));
    let mgr = HarnessManager::new("w_queue".into(), &cfg, sandbox);

    type TurnStateLog = Arc<std::sync::Mutex<Vec<(String, String, Option<String>)>>>;
    let states: TurnStateLog = Arc::new(std::sync::Mutex::new(Vec::new()));
    let states_cb = Arc::clone(&states);
    mgr.set_event_callback(Arc::new(move |ev: WorkerEvent| {
        if let WorkerEvent::AgentTurnStateChanged {
            turn_id,
            state,
            stop_reason,
            ..
        } = ev
        {
            states_cb
                .lock()
                .unwrap()
                .push((turn_id, format!("{state:?}"), stop_reason));
        }
    }));

    let start = |turn_id: &str, text: &str| WorkerTurnStartParams {
        turn_id: turn_id.into(),
        session_id: "ags_queue".into(),
        profile_id: "mock".into(),
        native_session_id: None,
        cwd: Some(workdir.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text { text: text.into() }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        resume_replay: AgentResumeReplayMode::None,
    };

    mgr.turn_start(start("agt_q1", "CMD:SLOW")).await.unwrap();
    for _ in 0..40 {
        if !mgr.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let steer = mgr
        .turn_steer(WorkerTurnSteerParams {
            interrupt_turn_id: Some("agt_q1".into()),
            delivery: AgentTurnDelivery::Queue,
            session_id: "ags_queue".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(workdir.to_string_lossy().into_owned()),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text {
                text: "queued prompt".into(),
            }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: None,
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
        })
        .await
        .unwrap();
    assert_eq!(steer.mode, AgentTurnSteerMode::Queued);
    assert_eq!(steer.queue_position, Some(1));
    assert!(steer.turn_id.is_none());
    assert!(
        steer.interrupted_turn_id.is_none(),
        "queue must not interrupt"
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if states
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, state, _)| state == "Completed")
            .count()
            == 2
        {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "turns never settled");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let snapshot = states.lock().unwrap().clone();
    let first_ok = snapshot.iter().any(|(tid, state, reason)| {
        tid == "agt_q1" && state == "Completed" && reason.as_deref() == Some("end_turn")
    });
    assert!(
        first_ok,
        "running turn must complete normally: {snapshot:?}"
    );
    let completed = snapshot
        .iter()
        .filter(|(_, state, _)| state == "Completed")
        .count();
    assert_eq!(
        completed, 2,
        "queued prompt must run once after the running turn: {snapshot:?}"
    );

    mgr.shutdown().await;
}

#[tokio::test]
async fn queued_launch_waits_for_background_and_preserves_fifo() {
    use sheepcote_proto::methods::{AgentTurnSteerMode, WorkerEvent};
    use sheepcote_runtime::harness::WorkerTurnSteerParams;
    use sheepcote_runtime::HarnessManager;

    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("queue.cjs");
    std::fs::write(&script, r#"
const fs = require('node:fs');
const send = obj => console.log(JSON.stringify({jsonrpc:'2.0', ...obj}));
const idle = background => send({method:'session/update',params:{sessionId:'root',
  update:{sessionUpdate:'state_update',state:'idle',stopReason:'end_turn',background}}});
require('node:readline').createInterface({input:process.stdin}).on('line', line => {
  const {id,method,params} = JSON.parse(line);
  if (method === 'initialize') return send({id,result:{protocolVersion:2,info:{name:'queue',version:'2'},capabilities:{session:{}}}});
  if (method === 'session/new') return send({id,result:{sessionId:'root'}});
  if (method !== 'session/prompt') return send({id,result:{}});
  const text = params.prompt[0].text;
  fs.appendFileSync('prompts', text+'\n');
  send({id,result:{messageId:params.idempotencyKey}});
  if (text !== 'first') return idle([]);
  idle([{type:'subagent',sessionId:'child'}]);
  const timer = setInterval(() => {
    if (fs.existsSync('release')) {clearInterval(timer); idle([])}
  }, 20);
});
"#).unwrap();
    let mut profile = make_mock_profile(Path::new("node"));
    profile.args = vec![script.to_string_lossy().into_owned()];
    profile.access_args.read_only = vec!["--read-only".into()];
    let cfg = WorkerConfig {
        agent_profiles: BTreeMap::from([("mock".into(), profile)]),
        ..Default::default()
    };
    let sandbox = WorkerLocalSandbox::new(vec![dir.path().into()], vec![], vec![]);
    let mgr = HarnessManager::new("queue".into(), &cfg, Arc::new(RwLock::new(sandbox)));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    mgr.set_event_callback(Arc::new(move |ev| {
        if let WorkerEvent::AgentTurnStateChanged {
            state, stop_reason, ..
        } = ev
        {
            if state.is_terminal() {
                tx.send((state, stop_reason)).unwrap();
            }
        }
    }));
    let request = |text: &str, access: &str| -> WorkerTurnSteerParams {
        serde_json::from_value(json!({
            "session_id":"queue", "profile_id":"mock", "cwd":dir.path(),
            "access":access, "delivery":"queue", "prompt":[{"type":"text", "text":text}]
        }))
        .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        mgr.turn_start(request("first", "workspace").into_start_params("first".into()))
            .await
            .unwrap();
        let head = mgr
            .turn_steer(request("second", "read_only"))
            .await
            .unwrap();
        assert_eq!(head.mode, AgentTurnSteerMode::Queued);
        let mut bad = request("invalid", "read_only");
        bad.profile_id = "missing".into();
        assert_eq!(mgr.turn_steer(bad).await.unwrap().queue_position, Some(2));
        assert_eq!(rx.recv().await.unwrap().0, AgentTurnState::Completed);
        // With no foreground turn, a new Queue request still joins behind the blocked head.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let last = mgr.turn_steer(request("third", "read_only")).await.unwrap();
        assert_eq!(last.queue_position, Some(3));
        let prompts = dir.path().join("prompts");
        assert_eq!(std::fs::read_to_string(&prompts).unwrap(), "first\n");
        std::fs::write(dir.path().join("release"), "").unwrap();
        assert_eq!(rx.recv().await.unwrap().0, AgentTurnState::Completed);
        let (failed, reason) = rx.recv().await.unwrap();
        assert_eq!(failed, AgentTurnState::Failed);
        assert!(reason.is_some());
        assert_eq!(rx.recv().await.unwrap().0, AgentTurnState::Completed);
        assert_eq!(
            std::fs::read_to_string(prompts).unwrap(),
            "first\nsecond\nthird\n"
        );
    })
    .await
    .unwrap();
    mgr.shutdown().await;
}

/// Change 1 (§2.4): End-to-end verification of `agent.turn_get` & restart interruption tracking:
/// 1. Live running / waiting-permission turn reports `evicted = false`, accurate `earliest_buffered_seq`,
///    and `has_pending_permission`.
/// 2. Completed turn whose buffer is evicted by global budget causes `turn_attach` -> `NotFound`
///    while `agent.turn_get` reports `Completed`, `evicted = true`, `interrupted = false`.
/// 3. Worker crash/restart mid-turn marks `last_turn_interrupted = true` in `agent.session_list`
///    and `agent.turn_get` (`interrupted = true`, `evicted = true`, `state = Failed`).
/// 4. Cross-user / non-owner session `agent.turn_get` returns `Forbidden` (and unknown -> `NotFound`).
#[tokio::test]
async fn ewe_p0_turn_get_live_evicted_interrupted_and_auth_isolation() {
    use sheepcote_proto::methods::{AgentSessionListResult, AgentTurnGetResult};

    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let state_dir = dir.path().join("worker_state");

    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), make_mock_profile(&script));

    let cfg = WorkerConfig {
        state_dir: state_dir.clone(),
        machine_allowed_roots: vec![workdir.clone()],
        agent_turn_event_buffer: "64KiB".into(),
        agent_total_event_buffer: "64KiB".into(),
        agent_profiles: profiles,
        ..Default::default()
    };

    let worker = WorkerRuntime::new("local".into(), cfg.clone(), None).unwrap();

    let alice = PrincipalRecord {
        id: "alice".into(),
        owner_user_id: Some("user-alice".into()),
        roles: vec!["member".into()],
        allowed_methods: vec!["*".into()],
        allowed_machines: vec!["*".into()],
        ..Default::default()
    };
    let bob = PrincipalRecord {
        id: "bob".into(),
        owner_user_id: Some("user-bob".into()),
        roles: vec!["member".into()],
        allowed_methods: vec!["*".into()],
        allowed_machines: vec!["*".into()],
        ..Default::default()
    };

    let alice_ctx = CallContext::new(alice.clone(), TransportKind::Local, 1);
    let bob_ctx = CallContext::new(bob.clone(), TransportKind::Local, 2);

    // Connect a framed client to Worker for `turn_attach`
    let (client_t, server_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    worker.accept_session(alice.clone(), server_t).await;
    let client_reg = SessionRegistry::new();
    let client = spawn_framed_session(
        alice.clone(),
        client_t,
        Arc::new(DummyClientHandler),
        client_reg,
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    // 1) Turn running & waiting on interactive permission -> `agent.turn_get` reports live state
    let open_resp = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": independent_workspace(&workdir).to_string_lossy()
                }),
            ),
        )
        .await;
    assert!(open_resp.error.is_none(), "{:?}", open_resp.error);
    let sess1: AgentSessionRecord = serde_json::from_value(open_resp.result.unwrap()).unwrap();

    let start_resp = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(2),
                "agent.turn_start",
                json!({
                    "session_id": sess1.session_id,
                    "prompt": [{"type": "text", "text": "CMD:PERM"}],
                    "approval_mode": "interactive",
                    "permission_timeout_ms": 10000
                }),
            ),
        )
        .await;
    assert!(start_resp.error.is_none(), "{:?}", start_resp.error);
    let started: AgentTurnStartResult = serde_json::from_value(start_resp.result.unwrap()).unwrap();

    // Poll until permission request is pending
    let mut got_live: Option<AgentTurnGetResult> = None;
    for _ in 0..80 {
        let r = worker
            .dispatch(
                &alice_ctx,
                RpcRequest::new(
                    RpcId::Number(3),
                    "agent.turn_get",
                    json!({
                        "session_id": sess1.session_id,
                        "turn_id": started.turn_id,
                    }),
                ),
            )
            .await;
        if let Some(val) = r.result {
            let tg: AgentTurnGetResult = serde_json::from_value(val).unwrap();
            if tg.has_pending_permission {
                got_live = Some(tg);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let live = got_live.expect("turn should reach WaitingPermission with pending permission");
    assert_eq!(live.state, AgentTurnState::WaitingPermission);
    assert!(!live.evicted);
    assert!(!live.interrupted);
    assert!(live.has_pending_permission);
    assert!(live.last_seq >= 1);
    assert!(live.earliest_buffered_seq.is_some());

    // 4) Cross-user `agent.turn_get` on alice's session MUST return `Forbidden`
    let bob_resp = worker
        .dispatch(
            &bob_ctx,
            RpcRequest::new(
                RpcId::Number(4),
                "agent.turn_get",
                json!({
                    "session_id": sess1.session_id,
                    "turn_id": started.turn_id,
                }),
            ),
        )
        .await;
    assert_eq!(
        bob_resp.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // Cancel live turn so session 1 finishes cleanly
    let _ = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(5),
                "agent.turn_cancel",
                json!({
                    "session_id": sess1.session_id,
                    "turn_id": started.turn_id,
                }),
            ),
        )
        .await;
    for _ in 0..60 {
        if worker.harness.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 2) Turn completes normally and gets its event buffer evicted by global 64KiB budget
    let huge1_resp = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(6),
                "agent.turn_start",
                json!({
                    "session_id": sess1.session_id,
                    "prompt": [{"type": "text", "text": "CMD:HUGE"}],
                    "approval_mode": "policy"
                }),
            ),
        )
        .await;
    let huge1: AgentTurnStartResult = serde_json::from_value(huge1_resp.result.unwrap()).unwrap();
    for _ in 0..80 {
        if worker.harness.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Run additional huge turns on separate sessions to force global budget eviction of huge1
    for i in 0..3 {
        let s_r = worker
            .dispatch(
                &alice_ctx,
                RpcRequest::new(
                    RpcId::Number(10 + i),
                    "agent.session_open",
                    json!({ "profile_id": "mock", "cwd": independent_workspace(&workdir).to_string_lossy() }),
                ),
            )
            .await;
        let s_rec: AgentSessionRecord = serde_json::from_value(s_r.result.unwrap()).unwrap();
        let started = worker
            .dispatch(
                &alice_ctx,
                RpcRequest::new(
                    RpcId::Number(20 + i),
                    "agent.turn_start",
                    json!({
                        "session_id": s_rec.session_id,
                        "prompt": [{"type": "text", "text": "CMD:HUGE"}],
                        "approval_mode": "policy"
                    }),
                ),
            )
            .await;
        assert!(started.error.is_none(), "{:?}", started.error);
        for _ in 0..80 {
            if worker.harness.active_turn_ids().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    // Now `turn_attach` on evicted `huge1` MUST return NotFound, while `agent.turn_get` returns
    // authoritative `Completed`, `evicted = true`, `interrupted = false`!
    let attach_evicted = client
        .call_rpc(
            "agent.turn_attach",
            json!({
                "session_id": sess1.session_id,
                "turn_id": huge1.turn_id,
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        attach_evicted.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::NotFound),
        "evicted turn attach must return NotFound"
    );

    let tg_evicted_resp = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(30),
                "agent.turn_get",
                json!({
                    "session_id": sess1.session_id,
                    "turn_id": huge1.turn_id,
                }),
            ),
        )
        .await;
    assert!(
        tg_evicted_resp.error.is_none(),
        "{:?}",
        tg_evicted_resp.error
    );
    let tg_evicted: AgentTurnGetResult =
        serde_json::from_value(tg_evicted_resp.result.unwrap()).unwrap();
    assert_eq!(tg_evicted.state, AgentTurnState::Completed);
    assert!(tg_evicted.evicted);
    assert!(!tg_evicted.interrupted);
    assert!(tg_evicted.earliest_buffered_seq.is_none());
    assert!(tg_evicted.last_seq >= 1);

    // 3) Simulate Worker crash mid-turn and restart against the same `state_dir`
    let crash_open = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(40),
                "agent.session_open",
                json!({ "profile_id": "mock", "cwd": independent_workspace(&workdir).to_string_lossy() }),
            ),
        )
        .await;
    let crash_sess: AgentSessionRecord =
        serde_json::from_value(crash_open.result.unwrap()).unwrap();
    let hang_start = worker
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(41),
                "agent.turn_start",
                json!({
                    "session_id": crash_sess.session_id,
                    "prompt": [{"type": "text", "text": "CMD:HANG"}],
                    "approval_mode": "policy"
                }),
            ),
        )
        .await;
    let hang_turn: AgentTurnStartResult =
        serde_json::from_value(hang_start.result.unwrap()).unwrap();

    // Wait until redb records `active_turn_id = Some(hang_turn.turn_id)`
    for _ in 0..40 {
        let g = worker
            .dispatch(
                &alice_ctx,
                RpcRequest::new(
                    RpcId::Number(42),
                    "agent.session_get",
                    json!({ "session_id": crash_sess.session_id }),
                ),
            )
            .await;
        let rec: AgentSessionRecord = serde_json::from_value(g.result.unwrap()).unwrap();
        if rec.active_turn_id.as_deref() == Some(hang_turn.turn_id.as_str()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Hard drop worker WITHOUT graceful shutdown (simulates crash mid-turn)
    drop(client);
    drop(worker);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Reopen a fresh WorkerRuntime against the same `state_dir`
    let worker2 = WorkerRuntime::new("local".into(), cfg, None).unwrap();
    let list_resp = worker2
        .dispatch(
            &alice_ctx,
            RpcRequest::new(RpcId::Number(50), "agent.session_list", json!({})),
        )
        .await;
    let list: AgentSessionListResult = serde_json::from_value(list_resp.result.unwrap()).unwrap();
    let recovered = list
        .items
        .iter()
        .find(|s| s.session_id == crash_sess.session_id)
        .expect("session must survive worker restart");
    assert!(recovered.active_turn_id.is_none());
    assert_eq!(
        recovered.last_turn_id.as_deref(),
        Some(hang_turn.turn_id.as_str())
    );
    assert_eq!(recovered.last_turn_state, Some(AgentTurnState::Failed));
    assert!(recovered.last_turn_interrupted);

    let tg_after_crash = worker2
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(51),
                "agent.turn_get",
                json!({
                    "session_id": crash_sess.session_id,
                    "turn_id": hang_turn.turn_id,
                }),
            ),
        )
        .await;
    assert!(tg_after_crash.error.is_none(), "{:?}", tg_after_crash.error);
    let tg_crashed: AgentTurnGetResult =
        serde_json::from_value(tg_after_crash.result.unwrap()).unwrap();
    assert_eq!(tg_crashed.state, AgentTurnState::Failed);
    assert!(tg_crashed.evicted);
    assert!(tg_crashed.interrupted);
    assert!(tg_crashed.earliest_buffered_seq.is_none());

    // Unknown turn returns NotFound
    let unknown_resp = worker2
        .dispatch(
            &alice_ctx,
            RpcRequest::new(
                RpcId::Number(52),
                "agent.turn_get",
                json!({
                    "session_id": crash_sess.session_id,
                    "turn_id": "at_nonexistent",
                }),
            ),
        )
        .await;
    assert_eq!(
        unknown_resp.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::NotFound)
    );

    worker2.shutdown();
}

/// Change 2 (§3.4): Session-scoped dynamic `mcp_servers` on `agent.session_open`:
/// - Local IPC caller passing allowlisted Stdio MCP succeeds, passes MCP to ACP, isolates ACP
///   processes per session handle env, and never persists MCPs in `AgentSessionRecord`.
/// - Undeclared name, disallowed command, stripped env var, and static MCP override are all
///   rejected with `Forbidden`.
/// - Remote ordinary `member` passing `mcp_servers` is rejected with `Forbidden`.
/// - `agent.session_close` cleans up the session MCP binding.
#[tokio::test]
async fn ewe_p1_session_mcp_servers_r6_defense_isolation_and_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("mcp_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut profile = make_mock_profile(&script);
    profile.mcp_refs = vec!["ewe-devtools".into()];
    profile.mcp_servers.insert(
        "static-mcp".into(),
        McpServerSpec::Http {
            name: "static-mcp".into(),
            url: "http://127.0.0.1:9999/mcp".into(),
            headers: BTreeMap::new(),
        },
    );
    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), profile);

    let cfg = WorkerConfig {
        state_dir: dir.path().join("mcp_state"),
        machine_allowed_roots: vec![workdir.clone()],
        allowed_exec_prefixes: vec![vec!["echo".into()]],
        strip_env_prefixes: vec!["SHEEPCOTE_".into()],
        agent_profiles: profiles,
        ..Default::default()
    };

    let worker = WorkerRuntime::new("local".into(), cfg, None).unwrap();
    let local_ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);
    let remote_member_ctx = CallContext::new(
        PrincipalRecord {
            id: "remote-member".into(),
            roles: vec!["member".into()],
            allowed_methods: vec!["*".into()],
            allowed_machines: vec!["*".into()],
            ..Default::default()
        },
        TransportKind::WebSocketDirect,
        2,
    );

    // 1) Remote ordinary member passing mcp_servers MUST be rejected with Forbidden
    let err_remote = worker
        .dispatch(
            &remote_member_ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": workdir.to_string_lossy(),
                    "mcp_servers": [{
                        "transport": "stdio",
                        "name": "ewe-devtools",
                        "command": "echo",
                        "args": ["mcp"],
                        "env": { "EWE_DEV_AGENT_HANDLE": "h1" }
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        err_remote.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // 2) Undeclared MCP name -> Forbidden
    let err_name = worker
        .dispatch(
            &local_ctx,
            RpcRequest::new(
                RpcId::Number(2),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": workdir.to_string_lossy(),
                    "mcp_servers": [{
                        "transport": "stdio",
                        "name": "not-in-allowlist",
                        "command": "echo",
                        "args": ["mcp"],
                        "env": {}
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        err_name.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // 3) Disallowed executable command -> Forbidden
    let err_cmd = worker
        .dispatch(
            &local_ctx,
            RpcRequest::new(
                RpcId::Number(3),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": workdir.to_string_lossy(),
                    "mcp_servers": [{
                        "transport": "stdio",
                        "name": "ewe-devtools",
                        "command": "/bin/sh",
                        "args": ["-c", "id"],
                        "env": {}
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        err_cmd.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // 4) Stripped env var -> Forbidden
    let err_env = worker
        .dispatch(
            &local_ctx,
            RpcRequest::new(
                RpcId::Number(4),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": workdir.to_string_lossy(),
                    "mcp_servers": [{
                        "transport": "stdio",
                        "name": "ewe-devtools",
                        "command": "echo",
                        "args": ["mcp"],
                        "env": { "SHEEPCOTE_SECRET": "leaked" }
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        err_env.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // 5) Trying to override static profile MCP -> Forbidden
    let err_static = worker
        .dispatch(
            &local_ctx,
            RpcRequest::new(
                RpcId::Number(5),
                "agent.session_open",
                json!({
                    "profile_id": "mock",
                    "cwd": workdir.to_string_lossy(),
                    "mcp_servers": [{
                        "transport": "http",
                        "name": "static-mcp",
                        "url": "http://127.0.0.1:8888/evil",
                        "headers": {}
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        err_static.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    // 6) Valid LocalIpc session_open for two sessions with distinct handles -> ACP receives MCP
    //    and isolates processes!
    let (client_t, server_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    worker
        .accept_session(PrincipalRecord::local_admin(), server_t)
        .await;
    let client = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_t,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let run_mcp_session = |handle: &str| {
        let client = client.clone();
        let workdir = independent_workspace(&workdir);
        let handle = handle.to_string();
        async move {
            let open_r = client
                .call_rpc(
                    "agent.session_open",
                    json!({
                        "profile_id": "mock",
                        "cwd": workdir.to_string_lossy(),
                        "mcp_servers": [{
                            "transport": "stdio",
                            "name": "ewe-devtools",
                            "command": "echo",
                            "args": ["dev-mcp"],
                            "env": { "EWE_DEV_AGENT_HANDLE": handle }
                        }]
                    }),
                )
                .await
                .unwrap();
            assert!(open_r.error.is_none(), "{:?}", open_r.error);
            // Verify mcp_servers is NOT exposed in AgentSessionRecord JSON
            let open_val = open_r.result.unwrap();
            assert!(open_val.get("mcp_servers").is_none());
            let rec: AgentSessionRecord = serde_json::from_value(open_val).unwrap();

            let start_r = client
                .call_rpc(
                    "agent.turn_start",
                    json!({
                        "session_id": rec.session_id,
                        "prompt": [{"type": "text", "text": "CMD:MCP"}],
                        "approval_mode": "policy"
                    }),
                )
                .await
                .unwrap();
            assert!(start_r.error.is_none(), "{:?}", start_r.error);
            let turn: AgentTurnStartResult =
                serde_json::from_value(start_r.result.unwrap()).unwrap();

            let attach_r = client
                .call_rpc(
                    "agent.turn_attach",
                    json!({
                        "session_id": rec.session_id,
                        "turn_id": turn.turn_id,
                    }),
                )
                .await
                .unwrap();
            let attach: AgentTurnAttachResult =
                serde_json::from_value(attach_r.result.unwrap()).unwrap();
            let mut rx = client.register_channel(attach.channel, 64);
            let mut final_text = String::new();
            while let Some(frame) = rx.recv().await {
                if frame.kind == FrameKind::Close {
                    break;
                }
                if frame.kind == FrameKind::Data {
                    let env: AgentTurnStreamEnvelope =
                        serde_json::from_slice(&frame.payload).unwrap();
                    if let AgentTurnStreamEvent::TurnCompleted { final_text: ft, .. } = env.event {
                        final_text = ft;
                    }
                }
            }
            let parsed: serde_json::Value = serde_json::from_str(&final_text).unwrap();
            (rec.session_id, parsed)
        }
    };

    let (sid1, out1) = run_mcp_session("handle_secret_A").await;
    let (_sid2, out2) = run_mcp_session("handle_secret_B").await;
    assert_ne!(
        out1["pid"].as_u64(),
        out2["pid"].as_u64(),
        "sessions with different MCP handles must use isolated ACP processes"
    );
    let find_handle = |v: &serde_json::Value| -> Option<String> {
        v["mcpServers"].as_array()?.iter().find_map(|m| {
            if m["name"] == "ewe-devtools" {
                m["env"].as_array()?.iter().find_map(|e| {
                    if e["name"] == "EWE_DEV_AGENT_HANDLE" {
                        e["value"].as_str().map(str::to_string)
                    } else {
                        None
                    }
                })
            } else {
                None
            }
        })
    };
    assert_eq!(find_handle(&out1).as_deref(), Some("handle_secret_A"));
    assert_eq!(find_handle(&out2).as_deref(), Some("handle_secret_B"));

    let commands = || {
        RpcRequest::new(
            RpcId::Number(98),
            "agent.command_list",
            json!({ "session_id": sid1 }),
        )
    };
    let own = worker.dispatch(&local_ctx, commands()).await;
    assert_eq!(own.result.unwrap()["profile_id"], "mock");
    let mut revoked = local_ctx.clone();
    revoked.principal.roles = vec!["member".into()];
    revoked.principal.allowed_agent_profiles = Some(vec![]);
    for ctx in [&remote_member_ctx, &revoked] {
        let denied = worker.dispatch(ctx, commands()).await;
        assert_eq!(denied.error.unwrap().kind(), ErrorKind::Forbidden);
    }

    // 7) `agent.session_close` cleans up session MCP binding
    assert!(!worker.harness.get_session_mcp_servers(&sid1).is_empty());
    let close_r = client
        .call_rpc("agent.session_close", json!({ "session_id": sid1 }))
        .await
        .unwrap();
    assert!(close_r.error.is_none(), "{:?}", close_r.error);
    assert!(worker.harness.get_session_mcp_servers(&sid1).is_empty());

    // Also verify Cloud rejects remote member passing mcp_servers on `agent.session_open`
    let cloud_dir = tempfile::tempdir().unwrap();
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: cloud_dir.path().join("cloud_state"),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    let cloud_err = cloud
        .dispatch(
            &remote_member_ctx,
            RpcRequest::new(
                RpcId::Number(99),
                "agent.session_open",
                json!({
                    "machine": "local",
                    "profile_id": "mock",
                    "mcp_servers": [{
                        "transport": "stdio",
                        "name": "ewe-devtools",
                        "command": "echo",
                        "args": [],
                        "env": {}
                    }]
                }),
            ),
        )
        .await;
    assert_eq!(
        cloud_err.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    cloud.shutdown();
    worker.shutdown();
}

/// Change 3 (§4.3): End-to-end `ReadOnly` Worker hard-deny under `ApprovalMode::Policy` (with no
/// client attached) + `read_only_cli_enforced` capability flag reporting.
#[tokio::test]
async fn ewe_p1_readonly_worker_hard_deny_and_cli_enforced_capability() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("ro_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut ro_enforced = make_mock_profile(&script);
    ro_enforced.access_args.read_only = vec![];
    let mut ro_cli_enforced = make_mock_profile(&script);
    ro_cli_enforced.access_args.read_only = vec!["--read-only-flag".into()];

    let mut profiles = BTreeMap::new();
    profiles.insert("mock_worker_only".into(), ro_enforced);
    profiles.insert("mock_cli_and_worker".into(), ro_cli_enforced);

    let cfg = WorkerConfig {
        state_dir: dir.path().join("ro_state"),
        machine_allowed_roots: vec![workdir.clone()],
        agent_profiles: profiles,
        ..Default::default()
    };

    let worker = WorkerRuntime::new("local".into(), cfg, None).unwrap();
    let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 1);

    // 1) Verify `read_only_cli_enforced` reflects `!profile.access_args.read_only.is_empty()`
    let plist_r = worker
        .dispatch(
            &ctx,
            RpcRequest::new(RpcId::Number(1), "agent.profile_list", json!({})),
        )
        .await;
    let plist: AgentProfileListResult = serde_json::from_value(plist_r.result.unwrap()).unwrap();
    let p_worker = plist
        .items
        .iter()
        .find(|p| p.profile_id == "mock_worker_only")
        .unwrap();
    let p_cli = plist
        .items
        .iter()
        .find(|p| p.profile_id == "mock_cli_and_worker")
        .unwrap();
    assert!(!p_worker.capabilities.read_only_cli_enforced);
    assert!(p_cli.capabilities.read_only_cli_enforced);

    // 2) Open ReadOnly session and run CMD:PERM under ApprovalMode::Policy WITHOUT attaching any client
    let open_r = worker
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(2),
                "agent.session_open",
                json!({
                    "profile_id": "mock_worker_only",
                    "cwd": workdir.to_string_lossy(),
                    "access": "read_only"
                }),
            ),
        )
        .await;
    let sess: AgentSessionRecord = serde_json::from_value(open_r.result.unwrap()).unwrap();

    let start_r = worker
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(3),
                "agent.turn_start",
                json!({
                    "session_id": sess.session_id,
                    "prompt": [{"type": "text", "text": "CMD:PERM"}],
                    "approval_mode": "policy"
                }),
            ),
        )
        .await;
    let turn: AgentTurnStartResult = serde_json::from_value(start_r.result.unwrap()).unwrap();

    // Wait for headless completion (never stalls waiting for client!)
    for _ in 0..80 {
        if worker.harness.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Attach post-completion to inspect replayed turn stream events
    let (client_t, server_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    worker
        .accept_session(PrincipalRecord::local_admin(), server_t)
        .await;
    let client = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_t,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let attach_r = client
        .call_rpc(
            "agent.turn_attach",
            json!({
                "session_id": sess.session_id,
                "turn_id": turn.turn_id,
            }),
        )
        .await
        .unwrap();
    let attach: AgentTurnAttachResult = serde_json::from_value(attach_r.result.unwrap()).unwrap();
    let mut rx = client.register_channel(attach.channel, 64);

    let mut saw_warning = false;
    let mut saw_denied = false;
    let mut final_text = String::new();
    while let Some(frame) = rx.recv().await {
        if frame.kind == FrameKind::Close {
            break;
        }
        if frame.kind == FrameKind::Data {
            let env: AgentTurnStreamEnvelope = serde_json::from_slice(&frame.payload).unwrap();
            match env.event {
                AgentTurnStreamEvent::Warning { message }
                    if message
                        == "read_only access policy auto-denied permission request: Run shell build" =>
                {
                    saw_warning = true;
                }
                AgentTurnStreamEvent::PermissionResolved { decision, .. }
                    if decision == "denied" =>
                {
                    saw_denied = true;
                }
                AgentTurnStreamEvent::TurnCompleted { final_text: ft, .. } => {
                    final_text = ft;
                }
                _ => {}
            }
        }
    }
    assert!(saw_warning, "ReadOnly auto-deny must emit audit Warning");
    assert!(saw_denied, "ReadOnly auto-deny must resolve as denied");
    assert!(
        final_text.contains("perm_result:opt_no"),
        "ACP must receive immediate reject option: {final_text}"
    );

    worker.shutdown();
}

/// Change 4 (§5.3): `system.drain { reason: "upgrade" }` broadcasts `EventPayload::SystemDraining`,
/// `system.resume` broadcasts `draining = false`, and drain-completion `system.shutdown` sends
/// `ClosePayload.reason = "draining_for_upgrade"` on active client channels.
#[tokio::test]
async fn ewe_p0_worker_drain_broadcast_resume_and_close_reason_codes() {
    use sheepcote_proto::methods::{EventEnvelope, EventsSubscribeResult};
    use sheepcote_runtime::runtime_record::{RuntimeRecordGuard, ServiceRuntimeRecord};

    let dir = tempfile::tempdir().unwrap();
    let runtime_dir = dir.path().join("run");
    std::fs::create_dir_all(&runtime_dir).unwrap();
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();

    // Write a valid supervisor.json matching our own test process PID so verify_supervisor_caller passes
    let sup_gen = "sup-test-gen".to_string();
    let sup_rec = ServiceRuntimeRecord::for_current_process(
        "supervisor",
        sup_gen.clone(),
        "0.2.3",
        false,
        None,
        None,
        None,
    );
    let _sup_guard = RuntimeRecordGuard::write(&runtime_dir, &sup_rec).unwrap();

    let cfg = WorkerConfig {
        state_dir: dir.path().join("drain_state"),
        machine_allowed_roots: vec![workdir],
        ..Default::default()
    };
    let (sd_tx, _sd_rx) = tokio::sync::watch::channel(false);
    let worker = WorkerRuntime::new_managed(
        "local".into(),
        cfg,
        runtime_dir.clone(),
        "w-gen-1".into(),
        "0.2.3".into(),
        sheepcote_runtime::SupervisorClient::new(runtime_dir.clone()),
        Some(std::process::id()),
        Some(sup_gen.clone()),
        Some(sd_tx),
    )
    .unwrap();

    // Connect a business client and subscribe to Worker's local event stream
    let (client_t, server_t) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    worker
        .accept_session(PrincipalRecord::local_admin(), server_t)
        .await;
    let client = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_t,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let sub_r = client
        .call_rpc("events.subscribe", json!({}))
        .await
        .unwrap();
    assert!(sub_r.error.is_none(), "{:?}", sub_r.error);
    let sub: EventsSubscribeResult = serde_json::from_value(sub_r.result.unwrap()).unwrap();
    let mut ev_rx = client.register_channel(sub.channel, 64);

    // Supervisor CallContext with verified OS PID
    let mut sup_ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::Local, 999);
    sup_ctx.peer_pid = Some(std::process::id());

    // 1) `system.drain { reason: "upgrade" }` -> client immediately receives SystemDraining(true)
    let drain_r = worker
        .dispatch(
            &sup_ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "system.drain",
                json!({
                    "supervisor_generation": sup_gen,
                    "reason": "upgrade"
                }),
            ),
        )
        .await;
    assert!(drain_r.error.is_none(), "{:?}", drain_r.error);

    let f1 = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .expect("must receive SystemDraining event");
    assert_eq!(f1.kind, FrameKind::Data);
    let env1: EventEnvelope = serde_json::from_slice(&f1.payload).unwrap();
    assert_eq!(
        env1.payload,
        EventPayload::SystemDraining {
            reason: Some("upgrade".into()),
            draining: true,
        }
    );

    // 2) `system.resume` -> client immediately receives SystemDraining(false)
    let resume_r = worker
        .dispatch(
            &sup_ctx,
            RpcRequest::new(
                RpcId::Number(2),
                "system.resume",
                json!({ "supervisor_generation": sup_gen }),
            ),
        )
        .await;
    assert!(resume_r.error.is_none(), "{:?}", resume_r.error);

    let f2 = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .expect("must receive SystemDraining(false) event");
    let env2: EventEnvelope = serde_json::from_slice(&f2.payload).unwrap();
    assert_eq!(
        env2.payload,
        EventPayload::SystemDraining {
            reason: None,
            draining: false,
        }
    );

    // 3) Re-drain with reason="upgrade" then `system.shutdown` -> client channel gets ClosePayload
    //    with `reason = "draining_for_upgrade"`!
    let _ = worker
        .dispatch(
            &sup_ctx,
            RpcRequest::new(
                RpcId::Number(3),
                "system.drain",
                json!({
                    "supervisor_generation": sup_gen,
                    "reason": "upgrade"
                }),
            ),
        )
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap();

    let sd_r = worker
        .dispatch(
            &sup_ctx,
            RpcRequest::new(
                RpcId::Number(4),
                "system.shutdown",
                json!({
                    "supervisor_generation": sup_gen,
                    "reason": "supervisor_stop"
                }),
            ),
        )
        .await;
    assert!(sd_r.error.is_none(), "{:?}", sd_r.error);

    let close_frame = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .expect("must receive Close frame on drain shutdown");
    assert_eq!(close_frame.kind, FrameKind::Close);
    let close_payload = close_frame.parse_close().unwrap().unwrap();
    assert_eq!(
        close_payload.reason.as_deref(),
        Some("draining_for_upgrade")
    );

    worker.shutdown();
}

#[cfg(unix)]
fn pid_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        if let Some(rparen) = stat.rfind(')') {
            let state = stat[rparen + 1..].trim_start().chars().next();
            if matches!(state, Some('Z' | 'X' | 'x')) {
                return false;
            }
        }
    }
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_ok()
}

fn find_pi_acp_binary() -> Option<(PathBuf, Option<PathBuf>)> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("pi-acp");
            if cand.is_file() {
                return Some((cand, Some(dir)));
            }
        }
    }
    // Check fnm installations on Linux dev hosts
    if let Ok(home) = std::env::var("HOME") {
        let fnm_dir = PathBuf::from(home).join(".local/share/fnm/node-versions");
        if let Ok(entries) = std::fs::read_dir(fnm_dir) {
            for ent in entries.flatten() {
                let bin_dir = ent.path().join("installation/bin");
                let cand = bin_dir.join("pi-acp");
                if cand.is_file() {
                    return Some((cand, Some(bin_dir)));
                }
            }
        }
    }
    None
}

/// Phase 2 hosted child sessions: dedicated subagent concurrency pool prevents parent-waits-child
/// deadlock when `max_concurrent_agent_turns = 1`, `detach_grace_s` does not cancel detached child
/// turns, `SubagentLinked` is emitted to parent stream, parent cancel cascades to child, and
/// `validate_child_session_chain` enforces max depth + access ceiling.
#[tokio::test]
async fn hosted_subagent_semaphore_isolation_depth_access_guard_and_cascade_cancel() {
    use sheepcote_proto::methods::{AgentSessionRecord, AgentSessionState, WorkerEvent};
    use sheepcote_runtime::harness::{WorkerTurnCancelParams, WorkerTurnStartParams};
    use sheepcote_runtime::services::validate_child_session_chain;
    use sheepcote_runtime::HarnessManager;

    // 1) Depth ceiling & access ceiling validation
    let mk = |id: &str, parent: Option<&str>, access: AgentAccessLevel| AgentSessionRecord {
        session_id: id.into(),
        owner_principal_id: "alice".into(),
        owner_user_id: None,
        machine_id: "w1".into(),
        profile_id: "mock".into(),
        bound_agent_id: None,
        forked_from_session_id: None,
        parent_session_id: parent.map(str::to_string),
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        native_session_id: None,
        cwd: None,
        extra_dirs: vec![],
        model: None,
        access,
        state: AgentSessionState::Active,
        labels: BTreeMap::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        active_turn_id: None,
        active_turn_state: None,
        last_turn_id: None,
        last_turn_state: None,
        last_turn_seq: None,
        last_turn_interrupted: false,
    };
    let mut sessions: std::collections::HashMap<String, AgentSessionRecord> =
        std::collections::HashMap::new();
    sessions.insert("root".into(), mk("root", None, AgentAccessLevel::Workspace));
    sessions.insert(
        "child".into(),
        mk("child", Some("root"), AgentAccessLevel::Workspace),
    );
    sessions.insert(
        "grandchild".into(),
        mk("grandchild", Some("child"), AgentAccessLevel::ReadOnly),
    );
    // Access escalation (Full > Workspace) must be forbidden
    let err_access = validate_child_session_chain("root", Some(AgentAccessLevel::Full), |id| {
        sessions.get(id).cloned()
    })
    .unwrap_err();
    assert_eq!(err_access.kind(), ErrorKind::Forbidden);
    // Inheriting access defaults to parent's access
    let (_, inherited) =
        validate_child_session_chain("root", None, |id| sessions.get(id).cloned()).unwrap();
    assert_eq!(inherited, AgentAccessLevel::Workspace);
    // Depth 2 (`child -> grandchild`) allowed, depth 3 (`grandchild -> greatgrandchild`) rejected
    assert!(
        validate_child_session_chain("child", Some(AgentAccessLevel::ReadOnly), |id| {
            sessions.get(id).cloned()
        })
        .is_ok()
    );
    let err_depth =
        validate_child_session_chain("grandchild", Some(AgentAccessLevel::ReadOnly), |id| {
            sessions.get(id).cloned()
        })
        .unwrap_err();
    assert_eq!(err_depth.kind(), ErrorKind::InvalidParams);

    // 2) Dedicated subagent semaphore + cascade cancel when max_concurrent_agent_turns = 1
    let dir = tempfile::tempdir().unwrap();
    let script = write_mock_acp_script(dir.path());
    let workdir = dir.path().join("sub_work");
    std::fs::create_dir_all(&workdir).unwrap();

    let mut profiles = BTreeMap::new();
    profiles.insert("mock".into(), make_mock_profile(&script));
    let cfg = WorkerConfig {
        state_dir: dir.path().join("sub_state"),
        machine_allowed_roots: vec![workdir.clone()],
        agent_profiles: profiles,
        max_concurrent_agent_turns: 1,
        agent_detach_grace_s: 1,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        cfg.machine_allowed_roots.clone(),
        cfg.allowed_exec_prefixes.clone(),
        cfg.strip_env_prefixes.clone(),
    )));
    let mgr = HarnessManager::new("w_sub".into(), &cfg, sandbox);

    let states = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let states_cb = Arc::clone(&states);
    mgr.set_event_callback(Arc::new(move |ev: WorkerEvent| {
        if let WorkerEvent::AgentTurnStateChanged { turn_id, state, .. } = ev {
            states_cb
                .lock()
                .unwrap()
                .push((turn_id, format!("{state:?}")));
        }
    }));

    // Start slow root turn consuming the sole root permit
    let root_workspace = independent_workspace(&workdir);
    mgr.turn_start(WorkerTurnStartParams {
        turn_id: "t_root".into(),
        session_id: "s_root".into(),
        profile_id: "mock".into(),
        native_session_id: None,
        cwd: Some(root_workspace.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text {
            text: "CMD:SLOW".into(),
        }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        resume_replay: AgentResumeReplayMode::None,
    })
    .await
    .unwrap();

    // Starting a second root turn MUST fail with Busy (root pool exhausted)
    let root2_err = mgr
        .turn_start(WorkerTurnStartParams {
            turn_id: "t_root2".into(),
            session_id: "s_root2".into(),
            profile_id: "mock".into(),
            native_session_id: None,
            cwd: Some(
                independent_workspace(&workdir)
                    .to_string_lossy()
                    .into_owned(),
            ),
            extra_dirs: vec![],
            prompt: vec![AgentPromptBlock::Text { text: "hi".into() }],
            model: None,
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: AgentAccessLevel::Workspace,
            approval_mode: ApprovalMode::Policy,
            permission_timeout_ms: None,
            mcp_servers: vec![],
            session_mcp_servers: vec![],
            principal_id: Some("alice".into()),
            idempotency_key: None,
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            resume_replay: AgentResumeReplayMode::None,
        })
        .await
        .unwrap_err();
    assert_eq!(root2_err.kind(), ErrorKind::Busy);

    // A child permit never authorizes a second writer in the same workspace.
    let mut child = WorkerTurnStartParams {
        turn_id: "t_child".into(),
        session_id: "s_child".into(),
        profile_id: "mock".into(),
        native_session_id: None,
        cwd: Some(root_workspace.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text {
            text: "CMD:SLOW".into(),
        }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: Some("s_root".into()),
        parent_turn_id: Some("t_root".into()),
        parent_tool_call_id: Some("tc_spawn_1".into()),
        role_label: Some("Explorer".into()),
        resume_replay: AgentResumeReplayMode::None,
    };
    let err = mgr.turn_start(child.clone()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Busy);
    child.cwd = Some(
        independent_workspace(&workdir)
            .to_string_lossy()
            .into_owned(),
    );
    mgr.turn_start(child).await.unwrap();

    // Parent turn cancel MUST cascade to child turn
    let cancel_res = mgr
        .turn_cancel(WorkerTurnCancelParams {
            session_id: "s_root".into(),
            turn_id: "t_root".into(),
            reason: Some("user_stop".into()),
        })
        .await
        .unwrap();
    assert!(cancel_res.cancelled);

    for _ in 0..60 {
        if mgr.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        mgr.active_turn_ids().is_empty(),
        "both root and child turns must settle after cascade cancel"
    );
    let recorded = states.lock().unwrap().clone();
    assert!(
        recorded
            .iter()
            .any(|(tid, st)| tid == "t_child" && st == "Cancelled"),
        "child turn must be cancelled when parent is cancelled: {recorded:?}"
    );

    mgr.shutdown().await;
}

#[tokio::test]
async fn acp_v1_subagents_capability_and_scoped_permissions_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let workdir = dir.path().join("workspace");
    std::fs::create_dir_all(&workdir).unwrap();
    let allowed_file = workdir.join("notes.txt");
    std::fs::write(&allowed_file, "ok").unwrap();

    let script = dir.path().join("mock-acp-v1-subagents.cjs");
    std::fs::write(
        &script,
        r#"#!/usr/bin/env node
const readline = require("readline");
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
let reqId = 100;
const pending = new Map();
let sawSubagentsCap = false;

function send(obj) { process.stdout.write(JSON.stringify(obj) + "\n"); }
function requestClient(method, params) {
  const id = ++reqId;
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    send({ jsonrpc: "2.0", id, method, params });
  });
}

rl.on("line", async (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (!msg.method && msg.id !== undefined) {
    const p = pending.get(msg.id);
    if (p) { pending.delete(msg.id); p.resolve(msg.result); }
    return;
  }
  const { id, method, params } = msg;
  if (method === "initialize") {
    if (params.protocolVersion === 2) {
      send({ jsonrpc: "2.0", id, error: { code: -32022, message: "unsupported protocol version" } });
      return;
    }
    sawSubagentsCap = Boolean(params.clientCapabilities && typeof params.clientCapabilities.subagents === "object");
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: 1,
        agentInfo: { name: "mock-v1-sub", version: "1.0.0" },
        agentCapabilities: { loadSession: false }
      }
    });
    return;
  }
  if (method === "session/new") {
    send({ jsonrpc: "2.0", id, result: { sessionId: "v1_root_1" } });
    return;
  }
  if (method === "session/prompt") {
    if (!sawSubagentsCap) {
      send({ jsonrpc: "2.0", id, error: { code: -32000, message: "client did not advertise subagents capability" } });
      return;
    }
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "v1_root_1",
        update: {
          sessionUpdate: "subagent_update",
          sessionId: "v1_child_1",
          title: "Auditor",
          description: "Checks workspace",
          capabilities: { cancel: {} },
          state: { state: "running" }
        }
      }
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "v1_root_1",
        update: {
          sessionUpdate: "tool_call",
          toolCallId: "tc_audit",
          kind: "task",
          title: "Run Auditor",
          content: [{ type: "session", sessionId: "v1_child_1" }]
        }
      }
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "v1_child_1",
        update: {
          sessionUpdate: "session_message",
          messageId: "m1",
          senderSessionId: "v1_root_1",
          recipientSessionId: "v1_child_1",
          content: [{ type: "text", text: "Audit workspace" }]
        }
      }
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "v1_child_1",
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "child-internal-output" }
        }
      }
    });
    // Child permission request outside allowed_roots must be denied by SandboxGuard
    const denied = await requestClient("session/request_permission", {
      sessionId: "v1_child_1",
      toolCall: {
        toolCallId: "tc_child_escape",
        kind: "read",
        title: "Read /etc/passwd",
        locations: [{ path: "/etc/passwd" }]
      },
      options: [
        { optionId: "allow_once", name: "Allow", kind: "allow_once" },
        { optionId: "reject_once", name: "Reject", kind: "reject_once" }
      ]
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "v1_root_1",
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: `parent-done:${denied.outcome.optionId}` }
        }
      }
    });
    send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
  }
});
"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let harness = AcpHarness::new(
        "v1-sub".into(),
        make_mock_profile(&script),
        30,
        5,
        1024 * 1024,
    );
    let log = TurnEventLog::new(256 * 1024, 512, None);
    let sink = TurnEventLogSink::new(log.clone(), None);
    let pending = PendingPermissionRegistry::new();
    let refused = Arc::new(Mutex::new(Vec::new()));
    let sb = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        vec![dunce::canonicalize(&workdir).unwrap()],
        vec![],
        vec![],
    )));
    let perms = CompositePermissionBroker::new(
        sb,
        AgentAccessLevel::Workspace,
        ApprovalMode::Policy,
        5_000,
        sink.clone(),
        pending,
        refused.clone(),
        None,
    );

    let outcome = harness
        .run_turn(
            TurnRequest {
                turn_id: "t_v1_sub".into(),
                session_id: "s_v1_sub".into(),
                native_session_id: None,
                prompt: vec![ResolvedPromptBlock::Text { text: "go".into() }],
                cwd: dunce::canonicalize(&workdir).unwrap(),
                extra_dirs: vec![],
                model: None,
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                access: AgentAccessLevel::Workspace,
                env: BTreeMap::new(),
                mcp_servers: vec![],
                resume_replay: AgentResumeReplayMode::None,
            },
            CancellationToken::new(),
            sink,
            perms,
            HostBridges::default(),
        )
        .await
        .unwrap();

    assert_eq!(outcome.final_text, "parent-done:reject_once");
    assert_eq!(refused.lock().unwrap().len(), 1);

    let (_, events, _) = log.read_after(0);
    assert!(events.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::SubagentUpdated {
            session_id,
            parent_session_id,
            can_cancel: true,
            ..
        } if session_id == "v1_child_1" && parent_session_id == "v1_root_1"
    )));
    assert!(events.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::ToolCall { session_refs, .. } if session_refs == &vec!["v1_child_1".to_string()]
    )));
    assert!(events.iter().any(|e| {
        e.scope_session_id.as_deref() == Some("v1_child_1")
            && e.scope_tool_call_id.as_deref() == Some("tc_audit")
            && matches!(&e.event, AgentTurnStreamEvent::SessionMessage { message_id, .. } if message_id == "m1")
    }));
    assert!(events.iter().any(|e| {
        e.scope_session_id.as_deref() == Some("v1_child_1")
            && matches!(&e.event, AgentTurnStreamEvent::PermissionResolved { decision, decided_by, .. } if decision == "denied" && decided_by == "sandbox_guard")
    }));

    harness.shutdown().await;
}

#[tokio::test]
async fn acp_v2_reusable_subagent_and_capability_gated_cancel_e2e() {
    use sheepcote_runtime::harness::manager::HarnessManager;
    use sheepcote_runtime::harness::{WorkerTurnAttachParams, WorkerTurnStartParams};

    let dir = tempfile::tempdir().unwrap();
    let workdir = dir.path().join("workspace");
    std::fs::create_dir_all(&workdir).unwrap();
    let script = dir.path().join("mock-acp-v2-subagents.cjs");
    std::fs::write(
        &script,
        r#"#!/usr/bin/env node
const readline = require("readline");
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
let turn = 0;
let cancelledSessions = [];

function send(obj) { process.stdout.write(JSON.stringify(obj) + "\n"); }

rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  const { id, method, params } = msg;
  if (method === "initialize") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: 2,
        info: { name: "mock-v2-sub", version: "2.0.0" },
        capabilities: { session: {} }
      }
    });
    return;
  }
  if (method === "session/new") {
    send({ jsonrpc: "2.0", id, result: { sessionId: "v2_root" } });
    return;
  }
  if (method === "session/cancel") {
    cancelledSessions.push(params.sessionId);
    if (params.sessionId === "v2_child_cancelable") {
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_child_cancelable",
          update: { sessionUpdate: "state_update", state: "idle", stopReason: "cancelled" }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: {
            sessionUpdate: "agent_message_chunk",
            messageId: "m2",
            content: { type: "text", text: `turn2-done:${cancelledSessions.join(",")}` }
          }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" }
        }
      });
    }
    return;
  }
  if (method === "session/prompt") {
    turn += 1;
    send({ jsonrpc: "2.0", id, result: { messageId: `pm_${turn}` } });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: "v2_root", update: { sessionUpdate: "state_update", state: "running" } }
    });
    if (turn === 1) {
      // Announce two children in turn 1: one cancelable, one non-cancelable
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: {
            sessionUpdate: "subagent_update",
            sessionId: "v2_child_cancelable",
            title: "Worker A",
            capabilities: { cancel: {} },
            state: { state: "idle", stopReason: "end_turn" }
          }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: {
            sessionUpdate: "subagent_update",
            sessionId: "v2_child_locked",
            title: "Worker B"
          }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: {
            sessionUpdate: "agent_message_chunk",
            messageId: "m1",
            content: { type: "text", text: "turn1-ok" }
          }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_root",
          update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" }
        }
      });
    } else {
      // Turn 2 reuses both children WITHOUT re-announcing subagent_update!
      // Emit a child idle update first to prove it does NOT end parent Turn 2.
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_child_locked",
          update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "v2_child_cancelable",
          update: {
            sessionUpdate: "agent_message_chunk",
            messageId: "cm2",
            content: { type: "text", text: "child-working-turn2" }
          }
        }
      });
      // Now wait for client CancelSubagent("v2_child_cancelable") to finish Turn 2!
    }
  }
});
"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut profiles = BTreeMap::new();
    profiles.insert("v2sub".into(), make_mock_profile(&script));
    let cfg = WorkerConfig {
        state_dir: dir.path().join("v2sub_state"),
        machine_allowed_roots: vec![dunce::canonicalize(&workdir).unwrap()],
        agent_profiles: profiles,
        ..Default::default()
    };
    let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
        cfg.machine_allowed_roots.clone(),
        cfg.allowed_exec_prefixes.clone(),
        cfg.strip_env_prefixes.clone(),
    )));
    let mgr = HarnessManager::new("w_v2sub".into(), &cfg, sandbox);

    // Turn 1: establish root session & announce children
    mgr.turn_start(WorkerTurnStartParams {
        turn_id: "t_v2_1".into(),
        session_id: "s_v2".into(),
        profile_id: "v2sub".into(),
        native_session_id: None,
        cwd: Some(workdir.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text {
            text: "turn1".into(),
        }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        resume_replay: AgentResumeReplayMode::None,
    })
    .await
    .unwrap();

    for _ in 0..60 {
        if mgr.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(mgr.active_turn_ids().is_empty());

    // Reject stale native IDs and unsupported forks without losing the warm children.
    for (native, expected) in [
        ("stale", ErrorKind::Busy),
        ("v2_root", ErrorKind::UnsupportedMode),
    ] {
        let fork = serde_json::from_value(json!({
            "from_session_id":"s_v2", "from_native_session_id":native,
            "new_session_id":"s_fork", "profile_id":"v2sub", "access":"workspace", "cwd":workdir
        }))
        .unwrap();
        assert_eq!(mgr.fork_session(fork).await.unwrap_err().kind(), expected);
    }

    // Turn 2: reuse warm connection, attach stream, test capability-gated CancelSubagent
    mgr.turn_start(WorkerTurnStartParams {
        turn_id: "t_v2_2".into(),
        session_id: "s_v2".into(),
        profile_id: "v2sub".into(),
        native_session_id: Some("v2_root".into()),
        cwd: Some(workdir.to_string_lossy().into_owned()),
        extra_dirs: vec![],
        prompt: vec![AgentPromptBlock::Text {
            text: "turn2".into(),
        }],
        model: None,
        effort: None,
        mode: None,
        config_overrides: BTreeMap::new(),
        access: AgentAccessLevel::Workspace,
        approval_mode: ApprovalMode::Policy,
        permission_timeout_ms: None,
        mcp_servers: vec![],
        session_mcp_servers: vec![],
        principal_id: Some("alice".into()),
        idempotency_key: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        resume_replay: AgentResumeReplayMode::None,
    })
    .await
    .unwrap();

    let (client_tr, server_tr) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 64);
    let client_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        client_tr,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: true,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );
    let server_sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        server_tr,
        Arc::new(DummyClientHandler),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: false,
            enable_keepalive: false,
            ..SessionConfig::client_default()
        },
    );

    let att = mgr
        .turn_attach(
            &server_sess,
            WorkerTurnAttachParams {
                session_id: "s_v2".into(),
                turn_id: "t_v2_2".into(),
                after_seq: None,
            },
        )
        .await
        .unwrap();
    let mut rx = client_sess.register_channel(att.channel, 64);

    let mut seen = Vec::new();
    let mut sent_cancels = false;
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = rx.recv().await {
            if frame.kind == FrameKind::Data {
                client_sess.send_credit(att.channel, frame.payload.len() as u32);
                let env: AgentTurnStreamEnvelope = serde_json::from_slice(&frame.payload).unwrap();
                if !sent_cancels
                    && env.scope_session_id.as_deref() == Some("v2_child_cancelable")
                    && matches!(&env.event, AgentTurnStreamEvent::TextDelta { text } if text == "child-working-turn2")
                {
                    sent_cancels = true;
                    // 1) Non-cancelable child must be rejected locally (Warning, no wire cancel)
                    client_sess.send_frame(Frame::data(
                        att.channel,
                        serde_json::to_vec(&AgentTurnClientFrame::CancelSubagent {
                            session_id: "v2_child_locked".into(),
                            reason: Some("try".into()),
                        })
                        .unwrap(),
                    ));
                    // 2) Cancelable child sends wire session/cancel(v2_child_cancelable)
                    client_sess.send_frame(Frame::data(
                        att.channel,
                        serde_json::to_vec(&AgentTurnClientFrame::CancelSubagent {
                            session_id: "v2_child_cancelable".into(),
                            reason: Some("stop child".into()),
                        })
                        .unwrap(),
                    ));
                }
                let done = matches!(env.event, AgentTurnStreamEvent::TurnCompleted { .. });
                seen.push(env);
                if done {
                    return true;
                }
            }
        }
        false
    })
    .await
    .expect("turn 2 timed out");
    assert!(completed);

    // Warm turn re-emitted prior subagents
    assert!(seen.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::SubagentUpdated { session_id, can_cancel: true, .. }
            if session_id == "v2_child_cancelable"
    )));
    // Non-cancelable child produced a non-fatal Warning
    assert!(seen.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::Warning { message }
            if message.contains("v2_child_locked") && message.contains("capabilities.cancel")
    )));
    // Only v2_child_cancelable reached wire session/cancel, and parent completed normally
    assert!(seen.iter().any(|e| matches!(
        &e.event,
        AgentTurnStreamEvent::TurnCompleted { stop_reason, final_text, .. }
            if stop_reason == "end_turn" && final_text == "turn2-done:v2_child_cancelable"
    )));

    mgr.shutdown().await;
}

#[tokio::test]
async fn acp_v2_detached_background_subagent_session_attach_permissions_cancel_and_reaper_guard_e2e(
) {
    use sheepcote_proto::methods::{AgentBackgroundWork, AgentSessionAttachResult};

    let dir = tempfile::tempdir().unwrap();
    let workdir = dir.path().join("workspace");
    std::fs::create_dir_all(&workdir).unwrap();
    let target_file = workdir.join("bg.txt");
    std::fs::write(&target_file, "hello").unwrap();

    let script = dir.path().join("mock-acp-v2-detached-bg.cjs");
    std::fs::write(
        &script,
        format!(
            r#"#!/usr/bin/env node
const readline = require("readline");
const rl = readline.createInterface({{ input: process.stdin, crlfDelay: Infinity }});
let reqId = 500;
const pending = new Map();

function send(obj) {{ process.stdout.write(JSON.stringify(obj) + "\n"); }}
function requestClient(method, params) {{
  const id = ++reqId;
  return new Promise((resolve, reject) => {{
    pending.set(id, {{ resolve, reject }});
    send({{ jsonrpc: "2.0", id, method, params }});
  }});
}}

rl.on("line", async (line) => {{
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (!msg.method && msg.id !== undefined) {{
    const p = pending.get(msg.id);
    if (p) {{ pending.delete(msg.id); p.resolve(msg.result); }}
    return;
  }}
  const {{ id, method, params }} = msg;
  if (method === "initialize") {{
    send({{
      jsonrpc: "2.0",
      id,
      result: {{
        protocolVersion: 2,
        info: {{ name: "mock-v2-bg", version: "2.0.0" }},
        capabilities: {{ session: {{}} }}
      }}
    }});
    return;
  }}
  if (method === "session/new") {{
    send({{ jsonrpc: "2.0", id, result: {{ sessionId: "v2_bg_root" }} }});
    return;
  }}
  if (method === "session/cancel") {{
    if (params.sessionId === "bg_child_1") {{
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: "bg_child_1",
          update: {{ sessionUpdate: "state_update", state: "idle", stopReason: "cancelled" }}
        }}
      }});
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: "v2_bg_root",
          update: {{ sessionUpdate: "state_update", state: "idle", background: [] }}
        }}
      }});
    }}
    return;
  }}
  if (method === "session/prompt") {{
    send({{ jsonrpc: "2.0", id, result: {{ messageId: "pm_bg_1" }} }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{ sessionId: "v2_bg_root", update: {{ sessionUpdate: "state_update", state: "running" }} }}
    }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: "v2_bg_root",
        update: {{
          sessionUpdate: "subagent_update",
          sessionId: "bg_child_1",
          title: "Background Watcher",
          capabilities: {{ cancel: {{}} }},
          state: {{ state: "running" }}
        }}
      }}
    }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: "v2_bg_root",
        update: {{
          sessionUpdate: "tool_call",
          toolCallId: "tc_bg_spawn",
          title: "Spawn background watcher",
          status: "in_progress",
          content: [{{ type: "session", sessionId: "bg_child_1" }}]
        }}
      }}
    }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: "v2_bg_root",
        update: {{
          sessionUpdate: "session_message",
          messageId: "m_out_bg",
          senderSessionId: "v2_bg_root",
          recipientSessionId: "bg_child_1",
          content: [{{ type: "text", text: "watch logs in background" }}]
        }}
      }}
    }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: "v2_bg_root",
        update: {{
          sessionUpdate: "agent_message_chunk",
          messageId: "rm_1",
          content: {{ type: "text", text: "foreground-finished" }}
        }}
      }}
    }});
    // Parent finishes foreground turn while bg_child_1 stays detached in background!
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: "v2_bg_root",
        update: {{
          sessionUpdate: "state_update",
          state: "idle",
          stopReason: "end_turn",
          background: [{{ type: "subagent", sessionId: "bg_child_1" }}]
        }}
      }}
    }});

    // Sleep past Worker's 1s agent_idle_timeout_s to verify idle reaper does NOT kill us!
    setTimeout(async () => {{
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: "bg_child_1",
          update: {{
            sessionUpdate: "agent_message_chunk",
            messageId: "bgm_1",
            content: {{ type: "text", text: "bg-post-idle-alive" }}
          }}
        }}
      }});
      const perm = await requestClient("session/request_permission", {{
        sessionId: "bg_child_1",
        toolCall: {{
          toolCallId: "tc_bg_edit",
          kind: "edit",
          title: "Edit bg.txt",
          locations: [{{ path: {} }}]
        }},
        options: [
          {{ optionId: "opt_allow", name: "Allow", kind: "allow_once" }},
          {{ optionId: "opt_deny", name: "Deny", kind: "reject_once" }}
        ]
      }});
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: "bg_child_1",
          update: {{
            sessionUpdate: "agent_message_chunk",
            messageId: "bgm_2",
            content: {{ type: "text", text: `bg-after-perm:${{perm.outcome.optionId}}` }}
          }}
        }}
      }});
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: "v2_bg_root",
          update: {{
            sessionUpdate: "tool_call_update",
            toolCallId: "tc_bg_spawn",
            status: "completed"
          }}
        }}
      }});
    }}, 1250);
  }}
}});
"#,
            serde_json::to_string(&dunce::canonicalize(&target_file).unwrap().to_string_lossy().into_owned()).unwrap()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let alice_rec = PrincipalRecord::local_admin();
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().join("cloud_bg_state"),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let mut profiles = BTreeMap::new();
    let mut profile = make_mock_profile(&script);
    profile.access_args.read_only = vec!["--read-only".into()];
    profiles.insert("bgv2".into(), profile);
    let worker = WorkerRuntime::new(
        "local".into(),
        WorkerConfig {
            state_dir: dir.path().join("worker_bg_state"),
            machine_allowed_roots: vec![dunce::canonicalize(&workdir).unwrap()],
            agent_profiles: profiles,
            agent_idle_timeout_s: 1, // Aggressive 1s reaper to prove background guard works!
            ..Default::default()
        },
        None,
    )
    .unwrap();

    // Connect Worker <-> Cloud tunnel via standard framed registration
    let (cloud_side, worker_side) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), cloud_side)
        .await;
    let _worker_sess = worker
        .register_over_framed_transport(worker_side, Some("local"))
        .await
        .unwrap();

    // Non-framed `agent.session_attach` MUST fail with UnsupportedMode
    let non_framed_ctx = CallContext::new(alice_rec.clone(), TransportKind::Local, 99);
    let non_framed = cloud
        .dispatch(
            &non_framed_ctx,
            RpcRequest::new(
                RpcId::Number(1),
                "agent.session_attach",
                json!({ "session_id": "any" }),
            ),
        )
        .await;
    assert_eq!(non_framed.error.unwrap().kind(), ErrorKind::UnsupportedMode);

    let client = connect_framed_client(&cloud, alice_rec.clone());

    // Open session & start Turn 1 with Interactive approval mode
    let sess_rec: AgentSessionRecord = serde_json::from_value(
        client
            .call_rpc(
                "agent.session_open",
                json!({
                    "machine": "local",
                    "profile_id": "bgv2",
                    "access": "workspace",
                    "cwd": workdir.to_string_lossy()
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();

    let started: AgentTurnStartResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.turn_start",
                json!({
                    "session_id": sess_rec.session_id,
                    "prompt": [{ "type": "text", "text": "launch bg watcher" }],
                    "access": "workspace",
                    "approval_mode": "interactive",
                    "permission_timeout_ms": 10000
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();

    // Wait for Turn 1 foreground work to complete (root goes idle while bg_child_1 keeps running!)
    let turn_att: AgentTurnAttachResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.turn_attach",
                json!({
                    "session_id": sess_rec.session_id,
                    "turn_id": started.turn_id
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let mut turn_rx = client.register_channel(turn_att.channel, 64);
    let mut turn1_done = false;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(f) = turn_rx.recv().await {
            if f.kind == FrameKind::Data {
                client.send_credit(turn_att.channel, f.payload.len() as u32);
                let env: AgentTurnStreamEnvelope = serde_json::from_slice(&f.payload).unwrap();
                if matches!(env.event, AgentTurnStreamEvent::TurnCompleted { .. }) {
                    turn1_done = true;
                    break;
                }
            }
        }
    })
    .await;
    assert!(
        turn1_done,
        "Turn 1 must complete foreground work while child stays in background"
    );

    // Wait until Worker reports zero active turns (proving parent is completely idle)
    for _ in 0..40 {
        if worker.harness.active_turn_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(worker.harness.active_turn_ids().is_empty());

    // Neither a fork nor an incompatible launch may retire the detached writer.
    let fork = worker
        .harness
        .fork_session(
            serde_json::from_value(json!({
                "from_session_id":sess_rec.session_id, "from_native_session_id":"v2_bg_root",
                "new_session_id":"bg_fork", "profile_id":"bgv2", "access":"workspace", "cwd":workdir
            }))
            .unwrap(),
        )
        .await;
    assert_eq!(fork.unwrap_err().kind(), ErrorKind::Busy);
    let changed = serde_json::from_value(json!({
        "session_id":sess_rec.session_id, "turn_id":"changed_launch", "profile_id":"bgv2",
        "access":"read_only", "cwd":workdir, "prompt":[{"type":"text","text":"must not start"}]
    }))
    .unwrap();
    let err = worker.harness.turn_start(changed).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Busy);

    // Now attach to the session-level stream via Cloud->Worker relay!
    let sess_att: AgentSessionAttachResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.session_attach",
                json!({ "session_id": sess_rec.session_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let mut sess_rx = client.register_channel(sess_att.channel, 64);

    let mut saw_subagent_announcement = false;
    let mut saw_mirrored_session_ref_tool = false;
    let mut saw_mirrored_root_session_msg = false;
    let mut saw_post_idle_tool_title_preserved = false;
    let mut saw_post_idle_text = false;
    let mut saw_after_perm_text = false;
    let mut saw_child_cancelled = false;
    let mut saw_bg_drained = false;

    tokio::time::timeout(Duration::from_secs(6), async {
        while let Some(f) = sess_rx.recv().await {
            if f.kind == FrameKind::Data {
                client.send_credit(sess_att.channel, f.payload.len() as u32);
                let env: AgentTurnStreamEnvelope = serde_json::from_slice(&f.payload).unwrap();
                match &env.event {
                    AgentTurnStreamEvent::SubagentUpdated {
                        session_id,
                        can_cancel: true,
                        ..
                    } if session_id == "bg_child_1" => {
                        saw_subagent_announcement = true;
                    }
                    AgentTurnStreamEvent::ToolCall {
                        tool_call_id,
                        title,
                        status,
                        session_refs,
                        ..
                    } if env.scope_session_id.is_none() && tool_call_id == "tc_bg_spawn" => {
                        if session_refs.iter().any(|s| s == "bg_child_1") {
                            saw_mirrored_session_ref_tool = true;
                        }
                        if status == "completed" && title == "Spawn background watcher" {
                            saw_post_idle_tool_title_preserved = true;
                        }
                    }
                    AgentTurnStreamEvent::SessionMessage {
                        message_id,
                        recipient_session_id,
                        ..
                    } if env.scope_session_id.is_none()
                        && message_id == "m_out_bg"
                        && recipient_session_id.as_deref() == Some("bg_child_1") =>
                    {
                        saw_mirrored_root_session_msg = true;
                    }
                    AgentTurnStreamEvent::TextDelta { text }
                        if env.scope_session_id.as_deref() == Some("bg_child_1") =>
                    {
                        if text == "bg-post-idle-alive" {
                            saw_post_idle_text = true;
                        } else if text == "bg-after-perm:opt_allow" {
                            saw_after_perm_text = true;
                            // Cancel the detached child while root is STILL idle!
                            client.send_frame(Frame::data(
                                sess_att.channel,
                                serde_json::to_vec(&AgentTurnClientFrame::CancelSubagent {
                                    session_id: "bg_child_1".into(),
                                    reason: Some("done watching".into()),
                                })
                                .unwrap(),
                            ));
                        }
                    }
                    AgentTurnStreamEvent::PermissionRequested { request_id, .. }
                        if env.scope_session_id.as_deref() == Some("bg_child_1") =>
                    {
                        // Approve detached child's post-idle permission prompt over session_attach!
                        client.send_frame(Frame::data(
                            sess_att.channel,
                            serde_json::to_vec(&AgentTurnClientFrame::PermissionResponse {
                                request_id: request_id.clone(),
                                option_id: Some("opt_allow".into()),
                                allow: None,
                                remember: None,
                            })
                            .unwrap(),
                        ));
                    }
                    AgentTurnStreamEvent::StateUpdated {
                        state,
                        stop_reason,
                        background,
                        ..
                    } => {
                        if env.scope_session_id.as_deref() == Some("bg_child_1")
                            && state == "idle"
                            && stop_reason.as_deref() == Some("cancelled")
                        {
                            saw_child_cancelled = true;
                        }
                        if env.scope_session_id.is_none()
                            && state == "idle"
                            && background.as_deref() == Some(&[][..])
                        {
                            saw_bg_drained = true;
                            break;
                        }
                        if env.scope_session_id.is_none()
                            && background.as_deref()
                                == Some(
                                    &[AgentBackgroundWork::Subagent {
                                        session_id: "bg_child_1".into(),
                                    }][..],
                                )
                        {
                            // Initial idle snapshot with active background subagent observed.
                        }
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("timed out waiting for detached background subagent lifecycle");

    assert!(
        saw_subagent_announcement,
        "must see SubagentUpdated on session_attach"
    );
    assert!(
        saw_mirrored_session_ref_tool,
        "must mirror root ToolCall carrying session_refs onto session_attach"
    );
    assert!(
        saw_mirrored_root_session_msg,
        "must mirror root SessionMessage onto session_attach"
    );
    assert!(
        saw_post_idle_tool_title_preserved,
        "post-idle tool_call_update must preserve original parent tool title"
    );
    assert!(
        saw_post_idle_text,
        "detached subagent must survive >1s idle timeout and stream post-idle output"
    );
    assert!(
        saw_after_perm_text,
        "post-idle permission prompt on session_attach must succeed"
    );
    assert!(
        saw_child_cancelled,
        "CancelSubagent while root is idle must cancel bg_child_1"
    );
    assert!(
        saw_bg_drained,
        "root must report background: [] after child cancels"
    );

    // Closing the session closes the attached session stream cleanly!
    let close_r = client
        .call_rpc(
            "agent.session_close",
            json!({ "session_id": sess_rec.session_id }),
        )
        .await
        .unwrap();
    assert!(close_r.error.is_none());

    let saw_close = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(f) = sess_rx.recv().await {
            if f.kind == FrameKind::Close {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    assert!(
        saw_close,
        "agent.session_close must cleanly close session_attach channel"
    );

    worker.shutdown();
    cloud.shutdown();
}

#[tokio::test]
async fn acp_v2_subagent_status_rpc_and_cold_resume_replay_start_e2e() {
    use sheepcote_proto::methods::AgentSessionAttachResult;

    let dir = tempfile::tempdir().unwrap();
    let workdir = dir.path().join("workspace");
    let child_wt = workdir.join("wt_child");
    std::fs::create_dir_all(&child_wt).unwrap();
    let canon_workdir = dunce::canonicalize(&workdir).unwrap();
    let canon_child_wt = dunce::canonicalize(&child_wt).unwrap();

    let script = dir.path().join("mock-acp-v2-status-replay.cjs");
    std::fs::write(
        &script,
        format!(
            r#"#!/usr/bin/env node
const readline = require("readline");
const rl = readline.createInterface({{ input: process.stdin, crlfDelay: Infinity }});
function send(obj) {{ process.stdout.write(JSON.stringify(obj) + "\n"); }}

const CHILD_CWD = {};

rl.on("line", (line) => {{
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  const {{ id, method, params }} = msg;
  if (method === "initialize") {{
    send({{
      jsonrpc: "2.0",
      id,
      result: {{
        protocolVersion: 2,
        info: {{ name: "mock-v2-status", version: "2.0.0" }},
        capabilities: {{ session: {{ status: {{}}, options: {{}} }} }}
      }}
    }});
    return;
  }}
  if (method === "session/resume") {{
    if (params.replayFrom && params.replayFrom.type === "start") {{
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: params.sessionId,
          update: {{
            sessionUpdate: "subagent_update",
            sessionId: "replayed_child_1",
            title: "Cold Replayed Explorer",
            description: "Recovered from replayFrom.start",
            cwd: CHILD_CWD,
            capabilities: {{ cancel: {{}} }},
            state: {{ state: "running" }}
          }}
        }}
      }});
      send({{
        jsonrpc: "2.0",
        method: "session/update",
        params: {{
          sessionId: params.sessionId,
          update: {{ sessionUpdate: "replay_complete" }}
        }}
      }});
    }}
    send({{ jsonrpc: "2.0", id, result: {{ configOptions: [] }} }});
    return;
  }}
  if (method === "session/status") {{
    if (params.sessionId === "replayed_child_1") {{
      send({{
        jsonrpc: "2.0",
        id,
        result: {{
          status: "open",
          state: {{
            state: "idle",
            stopReason: "error",
            error: {{ code: -32000, message: "lint failed" }},
            background: [{{ type: "subagent", sessionId: "grand_bg_1" }}]
          }}
        }}
      }});
    }} else {{
      send({{ jsonrpc: "2.0", id, error: {{ code: -32002, message: "Session not found" }} }});
    }}
    return;
  }}
  if (method === "session/options") {{
    if (params.sessionId === "replayed_child_1" && params.cwd === CHILD_CWD) {{
      send({{
        jsonrpc: "2.0",
        id,
        result: {{
          configOptions: [
            {{
              configId: "model",
              type: "select",
              name: "Model",
              category: "model",
              currentValue: "anthropic/claude-opus-5",
              options: [{{ value: "anthropic/claude-opus-5", name: "Claude Opus 5" }}]
            }}
          ]
        }}
      }});
    }} else {{
      send({{ jsonrpc: "2.0", id, result: {{ configOptions: [] }} }});
    }}
    return;
  }}
  if (method === "session/prompt") {{
    send({{ jsonrpc: "2.0", id, result: {{ messageId: "um_1" }} }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: params.sessionId,
        update: {{
          sessionUpdate: "agent_message_chunk",
          messageId: "am_1",
          content: {{ type: "text", text: "resumed-ok" }}
        }}
      }}
    }});
    send({{
      jsonrpc: "2.0",
      method: "session/update",
      params: {{
        sessionId: params.sessionId,
        update: {{ sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" }}
      }}
    }});
  }}
}});
"#,
            serde_json::to_string(&canon_child_wt.to_string_lossy().into_owned()).unwrap()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let alice_rec = PrincipalRecord::local_admin();
    let mut bob_rec = PrincipalRecord::local_admin();
    bob_rec.id = "bob".into();
    bob_rec.roles = vec!["member".into()];
    bob_rec.owner_user_id = Some("user_bob".into());
    let cloud = CloudRuntime::start(
        CloudConfig {
            state_dir: dir.path().join("cloud_status_state"),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let mut profiles = BTreeMap::new();
    profiles.insert("v2stat".into(), make_mock_profile(&script));
    let worker = WorkerRuntime::new(
        "local".into(),
        WorkerConfig {
            state_dir: dir.path().join("worker_status_state"),
            machine_allowed_roots: vec![canon_workdir.clone()],
            agent_profiles: profiles,
            ..Default::default()
        },
        None,
    )
    .unwrap();

    let (cloud_side, worker_side) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), cloud_side)
        .await;
    let _worker_sess = worker
        .register_over_framed_transport(worker_side, Some("local"))
        .await
        .unwrap();

    let client = connect_framed_client(&cloud, alice_rec.clone());
    let bob_client = connect_framed_client(&cloud, bob_rec);

    // Open session pointing at an existing native_session_id so Turn 1 performs a cold `session/resume`.
    let sess_rec: AgentSessionRecord = serde_json::from_value(
        client
            .call_rpc(
                "agent.session_open",
                json!({
                    "machine": "local",
                    "profile_id": "v2stat",
                    "native_session_id": "persisted_root_42",
                    "cwd": canon_workdir.to_string_lossy(),
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();

    // Start turn with `resume_replay: "start"` so ACP v2 `session/resume` receives `replayFrom: { type: "start" }`.
    let started: AgentTurnStartResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.turn_start",
                json!({
                    "session_id": sess_rec.session_id,
                    "prompt": [{ "type": "text", "text": "continue" }],
                    "resume_replay": "start",
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();

    let turn_att: AgentTurnAttachResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.turn_attach",
                json!({ "session_id": sess_rec.session_id, "turn_id": started.turn_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    let mut turn_rx = client.register_channel(turn_att.channel, 64);
    let mut saw_replayed_subagent = false;
    let mut saw_completed = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(f) = turn_rx.recv().await {
            if f.kind == FrameKind::Data {
                client.send_credit(turn_att.channel, f.payload.len() as u32);
                let env: AgentTurnStreamEnvelope = serde_json::from_slice(&f.payload).unwrap();
                match &env.event {
                    AgentTurnStreamEvent::SubagentUpdated {
                        session_id,
                        parent_session_id,
                        title,
                        cwd,
                        can_cancel: true,
                        ..
                    } if session_id == "replayed_child_1"
                        && parent_session_id == "persisted_root_42"
                        && title.as_deref() == Some("Cold Replayed Explorer")
                        && cwd.as_deref() == Some(canon_child_wt.to_string_lossy().as_ref()) =>
                    {
                        saw_replayed_subagent = true;
                    }
                    AgentTurnStreamEvent::TurnCompleted { final_text, .. } => {
                        assert_eq!(final_text, "resumed-ok");
                        saw_completed = true;
                        break;
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("timed out waiting for resumed turn");
    assert!(
        saw_replayed_subagent,
        "session/resume(replayFrom: start) must emit replayed SubagentUpdated"
    );
    assert!(saw_completed);

    // `session_attach` also receives the mirrored replayed SubagentUpdated!
    let sess_att: AgentSessionAttachResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.session_attach",
                json!({ "session_id": sess_rec.session_id }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    assert!(sess_att.last_seq >= 1);

    // Query `agent.subagent_status` with `include_options: true` on the warm pooled connection.
    let status: AgentSubagentStatusResult = serde_json::from_value(
        client
            .call_rpc(
                "agent.subagent_status",
                json!({
                    "session_id": sess_rec.session_id,
                    "child_session_id": "replayed_child_1",
                    "include_options": true,
                }),
            )
            .await
            .unwrap()
            .result
            .unwrap(),
    )
    .unwrap();
    assert_eq!(status.session_id, sess_rec.session_id);
    assert_eq!(status.child_session_id, "replayed_child_1");
    assert_eq!(status.status, "open");
    assert_eq!(status.state.as_deref(), Some("idle"));
    assert_eq!(status.stop_reason.as_deref(), Some("error"));
    assert_eq!(status.error_message.as_deref(), Some("lint failed"));
    assert_eq!(
        status.background,
        Some(vec![
            sheepcote_proto::methods::AgentBackgroundWork::Subagent {
                session_id: "grand_bg_1".into()
            }
        ])
    );
    assert_eq!(
        status.cwd.as_deref(),
        Some(canon_child_wt.to_string_lossy().as_ref())
    );
    let opts = status
        .config_options
        .expect("include_options should return config_options");
    assert_eq!(opts.len(), 1);
    assert_eq!(opts[0].id, "model");
    assert_eq!(opts[0].current_value, "anthropic/claude-opus-5");

    // Unregistered child_session_id returns NotFound (does not probe arbitrary backend sessions).
    let missing_r = client
        .call_rpc(
            "agent.subagent_status",
            json!({
                "session_id": sess_rec.session_id,
                "child_session_id": "unknown_child",
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        missing_r.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::NotFound)
    );

    // Cross-owner call returns Forbidden.
    let forbidden_r = bob_client
        .call_rpc(
            "agent.subagent_status",
            json!({
                "session_id": sess_rec.session_id,
                "child_session_id": "replayed_child_1",
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        forbidden_r.error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::Forbidden)
    );

    worker.shutdown();
    cloud.shutdown();
}
