//! Phase 3 optional `InboxBridge`: consumes Cloud `inbox.poll` over the Worker's authenticated
//! `role = "node"` upstream tunnel and drives local `HarnessManager` in headless `ApprovalMode::Policy`.

use crate::harness::manager::HarnessManager;
use crate::security::WorkerLocalSandbox;
use crate::session::SessionHandle;
use base64::Engine;
use serde_json::{json, Value};
use sheepcote_core::config::AgentInboxBridgeConfig;
use sheepcote_proto::frame::FrameKind;
use sheepcote_proto::methods::{
    AgentPromptBlock, EventEnvelope, EventPayload, InboxLeaseResult, InboxMessage, InboxPollResult,
    StoreGetResult, StoreRef,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct ThreadBinding {
    session_id: String,
    native_session_id: Option<String>,
}

/// Spawns `InboxBridge` loops for all enabled `[worker.agent_profiles.<id>.inbox_bridge]` profiles
/// bound to an active upstream Cloud `SessionHandle`.
pub fn spawn_inbox_bridges_for_session(
    machine_id: String,
    upstream: SessionHandle,
    harness: HarnessManager,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    cancel: CancellationToken,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::new();
    for (profile_id, profile_cfg) in harness.enabled_inbox_bridge_profiles() {
        let Some(bridge_cfg) = profile_cfg.inbox_bridge else {
            continue;
        };
        if !bridge_cfg.enabled || bridge_cfg.agent_id.trim().is_empty() {
            continue;
        }
        let bridge = InboxBridge::new(
            machine_id.clone(),
            profile_id,
            bridge_cfg,
            upstream.clone(),
            harness.clone(),
            Arc::clone(&sandbox),
        );
        let c = cancel.clone();
        handles.push(tokio::spawn(async move {
            bridge.run(c).await;
        }));
    }
    handles
}

/// Headless bridge connecting a Cloud logical `agent_id` (`inbox.*`) to a local Worker `HarnessManager` profile.
pub struct InboxBridge {
    machine_id: String,
    profile_id: String,
    cfg: AgentInboxBridgeConfig,
    upstream: SessionHandle,
    harness: HarnessManager,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    threads: Arc<Mutex<HashMap<String, ThreadBinding>>>,
    active_cancels: Arc<Mutex<HashMap<String, CancellationToken>>>,
    pending_cancel_ids: Arc<Mutex<std::collections::HashSet<String>>>,
}

impl InboxBridge {
    pub fn new(
        machine_id: String,
        profile_id: String,
        cfg: AgentInboxBridgeConfig,
        upstream: SessionHandle,
        harness: HarnessManager,
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    ) -> Self {
        Self {
            machine_id,
            profile_id,
            cfg,
            upstream,
            harness,
            sandbox,
            threads: Arc::new(Mutex::new(HashMap::new())),
            active_cancels: Arc::new(Mutex::new(HashMap::new())),
            pending_cancel_ids: Arc::new(Mutex::new(std::collections::HashSet::new())),
        }
    }

    pub async fn run(self, cancel: CancellationToken) {
        let agent_id = self.cfg.agent_id.clone();

        // 1) Register logical agent on Cloud
        let reg_params = json!({
            "agent_id": agent_id,
            "machine_id": self.machine_id,
            "labels": self.cfg.labels,
            "allow_from": self.cfg.allow_from,
            "allowed_pollers": self.cfg.allowed_pollers,
        });
        if let Err(e) = self.upstream.call_rpc("agent.register", reg_params).await {
            tracing::warn!(agent_id = %agent_id, error = %e, "InboxBridge agent.register failed");
            return;
        }

        // 2) Background heartbeat loop
        let hb_cancel = cancel.clone();
        let hb_sess = self.upstream.clone();
        let hb_agent = agent_id.clone();
        let hb_interval = Duration::from_secs(self.cfg.heartbeat_interval_s.max(5));
        let hb_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(hb_interval);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = hb_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        if hb_sess.is_closed() {
                            break;
                        }
                        let _ = hb_sess.call_rpc("agent.heartbeat", json!({ "agent_id": hb_agent })).await;
                    }
                }
            }
        });

        // 3) Subscribe to `InboxCancelRequested` events for active-turn cancellation
        let cancel_listener_task = self.spawn_cancel_listener(cancel.clone()).await;

        // 4) Main `inbox.poll` loop
        let poll_wait_ms = if self.cfg.poll_wait_ms == 0 {
            15_000
        } else {
            self.cfg.poll_wait_ms
        };

        loop {
            if cancel.is_cancelled() || self.upstream.is_closed() {
                break;
            }

            let poll_fut = self.upstream.call_rpc(
                "inbox.poll",
                json!({
                    "agent_id": agent_id,
                    "wait_ms": poll_wait_ms,
                }),
            );
            let resp = tokio::select! {
                _ = cancel.cancelled() => break,
                r = poll_fut => r,
            };

            let Ok(rpc_resp) = resp else {
                if self.upstream.is_closed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            };
            let Some(res_val) = rpc_resp.result else {
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            };
            let Ok(poll_res) = serde_json::from_value::<InboxPollResult>(res_val) else {
                continue;
            };
            let Some(msg) = poll_res.message else {
                continue;
            };

            self.process_message(msg, cancel.clone()).await;
        }

        hb_task.abort();
        if let Some(t) = cancel_listener_task {
            t.abort();
        }
    }

    async fn spawn_cancel_listener(
        &self,
        cancel: CancellationToken,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let sub_resp = self
            .upstream
            .call_rpc("events.subscribe", json!({ "scopes": ["inbox"] }))
            .await
            .ok()?;
        let ch = sub_resp.result?.get("channel")?.as_u64()? as u32;

        let mut rx = self.upstream.register_channel(ch, 64);
        let sess = self.upstream.clone();
        let active_cancels = Arc::clone(&self.active_cancels);
        let pending_cancel_ids = Arc::clone(&self.pending_cancel_ids);
        let target_agent = self.cfg.agent_id.clone();

        Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    frame = rx.recv() => {
                        let Some(f) = frame else { break };
                        if f.kind == FrameKind::Close {
                            break;
                        }
                        if f.kind == FrameKind::Data {
                            let n = f.payload.len() as u32;
                            if let Ok(env) = serde_json::from_slice::<EventEnvelope>(&f.payload) {
                                if let EventPayload::InboxCancelRequested { msg_id, agent_id } = env.payload {
                                    if agent_id == target_agent {
                                        if let Some(tok) = active_cancels.lock().unwrap().get(&msg_id) {
                                            tok.cancel();
                                        } else {
                                            pending_cancel_ids.lock().unwrap().insert(msg_id);
                                        }
                                    }
                                }
                            }
                            sess.send_credit(ch, n);
                        }
                    }
                }
            }
            sess.unregister_channel(ch);
        }))
    }

    async fn process_message(&self, msg: InboxMessage, bridge_cancel: CancellationToken) {
        let Some(lease_id) = msg.lease_id.clone() else {
            return;
        };
        let msg_id = msg.msg_id.clone();

        // Register cancel token BEFORE calling `inbox.ack` so an immediate `InboxCancelRequested`
        // event triggered right after `Acked` can never race ahead of registration!
        let turn_cancel = bridge_cancel.child_token();
        if msg.cancel_requested || self.pending_cancel_ids.lock().unwrap().remove(&msg_id) {
            turn_cancel.cancel();
        }
        self.active_cancels
            .lock()
            .unwrap()
            .insert(msg_id.clone(), turn_cancel.clone());

        // Both delivery and expiry are stamped by Cloud, not the worker's wall clock.
        let delivered_ms = msg.updated_at_ms;
        let received = tokio::time::Instant::now();
        let lease = self
            .upstream
            .call_rpc(
                "inbox.ack",
                json!({ "msg_id": msg_id, "lease_id": lease_id }),
            )
            .await
            .ok()
            .and_then(|r| r.result)
            .and_then(|v| serde_json::from_value::<InboxLeaseResult>(v).ok());
        let Some(mut lease) = lease else {
            self.active_cancels.lock().unwrap().remove(&msg_id);
            return;
        };

        // Keep the lease while waiting for workspace admission as well as during execution.
        let lease_cancel = turn_cancel.clone();
        let hold_stop = CancellationToken::new();
        let hold_stop_c = hold_stop.clone();
        let hold_sess = self.upstream.clone();
        let hold_mid = msg_id.clone();
        let hold_lid = lease_id.clone();
        let hold_task = tokio::spawn(async move {
            loop {
                let deadline = received
                    + Duration::from_millis(lease.lease_expires_at_ms.saturating_sub(delivered_ms));
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    lease_cancel.cancel();
                    return;
                }
                let delay = (remaining / 2).min(Duration::from_secs(25));
                tokio::select! {
                    _ = hold_stop_c.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
                let hold = hold_sess.call_rpc(
                    "inbox.hold",
                    json!({ "msg_id": hold_mid, "lease_id": hold_lid, "extend_ms": 60_000 }),
                );
                let Some(renewed) = tokio::time::timeout_at(deadline, hold)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .and_then(|r| r.result)
                    .and_then(|v| serde_json::from_value(v).ok())
                else {
                    lease_cancel.cancel();
                    return;
                };
                lease = renewed;
            }
        });

        // 3) Resolve cwd & download attachments via `msg_id` implicit read auth into sandboxed staging dir
        let resolved_cwd = self.resolve_cwd();
        let mut staged_dir: Option<PathBuf> = None;
        let prompt_result = self
            .build_prompt_with_attachments(&msg, resolved_cwd.as_deref(), &mut staged_dir)
            .await;

        let exec_result = match prompt_result {
            Ok(prompt_blocks) => {
                let (session_id, native_sid) = self.resolve_thread_binding(&msg.thread_id).await;
                let cwd_str = resolved_cwd
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned());
                self.harness
                    .run_turn_direct(
                        &self.profile_id,
                        session_id.clone(),
                        native_sid,
                        cwd_str.as_deref(),
                        prompt_blocks,
                        turn_cancel.clone(),
                    )
                    .await
                    .map(|outcome| (session_id, outcome))
            }
            Err(reason) => Err(sheepcote_proto::rpc::RpcError::from_kind(
                sheepcote_proto::rpc::ErrorKind::Unavailable,
                reason,
            )),
        };

        // 4) Cleanup hold task, cancel tracking, and staged attachment temp dir
        hold_stop.cancel();
        hold_task.abort();
        self.active_cancels.lock().unwrap().remove(&msg_id);
        if let Some(dir) = staged_dir {
            let _ = tokio::fs::remove_dir_all(dir).await;
        }

        // 5) Reply or Fail back to Cloud
        match exec_result {
            Ok((session_id, outcome)) => {
                if let Some(ref nsid) = outcome.native_session_id {
                    self.save_thread_binding(&msg.thread_id, session_id, nsid.clone())
                        .await;
                }
                let reply_payload = json!({
                    "text": outcome.final_text,
                    "stop_reason": outcome.stop_reason,
                    "native_session_id": outcome.native_session_id,
                    "usage": outcome.usage,
                    "duration_ms": outcome.duration_ms,
                });
                let _ = self
                    .upstream
                    .call_rpc(
                        "inbox.reply",
                        json!({
                            "msg_id": msg_id,
                            "lease_id": lease_id,
                            "payload": reply_payload,
                        }),
                    )
                    .await;
            }
            Err(err) => {
                let _ = self
                    .upstream
                    .call_rpc(
                        "inbox.fail",
                        json!({
                            "msg_id": msg_id,
                            "lease_id": lease_id,
                            "reason": err.message,
                        }),
                    )
                    .await;
            }
        }
    }

    fn resolve_cwd(&self) -> Option<PathBuf> {
        let sb = self.sandbox.read().unwrap();
        if let Some(ref cfg_cwd) = self.cfg.default_cwd {
            if let Ok(valid) = sb.validate_path(&cfg_cwd.to_string_lossy(), false) {
                return Some(valid);
            }
        }
        sb.default_cwd()
    }

    async fn build_prompt_with_attachments(
        &self,
        msg: &InboxMessage,
        cwd: Option<&Path>,
        staged_dir_out: &mut Option<PathBuf>,
    ) -> Result<Vec<AgentPromptBlock>, String> {
        let mut blocks = Vec::new();
        let prompt_text = extract_prompt_text(&msg.payload);
        if !prompt_text.is_empty() {
            blocks.push(AgentPromptBlock::Text { text: prompt_text });
        }

        if !msg.attachments.is_empty() {
            let base = cwd.ok_or_else(|| {
                "cannot stage inbox attachments: no valid default_cwd in machine_allowed_roots"
                    .to_string()
            })?;
            let staging_dir = base.join(".sheepcote-inbox-staging").join(&msg.msg_id);
            tokio::fs::create_dir_all(&staging_dir)
                .await
                .map_err(|e| format!("failed creating attachment staging dir: {e}"))?;
            *staged_dir_out = Some(staging_dir.clone());

            for (idx, att) in msg.attachments.iter().enumerate() {
                let path = self
                    .download_attachment(&msg.msg_id, att, &staging_dir, idx)
                    .await?;
                blocks.push(AgentPromptBlock::LocalFile {
                    path: path.to_string_lossy().into_owned(),
                    mime_type: None,
                    name: Some(att.key.clone()),
                });
            }
        }

        if blocks.is_empty() {
            blocks.push(AgentPromptBlock::Text {
                text: String::new(),
            });
        }
        Ok(blocks)
    }

    async fn download_attachment(
        &self,
        msg_id: &str,
        att: &StoreRef,
        staging_dir: &Path,
        idx: usize,
    ) -> Result<PathBuf, String> {
        let resp = self
            .upstream
            .call_rpc(
                "store.get",
                json!({
                    "namespace": att.namespace,
                    "key": att.key,
                    "msg_id": msg_id,
                }),
            )
            .await
            .map_err(|e| format!("store.get attachment failed: {e}"))?;

        if let Some(err) = resp.error {
            return Err(format!("store.get attachment error: {}", err.message));
        }
        let get_res: StoreGetResult = resp
            .result
            .ok_or_else(|| "empty store.get result".to_string())
            .and_then(|v| {
                serde_json::from_value(v).map_err(|e| format!("decode store.get: {e}"))
            })?;

        let raw_bytes = if let Some(b64) = get_res.content_b64 {
            base64::engine::general_purpose::STANDARD
                .decode(&b64)
                .map_err(|e| format!("decode attachment base64: {e}"))?
        } else if let Some(utf8) = get_res.content_utf8 {
            utf8.into_bytes()
        } else {
            return Err(format!(
                "attachment `{}/{}` exceeded inline store.get cap",
                att.namespace, att.key
            ));
        };

        let safe_name = sanitize_attachment_name(&att.key, idx);
        let dest = staging_dir.join(safe_name);
        tokio::fs::write(&dest, &raw_bytes)
            .await
            .map_err(|e| format!("write staged attachment: {e}"))?;
        Ok(dest)
    }

    async fn resolve_thread_binding(&self, thread_id: &str) -> (String, Option<String>) {
        if let Some(existing) = self.threads.lock().unwrap().get(thread_id).cloned() {
            return (existing.session_id, existing.native_session_id);
        }

        // Optional persistent lookup from node-private Cloud store namespace
        if let Some(ref ns) = self.cfg.thread_store_namespace {
            if let Ok(resp) = self
                .upstream
                .call_rpc("store.get", json!({ "namespace": ns, "key": thread_id }))
                .await
            {
                if let Some(res_val) = resp.result {
                    if let Ok(get_res) = serde_json::from_value::<StoreGetResult>(res_val) {
                        let raw = get_res.content_utf8.or_else(|| {
                            get_res.content_b64.and_then(|b| {
                                base64::engine::general_purpose::STANDARD
                                    .decode(b)
                                    .ok()
                                    .and_then(|v| String::from_utf8(v).ok())
                            })
                        });
                        if let Some(json_str) = raw {
                            if let Ok(val) = serde_json::from_str::<Value>(&json_str) {
                                if let Some(nsid) =
                                    val.get("native_session_id").and_then(Value::as_str)
                                {
                                    let sid = val
                                        .get("session_id")
                                        .and_then(Value::as_str)
                                        .map(ToString::to_string)
                                        .unwrap_or_else(|| format!("ags_ib_{thread_id}"));
                                    let binding = ThreadBinding {
                                        session_id: sid.clone(),
                                        native_session_id: Some(nsid.to_string()),
                                    };
                                    self.threads
                                        .lock()
                                        .unwrap()
                                        .insert(thread_id.to_string(), binding);
                                    return (sid, Some(nsid.to_string()));
                                }
                            }
                        }
                    }
                }
            }
        }

        let sid = format!("ags_ib_{thread_id}");
        self.threads.lock().unwrap().insert(
            thread_id.to_string(),
            ThreadBinding {
                session_id: sid.clone(),
                native_session_id: None,
            },
        );
        (sid, None)
    }

    async fn save_thread_binding(
        &self,
        thread_id: &str,
        session_id: String,
        native_session_id: String,
    ) {
        self.threads.lock().unwrap().insert(
            thread_id.to_string(),
            ThreadBinding {
                session_id: session_id.clone(),
                native_session_id: Some(native_session_id.clone()),
            },
        );
        if let Some(ref ns) = self.cfg.thread_store_namespace {
            let body = json!({
                "session_id": session_id,
                "native_session_id": native_session_id,
            })
            .to_string();
            let _ = self
                .upstream
                .call_rpc(
                    "store.put",
                    json!({
                        "namespace": ns,
                        "key": thread_id,
                        "content_utf8": body,
                    }),
                )
                .await;
        }
    }
}

fn extract_prompt_text(payload: &Value) -> String {
    if let Some(s) = payload.as_str() {
        return s.to_string();
    }
    if let Some(obj) = payload.as_object() {
        for key in ["prompt", "text", "message", "instruction"] {
            if let Some(s) = obj.get(key).and_then(Value::as_str) {
                return s.to_string();
            }
        }
    }
    serde_json::to_string(payload).unwrap_or_default()
}

fn sanitize_attachment_name(key: &str, idx: usize) -> String {
    let base = key
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("attachment")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect::<String>();
    let clean = base.trim_matches('.');
    if clean.is_empty() {
        format!("attachment_{idx}")
    } else {
        format!("{idx}_{clean}")
    }
}
