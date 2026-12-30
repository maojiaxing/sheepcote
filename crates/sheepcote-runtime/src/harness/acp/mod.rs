//! Generic ACP v1/v2 `Harness` implementation (`AcpHarness`) with built-in Presets (Phase 1
//! flagship: `pi` / `pi-acp`), `launch_key` pooling, `session/fork|resume|load|new`,
//! runtime model/effort/mode switching, attachment routing, and graceful `session/cancel`.

pub mod codec;
mod managed;
pub mod mapper;
pub mod model_catalog;
pub mod pool;
pub mod presets;

use crate::harness::acp::codec::{AcpConn, InboundAgentNotification, InboundAgentRequest};
use crate::harness::acp::mapper::{
    parse_initialize_result, parse_permission_request, parse_session_meta, AcpEventMapper,
    NegotiatedAgentInfo, NegotiatedSessionMeta, SubagentRegistry,
};
use crate::harness::acp::pool::{
    collect_mcp_secrets, compute_launch_key, AcpPool, AppliedSessionOptions, PooledAcpEntry,
};
use crate::harness::acp::presets::{
    binary_fingerprint, gui_extra_search_dirs, preset_display_name, probe_preset_auth_status,
    read_only_cli_enforced, resolve_acp_command, resolve_binary_in_path_with_extras,
    ResolvedAcpCommand,
};
use crate::harness::{
    EventScope, ForkSessionRequest, ForkSessionResult, Harness, HarnessError, HarnessKind,
    HostBridges, PermissionBroker, PermissionDecision, ResolvedPromptBlock, TurnEventSink,
    TurnOutcome, TurnRequest,
};
use async_trait::async_trait;
use base64::Engine;
use serde_json::{json, Value};
use sheepcote_core::config::{AgentModelStrategy, AgentProfileConfig};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentHarnessCapabilities, AgentProfileInfo, AgentProfileSource,
    AgentResumeReplayMode, AgentSubagentStatusResult, AgentTurnPhase, AgentTurnStreamEvent,
    McpServerSpec,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

const PROBE_CACHE_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
struct ProbeCache {
    checked_at: Instant,
    available: bool,
    version: Option<String>,
    capabilities: AgentHarnessCapabilities,
}

#[derive(Clone)]
struct LegacyLaunch {
    claim: crate::harness::workspace::WorkspaceClaim,
    command: ResolvedAcpCommand,
    key: String,
}

/// First-class ACP v1/v2 `Harness` implementation.
#[derive(Clone)]
pub struct AcpHarness {
    managed: Option<Arc<managed::Managed>>,
    legacy: Option<LegacyLaunch>,
    profile_id: String,
    profile: AgentProfileConfig,
    pool: AcpPool,
    cancel_grace: Duration,
    max_image_bytes: usize,
    probe_cache: Arc<Mutex<Option<ProbeCache>>>,
}

impl AcpHarness {
    pub fn new(
        profile_id: String,
        profile: AgentProfileConfig,
        default_idle_timeout_s: u64,
        cancel_grace_s: u64,
        max_image_bytes: usize,
    ) -> Self {
        let idle_s = profile
            .idle_timeout_s
            .unwrap_or(default_idle_timeout_s)
            .max(1);
        Self {
            managed: None,
            legacy: None,
            profile_id,
            profile,
            pool: AcpPool::new(Duration::from_secs(idle_s)),
            cancel_grace: Duration::from_secs(cancel_grace_s.max(1)),
            max_image_bytes,
            probe_cache: Arc::new(Mutex::new(None)),
        }
    }

    pub(super) async fn probe_commands(
        &self,
        refresh: bool,
    ) -> Option<Vec<sheepcote_proto::methods::AgentAvailableCommand>> {
        model_catalog::cached_command_catalog(
            self.profile.preset.as_deref(),
            self.profile.env.get("PATH").map(String::as_str),
            &gui_extra_search_dirs(),
            &self.profile.env,
            refresh,
        )
        .await
    }

    pub fn pool(&self) -> &AcpPool {
        &self.pool
    }

    /// Synchronously kills all pooled process groups (used by `WorkerLifecycleGuard::shutdown_all`).
    pub fn force_kill_all_sync(&self) {
        self.pool.force_kill_all_sync();
    }

    /// Retires idle processes and marks active processes retiring (used by config hot-reload).
    pub async fn retire(&self) {
        self.pool.retire_all().await;
    }

    pub(super) fn launch(
        &self,
        model: Option<&str>,
        cwd: &Path,
        dirs: &[PathBuf],
        access: AgentAccessLevel,
        env: &BTreeMap<String, String>,
        servers: &[McpServerSpec],
    ) -> (ResolvedAcpCommand, String) {
        // Use the exact command and pool key checked at workspace admission.
        if let Some(legacy) = &self.legacy {
            return (legacy.command.clone(), legacy.key.clone());
        }
        let command = resolve_acp_command(&self.profile, model, dirs, access);
        let fingerprint = binary_fingerprint(&command.program, env.get("PATH").map(String::as_str));
        let key = compute_launch_key(
            &self.profile_id,
            &command.program,
            &command.args,
            cwd,
            env,
            servers,
            &fingerprint,
        );
        (command, key)
    }

    fn update_probe_from_initialize(&self, info: &NegotiatedAgentInfo) {
        let mut caps = info.capabilities.clone();
        caps.read_only_cli_enforced = read_only_cli_enforced(&self.profile);
        let mut cache = self.probe_cache.lock().unwrap();
        *cache = Some(ProbeCache {
            checked_at: Instant::now(),
            available: true,
            version: info.version.clone(),
            capabilities: caps,
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_entry(
        &self,
        session_id: &str,
        launch_key: String,
        command: &ResolvedAcpCommand,
        cwd: &Path,
        env: &BTreeMap<String, String>,
        servers: &[McpServerSpec],
        sink: Option<&Arc<dyn TurnEventSink>>,
    ) -> Result<PooledAcpEntry, HarnessError> {
        let client = json!({"name": "sheepcote", "version": env!("CARGO_PKG_VERSION")});
        let mut requested = 2;
        loop {
            let conn = if let Some(managed) = &self.managed {
                managed
                    .spawn(command, cwd, env, collect_mcp_secrets(servers), sink)
                    .await?
            } else {
                // A retired warm writer may still be draining or quarantined after checkout.
                if self.legacy.as_ref().is_some_and(|l| !l.claim.exclusive()) {
                    return Err(HarnessError::Unavailable(
                        "previous ACP writer not released".into(),
                    ));
                }
                let conn = AcpConn::spawn(
                    &command.program,
                    &command.args,
                    cwd,
                    env,
                    collect_mcp_secrets(servers),
                )?;
                if let Some(legacy) = &self.legacy {
                    // Idle legacy ACP may still own detached writers.
                    conn.writer.lock().unwrap().claim = Some(legacy.claim.clone());
                }
                conn
            };
            let subagents = Arc::new(Mutex::new(SubagentRegistry::default()));
            let commands = mapper::CommandSnapshot::default();
            self.pool
                .register_active(
                    session_id,
                    conn.clone(),
                    Arc::clone(&subagents),
                    cwd,
                    Arc::clone(&commands),
                )
                .await;
            if let Some(sink) = sink {
                sink.emit(AgentTurnStreamEvent::PhaseChanged {
                    phase: AgentTurnPhase::Initializing,
                    detail: None,
                })
                .await;
            }
            let params = if requested == 2 {
                json!({"protocolVersion": 2, "info": client, "capabilities": {}})
            } else {
                json!({
                    "protocolVersion": 1,
                    "clientInfo": client,
                    "clientCapabilities": { "subagents": {} }
                })
            };
            let init =
                tokio::time::timeout(Duration::from_secs(30), conn.request("initialize", params))
                    .await
                    .unwrap_or_else(|_| Err((-32099, "initialize timed out".into())));
            let res = match init {
                Ok(res) => res,
                Err((code, msg)) => {
                    let exited = self.pool.discard_active(session_id, &conn).await;
                    if self.managed.is_some() && (!exited || code == -32099) {
                        return Err(HarnessError::Protocol(
                            "ACP initialization interrupted".into(),
                        ));
                    }
                    // Strict v1 adapters may reject v2 or exit. Never retry a session operation.
                    if requested == 2
                        && (matches!(code, -32022 | -32602 | -32600 | -32099)
                            || msg
                                .to_ascii_lowercase()
                                .contains("unsupported protocol version"))
                    {
                        requested = 1;
                        continue;
                    }
                    return Err(HarnessError::Protocol(format!(
                        "ACP initialize failed ({code}): {msg}"
                    )));
                }
            };
            // Some legacy agents echo the requested version but only implement the v1 schema.
            if requested == 2
                && res["protocolVersion"] == 2
                && res.get("capabilities").is_none()
                && res["agentCapabilities"].is_object()
            {
                if !self.pool.discard_active(session_id, &conn).await && self.managed.is_some() {
                    return Err(HarnessError::Protocol(
                        "ACP launcher exit unconfirmed".into(),
                    ));
                }
                requested = 1;
                continue;
            }
            let mut agent_info = parse_initialize_result(&res);
            agent_info.capabilities.read_only_cli_enforced = read_only_cli_enforced(&self.profile);
            let valid = match res.get("protocolVersion") {
                Some(v) => v == 1 || (requested == 2 && v == 2),
                None => res["agentCapabilities"].is_object() || res["agentInfo"].is_object(),
            };
            if !valid || !agent_info.capabilities.supports_sessions {
                self.pool.discard_active(session_id, &conn).await;
                return Err(HarnessError::Protocol(
                    "ACP initialize returned an unsupported version or no session support".into(),
                ));
            }
            self.update_probe_from_initialize(&agent_info);
            self.pool
                .set_active_agent_info(session_id, agent_info.clone())
                .await;
            return Ok(PooledAcpEntry {
                launch_key,
                session_id: session_id.into(),
                cwd: cwd.to_owned(),
                conn,
                agent_info,
                loaded_native_session_id: None,
                models: None,
                modes: None,
                config_options: Vec::new(),
                commands,
                applied_options: AppliedSessionOptions::default(),
                subagents,
                has_active_background: Arc::new(AtomicBool::new(false)),
                retiring: false,
                last_used: Instant::now(),
                idle_reaper: None,
            });
        }
    }

    fn session_params(
        servers: &[McpServerSpec],
        agent_info: &NegotiatedAgentInfo,
        cwd: &Path,
        extra_dirs: &[PathBuf],
        env_path: Option<&str>,
    ) -> Value {
        let mut out = Vec::new();
        for spec in servers {
            match spec {
                McpServerSpec::Stdio {
                    name,
                    command,
                    args,
                    env,
                } => {
                    let env_arr: Vec<Value> = env
                        .iter()
                        .map(|(k, v)| json!({ "name": k, "value": v }))
                        .collect();
                    if !agent_info.supports_stdio_mcp {
                        continue;
                    }
                    let mut spec =
                        json!({"name": name, "command": command, "args": args, "env": env_arr});
                    if agent_info.protocol_version == 2 {
                        spec["type"] = json!("stdio");
                        if !Path::new(command).is_absolute() {
                            let path = if Path::new(command).components().count() > 1 {
                                Some(cwd.join(command))
                            } else {
                                resolve_binary_in_path_with_extras(command, env_path, &[])
                            };
                            if let Some(path) = path {
                                spec["command"] = json!(path);
                            }
                        }
                    }
                    out.push(spec);
                }
                McpServerSpec::Http { name, url, headers } => {
                    if !agent_info.capabilities.supports_http_mcp {
                        continue;
                    }
                    let hdr_arr: Vec<Value> = headers
                        .iter()
                        .map(|(k, v)| json!({ "name": k, "value": v }))
                        .collect();
                    out.push(json!({
                        "type": "http",
                        "name": name,
                        "url": url,
                        "headers": hdr_arr,
                    }));
                }
                McpServerSpec::Sse { name, url, headers } => {
                    if !agent_info.supports_sse_mcp {
                        continue;
                    }
                    let hdr_arr: Vec<Value> = headers
                        .iter()
                        .map(|(k, v)| json!({ "name": k, "value": v }))
                        .collect();
                    out.push(json!({
                        "type": "sse",
                        "name": name,
                        "url": url,
                        "headers": hdr_arr,
                    }));
                }
            }
        }
        let mut params = json!({"cwd":cwd, "mcpServers":out});
        if agent_info.supports_additional_dirs && !extra_dirs.is_empty() {
            params["additionalDirectories"] = json!(extra_dirs);
        }
        params
    }

    async fn build_prompt_blocks(
        &self,
        blocks: &[ResolvedPromptBlock],
        caps: &AgentHarnessCapabilities,
        sink: &Arc<dyn TurnEventSink>,
    ) -> Vec<Value> {
        let mut out = Vec::new();
        for block in blocks {
            match block {
                ResolvedPromptBlock::Text { text } => {
                    out.push(json!({
                        "type": "text",
                        "text": text,
                    }));
                }
                ResolvedPromptBlock::LocalFile {
                    path,
                    mime_type,
                    name,
                } => {
                    let inferred_mime = mime_type
                        .clone()
                        .unwrap_or_else(|| infer_mime_from_path(path));
                    let is_image = inferred_mime.starts_with("image/");

                    if is_image && caps.supports_image_prompt {
                        match tokio::fs::metadata(path).await {
                            Ok(meta) if meta.len() as usize <= self.max_image_bytes => {
                                match tokio::fs::read(path).await {
                                    Ok(bytes) => {
                                        let b64 = base64::engine::general_purpose::STANDARD
                                            .encode(&bytes);
                                        out.push(json!({
                                            "type": "image",
                                            "mimeType": inferred_mime,
                                            "data": b64,
                                        }));
                                        continue;
                                    }
                                    Err(e) => {
                                        sink.emit(AgentTurnStreamEvent::Warning {
                                            message: format!(
                                                "failed reading image `{}` ({e}); falling back to path text",
                                                path.display()
                                            ),
                                        })
                                        .await;
                                    }
                                }
                            }
                            Ok(meta) => {
                                sink.emit(AgentTurnStreamEvent::Warning {
                                    message: format!(
                                        "image `{}` ({} bytes) exceeds agent_max_image_bytes ({}); falling back to path text",
                                        path.display(),
                                        meta.len(),
                                        self.max_image_bytes
                                    ),
                                })
                                .await;
                            }
                            Err(e) => {
                                sink.emit(AgentTurnStreamEvent::Warning {
                                    message: format!(
                                        "failed inspecting image `{}` ({e}); falling back to path text",
                                        path.display()
                                    ),
                                })
                                .await;
                            }
                        }
                    }

                    if caps.supports_resource_link {
                        let uri = path_to_file_uri(path);
                        let display_name = name.clone().unwrap_or_else(|| {
                            path.file_name()
                                .map(|n| n.to_string_lossy().into_owned())
                                .unwrap_or_else(|| path.display().to_string())
                        });
                        out.push(json!({
                            "type": "resource_link",
                            "uri": uri,
                            "name": display_name,
                            "mimeType": inferred_mime,
                        }));
                    } else {
                        let label = name
                            .as_deref()
                            .map(|n| format!(" ({n})"))
                            .unwrap_or_default();
                        out.push(json!({
                            "type": "text",
                            "text": format!(
                                "[Attached local file{label}: {} (mime: {inferred_mime}) — please read this file directly if needed]",
                                path.display()
                            ),
                        }));
                    }
                }
            }
        }
        out
    }

    async fn set_config(
        entry: &PooledAcpEntry,
        sid: &str,
        key: &str,
        value: &str,
    ) -> Result<Value, (i32, String)> {
        let mut params = json!({"sessionId":sid, "configId":key, "value":value});
        if entry.agent_info.protocol_version == 2 {
            let boolean = entry
                .config_options
                .iter()
                .any(|o| o.id == key && o.value_type.as_deref() == Some("boolean"));
            if boolean {
                params["type"] = json!("boolean");
                params["value"] = json!(value
                    .parse::<bool>()
                    .map_err(|_| (-32602, "expected true or false".to_owned()))?);
            } else {
                params["type"] = json!("id");
            }
        }
        entry
            .conn
            .request("session/set_config_option", params)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_runtime_overrides(
        &self,
        entry: &mut PooledAcpEntry,
        native_session_id: &str,
        model_strategy: AgentModelStrategy,
        model_config_id: &str,
        requested_model: Option<&str>,
        requested_effort: Option<&str>,
        requested_mode: Option<&str>,
        requested_overrides: &BTreeMap<String, String>,
        sink: &Arc<dyn TurnEventSink>,
    ) {
        // 1) Model override (for ACP-runtime switchable backends)
        if let Some(model) = requested_model {
            if model_strategy != AgentModelStrategy::CliArg
                && entry.applied_options.model.as_deref() != Some(model)
            {
                let v2 = entry.agent_info.protocol_version == 2;
                let model_id = entry
                    .config_options
                    .iter()
                    .find(|o| {
                        v2 && model_config_id == "model" && o.category.as_deref() == Some("model")
                    })
                    .map(|o| o.id.as_str())
                    .unwrap_or(model_config_id);
                let set_model = || {
                    entry.conn.request(
                        "session/set_model",
                        json!({"sessionId": native_session_id, "modelId": model}),
                    )
                };
                let result = if !v2 && model_strategy == AgentModelStrategy::AcpSetModel {
                    set_model().await
                } else {
                    match Self::set_config(entry, native_session_id, model_id, model).await {
                        Err(_) if !v2 => set_model().await,
                        result => result,
                    }
                };
                match result {
                    Ok(res) => {
                        refresh_meta_from_config_response(entry, &res);
                        entry.applied_options.model = Some(model.to_string());
                    }
                    Err((_, msg)) => {
                        sink.emit(AgentTurnStreamEvent::Warning {
                            message: format!("failed setting model `{model}`: {msg}"),
                        })
                        .await
                    }
                }
            }
        }

        // 2) Effort override
        if let Some(effort) = requested_effort {
            if entry.applied_options.effort.as_deref() != Some(effort) {
                let effort_config_id = entry
                    .config_options
                    .iter()
                    .find(|c| {
                        c.category.as_deref() == Some("thought_level")
                            || c.id == "thought_level"
                            || c.id == "effort"
                    })
                    .map(|c| c.id.clone())
                    .unwrap_or_else(|| "thought_level".to_string());

                match Self::set_config(entry, native_session_id, &effort_config_id, effort).await {
                    Ok(res) => {
                        refresh_meta_from_config_response(entry, &res);
                        entry.applied_options.effort = Some(effort.to_string());
                    }
                    Err((_, msg)) => {
                        sink.emit(AgentTurnStreamEvent::Warning {
                            message: format!("failed setting effort `{effort}`: {msg}"),
                        })
                        .await;
                    }
                }
            }
        }

        // 3) Mode override
        if let Some(mode) = requested_mode {
            if entry.applied_options.mode.as_deref() != Some(mode) {
                let result = if entry.agent_info.protocol_version == 2 {
                    let option = entry
                        .config_options
                        .iter()
                        .find(|o| o.id == "mode" || o.category.as_deref() == Some("mode"))
                        .or_else(|| {
                            entry
                                .config_options
                                .iter()
                                .find(|o| o.id == "thought_level")
                        });
                    Self::set_config(
                        entry,
                        native_session_id,
                        option.map_or("mode", |o| &o.id),
                        mode,
                    )
                    .await
                } else {
                    entry
                        .conn
                        .request(
                            "session/set_mode",
                            json!({"sessionId":native_session_id, "modeId":mode}),
                        )
                        .await
                };
                match result {
                    Ok(res) => {
                        refresh_meta_from_config_response(entry, &res);
                        if let Some(ref mut ms) = entry.modes {
                            ms.current_mode_id = mode.to_string();
                        }
                        entry.applied_options.mode = Some(mode.to_string());
                    }
                    Err((_, msg)) => {
                        sink.emit(AgentTurnStreamEvent::Warning {
                            message: format!("failed setting mode `{mode}`: {msg}"),
                        })
                        .await;
                    }
                }
            }
        }

        // 4) Arbitrary config_overrides
        for (k, v) in requested_overrides {
            if entry
                .applied_options
                .config_overrides
                .get(k)
                .map(String::as_str)
                == Some(v.as_str())
            {
                continue;
            }
            match Self::set_config(entry, native_session_id, k, v).await {
                Ok(res) => {
                    refresh_meta_from_config_response(entry, &res);
                    entry
                        .applied_options
                        .config_overrides
                        .insert(k.clone(), v.clone());
                }
                Err((_, msg)) => {
                    sink.emit(AgentTurnStreamEvent::Warning {
                        message: format!("failed setting config option `{k}={v}`: {msg}"),
                    })
                    .await;
                }
            }
        }
    }
}

fn refresh_meta_from_config_response(entry: &mut PooledAcpEntry, res: &Value) {
    let meta = parse_session_meta(res, None);
    if res["configOptions"].is_array() {
        entry.config_options = meta.config_options;
    }
    if meta.models.is_some() {
        entry.models = meta.models;
    }
    if meta.modes.is_some() {
        entry.modes = meta.modes;
    }
}

fn make_request_handler(
    permissions: Arc<dyn PermissionBroker>,
    bridges: HostBridges,
    mapper: Arc<Mutex<AcpEventMapper>>,
    subagents: Arc<Mutex<SubagentRegistry>>,
    cancel: CancellationToken,
) -> codec::RequestHandler {
    Arc::new(move |req: InboundAgentRequest| {
        let permissions = Arc::clone(&permissions);
        let bridges = bridges.clone();
        let mapper = Arc::clone(&mapper);
        let subagents = Arc::clone(&subagents);
        let cancel = cancel.clone();
        Box::pin(async move {
            let resolve_fs_path = |raw: &str| -> String {
                if Path::new(raw).is_absolute() {
                    return raw.to_string();
                }
                if let Some(sid) = req.params.get("sessionId").and_then(Value::as_str) {
                    if let Some(cwd) = subagents.lock().unwrap().effective_cwd(sid) {
                        return Path::new(&cwd).join(raw).to_string_lossy().into_owned();
                    }
                }
                raw.to_string()
            };
            match req.method.as_str() {
                "session/request_permission" => {
                    let subject = &req.params["subject"];
                    if !subject.is_null() {
                        let valid = match subject["type"].as_str() {
                            Some("tool_call") => subject["toolCall"].is_object(),
                            Some("command") => {
                                subject["command"].is_string() && subject["cwd"].is_string()
                            }
                            _ => false,
                        };
                        if !valid {
                            return Ok(json!({"outcome":{"outcome":"cancelled"}}));
                        }
                    }
                    let req_id = format!("perm_{}", ulid::Ulid::new());
                    let mut prompt =
                        parse_permission_request(req_id, req.received_seq, &req.params);
                    if let Some(sid) = req.params.get("sessionId").and_then(Value::as_str) {
                        let resolved = mapper.lock().unwrap().resolve_session_scope(sid);
                        if prompt.scope_session_id.is_none() {
                            prompt.scope_session_id = resolved.session_id;
                        }
                        if prompt.scope_tool_call_id.is_none() {
                            prompt.scope_tool_call_id = resolved.tool_call_id;
                        }
                    }
                    let decision = permissions.decide(prompt, cancel).await;
                    match decision {
                        PermissionDecision::Selected { option_id, .. } => Ok(json!({
                            "outcome": {
                                "outcome": "selected",
                                "optionId": option_id,
                            }
                        })),
                        PermissionDecision::Cancelled { .. } => Ok(json!({
                            "outcome": {
                                "outcome": "cancelled",
                            }
                        })),
                    }
                }
                "fs/read_text_file" => {
                    if let Some(fs) = bridges.filesystem {
                        let path = resolve_fs_path(
                            req.params
                                .get("path")
                                .and_then(Value::as_str)
                                .unwrap_or_default(),
                        );
                        match fs.read_text_file(&path).await {
                            Ok(content) => Ok(json!({ "content": content })),
                            Err(e) => Err((-32000, e.to_string())),
                        }
                    } else {
                        Err((-32601, "fs/read_text_file not supported".into()))
                    }
                }
                "fs/write_text_file" => {
                    if let Some(fs) = bridges.filesystem {
                        let path = resolve_fs_path(
                            req.params
                                .get("path")
                                .and_then(Value::as_str)
                                .unwrap_or_default(),
                        );
                        let content = req
                            .params
                            .get("content")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match fs.write_text_file(&path, content).await {
                            Ok(()) => Ok(json!({})),
                            Err(e) => Err((-32000, e.to_string())),
                        }
                    } else {
                        Err((-32601, "fs/write_text_file not supported".into()))
                    }
                }
                other => Err((-32601, format!("method `{other}` not supported"))),
            }
        })
    })
}

#[async_trait]
impl Harness for AcpHarness {
    fn profile_id(&self) -> &str {
        &self.profile_id
    }

    fn kind(&self) -> HarnessKind {
        HarnessKind::Acp
    }

    async fn probe(&self) -> AgentProfileInfo {
        let resolved = resolve_acp_command(&self.profile, None, &[], self.profile.max_access);
        let env_path = self.profile.env.get("PATH").map(String::as_str);

        let extra_dirs = gui_extra_search_dirs();
        let resolved_bin =
            resolve_binary_in_path_with_extras(&resolved.program, env_path, &extra_dirs);
        // Probes the underlying CLI (`pi`, `claude`), not the ACP adapter: model enumeration is a
        // CLI capability that does not exist before a session. The catalog cache is keyed per
        // binary with a long TTL, so repeated `profile_list` calls stay cheap. Runs before the
        // probe-cache lock is taken so no await happens while holding it.
        let available_models = model_catalog::cached_model_catalog(
            self.profile.preset.as_deref(),
            env_path,
            &extra_dirs,
            &self.profile.env,
        )
        .await;
        let available_commands = self.probe_commands(false).await;
        let (available, version, capabilities) = {
            let mut cache = self.probe_cache.lock().unwrap();
            let valid = cache
                .as_ref()
                .is_some_and(|c| c.checked_at.elapsed() < PROBE_CACHE_TTL);
            if valid {
                let c = cache.as_ref().unwrap();
                (c.available, c.version.clone(), c.capabilities.clone())
            } else {
                let avail = resolved_bin.is_some();
                let prev_version = cache.as_ref().and_then(|c| c.version.clone());
                let mut prev_caps = cache
                    .as_ref()
                    .map(|c| c.capabilities.clone())
                    .unwrap_or_else(|| AgentHarnessCapabilities {
                        supports_sessions: true,
                        supports_interactive_permission: true,
                        supports_streaming_delta: true,
                        ..Default::default()
                    });
                prev_caps.read_only_cli_enforced = read_only_cli_enforced(&self.profile);
                *cache = Some(ProbeCache {
                    checked_at: Instant::now(),
                    available: avail,
                    version: prev_version.clone(),
                    capabilities: prev_caps.clone(),
                });
                (avail, prev_version, prev_caps)
            }
        };

        let mut auth_status = probe_preset_auth_status(self.profile.preset.as_deref());
        if auth_status == sheepcote_proto::methods::AgentAuthStatus::MissingCredentials
            && available_models.as_ref().is_some_and(|m| !m.is_empty())
        {
            auth_status = sheepcote_proto::methods::AgentAuthStatus::Ready;
        }

        AgentProfileInfo {
            profile_id: self.profile_id.clone(),
            kind: HarnessKind::Acp.as_str().to_string(),
            display_name: preset_display_name(self.profile.preset.as_deref()).map(str::to_string),
            preset: self.profile.preset.clone(),
            source: AgentProfileSource::Configured,
            auth_status,
            bin_path: resolved_bin.map(|p| p.to_string_lossy().into_owned()),
            max_access: self.profile.max_access,
            default_model: self.profile.default_model.clone(),
            mcp_refs: self.profile.mcp_refs.clone(),
            available,
            version,
            available_models,
            available_commands,
            capabilities,
        }
    }

    async fn fork_session(
        &self,
        req: ForkSessionRequest,
    ) -> Result<ForkSessionResult, HarnessError> {
        let (resolved, launch_key) = self.launch(
            req.model.as_deref(),
            &req.cwd,
            &req.extra_dirs,
            req.access,
            &req.env,
            &req.mcp_servers,
        );
        let env_path = req.env.get("PATH").map(String::as_str);

        let (existing, gen) = self.pool.checkout(&req.new_session_id, &launch_key).await;
        let mut entry = match existing {
            Some(e) => e,
            None => {
                self.spawn_entry(
                    &req.new_session_id,
                    launch_key,
                    &resolved,
                    &req.cwd,
                    &req.env,
                    &req.mcp_servers,
                    None,
                )
                .await?
            }
        };

        if !entry.agent_info.capabilities.supports_fork {
            self.pool.release(entry, gen, true).await;
            return Err(HarnessError::Unsupported(
                "ACP agent does not advertise session/fork".into(),
            ));
        }

        let mut params = Self::session_params(
            &req.mcp_servers,
            &entry.agent_info,
            &req.cwd,
            &req.extra_dirs,
            env_path,
        );
        params["sessionId"] = json!(req.from_native_session_id);
        let fork_res = entry.conn.request("session/fork", params).await;

        let val = match fork_res {
            Ok(v) => v,
            Err((-32601, _)) => {
                self.pool.release(entry, gen, true).await;
                return Err(HarnessError::Unsupported(
                    "ACP agent returned MethodNotFound for session/fork".into(),
                ));
            }
            Err((code, msg)) => {
                self.pool.release(entry, gen, true).await;
                return Err(HarnessError::Protocol(format!(
                    "ACP session/fork failed ({code}): {msg}"
                )));
            }
        };

        let meta = parse_session_meta(&val, None);
        if meta.native_session_id.is_empty() || meta.native_session_id == req.from_native_session_id
        {
            self.pool.release(entry, gen, true).await;
            return Err(HarnessError::Protocol(
                "ACP session/fork returned empty or identical sessionId (refusing to alias source session)".into(),
            ));
        }

        entry.loaded_native_session_id = Some(meta.native_session_id.clone());
        entry.models = meta.models.clone();
        entry.modes = meta.modes.clone();
        entry.config_options = meta.config_options.clone();
        let caps = entry.agent_info.capabilities.clone();
        self.pool.release(entry, gen, false).await;

        Ok(ForkSessionResult {
            native_session_id: meta.native_session_id,
            capabilities: caps,
            models: meta.models,
            modes: meta.modes,
            config_options: meta.config_options,
        })
    }

    async fn run_turn(
        &self,
        req: TurnRequest,
        cancel: CancellationToken,
        sink: Arc<dyn TurnEventSink>,
        permissions: Arc<dyn PermissionBroker>,
        bridges: HostBridges,
    ) -> Result<TurnOutcome, HarnessError> {
        let t0 = Instant::now();
        let (resolved, launch_key) = self.launch(
            req.model.as_deref(),
            &req.cwd,
            &req.extra_dirs,
            req.access,
            &req.env,
            &req.mcp_servers,
        );
        let env_path = req.env.get("PATH").map(String::as_str);

        // 1) Acquire warm process or spawn & initialize a fresh one
        let (existing, gen) = self.pool.checkout(&req.session_id, &launch_key).await;
        let mut entry = match existing {
            Some(e) => e,
            None => {
                if self.managed.is_none() {
                    sink.emit(AgentTurnStreamEvent::PhaseChanged {
                        phase: AgentTurnPhase::Spawning,
                        detail: Some(resolved.program.clone()),
                    })
                    .await;
                }
                self.spawn_entry(
                    &req.session_id,
                    launch_key,
                    &resolved,
                    &req.cwd,
                    &req.env,
                    &req.mcp_servers,
                    Some(&sink),
                )
                .await?
            }
        };

        // Capture reusable subagents registered in prior turns before any session/resume replay.
        let prior_root_sid = entry.loaded_native_session_id.clone();
        let prior_subagents = entry.subagents.lock().unwrap().snapshot_events();
        let idle_session = bridges.idle_session.clone();
        let has_active_bg = Arc::clone(&entry.has_active_background);

        // Install per-turn mapper & handlers BEFORE session/load|new (with capturing_turn = false
        // so history replay and startup banners are cleanly filtered!).
        let mut mapper = AcpEventMapper::with_subagents(None, Arc::clone(&entry.subagents));
        mapper.command_snapshot = Arc::clone(&entry.commands);
        let mapper_state = Arc::new(Mutex::new(mapper));
        let mapper_cb = Arc::clone(&mapper_state);
        let sink_cb = Arc::clone(&sink);
        let session_tee = idle_session.as_ref().map(|i| Arc::clone(&i.sink));
        // Channel keeps notification ordering strict and guarantees `AcpConn` read loop never blocks.
        let (ev_tx, mut ev_rx) =
            tokio::sync::mpsc::unbounded_channel::<(EventScope, AgentTurnStreamEvent)>();
        let ev_forwarder = tokio::spawn(async move {
            while let Some((scope, ev)) = ev_rx.recv().await {
                if let Some(ref tee) = session_tee {
                    let mirror = !scope.is_root()
                        || matches!(
                            &ev,
                            AgentTurnStreamEvent::SubagentUpdated { .. }
                                | AgentTurnStreamEvent::StateUpdated { .. }
                                | AgentTurnStreamEvent::SessionMessage { .. }
                                | AgentTurnStreamEvent::SessionMessageChunk { .. }
                        )
                        || matches!(
                            &ev,
                            AgentTurnStreamEvent::ToolCall { session_refs, .. }
                                if !session_refs.is_empty()
                        );
                    if mirror
                        && !matches!(
                            &ev,
                            AgentTurnStreamEvent::PermissionRequested { .. }
                                | AgentTurnStreamEvent::PermissionResolved { .. }
                        )
                    {
                        tee.emit_scoped(scope.clone(), ev.clone()).await;
                    }
                }
                sink_cb.emit_scoped(scope, ev).await;
            }
        });

        let v2 = entry.agent_info.protocol_version == 2;
        let (idle_tx, mut idle_rx) = tokio::sync::mpsc::channel(1);
        let bg_flag_cb = Arc::clone(&has_active_bg);
        let notif_handler: codec::NotificationHandler =
            Arc::new(move |notif: InboundAgentNotification| {
                if notif.method == "session/update" {
                    let mapped = mapper_cb
                        .lock()
                        .unwrap()
                        .map_session_update_scoped(&notif.params);
                    for (scope, ev) in mapped {
                        if scope.is_root() {
                            if let AgentTurnStreamEvent::StateUpdated {
                                state,
                                stop_reason,
                                background,
                                ..
                            } = &ev
                            {
                                if let Some(items) = background {
                                    bg_flag_cb.store(!items.is_empty(), Ordering::Release);
                                }
                                if v2 && state == "idle" {
                                    let _ = idle_tx.try_send(stop_reason.clone());
                                }
                            }
                        }
                        let _ = ev_tx.send((scope, ev));
                    }
                }
            });
        let req_handler = make_request_handler(
            permissions,
            bridges.clone(),
            Arc::clone(&mapper_state),
            Arc::clone(&entry.subagents),
            cancel.clone(),
        );
        entry
            .conn
            .set_handlers(Some(notif_handler), Some(req_handler));

        // 2) Session binding: reuse loaded -> resume -> load -> new
        let setup = Self::session_params(
            &req.mcp_servers,
            &entry.agent_info,
            &req.cwd,
            &req.extra_dirs,
            env_path,
        );
        if self.managed.is_some()
            && (setup["mcpServers"].as_array().map_or(0, Vec::len) != req.mcp_servers.len()
                || (!req.extra_dirs.is_empty()
                    && !entry.agent_info.supports_additional_dirs
                    && self.profile.preset.as_deref() != Some("gemini")))
        {
            return Err(HarnessError::Unsupported(
                "ACP cannot bind requested directories or MCPs".into(),
            ));
        }
        let desired_sid = req
            .native_session_id
            .clone()
            .or_else(|| entry.loaded_native_session_id.clone());

        let bind_res: Result<NegotiatedSessionMeta, HarnessError> = async {
            if let Some(ref sid) = desired_sid {
                if entry.loaded_native_session_id.as_deref() == Some(sid.as_str()) {
                    return Ok(NegotiatedSessionMeta {
                        native_session_id: sid.clone(),
                        models: entry.models.clone(),
                        modes: entry.modes.clone(),
                        config_options: entry.config_options.clone(),
                        startup_banner: None,
                    });
                }

                sink.emit(AgentTurnStreamEvent::PhaseChanged {
                    phase: AgentTurnPhase::Resuming,
                    detail: Some(sid.clone()),
                })
                .await;

                // Pre-bind root cwd/extra_dirs before `session/resume` / `session/load` so
                // replay-time `subagent_update` notifications resolve inherited cwd & dirs.
                mapper_state.lock().unwrap().bind_root_session(
                    sid.clone(),
                    Some(req.cwd.to_string_lossy().into_owned()),
                    req.extra_dirs
                        .iter()
                        .map(|p| p.to_string_lossy().into_owned())
                        .collect(),
                );

                // Try `session/resume` first if advertised
                let mut resume = setup.clone();
                resume["sessionId"] = json!(sid);
                let mut tried_resume = false;
                if entry.agent_info.capabilities.supports_resume {
                    tried_resume = true;
                    let mut v2_resume = resume.clone();
                    if entry.agent_info.protocol_version == 2
                        && req.resume_replay == AgentResumeReplayMode::Start
                    {
                        v2_resume["replayFrom"] = json!({ "type": "start" });
                    }
                    let resume_res = entry.conn.request("session/resume", v2_resume).await;
                    let resume_res = match resume_res {
                        // Older v2 servers that reject `replayFrom` fall back cleanly to plain resume.
                        Err((-32602, _))
                            if entry.agent_info.protocol_version == 2
                                && req.resume_replay == AgentResumeReplayMode::Start =>
                        {
                            entry.conn.request("session/resume", resume.clone()).await
                        }
                        other => other,
                    };
                    match resume_res {
                        Ok(val) => return Ok(parse_session_meta(&val, Some(sid))),
                        Err((-32601, _)) if entry.agent_info.protocol_version == 1 => {
                            // MethodNotFound -> fall through to session/load
                        }
                        Err((code, msg)) if is_fatal_acp_error(code, &entry.conn) => {
                            return Err(HarnessError::Protocol(format!(
                                "ACP session/resume failed ({code}): {msg}"
                            )));
                        }
                        Err((_, msg)) => {
                            if !entry.agent_info.capabilities.supports_load {
                                if self.profile.fallback_to_new_on_missing_session {
                                    sink.emit(AgentTurnStreamEvent::Warning {
                                        message: format!(
                                            "session/resume failed ({msg}); creating a fresh session"
                                        ),
                                    })
                                    .await;
                                } else {
                                    return Err(HarnessError::NotFound(format!(
                                        "session/resume failed: {msg}"
                                    )));
                                }
                            }
                        }
                    }
                }

                // Fallback to `session/load` if advertised
                if entry.agent_info.capabilities.supports_load {
                    match entry
                        .conn
                        .request("session/load", resume)
                        .await
                    {
                        Ok(val) => return Ok(parse_session_meta(&val, Some(sid))),
                        Err((code, msg)) if is_fatal_acp_error(code, &entry.conn) => {
                            return Err(HarnessError::Protocol(format!(
                                "ACP session/load failed ({code}): {msg}"
                            )));
                        }
                        Err((_, msg)) => {
                            if self.profile.fallback_to_new_on_missing_session {
                                sink.emit(AgentTurnStreamEvent::Warning {
                                    message: format!(
                                        "session/load failed ({msg}); falling back to session/new"
                                    ),
                                })
                                .await;
                            } else {
                                return Err(HarnessError::NotFound(format!(
                                    "session/load failed: {msg}"
                                )));
                            }
                        }
                    }
                } else if !tried_resume {
                    sink.emit(AgentTurnStreamEvent::Warning {
                        message: "ACP agent does not support resume or load; creating a fresh session"
                            .into(),
                    })
                    .await;
                }
            }

            if self.managed.is_some() && desired_sid.is_some() {
                return Err(HarnessError::NotFound("managed session cannot be replaced".into()));
            }
            // Fresh `session/new`
            let val = entry
                .conn
                .request("session/new", setup)
                .await
                .map_err(|(code, msg)| {
                    HarnessError::Protocol(format!("ACP session/new failed ({code}): {msg}"))
                })?;
            Ok(parse_session_meta(&val, None))
        }
        .await;

        let meta = match bind_res {
            Ok(m) => m,
            Err(e) => {
                entry.conn.clear_handlers();
                drop(ev_forwarder);
                self.pool.release(entry, gen, true).await;
                return Err(e);
            }
        };

        let native_sid = meta.native_session_id.clone();
        if native_sid.is_empty() {
            entry.conn.clear_handlers();
            self.pool.release(entry, gen, true).await;
            return Err(HarnessError::Protocol(
                "ACP session missing sessionId".into(),
            ));
        }
        if let Some(managed) = &self.managed {
            managed.bind(&native_sid).await?;
        }
        mapper_state.lock().unwrap().bind_root_session(
            native_sid.clone(),
            Some(req.cwd.to_string_lossy().into_owned()),
            req.extra_dirs
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect(),
        );
        entry.loaded_native_session_id = Some(native_sid.clone());
        if meta.models.is_some() {
            entry.models = meta.models.clone();
        }
        if meta.modes.is_some() {
            entry.modes = meta.modes.clone();
        }
        if !meta.config_options.is_empty() {
            entry.config_options = meta.config_options.clone();
        }
        if meta.startup_banner.is_some() {
            mapper_state
                .lock()
                .unwrap()
                .set_startup_banner(meta.startup_banner.clone());
        }

        if entry.agent_info.supports_options && meta.config_options.is_empty() {
            // Some v2 agents only expose the catalog on session/options.
            if let Ok(options) = entry
                .conn
                .request(
                    "session/options",
                    json!({"cwd": req.cwd, "sessionId":native_sid}),
                )
                .await
            {
                refresh_meta_from_config_response(&mut entry, &options);
            }
        }
        // 3) Apply optional runtime overrides (only when changed!)
        let effective_model = req
            .model
            .as_deref()
            .or(self.profile.default_model.as_deref());
        self.apply_runtime_overrides(
            &mut entry,
            &native_sid,
            resolved.model_strategy,
            &resolved.model_config_id,
            effective_model,
            req.effort.as_deref(),
            req.mode.as_deref(),
            &req.config_overrides,
            &sink,
        )
        .await;

        if self.managed.is_some()
            && resolved.model_strategy != AgentModelStrategy::CliArg
            && effective_model != entry.applied_options.model.as_deref()
        {
            return Err(HarnessError::Unsupported(
                "managed model not applied".into(),
            ));
        }
        // 4) Emit `SessionBound` and trigger immediate Cloud `AgentSessionUpdated` write-back
        sink.on_session_bound(&native_sid);
        let available_commands = entry.commands.lock().unwrap().clone().unwrap_or_default();
        sink.emit(AgentTurnStreamEvent::SessionBound {
            native_session_id: native_sid.clone(),
            capabilities: entry.agent_info.capabilities.clone(),
            models: entry.models.clone(),
            modes: entry.modes.clone(),
            config_options: entry.config_options.clone(),
            available_commands,
        })
        .await;
        // Re-emit reusable subagent snapshots from prior turns on the same warm root session.
        if prior_root_sid.as_deref() == Some(native_sid.as_str()) {
            for ev in prior_subagents {
                sink.emit(ev).await;
            }
        }

        // 5) Build ACP prompt content blocks
        let prompt_blocks = self
            .build_prompt_blocks(&req.prompt, &entry.agent_info.capabilities, &sink)
            .await;

        // 6) Check early cancellation before dispatching `session/prompt`
        if cancel.is_cancelled() {
            entry.conn.clear_handlers();
            let _ = tokio::time::timeout(Duration::from_secs(1), ev_forwarder).await;
            self.pool.release(entry, gen, false).await;
            return Err(HarnessError::Cancelled(
                "turn cancelled before prompt dispatch".into(),
            ));
        }

        // Enable turn capture and enqueue `session/prompt` BEFORE entering `tokio::select!`
        // so `session/cancel` can never overtake `session/prompt` on stdin!
        sink.emit(AgentTurnStreamEvent::PhaseChanged {
            phase: AgentTurnPhase::Waiting,
            detail: None,
        })
        .await;

        let mut params = json!({"sessionId": native_sid, "prompt":prompt_blocks});
        if v2 {
            params["idempotencyKey"] = json!(req.turn_id);
        }
        mapper_state.lock().unwrap().start_turn_capture();
        let response = entry.conn.send_request("session/prompt", params).await;
        // v2 acknowledges insertion with messageId; idle may arrive before OR after that reply.
        let finish = async {
            let rx = response.map_err(|(code, msg)| {
                HarnessError::Protocol(format!(
                    "ACP session/prompt dispatch failed ({code}): {msg}"
                ))
            })?;
            let mut val = rx
                .await
                .map_err(|_| HarnessError::Protocol("ACP prompt response channel dropped".into()))?
                .map_err(|(code, msg)| {
                    HarnessError::Protocol(format!("ACP session/prompt failed ({code}): {msg}"))
                })?;
            if v2 {
                if !val["messageId"].is_string() {
                    return Err(HarnessError::Protocol(
                        "ACP v2 prompt missing messageId".into(),
                    ));
                }
                if let Some(managed) = &self.managed {
                    if val["messageId"].as_str().is_none_or(str::is_empty) {
                        return Err(HarnessError::Protocol("empty ACP messageId".into()));
                    }
                    managed.execution.running(true).await.map_err(|_| {
                        HarnessError::Internal("cannot record input acknowledgement".into())
                    })?;
                }
                let reason = idle_rx
                    .recv()
                    .await
                    .ok_or_else(|| HarnessError::Protocol("ACP disconnected before idle".into()))?;
                val["stopReason"] = json!(reason);
            }
            Ok(val)
        };
        tokio::pin!(finish);
        let prompt_result = tokio::select! {
            result = &mut finish => result,
            _ = cancel.cancelled(), if self.managed.is_none() => {
                let _ = entry.conn.notify("session/cancel", json!({ "sessionId": native_sid })).await;
                match tokio::time::timeout(self.cancel_grace, &mut finish).await {
                    Ok(Ok(v)) => Ok(v),
                    Ok(Err(_)) => Err(HarnessError::Cancelled("turn cancelled".into())),
                    Err(_) => Err(HarnessError::Cancelled("turn cancel grace timeout exceeded; process group killed".into())),
                }
            }
        };
        let tainted = prompt_result.is_err();
        if self.managed.is_some()
            && prompt_result
                .as_ref()
                .is_ok_and(|v| !v["stopReason"].is_string())
        {
            return Err(HarnessError::Protocol("missing ACP stop reason".into()));
        }

        // Hand off healthy ACP v2 connections to the idle session listener atomically so detached
        // background subagents never lose notifications or permission requests after parent `idle`.
        let idle_handoff = if !tainted && v2 {
            idle_session.map(|idle| {
                let (idle_ev_tx, idle_ev_rx) =
                    tokio::sync::mpsc::unbounded_channel::<(EventScope, AgentTurnStreamEvent)>();
                let idle_mapper =
                    Arc::new(Mutex::new(mapper_state.lock().unwrap().into_idle_mapper()));
                let idle_mapper_cb = Arc::clone(&idle_mapper);
                let idle_bg_flag = Arc::clone(&entry.has_active_background);
                let idle_notif: codec::NotificationHandler =
                    Arc::new(move |notif: InboundAgentNotification| {
                        if notif.method == "session/update" {
                            let mapped = idle_mapper_cb
                                .lock()
                                .unwrap()
                                .map_session_update_scoped(&notif.params);
                            for (scope, ev) in mapped {
                                if scope.is_root() {
                                    if let AgentTurnStreamEvent::StateUpdated {
                                        background: Some(items),
                                        ..
                                    } = &ev
                                    {
                                        idle_bg_flag.store(!items.is_empty(), Ordering::Release);
                                    }
                                }
                                let _ = idle_ev_tx.send((scope, ev));
                            }
                        }
                    });
                let idle_req = make_request_handler(
                    Arc::clone(&idle.permissions),
                    bridges.clone(),
                    idle_mapper,
                    Arc::clone(&entry.subagents),
                    idle.cancel.clone(),
                );
                // Atomically swaps out the turn handler (dropping turn `ev_tx`) with zero gap.
                entry.conn.set_handlers(Some(idle_notif), Some(idle_req));
                (idle.sink, idle_ev_rx)
            })
        } else {
            None
        };
        if idle_handoff.is_none() {
            entry.conn.clear_handlers();
        }
        // Drain turn events first so turn tee ordering strictly precedes post-idle events.
        let _ = tokio::time::timeout(Duration::from_secs(2), ev_forwarder).await;
        if let Some((idle_sink, mut idle_ev_rx)) = idle_handoff {
            tokio::spawn(async move {
                while let Some((scope, ev)) = idle_ev_rx.recv().await {
                    idle_sink.emit_scoped(scope, ev).await;
                }
            });
        }

        let (final_text, usage) = {
            let mut m = mapper_state.lock().unwrap();
            if let Some(options) = m.latest_config.take() {
                entry.models = mapper::models_from_options(&options).or(entry.models);
                entry.modes = mapper::modes_from_options(&options).or(entry.modes);
                entry.config_options = options;
                entry.applied_options = AppliedSessionOptions::default();
            }
            if let Some(usage) = prompt_result
                .as_ref()
                .ok()
                .and_then(|v| v["usage"].as_object())
            {
                m.merge_usage(&mapper::parse_usage_update(usage));
            }
            (m.take_final_text(), m.latest_usage())
        };

        // Release connection back to pool (or destroy if tainted)
        self.pool.release(entry, gen, tainted).await;

        match prompt_result {
            Ok(val) => {
                let stop_reason = val
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn")
                    .to_string();
                Ok(TurnOutcome {
                    native_session_id: Some(native_sid),
                    stop_reason,
                    final_text,
                    usage,
                    duration_ms: t0.elapsed().as_millis() as u64,
                    refused_actions: Vec::new(),
                })
            }
            Err(e) => Err(e),
        }
    }

    async fn cancel_subagent(
        &self,
        session_id: &str,
        child_native_session_id: &str,
    ) -> Result<bool, HarnessError> {
        let Some((conn, subagents, _)) = self.pool.live_handle(session_id).await else {
            return Err(HarnessError::NotFound(format!(
                "no live ACP session `{session_id}`"
            )));
        };
        let (known, allowed) = {
            let reg = subagents.lock().unwrap();
            (
                reg.contains(child_native_session_id),
                reg.can_cancel(child_native_session_id),
            )
        };
        if !known {
            return Err(HarnessError::NotFound(format!(
                "subagent session `{child_native_session_id}` is not registered"
            )));
        }
        if !allowed {
            return Err(HarnessError::Unsupported(format!(
                "subagent session `{child_native_session_id}` does not advertise capabilities.cancel"
            )));
        }
        conn.notify(
            "session/cancel",
            json!({ "sessionId": child_native_session_id }),
        )
        .await?;
        Ok(true)
    }

    async fn subagent_status(
        &self,
        session_id: &str,
        child_native_session_id: &str,
        include_options: bool,
    ) -> Result<AgentSubagentStatusResult, HarnessError> {
        let Some((conn, subagents, agent_info)) = self.pool.live_handle(session_id).await else {
            return Err(HarnessError::NotFound(format!(
                "no live ACP session `{session_id}`"
            )));
        };
        let (known, effective_cwd) = {
            let reg = subagents.lock().unwrap();
            (
                reg.contains(child_native_session_id),
                reg.effective_cwd(child_native_session_id),
            )
        };
        if !known {
            return Err(HarnessError::NotFound(format!(
                "subagent session `{child_native_session_id}` is not registered"
            )));
        }
        if agent_info.protocol_version < 2 || !agent_info.supports_status {
            return Err(HarnessError::Unsupported(
                "ACP agent does not advertise session/status".into(),
            ));
        }

        let res = conn
            .request(
                "session/status",
                json!({ "sessionId": child_native_session_id }),
            )
            .await
            .map_err(|(code, msg)| match code {
                -32601 => {
                    HarnessError::Unsupported(format!("ACP session/status not supported ({msg})"))
                }
                -32002 => HarnessError::NotFound(format!(
                    "subagent session `{child_native_session_id}` not found: {msg}"
                )),
                _ => HarnessError::Protocol(format!("ACP session/status failed ({code}): {msg}")),
            })?;

        let status = res
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Protocol("ACP session/status missing `status`".into()))?
            .to_string();
        let parsed_state = res
            .get("state")
            .and_then(Value::as_object)
            .and_then(mapper::parse_state_update);
        if let Some(ref st) = parsed_state {
            subagents
                .lock()
                .unwrap()
                .apply_child_state_update(child_native_session_id, st.clone());
        }

        let config_options = if include_options && agent_info.supports_options {
            if let Some(ref cwd) = effective_cwd {
                match conn
                    .request(
                        "session/options",
                        json!({ "cwd": cwd, "sessionId": child_native_session_id }),
                    )
                    .await
                {
                    Ok(opt_val) => Some(parse_session_meta(&opt_val, None).config_options),
                    Err((_, msg)) => {
                        tracing::debug!(
                            session_id,
                            child_session_id = child_native_session_id,
                            error = %msg,
                            "ACP session/options for subagent failed"
                        );
                        None
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        Ok(AgentSubagentStatusResult {
            session_id: session_id.to_string(),
            child_session_id: child_native_session_id.to_string(),
            status,
            state: parsed_state.as_ref().map(|s| s.state.clone()),
            stop_reason: parsed_state.as_ref().and_then(|s| s.stop_reason.clone()),
            error_message: parsed_state.as_ref().and_then(|s| s.error_message.clone()),
            background: parsed_state.as_ref().and_then(|s| s.background.clone()),
            cwd: effective_cwd,
            config_options,
        })
    }

    async fn close_session(&self, session_id: &str) {
        self.pool.close_session(session_id).await;
    }

    async fn shutdown(&self) {
        self.pool.shutdown_all().await;
    }
}

fn is_fatal_acp_error(code: i32, conn: &AcpConn) -> bool {
    code == -32000 || code == -32099 || conn.is_closed()
}

fn infer_mime_from_path(path: &Path) -> String {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("json") => "application/json",
        Some("md") => "text/markdown",
        Some("rs" | "py" | "js" | "ts" | "tsx" | "jsx" | "toml" | "yaml" | "yml" | "txt") => {
            "text/plain"
        }
        _ => "application/octet-stream",
    }
    .to_string()
}

fn path_to_file_uri(path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{s}")
    } else {
        format!("file:///{s}")
    }
}
