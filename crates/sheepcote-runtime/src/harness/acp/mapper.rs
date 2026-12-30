//! ACP `initialize`, `session/new|load|resume|fork`, `session/update`, and `session/request_permission`
//! JSON payload parsers and event normalization (`AcpEventMapper`).

use crate::harness::{EventScope, PermissionPrompt};
use serde_json::Value;
use sheepcote_proto::methods::{
    AgentAvailableCommand, AgentBackgroundWork, AgentConfigOption, AgentConfigOptionValue,
    AgentHarnessCapabilities, AgentModeOption, AgentModeState, AgentModelOption, AgentModelState,
    AgentPermissionOption, AgentPlanEntry, AgentToolCallLocation, AgentTurnStreamEvent,
    AgentUsageInfo,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Negotiated ACP agent info & capabilities from `initialize`.
#[derive(Debug, Clone, Default)]
pub struct NegotiatedAgentInfo {
    pub protocol_version: u8,
    pub supports_stdio_mcp: bool,
    pub supports_additional_dirs: bool,
    pub supports_options: bool,
    pub supports_status: bool,
    pub version: Option<String>,
    pub capabilities: AgentHarnessCapabilities,
    pub supports_sse_mcp: bool,
}

/// Session metadata extracted from `session/new|load|resume|fork` response.
#[derive(Debug, Clone, Default)]
pub struct NegotiatedSessionMeta {
    pub native_session_id: String,
    pub models: Option<AgentModelState>,
    pub modes: Option<AgentModeState>,
    pub config_options: Vec<AgentConfigOption>,
    /// Optional startup banner text (e.g. `pi-acp` `_meta.piAcp.startupInfo`) to suppress from `final_text`.
    pub startup_banner: Option<String>,
}

/// Parses ACP `initialize` response into `NegotiatedAgentInfo`.
pub fn parse_initialize_result(val: &Value) -> NegotiatedAgentInfo {
    let v2 = val.get("protocolVersion").and_then(Value::as_u64) == Some(2);
    let caps = &val["agentCapabilities"];
    let session = if v2 {
        &val["capabilities"]["session"]
    } else {
        &caps["sessionCapabilities"]
    };
    let mcp = if v2 {
        &session["mcp"]
    } else {
        &caps["mcpCapabilities"]
    };
    let prompt = if v2 {
        &session["prompt"]
    } else {
        &caps["promptCapabilities"]
    };
    let info = if v2 { &val["info"] } else { &val["agentInfo"] };
    NegotiatedAgentInfo {
        protocol_version: if v2 { 2 } else { 1 },
        version: info["version"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned),
        capabilities: AgentHarnessCapabilities {
            supports_sessions: !v2 || session.is_object(),
            supports_resume: if v2 {
                session.is_object()
            } else {
                cap_enabled(&session["resume"])
            },
            supports_load: !v2 && caps["loadSession"] == true,
            supports_fork: cap_enabled(&session["fork"]),
            supports_http_mcp: cap_enabled(&mcp["http"]),
            supports_interactive_permission: true,
            supports_streaming_delta: true,
            supports_resource_link: v2 || cap_enabled(&prompt["embeddedContext"]),
            supports_image_prompt: cap_enabled(&prompt["image"]),
            read_only_cli_enforced: false,
        },
        supports_stdio_mcp: !v2 || cap_enabled(&mcp["stdio"]),
        supports_sse_mcp: !v2 && cap_enabled(&mcp["sse"]),
        supports_additional_dirs: v2 && cap_enabled(&session["additionalDirectories"]),
        supports_options: v2 && cap_enabled(&session["options"]),
        supports_status: v2 && cap_enabled(&session["status"]),
    }
}

fn cap_enabled(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Object(_) => true,
        _ => false,
    }
}

/// Parses ACP `session/new`, `session/load`, `session/resume`, or `session/fork` response metadata.
pub fn parse_session_meta(val: &Value, fallback_session_id: Option<&str>) -> NegotiatedSessionMeta {
    let native_session_id = val
        .get("sessionId")
        .and_then(Value::as_str)
        .or(fallback_session_id)
        .unwrap_or_default()
        .to_string();

    let config_options: Vec<_> = val
        .get("configOptions")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(parse_config_option).collect())
        .unwrap_or_default();

    let models = val
        .get("models")
        .and_then(parse_models_state)
        .or_else(|| models_from_options(&config_options));
    let modes = val
        .get("modes")
        .and_then(parse_modes_state)
        .or_else(|| modes_from_options(&config_options));

    // Extract `pi-acp` `_meta.piAcp.startupInfo` banner if present
    let startup_banner = val
        .pointer("/_meta/piAcp/startupInfo")
        .and_then(|v| match v {
            Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
            Value::Object(obj) => obj
                .get("message")
                .or_else(|| obj.get("text"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(ToString::to_string),
            _ => None,
        });

    NegotiatedSessionMeta {
        native_session_id,
        models,
        modes,
        config_options,
        startup_banner,
    }
}

pub(super) fn models_from_options(options: &[AgentConfigOption]) -> Option<AgentModelState> {
    let model = options
        .iter()
        .find(|o| o.category.as_deref() == Some("model") || o.id == "model")?;
    Some(AgentModelState {
        current_model_id: model.current_value.clone(),
        available_models: model
            .options
            .iter()
            .map(|o| AgentModelOption {
                model_id: o.value.clone(),
                name: o.name.clone(),
                description: o.description.clone(),
            })
            .collect(),
    })
}

pub(super) fn modes_from_options(options: &[AgentConfigOption]) -> Option<AgentModeState> {
    let mode = options
        .iter()
        .find(|o| o.category.as_deref() == Some("mode") || o.id == "mode")?;
    Some(AgentModeState {
        current_mode_id: mode.current_value.clone(),
        available_modes: mode
            .options
            .iter()
            .map(|o| AgentModeOption {
                id: o.value.clone(),
                name: o.name.clone(),
                description: o.description.clone(),
            })
            .collect(),
    })
}

pub fn parse_models_state(v: &Value) -> Option<AgentModelState> {
    let obj = v.as_object()?;
    let current_model_id = obj
        .get("currentModelId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let available_models: Vec<AgentModelOption> = obj
        .get("availableModels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let m = item.as_object()?;
                    let model_id = m.get("modelId").and_then(Value::as_str)?.to_string();
                    let name = m
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or(&model_id)
                        .to_string();
                    let description = m
                        .get("description")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    Some(AgentModelOption {
                        model_id,
                        name,
                        description,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if current_model_id.is_empty() && available_models.is_empty() {
        return None;
    }
    Some(AgentModelState {
        current_model_id,
        available_models,
    })
}

pub fn parse_modes_state(v: &Value) -> Option<AgentModeState> {
    let obj = v.as_object()?;
    let current_mode_id = obj
        .get("currentModeId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let available_modes: Vec<AgentModeOption> = obj
        .get("availableModes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let m = item.as_object()?;
                    let id = m.get("id").and_then(Value::as_str)?.to_string();
                    let name = m
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or(&id)
                        .to_string();
                    let description = m
                        .get("description")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    Some(AgentModeOption {
                        id,
                        name,
                        description,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if current_mode_id.is_empty() && available_modes.is_empty() {
        return None;
    }
    Some(AgentModeState {
        current_mode_id,
        available_modes,
    })
}

pub fn parse_config_option(v: &Value) -> Option<AgentConfigOption> {
    let obj = v.as_object()?;
    let id = obj
        .get("configId")
        .or_else(|| obj.get("id"))?
        .as_str()?
        .to_string();
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(&id)
        .to_string();
    let category = obj
        .get("category")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let current_value = match obj.get("currentValue") {
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::String(id)) => id.clone(),
        _ => String::new(),
    };
    let mut options = Vec::new();
    if let Some(arr) = obj.get("options").and_then(Value::as_array) {
        for item in arr {
            // Handle flat options or grouped `{ group, name, options: [...] }`
            if let Some(sub_arr) = item.get("options").and_then(Value::as_array) {
                for sub in sub_arr {
                    if let Some(opt) = parse_config_option_value(sub) {
                        options.push(opt);
                    }
                }
            } else if let Some(opt) = parse_config_option_value(item) {
                options.push(opt);
            }
        }
    }
    Some(AgentConfigOption {
        id,
        value_type: obj.get("type").and_then(Value::as_str).map(str::to_owned),
        name,
        category,
        current_value,
        options,
    })
}

fn parse_config_option_value(v: &Value) -> Option<AgentConfigOptionValue> {
    let obj = v.as_object()?;
    let value = obj.get("value").and_then(Value::as_str)?.to_string();
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(&value)
        .to_string();
    let description = obj
        .get("description")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    Some(AgentConfigOptionValue {
        value,
        name,
        description,
    })
}

/// Parses ACP `session/request_permission` params into `PermissionPrompt`.
pub fn parse_permission_request(
    request_id: String,
    received_seq: u64,
    params: &Value,
) -> PermissionPrompt {
    use sha2::{Digest, Sha256};
    // Include rawInput and options before projecting the request onto the UI fields.
    let params_digest = hex::encode(Sha256::digest(params.to_string()));
    let subject = &params["subject"];
    let tool_call = if subject.is_null() {
        params.get("toolCall")
    } else {
        subject.get("toolCall")
    };
    let tool_call_id = tool_call
        .and_then(|tc| tc.get("toolCallId"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let title = tool_call
        .and_then(|tc| tc.get("title"))
        .and_then(Value::as_str)
        .or_else(|| params.get("title").and_then(Value::as_str))
        .unwrap_or("Permission requested")
        .to_string();
    let kind = tool_call
        .and_then(|tc| tc.get("kind"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let locations = tool_call
        .and_then(|tc| tc.get("locations"))
        .map(parse_locations)
        .unwrap_or_default();
    let options = params
        .get("options")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|o| {
                    let obj = o.as_object()?;
                    let option_id = obj.get("optionId").and_then(Value::as_str)?.to_string();
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or(&option_id)
                        .to_string();
                    let kind = obj
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("allow_once")
                        .to_string();
                    Some(AgentPermissionOption {
                        option_id,
                        name,
                        kind,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let scope_tool_call_id = extract_parent_tool_call_id(params, tool_call);
    let scope_session_id = extract_meta_child_session_id(params, tool_call);

    if subject["type"] == "command" {
        return PermissionPrompt {
            request_id,
            received_seq,
            params_digest,
            tool_call_id: subject["toolCallId"].as_str().map(str::to_owned),
            scope_tool_call_id,
            scope_session_id,
            title: subject["command"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or(title),
            kind: Some("execute".into()),
            locations: subject["cwd"]
                .as_str()
                .map(|path| AgentToolCallLocation {
                    path: path.into(),
                    line: None,
                })
                .into_iter()
                .collect(),
            options,
        };
    }
    PermissionPrompt {
        request_id,
        received_seq,
        params_digest,
        tool_call_id,
        scope_tool_call_id,
        scope_session_id,
        title,
        kind,
        locations,
        options,
    }
}

fn non_empty_str(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn extract_parent_tool_call_id_from_value(v: &Value) -> Option<String> {
    const POINTERS: &[&str] = &[
        "/parentToolCallId",
        "/parentToolUseId",
        "/parent_tool_call_id",
        "/parent_tool_use_id",
        "/_meta/parentToolCallId",
        "/_meta/parentToolUseId",
        "/_meta/parent_tool_call_id",
        "/_meta/parent_tool_use_id",
        "/_meta/claudeCode/parentToolUseId",
        "/_meta/subagent/parentToolCallId",
    ];
    for ptr in POINTERS {
        if let Some(id) = non_empty_str(v.pointer(ptr)) {
            return Some(id.to_string());
        }
    }
    None
}

fn extract_parent_tool_call_id(params: &Value, primary: Option<&Value>) -> Option<String> {
    primary
        .and_then(extract_parent_tool_call_id_from_value)
        .or_else(|| extract_parent_tool_call_id_from_value(params))
}

fn extract_meta_child_session_id_from_value(v: &Value) -> Option<String> {
    const POINTERS: &[&str] = &[
        "/_meta/childSessionId",
        "/_meta/subagentSessionId",
        "/_meta/agentSessionId",
        "/_meta/sessionId",
        "/_meta/subagent/sessionId",
    ];
    for ptr in POINTERS {
        if let Some(id) = non_empty_str(v.pointer(ptr)) {
            return Some(id.to_string());
        }
    }
    None
}

fn extract_meta_child_session_id(params: &Value, primary: Option<&Value>) -> Option<String> {
    primary
        .and_then(extract_meta_child_session_id_from_value)
        .or_else(|| extract_meta_child_session_id_from_value(params))
}

fn extract_child_session_id(update: &Value) -> Option<String> {
    if let Some(id) = extract_meta_child_session_id_from_value(update) {
        return Some(id);
    }
    const RAW_POINTERS: &[&str] = &[
        "/rawOutput/childSessionId",
        "/rawOutput/agentSessionId",
        "/rawOutput/sessionId",
    ];
    for ptr in RAW_POINTERS {
        if let Some(id) = non_empty_str(update.pointer(ptr)) {
            return Some(id.to_string());
        }
    }
    None
}

fn parse_locations(v: &Value) -> Vec<AgentToolCallLocation> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|loc| {
            let obj = loc.as_object()?;
            let path = obj.get("path").and_then(Value::as_str)?.to_string();
            let line = obj.get("line").and_then(Value::as_u64).map(|n| n as u32);
            Some(AgentToolCallLocation { path, line })
        })
        .collect()
}

/// Snapshot of a child session's latest foreground work state (`StateUpdate`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubagentWorkState {
    pub state: String,
    pub stop_reason: Option<String>,
    pub error_message: Option<String>,
    pub background: Option<Vec<AgentBackgroundWork>>,
}

/// Registered ACP-native child session tracked across turns on a pooled connection.
#[derive(Debug, Clone)]
pub struct RegisteredSubagent {
    pub session_id: String,
    pub parent_session_id: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub can_cancel: bool,
    pub state: Option<SubagentWorkState>,
    /// Explicit override reported by `subagent_update.cwd`; `None` inherits immediate parent.
    pub cwd: Option<String>,
    /// Explicit override reported by `subagent_update.additionalDirectories`; `None` inherits immediate parent.
    pub additional_directories: Option<Vec<String>>,
    /// Top-level patched `_meta` entries from `subagent_update._meta`.
    pub meta: serde_json::Map<String, Value>,
    /// Display-only link to a parent `tool_call_id` (from `ToolCallContent(type="session")`).
    pub linked_tool_call_id: Option<String>,
}

/// Connection-scoped registry of ACP-native child sessions (survives across warm turns).
#[derive(Debug, Default)]
pub struct SubagentRegistry {
    root_session_id: Option<String>,
    root_cwd: Option<String>,
    root_additional_dirs: Vec<String>,
    children: HashMap<String, RegisteredSubagent>,
    order: Vec<String>,
}

impl SubagentRegistry {
    /// Binds the root session and clears previously registered children only when switching to a
    /// different root session (preserving children registered during `session/resume|load` replay).
    pub fn reset_root(
        &mut self,
        root_session_id: String,
        root_cwd: Option<String>,
        root_additional_dirs: Vec<String>,
    ) {
        if let Some(ref prev) = self.root_session_id {
            if prev != &root_session_id {
                self.children.clear();
                self.order.clear();
            }
        }
        self.root_session_id = Some(root_session_id);
        self.root_cwd = root_cwd;
        self.root_additional_dirs = root_additional_dirs;
    }

    pub fn contains(&self, session_id: &str) -> bool {
        self.children.contains_key(session_id)
    }

    pub fn can_cancel(&self, session_id: &str) -> bool {
        self.children.get(session_id).is_some_and(|c| c.can_cancel)
    }

    pub fn effective_cwd(&self, session_id: &str) -> Option<String> {
        let mut cur = session_id;
        for _ in 0..32 {
            let Some(child) = self.children.get(cur) else {
                break;
            };
            if let Some(ref cwd) = child.cwd {
                return Some(cwd.clone());
            }
            cur = child.parent_session_id.as_str();
        }
        self.root_cwd.clone()
    }

    pub fn effective_additional_dirs(&self, session_id: &str) -> Option<Vec<String>> {
        let mut cur = session_id;
        for _ in 0..32 {
            let Some(child) = self.children.get(cur) else {
                break;
            };
            if let Some(ref dirs) = child.additional_directories {
                return Some(dirs.clone());
            }
            cur = child.parent_session_id.as_str();
        }
        if self.root_additional_dirs.is_empty() {
            None
        } else {
            Some(self.root_additional_dirs.clone())
        }
    }

    pub fn resolve_scope(&self, session_id: &str) -> Option<EventScope> {
        self.children.get(session_id).map(|c| EventScope {
            session_id: Some(c.session_id.clone()),
            tool_call_id: c.linked_tool_call_id.clone(),
        })
    }

    /// Records a display-only `tool_call_id` link for an already-registered child session.
    pub fn link_tool_call(&mut self, child_session_id: &str, tool_call_id: &str) {
        if let Some(child) = self.children.get_mut(child_session_id) {
            child.linked_tool_call_id = Some(tool_call_id.to_string());
        }
    }

    /// Synthesizes a non-cancelable child registration for legacy v1 `_meta`-only adapters
    /// when a `(child_session_id, parent_tool_call_id)` pair is observed without `subagent_update`.
    /// Returns `Some(SubagentUpdated)` only on first registration (idempotent thereafter).
    pub fn ensure_legacy_child(
        &mut self,
        parent_session_id: &str,
        child_session_id: &str,
        parent_tool_call_id: Option<&str>,
    ) -> Option<AgentTurnStreamEvent> {
        if child_session_id == parent_session_id
            || self.root_session_id.as_deref() == Some(child_session_id)
        {
            return None;
        }
        if let Some(existing) = self.children.get_mut(child_session_id) {
            if existing.linked_tool_call_id.is_none() {
                if let Some(tc) = parent_tool_call_id {
                    existing.linked_tool_call_id = Some(tc.to_string());
                }
            }
            return None;
        }
        self.order.push(child_session_id.to_string());
        self.children.insert(
            child_session_id.to_string(),
            RegisteredSubagent {
                session_id: child_session_id.to_string(),
                parent_session_id: parent_session_id.to_string(),
                title: None,
                description: None,
                can_cancel: false,
                state: None,
                cwd: None,
                additional_directories: None,
                meta: serde_json::Map::new(),
                linked_tool_call_id: parent_tool_call_id.map(str::to_owned),
            },
        );
        self.snapshot_event(child_session_id)
    }

    /// Idempotently mirrors a child's `state_update` snapshot into its registry entry.
    pub fn apply_child_state_update(&mut self, child_session_id: &str, state: SubagentWorkState) {
        if let Some(child) = self.children.get_mut(child_session_id) {
            child.state = Some(state);
        }
    }

    /// Applies an ACP `subagent_update` notification with strict patch semantics and returns
    /// the resolved `SubagentUpdated` snapshot event.
    pub fn apply_subagent_update(
        &mut self,
        enclosing_session_id: &str,
        update: &serde_json::Map<String, Value>,
    ) -> Option<AgentTurnStreamEvent> {
        if let Some(ref root) = self.root_session_id {
            if enclosing_session_id != root && !self.children.contains_key(enclosing_session_id) {
                return None;
            }
        }
        let child_sid = non_empty_str(update.get("sessionId"))?.to_string();
        if child_sid == enclosing_session_id
            || self.root_session_id.as_deref() == Some(child_sid.as_str())
        {
            return None;
        }
        // Prevent cycles when a nested update tries to adopt an ancestor.
        if !self.children.contains_key(&child_sid) {
            let mut ancestor = enclosing_session_id;
            for _ in 0..32 {
                if ancestor == child_sid {
                    return None;
                }
                let Some(p) = self.children.get(ancestor) else {
                    break;
                };
                ancestor = p.parent_session_id.as_str();
            }
            self.order.push(child_sid.clone());
            self.children.insert(
                child_sid.clone(),
                RegisteredSubagent {
                    session_id: child_sid.clone(),
                    parent_session_id: enclosing_session_id.to_string(),
                    title: None,
                    description: None,
                    can_cancel: false,
                    state: None,
                    cwd: None,
                    additional_directories: None,
                    meta: serde_json::Map::new(),
                    linked_tool_call_id: None,
                },
            );
        }

        // Apply patch semantics (omitted = unchanged, null = clear, concrete = replace).
        // Ownership (`parent_session_id`) is never mutated by subsequent updates.
        if let Some(entry) = self.children.get_mut(&child_sid) {
            if let Some(v) = update.get("title") {
                entry.title = match v {
                    Value::Null => None,
                    Value::String(s) => Some(s.clone()),
                    _ => entry.title.clone(),
                };
            }
            if let Some(v) = update.get("description") {
                entry.description = match v {
                    Value::Null => None,
                    Value::String(s) => Some(s.clone()),
                    _ => entry.description.clone(),
                };
            }
            if let Some(v) = update.get("capabilities") {
                entry.can_cancel = match v {
                    Value::Null => false,
                    Value::Object(obj) => obj.get("cancel").is_some_and(Value::is_object),
                    _ => entry.can_cancel,
                };
            }
            if let Some(v) = update.get("state") {
                entry.state = match v {
                    Value::Null => None,
                    Value::Object(obj) => parse_state_update(obj),
                    _ => entry.state.clone(),
                };
            }
            if let Some(v) = update.get("cwd") {
                entry.cwd = match v {
                    Value::Null => None,
                    Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
                    _ => entry.cwd.clone(),
                };
            }
            if let Some(v) = update.get("additionalDirectories") {
                entry.additional_directories = match v {
                    Value::Null => None,
                    Value::Array(arr) => Some(
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect(),
                    ),
                    _ => entry.additional_directories.clone(),
                };
            }
            if let Some(v) = update.get("_meta") {
                match v {
                    Value::Null => entry.meta.clear(),
                    Value::Object(obj) => {
                        for (k, val) in obj {
                            if val.is_null() {
                                entry.meta.remove(k);
                            } else {
                                entry.meta.insert(k.clone(), val.clone());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        self.snapshot_event(&child_sid)
    }

    pub fn snapshot_event(&self, child_sid: &str) -> Option<AgentTurnStreamEvent> {
        let entry = self.children.get(child_sid)?;
        Some(AgentTurnStreamEvent::SubagentUpdated {
            session_id: entry.session_id.clone(),
            parent_session_id: entry.parent_session_id.clone(),
            title: entry.title.clone(),
            description: entry.description.clone(),
            can_cancel: entry.can_cancel,
            state: entry.state.as_ref().map(|s| s.state.clone()),
            stop_reason: entry.state.as_ref().and_then(|s| s.stop_reason.clone()),
            error_message: entry.state.as_ref().and_then(|s| s.error_message.clone()),
            background: entry.state.as_ref().and_then(|s| s.background.clone()),
            cwd: self.effective_cwd(child_sid),
            additional_directories: self.effective_additional_dirs(child_sid),
            meta: if entry.meta.is_empty() {
                None
            } else {
                Some(entry.meta.clone())
            },
        })
    }

    /// Returns snapshots of all registered children in announcement order (for warm turn reuse).
    pub fn snapshot_events(&self) -> Vec<AgentTurnStreamEvent> {
        self.order
            .iter()
            .filter_map(|sid| self.snapshot_event(sid))
            .collect()
    }
}

pub fn parse_background_work(v: &Value) -> Option<Vec<AgentBackgroundWork>> {
    let arr = v.as_array()?;
    let items = arr
        .iter()
        .filter_map(|item| {
            let kind = item.get("type").and_then(Value::as_str)?;
            match kind {
                "terminal" => {
                    non_empty_str(item.get("terminalId")).map(|id| AgentBackgroundWork::Terminal {
                        terminal_id: id.to_string(),
                    })
                }
                "tool_call" => {
                    non_empty_str(item.get("toolCallId")).map(|id| AgentBackgroundWork::ToolCall {
                        tool_call_id: id.to_string(),
                    })
                }
                "subagent" => {
                    non_empty_str(item.get("sessionId")).map(|id| AgentBackgroundWork::Subagent {
                        session_id: id.to_string(),
                    })
                }
                other if !other.is_empty() => Some(AgentBackgroundWork::Other {
                    work_type: other.to_string(),
                }),
                _ => None,
            }
        })
        .collect();
    Some(items)
}

pub(super) fn parse_state_update(
    obj: &serde_json::Map<String, Value>,
) -> Option<SubagentWorkState> {
    let state = non_empty_str(obj.get("state"))?.to_string();
    let stop_reason = non_empty_str(obj.get("stopReason")).map(str::to_owned);
    let background = obj.get("background").and_then(parse_background_work);
    let error_message = obj
        .get("error")
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(SubagentWorkState {
        state,
        stop_reason,
        error_message,
        background,
    })
}

#[derive(Debug, Default, Clone)]
struct TrackedToolCall {
    kind: Option<String>,
    title: String,
    status: String,
    locations: Vec<AgentToolCallLocation>,
    input_summary: Option<String>,
    output_summary: Option<String>,
    diff: Option<String>,
    session_refs: Vec<String>,
}

#[derive(Debug, Default, Clone)]
struct TrackedSessionMessage {
    sender_session_id: Option<String>,
    recipient_session_id: Option<String>,
    sender_message_id: Option<String>,
    recipient_message_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ScopeKey {
    Session(String),
    ToolCall(String),
}

impl ScopeKey {
    fn from_scope(scope: &EventScope) -> Option<Self> {
        if let Some(ref sid) = scope.session_id {
            Some(ScopeKey::Session(sid.clone()))
        } else {
            scope
                .tool_call_id
                .as_ref()
                .map(|tc| ScopeKey::ToolCall(tc.clone()))
        }
    }
}

/// v2 sends both incremental chunks and authoritative replacements for the same message.
#[derive(Debug, Default)]
struct Messages {
    indices: HashMap<String, usize>,
    parts: Vec<String>,
}

impl Messages {
    fn update(
        &mut self,
        id: &str,
        text: String,
        replace: bool,
        thought: bool,
    ) -> Vec<AgentTurnStreamEvent> {
        let index = *self.indices.entry(id.to_owned()).or_insert_with(|| {
            self.parts.push(String::new());
            self.parts.len() - 1
        });
        let part = &mut self.parts[index];
        let delta = if replace {
            if *part == text {
                return vec![];
            }
            let suffix = text.strip_prefix(part.as_str()).map(str::to_owned);
            *part = text;
            suffix
        } else {
            part.push_str(&text);
            Some(text)
        };
        if let Some(text) = delta.filter(|_| index + 1 == self.parts.len()) {
            if thought {
                vec![AgentTurnStreamEvent::ThoughtDelta { text }]
            } else {
                vec![AgentTurnStreamEvent::TextDelta { text }]
            }
        } else if thought {
            vec![AgentTurnStreamEvent::ThoughtReplaced {
                text: self.parts.concat(),
            }]
        } else {
            vec![AgentTurnStreamEvent::TextReplaced {
                text: self.parts.concat(),
            }]
        }
    }
}

fn block_text(blocks: &Value) -> String {
    blocks
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(format_content_block_summary)
        .collect()
}

fn format_content_block_summary(block: &Value) -> Option<String> {
    if let Some(text) = block.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    let kind = block.get("type").and_then(Value::as_str)?;
    match kind {
        "image" => {
            let mime = block
                .get("mimeType")
                .and_then(Value::as_str)
                .unwrap_or("image");
            Some(format!("[image: {mime}]"))
        }
        "audio" => {
            let mime = block
                .get("mimeType")
                .and_then(Value::as_str)
                .unwrap_or("audio");
            Some(format!("[audio: {mime}]"))
        }
        "resource_link" => {
            let label = block
                .get("name")
                .and_then(Value::as_str)
                .or_else(|| block.get("uri").and_then(Value::as_str))
                .unwrap_or("resource");
            Some(format!("[resource: {label}]"))
        }
        "resource" => {
            if let Some(text) = block.pointer("/resource/text").and_then(Value::as_str) {
                return Some(text.to_string());
            }
            let uri = block
                .pointer("/resource/uri")
                .and_then(Value::as_str)
                .unwrap_or("resource");
            Some(format!("[resource: {uri}]"))
        }
        _ => None,
    }
}

/// A root session may explicitly advertise an empty command list.
pub(super) type CommandSnapshot = Arc<Mutex<Option<Vec<AgentAvailableCommand>>>>;

/// Stateful per-turn mapper converting ACP `session/update` notifications into normalized
/// `AgentTurnStreamEvent`s while aggregating full `final_text` and `usage`.
#[derive(Debug, Default)]
pub struct AcpEventMapper {
    /// Set true only right before `session/prompt` is sent (suppresses `session/load` history replay
    /// and pre-prompt startup banners such as `pi-acp` `_meta.piAcp.startupInfo`).
    capturing_turn: bool,
    startup_banner: Option<String>,
    banner_suppressed: bool,
    messages: Messages,
    thoughts: Messages,
    pub(super) session_id: Option<String>,
    pub(super) latest_config: Option<Vec<AgentConfigOption>>,
    latest_usage: Option<AgentUsageInfo>,
    pub(super) command_snapshot: CommandSnapshot,
    tool_calls: HashMap<String, TrackedToolCall>,
    /// Shared connection-level registry of ACP-native child sessions (survives across warm turns).
    subagents: Arc<Mutex<SubagentRegistry>>,
    /// Legacy fallback mapping embedded child `sessionId` -> parent `tool_call_id` for adapters
    /// emitting `_meta.childSessionId` / `_meta.parentToolUseId` without `subagent_update`.
    child_session_scopes: HashMap<String, String>,
    scoped_messages: HashMap<ScopeKey, Messages>,
    scoped_thoughts: HashMap<ScopeKey, Messages>,
    scoped_tool_calls: HashMap<(ScopeKey, String), TrackedToolCall>,
    session_messages: HashMap<(Option<ScopeKey>, String), TrackedSessionMessage>,
}

impl AcpEventMapper {
    pub fn new(startup_banner: Option<String>) -> Self {
        Self::with_subagents(
            startup_banner,
            Arc::new(Mutex::new(SubagentRegistry::default())),
        )
    }

    pub fn with_subagents(
        startup_banner: Option<String>,
        subagents: Arc<Mutex<SubagentRegistry>>,
    ) -> Self {
        Self {
            startup_banner,
            subagents,
            ..Default::default()
        }
    }

    pub fn bind_root_session(
        &mut self,
        session_id: String,
        cwd: Option<String>,
        additional_dirs: Vec<String>,
    ) {
        self.session_id = Some(session_id.clone());
        self.subagents
            .lock()
            .unwrap()
            .reset_root(session_id, cwd, additional_dirs);
    }

    pub fn start_turn_capture(&mut self) {
        self.capturing_turn = true;
    }

    pub fn set_startup_banner(&mut self, banner: Option<String>) {
        self.startup_banner = banner;
    }

    pub fn take_final_text(&self) -> String {
        self.messages.parts.concat()
    }

    pub fn latest_usage(&self) -> Option<AgentUsageInfo> {
        self.latest_usage.clone()
    }

    pub fn latest_available_commands(&self) -> Option<Vec<AgentAvailableCommand>> {
        self.command_snapshot.lock().unwrap().clone()
    }

    /// Creates a post-idle mapper that inherits tracked tool call titles and legacy child scope
    /// bindings from the finishing turn mapper so background completion updates keep full context.
    pub fn into_idle_mapper(&self) -> Self {
        Self {
            capturing_turn: true,
            session_id: self.session_id.clone(),
            tool_calls: self.tool_calls.clone(),
            command_snapshot: Arc::clone(&self.command_snapshot),
            subagents: Arc::clone(&self.subagents),
            child_session_scopes: self.child_session_scopes.clone(),
            scoped_tool_calls: self.scoped_tool_calls.clone(),
            session_messages: self.session_messages.clone(),
            ..Default::default()
        }
    }

    /// Resolves a child `sessionId` to its `EventScope` (checking ACP `SubagentRegistry` first,
    /// then legacy `_meta` bindings).
    pub fn resolve_session_scope(&self, session_id: &str) -> EventScope {
        if let Some(scope) = self.subagents.lock().unwrap().resolve_scope(session_id) {
            return scope;
        }
        if let Some(tc_id) = self.child_session_scopes.get(session_id) {
            return EventScope {
                tool_call_id: Some(tc_id.clone()),
                session_id: Some(session_id.to_string()),
            };
        }
        EventScope::default()
    }

    /// Maps an ACP `session/update` notification `params` into zero or more `AgentTurnStreamEvent`s.
    pub fn map_session_update(&mut self, params: &Value) -> Vec<AgentTurnStreamEvent> {
        self.map_session_update_scoped(params)
            .into_iter()
            .map(|(_, ev)| ev)
            .collect()
    }

    /// Maps an ACP `session/update` notification `params` into `(EventScope, event)` pairs.
    pub fn map_session_update_scoped(
        &mut self,
        params: &Value,
    ) -> Vec<(EventScope, AgentTurnStreamEvent)> {
        let Some(update) = params.get("update").and_then(Value::as_object) else {
            return Vec::new();
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let u = &params["update"];

        let explicit_tc = extract_parent_tool_call_id(params, Some(u));
        let meta_child_sid = if explicit_tc.is_some() {
            extract_meta_child_session_id(params, Some(u))
        } else {
            None
        };
        let incoming_sid = non_empty_str(params.get("sessionId"));
        let mut synthetic_announcements: Vec<(EventScope, AgentTurnStreamEvent)> = Vec::new();
        let scope = if let Some(parent_sid) = &self.session_id {
            match incoming_sid {
                Some(sid) if sid != parent_sid => {
                    if let Some(mut reg_scope) = self.subagents.lock().unwrap().resolve_scope(sid) {
                        if let Some(exp) = explicit_tc {
                            reg_scope.tool_call_id = Some(exp);
                        }
                        reg_scope
                    } else if let Some(bound) = self.child_session_scopes.get(sid).cloned() {
                        let tc = explicit_tc.or(Some(bound));
                        if let Some(ev) = self.subagents.lock().unwrap().ensure_legacy_child(
                            parent_sid,
                            sid,
                            tc.as_deref(),
                        ) {
                            synthetic_announcements.push((EventScope::default(), ev));
                        }
                        EventScope {
                            tool_call_id: tc,
                            session_id: Some(sid.to_string()),
                        }
                    } else if let Some(exp) = explicit_tc {
                        self.child_session_scopes
                            .insert(sid.to_string(), exp.clone());
                        if let Some(ev) = self.subagents.lock().unwrap().ensure_legacy_child(
                            parent_sid,
                            sid,
                            Some(exp.as_str()),
                        ) {
                            synthetic_announcements.push((EventScope::default(), ev));
                        }
                        EventScope {
                            tool_call_id: Some(exp),
                            session_id: Some(sid.to_string()),
                        }
                    } else {
                        return vec![];
                    }
                }
                _ => {
                    let meta_sid = meta_child_sid.filter(|s| s != parent_sid);
                    if let (Some(ref csid), Some(ref tc)) = (&meta_sid, &explicit_tc) {
                        self.child_session_scopes
                            .entry(csid.clone())
                            .or_insert_with(|| tc.clone());
                        if let Some(ev) = self.subagents.lock().unwrap().ensure_legacy_child(
                            parent_sid,
                            csid,
                            Some(tc.as_str()),
                        ) {
                            synthetic_announcements.push((EventScope::default(), ev));
                        }
                    }
                    EventScope {
                        tool_call_id: explicit_tc,
                        session_id: meta_sid,
                    }
                }
            }
        } else if let Some(sid) = incoming_sid {
            if let Some(mut reg_scope) = self.subagents.lock().unwrap().resolve_scope(sid) {
                if let Some(exp) = explicit_tc {
                    reg_scope.tool_call_id = Some(exp);
                }
                reg_scope
            } else {
                EventScope {
                    tool_call_id: explicit_tc,
                    session_id: meta_child_sid.filter(|s| s != sid),
                }
            }
        } else {
            EventScope {
                tool_call_id: explicit_tc,
                session_id: meta_child_sid,
            }
        };

        let scope_key = ScopeKey::from_scope(&scope);
        let string = |key: &str| u[key].as_str().map(str::to_owned);
        let events = match kind {
            "subagent_update" => {
                // Always register child sessions even before `capturing_turn` (e.g. session/resume replay).
                let Some(enclosing_sid) = incoming_sid.or(self.session_id.as_deref()) else {
                    return vec![];
                };
                self.subagents
                    .lock()
                    .unwrap()
                    .apply_subagent_update(enclosing_sid, update)
                    .into_iter()
                    .collect()
            }
            "state_update" => {
                let Some(work_state) = parse_state_update(update) else {
                    return vec![];
                };
                if let Some(ref child_sid) = scope.session_id {
                    self.subagents
                        .lock()
                        .unwrap()
                        .apply_child_state_update(child_sid, work_state.clone());
                }
                if !self.capturing_turn {
                    return vec![];
                }
                let mut events = Vec::new();
                if work_state.state == "idle" {
                    let usage = parse_usage_update(update);
                    if has_any_usage(&usage) {
                        if scope.is_root() {
                            self.merge_usage(&usage);
                        }
                        events.push(AgentTurnStreamEvent::UsageReported { usage });
                    }
                    if let Some(ref message) = work_state.error_message {
                        events.push(AgentTurnStreamEvent::Warning {
                            message: message.clone(),
                        });
                    }
                }
                events.push(AgentTurnStreamEvent::StateUpdated {
                    state: work_state.state,
                    stop_reason: work_state.stop_reason,
                    background: work_state.background,
                    error_message: work_state.error_message,
                });
                events
            }
            "user_message" if self.capturing_turn => {
                let Some(content) = update.get("content") else {
                    return synthetic_announcements;
                };
                let text = block_text(content);
                let message_id = non_empty_str(update.get("messageId"))
                    .unwrap_or_default()
                    .to_string();
                vec![AgentTurnStreamEvent::UserMessage { message_id, text }]
            }
            "user_message_chunk" if self.capturing_turn => {
                let text = extract_chunk_text(update);
                if text.is_empty() {
                    return synthetic_announcements;
                }
                let message_id = non_empty_str(update.get("messageId"))
                    .unwrap_or_default()
                    .to_string();
                vec![AgentTurnStreamEvent::UserMessageChunk { message_id, text }]
            }
            "session_message" if self.capturing_turn => {
                let Some(message_id) = non_empty_str(update.get("messageId")).map(str::to_owned)
                else {
                    return vec![];
                };
                let entry = self
                    .session_messages
                    .entry((scope_key.clone(), message_id.clone()))
                    .or_default();
                let patch_opt = |field: &mut Option<String>, key: &str| {
                    if let Some(v) = update.get(key) {
                        *field = match v {
                            Value::Null => None,
                            Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
                            _ => field.clone(),
                        };
                    }
                };
                patch_opt(&mut entry.sender_session_id, "senderSessionId");
                patch_opt(&mut entry.recipient_session_id, "recipientSessionId");
                patch_opt(&mut entry.sender_message_id, "senderMessageId");
                patch_opt(&mut entry.recipient_message_id, "recipientMessageId");
                let text = update.get("content").map(|v| match v {
                    Value::Null => String::new(),
                    other => block_text(other),
                });
                vec![AgentTurnStreamEvent::SessionMessage {
                    message_id,
                    sender_session_id: entry.sender_session_id.clone(),
                    recipient_session_id: entry.recipient_session_id.clone(),
                    sender_message_id: entry.sender_message_id.clone(),
                    recipient_message_id: entry.recipient_message_id.clone(),
                    text,
                }]
            }
            "session_message_chunk" if self.capturing_turn => {
                let Some(message_id) = non_empty_str(update.get("messageId")).map(str::to_owned)
                else {
                    return vec![];
                };
                let text = extract_chunk_text(update);
                if text.is_empty() {
                    return vec![];
                }
                vec![AgentTurnStreamEvent::SessionMessageChunk { message_id, text }]
            }
            "terminal_update" | "terminal_output_chunk" if self.capturing_turn => {
                let Some(terminal_id) = string("terminalId") else {
                    return vec![];
                };
                let mut events = Vec::new();
                let replace = kind == "terminal_update";
                if replace {
                    events.push(AgentTurnStreamEvent::TerminalUpdate {
                        terminal_id: terminal_id.clone(),
                        cwd: string("cwd"),
                        exit_code: u["exitStatus"]["exitCode"].as_i64(),
                        signal: u["exitStatus"]["signal"].as_str().map(str::to_owned),
                    });
                }
                let data = if replace {
                    &u["output"]["data"]
                } else {
                    &u["data"]
                };
                if let Some(data) = data.as_str() {
                    events.push(AgentTurnStreamEvent::TerminalOutputChunk {
                        terminal_id,
                        data: data.into(),
                        replace,
                    });
                }
                events
            }
            "notice" => vec![AgentTurnStreamEvent::Notice {
                severity: string("severity").unwrap_or_else(|| "info".into()),
                title: string("title").unwrap_or_default(),
                description: string("description"),
            }],
            "session_info_update" => vec![AgentTurnStreamEvent::SessionInfoUpdated {
                title: string("title"),
                updated_at: string("updatedAt"),
            }],
            "compaction_update" | "compaction_summary_chunk" if self.capturing_turn => {
                let Some(compaction_id) = string("compactionId") else {
                    return vec![];
                };
                if kind == "compaction_summary_chunk" {
                    vec![AgentTurnStreamEvent::CompactionSummaryChunk {
                        compaction_id,
                        text: extract_chunk_text(update),
                    }]
                } else {
                    vec![AgentTurnStreamEvent::CompactionUpdate {
                        compaction_id,
                        status: string("status"),
                        summary: update.get("summary").map(block_text),
                        error: string("error"),
                    }]
                }
            }
            "agent_message_chunk" | "agent_message" | "agent_thought_chunk" | "agent_thought" => {
                if !self.capturing_turn
                    || !update.contains_key("content") && !kind.ends_with("_chunk")
                {
                    return vec![];
                }
                let replace = !kind.ends_with("_chunk");
                let text = if replace {
                    block_text(&u["content"])
                } else {
                    extract_chunk_text(update)
                };
                if !replace && text.is_empty() {
                    return vec![];
                }
                let id = u["messageId"].as_str().unwrap_or_default();
                let is_thought = kind.starts_with("agent_thought");
                if let Some(ref sc) = scope_key {
                    let store = if is_thought {
                        self.scoped_thoughts.entry(sc.clone()).or_default()
                    } else {
                        self.scoped_messages.entry(sc.clone()).or_default()
                    };
                    store.update(id, text, replace, is_thought)
                } else if is_thought {
                    self.thoughts.update(id, text, replace, true)
                } else {
                    // Suppress residual async startup banner from `pi-acp` (`_meta.piAcp.startupInfo`)
                    if !self.banner_suppressed && self.messages.parts.is_empty() {
                        if let Some(ref banner) = self.startup_banner {
                            if text.trim() == banner.trim()
                                || (banner.len() >= 16 && text.contains(banner.trim()))
                            {
                                self.banner_suppressed = true;
                                return Vec::new();
                            }
                        }
                        // Also check `_meta.piAcp.startupInfo` directly on the update object
                        if update
                            .get("_meta")
                            .and_then(|m| m.pointer("/piAcp/startupInfo"))
                            .is_some()
                        {
                            self.banner_suppressed = true;
                            return Vec::new();
                        }
                    }
                    self.messages.update(id, text, replace, false)
                }
            }
            "tool_call_content_chunk" if self.capturing_turn => {
                let Some(tool_call_id) = string("toolCallId") else {
                    return synthetic_announcements;
                };
                let (output, patch, session_refs) =
                    extract_tool_content(std::slice::from_ref(&u["content"]));
                if !session_refs.is_empty() {
                    {
                        let mut reg = self.subagents.lock().unwrap();
                        for sid in &session_refs {
                            reg.link_tool_call(sid, &tool_call_id);
                        }
                    }
                    let entry = if let Some(ref sc) = scope_key {
                        self.scoped_tool_calls
                            .entry((sc.clone(), tool_call_id.clone()))
                            .or_insert_with(|| TrackedToolCall {
                                title: tool_call_id.clone(),
                                status: "in_progress".to_string(),
                                ..Default::default()
                            })
                    } else {
                        self.tool_calls
                            .entry(tool_call_id.clone())
                            .or_insert_with(|| TrackedToolCall {
                                title: tool_call_id.clone(),
                                status: "in_progress".to_string(),
                                ..Default::default()
                            })
                    };
                    for sid in session_refs {
                        if !entry.session_refs.contains(&sid) {
                            entry.session_refs.push(sid);
                        }
                    }
                    synthetic_announcements.push((
                        scope,
                        AgentTurnStreamEvent::ToolCall {
                            tool_call_id,
                            kind: entry.kind.clone(),
                            title: entry.title.clone(),
                            status: entry.status.clone(),
                            locations: entry.locations.clone(),
                            input_summary: entry.input_summary.clone(),
                            output_summary: entry.output_summary.clone(),
                            diff: entry.diff.clone(),
                            truncated: false,
                            original_bytes: None,
                            session_refs: entry.session_refs.clone(),
                        },
                    ));
                    return synthetic_announcements;
                }
                let diff = patch.is_some();
                patch
                    .or(output)
                    .map(|text| AgentTurnStreamEvent::ToolCallContentChunk {
                        tool_call_id,
                        text,
                        diff,
                    })
                    .into_iter()
                    .collect()
            }
            "tool_call" | "tool_call_update" => {
                if !self.capturing_turn {
                    return Vec::new();
                }
                let tool_call_id = update
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                if scope.is_root() {
                    if let Some(child_sid) = extract_child_session_id(u) {
                        if Some(child_sid.as_str()) != self.session_id.as_deref() {
                            self.child_session_scopes
                                .insert(child_sid.clone(), tool_call_id.clone());
                            if let Some(ref parent_sid) = self.session_id {
                                if let Some(ev) =
                                    self.subagents.lock().unwrap().ensure_legacy_child(
                                        parent_sid,
                                        &child_sid,
                                        Some(tool_call_id.as_str()),
                                    )
                                {
                                    synthetic_announcements.push((EventScope::default(), ev));
                                }
                            }
                        }
                    }
                }
                let entry = if let Some(ref sc) = scope_key {
                    self.scoped_tool_calls
                        .entry((sc.clone(), tool_call_id.clone()))
                        .or_insert_with(|| TrackedToolCall {
                            title: tool_call_id.clone(),
                            status: "in_progress".to_string(),
                            ..Default::default()
                        })
                } else {
                    self.tool_calls
                        .entry(tool_call_id.clone())
                        .or_insert_with(|| TrackedToolCall {
                            title: tool_call_id.clone(),
                            status: "in_progress".to_string(),
                            ..Default::default()
                        })
                };

                if let Some(k) = update.get("kind").and_then(Value::as_str) {
                    entry.kind = Some(k.to_string());
                }
                if let Some(t) = update.get("title").and_then(Value::as_str) {
                    entry.title = t.to_string();
                }
                if let Some(st) = update.get("status").and_then(Value::as_str) {
                    entry.status = st.to_string();
                }
                if let Some(locs) = update.get("locations") {
                    let parsed = parse_locations(locs);
                    if !parsed.is_empty() {
                        entry.locations = parsed;
                    }
                }
                if let Some(raw_in) = update.get("rawInput") {
                    if !raw_in.is_null() {
                        entry.input_summary = Some(summarize_json_value(raw_in));
                    }
                }
                if let Some(raw_out) = update.get("rawOutput") {
                    if !raw_out.is_null() {
                        entry.output_summary = Some(summarize_json_value(raw_out));
                    }
                }
                if let Some(content) = update.get("content").and_then(Value::as_array) {
                    let (out_text, diff_text, session_refs) = extract_tool_content(content);
                    if let Some(o) = out_text {
                        entry.output_summary = Some(o);
                    }
                    if let Some(d) = diff_text {
                        entry.diff = Some(d);
                    }
                    if !session_refs.is_empty() {
                        {
                            let mut reg = self.subagents.lock().unwrap();
                            for sid in &session_refs {
                                reg.link_tool_call(sid, &tool_call_id);
                            }
                        }
                        for sid in session_refs {
                            if !entry.session_refs.contains(&sid) {
                                entry.session_refs.push(sid);
                            }
                        }
                    }
                }

                vec![AgentTurnStreamEvent::ToolCall {
                    tool_call_id,
                    kind: entry.kind.clone(),
                    title: entry.title.clone(),
                    status: entry.status.clone(),
                    locations: entry.locations.clone(),
                    input_summary: entry.input_summary.clone(),
                    output_summary: entry.output_summary.clone(),
                    diff: entry.diff.clone(),
                    truncated: false,
                    original_bytes: None,
                    session_refs: entry.session_refs.clone(),
                }]
            }
            "plan" | "plan_update" | "plan_removed" => {
                if !self.capturing_turn {
                    return Vec::new();
                }
                let plan = u.get("plan").unwrap_or(u);
                if let Some(content) = plan["content"].as_str() {
                    vec![AgentTurnStreamEvent::PlanUpdated {
                        entries: vec![AgentPlanEntry {
                            content: content.into(),
                            priority: None,
                            status: "in_progress".into(),
                        }],
                    }]
                } else {
                    let entries = plan
                        .get("entries")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|e| {
                                    let obj = e.as_object()?;
                                    let content =
                                        obj.get("content").and_then(Value::as_str)?.to_string();
                                    let priority = obj
                                        .get("priority")
                                        .and_then(Value::as_str)
                                        .map(ToString::to_string);
                                    let status = obj
                                        .get("status")
                                        .and_then(Value::as_str)
                                        .unwrap_or("pending")
                                        .to_string();
                                    Some(AgentPlanEntry {
                                        content,
                                        priority,
                                        status,
                                    })
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    vec![AgentTurnStreamEvent::PlanUpdated { entries }]
                }
            }
            "usage_update" if self.capturing_turn => {
                let usage = parse_usage_update(update);
                if has_any_usage(&usage) {
                    if scope.is_root() {
                        self.merge_usage(&usage);
                    }
                    vec![AgentTurnStreamEvent::UsageReported { usage }]
                } else {
                    Vec::new()
                }
            }
            "config_option_update" => {
                let config_options: Vec<AgentConfigOption> = update
                    .get("configOptions")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(parse_config_option).collect())
                    .unwrap_or_default();
                if self.capturing_turn && u["configOptions"].is_array() {
                    if scope.is_root() {
                        self.latest_config = Some(config_options.clone());
                    }
                    vec![AgentTurnStreamEvent::ConfigUpdated {
                        models: models_from_options(&config_options),
                        modes: modes_from_options(&config_options),
                        config_options,
                    }]
                } else {
                    Vec::new()
                }
            }
            "current_mode_update" => {
                if self.capturing_turn {
                    if let Some(mode_id) = update.get("currentModeId").and_then(Value::as_str) {
                        vec![AgentTurnStreamEvent::ConfigUpdated {
                            models: None,
                            modes: Some(AgentModeState {
                                current_mode_id: mode_id.to_string(),
                                available_modes: Vec::new(),
                            }),
                            config_options: Vec::new(),
                        }]
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            }
            "available_commands_update" => {
                // Emitted right after `session/new|load` (before `capturing_turn` is enabled),
                // so always forward it to clients rather than gating on `capturing_turn`.
                let commands = parse_available_commands(update);
                if scope.is_root() {
                    *self.command_snapshot.lock().unwrap() = Some(commands.clone());
                }
                vec![AgentTurnStreamEvent::AvailableCommandsUpdated { commands }]
            }
            _ => Vec::new(),
        };

        synthetic_announcements.extend(events.into_iter().map(|ev| (scope.clone(), ev)));
        synthetic_announcements
    }

    pub(super) fn merge_usage(&mut self, incoming: &AgentUsageInfo) {
        let cur = self
            .latest_usage
            .get_or_insert_with(AgentUsageInfo::default);
        if incoming.input_tokens.is_some() {
            cur.input_tokens = incoming.input_tokens;
        }
        if incoming.output_tokens.is_some() {
            cur.output_tokens = incoming.output_tokens;
        }
        if incoming.cache_read_tokens.is_some() {
            cur.cache_read_tokens = incoming.cache_read_tokens;
        }
        if incoming.cache_write_tokens.is_some() {
            cur.cache_write_tokens = incoming.cache_write_tokens;
        }
        if incoming.cost_usd.is_some() {
            cur.cost_usd = incoming.cost_usd;
        }
        if incoming.context_used.is_some() {
            cur.context_used = incoming.context_used;
        }
        if incoming.context_size.is_some() {
            cur.context_size = incoming.context_size;
        }
    }
}

fn extract_chunk_text(update: &serde_json::Map<String, Value>) -> String {
    if let Some(content) = update.get("content") {
        if let Some(s) = format_content_block_summary(content) {
            return s;
        }
        if let Some(s) = content.as_str() {
            return s.to_string();
        }
    }
    update
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn summarize_json_value(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn extract_tool_content(content: &[Value]) -> (Option<String>, Option<String>, Vec<String>) {
    let mut outputs = Vec::new();
    let mut diffs = Vec::new();
    let mut session_refs = Vec::new();
    for item in content {
        let kind = item.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "diff" => {
                if let Some(patch) = item.pointer("/patch/text").and_then(Value::as_str) {
                    diffs.push(patch.to_owned());
                    continue;
                }
                if let Some(changes) = item.get("changes") {
                    diffs.push(summarize_json_value(changes));
                    continue;
                }
                let path = item.get("path").and_then(Value::as_str).unwrap_or("");
                let old_t = item.get("oldText").and_then(Value::as_str).unwrap_or("");
                let new_t = item.get("newText").and_then(Value::as_str).unwrap_or("");
                diffs.push(format!("--- {path}\n-{old_t}\n+{new_t}"));
            }
            "content" => {
                if let Some(text) = item
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(Value::as_str)
                {
                    outputs.push(text.to_string());
                }
            }
            "text" => {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    outputs.push(text.to_string());
                }
            }
            "session" => {
                if let Some(sid) = non_empty_str(item.get("sessionId")) {
                    if !session_refs.iter().any(|s| s == sid) {
                        session_refs.push(sid.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    let out = if outputs.is_empty() {
        None
    } else {
        Some(outputs.join("\n"))
    };
    let diff = if diffs.is_empty() {
        None
    } else {
        Some(diffs.join("\n"))
    };
    (out, diff, session_refs)
}

pub fn parse_usage_update(update: &serde_json::Map<String, Value>) -> AgentUsageInfo {
    let usage_obj = update
        .get("usage")
        .and_then(Value::as_object)
        .unwrap_or(update);
    let cost_usd = update
        .get("cost")
        .and_then(|c| c.get("amount"))
        .and_then(Value::as_f64)
        .or_else(|| usage_obj.get("costUsd").and_then(Value::as_f64))
        .or_else(|| usage_obj.get("cost_usd").and_then(Value::as_f64));
    AgentUsageInfo {
        input_tokens: usage_obj
            .get("inputTokens")
            .or_else(|| usage_obj.get("input_tokens"))
            .and_then(Value::as_u64),
        output_tokens: usage_obj
            .get("outputTokens")
            .or_else(|| usage_obj.get("output_tokens"))
            .and_then(Value::as_u64),
        cache_read_tokens: usage_obj
            .get("cacheReadTokens")
            .or_else(|| usage_obj.get("cachedReadTokens"))
            .or_else(|| usage_obj.get("cache_read_tokens"))
            .and_then(Value::as_u64),
        cache_write_tokens: usage_obj
            .get("cacheWriteTokens")
            .or_else(|| usage_obj.get("cachedWriteTokens"))
            .or_else(|| usage_obj.get("cache_write_tokens"))
            .and_then(Value::as_u64),
        cost_usd,
        context_used: update
            .get("used")
            .or_else(|| usage_obj.get("contextUsed"))
            .or_else(|| usage_obj.get("context_used"))
            .and_then(Value::as_u64),
        context_size: update
            .get("size")
            .or_else(|| usage_obj.get("contextSize"))
            .or_else(|| usage_obj.get("context_size"))
            .and_then(Value::as_u64),
    }
}

fn has_any_usage(u: &AgentUsageInfo) -> bool {
    u.input_tokens.is_some()
        || u.output_tokens.is_some()
        || u.cache_read_tokens.is_some()
        || u.cache_write_tokens.is_some()
        || u.cost_usd.is_some()
        || u.context_used.is_some()
        || u.context_size.is_some()
}

fn parse_available_commands(update: &serde_json::Map<String, Value>) -> Vec<AgentAvailableCommand> {
    update
        .get("availableCommands")
        .or_else(|| update.get("available_commands"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|c| {
                    let obj = c.as_object()?;
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())?
                        .to_string();
                    let description = obj
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    let input_hint = obj
                        .get("input")
                        .and_then(|i| i.get("hint"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    let kind = obj
                        .get("kind")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    let source = obj
                        .get("source")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .or_else(|| Some("agent".to_string()));
                    let path = obj
                        .get("path")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    Some(AgentAvailableCommand {
                        name,
                        description,
                        input_hint,
                        kind,
                        source,
                        path,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn v2_streams_tool_updates_without_polluting_the_reply() {
        use AgentTurnStreamEvent::*;
        let mut mapper = AcpEventMapper::new(None);
        mapper.start_turn_capture();
        let mut event = |update: Value| {
            mapper
                .map_session_update(&json!({"update":update}))
                .pop()
                .unwrap()
        };
        let patch = "diff --git /repo/a /repo/a";
        assert!(
            matches!(event(json!({"sessionUpdate":"tool_call_update","toolCallId":"a","content":[{"type":"diff","patch":{"format":"git_patch","text":patch}}]})),ToolCall{diff:Some(d),..} if d==patch)
        );
        assert!(
            matches!(event(json!({"sessionUpdate":"tool_call_content_chunk","toolCallId":"a","content":{"type":"content","content":{"type":"text","text":"abc"}}})), ToolCallContentChunk{text,..} if text=="abc")
        );
        assert!(
            matches!(event(json!({"sessionUpdate":"terminal_output_chunk","terminalId":"term","data":"YQ=="})),TerminalOutputChunk{data,replace:false,..} if data=="YQ==")
        );
        assert!(matches!(
            event(
                json!({"sessionUpdate":"terminal_update","terminalId":"term","exitStatus":{"exitCode":42}})
            ),
            TerminalUpdate {
                exit_code: Some(42),
                ..
            }
        ));
        assert!(
            matches!(event(json!({"sessionUpdate":"plan_update","plan":{"type":"items","entries":[{"content":"test"}]}})), PlanUpdated{entries} if entries.len()==1)
        );
        assert!(
            matches!(event(json!({"sessionUpdate":"plan_removed","planId":"plan"})), PlanUpdated{entries} if entries.is_empty())
        );
        assert!(
            matches!(event(json!({"sessionUpdate":"compaction_summary_chunk","compactionId":"c","content":{"type":"text","text":"summary"}})), CompactionSummaryChunk{text,..} if text=="summary")
        );
        assert_eq!(mapper.take_final_text(), "");
    }

    #[test]
    fn v2_permission_subjects_keep_sandbox_inputs() {
        let call = json!({"toolCallId":"tc", "kind":"edit", "locations":[{"path":"/repo/file"}]});
        let prompt = parse_permission_request(
            "p".into(),
            1,
            &json!({"subject":{"type":"tool_call", "toolCall":call},"title":"Edit?"}),
        );
        assert_eq!(prompt.title, "Edit?");
        assert_eq!(prompt.kind.as_deref(), Some("edit"));
        assert_eq!(prompt.locations[0].path, "/repo/file");
        let command = parse_permission_request(
            "p".into(),
            2,
            &json!({"subject":{"type":"command","cwd":"/repo","command":"ls"}}),
        );
        assert_eq!(command.kind.as_deref(), Some("execute"));
        assert_eq!(command.locations[0].path, "/repo");
    }

    #[test]
    fn available_commands_update_is_forwarded_even_before_turn_capture() {
        let mut mapper = AcpEventMapper::new(None);
        let params = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "available_commands_update",
                "availableCommands": [
                    { "name": "compact", "description": "Compact context", "input": { "hint": "optional" } },
                    { "name": "ponytail", "description": "Set mode" }
                ]
            }
        });
        let events = mapper.map_session_update(&params);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentTurnStreamEvent::AvailableCommandsUpdated { commands } => {
                assert_eq!(commands.len(), 2);
                assert_eq!(commands[0].name, "compact");
                assert_eq!(commands[0].input_hint.as_deref(), Some("optional"));
                assert_eq!(commands[1].name, "ponytail");
                assert_eq!(commands[1].input_hint, None);
            }
            other => panic!("expected AvailableCommandsUpdated, got {other:?}"),
        }
        assert_eq!(mapper.latest_available_commands().unwrap().len(), 2);
        mapper.session_id = Some("s1".into());
        let mut idle = mapper.into_idle_mapper();
        let clear = |sid| {
            json!({ "sessionId": sid, "update": {
                "sessionUpdate": "available_commands_update", "availableCommands": []
            } })
        };
        idle.map_session_update(&clear("child"));
        assert_eq!(mapper.latest_available_commands().unwrap().len(), 2);
        idle.map_session_update(&clear("s1"));
        assert_eq!(mapper.latest_available_commands(), Some(vec![]));
    }

    #[test]
    fn scoped_subagent_updates_route_without_polluting_parent_text_or_usage() {
        let mut mapper = AcpEventMapper::new(None);
        mapper.session_id = Some("parent_s1".into());
        mapper.start_turn_capture();

        // Parent text and usage
        let p_ev = mapper.map_session_update_scoped(&json!({
            "sessionId": "parent_s1",
            "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "parent-reply" } }
        }));
        assert_eq!(p_ev.len(), 1);
        assert!(p_ev[0].0.is_root());

        // Parent launches subagent tool_call exposing child sessionId; mapper synthesizes a
        // non-cancelable SubagentUpdated announcement ahead of the ToolCall for v1/v2 parity.
        let tc_ev = mapper.map_session_update_scoped(&json!({
            "sessionId": "parent_s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_sub_1",
                "kind": "task",
                "title": "Explore repo",
                "_meta": { "childSessionId": "child_s1" }
            }
        }));
        assert_eq!(tc_ev.len(), 2);
        assert!(tc_ev[0].0.is_root());
        assert!(matches!(
            &tc_ev[0].1,
            AgentTurnStreamEvent::SubagentUpdated {
                session_id,
                parent_session_id,
                can_cancel: false,
                ..
            } if session_id == "child_s1" && parent_session_id == "parent_s1"
        ));
        assert!(tc_ev[1].0.is_root());
        assert!(
            matches!(&tc_ev[1].1, AgentTurnStreamEvent::ToolCall { tool_call_id, .. } if tool_call_id == "tc_sub_1")
        );
        assert_eq!(
            mapper
                .resolve_session_scope("child_s1")
                .tool_call_id
                .as_deref(),
            Some("tc_sub_1")
        );

        // Child sessionId events route with scope_tool_call_id = Some("tc_sub_1")
        let child_msg = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_s1",
            "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "child-secret" } }
        }));
        assert_eq!(child_msg.len(), 1);
        assert_eq!(child_msg[0].0.tool_call_id.as_deref(), Some("tc_sub_1"));
        assert_eq!(child_msg[0].0.session_id.as_deref(), Some("child_s1"));

        let child_usage = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_s1",
            "update": { "sessionUpdate": "usage_update", "inputTokens": 9999 }
        }));
        assert_eq!(child_usage.len(), 1);
        assert_eq!(child_usage[0].0.tool_call_id.as_deref(), Some("tc_sub_1"));

        // Explicit _meta.parentToolUseId on same session also routes scoped
        let child_tool = mapper.map_session_update_scoped(&json!({
            "sessionId": "parent_s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_nested_read",
                "kind": "read",
                "title": "Read Cargo.toml",
                "_meta": { "parentToolUseId": "tc_sub_1" }
            }
        }));
        assert_eq!(child_tool.len(), 1);
        assert_eq!(child_tool[0].0.tool_call_id.as_deref(), Some("tc_sub_1"));

        // Unrelated sessionId with no binding is still dropped
        let stranger = mapper.map_session_update_scoped(&json!({
            "sessionId": "other_session",
            "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "drop-me" } }
        }));
        assert!(stranger.is_empty());

        // Parent final_text and usage remain clean
        assert_eq!(mapper.take_final_text(), "parent-reply");
        assert!(mapper.latest_usage().is_none());
    }

    #[test]
    fn acp_subagents_spec_patch_nesting_messages_and_session_refs() {
        let mut mapper = AcpEventMapper::new(None);
        mapper.bind_root_session(
            "root_s1".into(),
            Some("/repo".into()),
            vec!["/shared".into()],
        );

        // 1) Replay-time subagent_update (before capturing_turn) still registers the child!
        let announced = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "subagent_update",
                "sessionId": "child_1",
                "title": "Explorer",
                "description": "Searches files",
                "capabilities": { "cancel": {} },
                "state": { "state": "running" }
            }
        }));
        assert_eq!(announced.len(), 1);
        assert!(announced[0].0.is_root());
        match &announced[0].1 {
            AgentTurnStreamEvent::SubagentUpdated {
                session_id,
                parent_session_id,
                title,
                description,
                can_cancel,
                state,
                cwd,
                additional_directories,
                ..
            } => {
                assert_eq!(session_id, "child_1");
                assert_eq!(parent_session_id, "root_s1");
                assert_eq!(title.as_deref(), Some("Explorer"));
                assert_eq!(description.as_deref(), Some("Searches files"));
                assert!(*can_cancel);
                assert_eq!(state.as_deref(), Some("running"));
                // Unset cwd / additionalDirectories inherit from root
                assert_eq!(cwd.as_deref(), Some("/repo"));
                assert_eq!(
                    additional_directories.as_deref(),
                    Some(&["/shared".to_string()][..])
                );
            }
            other => panic!("expected SubagentUpdated, got {other:?}"),
        }

        // 2) Patch semantics: omitted keeps previous, null clears, [] overrides without inheriting
        let patched = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "subagent_update",
                "sessionId": "child_1",
                "description": null,
                "capabilities": null,
                "state": null,
                "cwd": "/repo/wt1",
                "additionalDirectories": []
            }
        }));
        match &patched[0].1 {
            AgentTurnStreamEvent::SubagentUpdated {
                title,
                description,
                can_cancel,
                state,
                cwd,
                additional_directories,
                ..
            } => {
                assert_eq!(title.as_deref(), Some("Explorer")); // omitted -> preserved
                assert!(description.is_none()); // null -> cleared
                assert!(!*can_cancel); // null -> disabled
                assert!(state.is_none()); // null -> unconfirmed (not idle!)
                assert_eq!(cwd.as_deref(), Some("/repo/wt1"));
                assert_eq!(additional_directories.as_deref(), Some(&[][..]));
            }
            other => panic!("expected SubagentUpdated, got {other:?}"),
        }

        // 3) Nested grandchild inherits child_1's cwd and additionalDirectories independently
        let grand = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_1",
            "update": {
                "sessionUpdate": "subagent_update",
                "sessionId": "grand_1",
                "title": "Verifier"
            }
        }));
        assert_eq!(grand[0].0.session_id.as_deref(), Some("child_1"));
        match &grand[0].1 {
            AgentTurnStreamEvent::SubagentUpdated {
                session_id,
                parent_session_id,
                cwd,
                additional_directories,
                ..
            } => {
                assert_eq!(session_id, "grand_1");
                assert_eq!(parent_session_id, "child_1");
                assert_eq!(cwd.as_deref(), Some("/repo/wt1"));
                assert_eq!(additional_directories.as_deref(), Some(&[][..]));
            }
            other => panic!("expected SubagentUpdated, got {other:?}"),
        }

        mapper.start_turn_capture();

        // 4) ToolCallContent(type = "session") links display ref without creating ownership
        let tc = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_spawn",
                "title": "Run explorer",
                "content": [
                    { "type": "session", "sessionId": "child_1" },
                    { "type": "session", "sessionId": "unannounced_session" }
                ]
            }
        }));
        match &tc[0].1 {
            AgentTurnStreamEvent::ToolCall { session_refs, .. } => {
                assert_eq!(
                    session_refs,
                    &vec!["child_1".to_string(), "unannounced_session".to_string()]
                );
            }
            other => panic!("expected ToolCall, got {other:?}"),
        }
        // Unannounced session was NOT granted ownership by ToolCallContent(type="session")!
        assert!(mapper
            .map_session_update_scoped(&json!({
                "sessionId": "unannounced_session",
                "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "nope" } }
            }))
            .is_empty());

        // 5) Child messages & session_message_chunk / session_message route with both session & linked tc
        let chunk = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_1",
            "update": {
                "sessionUpdate": "session_message_chunk",
                "messageId": "m_in_1",
                "content": { "type": "text", "text": "Inspect Cargo.toml" }
            }
        }));
        assert_eq!(chunk[0].0.session_id.as_deref(), Some("child_1"));
        assert_eq!(chunk[0].0.tool_call_id.as_deref(), Some("tc_spawn"));
        assert!(matches!(
            &chunk[0].1,
            AgentTurnStreamEvent::SessionMessageChunk { message_id, text }
                if message_id == "m_in_1" && text == "Inspect Cargo.toml"
        ));

        let upsert = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_1",
            "update": {
                "sessionUpdate": "session_message",
                "messageId": "m_in_1",
                "senderSessionId": "root_s1",
                "recipientSessionId": "child_1",
                "senderMessageId": "m_out_1"
            }
        }));
        assert!(matches!(
            &upsert[0].1,
            AgentTurnStreamEvent::SessionMessage {
                message_id,
                sender_session_id,
                recipient_session_id,
                sender_message_id,
                text,
                ..
            } if message_id == "m_in_1"
                && sender_session_id.as_deref() == Some("root_s1")
                && recipient_session_id.as_deref() == Some("child_1")
                && sender_message_id.as_deref() == Some("m_out_1")
                && text.is_none()
        ));

        // 6) v2 state_update with background subagent + unknown state + error details
        let bg = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "state_update",
                "state": "idle",
                "stopReason": "error",
                "error": { "code": -32000, "message": "upstream timeout" },
                "background": [
                    { "type": "subagent", "sessionId": "child_1" },
                    { "type": "terminal", "terminalId": "t1" }
                ]
            }
        }));
        assert!(bg.iter().any(|(_, ev)| matches!(
            ev,
            AgentTurnStreamEvent::StateUpdated {
                state,
                stop_reason,
                background: Some(items),
                error_message: Some(err)
            } if state == "idle"
                && stop_reason.as_deref() == Some("error")
                && err == "upstream timeout"
                && items.len() == 2
                && items[0] == AgentBackgroundWork::Subagent { session_id: "child_1".into() }
        )));

        // Child state_update mirrors into SubagentRegistry without affecting root
        let child_unknown = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_1",
            "update": { "sessionUpdate": "state_update", "state": "unknown" }
        }));
        assert_eq!(child_unknown[0].0.session_id.as_deref(), Some("child_1"));
        assert!(matches!(
            &child_unknown[0].1,
            AgentTurnStreamEvent::StateUpdated { state, .. } if state == "unknown"
        ));
    }

    #[test]
    fn subagent_normalization_error_meta_user_messages_grandchild_links_and_idle_handoff() {
        let mut mapper = AcpEventMapper::new(None);
        mapper.bind_root_session("root_s1".into(), Some("/repo".into()), vec![]);
        mapper.start_turn_capture();

        // 1) Legacy v1 parent-sessionId + _meta.{parentToolCallId, subagent.sessionId} populates
        //    scope_session_id AND synthesizes a single non-cancelable SubagentUpdated.
        let v1_first = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "hello from v1 child" },
                "_meta": {
                    "parentToolCallId": "tc_v1",
                    "subagent": { "sessionId": "v1_child_sid" }
                }
            }
        }));
        assert_eq!(v1_first.len(), 2);
        assert!(v1_first[0].0.is_root());
        assert!(matches!(
            &v1_first[0].1,
            AgentTurnStreamEvent::SubagentUpdated {
                session_id,
                parent_session_id,
                can_cancel: false,
                ..
            } if session_id == "v1_child_sid" && parent_session_id == "root_s1"
        ));
        assert_eq!(v1_first[1].0.session_id.as_deref(), Some("v1_child_sid"));
        assert_eq!(v1_first[1].0.tool_call_id.as_deref(), Some("tc_v1"));
        assert!(matches!(
            &v1_first[1].1,
            AgentTurnStreamEvent::TextDelta { text } if text == "hello from v1 child"
        ));

        // Second event for the same v1 child does NOT emit a duplicate synthetic SubagentUpdated.
        let v1_second = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": " more" },
                "_meta": {
                    "parentToolCallId": "tc_v1",
                    "subagent": { "sessionId": "v1_child_sid" }
                }
            }
        }));
        assert_eq!(v1_second.len(), 1);
        assert_eq!(v1_second[0].0.session_id.as_deref(), Some("v1_child_sid"));

        // 2) subagent_update preserves state.error.message and patches _meta top-level keys.
        let err_sub = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "subagent_update",
                "sessionId": "child_err",
                "title": "Builder",
                "state": {
                    "state": "idle",
                    "stopReason": "error",
                    "error": { "code": -32000, "message": "build failed" }
                },
                "_meta": { "role": "builder", "temp": "drop-me" }
            }
        }));
        assert!(matches!(
            &err_sub[0].1,
            AgentTurnStreamEvent::SubagentUpdated {
                error_message: Some(err),
                meta: Some(m),
                ..
            } if err == "build failed"
                && m.get("role").and_then(Value::as_str) == Some("builder")
                && m.get("temp").and_then(Value::as_str) == Some("drop-me")
        ));
        let patched_meta = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "subagent_update",
                "sessionId": "child_err",
                "_meta": { "temp": null, "stage": 2 }
            }
        }));
        assert!(matches!(
            &patched_meta[0].1,
            AgentTurnStreamEvent::SubagentUpdated { meta: Some(m), .. }
                if m.get("role").and_then(Value::as_str) == Some("builder")
                    && !m.contains_key("temp")
                    && m.get("stage").and_then(Value::as_i64) == Some(2)
        ));

        // 3) Nested grandchild ToolCallContent(type="session") links grandchild to child tool_call.
        let _ = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_err",
            "update": { "sessionUpdate": "subagent_update", "sessionId": "grand_2", "title": "Leaf" }
        }));
        let _ = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_err",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_child_spawn",
                "title": "Spawn leaf",
                "content": [{ "type": "session", "sessionId": "grand_2" }]
            }
        }));
        let grand_ev = mapper.map_session_update_scoped(&json!({
            "sessionId": "grand_2",
            "update": {
                "sessionUpdate": "user_message",
                "messageId": "u_grand_1",
                "content": [
                    { "type": "text", "text": "Inspect " },
                    { "type": "resource_link", "name": "Cargo.toml", "uri": "file:///repo/Cargo.toml" }
                ]
            }
        }));
        assert_eq!(grand_ev.len(), 1);
        assert_eq!(grand_ev[0].0.session_id.as_deref(), Some("grand_2"));
        assert_eq!(
            grand_ev[0].0.tool_call_id.as_deref(),
            Some("tc_child_spawn")
        );
        assert!(matches!(
            &grand_ev[0].1,
            AgentTurnStreamEvent::UserMessage { message_id, text }
                if message_id == "u_grand_1" && text == "Inspect [resource: Cargo.toml]"
        ));

        // 4) user_message_chunk and non-text session_message_chunk blocks are preserved.
        let um_chunk = mapper.map_session_update_scoped(&json!({
            "sessionId": "grand_2",
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u_grand_2",
                "content": { "type": "image", "mimeType": "image/png" }
            }
        }));
        assert!(matches!(
            &um_chunk[0].1,
            AgentTurnStreamEvent::UserMessageChunk { message_id, text }
                if message_id == "u_grand_2" && text == "[image: image/png]"
        ));

        // 5) into_idle_mapper preserves parent tool call title & legacy child scopes across idle handoff.
        let _ = mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_bg_parent",
                "title": "Run background explorer",
                "status": "in_progress"
            }
        }));
        let mut idle_mapper = mapper.into_idle_mapper();
        let completed_tc = idle_mapper.map_session_update_scoped(&json!({
            "sessionId": "root_s1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_bg_parent",
                "status": "completed"
            }
        }));
        assert!(matches!(
            &completed_tc[0].1,
            AgentTurnStreamEvent::ToolCall { title, status, .. }
                if title == "Run background explorer" && status == "completed"
        ));
        assert_eq!(
            idle_mapper
                .resolve_session_scope("v1_child_sid")
                .tool_call_id
                .as_deref(),
            Some("tc_v1")
        );
    }
}
