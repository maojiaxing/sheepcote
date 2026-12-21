//! ACP `initialize`, `session/new|load|resume|fork`, `session/update`, and `session/request_permission`
//! JSON payload parsers and event normalization (`AcpEventMapper`).

use crate::harness::PermissionPrompt;
use serde_json::Value;
use sheepcote_proto::methods::{
    AgentAvailableCommand, AgentConfigOption, AgentConfigOptionValue, AgentHarnessCapabilities,
    AgentModeOption, AgentModeState, AgentModelOption, AgentModelState, AgentPermissionOption,
    AgentPlanEntry, AgentToolCallLocation, AgentTurnStreamEvent, AgentUsageInfo,
};
use std::collections::HashMap;

/// Negotiated ACP agent info & capabilities from `initialize`.
#[derive(Debug, Clone, Default)]
pub struct NegotiatedAgentInfo {
    pub protocol_version: u8,
    pub supports_stdio_mcp: bool,
    pub supports_additional_dirs: bool,
    pub supports_options: bool,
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
pub fn parse_permission_request(request_id: String, params: &Value) -> PermissionPrompt {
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

    if subject["type"] == "command" {
        return PermissionPrompt {
            request_id,
            tool_call_id: subject["toolCallId"].as_str().map(str::to_owned),
            scope_tool_call_id,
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
        tool_call_id,
        scope_tool_call_id,
        title,
        kind,
        locations,
        options,
    }
}

fn non_empty_str<'a>(v: Option<&'a Value>) -> Option<&'a str> {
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

fn extract_child_session_id(update: &Value) -> Option<String> {
    const POINTERS: &[&str] = &[
        "/_meta/childSessionId",
        "/_meta/subagentSessionId",
        "/_meta/agentSessionId",
        "/_meta/sessionId",
        "/_meta/subagent/sessionId",
        "/rawOutput/childSessionId",
        "/rawOutput/agentSessionId",
        "/rawOutput/sessionId",
    ];
    for ptr in POINTERS {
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

#[derive(Debug, Default, Clone)]
struct TrackedToolCall {
    kind: Option<String>,
    title: String,
    status: String,
    locations: Vec<AgentToolCallLocation>,
    input_summary: Option<String>,
    output_summary: Option<String>,
    diff: Option<String>,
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
        .filter_map(|b| b["text"].as_str())
        .collect()
}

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
    latest_available_commands: Option<Vec<AgentAvailableCommand>>,
    tool_calls: HashMap<String, TrackedToolCall>,
    /// Maps embedded child `sessionId` -> parent `tool_call_id` so child session updates are routed
    /// with `scope_tool_call_id` instead of being dropped or polluting parent output.
    child_session_scopes: HashMap<String, String>,
    scoped_messages: HashMap<String, Messages>,
    scoped_thoughts: HashMap<String, Messages>,
    scoped_tool_calls: HashMap<(String, String), TrackedToolCall>,
}

impl AcpEventMapper {
    pub fn new(startup_banner: Option<String>) -> Self {
        Self {
            startup_banner,
            ..Default::default()
        }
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
        self.latest_available_commands.clone()
    }

    /// Resolves a bound embedded child `sessionId` to its parent `tool_call_id`, if known.
    pub fn resolve_session_scope(&self, session_id: &str) -> Option<String> {
        self.child_session_scopes.get(session_id).cloned()
    }

    /// Maps an ACP `session/update` notification `params` into zero or more `AgentTurnStreamEvent`s.
    pub fn map_session_update(&mut self, params: &Value) -> Vec<AgentTurnStreamEvent> {
        self.map_session_update_scoped(params)
            .into_iter()
            .map(|(_, ev)| ev)
            .collect()
    }

    /// Maps an ACP `session/update` notification `params` into `(scope_tool_call_id, event)` pairs.
    pub fn map_session_update_scoped(
        &mut self,
        params: &Value,
    ) -> Vec<(Option<String>, AgentTurnStreamEvent)> {
        let Some(update) = params.get("update").and_then(Value::as_object) else {
            return Vec::new();
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let u = &params["update"];

        let explicit_scope = extract_parent_tool_call_id(params, Some(u));
        let scope = if let Some(parent_sid) = &self.session_id {
            match non_empty_str(params.get("sessionId")) {
                Some(sid) if sid != parent_sid => {
                    if let Some(bound) = self.child_session_scopes.get(sid).cloned() {
                        explicit_scope.or(Some(bound))
                    } else if let Some(exp) = explicit_scope {
                        self.child_session_scopes
                            .insert(sid.to_string(), exp.clone());
                        Some(exp)
                    } else {
                        return vec![];
                    }
                }
                _ => explicit_scope,
            }
        } else {
            explicit_scope
        };

        let string = |key: &str| u[key].as_str().map(str::to_owned);
        let events = match kind {
            "state_update" if self.capturing_turn => {
                let Some(state) = u["state"].as_str() else {
                    return vec![];
                };
                let mut events = Vec::new();
                if state == "idle" {
                    let usage = parse_usage_update(update);
                    if has_any_usage(&usage) {
                        if scope.is_none() {
                            self.merge_usage(&usage);
                        }
                        events.push(AgentTurnStreamEvent::UsageReported { usage });
                    }
                    if let Some(message) = u.pointer("/error/message").and_then(Value::as_str) {
                        events.push(AgentTurnStreamEvent::Warning {
                            message: message.into(),
                        });
                    }
                }
                events.push(AgentTurnStreamEvent::StateUpdated {
                    state: state.into(),
                    stop_reason: string("stopReason"),
                });
                events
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
                if let Some(ref sc) = scope {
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
                    return vec![];
                };
                let (output, patch) = extract_tool_content(std::slice::from_ref(&u["content"]));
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
                if scope.is_none() {
                    if let Some(child_sid) = extract_child_session_id(u) {
                        if Some(child_sid.as_str()) != self.session_id.as_deref() {
                            self.child_session_scopes
                                .insert(child_sid, tool_call_id.clone());
                        }
                    }
                }
                let entry = if let Some(ref sc) = scope {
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
                    let (out_text, diff_text) = extract_tool_content(content);
                    if let Some(o) = out_text {
                        entry.output_summary = Some(o);
                    }
                    if let Some(d) = diff_text {
                        entry.diff = Some(d);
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
            "usage_update" => {
                let usage = parse_usage_update(update);
                if has_any_usage(&usage) {
                    if scope.is_none() {
                        self.merge_usage(&usage);
                    }
                    if self.capturing_turn {
                        vec![AgentTurnStreamEvent::UsageReported { usage }]
                    } else {
                        Vec::new()
                    }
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
                    if scope.is_none() {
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
                if scope.is_none() {
                    self.latest_available_commands = Some(commands.clone());
                }
                vec![AgentTurnStreamEvent::AvailableCommandsUpdated { commands }]
            }
            _ => Vec::new(),
        };

        events.into_iter().map(|ev| (scope.clone(), ev)).collect()
    }

    fn merge_usage(&mut self, incoming: &AgentUsageInfo) {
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
        if let Some(s) = content.get("text").and_then(Value::as_str) {
            return s.to_string();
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

fn extract_tool_content(content: &[Value]) -> (Option<String>, Option<String>) {
    let mut outputs = Vec::new();
    let mut diffs = Vec::new();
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
    (out, diff)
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
                    Some(AgentAvailableCommand {
                        name,
                        description,
                        input_hint,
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
            &json!({"subject":{"type":"tool_call", "toolCall":call},"title":"Edit?"}),
        );
        assert_eq!(prompt.title, "Edit?");
        assert_eq!(prompt.kind.as_deref(), Some("edit"));
        assert_eq!(prompt.locations[0].path, "/repo/file");
        let command = parse_permission_request(
            "p".into(),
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
        assert_eq!(p_ev[0].0, None);

        // Parent launches subagent tool_call exposing child sessionId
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
        assert_eq!(tc_ev.len(), 1);
        assert_eq!(tc_ev[0].0, None);
        assert_eq!(mapper.resolve_session_scope("child_s1").as_deref(), Some("tc_sub_1"));

        // Child sessionId events route with scope_tool_call_id = Some("tc_sub_1")
        let child_msg = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_s1",
            "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "child-secret" } }
        }));
        assert_eq!(child_msg.len(), 1);
        assert_eq!(child_msg[0].0.as_deref(), Some("tc_sub_1"));

        let child_usage = mapper.map_session_update_scoped(&json!({
            "sessionId": "child_s1",
            "update": { "sessionUpdate": "usage_update", "inputTokens": 9999 }
        }));
        assert_eq!(child_usage.len(), 1);
        assert_eq!(child_usage[0].0.as_deref(), Some("tc_sub_1"));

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
        assert_eq!(child_tool[0].0.as_deref(), Some("tc_sub_1"));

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
}
