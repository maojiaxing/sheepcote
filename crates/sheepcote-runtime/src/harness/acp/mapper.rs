//! ACP `initialize`, `session/new|load|resume|fork`, `session/update`, and `session/request_permission`
//! JSON payload parsers and event normalization (`AcpEventMapper`).

use crate::harness::PermissionPrompt;
use serde_json::Value;
use sheepcote_proto::methods::{
    AgentConfigOption, AgentConfigOptionValue, AgentHarnessCapabilities, AgentModeOption,
    AgentModeState, AgentModelOption, AgentModelState, AgentPermissionOption, AgentPlanEntry,
    AgentToolCallLocation, AgentTurnStreamEvent, AgentUsageInfo,
};
use std::collections::HashMap;

/// Negotiated ACP agent info & capabilities from `initialize`.
#[derive(Debug, Clone, Default)]
pub struct NegotiatedAgentInfo {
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
    let version = val
        .pointer("/agentInfo/version")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string);

    let agent_caps = val.get("agentCapabilities");
    let load_session = agent_caps
        .and_then(|c| c.get("loadSession"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let session_caps = agent_caps.and_then(|c| c.get("sessionCapabilities"));
    let supports_resume = session_caps
        .and_then(|sc| sc.get("resume"))
        .is_some_and(cap_enabled);
    let supports_fork = session_caps
        .and_then(|sc| sc.get("fork"))
        .is_some_and(cap_enabled);

    let mcp_caps = agent_caps.and_then(|c| c.get("mcpCapabilities"));
    let supports_http_mcp = mcp_caps
        .and_then(|mc| mc.get("http"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let supports_sse_mcp = mcp_caps
        .and_then(|mc| mc.get("sse"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let prompt_caps = agent_caps.and_then(|c| c.get("promptCapabilities"));
    let supports_image_prompt = prompt_caps
        .and_then(|pc| pc.get("image"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let supports_resource_link = prompt_caps
        .and_then(|pc| pc.get("embeddedContext"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    NegotiatedAgentInfo {
        version,
        capabilities: AgentHarnessCapabilities {
            supports_sessions: true,
            supports_resume,
            supports_load: load_session,
            supports_fork,
            supports_http_mcp,
            supports_interactive_permission: true,
            supports_streaming_delta: true,
            supports_resource_link,
            supports_image_prompt,
        },
        supports_sse_mcp,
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

    let models = val.get("models").and_then(parse_models_state);
    let modes = val.get("modes").and_then(parse_modes_state);
    let config_options = val
        .get("configOptions")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(parse_config_option).collect())
        .unwrap_or_default();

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
    let id = obj.get("id").and_then(Value::as_str)?.to_string();
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(&id)
        .to_string();
    let category = obj
        .get("category")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let current_value = obj
        .get("currentValue")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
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
    let tool_call = params.get("toolCall");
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

    PermissionPrompt {
        request_id,
        tool_call_id,
        title,
        kind,
        locations,
        options,
    }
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

/// Stateful per-turn mapper converting ACP `session/update` notifications into normalized
/// `AgentTurnStreamEvent`s while aggregating full `final_text` and `usage`.
#[derive(Debug, Default)]
pub struct AcpEventMapper {
    /// Set true only right before `session/prompt` is sent (suppresses `session/load` history replay
    /// and pre-prompt startup banners such as `pi-acp` `_meta.piAcp.startupInfo`).
    capturing_turn: bool,
    startup_banner: Option<String>,
    banner_suppressed: bool,
    final_text: String,
    latest_usage: Option<AgentUsageInfo>,
    tool_calls: HashMap<String, TrackedToolCall>,
}

impl AcpEventMapper {
    pub fn new(startup_banner: Option<String>) -> Self {
        Self {
            capturing_turn: false,
            startup_banner,
            banner_suppressed: false,
            final_text: String::new(),
            latest_usage: None,
            tool_calls: HashMap::new(),
        }
    }

    pub fn start_turn_capture(&mut self) {
        self.capturing_turn = true;
    }

    pub fn set_startup_banner(&mut self, banner: Option<String>) {
        self.startup_banner = banner;
    }

    pub fn take_final_text(&self) -> String {
        self.final_text.clone()
    }

    pub fn latest_usage(&self) -> Option<AgentUsageInfo> {
        self.latest_usage.clone()
    }

    /// Maps an ACP `session/update` notification `params` into zero or more `AgentTurnStreamEvent`s.
    pub fn map_session_update(&mut self, params: &Value) -> Vec<AgentTurnStreamEvent> {
        let Some(update) = params.get("update").and_then(Value::as_object) else {
            return Vec::new();
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or_default();

        match kind {
            "agent_message_chunk" => {
                if !self.capturing_turn {
                    return Vec::new();
                }
                let text = extract_chunk_text(update);
                if text.is_empty() {
                    return Vec::new();
                }
                // Suppress residual async startup banner from `pi-acp` (`_meta.piAcp.startupInfo`)
                if !self.banner_suppressed && self.final_text.is_empty() {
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
                self.final_text.push_str(&text);
                vec![AgentTurnStreamEvent::TextDelta { text }]
            }
            "agent_thought_chunk" => {
                if !self.capturing_turn {
                    return Vec::new();
                }
                let text = extract_chunk_text(update);
                if text.is_empty() {
                    return Vec::new();
                }
                vec![AgentTurnStreamEvent::ThoughtDelta { text }]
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
                let entry = self
                    .tool_calls
                    .entry(tool_call_id.clone())
                    .or_insert_with(|| TrackedToolCall {
                        title: tool_call_id.clone(),
                        status: "in_progress".to_string(),
                        ..Default::default()
                    });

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
            "plan" => {
                if !self.capturing_turn {
                    return Vec::new();
                }
                let entries = update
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
            "usage_update" => {
                let usage = parse_usage_update(update);
                if has_any_usage(&usage) {
                    self.merge_usage(&usage);
                    if self.capturing_turn {
                        return vec![AgentTurnStreamEvent::UsageReported { usage }];
                    }
                }
                Vec::new()
            }
            "config_option_update" => {
                let config_options: Vec<AgentConfigOption> = update
                    .get("configOptions")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(parse_config_option).collect())
                    .unwrap_or_default();
                if self.capturing_turn && !config_options.is_empty() {
                    vec![AgentTurnStreamEvent::ConfigUpdated {
                        models: None,
                        modes: None,
                        config_options,
                    }]
                } else {
                    Vec::new()
                }
            }
            "current_mode_update" => {
                if self.capturing_turn {
                    if let Some(mode_id) = update.get("currentModeId").and_then(Value::as_str) {
                        return vec![AgentTurnStreamEvent::ConfigUpdated {
                            models: None,
                            modes: Some(AgentModeState {
                                current_mode_id: mode_id.to_string(),
                                available_modes: Vec::new(),
                            }),
                            config_options: Vec::new(),
                        }];
                    }
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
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
            .or_else(|| usage_obj.get("cache_read_tokens"))
            .and_then(Value::as_u64),
        cache_write_tokens: usage_obj
            .get("cacheWriteTokens")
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
