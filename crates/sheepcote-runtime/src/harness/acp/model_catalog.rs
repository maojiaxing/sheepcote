//! Side-effect-free model catalog probes.
//!
//! ACP only exposes model lists in `session/new|load|resume` responses, which forces a client to
//! create a session before it can render a model picker. Several agent CLIs can answer the same
//! question without creating anything, so each preset declares a [`ModelCatalogProbe`] here and
//! `probe()` fills `AgentProfileInfo.available_models` from it.
//!
//! Invariants: a probe never creates a session, never writes a session file, and is bounded by a
//! timeout. Results are cached process-wide (keyed by preset + binary) so `agent.profile_list`
//! pays the cost once per binary, not once per profile.

use sheepcote_proto::methods::{AgentAvailableCommand, AgentModelOption};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// How to ask a backend for its model catalog without creating a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelCatalogProbe {
    /// `pi --mode rpc`: one `get_available_models` command over JSONL stdin/stdout.
    PiRpc,
    /// `claude -p --no-session-persistence "/model"`: parse the alias list from the reply.
    ClaudeSlashModel,
}

impl ModelCatalogProbe {
    /// Resolves the model-catalog probe for a preset, or `None` when the backend has no
    /// session-free way to list models (generic ACP agents, unknown presets).
    ///
    /// The probed CLI is the preset's own CLI (`pi`, `claude`) — NOT the ACP adapter binary: model
    /// enumeration is a property of the underlying CLI, while the ACP wrapper only speaks
    /// `session/*` and cannot answer before a session exists. The CLI is expected on `PATH`; when
    /// it is absent the catalog simply stays unknown instead of failing the profile probe.
    pub fn for_preset(preset: &str) -> Option<Self> {
        match preset {
            "pi" => Some(ModelCatalogProbe::PiRpc),
            "claude" => Some(ModelCatalogProbe::ClaudeSlashModel),
            _ => None,
        }
    }
}

/// Long TTL: model catalogs change when the user edits provider config, not per session.
const CATALOG_CACHE_TTL: Duration = Duration::from_secs(900);

/// Per-probe timeout. Measured cold starts are well under a second; leave headroom for node.
const PI_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const CLAUDE_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// Declares whether a preset has a side-effect-free model catalog probe.
pub fn model_catalog_probe(preset: Option<&str>) -> Option<ModelCatalogProbe> {
    ModelCatalogProbe::for_preset(preset?)
}

type CacheEntry = (Instant, Option<Vec<AgentModelOption>>);

fn cache() -> &'static Mutex<HashMap<String, CacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<String, CacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Returns the cached catalog for `(probe kind, bin)`, probing on miss/expiry.
///
/// Never returns an error: a backend that cannot answer yields `None`, which the protocol
/// represents as "unknown" so clients fall back to the `session_bound` metadata.
pub async fn cached_catalog_for_binary(
    kind: ModelCatalogProbe,
    bin: &Path,
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentModelOption>> {
    let key = format!("{kind:?}|{}", bin.to_string_lossy());

    if let Some((at, value)) = cache().lock().unwrap().get(&key) {
        if at.elapsed() < CATALOG_CACHE_TTL {
            return value.clone();
        }
    }

    let probed = run_probe(kind, bin, env).await;
    cache()
        .lock()
        .unwrap()
        .insert(key, (Instant::now(), probed.clone()));
    probed
}

async fn run_probe(
    kind: ModelCatalogProbe,
    bin: &Path,
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentModelOption>> {
    let models = match kind {
        ModelCatalogProbe::PiRpc => tokio::time::timeout(PI_PROBE_TIMEOUT, probe_pi_rpc(bin, env))
            .await
            .ok()??,
        ModelCatalogProbe::ClaudeSlashModel => {
            tokio::time::timeout(CLAUDE_PROBE_TIMEOUT, probe_claude_slash_model(bin, env))
                .await
                .ok()??
        }
    };
    (!models.is_empty()).then_some(models)
}

fn quiet_command(bin: &Path) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    if std::env::var_os("HOME").filter(|v| !v.is_empty()).is_none() {
        if let Some(home) = crate::security::resolve_user_home_dir() {
            cmd.env("HOME", home);
        }
    }
    #[cfg(windows)]
    {
        // Prevent GUI hosts from flashing a console window for the short-lived probe.
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}

async fn probe_pi_rpc(bin: &Path, env: &BTreeMap<String, String>) -> Option<Vec<AgentModelOption>> {
    let mut cmd = quiet_command(bin);
    // `-ne`/`-nt`: skip extensions and tools so the probe stays fast and quiet.
    cmd.args(["--mode", "rpc", "--no-session", "-ne", "-nt", "--no-themes"])
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());

    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;

    stdin
        .write_all(b"{\"id\":\"probe\",\"type\":\"get_available_models\"}\n")
        .await
        .ok()?;
    stdin.flush().await.ok()?;
    drop(stdin);

    let mut lines = BufReader::new(stdout).lines();
    // Extension banners and status records arrive before the response; scan for ours.
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        if value.get("type").and_then(|v| v.as_str()) != Some("response") {
            continue;
        }
        if value.get("command").and_then(|v| v.as_str()) != Some("get_available_models") {
            continue;
        }
        if value.get("success").and_then(|v| v.as_bool()) != Some(true) {
            return None;
        }
        return Some(parse_pi_models_response(&value));
    }
    None
}

async fn probe_claude_slash_model(
    bin: &Path,
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentModelOption>> {
    let mut cmd = quiet_command(bin);
    // `--no-session-persistence` keeps the probe from writing a session transcript.
    cmd.args(["-p", "--no-session-persistence", "/model"])
        .envs(env);
    let out = cmd.output().await.ok()?;
    Some(parse_claude_model_list(&String::from_utf8_lossy(
        &out.stdout,
    )))
}

/// Maps a `pi get_available_models` response to options.
///
/// `modelId` is `provider/id` — the same form `pi-acp` accepts for
/// `session/set_config_option(model)`, so values round-trip into a real turn.
pub fn parse_pi_models_response(value: &serde_json::Value) -> Vec<AgentModelOption> {
    let Some(models) = value
        .pointer("/data/models")
        .and_then(serde_json::Value::as_array)
    else {
        return Vec::new();
    };
    models
        .iter()
        .filter_map(|m| {
            let provider = m.get("provider").and_then(|v| v.as_str())?.trim();
            let id = m.get("id").and_then(|v| v.as_str())?.trim();
            if provider.is_empty() || id.is_empty() {
                return None;
            }
            let raw_name = m.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
            let name = if raw_name.is_empty() || raw_name == id {
                format!("{provider} {id}")
            } else {
                format!("{provider}/{raw_name}")
            };
            Some(AgentModelOption {
                model_id: format!("{provider}/{id}"),
                name,
                description: None,
            })
        })
        .collect()
}

/// Extracts the alias list from `claude -p "/model"` output.
///
/// The reply reads `Usage: /model <name>. Available: sonnet, opus, ..., or a full model ID.`
/// Unknown model IDs are filtered by rejecting tokens that contain whitespace.
pub fn parse_claude_model_list(stdout: &str) -> Vec<AgentModelOption> {
    let Some(rest) = stdout
        .lines()
        .find_map(|line| line.split_once("Available:").map(|(_, rest)| rest))
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for token in rest.split(',') {
        let token = token.trim().trim_end_matches('.').trim();
        if token.is_empty() || token.contains(char::is_whitespace) {
            continue;
        }
        if out.iter().any(|o: &AgentModelOption| o.model_id == token) {
            continue;
        }
        out.push(AgentModelOption {
            model_id: token.to_string(),
            name: token.to_string(),
            description: None,
        });
    }
    out
}

/// Convenience wrapper: resolves the preset's CLI on `PATH` and probes its catalog.
pub async fn cached_model_catalog(
    preset: Option<&str>,
    env_path: Option<&str>,
    extra_dirs: &[PathBuf],
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentModelOption>> {
    let preset = preset?;
    let kind = ModelCatalogProbe::for_preset(preset)?;
    let bin = crate::harness::acp::presets::resolve_binary_in_path_with_extras(
        preset, env_path, extra_dirs,
    )?;
    cached_catalog_for_binary(kind, &bin, env).await
}

type CommandCacheEntry = (Instant, Option<Vec<AgentAvailableCommand>>);

fn command_cache() -> &'static Mutex<HashMap<String, CommandCacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<String, CommandCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Probes slash commands without creating a session (`None` when the backend has no session-free
/// command probe, e.g. non-`pi` presets). Cached process-wide with `CATALOG_CACHE_TTL`.
pub async fn cached_command_catalog(
    preset: Option<&str>,
    env_path: Option<&str>,
    extra_dirs: &[PathBuf],
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentAvailableCommand>> {
    let preset = preset?;
    if preset != "pi" {
        return None;
    }
    let bin = crate::harness::acp::presets::resolve_binary_in_path_with_extras(
        preset, env_path, extra_dirs,
    )?;
    let key = format!("pi|{}", bin.to_string_lossy());

    if let Some((at, value)) = command_cache().lock().unwrap().get(&key) {
        if at.elapsed() < CATALOG_CACHE_TTL {
            return value.clone();
        }
    }

    let probed = tokio::time::timeout(PI_PROBE_TIMEOUT, probe_pi_commands(&bin, env))
        .await
        .ok()
        .flatten();
    command_cache()
        .lock()
        .unwrap()
        .insert(key, (Instant::now(), probed.clone()));
    probed
}

async fn probe_pi_commands(
    bin: &Path,
    env: &BTreeMap<String, String>,
) -> Option<Vec<AgentAvailableCommand>> {
    let mut cmd = quiet_command(bin);
    // Keep extensions/skills/prompts enabled so `get_commands` returns user-installed slash commands,
    // while `--no-session` guarantees no session file is created.
    cmd.args(["--mode", "rpc", "--no-session", "--no-themes"])
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());

    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;

    stdin
        .write_all(b"{\"id\":\"probe\",\"type\":\"get_commands\"}\n")
        .await
        .ok()?;
    stdin.flush().await.ok()?;
    drop(stdin);

    let mut lines = BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        if value.get("type").and_then(|v| v.as_str()) != Some("response") {
            continue;
        }
        if value.get("command").and_then(|v| v.as_str()) != Some("get_commands") {
            continue;
        }
        if value.get("success").and_then(|v| v.as_bool()) != Some(true) {
            return None;
        }
        return Some(parse_pi_commands_response(&value));
    }
    None
}

/// Maps a `pi get_commands` RPC response to `AgentAvailableCommand` items.
pub fn parse_pi_commands_response(value: &serde_json::Value) -> Vec<AgentAvailableCommand> {
    let Some(commands) = value
        .pointer("/data/commands")
        .and_then(serde_json::Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for c in commands {
        let Some(name) = c
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if out
            .iter()
            .any(|existing: &AgentAvailableCommand| existing.name == name)
        {
            continue;
        }
        let description = c
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let input_hint = c
            .pointer("/input/hint")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        out.push(AgentAvailableCommand {
            name: name.to_string(),
            description,
            input_hint,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pi_response_maps_provider_prefixed_ids() {
        let value = json!({
            "type": "response",
            "command": "get_available_models",
            "success": true,
            "data": { "models": [
                { "id": "pichu", "name": "Pichu", "provider": "pokemon" },
                { "id": "gpt-6", "name": "gpt-6", "provider": "aether" },
                { "id": "", "provider": "broken" },
            ]}
        });
        let got = parse_pi_models_response(&value);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].model_id, "pokemon/pichu");
        assert_eq!(got[0].name, "pokemon/Pichu");
        // Display name equal to the id falls back to `provider id` so it is distinguishable.
        assert_eq!(got[1].name, "aether gpt-6");
    }

    #[test]
    fn pi_response_tolerates_missing_payload() {
        assert!(parse_pi_models_response(&json!({ "type": "response" })).is_empty());
    }

    #[test]
    fn claude_list_drops_trailing_prose() {
        let stdout = "Current model: `x`\n\
             Usage: /model <name>. Available: sonnet, opus, haiku, sonnet[1m], opusplan, default, or a full model ID.\n";
        let ids: Vec<_> = parse_claude_model_list(stdout)
            .into_iter()
            .map(|o| o.model_id)
            .collect();
        assert_eq!(
            ids,
            vec![
                "sonnet",
                "opus",
                "haiku",
                "sonnet[1m]",
                "opusplan",
                "default"
            ]
        );
    }

    #[test]
    fn claude_list_without_marker_is_empty() {
        assert!(parse_claude_model_list("error: unknown option").is_empty());
    }

    #[test]
    fn only_presets_with_a_probe_are_declared() {
        assert_eq!(
            model_catalog_probe(Some("pi")),
            Some(ModelCatalogProbe::PiRpc)
        );
        assert_eq!(
            model_catalog_probe(Some("claude")),
            Some(ModelCatalogProbe::ClaudeSlashModel)
        );
        // Generic ACP agents have no session-free way to list models.
        assert_eq!(model_catalog_probe(Some("gemini")), None);
        assert_eq!(model_catalog_probe(None), None);
    }

    #[test]
    fn pi_commands_response_parses_and_deduplicates() {
        let value = json!({
            "type": "response",
            "command": "get_commands",
            "success": true,
            "data": { "commands": [
                { "name": "ponytail", "description": "Set mode\n", "source": "extension" },
                { "name": "ponytail", "description": "duplicate" },
                { "name": "compact", "description": "Compact", "input": { "hint": "optional" } },
                { "name": "", "description": "ignored" },
            ]}
        });
        let got = parse_pi_commands_response(&value);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].name, "ponytail");
        assert_eq!(got[0].description, "Set mode");
        assert_eq!(got[0].input_hint, None);
        assert_eq!(got[1].name, "compact");
        assert_eq!(got[1].input_hint.as_deref(), Some("optional"));
    }
}
