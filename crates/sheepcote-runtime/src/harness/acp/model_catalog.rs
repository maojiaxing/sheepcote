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

use crate::security::{resolve_user_home_dir, WorkerLocalSandbox};
use sheepcote_proto::methods::{AgentAvailableCommand, AgentModelOption};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, Read};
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
    refresh: bool,
) -> Option<Vec<AgentAvailableCommand>> {
    let preset = preset?;
    if preset != "pi" {
        return None;
    }
    let bin = crate::harness::acp::presets::resolve_binary_in_path_with_extras(
        preset, env_path, extra_dirs,
    )?;
    let key = format!("pi|{}", bin.to_string_lossy());

    if !refresh {
        if let Some((at, value)) = command_cache().lock().unwrap().get(&key) {
            if at.elapsed() < CATALOG_CACHE_TTL {
                return value.clone();
            }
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
    let mut seen = HashSet::new();
    for c in commands {
        let Some(name) = c
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let kind = c
            .get("kind")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if !seen.insert(command_key(name, kind)) {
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
            kind: kind.map(str::to_owned),
            source: Some("agent".to_string()),
            path: None,
        });
    }
    out
}

const MAX_COMMAND_FILE_BYTES: u64 = 256 * 1024;
const MAX_COMMAND_SCAN_DEPTH: usize = 4;
const MAX_COMMAND_SCAN_ENTRIES: usize = 4096;
const MAX_COMMAND_SCAN_BYTES: u64 = 8 * 1024 * 1024;

pub(crate) fn command_key(name: &str, kind: Option<&str>) -> (String, String) {
    (
        name.trim().trim_start_matches('/').to_ascii_lowercase(),
        kind.unwrap_or_default().trim().to_ascii_lowercase(),
    )
}

#[derive(Default)]
struct CommandHeader {
    has_frontmatter: bool,
    name: Option<String>,
    description: Option<String>,
    input_hint: Option<String>,
}

fn read_header(reader: &mut impl BufRead) -> Option<CommandHeader> {
    let start = reader.fill_buf().ok()?;
    if start.starts_with(b"---\n") {
        reader.consume(4);
    } else if start.starts_with(b"---\r\n") {
        reader.consume(5);
    } else {
        return Some(CommandHeader::default());
    }
    let mut header = CommandHeader {
        has_frontmatter: true,
        ..Default::default()
    };
    let mut line = String::new();
    let mut yaml = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        if line.trim_end() == "---" {
            break;
        }
        yaml.push_str(&line);
    }
    if yaml.trim().is_empty() {
        return Some(header);
    }
    // Only top-level fields apply. Malformed headers must not make a hidden skill visible.
    let fields: yaml_serde::Mapping = yaml_serde::from_str(&yaml).ok()?;
    for (key, value) in fields {
        let Some(key) = key.as_str() else { continue };
        let text = value.as_str().map(str::trim).filter(|s| !s.is_empty());
        match key.to_ascii_lowercase().replace(['-', '_'], "").as_str() {
            "name" => header.name = text.map(str::to_owned),
            "description" => header.description = text.map(str::to_owned),
            "argumenthint" | "inputhint" => {
                header.input_hint = text.map(str::to_owned).or_else(|| {
                    let args = value.as_sequence()?;
                    let args: Option<Vec<_>> = args.iter().map(yaml_serde::Value::as_str).collect();
                    Some(format!("[{}]", args?.join(", ")))
                });
            }
            "userinvocable"
                if value.as_bool() == Some(false)
                    || value.as_u64() == Some(0)
                    || text.is_some_and(|s| s.eq_ignore_ascii_case("false") || s == "0") =>
            {
                return None;
            }
            _ => {}
        }
    }
    Some(header)
}

fn first_body_line(reader: impl BufRead) -> String {
    for line in reader.lines().map_while(Result::ok) {
        let trimmed = line.trim().trim_start_matches('#').trim();
        if !trimmed.is_empty() {
            let mut chars = trimmed.chars();
            let mut description: String = chars.by_ref().take(120).collect();
            if chars.next().is_some() {
                description.push('…');
            }
            return description;
        }
    }
    String::new()
}

fn scan_limit() -> RpcError {
    RpcError::from_kind(ErrorKind::QuotaExceeded, "command scan budget exceeded")
}

struct CommandScan<'a> {
    sandbox: &'a WorkerLocalSandbox,
    query: Option<(String, String)>,
    entries_left: usize,
    bytes_left: u64,
    seen: HashSet<(String, String)>,
    items: Vec<AgentAvailableCommand>,
    body: Option<String>,
}

impl<'a> CommandScan<'a> {
    fn new(sandbox: &'a WorkerLocalSandbox, query: Option<(String, String)>) -> Self {
        Self {
            sandbox,
            query,
            entries_left: MAX_COMMAND_SCAN_ENTRIES,
            bytes_left: MAX_COMMAND_SCAN_BYTES,
            seen: HashSet::new(),
            items: Vec::new(),
            body: None,
        }
    }

    fn scan(&mut self, home: Option<&Path>, cwd: Option<&Path>) -> Result<(), RpcError> {
        // Highest priority first, so reads can stop at the first match, including name-only reads.
        for (base, source) in [(cwd, "workspace"), (home, "user")] {
            let Some(base) = base else { continue };
            for (dir, kind) in [
                (".claude/commands", "command"),
                (".agents/commands", "command"),
                (".claude/skills", "skill"),
                (".agents/skills", "skill"),
                (".config/ewe/skills", "skill"),
            ] {
                if source != "user" && dir == ".config/ewe/skills" {
                    continue;
                }
                if self
                    .query
                    .as_ref()
                    .is_some_and(|(_, k)| !k.is_empty() && k != kind)
                {
                    continue;
                }
                let root = base.join(dir);
                self.scan_dir(&root, &root, kind, source, 0)?;
                if self.body.is_some() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    fn scan_dir(
        &mut self,
        root: &Path,
        dir: &Path,
        kind: &str,
        source: &str,
        depth: usize,
    ) -> Result<(), RpcError> {
        let Some(resolved) = dir
            .to_str()
            .and_then(|s| self.sandbox.validate_path(s, false).ok())
        else {
            return Ok(());
        };
        if !std::fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir()) {
            return Ok(());
        }
        let Ok(rd) = std::fs::read_dir(resolved) else {
            return Ok(());
        };
        let mut entries = Vec::new();
        for entry in rd {
            self.entries_left = self.entries_left.checked_sub(1).ok_or_else(scan_limit)?;
            if let Ok(entry) = entry {
                entries.push(dir.join(entry.file_name()));
            }
        }
        entries.sort();
        for path in entries {
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if kind == "skill" && meta.is_dir() {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                self.scan_file(&path.join("SKILL.md"), &name, kind, source)?;
            } else if kind == "command" && meta.is_dir() && depth < MAX_COMMAND_SCAN_DEPTH {
                self.scan_dir(root, &path, kind, source, depth + 1)?;
            } else if kind == "command"
                && meta.is_file()
                && path
                    .extension()
                    .is_some_and(|e| e.eq_ignore_ascii_case("md"))
            {
                let rel = path.strip_prefix(root).unwrap_or(&path).with_extension("");
                let name = rel
                    .to_string_lossy()
                    .replace(std::path::MAIN_SEPARATOR, ":");
                self.scan_file(&path, &name, kind, source)?;
            }
            if self.body.is_some() {
                break;
            }
        }
        Ok(())
    }

    fn scan_file(
        &mut self,
        path: &Path,
        fallback: &str,
        kind: &str,
        source: &str,
    ) -> Result<(), RpcError> {
        let Some(file) = open_markdown(self.sandbox, path) else {
            return Ok(());
        };
        // Count bytes actually fetched, including buffered lookahead. One extra byte detects overflow.
        let limit = self.bytes_left.min(MAX_COMMAND_FILE_BYTES) + 1;
        let mut reader = std::io::BufReader::with_capacity(1024, file.take(limit));
        let result = self.parse_file(&mut reader, fallback, kind, source);
        let read = limit - reader.get_ref().limit();
        self.bytes_left = self.bytes_left.checked_sub(read).ok_or_else(scan_limit)?;
        if let Some((mut item, body)) = result.filter(|_| read <= MAX_COMMAND_FILE_BYTES) {
            item.path = Some(path.display().to_string());
            self.items.push(item);
            self.body = body;
        }
        Ok(())
    }

    fn parse_file(
        &mut self,
        reader: &mut impl BufRead,
        fallback: &str,
        kind: &str,
        source: &str,
    ) -> Option<(AgentAvailableCommand, Option<String>)> {
        let header = read_header(reader)?;
        let name = header
            .name
            .as_deref()
            .unwrap_or(fallback)
            .trim()
            .trim_start_matches('/');
        if name.is_empty() {
            return None;
        }
        let body = if let Some((needle, _)) = &self.query {
            if !name.eq_ignore_ascii_case(needle) {
                return None;
            }
            let mut content = String::new();
            reader.read_to_string(&mut content).ok()?;
            if header.has_frontmatter {
                content = content.trim().to_owned();
            }
            Some(content.replace("\r\n", "\n"))
        } else {
            if !self.seen.insert(command_key(name, Some(kind))) {
                return None;
            }
            None
        };
        let description = header.description.unwrap_or_else(|| match &body {
            Some(content) => first_body_line(content.as_bytes()),
            None => first_body_line(reader),
        });
        Some((
            AgentAvailableCommand {
                name: name.to_owned(),
                description,
                input_hint: header.input_hint,
                kind: Some(kind.to_owned()),
                source: Some(source.to_owned()),
                path: None,
            },
            body,
        ))
    }
}

fn open_markdown(sandbox: &WorkerLocalSandbox, path: &Path) -> Option<std::fs::File> {
    let resolved = sandbox.validate_path(path.to_str()?, false).ok()?;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.is_file() || meta.len() > MAX_COMMAND_FILE_BYTES {
        return None;
    }
    std::fs::File::open(resolved).ok()
}

pub fn discover_filesystem_commands(
    sandbox: &WorkerLocalSandbox,
    cwd: Option<&Path>,
) -> Result<Vec<AgentAvailableCommand>, RpcError> {
    let mut scan = CommandScan::new(sandbox, None);
    scan.scan(resolve_user_home_dir().as_deref(), cwd)?;
    Ok(scan.items)
}

pub fn read_filesystem_command(
    sandbox: &WorkerLocalSandbox,
    cwd: Option<&Path>,
    name: &str,
    kind: Option<&str>,
) -> Result<Option<(AgentAvailableCommand, String)>, RpcError> {
    let mut scan = CommandScan::new(sandbox, Some(command_key(name, kind)));
    scan.scan(resolve_user_home_dir().as_deref(), cwd)?;
    Ok(scan.items.pop().zip(scan.body))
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

    #[test]
    fn command_yaml_is_top_level_and_handles_comments_and_multiline_values() {
        let yaml = "---\r\nname: review\r\ndescription: >\r\n  Review code\r\n  before merging.\r\nmetadata:\r\n  name: wrong\r\n  user-invocable: false\r\nargument-hint: '[path] # note'\r\n---\r\nBody";
        let mut input = yaml.as_bytes();
        let meta = read_header(&mut input).unwrap();
        assert_eq!(meta.name.as_deref(), Some("review"));
        assert_eq!(
            meta.description.as_deref(),
            Some("Review code before merging.")
        );
        assert_eq!(meta.input_hint.as_deref(), Some("[path] # note"));
        assert_eq!(input, b"Body");
        for field in [
            "user-invocable: false # internal",
            "user_invocable: 'false'",
            "userInvocable: 0",
            "name: [invalid",
        ] {
            let text = format!("---\n{field}\n---\nBody");
            assert!(read_header(&mut text.as_bytes()).is_none(), "{field}");
        }
    }

    #[test]
    fn same_name_commands_and_skills_keep_separate_bodies_and_workspace_priority() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let cwd = dir.path().join("work");
        for (base, text) in [(&home, "User"), (&cwd, "Workspace")] {
            std::fs::create_dir_all(base.join(".claude/commands")).unwrap();
            std::fs::write(base.join(".claude/commands/review.md"), text).unwrap();
        }
        std::fs::create_dir_all(cwd.join(".agents/skills/other")).unwrap();
        std::fs::write(
            cwd.join(".agents/skills/other/SKILL.md"),
            "---\nname: /Review\n---\nSkill\n",
        )
        .unwrap();
        let sandbox = WorkerLocalSandbox::new(vec![dir.path().to_owned()], vec![], vec![]);
        let mut scan = CommandScan::new(&sandbox, None);
        scan.scan(Some(&home), Some(&cwd)).unwrap();
        assert_eq!(scan.items.len(), 2);
        assert!(scan
            .items
            .iter()
            .all(|c| c.source.as_deref() == Some("workspace")));
        for (kind, expected) in [("SKILL", "Skill"), ("command", "Workspace")] {
            let (_, body) = read_filesystem_command(&sandbox, Some(&cwd), "/REVIEW", Some(kind))
                .unwrap()
                .unwrap();
            assert_eq!(body, expected);
        }
    }

    #[test]
    fn scan_bounds_entries_and_bytes_without_loading_unrequested_bodies() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let commands = root.join(".agents/commands");
        std::fs::create_dir_all(&commands).unwrap();
        let large = format!("---\ndescription: Short\n---\n{}", "x".repeat(128 * 1024));
        std::fs::write(commands.join("a.md"), large).unwrap();
        std::fs::write(commands.join("b.md"), "Expected").unwrap();
        let sb = WorkerLocalSandbox::new(vec![root.to_owned()], vec![], vec![]);
        for (name, entries, bytes, ok) in [
            (None, 2, 1032, true),
            (Some("b"), 2, 1032, true),
            (None, 1, 1032, false),
            (None, 2, 1031, false),
            (Some("a"), 2, 1032, false),
        ] {
            let mut scan = CommandScan::new(&sb, name.map(|n| command_key(n, None)));
            scan.entries_left = entries;
            scan.bytes_left = bytes;
            let result = scan.scan(None, Some(root));
            if !ok {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::QuotaExceeded);
            } else {
                result.unwrap();
                assert_eq!(scan.body.as_deref(), name.map(|_| "Expected"));
                assert_eq!(scan.bytes_left, 0);
            }
        }
    }

    #[test]
    fn command_discovery_checks_user_and_workspace_roots() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let workspace = dir.path().join("workspace");
        let user_commands = home.join(".claude/commands");
        std::fs::create_dir_all(&user_commands).unwrap();
        std::fs::write(user_commands.join("personal.md"), "Personal").unwrap();
        std::fs::create_dir_all(home.join(".config/ewe/skills/private")).unwrap();
        std::fs::write(home.join(".config/ewe/skills/private/SKILL.md"), "Private").unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(home.join(".claude"), workspace.join(".claude")).unwrap();

        let scan = |roots| {
            let sandbox = WorkerLocalSandbox::new(roots, vec![], vec![]);
            let mut scan = CommandScan::new(&sandbox, None);
            scan.scan(Some(&home), Some(&workspace)).unwrap();
            scan.items
        };
        assert!(scan(vec![]).is_empty());
        assert!(scan(vec![workspace.clone()]).is_empty());
        let sandbox = WorkerLocalSandbox::new(vec![user_commands], vec![], vec![]);
        let mut scan = CommandScan::new(&sandbox, None);
        scan.scan(Some(&home), None).unwrap();
        assert_eq!(scan.items.len(), 1);
        assert_eq!(scan.items[0].name, "personal");
        assert_eq!(scan.items[0].source.as_deref(), Some("user"));
    }

    #[test]
    fn discovers_and_reads_workspace_skills_and_nested_commands() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join(".agents/skills/ui-spec")).unwrap();
        std::fs::write(
            root.join(".agents/skills/ui-spec/SKILL.md"),
            "---\nname: ui-spec\ndescription: Single-tree UI spec\nargument-hint: \"[component]\"\n---\nFollow UI spec.\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join(".claude/skills/hidden")).unwrap();
        std::fs::write(
            root.join(".claude/skills/hidden/SKILL.md"),
            "---\nname: hidden\nuser-invocable: false\n---\nHidden body\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join(".claude/commands/git")).unwrap();
        std::fs::write(
            root.join(".claude/commands/git/review.md"),
            "---\ndescription: Review diff\nargument-hint: \"[base-branch]\"\n---\nReview changes against $ARGUMENTS\n",
        )
        .unwrap();

        let denied = WorkerLocalSandbox::new(vec![], vec![], vec![]);
        assert!(discover_filesystem_commands(&denied, Some(root))
            .unwrap()
            .is_empty());
        assert!(
            read_filesystem_command(&denied, Some(root), "git:review", None)
                .unwrap()
                .is_none()
        );

        let sandbox = WorkerLocalSandbox::new(vec![root.to_owned()], vec![], vec![]);
        let cmds = discover_filesystem_commands(&sandbox, Some(root)).unwrap();
        let ui = cmds
            .iter()
            .find(|c| c.name == "ui-spec")
            .expect("ui-spec skill");
        assert_eq!(ui.kind.as_deref(), Some("skill"));
        assert_eq!(ui.source.as_deref(), Some("workspace"));
        assert_eq!(ui.input_hint.as_deref(), Some("[component]"));
        assert!(cmds.iter().all(|c| c.name != "hidden"));

        let rev = cmds
            .iter()
            .find(|c| c.name == "git:review")
            .expect("nested command");
        assert_eq!(rev.kind.as_deref(), Some("command"));
        assert_eq!(rev.description, "Review diff");
        assert_eq!(rev.input_hint.as_deref(), Some("[base-branch]"));

        let (meta, body) =
            read_filesystem_command(&sandbox, Some(root), "git:review", Some("command"))
                .unwrap()
                .expect("read command body");
        assert_eq!(meta.name, "git:review");
        assert_eq!(body, "Review changes against $ARGUMENTS");
    }
}
