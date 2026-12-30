//! `launch_key`-indexed ACP process pool with single-writer draining (`retiring`),
//! tainted-never-reused enforcement, idle reaping, and warm-session option snapshot tracking.

use crate::harness::acp::codec::AcpConn;
use crate::harness::acp::mapper::{CommandSnapshot, NegotiatedAgentInfo, SubagentRegistry};
use crate::harness::workspace::{WorkspaceClaim, WorkspaceGate, WriteScope};
use crate::harness::WorkerSessionForkParams;
use sha2::{Digest, Sha256};
use sheepcote_proto::methods::{
    AgentAvailableCommand, AgentConfigOption, AgentModeState, AgentModelState, McpServerSpec,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Computes the narrowed R3 `launch_key` (process-launch & connection invariants ONLY).
///
/// Runtime-switchable options (`model`, `effort`, `mode`, `config_overrides`, `access`)
/// are excluded unless a CLI-arg preset or `access_args` bakes them into `resolved_args`.
pub fn compute_launch_key(
    profile_id: &str,
    program: &str,
    resolved_args: &[String],
    canonical_cwd: &Path,
    effective_env: &BTreeMap<String, String>,
    mcp_servers: &[McpServerSpec],
    binary_fp: &str,
) -> String {
    let mut h = Sha256::new();
    let feed = |h: &mut Sha256, tag: &str, data: &[u8]| {
        h.update(tag.as_bytes());
        h.update([0u8]);
        h.update((data.len() as u64).to_le_bytes());
        h.update(data);
    };

    feed(&mut h, "profile_id", profile_id.as_bytes());
    feed(&mut h, "program", program.as_bytes());
    feed(&mut h, "binary_fp", binary_fp.as_bytes());
    feed(&mut h, "cwd", canonical_cwd.to_string_lossy().as_bytes());
    for arg in resolved_args {
        feed(&mut h, "arg", arg.as_bytes());
    }
    for (k, v) in effective_env {
        feed(&mut h, "env_k", k.as_bytes());
        feed(&mut h, "env_v", v.as_bytes());
    }
    // Sort MCP specs deterministically by name so order does not cause spurious restarts.
    let mut sorted_mcp = mcp_servers.to_vec();
    sorted_mcp.sort_by(|a, b| a.name().cmp(b.name()));
    if let Ok(mcp_json) = serde_json::to_vec(&sorted_mcp) {
        feed(&mut h, "mcp", &mcp_json);
    }
    hex::encode(h.finalize())
}

/// Collects secret strings from MCP headers/env for stderr redaction.
pub fn collect_mcp_secrets(mcp_servers: &[McpServerSpec]) -> Vec<String> {
    let mut secrets = Vec::new();
    for spec in mcp_servers {
        match spec {
            McpServerSpec::Stdio { env, .. } => {
                for v in env.values() {
                    if v.len() >= 6 {
                        secrets.push(v.clone());
                    }
                }
            }
            McpServerSpec::Http { headers, .. } | McpServerSpec::Sse { headers, .. } => {
                for v in headers.values() {
                    if v.len() >= 6 {
                        secrets.push(v.clone());
                    }
                }
            }
        }
    }
    secrets
}

/// Snapshot of runtime options already applied to a warm ACP session (to skip redundant RPCs).
#[derive(Debug, Clone, Default)]
pub struct AppliedSessionOptions {
    pub model: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
    pub config_overrides: BTreeMap<String, String>,
}

/// Warm ACP child process entry bound to a single `(launch_key, session_id)`.
pub struct PooledAcpEntry {
    pub launch_key: String,
    pub session_id: String,
    pub(super) cwd: PathBuf,
    pub conn: Arc<AcpConn>,
    pub agent_info: NegotiatedAgentInfo,
    pub loaded_native_session_id: Option<String>,
    pub models: Option<AgentModelState>,
    pub modes: Option<AgentModeState>,
    pub config_options: Vec<AgentConfigOption>,
    pub(super) commands: CommandSnapshot,
    pub applied_options: AppliedSessionOptions,
    /// Persistent registry of ACP-native child sessions on this warm connection.
    pub subagents: Arc<std::sync::Mutex<SubagentRegistry>>,
    /// True while ACP v2 root `state_update.background` reports active detached work.
    pub has_active_background: Arc<AtomicBool>,
    pub retiring: bool,
    pub last_used: Instant,
    pub(super) idle_reaper: Option<tokio::task::AbortHandle>,
}

impl PooledAcpEntry {
    pub fn cancel_idle_reaper(&mut self) {
        if let Some(h) = self.idle_reaper.take() {
            h.abort();
        }
    }
}

struct ActiveAcpHandle {
    conn: Arc<AcpConn>,
    subagents: Arc<std::sync::Mutex<SubagentRegistry>>,
    agent_info: NegotiatedAgentInfo,
    cwd: PathBuf,
    commands: CommandSnapshot,
}

struct PoolInner {
    /// Idle pooled connections keyed by `session_id`.
    idle_by_session: HashMap<String, PooledAcpEntry>,
    /// Active (checked-out) connections tracked by `session_id` so `shutdown()`, `close_session()`,
    /// and `cancel_subagent()` can act on them while a turn is running.
    active_conns: HashMap<String, ActiveAcpHandle>,
    /// Generation counter for `shutdown()` / hot-reload retiring.
    retiring_generation: u64,
}

/// Thread-safe ACP process pool owned by an `AcpHarness` instance.
#[derive(Clone)]
pub struct AcpPool {
    inner: Arc<Mutex<PoolInner>>,
    idle_timeout: Duration,
}

impl AcpPool {
    pub fn new(idle_timeout: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(PoolInner {
                idle_by_session: HashMap::new(),
                active_conns: HashMap::new(),
                retiring_generation: 0,
            })),
            idle_timeout,
        }
    }

    pub async fn generation(&self) -> u64 {
        self.inner.lock().await.retiring_generation
    }

    // The caller holds this session's lock. Never borrow a different session's idle writer.
    pub(in crate::harness) async fn legacy_workspace(
        &self,
        gate: &WorkspaceGate,
        scope: WriteScope,
        session_id: &str,
        launch_key: &str,
        fork: Option<&WorkerSessionForkParams>,
    ) -> Result<WorkspaceClaim, RpcError> {
        let busy = || {
            RpcError::from_kind(ErrorKind::Busy, "workspace reserved by another execution")
                .with_retry_after(500)
        };
        let mut st = self.inner.lock().await;
        if fork.is_some_and(|f| {
            st.idle_by_session.contains_key(&f.new_session_id)
                || st.active_conns.contains_key(&f.new_session_id)
        }) {
            return Err(busy());
        }
        if let Some(entry) = st.idle_by_session.get(session_id) {
            {
                let writer = entry.conn.writer.lock().unwrap();
                let claim = writer.claim.as_ref().ok_or_else(busy)?;
                if !claim.exclusive() {
                    return Err(busy());
                }
                if fork.is_none() && claim.scope() == &scope && entry.launch_key == launch_key {
                    return Ok(claim.clone());
                }
                // Never retire detached work to make room for a different writer.
                if entry.has_active_background.load(Ordering::Acquire) {
                    return Err(busy());
                }
                if let Some(fork) = fork {
                    if entry.loaded_native_session_id.as_deref()
                        != Some(&fork.from_native_session_id)
                    {
                        return Err(busy());
                    }
                    if !entry.agent_info.capabilities.supports_fork {
                        return Err(RpcError::from_kind(
                            ErrorKind::UnsupportedMode,
                            "ACP agent does not advertise session/fork",
                        ));
                    }
                    if claim.scope() != &scope {
                        return gate.try_claim(scope).ok_or_else(busy);
                    }
                }
            }
            let mut old = st.idle_by_session.remove(session_id).unwrap();
            drop(st);
            old.cancel_idle_reaper();
            if !old.conn.terminate_and_wait().await {
                return Err(busy());
            }
        }
        gate.try_claim(scope).ok_or_else(busy)
    }

    /// Checks out a matching healthy warm entry for `(session_id, launch_key)`.
    ///
    /// Enforces the single-writer draining invariant: if `session_id` has an idle entry with a
    /// DIFFERENT `launch_key` (or unhealthy/closed), terminates and awaits its exit BEFORE returning `None`.
    pub async fn checkout(
        &self,
        session_id: &str,
        launch_key: &str,
    ) -> (Option<PooledAcpEntry>, u64) {
        let (candidate, to_drain, gen) = {
            let mut st = self.inner.lock().await;
            let gen = st.retiring_generation;
            let Some(mut entry) = st.idle_by_session.remove(session_id) else {
                return (None, gen);
            };
            entry.cancel_idle_reaper();
            if !entry.retiring && !entry.conn.is_closed() && entry.launch_key == launch_key {
                st.active_conns.insert(
                    session_id.to_string(),
                    ActiveAcpHandle {
                        conn: Arc::clone(&entry.conn),
                        subagents: Arc::clone(&entry.subagents),
                        agent_info: entry.agent_info.clone(),
                        cwd: entry.cwd.clone(),
                        commands: Arc::clone(&entry.commands),
                    },
                );
                (Some(entry), None, gen)
            } else {
                (None, Some(entry), gen)
            }
        };

        if let Some(old) = to_drain {
            // Single-writer drain: wait until old process exits before caller spawns a new one.
            old.conn.terminate_and_wait().await;
        }
        (candidate, gen)
    }

    /// Registers a newly spawned connection as active for `session_id`.
    pub(super) async fn register_active(
        &self,
        session_id: &str,
        conn: Arc<AcpConn>,
        subagents: Arc<std::sync::Mutex<SubagentRegistry>>,
        cwd: &Path,
        commands: CommandSnapshot,
    ) {
        self.inner.lock().await.active_conns.insert(
            session_id.to_string(),
            ActiveAcpHandle {
                conn,
                subagents,
                agent_info: NegotiatedAgentInfo::default(),
                cwd: cwd.to_owned(),
                commands,
            },
        );
    }

    /// Updates the negotiated `NegotiatedAgentInfo` on an active handle once `initialize` finishes.
    pub async fn set_active_agent_info(&self, session_id: &str, agent_info: NegotiatedAgentInfo) {
        if let Some(h) = self.inner.lock().await.active_conns.get_mut(session_id) {
            h.agent_info = agent_info;
        }
    }

    /// Returns the live ACP connection, subagent registry, and negotiated agent info (active OR idle warm).
    pub async fn live_handle(
        &self,
        session_id: &str,
    ) -> Option<(
        Arc<AcpConn>,
        Arc<std::sync::Mutex<SubagentRegistry>>,
        NegotiatedAgentInfo,
    )> {
        let st = self.inner.lock().await;
        if let Some(h) = st.active_conns.get(session_id) {
            return Some((
                Arc::clone(&h.conn),
                Arc::clone(&h.subagents),
                h.agent_info.clone(),
            ));
        }
        st.idle_by_session
            .get(session_id)
            .filter(|e| !e.conn.is_closed())
            .map(|e| {
                (
                    Arc::clone(&e.conn),
                    Arc::clone(&e.subagents),
                    e.agent_info.clone(),
                )
            })
    }

    /// None means no snapshot yet; Some([]) is an authoritative removal, not a cache miss.
    pub async fn session_commands(
        &self,
        sid: &str,
        cwd: Option<&Path>,
    ) -> Option<Vec<AgentAvailableCommand>> {
        let st = self.inner.lock().await;
        let (conn, dir, commands) = if let Some(e) = st.active_conns.get(sid) {
            (&e.conn, &e.cwd, &e.commands)
        } else {
            let e = st.idle_by_session.get(sid)?;
            (&e.conn, &e.cwd, &e.commands)
        };
        if conn.is_closed() || cwd.is_some_and(|p| p != dir) {
            return None;
        }
        let snapshot = commands.lock().unwrap().clone();
        snapshot
    }

    /// New sessions may only inherit explicit workspace commands, never another session's MCPs.
    pub async fn workspace_commands(&self, cwd: &Path) -> Vec<AgentAvailableCommand> {
        let st = self.inner.lock().await;
        let Some(entry) = st
            .idle_by_session
            .values()
            .filter(|e| !e.conn.is_closed() && e.cwd == cwd)
            .max_by_key(|e| e.last_used)
        else {
            return Vec::new();
        };
        let commands = entry.commands.lock().unwrap();
        commands
            .iter()
            .flatten()
            .filter(|c| {
                c.source.as_deref() == Some("workspace") && c.kind.as_deref() != Some("mcp_prompt")
            })
            .cloned()
            .collect()
    }

    /// Returns a healthy entry back to the idle pool or terminates it if tainted/retired.
    pub async fn release(&self, entry: PooledAcpEntry, checkout_generation: u64, tainted: bool) {
        let to_terminate = {
            let mut st = self.inner.lock().await;
            st.active_conns.remove(&entry.session_id);

            // The managed supervisor records the terminal result before it reaps its own tree.
            if entry.conn.execution.get().is_some() {
                return;
            }
            if tainted
                || entry.retiring
                || entry.conn.is_closed()
                || st.retiring_generation != checkout_generation
            {
                Some(entry)
            } else {
                let mut entry = entry;
                entry.last_used = Instant::now();
                let sid = entry.session_id.clone();
                let lk = entry.launch_key.clone();
                let pool_clone = self.clone();
                let timeout = self.idle_timeout;
                let handle = tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(timeout).await;
                        if !pool_clone.reap_if_idle(&sid, &lk).await {
                            break;
                        }
                    }
                });
                entry.idle_reaper = Some(handle.abort_handle());
                st.idle_by_session.insert(entry.session_id.clone(), entry);
                None
            }
        };

        if let Some(mut dead) = to_terminate {
            dead.cancel_idle_reaper();
            dead.conn.terminate_and_wait().await;
        }
    }

    /// Removes an active tracking record when a newly spawned connection fails before creating a `PooledAcpEntry`.
    pub async fn discard_active(&self, session_id: &str, conn: &Arc<AcpConn>) -> bool {
        self.inner.lock().await.active_conns.remove(session_id);
        conn.terminate_and_wait().await
    }

    /// Returns `true` when the idle entry is still running detached background work and the
    /// reaper loop should keep checking; `false` once reaped or no longer idle.
    async fn reap_if_idle(&self, session_id: &str, launch_key: &str) -> bool {
        let (to_kill, keep_waiting) = {
            let mut st = self.inner.lock().await;
            match st.idle_by_session.get_mut(session_id) {
                Some(e) if e.launch_key == launch_key => {
                    if e.conn.is_closed() {
                        (st.idle_by_session.remove(session_id), false)
                    } else if e.has_active_background.load(Ordering::Acquire) {
                        // Never reap a warm ACP process while detached background work is still running.
                        e.last_used = Instant::now();
                        (None, true)
                    } else if e.last_used.elapsed() >= self.idle_timeout {
                        (st.idle_by_session.remove(session_id), false)
                    } else {
                        (None, true)
                    }
                }
                _ => (None, false),
            }
        };
        if let Some(mut dead) = to_kill {
            dead.cancel_idle_reaper();
            dead.conn.terminate_and_wait().await;
        }
        keep_waiting
    }

    /// Closes and terminates any idle process for `session_id` and marks any active one for destruction.
    pub async fn close_session(&self, session_id: &str) {
        let idle = {
            let mut st = self.inner.lock().await;
            let idle = st.idle_by_session.remove(session_id);
            if let Some(active) = st.active_conns.get(session_id) {
                active.conn.force_kill_process_group_sync();
            }
            idle
        };
        if let Some(mut dead) = idle {
            dead.cancel_idle_reaper();
            if dead.agent_info.protocol_version == 2 {
                if let Some(sid) = dead.loaded_native_session_id {
                    let close = dead
                        .conn
                        .request("session/close", serde_json::json!({"sessionId":sid}));
                    let _ = tokio::time::timeout(Duration::from_secs(2), close).await;
                }
            }
            dead.conn.terminate_and_wait().await;
        }
    }

    /// Retires all idle entries immediately and advances `retiring_generation` so active turns
    /// destroy their connections when they finish (used on config hot-reload).
    pub async fn retire_all(&self) {
        let drained: Vec<PooledAcpEntry> = {
            let mut st = self.inner.lock().await;
            st.retiring_generation = st.retiring_generation.saturating_add(1);
            st.idle_by_session.drain().map(|(_, v)| v).collect()
        };
        for mut entry in drained {
            entry.cancel_idle_reaper();
            entry.conn.terminate_and_wait().await;
        }
    }

    /// Force-terminates all idle and active ACP process trees (used on Worker shutdown).
    pub async fn shutdown_all(&self) {
        let (drained, active): (Vec<PooledAcpEntry>, Vec<Arc<AcpConn>>) = {
            let mut st = self.inner.lock().await;
            st.retiring_generation = st.retiring_generation.saturating_add(1);
            let idle = st.idle_by_session.drain().map(|(_, v)| v).collect();
            let act = st.active_conns.drain().map(|(_, v)| v.conn).collect();
            (idle, act)
        };
        for mut entry in drained {
            entry.cancel_idle_reaper();
            entry.conn.terminate_and_wait().await;
        }
        for conn in active {
            conn.terminate_and_wait().await;
        }
    }

    /// Synchronous best-effort kill of all known process groups (for `Drop` / `WorkerLifecycleGuard::shutdown_all`).
    pub fn force_kill_all_sync(&self) {
        if let Ok(mut st) = self.inner.try_lock() {
            st.retiring_generation = st.retiring_generation.saturating_add(1);
            for (_, mut entry) in st.idle_by_session.drain() {
                entry.cancel_idle_reaper();
                entry.conn.force_kill_process_group_sync();
            }
            for (_, active) in st.active_conns.drain() {
                active.conn.force_kill_process_group_sync();
            }
        }
    }

    /// Returns number of currently tracked idle + active ACP child processes (for tests/metrics).
    pub async fn process_count(&self) -> usize {
        let st = self.inner.lock().await;
        st.idle_by_session.len() + st.active_conns.len()
    }
}
