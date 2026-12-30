//! Worker-side `HarnessManager`: static Profile registry, `WorkerLocalSandbox` & MCP hard defense,
//! per-session lock, retention-window idempotency dedup, global concurrency cap, `TurnEventLog`
//! global budget eviction, and reconnectable takeover `stream_pump` for `agent._worker_turn_attach`.

mod execution;
use crate::harness::acp::model_catalog::{
    command_key, discover_filesystem_commands, read_filesystem_command,
};
use crate::harness::acp::presets::{discover_acp_profiles, gui_extra_search_dirs};
use crate::harness::acp::AcpHarness;
use crate::harness::event_log::{
    BudgetDeltaCallback, TurnEventLog, TurnEventLogSink, DEFAULT_MAX_LOG_ENTRIES,
};
use crate::harness::permission::{
    CompositePermissionBroker, PendingPermissionRegistry, DEFAULT_PERMISSION_TIMEOUT_MS,
};
use crate::harness::workspace::WorkspaceGate;
use crate::harness::{
    now_unix_ms, ForkSessionRequest, ForkSessionResult, Harness, HarnessError, HostBridges,
    IdleSessionListener, ResolvedPromptBlock, TurnOutcome, TurnRequest, WorkerActiveTurnsResult,
    WorkerSessionAttachParams, WorkerSessionCloseParams, WorkerSessionForkParams,
    WorkerSubagentStatusParams, WorkerTurnAttachParams, WorkerTurnCancelParams,
    WorkerTurnStartParams, WorkerTurnSteerParams,
};
use crate::local_sessions::WeakLocalSessionStore;
use crate::security::WorkerLocalSandbox;
use crate::session::SessionHandle;
use execution::Capacity;
pub(crate) use execution::{Prepared, Reservation};
use sheepcote_core::config::{AgentProfileConfig, WorkerConfig};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind};
use sheepcote_proto::methods::{
    AgentAccessLevel, AgentAvailableCommand, AgentCommandListParams, AgentCommandListResult,
    AgentCommandReadParams, AgentCommandReadResult, AgentProfileInfo, AgentProfileListResult,
    AgentPromptBlock, AgentResumeReplayMode, AgentSessionAttachResult, AgentSessionCloseResult,
    AgentSubagentStatusResult, AgentTurnAttachResult, AgentTurnCancelResult, AgentTurnClientFrame,
    AgentTurnDelivery, AgentTurnGetResult, AgentTurnStartResult, AgentTurnState,
    AgentTurnSteerMode, AgentTurnSteerResult, AgentTurnStreamEnvelope, AgentTurnStreamEvent,
    ApprovalMode, McpServerSpec, WorkerEvent,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

// Only for admission failures, never an error from a dispatched prompt.
fn admission_retry(err: &RpcError) -> Option<Duration> {
    let data = err.data.as_ref()?;
    if data.kind != ErrorKind::Busy || !data.retryable {
        return None;
    }
    data.retry_after_ms.map(Duration::from_millis)
}

/// Nested agent session env vars stripped before spawning child agents.
const NESTED_AGENT_ENV_VARS: &[&str] = &["CLAUDECODE", "CODEX_THREAD_ID"];

/// Callback emitting `WorkerEvent` upward to `WorkerRuntime` (both `events.emit` and `--via`).
pub type WorkerEventCallback = Arc<dyn Fn(WorkerEvent) + Send + Sync>;

struct ActiveAttachSlot {
    attach_id: u64,
    cancel: CancellationToken,
    session: SessionHandle,
    channel: u32,
}

struct ManagedTurn {
    turn_id: String,
    session_id: String,
    parent_session_id: Option<String>,
    harness: Arc<AcpHarness>,
    state: Mutex<AgentTurnState>,
    log: Arc<TurnEventLog>,
    pending_perms: Arc<PendingPermissionRegistry>,
    cancel: CancellationToken,
    /// Set when `turn_steer` supersedes this turn, so the terminal state is reported as
    /// `stop_reason = "steered"` instead of `"cancelled"`.
    steered: std::sync::atomic::AtomicBool,
    active_attach: Mutex<Option<ActiveAttachSlot>>,
    created_at: Instant,
    completed_at: Mutex<Option<Instant>>,
    last_detached_at: Mutex<Option<Instant>>,
}

impl ManagedTurn {
    fn current_state(&self) -> AgentTurnState {
        *self.state.lock().unwrap()
    }

    fn set_state(&self, st: AgentTurnState) {
        *self.state.lock().unwrap() = st;
        if st.is_terminal() {
            *self.completed_at.lock().unwrap() = Some(Instant::now());
        }
    }
}

struct ManagedSessionStream {
    session_id: String,
    harness: Mutex<Arc<AcpHarness>>,
    log: Arc<TurnEventLog>,
    pending_perms: Arc<PendingPermissionRegistry>,
    cancel: CancellationToken,
    active_attach: Mutex<Option<ActiveAttachSlot>>,
}

struct RegisteredProfile {
    config: AgentProfileConfig,
    harness: Arc<AcpHarness>,
}

struct DedupEntry<T> {
    value: T,
    expires_at: Instant,
}

#[derive(Clone)]
struct RuntimeLimits {
    agent_idle_timeout_s: u64,
    agent_cancel_grace_s: u64,
    agent_max_turn_duration_s: u64,
    agent_turn_retention_s: u64,
    agent_turn_event_buffer_bytes: usize,
    agent_total_event_buffer_bytes: usize,
    agent_max_image_bytes: usize,
    agent_attach_stall_timeout_s: u64,
    agent_detach_grace_s: u64,
}

impl RuntimeLimits {
    fn from_config(cfg: &WorkerConfig) -> Self {
        Self {
            agent_idle_timeout_s: cfg.agent_idle_timeout_s.max(1),
            agent_cancel_grace_s: cfg.agent_cancel_grace_s.max(1),
            agent_max_turn_duration_s: cfg.agent_max_turn_duration_s.max(1),
            agent_turn_retention_s: cfg.agent_turn_retention_s,
            agent_turn_event_buffer_bytes: cfg
                .agent_turn_event_buffer_bytes()
                .unwrap_or(1024 * 1024)
                .max(64 * 1024),
            agent_total_event_buffer_bytes: cfg
                .agent_total_event_buffer_bytes()
                .unwrap_or(32 * 1024 * 1024)
                .max(64 * 1024),
            agent_max_image_bytes: cfg
                .agent_max_image_bytes_limit()
                .unwrap_or(10 * 1024 * 1024),
            agent_attach_stall_timeout_s: cfg.agent_attach_stall_timeout_s.max(1),
            agent_detach_grace_s: cfg.agent_detach_grace_s,
        }
    }
}

/// TTL for cached local Agent auto-discovery results.
const DISCOVERY_CACHE_TTL: Duration = Duration::from_secs(60);

struct DiscoveryCache {
    checked_at: Instant,
    profiles: BTreeMap<String, (RegisteredProfile, AgentProfileInfo)>,
}

struct ManagerInner {
    machine_id: String,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    limits: RwLock<RuntimeLimits>,
    profiles: RwLock<BTreeMap<String, RegisteredProfile>>,
    discovered: RwLock<Option<DiscoveryCache>>,
    /// Retired harnesses kept only until shutdown/drop so we can force-kill if needed.
    retired_harnesses: Mutex<Vec<Arc<AcpHarness>>>,
    workspaces: WorkspaceGate,
    capacity: Capacity,
    /// Dedicated concurrency pool for child subagent turns so a waiting parent turn never deadlocks
    /// waiting on root-turn permits.
    subagent_capacity: Capacity,
    session_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    turns: Mutex<HashMap<String, Arc<ManagedTurn>>>,
    exec_outputs: Mutex<HashMap<String, execution::ManagedOutput>>,
    /// Session-scoped event streams carrying detached/background ACP subagent updates & permissions
    /// continuously across turns and idle periods (`agent.session_attach`).
    session_streams: Mutex<HashMap<String, Arc<ManagedSessionStream>>>,
    /// FIFO prompts accepted by `agent.turn_steer` with `delivery = queue`, drained when the
    /// session's running turn reaches a terminal state.
    steer_queue: Mutex<HashMap<String, VecDeque<WorkerTurnStartParams>>>,
    turn_start_dedup: Mutex<HashMap<(String, String, String), DedupEntry<AgentTurnStartResult>>>,
    fork_dedup: Mutex<HashMap<(String, String, String), DedupEntry<ForkSessionResult>>>,

    total_buffer_bytes: Arc<AtomicUsize>,
    next_attach_id: AtomicU64,
    event_cb: RwLock<Option<WorkerEventCallback>>,
    local_sessions: RwLock<Option<WeakLocalSessionStore>>,
    /// In-memory session-scoped MCP servers bound on `agent.session_open` (never persisted to disk).
    session_mcp_servers: Mutex<HashMap<String, Vec<McpServerSpec>>>,
}

/// Worker-side Agent Harness governance & lifecycle manager.
#[derive(Clone)]
pub struct HarnessManager {
    inner: Arc<ManagerInner>,
}

impl HarnessManager {
    pub fn new(
        machine_id: String,
        cfg: &WorkerConfig,
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    ) -> Self {
        let limits = RuntimeLimits::from_config(cfg);
        let profiles = build_profile_map(&cfg.agent_profiles, &limits);

        let manager = Self {
            inner: Arc::new(ManagerInner {
                machine_id,
                sandbox,
                limits: RwLock::new(limits),
                profiles: RwLock::new(profiles),
                discovered: RwLock::new(None),
                retired_harnesses: Mutex::new(Vec::new()),
                workspaces: WorkspaceGate::shared(),
                capacity: Capacity::new(cfg.max_concurrent_agent_turns),
                subagent_capacity: Capacity::new(cfg.max_concurrent_agent_turns),
                session_locks: Mutex::new(HashMap::new()),
                turns: Mutex::new(HashMap::new()),
                exec_outputs: Mutex::new(HashMap::new()),
                session_streams: Mutex::new(HashMap::new()),
                steer_queue: Mutex::new(HashMap::new()),
                turn_start_dedup: Mutex::new(HashMap::new()),
                fork_dedup: Mutex::new(HashMap::new()),
                total_buffer_bytes: Arc::new(AtomicUsize::new(0)),
                next_attach_id: AtomicU64::new(1),
                event_cb: RwLock::new(None),
                local_sessions: RwLock::new(None),
                session_mcp_servers: Mutex::new(HashMap::new()),
            }),
        };

        // Background 15s sweeper for retained finished turns & expired dedup records.
        let weak = Arc::downgrade(&manager.inner);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(15));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let mgr = HarnessManager { inner };
                let _ = tokio::task::spawn_blocking(move || mgr.sweep_retained()).await;
            }
        });

        manager
    }

    pub fn set_event_callback(&self, cb: WorkerEventCallback) {
        *self.inner.event_cb.write().unwrap() = Some(cb);
    }

    pub(crate) fn set_local_sessions(&self, store: &crate::local_sessions::LocalSessionStore) {
        *self.inner.local_sessions.write().unwrap() = Some(store.downgrade());
    }

    /// Validates and binds ephemeral session-scoped MCP servers in Worker memory (never persisted).
    /// Enforces R6 allowlist (`mcp_refs` / `allowed_session_mcp_names`), `validate_exec`, and
    /// rejects stripped env vars and static profile MCP overrides with `Forbidden`.
    pub fn bind_session_mcp_servers(
        &self,
        profile_id: &str,
        session_id: &str,
        servers: Vec<McpServerSpec>,
    ) -> Result<(), RpcError> {
        if servers.is_empty() {
            return Ok(());
        }
        let (profile, _) = self.get_profile(profile_id)?;
        let sb = self.inner.sandbox.read().unwrap();
        validate_session_mcp_specs(&profile, &sb, &servers)?;
        drop(sb);
        self.inner
            .session_mcp_servers
            .lock()
            .unwrap()
            .insert(session_id.to_string(), servers);
        Ok(())
    }

    /// Returns any in-memory session-scoped MCP servers bound to `session_id`.
    pub fn get_session_mcp_servers(&self, session_id: &str) -> Vec<McpServerSpec> {
        self.inner
            .session_mcp_servers
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Removes any in-memory session-scoped MCP servers bound to `session_id`.
    pub fn clear_session_mcp_servers(&self, session_id: &str) {
        self.inner
            .session_mcp_servers
            .lock()
            .unwrap()
            .remove(session_id);
    }

    fn emit_worker_event(&self, ev: WorkerEvent) {
        if let Some(cb) = self.inner.event_cb.read().unwrap().as_ref() {
            cb(ev);
        }
    }

    pub fn total_event_buffer_bytes(&self) -> usize {
        self.inner.total_buffer_bytes.load(Ordering::Relaxed)
    }

    pub fn active_turn_ids(&self) -> Vec<String> {
        self.inner
            .turns
            .lock()
            .unwrap()
            .values()
            .filter(|t| !t.current_state().is_terminal())
            .map(|t| t.turn_id.clone())
            .collect()
    }

    pub fn active_turns_result(&self) -> WorkerActiveTurnsResult {
        WorkerActiveTurnsResult {
            active_turn_ids: self.active_turn_ids(),
        }
    }

    /// Hot-reloads profile registry and limits; marks old pooled processes `retiring` so active turns
    /// finish safely without reuse while removed/modified profiles stop accepting stale pools.
    pub fn update_config(&self, new_cfg: &WorkerConfig) {
        let new_limits = RuntimeLimits::from_config(new_cfg);
        let new_profiles = build_profile_map(&new_cfg.agent_profiles, &new_limits);

        let old_harnesses: Vec<Arc<AcpHarness>> = {
            let mut profiles_guard = self.inner.profiles.write().unwrap();
            let old = std::mem::replace(&mut *profiles_guard, new_profiles);
            old.into_values().map(|p| p.harness).collect()
        };
        *self.inner.limits.write().unwrap() = new_limits;
        self.inner
            .capacity
            .resize(new_cfg.max_concurrent_agent_turns);
        self.inner
            .subagent_capacity
            .resize(new_cfg.max_concurrent_agent_turns);

        if !old_harnesses.is_empty() {
            let mut retired = self.inner.retired_harnesses.lock().unwrap();
            for h in &old_harnesses {
                retired.push(Arc::clone(h));
            }
            tokio::spawn(async move {
                for h in old_harnesses {
                    h.retire().await;
                }
            });
        }
    }

    /// Synchronous shutdown invoked by `WorkerLifecycleGuard::shutdown_all`.
    pub fn shutdown_sync(&self) {
        self.stop_executions(true);
        self.inner.steer_queue.lock().unwrap().clear();
        // Cancel all active turns
        let turns: Vec<Arc<ManagedTurn>> =
            self.inner.turns.lock().unwrap().values().cloned().collect();
        for t in turns {
            t.cancel.cancel();
        }
        let streams: Vec<Arc<ManagedSessionStream>> = self
            .inner
            .session_streams
            .lock()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in streams {
            s.cancel.cancel();
            s.log.mark_finished();
        }
        self.inner.session_mcp_servers.lock().unwrap().clear();
        // Force-kill all active & retired ACP process groups immediately
        for p in self.inner.profiles.read().unwrap().values() {
            p.harness.force_kill_all_sync();
        }
        if let Some(ref disc) = *self.inner.discovered.read().unwrap() {
            for (p, _) in disc.profiles.values() {
                p.harness.force_kill_all_sync();
            }
        }
        for h in self.inner.retired_harnesses.lock().unwrap().drain(..) {
            h.force_kill_all_sync();
        }
    }

    /// Async graceful shutdown for tests and controlled worker stop.
    pub async fn shutdown(&self) {
        self.stop_executions(false);
        self.inner.steer_queue.lock().unwrap().clear();
        let turns: Vec<Arc<ManagedTurn>> =
            self.inner.turns.lock().unwrap().values().cloned().collect();
        for t in turns {
            t.cancel.cancel();
        }
        let streams: Vec<Arc<ManagedSessionStream>> = self
            .inner
            .session_streams
            .lock()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in streams {
            s.cancel.cancel();
            s.log.mark_finished();
        }
        self.inner.session_mcp_servers.lock().unwrap().clear();
        let harnesses: Vec<Arc<AcpHarness>> = self
            .inner
            .profiles
            .read()
            .unwrap()
            .values()
            .map(|p| Arc::clone(&p.harness))
            .collect();
        for h in harnesses {
            h.shutdown().await;
        }
        let retired: Vec<Arc<AcpHarness>> = self
            .inner
            .retired_harnesses
            .lock()
            .unwrap()
            .drain(..)
            .collect();
        for h in retired {
            h.shutdown().await;
        }
    }

    /// Triggers an asynchronous background discovery pass (non-blocking for cold start).
    pub fn spawn_background_discovery(&self) {
        let mgr = self.clone();
        tokio::spawn(async move {
            let _ = mgr.profile_list_with_refresh(true).await;
        });
    }

    /// Lists configured + auto-discovered profiles with TTL-cached probes (`agent._worker_profile_list`).
    pub async fn profile_list(&self) -> AgentProfileListResult {
        self.profile_list_with_refresh(false).await
    }

    /// Lists configured + auto-discovered profiles, forcing a re-scan when `refresh` is true.
    pub async fn profile_list_with_refresh(&self, refresh: bool) -> AgentProfileListResult {
        let (configured_harnesses, configured_ids): (
            Vec<Arc<AcpHarness>>,
            std::collections::HashSet<String>,
        ) = {
            let guard = self.inner.profiles.read().unwrap();
            (
                guard.values().map(|p| Arc::clone(&p.harness)).collect(),
                guard.keys().cloned().collect(),
            )
        };
        let mut items = Vec::with_capacity(configured_harnesses.len());
        for h in configured_harnesses {
            items.push(h.probe().await);
        }

        // Check cached auto-discovered profiles unless refresh requested or TTL expired
        let cached_infos: Option<Vec<AgentProfileInfo>> = if !refresh {
            let guard = self.inner.discovered.read().unwrap();
            guard.as_ref().and_then(|c| {
                if c.checked_at.elapsed() < DISCOVERY_CACHE_TTL {
                    Some(
                        c.profiles
                            .iter()
                            .filter(|(id, _)| !configured_ids.contains(*id))
                            .map(|(_, (_, info))| info.clone())
                            .collect(),
                    )
                } else {
                    None
                }
            })
        } else {
            None
        };

        let discovered_infos = match cached_infos {
            Some(v) => v,
            None => {
                let extra_dirs = gui_extra_search_dirs();
                let found = discover_acp_profiles(&configured_ids, None, &extra_dirs).await;
                let limits = self.inner.limits.read().unwrap().clone();
                let mut new_map: BTreeMap<String, (RegisteredProfile, AgentProfileInfo)> =
                    BTreeMap::new();
                let mut infos = Vec::with_capacity(found.len());
                for (id, cfg, info) in found {
                    let idle = cfg.idle_timeout_s.unwrap_or(limits.agent_idle_timeout_s);
                    let harness = Arc::new(AcpHarness::new(
                        id.clone(),
                        cfg.clone(),
                        idle,
                        limits.agent_cancel_grace_s,
                        limits.agent_max_image_bytes,
                    ));
                    infos.push(info.clone());
                    new_map.insert(
                        id,
                        (
                            RegisteredProfile {
                                config: cfg,
                                harness,
                            },
                            info,
                        ),
                    );
                }
                let changed = {
                    let mut guard = self.inner.discovered.write().unwrap();
                    let prev_infos: Vec<AgentProfileInfo> = guard
                        .as_ref()
                        .map(|c| c.profiles.values().map(|(_, i)| i.clone()).collect())
                        .unwrap_or_default();
                    let is_changed = prev_infos != infos;
                    *guard = Some(DiscoveryCache {
                        checked_at: Instant::now(),
                        profiles: new_map,
                    });
                    is_changed
                };
                if changed {
                    let mut all_items = items.clone();
                    all_items.extend(infos.iter().cloned());
                    self.emit_worker_event(WorkerEvent::AgentProfilesChanged {
                        profiles: all_items,
                    });
                }
                infos
            }
        };

        items.extend(discovered_infos);
        AgentProfileListResult {
            machine_id: self.inner.machine_id.clone(),
            items,
        }
    }

    /// Returns a cloned profile config if present (used by `InboxBridge`).
    pub fn get_profile_config(&self, profile_id: &str) -> Option<AgentProfileConfig> {
        self.inner
            .profiles
            .read()
            .unwrap()
            .get(profile_id)
            .map(|p| p.config.clone())
    }

    /// Returns all profiles with `inbox_bridge.enabled == true`.
    pub fn enabled_inbox_bridge_profiles(&self) -> Vec<(String, AgentProfileConfig)> {
        self.inner
            .profiles
            .read()
            .unwrap()
            .iter()
            .filter(|(_, p)| p.config.inbox_bridge.as_ref().is_some_and(|b| b.enabled))
            .map(|(id, p)| (id.clone(), p.config.clone()))
            .collect()
    }

    pub(crate) fn get_profile(
        &self,
        profile_id: &str,
    ) -> Result<(AgentProfileConfig, Arc<AcpHarness>), RpcError> {
        if let Some(p) = self.inner.profiles.read().unwrap().get(profile_id) {
            return Ok((p.config.clone(), Arc::clone(&p.harness)));
        }
        if let Some(ref disc) = *self.inner.discovered.read().unwrap() {
            if let Some((p, _)) = disc.profiles.get(profile_id) {
                return Ok((p.config.clone(), Arc::clone(&p.harness)));
            }
        }
        Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("agent profile `{profile_id}` is not configured or discovered on this worker"),
        ))
    }

    /// Lists available slash commands and skills for the requested profile / session / cwd,
    /// combining live/cached ACP commands, probed profile commands, and Worker filesystem skills.
    pub async fn command_list(
        &self,
        params: AgentCommandListParams,
    ) -> Result<AgentCommandListResult, RpcError> {
        let profile = params
            .profile_id
            .as_deref()
            .map(|pid| self.get_profile(pid))
            .transpose()?;
        let sandbox = self.inner.sandbox.read().unwrap().clone();
        let cwd = params.cwd;
        let (validated_cwd, files) = tokio::task::spawn_blocking(move || {
            let cwd = Self::command_cwd(&sandbox, cwd.as_deref())?;
            let files = discover_filesystem_commands(&sandbox, cwd.as_deref())?;
            Ok::<_, RpcError>((cwd, files))
        })
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))??;

        let mut commands = Vec::new();
        if let Some((_, harness)) = profile {
            let pool = harness.pool();
            let session = match params.session_id.as_deref() {
                Some(sid) => pool.session_commands(sid, validated_cwd.as_deref()).await,
                None => None,
            };
            let needs_probe = params.refresh || session.is_none();
            let cleared = session.as_ref().is_some_and(Vec::is_empty);
            if let Some(snapshot) = session {
                commands = snapshot;
            } else if let Some(cwd) = &validated_cwd {
                commands = pool.workspace_commands(cwd).await;
            }
            if needs_probe {
                let probed = harness.probe_commands(params.refresh).await;
                if !cleared {
                    commands.extend(probed.into_iter().flatten());
                }
            }
        }

        let mut positions = HashMap::new();
        let mut merged: Vec<AgentAvailableCommand> = Vec::new();
        for incoming in commands.into_iter().chain(files) {
            let key = command_key(&incoming.name, incoming.kind.as_deref());
            if key.0.is_empty() {
                continue;
            }
            let pos = *positions.entry(key).or_insert(merged.len());
            if let Some(existing) = merged.get_mut(pos) {
                if existing.description.is_empty() {
                    existing.description = incoming.description;
                }
                existing.input_hint = existing.input_hint.take().or(incoming.input_hint);
                if existing.path.is_none() && incoming.path.is_some() {
                    existing.source = incoming.source;
                    existing.path = incoming.path;
                }
            } else {
                merged.push(incoming);
            }
        }

        Ok(AgentCommandListResult {
            machine_id: self.inner.machine_id.clone(),
            profile_id: params.profile_id,
            cwd: validated_cwd.map(|p| p.display().to_string()),
            items: merged,
        })
    }

    fn command_cwd(
        sandbox: &WorkerLocalSandbox,
        cwd: Option<&str>,
    ) -> Result<Option<PathBuf>, RpcError> {
        let Some(raw) = cwd.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let path = sandbox.validate_path(raw, false)?;
        if !path.is_dir() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("cwd `{raw}` is not a directory"),
            ));
        }
        Ok(Some(path))
    }

    /// Reads the markdown body of a discovered skill/command on this Worker (strictly allowlisted
    /// to scanned skill/command roots within sandbox; never accepts arbitrary paths).
    pub async fn command_read(
        &self,
        params: AgentCommandReadParams,
    ) -> Result<AgentCommandReadResult, RpcError> {
        let name = params.name.trim().trim_start_matches('/').to_owned();
        if name.is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "command name must not be empty",
            ));
        }
        let sandbox = self.inner.sandbox.read().unwrap().clone();
        let (cmd, content) = tokio::task::spawn_blocking(move || {
            let cwd = Self::command_cwd(&sandbox, params.cwd.as_deref())?;
            read_filesystem_command(&sandbox, cwd.as_deref(), &name, params.kind.as_deref())?
                .ok_or_else(|| {
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("skill/command `{name}` not found"),
                    )
                })
        })
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))??;
        Ok(AgentCommandReadResult {
            machine_id: self.inner.machine_id.clone(),
            name: cmd.name,
            kind: cmd.kind,
            source: cmd.source,
            path: cmd.path,
            content,
        })
    }

    fn session_lock(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.inner.session_locks.lock().unwrap();
        Arc::clone(
            map.entry(session_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Validates cwd, extra_dirs, prompt LocalFile paths, effective env, and Cloud + session + local MCP specs.
    #[allow(clippy::too_many_arguments)]
    fn validate_and_resolve_context(
        sb: &WorkerLocalSandbox,
        profile: &AgentProfileConfig,
        raw_cwd: Option<&str>,
        raw_extra_dirs: &[String],
        raw_prompt: &[AgentPromptBlock],
        requested_access: AgentAccessLevel,
        cloud_mcp_servers: &[McpServerSpec],
        session_mcp_servers: &[McpServerSpec],
    ) -> Result<ResolvedTurnContext, RpcError> {
        let resolved_cwd = match raw_cwd {
            Some(c) if !c.trim().is_empty() => {
                let p = sb.validate_path(c, false)?;
                if !p.is_dir() {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("cwd `{c}` is not a directory"),
                    ));
                }
                p
            }
            _ => sb.default_cwd().ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "no valid default_cwd found within worker machine_allowed_roots",
                )
            })?,
        };

        let mut extra_dirs = Vec::with_capacity(raw_extra_dirs.len());
        for d in raw_extra_dirs {
            extra_dirs.push(sb.validate_path(d, false)?);
        }

        let mut resolved_prompt = Vec::with_capacity(raw_prompt.len());
        for blk in raw_prompt {
            match blk {
                AgentPromptBlock::Text { text } => {
                    resolved_prompt.push(ResolvedPromptBlock::Text { text: text.clone() });
                }
                AgentPromptBlock::LocalFile {
                    path,
                    mime_type,
                    name,
                } => {
                    let valid_path = sb.validate_path(path, false)?;
                    resolved_prompt.push(ResolvedPromptBlock::LocalFile {
                        path: valid_path,
                        mime_type: mime_type.clone(),
                        name: name.clone(),
                    });
                }
            }
        }

        let effective_access = requested_access.min(profile.max_access);

        let mut env = sb.build_child_env(Some(&profile.env));
        for nested in NESTED_AGENT_ENV_VARS {
            env.remove(*nested);
        }

        // R6 hard defense: Cloud-injected MCPs MUST be allowlisted in `profile.mcp_refs`,
        // and any Cloud-injected `Stdio` MCP MUST pass `validate_exec` & `strip_env_prefixes`!
        let mut mcp_by_name: BTreeMap<String, McpServerSpec> = BTreeMap::new();
        for spec in cloud_mcp_servers {
            let name = spec.name();
            if !profile.mcp_refs.iter().any(|r| r == name) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!(
                        "Cloud-injected MCP `{name}` is not declared in worker profile `{}` mcp_refs",
                        profile.preset.as_deref().unwrap_or("custom")
                    ),
                ));
            }
            match spec {
                McpServerSpec::Stdio {
                    name,
                    command,
                    args,
                    env: mcp_env,
                } => {
                    let mut argv = Vec::with_capacity(1 + args.len());
                    argv.push(command.clone());
                    argv.extend(args.iter().cloned());
                    sb.validate_exec(&argv)?;
                    let filtered_env: BTreeMap<String, String> = mcp_env
                        .iter()
                        .filter(|(k, _)| !sb.is_env_stripped(k))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    mcp_by_name.insert(
                        name.clone(),
                        McpServerSpec::Stdio {
                            name: name.clone(),
                            command: command.clone(),
                            args: args.clone(),
                            env: filtered_env,
                        },
                    );
                }
                other => {
                    mcp_by_name.insert(name.to_string(), other.clone());
                }
            }
        }

        // R6 hard defense for session-scoped dynamic MCPs:
        // must pass allowlist + validate_exec + no stripped env + no static/Cloud name conflict.
        if !session_mcp_servers.is_empty() {
            validate_session_mcp_specs(profile, sb, session_mcp_servers)?;
            for spec in session_mcp_servers {
                let name = spec.name();
                if mcp_by_name.contains_key(name) {
                    return Err(RpcError::from_kind(
                        ErrorKind::Conflict,
                        format!(
                            "session-scoped MCP `{name}` conflicts with an existing MCP server"
                        ),
                    ));
                }
                mcp_by_name.insert(name.to_string(), spec.clone());
            }
        }

        // Local profile static MCP definitions override/augment Cloud MCPs (still strip_env_prefixes).
        for (local_key, spec) in &profile.mcp_servers {
            let sanitized = match spec {
                McpServerSpec::Stdio {
                    name,
                    command,
                    args,
                    env: mcp_env,
                } => {
                    let filtered_env: BTreeMap<String, String> = mcp_env
                        .iter()
                        .filter(|(k, _)| !sb.is_env_stripped(k))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    McpServerSpec::Stdio {
                        name: if name.is_empty() {
                            local_key.clone()
                        } else {
                            name.clone()
                        },
                        command: command.clone(),
                        args: args.clone(),
                        env: filtered_env,
                    }
                }
                other => other.clone(),
            };
            mcp_by_name.insert(sanitized.name().to_string(), sanitized);
        }

        Ok((
            resolved_cwd,
            extra_dirs,
            resolved_prompt,
            effective_access,
            env,
            mcp_by_name.into_values().collect(),
        ))
    }

    /// Executes immediate `agent._worker_session_fork` with retention-window dedup.
    pub async fn fork_session(
        &self,
        params: WorkerSessionForkParams,
    ) -> Result<ForkSessionResult, RpcError> {
        let dedup_key = params
            .principal_id
            .as_ref()
            .zip(params.idempotency_key.as_ref())
            .filter(|(_, k)| !k.is_empty())
            .map(|(p, k)| (params.from_session_id.clone(), p.clone(), k.clone()));

        if let Some(ref dk) = dedup_key {
            let now = Instant::now();
            if let Some(hit) = self.inner.fork_dedup.lock().unwrap().get(dk) {
                if hit.expires_at > now {
                    return Ok(hit.value.clone());
                }
            }
        }

        let (profile, harness) = self.get_profile(&params.profile_id)?;
        let mut session_mcps = self.get_session_mcp_servers(&params.from_session_id);
        session_mcps.extend(params.session_mcp_servers.iter().cloned());
        let context = Self::validate_and_resolve_context(
            &self.inner.sandbox.read().unwrap(),
            &profile,
            params.cwd.as_deref(),
            &params.extra_dirs,
            &[],
            params.access,
            &params.mcp_servers,
            &session_mcps,
        )?;

        // Serialize against active turns on the source session
        let lock = self.session_lock(&params.from_session_id);
        let _guard = lock.try_lock().map_err(|_| {
            RpcError::from_kind(
                ErrorKind::Busy,
                format!(
                    "session `{}` currently has an active turn; cannot fork concurrently",
                    params.from_session_id
                ),
            )
            .with_retry_after(500)
        })?;

        self.reject_managed_native(Some(&params.from_native_session_id))?;
        let _target_guard = self
            .session_lock(&params.new_session_id)
            .try_lock_owned()
            .map_err(|_| RpcError::from_kind(ErrorKind::Busy, "fork target session is in use"))?;
        let runner = self
            .legacy_harness(
                &harness,
                &params.from_session_id,
                &context,
                params.model.as_deref(),
                Some(&params),
            )
            .await?;
        let (cwd, extra_dirs, _, effective_access, env, mcp_servers) = context;
        let result = runner
            .fork_session(ForkSessionRequest {
                new_session_id: params.new_session_id,
                from_native_session_id: params.from_native_session_id,
                cwd,
                extra_dirs,
                model: params.model,
                access: effective_access,
                env,
                mcp_servers,
            })
            .await
            .map_err(|e| e.to_rpc_error())?;

        if let Some(dk) = dedup_key {
            let retention_s = self.inner.limits.read().unwrap().agent_turn_retention_s;
            self.inner.fork_dedup.lock().unwrap().insert(
                dk,
                DedupEntry {
                    value: result.clone(),
                    expires_at: Instant::now() + Duration::from_secs(retention_s.max(30)),
                },
            );
        }

        Ok(result)
    }

    /// Submits an asynchronous background turn (`agent._worker_turn_start`) with Worker dedup,
    /// per-session lock, concurrency limit, `TurnEventLog`, and `WorkerEvent` emission.
    pub async fn turn_start(
        &self,
        params: WorkerTurnStartParams,
    ) -> Result<AgentTurnStartResult, RpcError> {
        self.start_turn(params, None).await
    }

    async fn start_turn(
        &self,
        params: WorkerTurnStartParams,
        queued_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<AgentTurnStartResult, RpcError> {
        if params.prompt.is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "prompt must contain at least one block",
            ));
        }

        // 1) Worker retention-window idempotency dedup BEFORE session lock (R1)
        let dedup_key = params
            .principal_id
            .as_ref()
            .zip(params.idempotency_key.as_ref())
            .filter(|(_, k)| !k.is_empty())
            .map(|(p, k)| (params.session_id.clone(), p.clone(), k.clone()));

        if let Some(ref dk) = dedup_key {
            let now = Instant::now();
            if let Some(hit) = self.inner.turn_start_dedup.lock().unwrap().get(dk) {
                if hit.expires_at > now {
                    return Ok(hit.value.clone());
                }
            }
        }

        // 2) Validate profile, sandbox paths, env, and MCP allowlist/exec
        let (profile, harness) = self.get_profile(&params.profile_id)?;
        let mut session_mcps = self.get_session_mcp_servers(&params.session_id);
        session_mcps.extend(params.session_mcp_servers.iter().cloned());
        let context = Self::validate_and_resolve_context(
            &self.inner.sandbox.read().unwrap(),
            &profile,
            params.cwd.as_deref(),
            &params.extra_dirs,
            &params.prompt,
            params.access,
            &params.mcp_servers,
            &session_mcps,
        )?;

        // 3) Acquire per-session exclusive lock & global concurrency permit (non-blocking Busy)
        let queued = queued_guard.is_some();
        let sess_guard = match queued_guard {
            Some(guard) => guard,
            None => self
                .session_lock(&params.session_id)
                .try_lock_owned()
                .map_err(|_| {
                    RpcError::from_kind(
                        ErrorKind::Busy,
                        format!("session `{}` already has an active turn", params.session_id),
                    )
                    .with_retry_after(500)
                })?,
        };

        let capacity = if params.parent_session_id.is_some() {
            &self.inner.subagent_capacity
        } else {
            &self.inner.capacity
        };
        let sem_permit = capacity.reserve(false).ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::Busy,
                if params.parent_session_id.is_some() {
                    "worker max_concurrent_subagent_turns limit reached"
                } else {
                    "worker max_concurrent_agent_turns limit reached"
                },
            )
            .with_retry_after(500)
        })?;

        self.reject_managed_native(params.native_session_id.as_deref())?;
        let runner = self
            .legacy_harness(
                &harness,
                &params.session_id,
                &context,
                params.model.as_deref(),
                None,
            )
            .await?;
        let (cwd, extra_dirs, prompt, effective_access, env, mcp_servers) = context;
        let limits = self.inner.limits.read().unwrap().clone();
        let mgr_for_budget = self.clone();
        let budget_cb: BudgetDeltaCallback = Arc::new(move |delta: isize| {
            mgr_for_budget.adjust_global_budget(delta);
        });
        let log = TurnEventLog::new(
            limits.agent_turn_event_buffer_bytes,
            DEFAULT_MAX_LOG_ENTRIES,
            Some(budget_cb),
        );
        let pending_perms = PendingPermissionRegistry::new();
        let refused_actions = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();

        let turn = Arc::new(ManagedTurn {
            turn_id: params.turn_id.clone(),
            session_id: params.session_id.clone(),
            parent_session_id: params.parent_session_id.clone(),
            harness: Arc::clone(&harness),
            state: Mutex::new(AgentTurnState::Running),
            log: Arc::clone(&log),
            pending_perms: Arc::clone(&pending_perms),
            cancel: cancel.clone(),
            steered: std::sync::atomic::AtomicBool::new(false),
            active_attach: Mutex::new(None),
            created_at: Instant::now(),
            completed_at: Mutex::new(None),
            last_detached_at: Mutex::new(Some(Instant::now())),
        });

        {
            let mut turns = self.inner.turns.lock().unwrap();
            // Close/shutdown can clear the queue while workspace admission awaits the pool.
            if queued
                && !self
                    .inner
                    .steer_queue
                    .lock()
                    .unwrap()
                    .get(&params.session_id)
                    .and_then(VecDeque::front)
                    .is_some_and(|p| p.turn_id == params.turn_id)
            {
                return Err(RpcError::from_kind(ErrorKind::Conflict, "queue closed"));
            }
            turns.insert(params.turn_id.clone(), Arc::clone(&turn));
        }

        // Notify the parent's active turn stream so clients immediately bind ToolStep -> child session.
        if let (Some(parent_sid), Some(parent_tc_id)) = (
            params.parent_session_id.as_deref(),
            params.parent_tool_call_id.as_deref(),
        ) {
            self.emit_subagent_linked(
                parent_sid,
                params.parent_turn_id.as_deref(),
                parent_tc_id.to_string(),
                params.session_id.clone(),
                Some(params.turn_id.clone()),
                params.role_label.clone(),
            );
        }

        let start_result = AgentTurnStartResult {
            turn_id: params.turn_id.clone(),
            session_id: params.session_id.clone(),
            state: AgentTurnState::Running,
        };

        if let Some(dk) = dedup_key {
            self.inner.turn_start_dedup.lock().unwrap().insert(
                dk,
                DedupEntry {
                    value: start_result.clone(),
                    expires_at: Instant::now()
                        + Duration::from_secs(limits.agent_turn_retention_s.max(30)),
                },
            );
        }

        // Emit `Running` state transition upward
        self.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
            session_id: params.session_id.clone(),
            turn_id: params.turn_id.clone(),
            state: AgentTurnState::Running,
            stop_reason: None,
            last_seq: None,
        });

        // 4) Spawn background execution task
        let mgr = self.clone();
        let resolved_cwd_str = cwd.to_string_lossy().into_owned();
        let session_id_for_bound = params.session_id.clone();
        let mgr_bound = self.clone();
        let sink = TurnEventLogSink::new(
            Arc::clone(&log),
            Some(Arc::new(move |native_sid: &str| {
                mgr_bound.emit_worker_event(WorkerEvent::AgentSessionUpdated {
                    session_id: session_id_for_bound.clone(),
                    native_session_id: native_sid.to_string(),
                    resolved_cwd: Some(resolved_cwd_str.clone()),
                });
            })),
        );

        let turn_for_perm_state = Arc::clone(&turn);
        let mgr_for_perm_state = self.clone();
        let perm_timeout_ms = params
            .permission_timeout_ms
            .unwrap_or(DEFAULT_PERMISSION_TIMEOUT_MS);
        let permissions = CompositePermissionBroker::new(
            Arc::clone(&self.inner.sandbox),
            effective_access,
            params.approval_mode,
            perm_timeout_ms,
            sink.clone(),
            Arc::clone(&pending_perms),
            Arc::clone(&refused_actions),
            Some(Arc::new(move |waiting: bool| {
                let next_state = if waiting {
                    AgentTurnState::WaitingPermission
                } else {
                    AgentTurnState::Running
                };
                if !turn_for_perm_state.current_state().is_terminal() {
                    turn_for_perm_state.set_state(next_state);
                    mgr_for_perm_state.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
                        session_id: turn_for_perm_state.session_id.clone(),
                        turn_id: turn_for_perm_state.turn_id.clone(),
                        state: next_state,
                        stop_reason: None,
                        last_seq: None,
                    });
                }
            })),
        );

        let session_stream =
            self.get_or_create_session_stream(&params.session_id, Arc::clone(&harness), &limits);
        let idle_sink = TurnEventLogSink::new(Arc::clone(&session_stream.log), None);
        let idle_refused = Arc::new(Mutex::new(Vec::new()));
        let idle_permissions = CompositePermissionBroker::new(
            Arc::clone(&self.inner.sandbox),
            effective_access,
            params.approval_mode,
            perm_timeout_ms,
            idle_sink.clone(),
            Arc::clone(&session_stream.pending_perms),
            idle_refused,
            None,
        );
        let host_bridges = HostBridges {
            idle_session: Some(IdleSessionListener {
                sink: idle_sink,
                permissions: idle_permissions,
                cancel: session_stream.cancel.clone(),
            }),
            ..HostBridges::default()
        };

        let turn_req = TurnRequest {
            turn_id: params.turn_id.clone(),
            session_id: params.session_id.clone(),
            native_session_id: params.native_session_id,
            prompt,
            cwd,
            extra_dirs,
            model: params.model,
            effort: params.effort,
            mode: params.mode,
            config_overrides: params.config_overrides,
            access: effective_access,
            env,
            mcp_servers,
            resume_replay: params.resume_replay,
        };

        tokio::spawn(async move {
            let _sess_guard = sess_guard;
            let _sem_permit = sem_permit;

            let max_dur = Duration::from_secs(limits.agent_max_turn_duration_s);
            let detach_grace = if limits.agent_detach_grace_s > 0 {
                Some(Duration::from_secs(limits.agent_detach_grace_s))
            } else {
                None
            };

            // Optional watchdog for `agent_max_turn_duration_s` and `agent_detach_grace_s`
            let watchdog_cancel = cancel.clone();
            let watchdog_turn = Arc::clone(&turn);
            let watchdog_handle = tokio::spawn(async move {
                let deadline = tokio::time::Instant::now() + max_dur;
                loop {
                    tokio::select! {
                        _ = watchdog_cancel.cancelled() => break,
                        _ = tokio::time::sleep_until(deadline) => {
                            watchdog_cancel.cancel();
                            break;
                        }
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {
                            // Hosted child turns use lazy attach, so never cancel them for being detached.
                            if watchdog_turn.parent_session_id.is_none() {
                                if let Some(grace) = detach_grace {
                                    let has_attach = watchdog_turn.active_attach.lock().unwrap().is_some();
                                    let detached_since = *watchdog_turn.last_detached_at.lock().unwrap();
                                    if !has_attach {
                                        if let Some(since) = detached_since {
                                            if since.elapsed() >= grace {
                                                watchdog_cancel.cancel();
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            });

            let res = runner
                .run_turn(turn_req, cancel.clone(), sink, permissions, host_bridges)
                .await;
            drop(runner); // Leave the idle connection as sole owner before another turn observes completion.
            watchdog_handle.abort();

            let refused = refused_actions.lock().unwrap().clone();
            let steered = turn.steered.load(Ordering::SeqCst);
            let cancelled_reason = if steered { "steered" } else { "cancelled" };
            match res {
                Ok(mut outcome) => {
                    if steered && outcome.stop_reason == "cancelled" {
                        outcome.stop_reason = cancelled_reason.to_string();
                    }
                    outcome.refused_actions = refused;
                    let final_state = match outcome.stop_reason.as_str() {
                        "cancelled" => AgentTurnState::Cancelled,
                        "error" => AgentTurnState::Failed,
                        _ => AgentTurnState::Completed,
                    };
                    turn.log.push(AgentTurnStreamEvent::TurnCompleted {
                        native_session_id: outcome.native_session_id.clone(),
                        stop_reason: outcome.stop_reason.clone(),
                        final_text: outcome.final_text.clone(),
                        final_text_truncated: false,
                        usage: outcome.usage.clone(),
                        duration_ms: outcome.duration_ms,
                        refused_actions: outcome.refused_actions.clone(),
                    });
                    turn.set_state(final_state);
                    turn.log.mark_finished();
                    mgr.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
                        session_id: turn.session_id.clone(),
                        turn_id: turn.turn_id.clone(),
                        state: final_state,
                        stop_reason: Some(outcome.stop_reason),
                        last_seq: Some(turn.log.latest_seq()),
                    });
                }
                Err(HarnessError::Cancelled(_)) => {
                    turn.log.push(AgentTurnStreamEvent::TurnCompleted {
                        native_session_id: None,
                        stop_reason: cancelled_reason.to_string(),
                        final_text: String::new(),
                        final_text_truncated: false,
                        usage: None,
                        duration_ms: turn.created_at.elapsed().as_millis() as u64,
                        refused_actions: refused,
                    });
                    turn.set_state(AgentTurnState::Cancelled);
                    turn.log.mark_finished();
                    mgr.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
                        session_id: turn.session_id.clone(),
                        turn_id: turn.turn_id.clone(),
                        state: AgentTurnState::Cancelled,
                        stop_reason: Some(cancelled_reason.to_string()),
                        last_seq: Some(turn.log.latest_seq()),
                    });
                }
                Err(err) => {
                    let msg = err.to_string();
                    turn.log.push(AgentTurnStreamEvent::Warning {
                        message: msg.clone(),
                    });
                    turn.log.push(AgentTurnStreamEvent::TurnCompleted {
                        native_session_id: None,
                        stop_reason: "error".to_string(),
                        final_text: String::new(),
                        final_text_truncated: false,
                        usage: None,
                        duration_ms: turn.created_at.elapsed().as_millis() as u64,
                        refused_actions: refused,
                    });
                    turn.set_state(AgentTurnState::Failed);
                    turn.log.mark_finished();
                    mgr.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
                        session_id: turn.session_id.clone(),
                        turn_id: turn.turn_id.clone(),
                        state: AgentTurnState::Failed,
                        stop_reason: Some(msg),
                        last_seq: Some(turn.log.latest_seq()),
                    });
                }
            }

            // Enforce global buffer budget across retained turns
            mgr.enforce_global_buffer_budget();
        });

        Ok(start_result)
    }

    /// Queries authoritative state and buffer bounds for a live, completed, evicted, or
    /// restart-interrupted turn (`agent.turn_get` / `agent._worker_turn_get`).
    pub fn turn_get(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Result<AgentTurnGetResult, RpcError> {
        let live_turn = self.inner.turns.lock().unwrap().get(turn_id).cloned();
        if let Some(turn) = live_turn {
            if turn.session_id != session_id {
                return Err(RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("turn `{turn_id}` does not belong to session `{session_id}`"),
                ));
            }
            let (last_seq, earliest_buffered_seq) = turn.log.bounds();
            let evicted = turn.log.is_evicted();
            return Ok(AgentTurnGetResult {
                session_id: turn.session_id.clone(),
                turn_id: turn.turn_id.clone(),
                state: turn.current_state(),
                last_seq,
                earliest_buffered_seq: if evicted { None } else { earliest_buffered_seq },
                evicted,
                interrupted: false,
                has_pending_permission: turn.pending_perms.has_pending(),
            });
        }

        let store = self
            .inner
            .local_sessions
            .read()
            .unwrap()
            .as_ref()
            .and_then(|w| w.upgrade());
        if let Some(store) = store {
            if let Some(rec) = store.get(session_id) {
                if rec.last_turn_id.as_deref() == Some(turn_id) {
                    return Ok(AgentTurnGetResult {
                        session_id: rec.session_id,
                        turn_id: turn_id.to_string(),
                        state: rec.last_turn_state.unwrap_or(AgentTurnState::Failed),
                        last_seq: rec.last_turn_seq.unwrap_or(0),
                        earliest_buffered_seq: None,
                        evicted: true,
                        interrupted: rec.last_turn_interrupted,
                        has_pending_permission: false,
                    });
                }
            }
        }

        Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("turn `{turn_id}` not found for session `{session_id}`"),
        ))
    }

    /// Attaches a reconnectable bidirectional `Ch >= 1` stream to a running or recently completed turn
    /// (`agent._worker_turn_attach`), enforcing single-subscriber takeover and slow-consumer isolation.
    pub async fn turn_attach(
        &self,
        session: &SessionHandle,
        params: WorkerTurnAttachParams,
    ) -> Result<AgentTurnAttachResult, RpcError> {
        let turn = {
            let map = self.inner.turns.lock().unwrap();
            map.get(&params.turn_id).cloned()
        }
        .ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "turn `{}` not found on worker (may have expired)",
                    params.turn_id
                ),
            )
        })?;

        if turn.session_id != params.session_id {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "turn `{}` does not belong to session `{}`",
                    params.turn_id, params.session_id
                ),
            ));
        }

        if turn.log.is_evicted() {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "turn `{}` event buffer has been evicted on worker",
                    params.turn_id
                ),
            ));
        }

        let ch = session.alloc_channel();
        let mut inbound_rx = session.register_channel(ch, 64);
        let attach_id = self.inner.next_attach_id.fetch_add(1, Ordering::Relaxed);
        let attach_cancel = CancellationToken::new();

        // Single-active-subscriber takeover: supersede any existing attach channel cleanly!
        let superseded = {
            let mut slot = turn.active_attach.lock().unwrap();
            *turn.last_detached_at.lock().unwrap() = None;
            slot.replace(ActiveAttachSlot {
                attach_id,
                cancel: attach_cancel.clone(),
                session: session.clone(),
                channel: ch,
            })
        };
        if let Some(old) = superseded {
            old.cancel.cancel();
            old.session.send_close(
                old.channel,
                Some(&ClosePayload {
                    code: Some(ErrorKind::Conflict.rpc_code()),
                    reason: Some("superseded by new attach".into()),
                    exit_code: None,
                    signal: None,
                    sha256: None,
                }),
            );
            old.session.unregister_channel(old.channel);
        }

        let stall_timeout = Duration::from_secs(
            self.inner
                .limits
                .read()
                .unwrap()
                .agent_attach_stall_timeout_s,
        );
        let state_snapshot = turn.current_state();
        let sess = session.clone();
        let turn_clone = Arc::clone(&turn);
        let after_seq = params.after_seq.unwrap_or(0);

        // Spawn independent `stream_pump` + uplink frame listener task
        tokio::spawn(async move {
            let mut cursor = after_seq;
            let mut sent_truncation_notice = false;
            let mut sent_pending_repush = false;
            let mut close_payload: Option<ClosePayload> = None;

            loop {
                // 1) Read any available buffered events after `cursor`
                let (truncated_before, events, finished) = turn_clone.log.read_after(cursor);

                if !sent_truncation_notice {
                    sent_truncation_notice = true;
                    if let Some(dropped_before_seq) = truncated_before {
                        let env = AgentTurnStreamEnvelope {
                            seq: 0,
                            timestamp_ms: now_unix_ms(),
                            scope_tool_call_id: None,
                            scope_session_id: None,
                            event: AgentTurnStreamEvent::EventsTruncated { dropped_before_seq },
                        };
                        if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await {
                            close_payload = Some(slow_consumer_close());
                            break;
                        }
                    }
                }

                // Track which permission request_ids were sent in this replay batch
                let mut replayed_perm_ids = Vec::new();
                let mut stalled = false;
                for env in events {
                    if let AgentTurnStreamEvent::PermissionRequested { ref request_id, .. } =
                        env.event
                    {
                        replayed_perm_ids.push(request_id.clone());
                    }
                    cursor = env.seq;
                    if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await {
                        stalled = true;
                        break;
                    }
                }
                if stalled {
                    close_payload = Some(slow_consumer_close());
                    break;
                }

                // On takeover/reconnect, if a permission request is STILL pending and `after_seq`
                // already passed its original log entry, re-push it so the new client can answer!
                if !sent_pending_repush {
                    sent_pending_repush = true;
                    for (scope, pending_ev) in turn_clone.pending_perms.pending_events() {
                        if let AgentTurnStreamEvent::PermissionRequested {
                            ref request_id, ..
                        } = pending_ev
                        {
                            if !replayed_perm_ids.contains(request_id) {
                                let env = AgentTurnStreamEnvelope {
                                    seq: cursor,
                                    timestamp_ms: now_unix_ms(),
                                    scope_tool_call_id: scope.tool_call_id,
                                    scope_session_id: scope.session_id,
                                    event: pending_ev,
                                };
                                if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout)
                                    .await
                                {
                                    stalled = true;
                                    break;
                                }
                            }
                        }
                    }
                    if stalled {
                        close_payload = Some(slow_consumer_close());
                        break;
                    }
                }

                if finished {
                    // Drain any final events written right before `finished` was set
                    let (_, tail, _) = turn_clone.log.read_after(cursor);
                    for env in tail {
                        let _ =
                            send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await;
                    }
                    close_payload = Some(ClosePayload {
                        code: Some(0),
                        reason: Some("completed".into()),
                        exit_code: None,
                        signal: None,
                        sha256: None,
                    });
                    break;
                }

                // 2) Wait for next log event, inbound client control frame, or takeover cancel
                tokio::select! {
                    _ = attach_cancel.cancelled() => {
                        // Already superseded & closed by the new attach caller.
                        return;
                    }
                    _ = turn_clone.log.wait_for_update(cursor) => {}
                    inbound = inbound_rx.recv() => {
                        match inbound {
                            None => {
                                // Client disconnected -> DETACH ONLY (never cancel Turn!)
                                break;
                            }
                            Some(frame) if frame.kind == FrameKind::Close => {
                                // Client closed channel -> DETACH ONLY (never cancel Turn!)
                                break;
                            }
                            Some(frame) if frame.kind == FrameKind::Data => {
                                let n = frame.payload.len() as u32;
                                handle_client_frame(&turn_clone, &frame.payload);
                                sess.send_credit(ch, n);
                            }
                            Some(_) => {}
                        }
                    }
                }
            }

            // Cleanup attach slot if we are still the active subscriber
            {
                let mut slot = turn_clone.active_attach.lock().unwrap();
                if slot.as_ref().is_some_and(|s| s.attach_id == attach_id) {
                    *slot = None;
                    *turn_clone.last_detached_at.lock().unwrap() = Some(Instant::now());
                }
            }

            if let Some(cp) = close_payload {
                sess.send_close(ch, Some(&cp));
            }
            sess.unregister_channel(ch);
        });

        Ok(AgentTurnAttachResult {
            channel: ch,
            turn_id: params.turn_id,
            session_id: params.session_id,
            state: state_snapshot,
        })
    }

    fn get_or_create_session_stream(
        &self,
        session_id: &str,
        harness: Arc<AcpHarness>,
        limits: &RuntimeLimits,
    ) -> Arc<ManagedSessionStream> {
        let mut map = self.inner.session_streams.lock().unwrap();
        if let Some(existing) = map.get(session_id) {
            *existing.harness.lock().unwrap() = harness;
            return Arc::clone(existing);
        }
        let mgr_for_budget = self.clone();
        let budget_cb: BudgetDeltaCallback = Arc::new(move |delta: isize| {
            mgr_for_budget.adjust_global_budget(delta);
        });
        let stream = Arc::new(ManagedSessionStream {
            session_id: session_id.to_string(),
            harness: Mutex::new(harness),
            log: TurnEventLog::new(
                limits.agent_turn_event_buffer_bytes,
                DEFAULT_MAX_LOG_ENTRIES,
                Some(budget_cb),
            ),
            pending_perms: PendingPermissionRegistry::new(),
            cancel: CancellationToken::new(),
            active_attach: Mutex::new(None),
        });
        map.insert(session_id.to_string(), Arc::clone(&stream));
        stream
    }

    /// Attaches a reconnectable bidirectional framed stream to a session (`agent._worker_session_attach`)
    /// to observe post-idle detached ACP background subagents, answer their permissions, and cancel them.
    pub async fn session_attach(
        &self,
        session: &SessionHandle,
        params: WorkerSessionAttachParams,
    ) -> Result<AgentSessionAttachResult, RpcError> {
        let stream = {
            let map = self.inner.session_streams.lock().unwrap();
            map.get(&params.session_id).cloned()
        }
        .ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "no active session stream for `{}` on worker",
                    params.session_id
                ),
            )
        })?;

        let ch = session.alloc_channel();
        let mut inbound_rx = session.register_channel(ch, 64);
        let attach_id = self.inner.next_attach_id.fetch_add(1, Ordering::Relaxed);
        let attach_cancel = CancellationToken::new();

        let superseded = {
            let mut slot = stream.active_attach.lock().unwrap();
            slot.replace(ActiveAttachSlot {
                attach_id,
                cancel: attach_cancel.clone(),
                session: session.clone(),
                channel: ch,
            })
        };
        if let Some(old) = superseded {
            old.cancel.cancel();
            old.session.send_close(
                old.channel,
                Some(&ClosePayload {
                    code: Some(ErrorKind::Conflict.rpc_code()),
                    reason: Some("superseded by new attach".into()),
                    exit_code: None,
                    signal: None,
                    sha256: None,
                }),
            );
            old.session.unregister_channel(old.channel);
        }

        let stall_timeout = Duration::from_secs(
            self.inner
                .limits
                .read()
                .unwrap()
                .agent_attach_stall_timeout_s,
        );
        let last_seq = stream.log.latest_seq();
        let sess = session.clone();
        let stream_clone = Arc::clone(&stream);
        let mgr_clone = self.clone();
        let after_seq = params.after_seq.unwrap_or(0);

        tokio::spawn(async move {
            let mut cursor = after_seq;
            let mut sent_truncation_notice = false;
            let mut sent_pending_repush = false;
            let mut close_payload: Option<ClosePayload> = None;

            loop {
                let (truncated_before, events, finished) = stream_clone.log.read_after(cursor);

                if !sent_truncation_notice {
                    sent_truncation_notice = true;
                    if let Some(dropped_before_seq) = truncated_before {
                        let env = AgentTurnStreamEnvelope {
                            seq: 0,
                            timestamp_ms: now_unix_ms(),
                            scope_tool_call_id: None,
                            scope_session_id: None,
                            event: AgentTurnStreamEvent::EventsTruncated { dropped_before_seq },
                        };
                        if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await {
                            close_payload = Some(slow_consumer_close());
                            break;
                        }
                    }
                }

                let mut replayed_perm_ids = Vec::new();
                let mut stalled = false;
                for env in events {
                    if let AgentTurnStreamEvent::PermissionRequested { ref request_id, .. } =
                        env.event
                    {
                        replayed_perm_ids.push(request_id.clone());
                    }
                    cursor = env.seq;
                    if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await {
                        stalled = true;
                        break;
                    }
                }
                if stalled {
                    close_payload = Some(slow_consumer_close());
                    break;
                }

                if !sent_pending_repush {
                    sent_pending_repush = true;
                    for (scope, pending_ev) in stream_clone.pending_perms.pending_events() {
                        if let AgentTurnStreamEvent::PermissionRequested {
                            ref request_id, ..
                        } = pending_ev
                        {
                            if !replayed_perm_ids.contains(request_id) {
                                let env = AgentTurnStreamEnvelope {
                                    seq: cursor,
                                    timestamp_ms: now_unix_ms(),
                                    scope_tool_call_id: scope.tool_call_id,
                                    scope_session_id: scope.session_id,
                                    event: pending_ev,
                                };
                                if !send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout)
                                    .await
                                {
                                    stalled = true;
                                    break;
                                }
                            }
                        }
                    }
                    if stalled {
                        close_payload = Some(slow_consumer_close());
                        break;
                    }
                }

                if finished {
                    let (_, tail, _) = stream_clone.log.read_after(cursor);
                    for env in tail {
                        let _ =
                            send_envelope_with_stall_timeout(&sess, ch, &env, stall_timeout).await;
                    }
                    close_payload = Some(ClosePayload {
                        code: Some(0),
                        reason: Some("session_closed".into()),
                        exit_code: None,
                        signal: None,
                        sha256: None,
                    });
                    break;
                }

                tokio::select! {
                    _ = attach_cancel.cancelled() => {
                        return;
                    }
                    _ = stream_clone.log.wait_for_update(cursor) => {}
                    inbound = inbound_rx.recv() => {
                        match inbound {
                            None => break,
                            Some(frame) if frame.kind == FrameKind::Close => break,
                            Some(frame) if frame.kind == FrameKind::Data => {
                                let n = frame.payload.len() as u32;
                                handle_session_client_frame(&mgr_clone, &stream_clone, &frame.payload);
                                sess.send_credit(ch, n);
                            }
                            Some(_) => {}
                        }
                    }
                }
            }

            {
                let mut slot = stream_clone.active_attach.lock().unwrap();
                if slot.as_ref().is_some_and(|s| s.attach_id == attach_id) {
                    *slot = None;
                }
            }

            if let Some(cp) = close_payload {
                sess.send_close(ch, Some(&cp));
            }
            sess.unregister_channel(ch);
        });

        Ok(AgentSessionAttachResult {
            channel: ch,
            session_id: params.session_id,
            last_seq,
        })
    }

    /// Queries read-only ACP `session/status` (and optional `session/options`) for a registered
    /// subagent child session (`agent._worker_subagent_status`).
    pub async fn subagent_status(
        &self,
        params: WorkerSubagentStatusParams,
    ) -> Result<AgentSubagentStatusResult, RpcError> {
        let (_, harness) = self.get_profile(&params.profile_id)?;
        harness
            .subagent_status(
                &params.session_id,
                &params.child_session_id,
                params.include_options,
            )
            .await
            .map_err(|e| e.to_rpc_error())
    }

    /// Emits `AgentTurnStreamEvent::SubagentLinked` into the parent session's active turn log.
    pub fn emit_subagent_linked(
        &self,
        parent_session_id: &str,
        parent_turn_id: Option<&str>,
        tool_call_id: String,
        child_session_id: String,
        child_turn_id: Option<String>,
        role_label: Option<String>,
    ) {
        let target = {
            let map = self.inner.turns.lock().unwrap();
            parent_turn_id
                .and_then(|tid| map.get(tid))
                .filter(|t| t.session_id == parent_session_id && !t.current_state().is_terminal())
                .cloned()
                .or_else(|| {
                    map.values()
                        .find(|t| {
                            t.session_id == parent_session_id && !t.current_state().is_terminal()
                        })
                        .cloned()
                })
        };
        if let Some(parent_turn) = target {
            parent_turn.log.push(AgentTurnStreamEvent::SubagentLinked {
                tool_call_id,
                child_session_id,
                child_turn_id,
                role_label,
            });
        }
    }

    /// Cancels an active turn (`agent._worker_turn_cancel`, idempotent) and cascades cancellation
    /// to any active child subagent turns spawned under `params.session_id`.
    pub async fn turn_cancel(
        &self,
        params: WorkerTurnCancelParams,
    ) -> Result<AgentTurnCancelResult, RpcError> {
        let (target_turn, descendants) = {
            let map = self.inner.turns.lock().unwrap();
            let target = map.get(&params.turn_id).cloned();
            let mut visited_sessions = vec![params.session_id.clone()];
            let mut idx = 0;
            let mut children = Vec::new();
            while idx < visited_sessions.len() {
                let pid = visited_sessions[idx].clone();
                idx += 1;
                for candidate in map.values() {
                    if candidate.parent_session_id.as_deref() == Some(pid.as_str())
                        && !candidate.current_state().is_terminal()
                    {
                        children.push(Arc::clone(candidate));
                        if !visited_sessions.contains(&candidate.session_id) {
                            visited_sessions.push(candidate.session_id.clone());
                        }
                    }
                }
            }
            (target, children)
        };
        let Some(t) = target_turn else {
            return Ok(AgentTurnCancelResult { cancelled: false });
        };
        if t.session_id != params.session_id {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "turn `{}` does not belong to session `{}`",
                    params.turn_id, params.session_id
                ),
            ));
        }
        if t.current_state().is_terminal() {
            return Ok(AgentTurnCancelResult { cancelled: false });
        }
        t.cancel.cancel();
        for child in descendants {
            child.cancel.cancel();
        }
        Ok(AgentTurnCancelResult { cancelled: true })
    }

    /// Delivers a prompt into a running turn (`agent._worker_turn_steer`).
    ///
    /// ACP v1 has no mid-turn steer, so a running turn is superseded: it is cancelled (gracefully by
    /// the backend pool, without killing the agent process) and the replacement turn is queued on the
    /// per-session lock, so it starts as soon as the cancelled turn settles. The superseded turn
    /// reports `stop_reason = "steered"` so clients can tell it apart from a user cancel.
    pub async fn turn_steer(
        &self,
        params: WorkerTurnSteerParams,
    ) -> Result<AgentTurnSteerResult, RpcError> {
        let pending_session_id = params.session_id.clone();
        let running: Vec<Arc<ManagedTurn>> = self
            .inner
            .turns
            .lock()
            .unwrap()
            .values()
            .filter(|t| t.session_id == params.session_id && !t.current_state().is_terminal())
            .cloned()
            .collect();

        // Prefer the turn Cloud believes is running so a stale local turn is never reported.
        let target = params
            .interrupt_turn_id
            .as_deref()
            .and_then(|tid| running.iter().find(|t| t.turn_id == tid).cloned())
            .or_else(|| running.first().cloned());

        // Queue: never interrupt, just backlog the prompt behind the running turn.
        if params.delivery == AgentTurnDelivery::Queue {
            {
                let mut q = self.inner.steer_queue.lock().unwrap();
                if target.is_some() || q.contains_key(&pending_session_id) {
                    let backlog = q.entry(pending_session_id.clone()).or_default();
                    let turn_id = format!("at_{}", ulid::Ulid::new());
                    backlog.push_back(params.into_start_params(turn_id.clone()));
                    let position = backlog.len();
                    if position == 1 {
                        self.drain_steer_queue(pending_session_id.clone(), turn_id);
                    }
                    return Ok(AgentTurnSteerResult {
                        session_id: pending_session_id,
                        turn_id: None,
                        interrupted_turn_id: None,
                        mode: AgentTurnSteerMode::Queued,
                        queue_position: Some(position as u32),
                    });
                }
            }
            let turn_id = format!("at_{}", ulid::Ulid::new());
            let session_id = params.session_id.clone();
            let started = self.turn_start(params.into_start_params(turn_id)).await?;
            return Ok(AgentTurnSteerResult {
                turn_id: Some(started.turn_id),
                session_id,
                interrupted_turn_id: None,
                mode: AgentTurnSteerMode::Started,
                queue_position: None,
            });
        }

        let interrupted_turn_id = target.as_ref().map(|t| t.turn_id.clone());
        if let Some(t) = target {
            t.steered.store(true, Ordering::SeqCst);
            t.cancel.cancel();
            // Cancellation is cooperative (`session/cancel` + grace), so the per-session turn lock is
            // still held. Wait for the superseded turn to settle, otherwise the replacement below
            // would be rejected with `Busy`. The ACP backend never kills a gracefully cancelled
            // process, so the pooled session (and its native session id) stays warm.
            let grace = Duration::from_secs(self.inner.limits.read().unwrap().agent_cancel_grace_s);
            let deadline = Instant::now() + grace + Duration::from_secs(5);
            while !t.current_state().is_terminal() {
                if Instant::now() >= deadline {
                    return Err(RpcError::from_kind(
                        ErrorKind::Busy,
                        format!(
                            "turn `{}` did not settle after cancel; retry the steer",
                            t.turn_id
                        ),
                    )
                    .with_retry_after(500));
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        // Per-session turn lock makes the replacement turn wait for the cancelled one to settle.
        let turn_id = format!("at_{}", ulid::Ulid::new());
        let started = self.turn_start(params.into_start_params(turn_id)).await?;

        Ok(AgentTurnSteerResult {
            mode: if interrupted_turn_id.is_some() {
                AgentTurnSteerMode::Restarted
            } else {
                AgentTurnSteerMode::Started
            },
            turn_id: Some(started.turn_id),
            session_id: started.session_id,
            interrupted_turn_id,
            queue_position: None,
        })
    }

    // One driver per nonempty queue. The running turn holds the session lock until it settles.
    fn drain_steer_queue(&self, sid: String, mut head: String) {
        let mgr = self.clone();
        tokio::spawn(async move {
            loop {
                let guard = mgr.session_lock(&sid).lock_owned().await;
                let Some(params) = mgr
                    .inner
                    .steer_queue
                    .lock()
                    .unwrap()
                    .get(&sid)
                    .and_then(VecDeque::front)
                    .filter(|p| p.turn_id == head)
                    .cloned()
                else {
                    return;
                };
                let result = mgr.start_turn(params, Some(guard)).await;
                if let Err(err) = &result {
                    if let Some(delay) = admission_retry(err) {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
                let next = {
                    let mut q = mgr.inner.steer_queue.lock().unwrap();
                    let Some(backlog) = q.get_mut(&sid) else {
                        return;
                    };
                    if !backlog.front().is_some_and(|p| p.turn_id == head) {
                        return;
                    }
                    backlog.pop_front();
                    let next = backlog.front().map(|p| p.turn_id.clone());
                    if next.is_none() {
                        q.remove(&sid);
                    }
                    next
                };
                if let Err(err) = result {
                    mgr.emit_worker_event(WorkerEvent::AgentTurnStateChanged {
                        session_id: sid.clone(),
                        turn_id: head,
                        state: AgentTurnState::Failed,
                        stop_reason: Some(err.message),
                        last_seq: Some(0),
                    });
                }
                let Some(next) = next else { return };
                head = next;
            }
        });
    }

    /// Closes a session on the worker (`agent._worker_session_close`): cancels active turns
    /// for `session_id` and terminates any pooled ACP process.
    pub async fn session_close(
        &self,
        params: WorkerSessionCloseParams,
    ) -> Result<AgentSessionCloseResult, RpcError> {
        self.inner
            .steer_queue
            .lock()
            .unwrap()
            .remove(&params.session_id);
        let matching_turns: Vec<Arc<ManagedTurn>> = self
            .inner
            .turns
            .lock()
            .unwrap()
            .values()
            .filter(|t| t.session_id == params.session_id)
            .cloned()
            .collect();
        for t in matching_turns {
            t.cancel.cancel();
        }
        if let Some(ss) = self
            .inner
            .session_streams
            .lock()
            .unwrap()
            .remove(&params.session_id)
        {
            ss.cancel.cancel();
            ss.log.mark_finished();
        }
        self.clear_session_mcp_servers(&params.session_id);
        if let Ok((_, harness)) = self.get_profile(&params.profile_id) {
            harness.close_session(&params.session_id).await;
        }
        Ok(AgentSessionCloseResult { closed: true })
    }

    /// Direct headless turn execution used by `InboxBridge` (Phase 3): runs locally with
    /// `ApprovalMode::Policy` and returns the full untruncated `TurnOutcome`.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn_direct(
        &self,
        profile_id: &str,
        session_id: String,
        native_session_id: Option<String>,
        cwd: Option<&str>,
        prompt: Vec<AgentPromptBlock>,
        cancel: CancellationToken,
    ) -> Result<TurnOutcome, RpcError> {
        let cancelled = || HarnessError::Cancelled("inbox turn cancelled".into()).to_rpc_error();
        let (_sess_guard, _sem_permit, profile, harness, context) = loop {
            let guard = cancel
                .run_until_cancelled(self.session_lock(&session_id).lock_owned())
                .await
                .ok_or_else(cancelled)?;
            let permit = cancel
                .run_until_cancelled(self.inner.capacity.acquire())
                .await
                .ok_or_else(cancelled)?;
            let (profile, harness) = self.get_profile(profile_id)?;
            let context = Self::validate_and_resolve_context(
                &self.inner.sandbox.read().unwrap(),
                &profile,
                cwd,
                &[],
                &prompt,
                profile.max_access,
                &[],
                &[],
            )?;
            self.reject_managed_native(native_session_id.as_deref())?;
            match self
                .legacy_harness(
                    &harness,
                    &session_id,
                    &context,
                    profile.default_model.as_deref(),
                    None,
                )
                .await
            {
                Ok(runner) => break (guard, permit, profile, runner, context),
                Err(err) => {
                    let Some(delay) = admission_retry(&err) else {
                        return Err(err);
                    };
                    drop((guard, permit));
                    cancel
                        .run_until_cancelled(tokio::time::sleep(delay))
                        .await
                        .ok_or_else(cancelled)?;
                }
            }
        };
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let (resolved_cwd, extra_dirs, resolved_prompt, effective_access, env, mcp_servers) =
            context;

        let log = TurnEventLog::new(256 * 1024, 512, None);
        let sink = TurnEventLogSink::new(log, None);
        let pending = PendingPermissionRegistry::new();
        let refused = Arc::new(Mutex::new(Vec::new()));
        let permissions = CompositePermissionBroker::new(
            Arc::clone(&self.inner.sandbox),
            effective_access,
            ApprovalMode::Policy,
            DEFAULT_PERMISSION_TIMEOUT_MS,
            sink.clone(),
            pending,
            Arc::clone(&refused),
            None,
        );

        let req = TurnRequest {
            turn_id: format!("agt_{}", ulid::Ulid::new()),
            session_id,
            native_session_id,
            prompt: resolved_prompt,
            cwd: resolved_cwd,
            extra_dirs,
            model: profile.default_model.clone(),
            effort: None,
            mode: None,
            config_overrides: BTreeMap::new(),
            access: effective_access,
            env,
            mcp_servers,
            resume_replay: AgentResumeReplayMode::None,
        };

        let mut outcome = harness
            .run_turn(req, cancel, sink, permissions, HostBridges::default())
            .await
            .map_err(|e| e.to_rpc_error())?;
        outcome.refused_actions = refused.lock().unwrap().clone();
        Ok(outcome)
    }

    fn adjust_global_budget(&self, delta: isize) {
        if delta > 0 {
            self.inner
                .total_buffer_bytes
                .fetch_add(delta as usize, Ordering::Relaxed);
            self.enforce_global_buffer_budget();
        } else if delta < 0 {
            let sub = (-delta) as usize;
            let _ = self.inner.total_buffer_bytes.try_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |cur| Some(cur.saturating_sub(sub)),
            );
        }
    }

    /// Evicts oldest completed (retained) `TurnEventLog`s when total bytes exceed
    /// `worker.agent_total_event_buffer` (never evicts still-running turns).
    pub fn enforce_global_buffer_budget(&self) {
        let cap = self
            .inner
            .limits
            .read()
            .unwrap()
            .agent_total_event_buffer_bytes;
        if self.inner.total_buffer_bytes.load(Ordering::Relaxed) <= cap {
            return;
        }

        let mut completed: Vec<(Instant, Arc<TurnEventLog>)> = {
            let map = self.inner.turns.lock().unwrap();
            map.values()
                .filter_map(|t| {
                    let done_at = *t.completed_at.lock().unwrap();
                    done_at
                        .filter(|_| t.log.used_bytes() > 0)
                        .map(|at| (at, Arc::clone(&t.log)))
                })
                .collect()
        };
        completed.extend(
            self.inner
                .exec_outputs
                .lock()
                .unwrap()
                .values()
                .filter_map(|output| {
                    output
                        .completed_at
                        .filter(|_| output.log.used_bytes() > 0)
                        .map(|at| (at, output.log.clone()))
                }),
        );
        completed.sort_by_key(|(at, _)| *at);

        for (_, log) in completed {
            if self.inner.total_buffer_bytes.load(Ordering::Relaxed) <= cap {
                break;
            }
            let _ = log.clear();
        }
    }

    fn sweep_retained(&self) {
        let retention =
            Duration::from_secs(self.inner.limits.read().unwrap().agent_turn_retention_s);
        let now = Instant::now();
        if let Some(store) = self
            .inner
            .local_sessions
            .read()
            .unwrap()
            .as_ref()
            .and_then(WeakLocalSessionStore::upgrade)
        {
            store.sweep_exec_leases(now);
        }
        self.inner.exec_outputs.lock().unwrap().retain(|_, output| {
            output
                .completed_at
                .is_none_or(|at| now.saturating_duration_since(at) < retention)
        });

        {
            let mut map = self.inner.turns.lock().unwrap();
            map.retain(|_, t| {
                let done_at = *t.completed_at.lock().unwrap();
                match done_at {
                    Some(at) => now.saturating_duration_since(at) < retention,
                    None => true,
                }
            });
        }
        {
            let mut d = self.inner.turn_start_dedup.lock().unwrap();
            d.retain(|_, e| e.expires_at > now);
        }
        {
            let mut d = self.inner.fork_dedup.lock().unwrap();
            d.retain(|_, e| e.expires_at > now);
        }
    }
}

fn build_profile_map(
    profiles: &BTreeMap<String, AgentProfileConfig>,
    limits: &RuntimeLimits,
) -> BTreeMap<String, RegisteredProfile> {
    let mut out = BTreeMap::new();
    for (id, cfg) in profiles {
        if cfg.kind == "acp" {
            let harness = Arc::new(AcpHarness::new(
                id.clone(),
                cfg.clone(),
                limits.agent_idle_timeout_s,
                limits.agent_cancel_grace_s,
                limits.agent_max_image_bytes,
            ));
            out.insert(
                id.clone(),
                RegisteredProfile {
                    config: cfg.clone(),
                    harness,
                },
            );
        }
    }
    out
}

fn handle_client_frame(turn: &ManagedTurn, payload: &[u8]) {
    let frame = match serde_json::from_slice::<AgentTurnClientFrame>(payload) {
        Ok(f) => f,
        Err(e) => {
            turn.log.push(AgentTurnStreamEvent::Warning {
                message: format!("ignoring malformed client frame: {e}"),
            });
            return;
        }
    };

    match frame {
        AgentTurnClientFrame::PermissionResponse {
            request_id,
            option_id,
            allow,
            remember,
        } => {
            if let Err(warn) = turn.pending_perms.resolve_client_response(
                &request_id,
                option_id.as_deref(),
                allow,
                remember,
            ) {
                turn.log
                    .push(AgentTurnStreamEvent::Warning { message: warn });
            }
        }
        AgentTurnClientFrame::Cancel { .. } => {
            turn.cancel.cancel();
        }
        AgentTurnClientFrame::CancelSubagent { session_id, .. } => {
            let harness = Arc::clone(&turn.harness);
            let parent_sid = turn.session_id.clone();
            let log = Arc::clone(&turn.log);
            tokio::spawn(async move {
                if let Err(err) = harness.cancel_subagent(&parent_sid, &session_id).await {
                    log.push(AgentTurnStreamEvent::Warning {
                        message: format!("subagent cancel rejected for `{session_id}`: {err}"),
                    });
                }
            });
        }
    }
}

fn handle_session_client_frame(
    mgr: &HarnessManager,
    stream: &ManagedSessionStream,
    payload: &[u8],
) {
    let frame = match serde_json::from_slice::<AgentTurnClientFrame>(payload) {
        Ok(f) => f,
        Err(e) => {
            stream.log.push(AgentTurnStreamEvent::Warning {
                message: format!("ignoring malformed client frame: {e}"),
            });
            return;
        }
    };

    match frame {
        AgentTurnClientFrame::PermissionResponse {
            request_id,
            option_id,
            allow,
            remember,
        } => {
            if let Err(warn) = stream.pending_perms.resolve_client_response(
                &request_id,
                option_id.as_deref(),
                allow,
                remember,
            ) {
                stream
                    .log
                    .push(AgentTurnStreamEvent::Warning { message: warn });
            }
        }
        AgentTurnClientFrame::Cancel { .. } => {
            let matching: Vec<Arc<ManagedTurn>> = mgr
                .inner
                .turns
                .lock()
                .unwrap()
                .values()
                .filter(|t| t.session_id == stream.session_id && !t.current_state().is_terminal())
                .cloned()
                .collect();
            for t in matching {
                t.cancel.cancel();
            }
        }
        AgentTurnClientFrame::CancelSubagent { session_id, .. } => {
            let harness = Arc::clone(&stream.harness.lock().unwrap());
            let parent_sid = stream.session_id.clone();
            let log = Arc::clone(&stream.log);
            tokio::spawn(async move {
                if let Err(err) = harness.cancel_subagent(&parent_sid, &session_id).await {
                    log.push(AgentTurnStreamEvent::Warning {
                        message: format!("subagent cancel rejected for `{session_id}`: {err}"),
                    });
                }
            });
        }
    }
}

type ResolvedTurnContext = (
    PathBuf,
    Vec<PathBuf>,
    Vec<ResolvedPromptBlock>,
    AgentAccessLevel,
    BTreeMap<String, String>,
    Vec<McpServerSpec>,
);

async fn send_envelope_with_stall_timeout(
    sess: &SessionHandle,
    ch: u32,
    env: &AgentTurnStreamEnvelope,
    stall_timeout: Duration,
) -> bool {
    let Ok(bytes) = serde_json::to_vec(env) else {
        return true;
    };
    tokio::time::timeout(stall_timeout, sess.send_frame_paced(Frame::data(ch, bytes)))
        .await
        .unwrap_or_default()
}

fn slow_consumer_close() -> ClosePayload {
    ClosePayload {
        code: Some(ErrorKind::QuotaExceeded.rpc_code()),
        reason: Some("slow consumer".into()),
        exit_code: None,
        signal: None,
        sha256: None,
    }
}

/// R6 defense-in-depth validation for session-scoped dynamic MCP server specs.
pub(crate) fn validate_session_mcp_specs(
    profile: &AgentProfileConfig,
    sb: &WorkerLocalSandbox,
    servers: &[McpServerSpec],
) -> Result<(), RpcError> {
    let mut seen = std::collections::HashSet::new();
    for spec in servers {
        let name = spec.name();
        if name.trim().is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "session-scoped MCP server name must not be empty",
            ));
        }
        if !seen.insert(name) {
            return Err(RpcError::from_kind(
                ErrorKind::Conflict,
                format!("duplicate session-scoped MCP server name `{name}`"),
            ));
        }
        // Static profile MCP servers cannot be overridden by dynamic session MCPs.
        if profile.mcp_servers.contains_key(name)
            || profile.mcp_servers.values().any(|s| s.name() == name)
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!("session-scoped MCP `{name}` cannot override static profile MCP server"),
            ));
        }
        let allowlisted = profile.mcp_refs.iter().any(|r| r == name)
            || profile.allowed_session_mcp_names.iter().any(|r| r == name);
        if !allowlisted {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "session-scoped MCP `{name}` is not declared in worker profile `{}` mcp_refs or allowed_session_mcp_names",
                    profile.preset.as_deref().unwrap_or("custom")
                ),
            ));
        }
        match spec {
            McpServerSpec::Stdio {
                name,
                command,
                args,
                env: mcp_env,
            } => {
                let mut argv = Vec::with_capacity(1 + args.len());
                argv.push(command.clone());
                argv.extend(args.iter().cloned());
                if argv.iter().any(|arg| arg.contains('\0'))
                    || mcp_env.iter().any(|(key, value)| {
                        key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')
                    })
                {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        "invalid session MCP command or environment",
                    ));
                }
                sb.validate_exec(&argv)?;
                for key in mcp_env.keys() {
                    if !sb.caller_env_allowed(key) {
                        return Err(RpcError::from_kind(
                            ErrorKind::Forbidden,
                            format!(
                                "session-scoped MCP `{name}` specifies stripped environment variable `{key}`"
                            ),
                        ));
                    }
                }
            }
            McpServerSpec::Http { name, url, .. } | McpServerSpec::Sse { name, url, .. } => {
                if url.trim().is_empty() {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("session-scoped MCP `{name}` url must not be empty"),
                    ));
                }
            }
        }
    }
    Ok(())
}
