//! Unified `CloudRuntime` and `WorkerRuntime` routers implementing all `sheepcote-core`
//! inbound traits (`RpcDispatcher`, `SessionAcceptor`, `Authenticator`, `EventStreamSource`,
//! `HealthMetricsSource`) and `SessionHandler`.

use crate::audit::AuditLogger;
#[cfg(feature = "cloud")]
use crate::cloud_relay::{
    is_cloud_local_stream_method, is_cross_machine_stream_method, CloudRelay,
};
#[cfg(feature = "worker")]
use crate::harness::bridge::spawn_inbox_bridges_for_session;
#[cfg(feature = "worker")]
use crate::harness::manager::HarnessManager;
#[cfg(feature = "cloud")]
use crate::harness::{
    ForkSessionResult, WorkerProfileListParams, WorkerSessionAttachParams,
    WorkerSessionCloseParams, WorkerSessionForkParams, WorkerSubagentStatusParams,
    WorkerTurnAttachParams, WorkerTurnCancelParams, WorkerTurnGetParams, WorkerTurnStartParams,
    WorkerTurnSteerParams,
};
#[cfg(feature = "worker")]
use crate::holder::{HolderClient, HolderEnsurer};
#[cfg(feature = "worker")]
use crate::local_sessions::{exec, LocalSessionStore};
use crate::runtime_record::{verify_record_matches_os, ServiceRuntimeRecord};
#[cfg(feature = "cloud")]
use crate::security::CloudPolicyEngine;
#[cfg(feature = "worker")]
use crate::security::WorkerLocalSandbox;
#[cfg(feature = "cloud")]
use crate::services::agent::AgentService;
#[cfg(feature = "cloud")]
use crate::services::events::EventBus;
#[cfg(feature = "worker")]
use crate::services::filesystem::FilesystemService;
#[cfg(feature = "cloud")]
use crate::services::inbox::InboxService;
#[cfg(feature = "cloud")]
use crate::services::machine::{
    cloud_machine_add, cloud_machine_list, cloud_machine_remove, cloud_register_tunnel,
    spawn_via_machine_supervisor,
};
#[cfg(feature = "worker")]
use crate::services::machine::{worker_machine_exec, worker_machine_exec_stream};
#[cfg(feature = "cloud")]
use crate::services::store::StoreService;
#[cfg(feature = "cloud")]
use crate::services::system::{
    generate_random_token, handle_inspect, handle_principal_list, handle_principal_revoke,
    handle_principal_upsert, handle_status, handle_token_create,
};
use crate::services::system::{handle_hello, handle_ping, handle_reload};
#[cfg(feature = "worker")]
use crate::services::terminal::TerminalService;
#[cfg(feature = "cloud")]
use crate::services::SlidingWindowRateLimiter;
use crate::session::{
    spawn_framed_session, SessionConfig, SessionHandle, SessionHandler, SessionRegistry,
};
#[cfg(feature = "worker")]
use crate::supervisor::SupervisorClient;
use anyhow::Result;
use async_trait::async_trait;
#[cfg(feature = "cloud")]
use base64::Engine;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
#[cfg(feature = "worker")]
use serde_json::json;
use serde_json::Value;
#[cfg(feature = "cloud")]
use sheepcote_core::config::CloudConfig;
#[cfg(feature = "worker")]
use sheepcote_core::config::WorkerConfig;
#[cfg(all(feature = "worker", not(feature = "cloud")))]
use sheepcote_core::ports::TransportDialer;
#[cfg(feature = "cloud")]
use sheepcote_core::ports::{
    Authenticator, EnrollmentResult, EventReceiver, EventStreamSource, HealthMetricsSource,
    HealthSnapshot, TransportDialer,
};
use sheepcote_core::ports::{
    CallContext, ConfigReloader, PrincipalRecord, RpcDispatcher, SessionAcceptor, SessionTransport,
    TransportKind,
};
use sheepcote_proto::frame::Frame;
use sheepcote_proto::methods::*;
#[cfg(feature = "cloud")]
use sheepcote_proto::rpc::canonical_params_bytes;
#[cfg(feature = "cloud")]
use sheepcote_proto::rpc::RpcNotification;
use sheepcote_proto::rpc::{
    strip_meta, ErrorKind, ExecErrorDetails, ExecErrorReason, ExecOutcome, RpcError, RpcRequest,
    RpcResponse,
};
#[cfg(feature = "cloud")]
use sheepcote_storage::{
    sha256_hex, ActiveTerminalOwnership, BlobManager, CommandResult, IdempotencyCommit,
    StorageCommand, StorageHandle, DEFAULT_GC_GRACE_MS,
};
#[cfg(feature = "cloud")]
use std::collections::BTreeMap;
#[cfg(feature = "cloud")]
use std::collections::HashSet;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

/// Shared Supervisor-managed lifecycle state attached to `CloudRuntime` and `WorkerRuntime`.
pub(crate) struct RuntimeControlState {
    pub generation: RwLock<Option<String>>,
    pub version: RwLock<String>,
    pub managed: AtomicBool,
    pub runtime_dir: RwLock<Option<PathBuf>>,
    pub supervisor_pid: RwLock<Option<u32>>,
    pub supervisor_generation: RwLock<Option<String>>,
    pub draining: AtomicBool,
    pub drain_reason: RwLock<Option<String>>,
    pub in_flight: AtomicU32,
    pub shutdown_tx: Mutex<Option<tokio::sync::watch::Sender<bool>>>,
    #[cfg(feature = "cloud")]
    pub listener_health: RwLock<BTreeMap<String, bool>>,
    #[cfg(feature = "worker")]
    pub holder_status: RwLock<Option<String>>,
}

impl RuntimeControlState {
    pub fn new() -> Self {
        Self {
            generation: RwLock::new(None),
            version: RwLock::new(env!("CARGO_PKG_VERSION").to_string()),
            managed: AtomicBool::new(false),
            runtime_dir: RwLock::new(None),
            supervisor_pid: RwLock::new(None),
            supervisor_generation: RwLock::new(None),
            draining: AtomicBool::new(false),
            drain_reason: RwLock::new(None),
            in_flight: AtomicU32::new(0),
            shutdown_tx: Mutex::new(None),
            #[cfg(feature = "cloud")]
            listener_health: RwLock::new(BTreeMap::new()),
            #[cfg(feature = "worker")]
            holder_status: RwLock::new(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn configure(
        &self,
        runtime_dir: PathBuf,
        generation: String,
        version: String,
        managed: bool,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    ) {
        *self.runtime_dir.write().unwrap() = Some(runtime_dir);
        *self.generation.write().unwrap() = Some(generation);
        *self.version.write().unwrap() = version;
        self.managed.store(managed, AtomicOrdering::Release);
        *self.supervisor_pid.write().unwrap() = supervisor_pid;
        *self.supervisor_generation.write().unwrap() = supervisor_generation;
        if let Some(tx) = shutdown_tx {
            *self.shutdown_tx.lock().unwrap() = Some(tx);
        }
    }

    /// Strictly verifies that `system.drain`, `system.resume`, or `system.shutdown` originates
    /// from the verified local Supervisor over `LocalTransport` (§4, §4.1).
    pub fn verify_supervisor_caller(
        &self,
        ctx: &CallContext,
        req_sup_gen: Option<&str>,
    ) -> Result<(), RpcError> {
        if ctx.transport_kind != TransportKind::Local {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "lifecycle control methods are restricted to local Supervisor transport",
            ));
        }
        let caller_pid = ctx.peer_pid.ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::Forbidden,
                "lifecycle control requires OS-verified local peer PID",
            )
        })?;

        if let Some(ref rdir) = *self.runtime_dir.read().unwrap() {
            let sup_rec = ServiceRuntimeRecord::read_from(rdir, "supervisor")
                .ok()
                .flatten()
                .ok_or_else(|| {
                    RpcError::from_kind(
                        ErrorKind::Forbidden,
                        "no active supervisor.json record found for caller verification",
                    )
                })?;
            if sup_rec.pid != caller_pid || !verify_record_matches_os(&sup_rec) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!(
                        "peer pid {caller_pid} does not match verified local Supervisor pid {}",
                        sup_rec.pid
                    ),
                ));
            }
            match req_sup_gen {
                Some(expected_gen) if expected_gen == sup_rec.generation => {}
                _ => {
                    return Err(RpcError::from_kind(
                        ErrorKind::Forbidden,
                        "missing or mismatched supervisor_generation",
                    ));
                }
            }
            return Ok(());
        }

        // Fallback when configured directly in tests without runtime_dir
        if let Some(expected_pid) = *self.supervisor_pid.read().unwrap() {
            if caller_pid != expected_pid {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "peer pid does not match configured Supervisor pid",
                ));
            }
            if let (Some(req_g), Some(exp_g)) = (
                req_sup_gen,
                self.supervisor_generation.read().unwrap().as_deref(),
            ) {
                if req_g != exp_g {
                    return Err(RpcError::from_kind(
                        ErrorKind::Forbidden,
                        "supervisor_generation mismatch",
                    ));
                }
            }
            return Ok(());
        }

        Err(RpcError::from_kind(
            ErrorKind::Forbidden,
            "service is not supervised; refusing lifecycle control without verified Supervisor",
        ))
    }

    pub fn trigger_shutdown(&self) {
        if let Some(ref tx) = *self.shutdown_tx.lock().unwrap() {
            let _ = tx.send(true);
        }
    }

    pub fn close_reason_for_shutdown(&self, shutdown_reason: Option<&str>) -> &'static str {
        let drain_reason = self.drain_reason.read().unwrap().clone();
        normalize_close_reason(drain_reason.as_deref(), shutdown_reason)
    }
}

fn normalize_close_reason(
    drain_reason: Option<&str>,
    shutdown_reason: Option<&str>,
) -> &'static str {
    let raw = drain_reason.or(shutdown_reason).unwrap_or("");
    match raw {
        "upgrade" | "draining_for_upgrade" | "update" => "draining_for_upgrade",
        "user_stopped" | "shutdown" | "stop" | "supervisor_stop" => "user_stopped",
        _ if drain_reason.is_some() => "draining_for_upgrade",
        _ => "user_stopped",
    }
}

struct InFlightGuard<'a>(&'a AtomicU32);
impl<'a> InFlightGuard<'a> {
    fn enter(counter: &'a AtomicU32) -> Self {
        counter.fetch_add(1, AtomicOrdering::AcqRel);
        Self(counter)
    }
}
impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::AcqRel);
    }
}

#[cfg(feature = "cloud")]
const CLOUD_IDEMPOTENT_METHODS: &[&str] = &[
    "inbox.send",
    "store.put",
    "store.delete",
    "agent.register",
    "agent.session_open",
    "agent.session_fork",
    "agent.turn_start",
    "machine.add",
];

#[cfg(all(test, unix, feature = "cloud", feature = "worker"))]
mod exec_tests;

// Private tunnel envelope. Never serialize the authenticated principal's credentials.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecForward {
    client: u64,
    principal: String,
    owner: String,
    methods: Vec<String>,
    profiles: Option<Vec<String>>,
    params: Value,
}

fn exec_machine(req: &RpcRequest) -> Option<&str> {
    let target = match req.method.as_str() {
        "agent.exec.capabilities" | "agent.exec.control_acquire" => &req.params,
        _ => &req.params["scope"],
    };
    target["machine_id"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
}

// Never turn an uncertain delivery into evidence that the operation did not start.
fn exec_unknown(req: &RpcRequest, reason: ExecErrorReason) -> ExecErrorDetails {
    let id = |key: &str| {
        req.params
            .get(key)
            .and_then(|v| ExecId::deserialize(v).ok())
    };
    ExecErrorDetails {
        reason,
        outcome: ExecOutcome::Unknown,
        operation_id: id("operation_id"),
        target_start_id: id("target_start_id"),
    }
}

fn exec_rejected(req: RpcRequest, reason: ExecErrorReason, hint: &str) -> RpcResponse {
    let details = exec_unknown(&req, reason);
    RpcResponse::err(Some(req.id), details.into_rpc_error(hint))
}

fn exec_unsupported(req: RpcRequest) -> RpcResponse {
    exec_rejected(
        req,
        ExecErrorReason::Unsupported,
        "turn_execution_v1 is not enabled",
    )
}

fn parse_params<T: DeserializeOwned>(params: &Value) -> Result<T, RpcError> {
    let clean = strip_meta(params);
    serde_json::from_value(clean)
        .map_err(|e| RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid params: {e}")))
}

fn ok_json<T: Serialize>(id: sheepcote_proto::rpc::RpcId, val: T) -> RpcResponse {
    match serde_json::to_value(val) {
        Ok(v) => RpcResponse::ok(id, v),
        Err(e) => RpcResponse::err(
            Some(id),
            RpcError::from_kind(ErrorKind::Internal, format!("serialize response: {e}")),
        ),
    }
}

fn bind_command_session(
    params: &mut AgentCommandListParams,
    rec: AgentSessionRecord,
) -> Result<(), RpcError> {
    if params
        .machine
        .as_ref()
        .is_some_and(|m| m != &rec.machine_id)
        || params
            .profile_id
            .as_ref()
            .is_some_and(|p| p != &rec.profile_id)
        || (params.cwd.is_some() && params.cwd != rec.cwd)
    {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            "machine, profile_id and cwd must match the requested session",
        ));
    }
    params.machine = Some(rec.machine_id);
    params.profile_id = Some(rec.profile_id);
    params.cwd = rec.cwd;
    Ok(())
}

/// Builds the Worker-side steer payload from the OpenRPC params plus the session record.
#[cfg(feature = "worker")]
fn worker_turn_steer_params(
    p: &AgentTurnSteerParams,
    rec: &AgentSessionRecord,
    ctx: &CallContext,
) -> crate::harness::WorkerTurnSteerParams {
    crate::harness::WorkerTurnSteerParams {
        interrupt_turn_id: rec.active_turn_id.clone(),
        delivery: p.delivery,
        session_id: rec.session_id.clone(),
        profile_id: rec.profile_id.clone(),
        native_session_id: rec.native_session_id.clone(),
        cwd: rec.cwd.clone(),
        extra_dirs: rec.extra_dirs.clone(),
        prompt: p.prompt.clone(),
        model: p.model.clone().or_else(|| rec.model.clone()),
        effort: p.effort.clone(),
        mode: p.mode.clone(),
        config_overrides: p.config_overrides.clone(),
        access: p.access.unwrap_or(rec.access),
        approval_mode: p.approval_mode,
        permission_timeout_ms: p.permission_timeout_ms,
        mcp_servers: Vec::new(),
        session_mcp_servers: Vec::new(),
        principal_id: Some(ctx.principal.id.clone()),
        idempotency_key: None,
        parent_session_id: rec.parent_session_id.clone(),
        parent_turn_id: rec.parent_turn_id.clone(),
        parent_tool_call_id: rec.parent_tool_call_id.clone(),
        role_label: rec.role_label.clone(),
    }
}

/// RAII guard removing an active in-memory `in_progress` idempotency lock on drop.
#[cfg(feature = "cloud")]
struct InProgressIdemGuard {
    set: Arc<Mutex<HashSet<(String, String, String)>>>,
    key: (String, String, String),
}

#[cfg(feature = "cloud")]
impl Drop for InProgressIdemGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.key);
    }
}

/// Maximum number of recent forwarded RPC latency samples retained in memory.
#[cfg(feature = "cloud")]
const MAX_FORWARD_LATENCIES: usize = 4096;

// ============================================================================
// CloudRuntime
// ============================================================================

#[cfg(feature = "cloud")]
struct CloudLifecycleGuard {
    relay: CloudRelay,
    registry: SessionRegistry,
    bg_aborts: Mutex<Vec<tokio::task::AbortHandle>>,
}

#[cfg(feature = "cloud")]
impl CloudLifecycleGuard {
    fn shutdown_all(&self) {
        for h in self.bg_aborts.lock().unwrap().drain(..) {
            h.abort();
        }
        self.relay.shutdown();
        self.registry.close_all();
    }
}

#[cfg(feature = "cloud")]
impl Drop for CloudLifecycleGuard {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

#[cfg(feature = "cloud")]
struct WeakCloudSessionHandler(Weak<CloudRuntime>);

#[cfg(feature = "cloud")]
#[async_trait]
impl SessionHandler for WeakCloudSessionHandler {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        match self.0.upgrade() {
            Some(cloud) => cloud.handle_request(session, req).await,
            None => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::Unavailable, "cloud shutting down"),
            ),
        }
    }

    async fn handle_notification(&self, session: SessionHandle, notif: RpcNotification) {
        if let Some(cloud) = self.0.upgrade() {
            cloud.handle_notification(session, notif).await;
        }
    }

    async fn intercept_channel_frame(
        &self,
        session: &SessionHandle,
        frame: Frame,
    ) -> Option<Frame> {
        self.0
            .upgrade()
            .and_then(|cloud| cloud.relay.intercept_frame(session, frame))
    }

    async fn on_session_closed(&self, conn_id: u64, principal_id: &str) {
        if let Some(cloud) = self.0.upgrade() {
            cloud.on_session_closed(conn_id, principal_id).await;
        }
    }
}

/// Authoritative Cloud runtime assembling storage, blobs, relay, policy, audit, and 8 services.
#[cfg(feature = "cloud")]
#[derive(Clone)]
pub struct CloudRuntime {
    pub config: Arc<RwLock<CloudConfig>>,
    pub storage: StorageHandle,
    pub blobs: BlobManager,
    pub relay: CloudRelay,
    pub registry: SessionRegistry,
    pub events: EventBus,
    pub agents: AgentService,
    pub store: StoreService,
    pub inbox: InboxService,
    pub policy: CloudPolicyEngine,
    pub audit: AuditLogger,
    dialer: Arc<RwLock<Option<Arc<dyn TransportDialer>>>>,
    reloader: Arc<RwLock<Option<Arc<dyn ConfigReloader>>>>,
    in_progress_idem: Arc<Mutex<HashSet<(String, String, String)>>>,
    rpc_rate: Arc<Mutex<SlidingWindowRateLimiter>>,
    started_at: Instant,
    forward_latencies_us: Arc<Mutex<VecDeque<u64>>>,
    self_weak: Arc<RwLock<Weak<CloudRuntime>>>,
    lifecycle: Arc<CloudLifecycleGuard>,
    control: Arc<RuntimeControlState>,
}

#[cfg(feature = "cloud")]
impl CloudRuntime {
    /// Initializes a Cloud runtime from `CloudConfig`, runs bootstrap principals if DB empty,
    /// and starts background maintenance tasks (1s leases, 15s heartbeats, 60s expiry/GC, 15m scan).
    pub async fn start(
        cfg: CloudConfig,
        dialer: Option<Arc<dyn TransportDialer>>,
        reloader: Option<Arc<dyn ConfigReloader>>,
    ) -> Result<Arc<Self>> {
        cfg.validate()?;
        let storage = StorageHandle::open(&cfg.state_dir, cfg.group_commit_max_batch)?;
        let blobs = BlobManager::new(storage.clone());
        let relay = CloudRelay::new(cfg.global_relay_buffer_limit_bytes()?);
        let registry = SessionRegistry::new();
        let events = EventBus::new(storage.clone(), cfg.event_bus_ring_capacity);
        let agents = AgentService::new(
            storage.clone(),
            events.clone(),
            cfg.agent_heartbeat_timeout_s,
        );
        let store = StoreService::new(
            storage.clone(),
            blobs.clone(),
            events.clone(),
            cfg.store_tombstone_retention_days,
            cfg.max_blob_size_bytes()?,
            cfg.total_blobs_quota_bytes()?,
        );
        let inbox = InboxService::new(storage.clone(), agents.clone(), events.clone(), &cfg);
        let audit = AuditLogger::spawn(&cfg.state_dir, "cloud");

        // Bootstrap principals ONLY on first start when redb::principals is empty
        if !cfg.bootstrap_principals.is_empty() {
            let records: Vec<PrincipalRecord> = cfg
                .bootstrap_principals
                .iter()
                .cloned()
                .map(PrincipalRecord::from)
                .collect();
            let _ = storage
                .execute(StorageCommand::BootstrapPrincipals { records })
                .await;
        }

        let lifecycle = Arc::new(CloudLifecycleGuard {
            relay: relay.clone(),
            registry: registry.clone(),
            bg_aborts: Mutex::new(Vec::new()),
        });
        let cloud = Arc::new(Self {
            config: Arc::new(RwLock::new(cfg.clone())),
            storage,
            blobs,
            relay,
            registry,
            events,
            agents,
            store,
            inbox,
            policy: CloudPolicyEngine::new(),
            audit,
            dialer: Arc::new(RwLock::new(dialer.clone())),
            reloader: Arc::new(RwLock::new(reloader)),
            in_progress_idem: Arc::new(Mutex::new(HashSet::new())),
            rpc_rate: Arc::new(Mutex::new(SlidingWindowRateLimiter::default())),
            started_at: Instant::now(),
            forward_latencies_us: Arc::new(Mutex::new(VecDeque::new())),
            self_weak: Arc::new(RwLock::new(Weak::new())),
            lifecycle,
            control: Arc::new(RuntimeControlState::new()),
        });
        *cloud.self_weak.write().unwrap() = Arc::downgrade(&cloud);

        // Start persisted `--via` machine supervisors if a dialer is configured
        if let Some(d) = dialer {
            if let Ok(machines) = cloud.storage.list_machines() {
                for m in machines {
                    spawn_via_machine_supervisor(
                        m,
                        cloud.storage.clone(),
                        cloud.relay.clone(),
                        Arc::clone(&d),
                        cloud.weak_session_handler(),
                        cloud.registry.clone(),
                        cloud.events.clone(),
                        cloud.agents.clone(),
                    );
                }
            }
        }

        // Background maintenance loops
        cloud.spawn_background_tasks();
        Ok(cloud)
    }

    fn weak_session_handler(&self) -> Arc<dyn SessionHandler> {
        Arc::new(WeakCloudSessionHandler(
            self.self_weak.read().unwrap().clone(),
        ))
    }

    /// Configures Supervisor-managed lifecycle metadata, identity verification, and shutdown channel.
    pub fn configure_managed(
        &self,
        runtime_dir: PathBuf,
        generation: String,
        version: String,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    ) {
        self.control.configure(
            runtime_dir,
            generation,
            version,
            true,
            supervisor_pid,
            supervisor_generation,
            shutdown_tx,
        );
    }

    /// Updates reported listener health (`local`, `http`, `ssh`, `herdr`).
    /// Any configured listener reporting `false` marks Cloud not ready (§5.1).
    pub fn set_listener_health(&self, name: impl Into<String>, healthy: bool) {
        self.control
            .listener_health
            .write()
            .unwrap()
            .insert(name.into(), healthy);
    }

    pub fn is_ready(&self) -> bool {
        let map = self.control.listener_health.read().unwrap();
        map.values().all(|&ok| ok)
    }

    pub fn is_draining(&self) -> bool {
        self.control.draining.load(AtomicOrdering::Acquire)
    }

    /// Gracefully stops background loops, relay tunnels, and active client sessions.
    pub fn shutdown(&self) {
        self.lifecycle.shutdown_all();
    }

    pub fn set_reloader(&self, reloader: Arc<dyn ConfigReloader>) {
        *self.reloader.write().unwrap() = Some(reloader);
    }

    pub fn set_dialer(&self, dialer: Arc<dyn TransportDialer>) {
        *self.dialer.write().unwrap() = Some(dialer);
    }

    pub fn forward_latencies_us(&self) -> Vec<u64> {
        self.forward_latencies_us
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect()
    }

    fn record_forward_latency(&self, dur: Duration) {
        let mut q = self.forward_latencies_us.lock().unwrap();
        if q.len() >= MAX_FORWARD_LATENCIES {
            q.pop_front();
        }
        q.push_back(dur.as_micros() as u64);
    }

    /// Applies hot-reloaded Cloud quotas/parameters (never overwrites `redb::principals`).
    pub fn apply_reloaded_config(&self, new_cfg: CloudConfig) -> Result<Vec<String>> {
        new_cfg.validate()?;
        let relay_limit = new_cfg.global_relay_buffer_limit_bytes()?;
        let max_blob = new_cfg.max_blob_size_bytes()?;
        let total_quota = new_cfg.total_blobs_quota_bytes()?;
        self.relay.update_global_limit(relay_limit);
        self.agents
            .update_heartbeat_timeout_s(new_cfg.agent_heartbeat_timeout_s);
        self.store.update_quotas(
            max_blob,
            total_quota,
            new_cfg.store_tombstone_retention_days,
        );
        self.inbox.update_config(&new_cfg);
        *self.config.write().unwrap() = new_cfg;
        Ok(vec![
            "cloud.global_relay_buffer_limit".into(),
            "cloud.agent_heartbeat_timeout_s".into(),
            "cloud.max_blob_size".into(),
            "cloud.total_blobs_quota".into(),
            "cloud.inbox_*".into(),
            "cloud.rpc_rate_limit_per_principal_min".into(),
        ])
    }

    fn spawn_background_tasks(self: &Arc<Self>) {
        let mut aborts = self.lifecycle.bg_aborts.lock().unwrap();

        // 1s lease expiry sweeper (holds Weak<CloudRuntime> so dropping Cloud drops StorageHandle immediately)
        let cloud_1s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(cloud) = cloud_1s.upgrade() else {
                        break;
                    };
                    cloud.inbox.sweep_expired_leases().await;
                }
            })
            .abort_handle(),
        );

        // 15s agent heartbeat timeout sweeper
        let cloud_15s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(15));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(cloud) = cloud_15s.upgrade() else {
                        break;
                    };
                    cloud.agents.sweep_stale_heartbeats();
                }
            })
            .abort_handle(),
        );

        // 60s periodic maintenance + GC Phase 2
        let cloud_60s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(60));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(cloud) = cloud_60s.upgrade() else {
                        break;
                    };
                    let now = cloud.storage.now_ms();
                    let (arch_ms, closed_sess_ms) = {
                        let c = cloud.config.read().unwrap();
                        (
                            c.inbox_archive_retention_days.saturating_mul(86_400_000),
                            c.agent_closed_session_retention_days
                                .saturating_mul(86_400_000),
                        )
                    };
                    if let Ok(stale_tmps) = cloud
                        .storage
                        .sweep_periodic_maintenance_with_agent_retention(
                            now,
                            arch_ms,
                            closed_sess_ms,
                        )
                        .await
                    {
                        for p in stale_tmps {
                            let _ = tokio::fs::remove_file(p).await;
                        }
                    }
                    let _ = cloud
                        .blobs
                        .gc_reclaim_expired(now, DEFAULT_GC_GRACE_MS)
                        .await;
                }
            })
            .abort_handle(),
        );

        // 15m disk blob GC Phase 1 scan
        let cloud_15m = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(15 * 60));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(cloud) = cloud_15m.upgrade() else {
                        break;
                    };
                    let now = cloud.storage.now_ms();
                    let _ = cloud.blobs.gc_scan_disk_blobs(now).await;
                }
            })
            .abort_handle(),
        );
    }

    async fn dispatch_inner(
        self: &Arc<Self>,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        mut req: RpcRequest,
    ) -> RpcResponse {
        if let Err(err) = req.validate() {
            return RpcResponse::err(Some(req.id), err);
        }

        // Extract `params._meta`, ensure trace_id exists
        let meta = match req.extract_meta() {
            Ok(m) => m,
            Err(err) => return RpcResponse::err(Some(req.id), err),
        };
        let trace_id = meta
            .as_ref()
            .and_then(|m| m.trace_id.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| ulid::Ulid::new().to_string());
        req.ensure_trace_id(&trace_id);

        // Policy ACL check
        if let Err(err) = self
            .policy
            .check_method_allowed(&ctx.principal, &req.method)
        {
            self.audit.record(
                &ctx.principal.id,
                &req.method,
                None,
                Some(&trace_id),
                "denied",
                Some(err.kind().as_str()),
                None,
            );
            if req.method.starts_with("agent.exec.") {
                return exec_rejected(
                    req,
                    ExecErrorReason::AccessDenied,
                    "execution method not authorized",
                );
            }
            return RpcResponse::err(Some(req.id), err);
        }

        // Per-principal RPC rate limit (exempt system.ping & system.hello)
        if !matches!(req.method.as_str(), "system.ping" | "system.hello") {
            let limit = self.config.read().unwrap().rpc_rate_limit_per_principal_min;
            if let Err(retry_ms) = self
                .rpc_rate
                .lock()
                .unwrap()
                .check_and_record(&ctx.principal.id, limit)
            {
                let err = RpcError::from_kind(
                    ErrorKind::RateLimited,
                    "per-principal RPC rate limit exceeded",
                )
                .with_retry_after(retry_ms);
                let err = if req.method.starts_with("agent.exec.") {
                    err.with_details(serde_json::json!(exec_unknown(
                        &req,
                        ExecErrorReason::Capacity
                    )))
                } else {
                    err
                };
                self.audit.record(
                    &ctx.principal.id,
                    &req.method,
                    None,
                    Some(&trace_id),
                    "rate_limited",
                    Some("rate_limited"),
                    None,
                );
                return RpcResponse::err(Some(req.id), err);
            }
        }

        // Reject streaming methods on non-framed connections (e.g. POST /v1/rpc)
        if !ctx.is_framed
            && (is_cross_machine_stream_method(&req.method)
                || is_cloud_local_stream_method(&req.method)
                || req.method == "agent.turn_attach"
                || req.method == "agent.session_attach")
        {
            return RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(
                    ErrorKind::UnsupportedMode,
                    format!(
                        "streaming method `{}` requires a framed connection",
                        req.method
                    ),
                ),
            );
        }

        // Prepare Cloud authoritative write idempotency (in-memory `in_progress` Busy lock + 24h redb commit)
        let mut _idem_guard: Option<InProgressIdemGuard> = None;
        let idem_commit: Option<IdempotencyCommit> =
            if CLOUD_IDEMPOTENT_METHODS.contains(&req.method.as_str()) {
                if let Some(idem_key) = meta
                    .as_ref()
                    .and_then(|m| m.idempotency_key.clone())
                    .filter(|k| !k.is_empty())
                {
                    let lock_key = (
                        ctx.principal.id.clone(),
                        req.method.clone(),
                        idem_key.clone(),
                    );
                    {
                        let mut set = self.in_progress_idem.lock().unwrap();
                        if !set.insert(lock_key.clone()) {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Busy,
                                    "idempotency_key is currently in_progress",
                                )
                                .with_retry_after(100),
                            );
                        }
                    }
                    _idem_guard = Some(InProgressIdemGuard {
                        set: Arc::clone(&self.in_progress_idem),
                        key: lock_key,
                    });

                    let params_hash = sha256_hex(&canonical_params_bytes(&req.params));
                    let ttl_ms = self
                        .config
                        .read()
                        .unwrap()
                        .idempotency_ttl_hours
                        .saturating_mul(3_600_000);
                    Some(IdempotencyCommit {
                        principal_id: ctx.principal.id.clone(),
                        method: req.method.clone(),
                        key: idem_key,
                        params_hash,
                        expires_at_ms: self.storage.now_ms().saturating_add(ttl_ms),
                    })
                } else {
                    None
                }
            } else {
                None
            };

        let method = req.method.clone();
        if self.is_draining()
            && matches!(
                method.as_str(),
                "agent.exec.session_open" | "agent.exec.start"
            )
        {
            // Cloud cannot distinguish a retry from new work; keep Worker queries and Stop available.
            return exec_rejected(req, ExecErrorReason::Capacity, "cloud is draining");
        }
        // Reject new mutating work while Cloud is draining (§7.2); allow control, cancellation, approvals, read-only status
        if self.is_draining()
            && matches!(
                method.as_str(),
                "inbox.send"
                    | "store.put"
                    | "store.delete"
                    | "store.stream_put_begin"
                    | "agent.register"
                    | "agent.session_open"
                    | "agent.session_fork"
                    | "agent.turn_start"
                    | "machine.add"
                    | "machine.remove"
                    | "terminal.run"
                    | "filesystem.write"
                    | "filesystem.edit"
                    | "filesystem.upload_begin"
                    | "machine.exec"
                    | "machine.exec_stream"
            )
        {
            return RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(
                    ErrorKind::Unavailable,
                    "cloud is draining and not accepting new work",
                ),
            );
        }
        let _in_flight = if !matches!(
            method.as_str(),
            "system.ping" | "system.status" | "system.drain" | "system.resume" | "system.shutdown"
        ) {
            Some(InFlightGuard::enter(&self.control.in_flight))
        } else {
            None
        };
        let target_machine_opt = if method.starts_with("agent.exec.") {
            exec_machine(&req)
        } else {
            req.params.get("machine").and_then(Value::as_str)
        }
        .map(str::to_owned);

        let resp = match method.as_str() {
            // ---- system ----
            "system.hello" => match parse_params::<HelloParams>(&req.params) {
                Ok(p) => ok_json(req.id, handle_hello(session, p, self.events.epoch_id())),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.ping" => ok_json(req.id, handle_ping(self.storage.now_ms())),
            "rpc.discover" => RpcResponse::ok(req.id, sheepcote_proto::generate_openrpc_document()),
            "system.status" => {
                let mut st = handle_status(
                    "cloud",
                    self.started_at,
                    &self.registry,
                    &self.relay,
                    &self.storage,
                );
                st.version = Some(self.control.version.read().unwrap().clone());
                st.generation = self.control.generation.read().unwrap().clone();
                st.managed = Some(self.control.managed.load(AtomicOrdering::Acquire));
                let listeners = self.control.listener_health.read().unwrap().clone();
                let ready = listeners.values().all(|&ok| ok);
                st.ready = Some(ready);
                st.draining = Some(self.is_draining());
                st.degraded = Some(!ready);
                st.local_route_ready = Some(self.relay.is_machine_online("local"));
                if !listeners.is_empty() {
                    st.listener_health = Some(listeners);
                }
                ok_json(req.id, st)
            }
            "system.drain" => match parse_params::<DrainParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(true, AtomicOrdering::Release);
                        *self.control.drain_reason.write().unwrap() = p.reason.clone();
                        self.events.publish(
                            EventPayload::SystemDraining {
                                reason: p.reason.clone(),
                                draining: true,
                            },
                            Some(trace_id.clone()),
                        );
                        let active_reqs = self.control.in_flight.load(AtomicOrdering::Acquire);
                        let blocking = if active_reqs > 0 {
                            vec![format!("{active_reqs} in-flight cloud requests")]
                        } else {
                            Vec::new()
                        };
                        ok_json(
                            req.id,
                            DrainResult {
                                draining: true,
                                drained: active_reqs == 0,
                                active_requests: active_reqs,
                                active_agent_turns: 0,
                                pending_approvals: 0,
                                active_transfers: 0,
                                blocking_reasons: blocking,
                            },
                        )
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.resume" => match parse_params::<ResumeParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(false, AtomicOrdering::Release);
                        *self.control.drain_reason.write().unwrap() = None;
                        self.events.publish(
                            EventPayload::SystemDraining {
                                reason: None,
                                draining: false,
                            },
                            Some(trace_id.clone()),
                        );
                        ok_json(
                            req.id,
                            ResumeResult {
                                resumed: true,
                                draining: false,
                            },
                        )
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.shutdown" => match parse_params::<ShutdownParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(true, AtomicOrdering::Release);
                        let reason = p.reason.as_deref().unwrap_or("maintenance");
                        self.registry.broadcast_maintenance(reason);
                        let close_reason =
                            self.control.close_reason_for_shutdown(p.reason.as_deref());
                        self.registry
                            .close_all_with_reason(close_reason, Some(ctx.conn_id));
                        self.control.trigger_shutdown();
                        ok_json(req.id, ShutdownResult { accepted: true })
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.reload" => match parse_params::<ReloadParams>(&req.params) {
                Ok(p) => {
                    if let Some(ref sup_gen) = p.supervisor_generation {
                        if let Err(e) = self.control.verify_supervisor_caller(ctx, Some(sup_gen)) {
                            return RpcResponse::err(Some(req.id), e);
                        }
                    }
                    let rel = self.reloader.read().unwrap().clone();
                    match handle_reload(rel.as_ref()).await {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.inspect" => {
                match handle_inspect(&self.registry, &self.relay, &self.storage, &self.blobs).await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "system.principal_upsert" => match parse_params(&req.params) {
                Ok(p) => match handle_principal_upsert(&self.storage, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.principal_revoke" => match parse_params(&req.params) {
                Ok(p) => match handle_principal_revoke(&self.storage, &self.registry, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.principal_list" => match parse_params(&req.params) {
                Ok(p) => ok_json(req.id, handle_principal_list(&self.storage, p)),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.token_create" => match parse_params(&req.params) {
                Ok(p) => match handle_token_create(&self.storage, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- store (Cloud authoritative) ----
            "store.list" => match parse_params(&req.params) {
                Ok(p) => match self.store.list(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "store.get" => match parse_params(&req.params) {
                Ok(p) => match self.store.get(&ctx.principal, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "store.put" => match parse_params(&req.params) {
                Ok(p) => match self
                    .store
                    .put(&ctx.principal, p, idem_commit, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "store.delete" => match parse_params(&req.params) {
                Ok(p) => match self
                    .store
                    .delete(&ctx.principal, p, idem_commit, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "store.stream_put_begin" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.store.stream_put_begin(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "store.stream_put_finish" => match parse_params(&req.params) {
                Ok(p) => match self
                    .store
                    .stream_put_finish(p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "store.stream_put_abort" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.store.stream_put_abort(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "store.stream_get_begin" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.store.stream_get_begin(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "store.stream_get_abort" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.store.stream_get_abort(s, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },

            m if m.starts_with("agent.exec.") => self.forward_execution(session, ctx, req).await,
            // ---- agent (Cloud authoritative) ----
            "agent.register" => match parse_params(&req.params) {
                Ok(p) => match self
                    .agents
                    .register(
                        &ctx.principal,
                        ctx.conn_id,
                        p,
                        idem_commit,
                        Some(trace_id.clone()),
                    )
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.unregister" => match parse_params(&req.params) {
                Ok(p) => match self
                    .agents
                    .unregister(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.heartbeat" => match parse_params(&req.params) {
                Ok(p) => match self.agents.heartbeat(
                    &ctx.principal,
                    ctx.conn_id,
                    p,
                    Some(trace_id.clone()),
                ) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.get" => match parse_params(&req.params) {
                Ok(p) => match self.agents.get(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.list" => match parse_params(&req.params) {
                Ok(p) => ok_json(req.id, self.agents.list(&ctx.principal, p)),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.profile_list" => match parse_params::<AgentProfileListParams>(&req.params) {
                Ok(p) => self.handle_agent_profile_list(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.command_list" => match parse_params::<AgentCommandListParams>(&req.params) {
                Ok(p) => self.handle_agent_command_list(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.command_read" => match parse_params::<AgentCommandReadParams>(&req.params) {
                Ok(p) => self.handle_agent_command_read(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_open" => match parse_params::<AgentSessionOpenParams>(&req.params) {
                Ok(p) => {
                    if !p.mcp_servers.is_empty()
                        && ctx.transport_kind != TransportKind::Local
                        && !ctx.principal.is_admin()
                    {
                        return RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::Forbidden,
                                "session-scoped mcp_servers are restricted to trusted local IPC or admin callers",
                            ),
                        );
                    }
                    if let Err(e) = self
                        .policy
                        .check_agent_profile_allowed(&ctx.principal, &p.profile_id)
                    {
                        return RpcResponse::err(Some(req.id), e);
                    }
                    let machine_id = match self.resolve_target_machine_with_selector(
                        &ctx.principal,
                        p.machine.as_deref(),
                        p.machine_selector.as_ref(),
                    ) {
                        Ok(m) => m,
                        Err(e) => return RpcResponse::err(Some(req.id), e),
                    };
                    match self
                        .agents
                        .session_open(
                            &ctx.principal,
                            machine_id,
                            p,
                            idem_commit,
                            Some(trace_id.clone()),
                        )
                        .await
                    {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_fork" => match parse_params::<AgentSessionForkParams>(&req.params) {
                Ok(p) => {
                    self.handle_agent_session_fork(
                        ctx,
                        req.id,
                        p,
                        idem_commit,
                        Some(trace_id.clone()),
                    )
                    .await
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_get" => match parse_params(&req.params) {
                Ok(p) => match self.agents.session_get(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_list" => match parse_params(&req.params) {
                Ok(p) => match self.agents.session_list(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_close" => match parse_params::<AgentSessionCloseParams>(&req.params) {
                Ok(p) => {
                    self.handle_agent_session_close(ctx, req.id, p, Some(trace_id.clone()))
                        .await
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_start" => match parse_params::<AgentTurnStartParams>(&req.params) {
                Ok(p) => {
                    self.handle_agent_turn_start(ctx, req.id, p, idem_commit)
                        .await
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_get" => match parse_params::<AgentTurnGetParams>(&req.params) {
                Ok(p) => self.handle_agent_turn_get(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_attach" => {
                match (session, parse_params::<AgentTurnAttachParams>(&req.params)) {
                    (Some(s), Ok(p)) => self.handle_agent_turn_attach(s, ctx, req.id, p).await,
                    (None, _) => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::UnsupportedMode,
                            "streaming method `agent.turn_attach` requires a framed connection",
                        ),
                    ),
                    (_, Err(e)) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.session_attach" => {
                match (
                    session,
                    parse_params::<AgentSessionAttachParams>(&req.params),
                ) {
                    (Some(s), Ok(p)) => self.handle_agent_session_attach(s, ctx, req.id, p).await,
                    (None, _) => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::UnsupportedMode,
                            "streaming method `agent.session_attach` requires a framed connection",
                        ),
                    ),
                    (_, Err(e)) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.subagent_status" => match parse_params::<AgentSubagentStatusParams>(&req.params)
            {
                Ok(p) => self.handle_agent_subagent_status(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_cancel" => match parse_params::<AgentTurnCancelParams>(&req.params) {
                Ok(p) => self.handle_agent_turn_cancel(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_steer" => match parse_params::<AgentTurnSteerParams>(&req.params) {
                Ok(p) => self.handle_agent_turn_steer(ctx, req.id, p).await,
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- inbox (Cloud authoritative) ----
            "inbox.send" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .send(&ctx.principal, p, idem_commit, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.poll" => match parse_params(&req.params) {
                Ok(p) => match self.inbox.poll(ctx, p, Some(trace_id.clone())).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.ack" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .ack(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.hold" => match parse_params(&req.params) {
                Ok(p) => match self.inbox.hold(&ctx.principal, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.release" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .release(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.reply" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .reply(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.fail" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .fail(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.get" => match parse_params(&req.params) {
                Ok(p) => match self.inbox.get(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.list" => match parse_params(&req.params) {
                Ok(p) => match self.inbox.list(&ctx.principal, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "inbox.cancel" => match parse_params(&req.params) {
                Ok(p) => match self
                    .inbox
                    .cancel(&ctx.principal, p, Some(trace_id.clone()))
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- events (Cloud authoritative) ----
            "events.subscribe" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.events.handle_subscribe_framed(s, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "events.poll" => match parse_params(&req.params) {
                Ok(p) => match self.events.handle_poll(ctx, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- machine (Cloud management) ----
            "machine.add" => match parse_params(&req.params) {
                Ok(p) => {
                    let d = self.dialer.read().unwrap().clone();
                    match cloud_machine_add(
                        &self.storage,
                        &self.relay,
                        d.as_ref(),
                        self.weak_session_handler(),
                        self.registry.clone(),
                        self.events.clone(),
                        self.agents.clone(),
                        p,
                        idem_commit,
                    )
                    .await
                    {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "machine.remove" => match parse_params(&req.params) {
                Ok(p) => match cloud_machine_remove(
                    &self.storage,
                    &self.relay,
                    &self.events,
                    p,
                    Some(trace_id.clone()),
                )
                .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "machine.list" => {
                match cloud_machine_list(&self.storage, &self.relay, &self.policy, &ctx.principal) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "machine.register_tunnel" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match cloud_register_tunnel(
                    s,
                    &self.storage,
                    &self.relay,
                    &self.policy,
                    &self.events,
                    &self.agents,
                    p,
                    Some(trace_id.clone()),
                )
                .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed tunnel"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },

            // ---- Worker-routed methods (`terminal.*`, `filesystem.*`, `machine.exec*`) ----
            m if m.starts_with("terminal.")
                || m.starts_with("filesystem.")
                || matches!(m, "machine.exec" | "machine.exec_stream") =>
            {
                self.forward_to_worker(session, ctx, req).await
            }

            other => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::NotFound, format!("unknown method `{other}`")),
            ),
        };

        let (outcome, err_kind) = match &resp.error {
            None => ("ok", None),
            Some(e) => ("error", Some(e.kind().as_str().to_string())),
        };
        self.audit.record(
            &ctx.principal.id,
            &method,
            target_machine_opt.as_deref(),
            Some(&trace_id),
            outcome,
            err_kind.as_deref(),
            None,
        );
        resp
    }

    async fn forward_execution(
        &self,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        req: RpcRequest,
    ) -> RpcResponse {
        let Some(client) =
            session.filter(|s| !s.is_closed() && s.conn_id() == ctx.conn_id && ctx.is_framed)
        else {
            return exec_unsupported(req);
        };
        let p = client.principal();
        let Some(owner) = p.owner_user_id.as_ref().filter(|s| !s.trim().is_empty()) else {
            return exec_rejected(req, ExecErrorReason::AccessDenied, "unmapped controller");
        };
        let Some(machine) = exec_machine(&req) else {
            return exec_rejected(
                req,
                ExecErrorReason::InvalidSpec,
                "missing execution target",
            );
        };
        if p.id.is_empty()
            || self.policy.check_machine_allowed(p, machine).is_err()
            || req
                .params
                .get("profile_id")
                .and_then(Value::as_str)
                .is_some_and(|id| self.policy.check_agent_profile_allowed(p, id).is_err())
        {
            return exec_rejected(req, ExecErrorReason::AccessDenied, "target not authorized");
        }
        let forward = ExecForward {
            client: client.conn_id(),
            principal: p.id.clone(),
            owner: owner.clone(),
            methods: if p.is_admin() {
                vec!["agent.exec.*".into()]
            } else {
                p.allowed_methods.clone()
            },
            profiles: if p.is_admin() {
                None
            } else {
                p.allowed_agent_profiles.clone()
            },
            params: strip_meta(&req.params),
        };
        let internal = RpcRequest::new(
            req.id.clone(),
            req.method.replacen("agent.exec.", "agent._worker_exec.", 1),
            serde_json::json!(forward),
        );
        let (response, elapsed) = self
            .relay
            .forward_rpc(Some(client), machine, internal)
            .await;
        self.record_forward_latency(elapsed);
        if let Some(err) = &response.error {
            if !err
                .data
                .as_ref()
                .and_then(|d| d.details.as_ref())
                .is_some_and(|v| ExecErrorDetails::deserialize(v).is_ok())
            {
                let reason = match err.kind() {
                    ErrorKind::Forbidden => ExecErrorReason::AccessDenied,
                    ErrorKind::Busy => ExecErrorReason::Capacity,
                    _ => ExecErrorReason::ExecutionUnknown,
                };
                return exec_rejected(req, reason, "execution forwarding not confirmed");
            }
        }
        response
    }

    async fn forward_to_worker(
        self: &Arc<Self>,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        req: RpcRequest,
    ) -> RpcResponse {
        let selector: Option<MachineSelector> = req
            .params
            .get("machine_selector")
            .and_then(|v| serde_json::from_value(v.clone()).ok());
        let machine_id = match self.resolve_target_machine_with_selector(
            &ctx.principal,
            req.params.get("machine").and_then(Value::as_str),
            selector.as_ref(),
        ) {
            Ok(mid) => mid,
            Err(err) => return RpcResponse::err(Some(req.id), err),
        };

        if let Err(err) = self
            .policy
            .check_machine_allowed(&ctx.principal, &machine_id)
        {
            return RpcResponse::err(Some(req.id), err);
        }

        // Cloud-authoritative terminal ownership check BEFORE forwarding to Worker!
        let method = req.method.clone();
        if method.starts_with("terminal.")
            && !matches!(method.as_str(), "terminal.run" | "terminal.list")
        {
            if let Some(tid) = req.params.get("terminal_id").and_then(Value::as_str) {
                match self.storage.get_terminal_owner(&machine_id, tid) {
                    Ok(Some(own)) => {
                        if let Err(err) = self.policy.check_terminal_owner_with_user(
                            &ctx.principal,
                            &own.owner_principal_id,
                            own.owner_user_id.as_deref(),
                        ) {
                            return RpcResponse::err(Some(req.id), err);
                        }
                    }
                    Ok(None) => {
                        if !ctx.principal.is_admin() {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::NotFound,
                                    format!("terminal `{tid}` not found on `{machine_id}`"),
                                ),
                            );
                        }
                    }
                    Err(e) => return RpcResponse::err(Some(req.id), e),
                }
            }
        }

        let req_tid = req
            .params
            .get("terminal_id")
            .and_then(Value::as_str)
            .map(ToString::to_string);

        let (mut resp, dur) = self.relay.forward_rpc(session, &machine_id, req).await;
        self.record_forward_latency(dur);

        // Post-forward response hooks syncing Cloud `redb::terminals_active` & multi-user filtering!
        if resp.error.is_none() {
            match method.as_str() {
                "terminal.run" => {
                    if let Some(res_val) = resp.result.as_mut() {
                        if let Some(obj) = res_val.as_object_mut() {
                            obj.insert(
                                "owner_principal_id".to_string(),
                                Value::String(ctx.principal.id.clone()),
                            );
                            obj.insert("machine_id".to_string(), Value::String(machine_id.clone()));
                            if let Some(tid) = obj
                                .get("terminal_id")
                                .and_then(Value::as_str)
                                .map(ToString::to_string)
                            {
                                let labels = obj
                                    .get("labels")
                                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                                    .unwrap_or_default();
                                let _ = self
                                    .storage
                                    .execute(StorageCommand::UpsertTerminalActive {
                                        machine_id: machine_id.clone(),
                                        terminal_id: tid,
                                        ownership: ActiveTerminalOwnership {
                                            owner_principal_id: ctx.principal.id.clone(),
                                            owner_user_id: ctx.principal.owner_user_id.clone(),
                                            labels,
                                        },
                                    })
                                    .await;
                            }
                        }
                    }
                }
                "terminal.label" => {
                    if let Some(res_val) = resp.result.as_ref() {
                        if let (Some(tid), Some(labels_val)) = (
                            res_val.get("terminal_id").and_then(Value::as_str),
                            res_val.get("labels"),
                        ) {
                            if let Ok(labels) = serde_json::from_value(labels_val.clone()) {
                                let _ = self
                                    .storage
                                    .execute(StorageCommand::UpdateTerminalLabels {
                                        machine_id: machine_id.clone(),
                                        terminal_id: tid.to_string(),
                                        labels,
                                    })
                                    .await;
                            }
                        }
                    }
                }
                "terminal.kill" => {
                    if let Some(tid) = req_tid {
                        let _ = self
                            .storage
                            .execute(StorageCommand::RemoveTerminalActive {
                                machine_id: machine_id.clone(),
                                terminal_id: tid,
                            })
                            .await;
                    }
                }
                "terminal.list" => {
                    // Overlay Cloud authoritative ownership & filter for non-admin principals!
                    if let Some(items) = resp
                        .result
                        .as_mut()
                        .and_then(|v| v.get_mut("items"))
                        .and_then(Value::as_array_mut)
                    {
                        items.retain_mut(|item| {
                            let Some(tid) = item
                                .get("terminal_id")
                                .and_then(Value::as_str)
                                .map(ToString::to_string)
                            else {
                                return false;
                            };
                            if let Ok(Some(own)) =
                                self.storage.get_terminal_owner(&machine_id, &tid)
                            {
                                if let Some(obj) = item.as_object_mut() {
                                    obj.insert(
                                        "owner_principal_id".to_string(),
                                        Value::String(own.owner_principal_id.clone()),
                                    );
                                    if !own.labels.is_empty() {
                                        obj.insert(
                                            "labels".to_string(),
                                            serde_json::to_value(&own.labels)
                                                .unwrap_or(Value::Object(Default::default())),
                                        );
                                    }
                                }
                                self.policy
                                    .check_terminal_owner_with_user(
                                        &ctx.principal,
                                        &own.owner_principal_id,
                                        own.owner_user_id.as_deref(),
                                    )
                                    .is_ok()
                            } else {
                                ctx.principal.is_admin()
                            }
                        });
                    }
                }
                _ => {}
            }
        }

        resp
    }

    fn resolve_target_machine_with_selector(
        &self,
        principal: &PrincipalRecord,
        machine: Option<&str>,
        selector: Option<&MachineSelector>,
    ) -> Result<String, RpcError> {
        if let Some(mid) = machine.filter(|s| !s.is_empty()) {
            return Ok(mid.to_string());
        }
        if let Some(sel) = selector {
            return self
                .relay
                .select_machine(principal, sel, &self.policy)
                .ok_or_else(|| {
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        "no online machine matches `machine_selector`",
                    )
                });
        }
        self.resolve_target_machine(None)
    }

    fn resolve_target_machine(&self, machine: Option<&str>) -> Result<String, RpcError> {
        match machine {
            Some(mid) if !mid.is_empty() => Ok(mid.to_string()),
            _ => {
                if self.relay.is_machine_online("local") {
                    Ok("local".to_string())
                } else {
                    Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        "no local worker connected; specify `machine`",
                    ))
                }
            }
        }
    }

    /// Two-phase cross-machine idempotency Cloud pre-check (`agent.turn_start`, `agent.session_fork`).
    fn precheck_idempotency(
        &self,
        req_id: &sheepcote_proto::rpc::RpcId,
        idem: Option<&IdempotencyCommit>,
    ) -> Option<RpcResponse> {
        let idem = idem?;
        let now = self.storage.now_ms();
        match self
            .storage
            .get_idempotency(&idem.principal_id, &idem.method, &idem.key, now)
        {
            Ok(Some(rec)) => {
                if rec.params_hash != idem.params_hash {
                    Some(RpcResponse::err(
                        Some(req_id.clone()),
                        RpcError::from_kind(
                            ErrorKind::Conflict,
                            "idempotency_key reused with different parameters",
                        ),
                    ))
                } else {
                    Some(RpcResponse::ok(req_id.clone(), rec.response_json))
                }
            }
            Ok(None) => None,
            Err(e) => Some(RpcResponse::err(Some(req_id.clone()), e)),
        }
    }

    /// Resolves `McpServerSpec` items from Cloud `store` (`system:mcp/<name>`) for a target
    /// `(machine_id, profile_id)` based on Worker-declared `profile.mcp_refs`.
    async fn resolve_profile_mcp_servers(
        &self,
        machine_id: &str,
        profile_id: &str,
    ) -> Result<Vec<McpServerSpec>, RpcError> {
        let profile = match self.agents.get_cached_profile(machine_id, profile_id) {
            Some(p) => Some(p),
            None => {
                // Auto-refresh profile list from Worker on cache miss
                let worker_req = RpcRequest::new(
                    sheepcote_proto::rpc::RpcId::Number(0),
                    "agent._worker_profile_list",
                    serde_json::to_value(WorkerProfileListParams {}).unwrap_or(Value::Null),
                );
                let (resp, _) = self.relay.forward_rpc(None, machine_id, worker_req).await;
                if let Some(res_val) = resp.result {
                    if let Ok(list) = serde_json::from_value::<AgentProfileListResult>(res_val) {
                        self.agents.cache_machine_profiles(machine_id, list.items);
                    }
                }
                self.agents.get_cached_profile(machine_id, profile_id)
            }
        };

        let Some(prof) = profile else {
            return Ok(Vec::new());
        };
        if prof.mcp_refs.is_empty() {
            return Ok(Vec::new());
        }

        let admin = PrincipalRecord::local_admin();
        let mut resolved = Vec::with_capacity(prof.mcp_refs.len());
        for name in &prof.mcp_refs {
            let item = self
                .store
                .get(
                    &admin,
                    StoreGetParams {
                        namespace: "system:mcp".to_string(),
                        key: name.clone(),
                        msg_id: None,
                    },
                )
                .await
                .map_err(|e| {
                    if e.kind() == ErrorKind::NotFound {
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            format!(
                                "referenced MCP server `system:mcp/{name}` not found in Cloud store"
                            ),
                        )
                    } else {
                        e
                    }
                })?;

            let raw_bytes = if let Some(ref utf8) = item.content_utf8 {
                utf8.as_bytes().to_vec()
            } else if let Some(ref b64) = item.content_b64 {
                base64::engine::general_purpose::STANDARD
                    .decode(b64)
                    .map_err(|e| {
                        RpcError::from_kind(
                            ErrorKind::Internal,
                            format!("invalid base64 for `system:mcp/{name}`: {e}"),
                        )
                    })?
            } else {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("MCP server `system:mcp/{name}` exceeds inline store limit"),
                ));
            };
            let spec: McpServerSpec = serde_json::from_slice(&raw_bytes).map_err(|e| {
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("invalid McpServerSpec JSON in `system:mcp/{name}`: {e}"),
                )
            })?;
            resolved.push(spec);
        }
        Ok(resolved)
    }

    async fn handle_agent_profile_list(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentProfileListParams,
    ) -> RpcResponse {
        let machine_id = match self.resolve_target_machine(params.machine.as_deref()) {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_profile_list",
            serde_json::json!({ "refresh": params.refresh }),
        );
        let (resp, _) = self.relay.forward_rpc(None, &machine_id, worker_req).await;
        if resp.error.is_some() {
            return resp;
        }
        let Some(res_val) = resp.result else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "empty worker profile list response"),
            );
        };
        let mut parsed: AgentProfileListResult = match serde_json::from_value(res_val) {
            Ok(v) => v,
            Err(e) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(ErrorKind::Internal, format!("decode profile list: {e}")),
                );
            }
        };
        self.agents
            .cache_machine_profiles(&machine_id, parsed.items.clone());
        parsed.machine_id = machine_id;
        parsed.items.retain(|p| {
            self.policy
                .check_agent_profile_allowed(&ctx.principal, &p.profile_id)
                .is_ok()
        });
        ok_json(req_id, parsed)
    }

    async fn handle_agent_command_list(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        mut params: AgentCommandListParams,
    ) -> RpcResponse {
        if let Some(session_id) = params.session_id.clone() {
            let record = self
                .agents
                .session_get(&ctx.principal, AgentSessionGetParams { session_id });
            if let Err(e) = record.and_then(|rec| bind_command_session(&mut params, rec)) {
                return RpcResponse::err(Some(req_id), e);
            }
        }
        if let Some(ref pid) = params.profile_id {
            if let Err(e) = self.policy.check_agent_profile_allowed(&ctx.principal, pid) {
                return RpcResponse::err(Some(req_id), e);
            }
        }
        let machine_id = match self.resolve_target_machine(params.machine.as_deref()) {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        let payload = match serde_json::to_value(params) {
            Ok(value) => value,
            Err(e) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(ErrorKind::Internal, format!("encode command list: {e}")),
                );
            }
        };
        let worker_req = RpcRequest::new(req_id.clone(), "agent._worker_command_list", payload);
        let (resp, _) = self.relay.forward_rpc(None, &machine_id, worker_req).await;
        if resp.error.is_some() {
            return resp;
        }
        let Some(res_val) = resp.result else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "empty worker command list response"),
            );
        };
        let mut parsed: AgentCommandListResult = match serde_json::from_value(res_val) {
            Ok(v) => v,
            Err(e) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(ErrorKind::Internal, format!("decode command list: {e}")),
                );
            }
        };
        parsed.machine_id = machine_id;
        ok_json(req_id, parsed)
    }

    async fn handle_agent_command_read(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentCommandReadParams,
    ) -> RpcResponse {
        let machine_id = match self.resolve_target_machine(params.machine.as_deref()) {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_command_read",
            serde_json::to_value(&params).unwrap_or_else(|_| serde_json::json!({})),
        );
        let (resp, _) = self.relay.forward_rpc(None, &machine_id, worker_req).await;
        if resp.error.is_some() {
            return resp;
        }
        let Some(res_val) = resp.result else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "empty worker command read response"),
            );
        };
        let mut parsed: AgentCommandReadResult = match serde_json::from_value(res_val) {
            Ok(v) => v,
            Err(e) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(ErrorKind::Internal, format!("decode command read: {e}")),
                );
            }
        };
        parsed.machine_id = machine_id;
        ok_json(req_id, parsed)
    }

    async fn handle_agent_session_fork(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentSessionForkParams,
        idem_commit: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> RpcResponse {
        // Phase 1: Cloud idempotency pre-check BEFORE forwarding to Worker (R1)
        if let Some(replay) = self.precheck_idempotency(&req_id, idem_commit.as_ref()) {
            return replay;
        }

        let src = match self.storage.get_agent_session(&params.from_session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!(
                            "source agent session `{}` not found",
                            params.from_session_id
                        ),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &src.owner_principal_id,
            src.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &src.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &src.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        let Some(from_native_sid) = src.native_session_id.clone() else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!(
                        "source session `{}` has no native_session_id yet; run at least one turn before forking",
                        src.session_id
                    ),
                ),
            );
        };

        let mcp_servers = match self
            .resolve_profile_mcp_servers(&src.machine_id, &src.profile_id)
            .await
        {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };

        let new_session_id = format!("ags_{}", ulid::Ulid::new());
        let access = params.access.unwrap_or(src.access);
        let model = params.model.clone().or(src.model.clone());
        let worker_payload = WorkerSessionForkParams {
            new_session_id: new_session_id.clone(),
            from_session_id: src.session_id.clone(),
            from_native_session_id: from_native_sid,
            profile_id: src.profile_id.clone(),
            cwd: src.cwd.clone(),
            extra_dirs: src.extra_dirs.clone(),
            model: model.clone(),
            access,
            mcp_servers,
            session_mcp_servers: self.agents.get_session_mcp_servers(&src.session_id),
            principal_id: Some(ctx.principal.id.clone()),
            idempotency_key: idem_commit.as_ref().map(|i| i.key.clone()),
        };

        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_session_fork",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, _) = self
            .relay
            .forward_rpc(None, &src.machine_id, worker_req)
            .await;
        if resp.error.is_some() {
            return resp;
        }
        let fork_res: ForkSessionResult = match resp
            .result
            .ok_or_else(|| RpcError::from_kind(ErrorKind::Internal, "missing worker fork response"))
            .and_then(|v| {
                serde_json::from_value(v).map_err(|e| {
                    RpcError::from_kind(ErrorKind::Internal, format!("decode fork result: {e}"))
                })
            }) {
            Ok(r) => r,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };

        let now = self.storage.now_ms();
        let new_rec = AgentSessionRecord {
            session_id: new_session_id,
            owner_principal_id: ctx.principal.id.clone(),
            owner_user_id: ctx.principal.owner_user_id.clone(),
            machine_id: src.machine_id.clone(),
            profile_id: src.profile_id.clone(),
            bound_agent_id: src.bound_agent_id.clone(),
            forked_from_session_id: Some(src.session_id.clone()),
            parent_session_id: None,
            parent_turn_id: None,
            parent_tool_call_id: None,
            role_label: None,
            native_session_id: Some(fork_res.native_session_id),
            cwd: src.cwd.clone(),
            extra_dirs: src.extra_dirs.clone(),
            model,
            access,
            state: AgentSessionState::Active,
            labels: params.labels.unwrap_or(src.labels),
            created_at_ms: now,
            updated_at_ms: now,
            active_turn_id: None,
            active_turn_state: None,
            last_turn_id: None,
            last_turn_state: None,
            last_turn_seq: None,
            last_turn_interrupted: false,
        };
        let idem_val = serde_json::to_value(&new_rec).ok();

        match self
            .storage
            .execute_with_idempotency(
                StorageCommand::UpsertAgentSession {
                    record: new_rec,
                    caller_principal_id: ctx.principal.id.clone(),
                    caller_is_admin: ctx.principal.is_admin(),
                },
                idem_commit,
                idem_val,
            )
            .await
        {
            Ok(CommandResult::IdempotentReplay(val)) => RpcResponse::ok(req_id, val),
            Ok(CommandResult::AgentSession(saved)) => {
                self.events.publish(
                    EventPayload::AgentSessionChanged {
                        machine_id: saved.machine_id.clone(),
                        session_id: saved.session_id.clone(),
                        profile_id: saved.profile_id.clone(),
                        state: saved.state,
                        parent_session_id: saved.parent_session_id.clone(),
                        parent_tool_call_id: saved.parent_tool_call_id.clone(),
                        role_label: saved.role_label.clone(),
                        native_session_id: saved.native_session_id.clone(),
                        resolved_cwd: saved.cwd.clone(),
                    },
                    trace_id,
                );
                ok_json(req_id, self.agents.overlay_session(saved))
            }
            Ok(_) => RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "unexpected storage result"),
            ),
            Err(e) => RpcResponse::err(Some(req_id), e),
        }
    }

    async fn handle_agent_session_close(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentSessionCloseParams,
        trace_id: Option<String>,
    ) -> RpcResponse {
        let closed = match self
            .agents
            .session_close_cloud(&ctx.principal, params, trace_id)
            .await
        {
            Ok(c) => c,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };

        // Best-effort worker cleanup if the machine is currently online
        let worker_req = RpcRequest::new(
            sheepcote_proto::rpc::RpcId::Number(0),
            "agent._worker_session_close",
            serde_json::to_value(WorkerSessionCloseParams {
                session_id: closed.session_id,
                profile_id: closed.profile_id,
            })
            .unwrap_or(Value::Null),
        );
        let _ = self
            .relay
            .forward_rpc(None, &closed.machine_id, worker_req)
            .await;

        ok_json(req_id, AgentSessionCloseResult { closed: true })
    }

    async fn handle_agent_turn_start(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentTurnStartParams,
        idem_commit: Option<IdempotencyCommit>,
    ) -> RpcResponse {
        // Phase 1: Cloud idempotency pre-check BEFORE forwarding to Worker (R1)
        if let Some(replay) = self.precheck_idempotency(&req_id, idem_commit.as_ref()) {
            return replay;
        }

        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if sess_rec.state != AgentSessionState::Active {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("agent session `{}` is closed", sess_rec.session_id),
                ),
            );
        }

        let mcp_servers = match self
            .resolve_profile_mcp_servers(&sess_rec.machine_id, &sess_rec.profile_id)
            .await
        {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };

        let turn_id = format!("agt_{}", ulid::Ulid::new());
        let worker_payload = WorkerTurnStartParams {
            turn_id: turn_id.clone(),
            session_id: sess_rec.session_id.clone(),
            profile_id: sess_rec.profile_id.clone(),
            native_session_id: sess_rec.native_session_id.clone(),
            cwd: sess_rec.cwd.clone(),
            extra_dirs: sess_rec.extra_dirs.clone(),
            prompt: params.prompt,
            model: params.model.or(sess_rec.model),
            effort: params.effort,
            mode: params.mode,
            config_overrides: params.config_overrides,
            access: params.access.unwrap_or(sess_rec.access),
            approval_mode: params.approval_mode,
            permission_timeout_ms: params.permission_timeout_ms,
            mcp_servers,
            session_mcp_servers: self.agents.get_session_mcp_servers(&sess_rec.session_id),
            principal_id: Some(ctx.principal.id.clone()),
            idempotency_key: idem_commit.as_ref().map(|i| i.key.clone()),
            parent_session_id: sess_rec.parent_session_id.clone(),
            parent_turn_id: sess_rec.parent_turn_id.clone(),
            parent_tool_call_id: sess_rec.parent_tool_call_id.clone(),
            role_label: sess_rec.role_label.clone(),
            resume_replay: params.resume_replay.unwrap_or_default(),
        };

        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_turn_start",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(None, &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);

        if resp.error.is_some() {
            return resp;
        }
        let Some(res_val) = resp.result.clone() else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "missing worker turn_start result"),
            );
        };

        if let Ok(parsed) = serde_json::from_value::<AgentTurnStartResult>(res_val.clone()) {
            self.agents.record_turn_started(
                &sess_rec.machine_id,
                &sess_rec.session_id,
                &parsed.turn_id,
            );
        }

        // Phase 3: Commit Cloud idempotency key via `RecordIdempotencyOnly` (R1)
        if let Some(idem) = idem_commit {
            let _ = self
                .storage
                .execute_with_idempotency(
                    StorageCommand::RecordIdempotencyOnly,
                    Some(idem),
                    Some(res_val.clone()),
                )
                .await;
        }

        RpcResponse::ok(req_id, res_val)
    }

    async fn handle_agent_turn_get(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentTurnGetParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let worker_payload = WorkerTurnGetParams {
            session_id: params.session_id.clone(),
            turn_id: params.turn_id.clone(),
        };
        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_turn_get",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(None, &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);
        if resp.error.is_none() {
            return resp;
        }
        if let Some(ref err) = resp.error {
            if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::Unavailable) {
                if let Some(fallback) = self.agents.fallback_turn_get(&sess_rec, &params.turn_id) {
                    return ok_json(req_id, fallback);
                }
            }
        }
        resp
    }

    async fn handle_agent_turn_attach(
        &self,
        session: &SessionHandle,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentTurnAttachParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let worker_payload = WorkerTurnAttachParams {
            session_id: params.session_id,
            turn_id: params.turn_id,
            after_seq: params.after_seq,
        };
        let worker_req = RpcRequest::new(
            req_id,
            "agent._worker_turn_attach",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(Some(session), &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);
        resp
    }

    async fn handle_agent_session_attach(
        &self,
        session: &SessionHandle,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentSessionAttachParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let worker_payload = WorkerSessionAttachParams {
            session_id: params.session_id,
            after_seq: params.after_seq,
        };
        let worker_req = RpcRequest::new(
            req_id,
            "agent._worker_session_attach",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(Some(session), &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);
        resp
    }

    async fn handle_agent_subagent_status(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentSubagentStatusParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let worker_payload = WorkerSubagentStatusParams {
            session_id: params.session_id,
            profile_id: sess_rec.profile_id,
            child_session_id: params.child_session_id,
            include_options: params.include_options,
        };
        let worker_req = RpcRequest::new(
            req_id,
            "agent._worker_subagent_status",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(None, &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);
        resp
    }

    async fn handle_agent_turn_cancel(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentTurnCancelParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }

        let parent_sid_for_cascade = params.session_id.clone();
        let cascade_reason = params.reason.clone();
        let worker_payload = WorkerTurnCancelParams {
            session_id: params.session_id,
            turn_id: params.turn_id,
            reason: params.reason,
        };
        let worker_req = RpcRequest::new(
            req_id,
            "agent._worker_turn_cancel",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, _) = self
            .relay
            .forward_rpc(None, &sess_rec.machine_id, worker_req)
            .await;
        // Best-effort cascade cancel for descendant child turns (including cross-machine children).
        for (child_mid, child_sid, child_tid) in
            self.agents.active_descendant_turns(&parent_sid_for_cascade)
        {
            let child_req = RpcRequest::new(
                sheepcote_proto::rpc::RpcId::Number(0),
                "agent._worker_turn_cancel",
                serde_json::to_value(WorkerTurnCancelParams {
                    session_id: child_sid,
                    turn_id: child_tid,
                    reason: cascade_reason.clone(),
                })
                .unwrap_or(Value::Null),
            );
            let _ = self.relay.forward_rpc(None, &child_mid, child_req).await;
        }
        resp
    }

    async fn handle_agent_turn_steer(
        &self,
        ctx: &CallContext,
        req_id: sheepcote_proto::rpc::RpcId,
        params: AgentTurnSteerParams,
    ) -> RpcResponse {
        let sess_rec = match self.storage.get_agent_session(&params.session_id) {
            Ok(Some(s)) => s,
            Ok(None) => {
                return RpcResponse::err(
                    Some(req_id),
                    RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{}` not found", params.session_id),
                    ),
                );
            }
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        if let Err(e) = self.policy.check_agent_session_owner_with_user(
            &ctx.principal,
            &sess_rec.owner_principal_id,
            sess_rec.owner_user_id.as_deref(),
        ) {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_machine_allowed(&ctx.principal, &sess_rec.machine_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if let Err(e) = self
            .policy
            .check_agent_profile_allowed(&ctx.principal, &sess_rec.profile_id)
        {
            return RpcResponse::err(Some(req_id), e);
        }
        if sess_rec.state != AgentSessionState::Active {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("agent session `{}` is closed", sess_rec.session_id),
                ),
            );
        }

        let mcp_servers = match self
            .resolve_profile_mcp_servers(&sess_rec.machine_id, &sess_rec.profile_id)
            .await
        {
            Ok(m) => m,
            Err(e) => return RpcResponse::err(Some(req_id), e),
        };
        let worker_payload = WorkerTurnSteerParams {
            interrupt_turn_id: sess_rec.active_turn_id.clone(),
            delivery: params.delivery,
            session_id: sess_rec.session_id.clone(),
            profile_id: sess_rec.profile_id.clone(),
            native_session_id: sess_rec.native_session_id.clone(),
            cwd: sess_rec.cwd.clone(),
            extra_dirs: sess_rec.extra_dirs.clone(),
            prompt: params.prompt,
            model: params.model.or(sess_rec.model),
            effort: params.effort,
            mode: params.mode,
            config_overrides: params.config_overrides,
            access: params.access.unwrap_or(sess_rec.access),
            approval_mode: params.approval_mode,
            permission_timeout_ms: params.permission_timeout_ms,
            mcp_servers,
            session_mcp_servers: self.agents.get_session_mcp_servers(&sess_rec.session_id),
            principal_id: Some(ctx.principal.id.clone()),
            idempotency_key: None,
            parent_session_id: sess_rec.parent_session_id.clone(),
            parent_turn_id: sess_rec.parent_turn_id.clone(),
            parent_tool_call_id: sess_rec.parent_tool_call_id.clone(),
            role_label: sess_rec.role_label.clone(),
        };
        let worker_req = RpcRequest::new(
            req_id.clone(),
            "agent._worker_turn_steer",
            serde_json::to_value(&worker_payload).unwrap_or(Value::Null),
        );
        let (resp, dur) = self
            .relay
            .forward_rpc(None, &sess_rec.machine_id, worker_req)
            .await;
        self.record_forward_latency(dur);

        if resp.error.is_some() {
            return resp;
        }
        let Some(res_val) = resp.result.clone() else {
            return RpcResponse::err(
                Some(req_id),
                RpcError::from_kind(ErrorKind::Internal, "missing worker turn_steer result"),
            );
        };

        if let Ok(parsed) = serde_json::from_value::<AgentTurnSteerResult>(res_val.clone()) {
            if let Some(tid) = parsed.turn_id.as_deref() {
                self.agents
                    .record_turn_started(&sess_rec.machine_id, &sess_rec.session_id, tid);
            }
        }

        RpcResponse::ok(req_id, res_val)
    }
}

#[cfg(feature = "cloud")]
#[async_trait]
impl RpcDispatcher for CloudRuntime {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(None, ctx, req).await
    }
}

#[cfg(feature = "cloud")]
#[async_trait]
impl SessionAcceptor for CloudRuntime {
    async fn accept_session(
        &self,
        principal: PrincipalRecord,
        transport: Box<dyn SessionTransport>,
    ) {
        let (imm, lw) = {
            let c = self.config.read().unwrap();
            (
                c.immediate_concurrency_per_session,
                c.long_wait_concurrency_per_session,
            )
        };
        let cfg = SessionConfig::server_default(imm, lw);
        let _ = spawn_framed_session(
            principal,
            transport,
            self.weak_session_handler(),
            self.registry.clone(),
            cfg,
        );
    }
}

#[cfg(feature = "cloud")]
#[async_trait]
impl SessionHandler for CloudRuntime {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        let ctx = session.call_context();
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(Some(&session), &ctx, req).await
    }

    async fn handle_notification(&self, session: SessionHandle, notif: RpcNotification) {
        if notif.method == "events.emit" {
            let trace_id = notif
                .params
                .get("_meta")
                .and_then(|m| m.get("trace_id"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            if let Ok(params) = parse_params::<EventsEmitParams>(&notif.params) {
                if let Err(e) = self
                    .events
                    .handle_emit(
                        &session,
                        &self.relay,
                        &self.agents,
                        params,
                        trace_id.clone(),
                    )
                    .await
                {
                    self.audit.record(
                        &session.principal().id,
                        "events.emit",
                        None,
                        trace_id.as_deref(),
                        "denied",
                        Some(e.kind().as_str()),
                        None,
                    );
                }
            }
        }
    }

    async fn intercept_channel_frame(
        &self,
        session: &SessionHandle,
        frame: Frame,
    ) -> Option<Frame> {
        self.relay.intercept_frame(session, frame)
    }

    async fn on_session_closed(&self, conn_id: u64, _principal_id: &str) {
        self.store.cleanup_session(conn_id);
        self.agents.on_session_closed(conn_id);
        if let Some(mid) = self.relay.on_session_closed(conn_id) {
            self.events.publish(
                EventPayload::MachineConnectionChanged {
                    machine_id: mid,
                    online: false,
                },
                None,
            );
        }
    }
}

#[cfg(feature = "cloud")]
#[async_trait]
impl Authenticator for CloudRuntime {
    async fn verify_ssh_pubkey(&self, fp: &str) -> Result<Option<PrincipalRecord>> {
        Ok(self.storage.verify_ssh_pubkey(fp))
    }

    async fn verify_bearer_token(&self, raw: &str) -> Result<Option<PrincipalRecord>> {
        let hash = sha256_hex(raw.as_bytes());
        Ok(self.storage.verify_token_hash(&hash))
    }

    async fn verify_mtls_cert(&self, der_sha256: &str) -> Result<Option<PrincipalRecord>> {
        Ok(self.storage.verify_mtls_cert(der_sha256))
    }

    async fn enroll_with_token(
        &self,
        raw: &str,
        machine_id: &str,
        ssh_pubkey: &str,
    ) -> Result<EnrollmentResult> {
        let token_hash = sha256_hex(raw.as_bytes());
        let ssh_fp = if ssh_pubkey.trim().is_empty() {
            String::new()
        } else {
            // Accept either OpenSSH authorized_keys line or pre-computed `SHA256:...` fingerprint
            if ssh_pubkey.starts_with("SHA256:") {
                ssh_pubkey.trim().to_string()
            } else {
                // Compute SHA256:<base64-no-pad> over base64 key blob (2nd whitespace field)
                let parts: Vec<&str> = ssh_pubkey.split_whitespace().collect();
                let blob_b64 = parts.get(1).copied().unwrap_or(ssh_pubkey.trim());
                let blob = base64::engine::general_purpose::STANDARD
                    .decode(blob_b64.as_bytes())
                    .map_err(|e| {
                        anyhow::Error::new(RpcError::from_kind(
                            ErrorKind::InvalidParams,
                            format!("invalid ssh_pubkey base64: {e}"),
                        ))
                    })?;
                use sha2::{Digest, Sha256};
                let mut h = Sha256::new();
                h.update(&blob);
                let digest = h.finalize();
                format!(
                    "SHA256:{}",
                    base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest)
                )
            }
        };

        let new_principal_id = format!("node-{machine_id}-{}", &ulid::Ulid::new().to_string()[..8]);
        let bearer_token = generate_random_token();
        let bearer_hash = sha256_hex(bearer_token.as_bytes());
        let now = self.storage.now_ms();

        let res = self
            .storage
            .execute(StorageCommand::ConsumeEnrollmentToken {
                token_hash,
                machine_id: machine_id.to_string(),
                ssh_pubkey_fp: ssh_fp,
                new_principal_id: new_principal_id.clone(),
                new_bearer_hash: bearer_hash,
                now_ms: now,
            })
            .await;

        match res {
            Ok(CommandResult::Principal(p)) => {
                self.audit
                    .record(&p.id, "enroll", Some(machine_id), None, "ok", None, None);
                Ok(EnrollmentResult {
                    principal_id: p.id,
                    bearer_token,
                })
            }
            Ok(_) => Err(anyhow::anyhow!("unexpected enrollment storage result")),
            Err(rpc_err) => Err(anyhow::Error::new(rpc_err)),
        }
    }
}

#[cfg(feature = "cloud")]
#[async_trait]
impl EventStreamSource for CloudRuntime {
    async fn subscribe_events(
        &self,
        principal: &PrincipalRecord,
        cursor: Option<EventCursor>,
        scopes: Vec<EventScope>,
    ) -> Result<EventReceiver> {
        self.policy
            .check_method_allowed(principal, "events.subscribe")
            .map_err(anyhow::Error::new)?;
        Ok(self.events.subscribe(principal.clone(), cursor, scopes))
    }
}

#[cfg(feature = "cloud")]
impl HealthMetricsSource for CloudRuntime {
    fn health_status(&self) -> HealthSnapshot {
        let role = "cloud".to_string();
        let active_terminals = self
            .storage
            .list_terminals_active()
            .map(|v| v.len() as u32)
            .unwrap_or(0);
        HealthSnapshot {
            ok: true,
            role,
            uptime_s: self.started_at.elapsed().as_secs(),
            active_sessions: self.registry.count(),
            active_tunnels: self.relay.active_tunnels_count(),
            active_terminals,
        }
    }

    fn render_prometheus_metrics(&self) -> String {
        let stats = self
            .storage
            .inspect_stats(self.storage.now_ms())
            .unwrap_or_default();
        format!(
            concat!(
                "# TYPE sheepcote_active_sessions gauge\n",
                "sheepcote_active_sessions {}\n",
                "# TYPE sheepcote_active_tunnels gauge\n",
                "sheepcote_active_tunnels {}\n",
                "# TYPE sheepcote_active_relay_pairs gauge\n",
                "sheepcote_active_relay_pairs {}\n",
                "# TYPE sheepcote_relay_buffer_reserved_bytes gauge\n",
                "sheepcote_relay_buffer_reserved_bytes {}\n",
                "# TYPE sheepcote_credit_stalled_channels gauge\n",
                "sheepcote_credit_stalled_channels {}\n",
                "# TYPE sheepcote_held_leases_count gauge\n",
                "sheepcote_held_leases_count {}\n",
                "# TYPE sheepcote_oldest_held_lease_age_seconds gauge\n",
                "sheepcote_oldest_held_lease_age_seconds {}\n",
                "# TYPE sheepcote_gc_pending_count gauge\n",
                "sheepcote_gc_pending_count {}\n",
                "# TYPE sheepcote_group_commit_last_batch_size gauge\n",
                "sheepcote_group_commit_last_batch_size {}\n",
            ),
            self.registry.count(),
            self.relay.active_tunnels_count(),
            self.relay.active_relay_pairs_count(),
            self.relay.reserved_bytes(),
            self.registry.credit_stalled_channels(),
            stats.held_leases_count,
            stats.oldest_held_lease_age_s,
            stats.gc_pending_count,
            self.storage.last_batch_size(),
        )
    }
}

// ============================================================================
// WorkerRuntime
// ============================================================================

#[cfg(feature = "worker")]
struct WorkerLifecycleGuard {
    terminals: TerminalService,
    harness: HarnessManager,
    registry: SessionRegistry,
    upstream_session: Arc<Mutex<Option<SessionHandle>>>,
    inbox_bridge_cancel: Arc<Mutex<Option<tokio_util::sync::CancellationToken>>>,
}

#[cfg(feature = "worker")]
impl WorkerLifecycleGuard {
    fn shutdown_all(&self) {
        if let Some(tok) = self.inbox_bridge_cancel.lock().unwrap().take() {
            tok.cancel();
        }
        if let Some(sess) = self.upstream_session.lock().unwrap().take() {
            sess.close();
        }
        self.registry.close_all();
        self.harness.shutdown_sync();
        self.terminals.shutdown();
    }
}

#[cfg(feature = "worker")]
impl Drop for WorkerLifecycleGuard {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

#[cfg(feature = "worker")]
struct WeakWorkerSessionHandler(Weak<WorkerRuntime>);

#[cfg(feature = "worker")]
#[async_trait]
impl SessionHandler for WeakWorkerSessionHandler {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        match self.0.upgrade() {
            Some(w) => w.handle_request(session, req).await,
            None => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::Unavailable, "worker shutting down"),
            ),
        }
    }

    async fn on_session_closed(&self, conn_id: u64, _principal_id: &str) {
        if let Some(w) = self.0.upgrade() {
            w.filesystem.cleanup_session(conn_id);
        }
    }
}

/// Capacity of the Worker's in-memory `LocalEventRing` (no disk persistence).
#[cfg(feature = "worker")]
const LOCAL_EVENT_RING_CAP: usize = 1024;

/// Worker `core` runtime (zero inbound network listeners; enforces `WorkerLocalSandbox`).
#[cfg(feature = "worker")]
#[derive(Clone)]
pub struct WorkerRuntime {
    pub machine_id: String,
    pub config: Arc<RwLock<WorkerConfig>>,
    pub sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    pub filesystem: FilesystemService,
    pub terminals: TerminalService,
    pub harness: HarnessManager,
    pub audit: AuditLogger,
    pub registry: SessionRegistry,
    epoch_id: String,
    reloader: Arc<RwLock<Option<Arc<dyn ConfigReloader>>>>,
    upstream_session: Arc<Mutex<Option<SessionHandle>>>,
    cloud_uplink_shutdown: Arc<Mutex<Option<tokio::sync::watch::Sender<bool>>>>,
    inbox_bridge_cancel: Arc<Mutex<Option<tokio_util::sync::CancellationToken>>>,
    local_event_tx: tokio::sync::broadcast::Sender<EventEnvelope>,
    local_event_ring: Arc<Mutex<VecDeque<EventEnvelope>>>,
    local_event_seq: Arc<std::sync::atomic::AtomicU64>,
    local_sessions: LocalSessionStore,
    started_at: Instant,
    self_weak: Arc<RwLock<Weak<WorkerRuntime>>>,
    lifecycle: Arc<WorkerLifecycleGuard>,
    control: Arc<RuntimeControlState>,
}

#[cfg(feature = "worker")]
impl WorkerRuntime {
    /// Creates an unmanaged `WorkerRuntime` (for unit/integration tests or direct debugging).
    /// Uses `SupervisorClient` for on-demand `holder.ensure` if provided; never spawns Holder directly.
    pub fn new(
        machine_id: String,
        cfg: WorkerConfig,
        supervisor: Option<SupervisorClient>,
    ) -> Result<Arc<Self>> {
        let ensurer: Option<Arc<dyn HolderEnsurer>> =
            supervisor.map(|s| Arc::new(s) as Arc<dyn HolderEnsurer>);
        Self::new_with_options(
            machine_id, cfg, None, ensurer, None, None, None, None, false,
        )
    }

    /// Creates a Mode B embedded `WorkerRuntime` backed by a private `embedded runtime_dir`
    /// and a pluggable `HolderEnsurer` (e.g. `EmbeddedHolderEnsurer`), requiring zero external
    /// Supervisor daemon (§4.2, §4.3).
    pub fn new_embedded(
        machine_id: String,
        cfg: WorkerConfig,
        runtime_dir: PathBuf,
        ensurer: Arc<dyn HolderEnsurer>,
    ) -> Result<Arc<Self>> {
        Self::new_with_options(
            machine_id,
            cfg,
            Some(runtime_dir),
            Some(ensurer),
            None,
            None,
            None,
            None,
            false,
        )
    }

    /// Creates a Supervisor-managed `WorkerRuntime` bound to `runtime_dir` with strict
    /// `worker_sessions.redb` lock enforcement (§7.2) and verified Supervisor lifecycle control.
    #[allow(clippy::too_many_arguments)]
    pub fn new_managed(
        machine_id: String,
        cfg: WorkerConfig,
        runtime_dir: PathBuf,
        generation: String,
        version: String,
        supervisor: SupervisorClient,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    ) -> Result<Arc<Self>> {
        let ensurer: Arc<dyn HolderEnsurer> = Arc::new(supervisor);
        let worker = Self::new_with_options(
            machine_id,
            cfg,
            Some(runtime_dir.clone()),
            Some(ensurer),
            Some(generation.clone()),
            Some(version.clone()),
            supervisor_pid,
            supervisor_generation.clone(),
            true,
        )?;
        worker.control.configure(
            runtime_dir,
            generation,
            version,
            true,
            supervisor_pid,
            supervisor_generation,
            shutdown_tx,
        );
        Ok(worker)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_for_daemon(
        machine_id: String,
        cfg: WorkerConfig,
        runtime_dir: PathBuf,
        ensurer: Option<Arc<dyn HolderEnsurer>>,
        generation: String,
        version: String,
        managed: bool,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    ) -> Result<Arc<Self>> {
        let worker = Self::new_with_options(
            machine_id,
            cfg,
            Some(runtime_dir.clone()),
            ensurer,
            Some(generation.clone()),
            Some(version.clone()),
            supervisor_pid,
            supervisor_generation.clone(),
            managed,
        )?;
        worker.control.configure(
            runtime_dir,
            generation,
            version,
            managed,
            supervisor_pid,
            supervisor_generation,
            shutdown_tx,
        );
        Ok(worker)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_options(
        machine_id: String,
        cfg: WorkerConfig,
        runtime_dir: Option<PathBuf>,
        ensurer: Option<Arc<dyn HolderEnsurer>>,
        worker_generation: Option<String>,
        version: Option<String>,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        strict_session_db_lock: bool,
    ) -> Result<Arc<Self>> {
        cfg.validate()?;
        std::fs::create_dir_all(&cfg.state_dir)?;
        let sandbox = Arc::new(RwLock::new(WorkerLocalSandbox::new(
            cfg.machine_allowed_roots.clone(),
            cfg.allowed_exec_prefixes.clone(),
            cfg.strip_env_prefixes.clone(),
        )));
        let filesystem = FilesystemService::new(
            cfg.state_dir.clone(),
            Arc::clone(&sandbox),
            cfg.terminal_staging_quota_bytes()?,
            cfg.node_staging_quota_bytes()?,
        );
        let (holder, holder_events) = match runtime_dir.clone() {
            Some(rdir) => HolderClient::with_ensurer(rdir, ensurer, worker_generation.clone()),
            None => HolderClient::with_ensurer(
                sheepcote_core::local_transport::resolve_runtime_dir(&cfg.state_dir),
                ensurer,
                worker_generation.clone(),
            ),
        };
        let terminals = TerminalService::new(
            machine_id.clone(),
            holder,
            holder_events,
            Arc::clone(&sandbox),
            filesystem.clone(),
            cfg.draft_idle_timeout_s,
            cfg.effective_vt_scrollback_bytes()?,
            cfg.vt_kitty_image_storage_limit_bytes()?,
            cfg.attach_backlog_limit_bytes()?,
            cfg.max_terminals_per_node,
        );
        let harness = HarnessManager::new(machine_id.clone(), &cfg, Arc::clone(&sandbox));
        let local_sessions =
            LocalSessionStore::open_with_lock_policy(&cfg.state_dir, strict_session_db_lock)
                .inspect_err(|_| {
                    tracing::warn!(
                        exec_recovery_failures = 1,
                        "worker session store open or recovery failed"
                    )
                })?;
        harness.set_local_sessions(&local_sessions);
        local_sessions
            .restore_reservations(&harness)
            .inspect_err(|_| {
                tracing::warn!(
                    exec_recovery_failures = 1,
                    "execution reservation recovery failed"
                );
            })?;
        let audit = AuditLogger::spawn(&cfg.state_dir, "worker");
        let (local_event_tx, _) = tokio::sync::broadcast::channel(512);
        let epoch_id = format!("wep_{}", ulid::Ulid::new());
        let registry = SessionRegistry::new();
        let upstream_session = Arc::new(Mutex::new(None));
        let inbox_bridge_cancel = Arc::new(Mutex::new(None));
        let lifecycle = Arc::new(WorkerLifecycleGuard {
            terminals: terminals.clone(),
            harness: harness.clone(),
            registry: registry.clone(),
            upstream_session: Arc::clone(&upstream_session),
            inbox_bridge_cancel: Arc::clone(&inbox_bridge_cancel),
        });
        let control = Arc::new(RuntimeControlState::new());
        if let Some(rdir) = runtime_dir {
            control.configure(
                rdir,
                worker_generation.unwrap_or_else(|| format!("w-{}", ulid::Ulid::new())),
                version.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string()),
                strict_session_db_lock,
                supervisor_pid,
                supervisor_generation,
                None,
            );
        }

        let worker = Arc::new(Self {
            machine_id: machine_id.clone(),
            config: Arc::new(RwLock::new(cfg)),
            sandbox,
            filesystem,
            terminals,
            harness,
            audit,
            registry,
            epoch_id: epoch_id.clone(),
            reloader: Arc::new(RwLock::new(None)),
            upstream_session,
            cloud_uplink_shutdown: Arc::new(Mutex::new(None)),
            inbox_bridge_cancel,
            local_event_tx,
            local_event_ring: Arc::new(Mutex::new(VecDeque::with_capacity(
                LOCAL_EVENT_RING_CAP.min(256),
            ))),
            local_event_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            local_sessions,
            started_at: Instant::now(),
            self_weak: Arc::new(RwLock::new(Weak::new())),
            lifecycle,
            control,
        });
        *worker.self_weak.write().unwrap() = Arc::downgrade(&worker);

        // Wire unified WorkerEvent emission for BOTH TerminalService and HarnessManager
        // to BOTH upstream Cloud tunnel (`events.emit`) AND local `--via` subscribers!
        let w_weak = Arc::downgrade(&worker);
        let unified_event_cb: Arc<dyn Fn(WorkerEvent) + Send + Sync> =
            Arc::new(move |ev: WorkerEvent| {
                let Some(w) = w_weak.upgrade() else {
                    return;
                };
                // 1) Forward upstream via `events.emit` notification if connected to Cloud
                if let Some(sess) = w.upstream_session.lock().unwrap().clone() {
                    let _ = sess.send_notification(
                        "events.emit",
                        json!({
                            "machine_id": w.machine_id,
                            "event": ev
                        }),
                    );
                }
                // 2) Publish locally for `--via` and local IPC subscribers
                let payload = match ev {
                    WorkerEvent::TerminalStatusChanged {
                        terminal_id,
                        status,
                        turn,
                    } => EventPayload::TerminalStatusChanged {
                        machine_id: w.machine_id.clone(),
                        terminal_id,
                        status,
                        turn,
                    },
                    WorkerEvent::TerminalForegroundChanged {
                        terminal_id,
                        foreground,
                    } => EventPayload::TerminalForegroundChanged {
                        machine_id: w.machine_id.clone(),
                        terminal_id,
                        foreground,
                    },
                    WorkerEvent::TerminalExited {
                        terminal_id,
                        exit_code,
                        signal,
                    } => EventPayload::TerminalExited {
                        machine_id: w.machine_id.clone(),
                        terminal_id,
                        exit_code,
                        signal,
                    },
                    WorkerEvent::AgentSessionUpdated {
                        session_id,
                        native_session_id,
                        resolved_cwd,
                    } => {
                        let (profile_id, parent_session_id, parent_tool_call_id, role_label) = w
                            .local_sessions
                            .update(&session_id, |rec| {
                                rec.native_session_id = Some(native_session_id.clone());
                                if let Some(ref cwd) = resolved_cwd {
                                    rec.cwd = Some(cwd.clone());
                                }
                                rec.updated_at_ms = crate::harness::now_unix_ms();
                                (
                                    rec.profile_id.clone(),
                                    rec.parent_session_id.clone(),
                                    rec.parent_tool_call_id.clone(),
                                    rec.role_label.clone(),
                                )
                            })
                            .unwrap_or_default();
                        EventPayload::AgentSessionChanged {
                            machine_id: w.machine_id.clone(),
                            session_id,
                            profile_id,
                            state: AgentSessionState::Active,
                            parent_session_id,
                            parent_tool_call_id,
                            role_label,
                            native_session_id: Some(native_session_id),
                            resolved_cwd,
                        }
                    }
                    WorkerEvent::AgentTurnStateChanged {
                        session_id,
                        turn_id,
                        state,
                        stop_reason,
                        last_seq,
                    } => {
                        let parent_session_id = w
                            .local_sessions
                            .update(&session_id, |rec| {
                                rec.updated_at_ms = crate::harness::now_unix_ms();
                                if state.is_terminal() {
                                    if rec.active_turn_id.as_deref() == Some(&turn_id) {
                                        rec.active_turn_id = None;
                                        rec.active_turn_state = None;
                                    }
                                    rec.last_turn_id = Some(turn_id.clone());
                                    rec.last_turn_state = Some(state);
                                    if last_seq.is_some() {
                                        rec.last_turn_seq = last_seq;
                                    }
                                    rec.last_turn_interrupted = false;
                                } else {
                                    rec.active_turn_id = Some(turn_id.clone());
                                    rec.active_turn_state = Some(state);
                                }
                                rec.parent_session_id.clone()
                            })
                            .flatten();
                        EventPayload::AgentTurnStateChanged {
                            machine_id: w.machine_id.clone(),
                            session_id,
                            turn_id,
                            state,
                            parent_session_id,
                            stop_reason,
                            last_seq,
                        }
                    }
                    WorkerEvent::AgentProfilesChanged { profiles } => {
                        EventPayload::AgentProfilesChanged {
                            machine_id: w.machine_id.clone(),
                            profiles,
                        }
                    }
                };
                w.publish_local_event(payload);
            });
        worker
            .terminals
            .set_event_callback(Arc::clone(&unified_event_cb));
        worker.harness.set_event_callback(unified_event_cb);

        Ok(worker)
    }

    fn weak_session_handler(&self) -> Arc<dyn SessionHandler> {
        Arc::new(WeakWorkerSessionHandler(
            self.self_weak.read().unwrap().clone(),
        ))
    }

    /// Closes Worker's upstream session, local IPC sessions, and holder IPC client cleanly.
    pub fn shutdown(&self) {
        self.disconnect_cloud();
        self.lifecycle.shutdown_all();
    }

    /// Dynamically connects this running Worker to a Cloud server without interrupting active
    /// PTYs or local agent sessions. Replaces any previous uplink loop.
    pub fn connect_cloud(self: &Arc<Self>, dialer: Arc<dyn TransportDialer>) {
        self.disconnect_cloud();
        let (tx, rx) = tokio::sync::watch::channel(false);
        *self.cloud_uplink_shutdown.lock().unwrap() = Some(tx);
        let worker = Arc::clone(self);
        tokio::spawn(async move {
            worker.run_reverse_tunnel_loop(dialer, rx).await;
        });
    }

    /// Gracefully stops the Cloud uplink loop & `InboxBridge` while keeping local PTYs and
    /// local agent sessions alive.
    pub fn disconnect_cloud(&self) {
        if let Some(tx) = self.cloud_uplink_shutdown.lock().unwrap().take() {
            let _ = tx.send(true);
        }
        self.stop_inbox_bridges();
        if let Some(sess) = self.upstream_session.lock().unwrap().take() {
            sess.close();
        }
    }

    /// Returns a snapshot of currently active persisted local agent sessions (for Cloud Adopt).
    pub fn active_local_sessions(&self) -> Vec<AgentSessionRecord> {
        self.local_sessions
            .list()
            .into_iter()
            .filter(|s| s.state == AgentSessionState::Active)
            .collect()
    }

    /// Publishes an event into the Worker's in-memory `LocalEventRing` and broadcasts it to all
    /// live local `events.subscribe` subscribers.
    pub fn publish_local_event(&self, payload: EventPayload) -> EventEnvelope {
        let seq = self
            .local_event_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let env = EventEnvelope {
            epoch_id: self.epoch_id.clone(),
            seq,
            timestamp_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
            trace_id: None,
            payload,
        };
        {
            let mut ring = self.local_event_ring.lock().unwrap();
            ring.push_back(env.clone());
            while ring.len() > LOCAL_EVENT_RING_CAP {
                ring.pop_front();
            }
        }
        let _ = self.local_event_tx.send(env.clone());
        env
    }

    /// Polls the in-memory `LocalEventRing` with Cloud-compatible `(epoch_id, seq)` cursor
    /// and `ResyncRequired` semantics.
    pub fn poll_local_events(&self, params: EventsPollParams) -> EventsPollResult {
        let limit = clamp_list_limit(params.limit);
        let scopes = params.scopes.unwrap_or_default();
        let current_seq = self
            .local_event_seq
            .load(std::sync::atomic::Ordering::Relaxed);
        let ring = self.local_event_ring.lock().unwrap();
        let oldest_seq = ring
            .front()
            .map(|e| e.seq)
            .unwrap_or(current_seq.saturating_add(1));

        let Some(cursor) = params.cursor else {
            return EventsPollResult {
                events: Vec::new(),
                next_cursor: EventCursor {
                    epoch_id: self.epoch_id.clone(),
                    seq: current_seq,
                },
            };
        };

        if cursor.epoch_id != self.epoch_id || cursor.seq.saturating_add(1) < oldest_seq {
            let dropped = if cursor.epoch_id != self.epoch_id {
                current_seq
            } else {
                oldest_seq.saturating_sub(cursor.seq.saturating_add(1))
            };
            let resync = EventEnvelope {
                epoch_id: self.epoch_id.clone(),
                seq: current_seq,
                timestamp_ms: crate::harness::now_unix_ms(),
                trace_id: None,
                payload: EventPayload::ResyncRequired {
                    new_epoch_id: self.epoch_id.clone(),
                    current_seq,
                    dropped_count: dropped,
                    affected_scopes: EventScope::ALL.to_vec(),
                },
            };
            return EventsPollResult {
                events: vec![resync],
                next_cursor: EventCursor {
                    epoch_id: self.epoch_id.clone(),
                    seq: current_seq,
                },
            };
        }

        let mut events = Vec::new();
        let mut last_seq = cursor.seq;
        for env in ring.iter().filter(|e| e.seq > cursor.seq) {
            if !scopes.is_empty() {
                if let Some(sc) = env.payload.scope() {
                    if !scopes.contains(&sc) {
                        last_seq = env.seq;
                        continue;
                    }
                }
            }
            if events.len() >= limit {
                break;
            }
            last_seq = env.seq;
            events.push(env.clone());
        }
        EventsPollResult {
            events,
            next_cursor: EventCursor {
                epoch_id: self.epoch_id.clone(),
                seq: last_seq.max(cursor.seq),
            },
        }
    }

    pub fn is_draining(&self) -> bool {
        self.control.draining.load(AtomicOrdering::Acquire)
    }

    /// Actively reconciles any already-running Holder at Worker startup without spawning one (§3.1.4).
    /// Records the recovery status label (`"none"`, `"no_terminals"`, `"recovered"`, `"recovery_failed"`).
    pub async fn reconcile_holder_on_startup(&self) -> usize {
        let (count, label) = self.terminals.reconcile_existing_holder_status().await;
        *self.control.holder_status.write().unwrap() = Some(label);
        count
    }

    /// Registers this Worker as `machine_id` (e.g. `"local"` for Standalone) over an already
    /// framed `SessionTransport`, reconciling active terminals, local sessions, and profiles (§4.2).
    pub async fn register_over_framed_transport(
        self: &Arc<Self>,
        transport: Box<dyn SessionTransport>,
        register_machine_id: Option<&str>,
    ) -> Result<SessionHandle> {
        let sess = spawn_framed_session(
            PrincipalRecord::local_admin(),
            transport,
            self.weak_session_handler(),
            self.registry.clone(),
            SessionConfig {
                is_initiator: true,
                enable_keepalive: false,
                ..SessionConfig::client_default()
            },
        );
        self.bind_upstream_session(sess.clone());

        let mid = register_machine_id.unwrap_or(&self.machine_id);
        let _ = sess
            .call_rpc(
                "system.hello",
                json!({
                    "client_name": format!("worker-{mid}"),
                    "protocol_generation": 1,
                    "features": [
                        FeatureFlag::FramedBinary,
                        FeatureFlag::AutomaticInput,
                        FeatureFlag::ResizeNotifications,
                        FeatureFlag::ReverseTunnel,
                        FeatureFlag::ExecStderrFrame
                    ]
                }),
            )
            .await;

        let active_terminals: Vec<TerminalSummary> = self
            .terminals
            .list()
            .items
            .into_iter()
            .map(|t| TerminalSummary {
                terminal_id: t.terminal_id,
                labels: t.labels,
            })
            .collect();
        let active_tids: Vec<String> = active_terminals
            .iter()
            .map(|t| t.terminal_id.clone())
            .collect();
        let active_turns = self.harness.active_turn_ids();
        let active_sessions: Vec<WorkerSessionSummary> = self
            .active_local_sessions()
            .into_iter()
            .map(|s| WorkerSessionSummary {
                session_id: s.session_id,
                profile_id: s.profile_id,
                cwd: s.cwd,
                extra_dirs: s.extra_dirs,
                model: s.model,
                access: s.access,
                native_session_id: s.native_session_id,
                labels: s.labels,
                active_turn_id: s.active_turn_id,
                active_turn_state: s.active_turn_state,
                created_at_ms: s.created_at_ms,
            })
            .collect();
        let agent_profiles = self.harness.profile_list().await.items;

        let reg = sess
            .call_rpc(
                "machine.register_tunnel",
                json!({
                    "machine_id": mid,
                    "capabilities": [
                        FeatureFlag::FramedBinary,
                        FeatureFlag::AutomaticInput,
                        FeatureFlag::ResizeNotifications,
                        FeatureFlag::ExecStderrFrame
                    ],
                    "os": std::env::consts::OS,
                    "arch": std::env::consts::ARCH,
                    "agent_profiles": agent_profiles,
                    "active_terminals": active_terminals,
                    "active_sessions": active_sessions,
                    "active_terminal_ids": active_tids,
                    "active_turn_ids": active_turns
                }),
            )
            .await
            .map_err(|e| anyhow::anyhow!("machine.register_tunnel failed: {e}"))?;
        if let Some(err) = reg.error {
            sess.close();
            return Err(anyhow::anyhow!(
                "machine.register_tunnel rejected ({}): {}",
                err.code,
                err.message
            ));
        }

        self.start_inbox_bridges(sess.clone());
        Ok(sess)
    }

    pub fn bind_upstream_session(&self, session: SessionHandle) {
        *self.upstream_session.lock().unwrap() = Some(session);
    }

    /// Starts (or restarts) Phase 3 `InboxBridge` loops for all enabled profiles on `session`.
    pub fn start_inbox_bridges(&self, session: SessionHandle) {
        let tok = tokio_util::sync::CancellationToken::new();
        if let Some(prev) = self
            .inbox_bridge_cancel
            .lock()
            .unwrap()
            .replace(tok.clone())
        {
            prev.cancel();
        }
        let _ = spawn_inbox_bridges_for_session(
            self.machine_id.clone(),
            session,
            self.harness.clone(),
            Arc::clone(&self.sandbox),
            tok,
        );
    }

    pub fn stop_inbox_bridges(&self) {
        if let Some(prev) = self.inbox_bridge_cancel.lock().unwrap().take() {
            prev.cancel();
        }
    }

    pub fn set_reloader(&self, reloader: Arc<dyn ConfigReloader>) {
        *self.reloader.write().unwrap() = Some(reloader);
    }

    /// Hot-reloads Worker sandbox & terminal/staging quotas.
    pub fn apply_reloaded_config(&self, new_cfg: WorkerConfig) -> Result<Vec<String>> {
        new_cfg.validate()?;
        let mut config = self.config.write().unwrap();
        *self.sandbox.write().unwrap() = WorkerLocalSandbox::new(
            new_cfg.machine_allowed_roots.clone(),
            new_cfg.allowed_exec_prefixes.clone(),
            new_cfg.strip_env_prefixes.clone(),
        );
        self.filesystem.update_quotas(
            new_cfg.terminal_staging_quota_bytes()?,
            new_cfg.node_staging_quota_bytes()?,
        );
        self.terminals.update_config(
            new_cfg.draft_idle_timeout_s,
            new_cfg.effective_vt_scrollback_bytes()?,
            new_cfg.vt_kitty_image_storage_limit_bytes()?,
            new_cfg.attach_backlog_limit_bytes()?,
            new_cfg.max_terminals_per_node,
        );
        self.harness.update_config(&new_cfg);
        self.local_sessions
            .revoke_changed_domains(&config, &new_cfg);
        *config = new_cfg;
        Ok(vec![
            "worker.machine_allowed_roots".into(),
            "worker.allowed_exec_prefixes".into(),
            "worker.strip_env_prefixes".into(),
            "worker.draft_idle_timeout_s".into(),
            "worker.vt_scrollback_bytes".into(),
            "worker.vt_kitty_image_storage_bytes".into(),
            "worker.max_terminals_per_node".into(),
            "worker.agent_profiles".into(),
            "worker.exec_domain_owners".into(),
            "worker.exec_local_owner_user_id".into(),
        ])
    }

    /// Runs the Worker outbound reverse tunnel loop with jittered exponential backoff.
    pub async fn run_reverse_tunnel_loop(
        self: &Arc<Self>,
        dialer: Arc<dyn TransportDialer>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        // Reconnect to any surviving Holder PTYs before registering with Cloud!
        let _ = self.reconcile_holder_on_startup().await;

        let backoffs = [1u64, 2, 5, 15, 30];
        let mut attempt = 0usize;

        loop {
            if *shutdown.borrow() {
                break;
            }
            let cfg_snap = self.config.read().unwrap().clone();
            match dialer.dial_reverse_tunnel(&cfg_snap).await {
                Ok(transport) => {
                    attempt = 0;
                    let sess = spawn_framed_session(
                        PrincipalRecord::local_admin(),
                        transport,
                        self.weak_session_handler(),
                        self.registry.clone(),
                        SessionConfig::client_default(),
                    );
                    self.bind_upstream_session(sess.clone());

                    // 1) system.hello
                    let _ = sess
                        .call_rpc(
                            "system.hello",
                            json!({
                                "client_name": format!("worker-{}", self.machine_id),
                                "protocol_generation": 1,
                                "features": [
                                    FeatureFlag::FramedBinary,
                                    FeatureFlag::AutomaticInput,
                                    FeatureFlag::ResizeNotifications,
                                    FeatureFlag::ReverseTunnel,
                                    FeatureFlag::ExecStderrFrame
                                ]
                            }),
                        )
                        .await;

                    // 2) machine.register_tunnel with surviving terminals, local sessions & capability manifest
                    let active_terminals: Vec<TerminalSummary> = self
                        .terminals
                        .list()
                        .items
                        .into_iter()
                        .map(|t| TerminalSummary {
                            terminal_id: t.terminal_id,
                            labels: t.labels,
                        })
                        .collect();
                    let active_tids: Vec<String> = active_terminals
                        .iter()
                        .map(|t| t.terminal_id.clone())
                        .collect();
                    let active_turns = self.harness.active_turn_ids();
                    let active_sessions: Vec<WorkerSessionSummary> = self
                        .active_local_sessions()
                        .into_iter()
                        .map(|s| WorkerSessionSummary {
                            session_id: s.session_id,
                            profile_id: s.profile_id,
                            cwd: s.cwd,
                            extra_dirs: s.extra_dirs,
                            model: s.model,
                            access: s.access,
                            native_session_id: s.native_session_id,
                            labels: s.labels,
                            active_turn_id: s.active_turn_id,
                            active_turn_state: s.active_turn_state,
                            created_at_ms: s.created_at_ms,
                        })
                        .collect();
                    let agent_profiles = self.harness.profile_list().await.items;
                    let _ = sess
                        .call_rpc(
                            "machine.register_tunnel",
                            json!({
                                "machine_id": self.machine_id,
                                "capabilities": [
                                    FeatureFlag::FramedBinary,
                                    FeatureFlag::AutomaticInput,
                                    FeatureFlag::ResizeNotifications,
                                    FeatureFlag::ExecStderrFrame
                                ],
                                "os": std::env::consts::OS,
                                "arch": std::env::consts::ARCH,
                                "agent_profiles": agent_profiles,
                                "active_terminals": active_terminals,
                                "active_sessions": active_sessions,
                                "active_terminal_ids": active_tids,
                                "active_turn_ids": active_turns
                            }),
                        )
                        .await;

                    // 3) Start enabled Phase 3 InboxBridge loops over this authenticated tunnel
                    self.start_inbox_bridges(sess.clone());

                    // Wait for session close or shutdown
                    loop {
                        if sess.is_closed() || *shutdown.borrow() {
                            self.stop_inbox_bridges();
                            sess.close();
                            break;
                        }
                        tokio::select! {
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    self.stop_inbox_bridges();
                                    sess.close();
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(machine_id = %self.machine_id, error = %e, "reverse tunnel dial failed");
                }
            }

            if *shutdown.borrow() {
                break;
            }
            let base = backoffs[attempt.min(backoffs.len() - 1)];
            attempt = attempt.saturating_add(1);
            let jitter_ms = rand::random::<u64>() % 500;
            tokio::select! {
                _ = shutdown.changed() => {}
                _ = tokio::time::sleep(Duration::from_secs(base) + Duration::from_millis(jitter_ms)) => {}
            }
        }
    }

    fn exec_capabilities(&self, ctx: &CallContext, req: RpcRequest, framed: bool) -> RpcResponse {
        let Ok(p) = parse_params::<ExecCapabilitiesParams>(&req.params) else {
            return exec_rejected(
                req,
                ExecErrorReason::InvalidSpec,
                "invalid discovery parameters",
            );
        };
        if !exec::authorized(ctx, &req.method)
            || crate::security::check_machine_allowed(&ctx.principal, &p.machine_id).is_err()
            || crate::security::check_agent_profile_allowed(&ctx.principal, &p.profile_id).is_err()
        {
            return exec_rejected(req, ExecErrorReason::AccessDenied, "target not authorized");
        }
        if p.machine_id != self.machine_id || self.harness.get_profile(&p.profile_id).is_err() {
            return exec_rejected(req, ExecErrorReason::NotFound, "unknown machine or profile");
        }
        let Some(worker_store_id) = self.local_sessions.worker_store_id() else {
            return exec_rejected(
                req,
                ExecErrorReason::StorageUnavailable,
                "no durable Worker store",
            );
        };
        let config = self.config.read().unwrap();
        let mut features = Vec::new();
        if exec::control_allowed(ctx)
            && exec::owner(ctx, &config)
                .is_some_and(|id| config.exec_domain_owners.values().any(|owner| owner == id))
        {
            features.push(ExecFeature::Control);
            if let Some(profile) = config.agent_profiles.get(&p.profile_id) {
                let read = HarnessManager::managed_access(profile, AgentAccessLevel::ReadOnly);
                let write = HarnessManager::managed_access(profile, AgentAccessLevel::Workspace);
                if (read || write)
                    && exec::managed_allowed(ctx)
                    && HarnessManager::managed_launcher(
                        profile,
                        &self
                            .sandbox
                            .read()
                            .unwrap()
                            .build_child_env(Some(&profile.env)),
                    )
                    .is_some()
                {
                    if exec::replay_allowed(ctx, framed) {
                        features.push(ExecFeature::Replay);
                    }
                    features.extend([
                        ExecFeature::DurableReceipts,
                        ExecFeature::CancelByStart,
                        ExecFeature::ReleaseEvidence,
                        ExecFeature::ManagedSession,
                    ]);
                    if read {
                        features.push(ExecFeature::EnforcedReadOnly);
                    }
                    if write {
                        features.push(ExecFeature::WorkspaceExclusion);
                    }
                    if exec::authorized(ctx, "agent.exec.permission_reply") {
                        features.push(ExecFeature::ScopedApproval);
                    }
                }
            }
        }
        ok_json(
            req.id,
            ExecCapabilitiesResult {
                protocol: ExecProtocol::TurnExecutionV1,
                machine_id: self.machine_id.clone(),
                worker_store_id,
                features,
                lease_ms: exec::LEASE_MS,
                window_ms: exec::LEASE_MS,
            },
        )
    }

    fn resolve_local_command_list(
        &self,
        principal: &PrincipalRecord,
        params: &mut AgentCommandListParams,
    ) -> Result<(), RpcError> {
        if let Some(sid) = &params.session_id {
            let rec = self.local_sessions.get(sid).ok_or_else(|| {
                RpcError::from_kind(ErrorKind::NotFound, "agent session not found")
            })?;
            if !local_session_owned_by(principal, &rec) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "agent session belongs to another principal",
                ));
            }
            bind_command_session(params, rec)?;
        }
        crate::security::check_machine_allowed(principal, &self.machine_id)?;
        if let Some(pid) = params.profile_id.as_deref() {
            crate::security::check_agent_profile_allowed(principal, pid)?;
        }
        Ok(())
    }

    async fn dispatch_inner(
        self: &Arc<Self>,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        req: RpcRequest,
    ) -> RpcResponse {
        if let Err(err) = req.validate() {
            return RpcResponse::err(Some(req.id), err);
        }
        let trace_id = req.extract_meta().ok().flatten().and_then(|m| m.trace_id);
        let forwarded;
        let (ctx, req) = if let Some(suffix) = req.method.strip_prefix("agent._worker_exec.") {
            if !session.is_some_and(|s| {
                s.authenticated_cloud()
                    && self
                        .upstream_session
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|bound| bound.conn_id() == s.conn_id())
            }) {
                return exec_rejected(
                    req,
                    ExecErrorReason::AccessDenied,
                    "untrusted execution route",
                );
            }
            let Ok(fwd) = parse_params::<ExecForward>(&req.params) else {
                return exec_rejected(
                    req,
                    ExecErrorReason::InvalidSpec,
                    "invalid execution envelope",
                );
            };
            let req = RpcRequest::new(req.id, format!("agent.exec.{suffix}"), fwd.params);
            if fwd.client == 0
                || fwd.owner.trim().is_empty()
                || fwd.principal.is_empty()
                || exec_machine(&req) != Some(self.machine_id.as_str())
            {
                return exec_rejected(
                    req,
                    ExecErrorReason::AccessDenied,
                    "invalid forwarded controller or target",
                );
            }
            // The lease binds BOTH ends: tunnel conn_id and authenticated Cloud client connection.
            let principal = PrincipalRecord {
                id: format!("cloud:{}:{}", fwd.client, fwd.principal),
                owner_user_id: Some(fwd.owner),
                roles: vec!["member".into()],
                allowed_methods: fwd.methods,
                allowed_machines: vec![self.machine_id.clone()],
                allowed_agent_profiles: fwd.profiles,
                ..Default::default()
            };
            forwarded = CallContext::new(principal, ctx.transport_kind, ctx.conn_id);
            (&forwarded, req)
        } else {
            if req.method.starts_with("agent.exec.")
                && (ctx.transport_kind != TransportKind::Local
                    || session.is_some_and(|s| s.authenticated_cloud()))
            {
                return exec_unsupported(req);
            }
            (ctx, req)
        };
        let method = req.method.clone();

        // Internal _worker_* calls and framed attaches must not bypass managed control either.
        if method.starts_with("agent.") && !method.starts_with("agent.exec.") {
            for field in [
                "session_id",
                "parent_session_id",
                "from_session_id",
                "new_session_id",
                "child_session_id",
                "native_session_id",
                "from_native_session_id",
            ] {
                if let Some(id) = req.params[field].as_str() {
                    let managed = if field.ends_with("native_session_id") {
                        self.local_sessions.managed_native(id)
                    } else {
                        self.local_sessions.managed_session(id.trim())
                    };
                    if managed.unwrap_or(true) {
                        return RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::Forbidden,
                                "managed session requires agent.exec control",
                            ),
                        );
                    }
                }
            }
        }

        // Reject new tasks while Worker is draining (§7.2); allow existing approvals, cancellations, IO, and system.*
        if self.is_draining()
            && matches!(
                method.as_str(),
                "terminal.run"
                    | "machine.exec"
                    | "machine.exec_stream"
                    | "filesystem.write"
                    | "filesystem.edit"
                    | "filesystem.upload_begin"
                    | "filesystem.download_begin"
                    | "agent.session_open"
                    | "agent.session_fork"
                    | "agent.turn_start"
                    | "agent._worker_turn_start"
                    | "agent._worker_session_fork"
            )
        {
            return RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(
                    ErrorKind::Unavailable,
                    "worker is draining and not accepting new tasks",
                ),
            );
        }
        let _in_flight = if !matches!(
            method.as_str(),
            "system.ping" | "system.status" | "system.drain" | "system.resume" | "system.shutdown"
        ) {
            Some(InFlightGuard::enter(&self.control.in_flight))
        } else {
            None
        };

        let resp = match method.as_str() {
            "system.hello" => match parse_params::<HelloParams>(&req.params) {
                Ok(p) => ok_json(req.id, handle_hello(session, p, &self.epoch_id)),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.ping" => ok_json(
                req.id,
                handle_ping(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0),
                ),
            ),
            "rpc.discover" => RpcResponse::ok(req.id, sheepcote_proto::generate_openrpc_document()),
            "system.status" => {
                let pending_approvals = self.local_sessions.pending_exec_approvals().await;
                let active_turns = self.harness.active_turn_count();
                let upstream_online = self
                    .upstream_session
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|s| !s.is_closed());
                let holder_status = self.control.holder_status.read().unwrap().clone();
                let degraded = holder_status.as_deref() == Some("recovery_failed");
                ok_json(
                    req.id,
                    StatusResult {
                        role: "worker".to_string(),
                        uptime_s: self.started_at.elapsed().as_secs(),
                        active_sessions: self.registry.count(),
                        active_tunnels: u32::from(upstream_online),
                        active_terminals: self.terminals.active_terminal_ids().len() as u32,
                        version: Some(self.control.version.read().unwrap().clone()),
                        generation: self.control.generation.read().unwrap().clone(),
                        managed: Some(self.control.managed.load(AtomicOrdering::Acquire)),
                        ready: Some(true),
                        draining: Some(self.is_draining()),
                        degraded: Some(degraded),
                        local_route_ready: Some(upstream_online),
                        holder_status,
                        listener_health: None,
                        active_agent_turns: Some(active_turns),
                        pending_approvals: Some(pending_approvals),
                        active_transfers: Some(
                            self.control.in_flight.load(AtomicOrdering::Acquire),
                        ),
                        schema_version: None,
                    },
                )
            }
            "system.drain" => match parse_params::<DrainParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(true, AtomicOrdering::Release);
                        *self.control.drain_reason.write().unwrap() = p.reason.clone();
                        self.publish_local_event(EventPayload::SystemDraining {
                            reason: p.reason.clone(),
                            draining: true,
                        });
                        let pending_approvals = self.local_sessions.pending_exec_approvals().await;
                        let active_turns = self.harness.active_turn_count();
                        let active_reqs = self.control.in_flight.load(AtomicOrdering::Acquire);
                        let mut blocking = Vec::new();
                        if active_turns > 0 {
                            blocking.push(format!("{active_turns} active agent turns"));
                        }
                        if pending_approvals > 0 {
                            blocking.push(format!("{pending_approvals} pending approvals"));
                        }
                        if active_reqs > 0 {
                            blocking.push(format!("{active_reqs} active worker requests"));
                        }
                        ok_json(
                            req.id,
                            DrainResult {
                                draining: true,
                                drained: blocking.is_empty(),
                                active_requests: active_reqs,
                                active_agent_turns: active_turns,
                                pending_approvals,
                                active_transfers: active_reqs,
                                blocking_reasons: blocking,
                            },
                        )
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.resume" => match parse_params::<ResumeParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(false, AtomicOrdering::Release);
                        *self.control.drain_reason.write().unwrap() = None;
                        self.publish_local_event(EventPayload::SystemDraining {
                            reason: None,
                            draining: false,
                        });
                        ok_json(
                            req.id,
                            ResumeResult {
                                resumed: true,
                                draining: false,
                            },
                        )
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.shutdown" => match parse_params::<ShutdownParams>(&req.params) {
                Ok(p) => match self
                    .control
                    .verify_supervisor_caller(ctx, p.supervisor_generation.as_deref())
                {
                    Ok(()) => {
                        self.control.draining.store(true, AtomicOrdering::Release);
                        let close_reason =
                            self.control.close_reason_for_shutdown(p.reason.as_deref());
                        self.registry
                            .close_all_with_reason(close_reason, Some(ctx.conn_id));
                        // Disconnect Holder WITHOUT sending Kill (PTYs stay alive, §7.2)
                        self.terminals.shutdown();
                        self.stop_inbox_bridges();
                        self.control.trigger_shutdown();
                        ok_json(req.id, ShutdownResult { accepted: true })
                    }
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.reload" => match parse_params::<ReloadParams>(&req.params) {
                Ok(p) => {
                    if let Some(ref sup_gen) = p.supervisor_generation {
                        if let Err(e) = self.control.verify_supervisor_caller(ctx, Some(sup_gen)) {
                            return RpcResponse::err(Some(req.id), e);
                        }
                    }
                    let rel = self.reloader.read().unwrap().clone();
                    match handle_reload(rel.as_ref()).await {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- terminal ----
            "terminal.run" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.run(&ctx.principal.id, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.list" => ok_json(req.id, self.terminals.list()),
            "terminal.get" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.get(p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.read" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.read(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.send" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.send(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.keys" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.keys(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.interrupt" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.interrupt(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.kill" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.kill(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.label" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.label(p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.report_status" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.report_status(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.wait" => match parse_params(&req.params) {
                Ok(p) => match self.terminals.wait(ctx, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "terminal.attach" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.terminals.attach(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },

            // ---- filesystem ----
            "filesystem.read" => match parse_params(&req.params) {
                Ok(p) => match self.filesystem.read(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.write" => match parse_params(&req.params) {
                Ok(p) => match self.filesystem.write(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.edit" => match parse_params(&req.params) {
                Ok(p) => match self.filesystem.edit(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.upload_begin" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.filesystem.upload_begin(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.upload_finish" => match parse_params(&req.params) {
                Ok(p) => match self.filesystem.upload_finish(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.upload_abort" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.filesystem.upload_abort(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.download_begin" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.filesystem.download_begin(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "filesystem.download_abort" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.filesystem.download_abort(s, p) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },

            // ---- machine.exec / exec_stream ----
            "machine.exec" => match parse_params(&req.params) {
                Ok(p) => match worker_machine_exec(&self.sandbox, ctx, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "machine.exec_stream" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match worker_machine_exec_stream(&self.sandbox, s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },

            "agent.exec.capabilities" => self.exec_capabilities(ctx, req, session.is_some()),
            m if m.starts_with("agent.exec.") && exec::control_channel(ctx) => {
                let control = self.control.clone();
                let store = self.local_sessions.clone();
                let harness = self.harness.clone();
                let sandbox = self.sandbox.clone();
                let config = self.config.clone();
                let machine = self.machine_id.clone();
                let ctx = ctx.clone();
                let id = req.id.clone();
                let session = session.cloned();
                match tokio::task::spawn_blocking(move || {
                    let cfg = config.read().unwrap();
                    let sandbox = sandbox.read().unwrap();
                    store.exec(
                        &exec::Worker {
                            ctx: &ctx,
                            machine: &machine,
                            config: &cfg,
                            sandbox: &sandbox,
                            draining: control.draining.load(AtomicOrdering::Acquire),
                            harness: Some(&harness),
                            session: session.as_ref(),
                        },
                        &req,
                    )
                })
                .await
                {
                    Ok(Ok(value)) => RpcResponse::ok(id, value),
                    Ok(Err(error)) => RpcResponse::err(Some(id), error),
                    Err(_) => RpcResponse::err(
                        Some(id),
                        ExecErrorDetails {
                            reason: ExecErrorReason::StorageUnavailable,
                            outcome: ExecOutcome::Unknown,
                            operation_id: None,
                            target_start_id: None,
                        }
                        .into_rpc_error("execution store unavailable"),
                    ),
                }
            }
            m if m.starts_with("agent.exec.") => exec_unsupported(req),
            // ---- Standard Local Agent Facade (`agent.*` for offline / embedded ewe mode) ----
            "agent.profile_list" => {
                let refresh = parse_params::<AgentProfileListParams>(&req.params)
                    .map(|p| p.refresh)
                    .unwrap_or(false);
                ok_json(
                    req.id,
                    self.harness.profile_list_with_refresh(refresh).await,
                )
            }
            "agent.command_list" | "agent._worker_command_list" => {
                let mut p = match parse_params::<AgentCommandListParams>(&req.params) {
                    Ok(p) => p,
                    Err(e) => return RpcResponse::err(Some(req.id), e),
                };
                // Cloud has already resolved its own sessions; never reinterpret them as local.
                if method == "agent.command_list" {
                    if let Err(e) = self.resolve_local_command_list(&ctx.principal, &mut p) {
                        return RpcResponse::err(Some(req.id), e);
                    }
                }
                match self.harness.command_list(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.command_read" | "agent._worker_command_read" => {
                if method == "agent.command_read" {
                    if let Err(e) =
                        crate::security::check_machine_allowed(&ctx.principal, &self.machine_id)
                    {
                        return RpcResponse::err(Some(req.id), e);
                    }
                }
                match parse_params::<AgentCommandReadParams>(&req.params) {
                    Ok(p) => match self.harness.command_read(p).await {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    },
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.session_open" => match parse_params::<AgentSessionOpenParams>(&req.params) {
                Ok(p) => {
                    let parent_session_id = p
                        .parent_session_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    let effective_access = if let Some(ref pid) = parent_session_id {
                        match crate::services::validate_child_session_chain(pid, p.access, |id| {
                            self.local_sessions.get(id)
                        }) {
                            Ok((parent, access)) => {
                                if !local_session_owned_by(&ctx.principal, &parent) {
                                    return RpcResponse::err(
                                        Some(req.id),
                                        RpcError::from_kind(
                                            ErrorKind::Forbidden,
                                            "parent session belongs to another principal",
                                        ),
                                    );
                                }
                                access
                            }
                            Err(e) => return RpcResponse::err(Some(req.id), e),
                        }
                    } else {
                        p.access.unwrap_or(AgentAccessLevel::Workspace)
                    };
                    let now = crate::harness::now_unix_ms();
                    let session_id = format!("as_{}", ulid::Ulid::new());
                    if !p.mcp_servers.is_empty() {
                        if ctx.transport_kind != TransportKind::Local {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Forbidden,
                                    "session-scoped mcp_servers are restricted to trusted local IPC callers",
                                ),
                            );
                        }
                        if let Err(e) = self.harness.bind_session_mcp_servers(
                            &p.profile_id,
                            &session_id,
                            p.mcp_servers,
                        ) {
                            return RpcResponse::err(Some(req.id), e);
                        }
                    }
                    let record = AgentSessionRecord {
                        session_id: session_id.clone(),
                        owner_principal_id: ctx.principal.id.clone(),
                        owner_user_id: ctx.principal.owner_user_id.clone(),
                        machine_id: self.machine_id.clone(),
                        profile_id: p.profile_id,
                        bound_agent_id: p.bound_agent_id,
                        forked_from_session_id: None,
                        parent_session_id,
                        parent_turn_id: p.parent_turn_id.filter(|s| !s.trim().is_empty()),
                        parent_tool_call_id: p.parent_tool_call_id.filter(|s| !s.trim().is_empty()),
                        role_label: p.role_label.filter(|s| !s.trim().is_empty()),
                        native_session_id: p.native_session_id,
                        cwd: p.cwd,
                        extra_dirs: p.extra_dirs,
                        model: p.model,
                        access: effective_access,
                        state: AgentSessionState::Active,
                        labels: p.labels,
                        created_at_ms: now,
                        updated_at_ms: now,
                        active_turn_id: None,
                        active_turn_state: None,
                        last_turn_id: None,
                        last_turn_state: None,
                        last_turn_seq: None,
                        last_turn_interrupted: false,
                    };
                    match self.local_sessions.upsert(record.clone()) {
                        Ok(()) => {
                            self.publish_local_event(EventPayload::AgentSessionChanged {
                                machine_id: record.machine_id.clone(),
                                session_id: record.session_id.clone(),
                                profile_id: record.profile_id.clone(),
                                state: record.state,
                                parent_session_id: record.parent_session_id.clone(),
                                parent_tool_call_id: record.parent_tool_call_id.clone(),
                                role_label: record.role_label.clone(),
                                native_session_id: record.native_session_id.clone(),
                                resolved_cwd: record.cwd.clone(),
                            });
                            ok_json(req.id, record)
                        }
                        Err(e) => {
                            self.harness.clear_session_mcp_servers(&session_id);
                            RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Internal,
                                    format!("failed to persist agent session: {e}"),
                                ),
                            )
                        }
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_get" => match parse_params::<AgentSessionGetParams>(&req.params) {
                Ok(p) => match self.local_sessions.get(&p.session_id) {
                    Some(rec) => ok_json(req.id, rec),
                    None => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            format!("session `{}` not found", p.session_id),
                        ),
                    ),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_list" => match parse_params::<AgentSessionListParams>(&req.params) {
                Ok(p) => {
                    let mut items: Vec<AgentSessionRecord> = self
                        .local_sessions
                        .list()
                        .into_iter()
                        .filter(|s| {
                            p.profile_id
                                .as_deref()
                                .is_none_or(|pid| s.profile_id == pid)
                                && p.state.is_none_or(|st| s.state == st)
                                && p.bound_agent_id
                                    .as_deref()
                                    .is_none_or(|bid| s.bound_agent_id.as_deref() == Some(bid))
                                && p.parent_session_id
                                    .as_deref()
                                    .is_none_or(|pid| s.parent_session_id.as_deref() == Some(pid))
                        })
                        .collect();
                    items.sort_by(|a, b| a.session_id.cmp(&b.session_id));
                    let (paged, next_cursor) = crate::services::paginate_sorted(
                        items,
                        p.cursor.as_deref(),
                        p.limit,
                        |s| s.session_id.as_str(),
                    );
                    ok_json(
                        req.id,
                        AgentSessionListResult {
                            items: paged,
                            next_cursor,
                        },
                    )
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_close" => match parse_params::<AgentSessionCloseParams>(&req.params) {
                Ok(p) => {
                    let profile_id = self.local_sessions.update(&p.session_id, |rec| {
                        rec.state = AgentSessionState::Closed;
                        rec.active_turn_id = None;
                        rec.active_turn_state = None;
                        rec.updated_at_ms = crate::harness::now_unix_ms();
                        rec.profile_id.clone()
                    });
                    match profile_id {
                        Some(pid) => match self
                            .harness
                            .session_close(crate::harness::WorkerSessionCloseParams {
                                session_id: p.session_id,
                                profile_id: pid,
                            })
                            .await
                        {
                            Ok(r) => ok_json(req.id, r),
                            Err(e) => RpcResponse::err(Some(req.id), e),
                        },
                        None => RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::NotFound,
                                format!("session `{}` not found", p.session_id),
                            ),
                        ),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.session_fork" => match parse_params::<AgentSessionForkParams>(&req.params) {
                Ok(p) => {
                    let source = self.local_sessions.get(&p.from_session_id);
                    match source {
                        None => RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::NotFound,
                                format!("session `{}` not found", p.from_session_id),
                            ),
                        ),
                        Some(src) => match src.native_session_id.clone() {
                            None => RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Conflict,
                                    "source session has no native_session_id yet",
                                ),
                            ),
                            Some(from_native) => {
                                let new_session_id = format!("as_{}", ulid::Ulid::new());
                                let eff_model = p.model.or(src.model);
                                let eff_access = p.access.unwrap_or(src.access);
                                match self
                                    .harness
                                    .fork_session(crate::harness::WorkerSessionForkParams {
                                        new_session_id: new_session_id.clone(),
                                        from_session_id: src.session_id.clone(),
                                        from_native_session_id: from_native,
                                        profile_id: src.profile_id.clone(),
                                        cwd: src.cwd.clone(),
                                        extra_dirs: src.extra_dirs.clone(),
                                        model: eff_model.clone(),
                                        access: eff_access,
                                        mcp_servers: Vec::new(),
                                        session_mcp_servers: Vec::new(),
                                        principal_id: Some(ctx.principal.id.clone()),
                                        idempotency_key: None,
                                    })
                                    .await
                                {
                                    Ok(fork_res) => {
                                        let now = crate::harness::now_unix_ms();
                                        let rec = AgentSessionRecord {
                                            session_id: new_session_id.clone(),
                                            owner_principal_id: ctx.principal.id.clone(),
                                            owner_user_id: ctx.principal.owner_user_id.clone(),
                                            machine_id: self.machine_id.clone(),
                                            profile_id: src.profile_id,
                                            bound_agent_id: src.bound_agent_id,
                                            forked_from_session_id: Some(src.session_id),
                                            parent_session_id: None,
                                            parent_turn_id: None,
                                            parent_tool_call_id: None,
                                            role_label: None,
                                            native_session_id: Some(fork_res.native_session_id),
                                            cwd: src.cwd,
                                            extra_dirs: src.extra_dirs,
                                            model: eff_model,
                                            access: eff_access,
                                            state: AgentSessionState::Active,
                                            labels: p.labels.unwrap_or(src.labels),
                                            created_at_ms: now,
                                            updated_at_ms: now,
                                            active_turn_id: None,
                                            active_turn_state: None,
                                            last_turn_id: None,
                                            last_turn_state: None,
                                            last_turn_seq: None,
                                            last_turn_interrupted: false,
                                        };
                                        match self.local_sessions.upsert(rec.clone()) {
                                            Ok(()) => ok_json(req.id, rec),
                                            Err(e) => RpcResponse::err(
                                                Some(req.id),
                                                RpcError::from_kind(
                                                    ErrorKind::Internal,
                                                    format!("failed to persist forked agent session: {e}"),
                                                ),
                                            ),
                                        }
                                    }
                                    Err(e) => RpcResponse::err(Some(req.id), e),
                                }
                            }
                        },
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_start" => match parse_params::<AgentTurnStartParams>(&req.params) {
                Ok(p) => {
                    let sess_rec = self.local_sessions.get(&p.session_id);
                    match sess_rec {
                        None => RpcResponse::err(
                            Some(req.id),
                            RpcError::from_kind(
                                ErrorKind::NotFound,
                                format!("session `{}` not found", p.session_id),
                            ),
                        ),
                        Some(rec) => {
                            let turn_id = format!("at_{}", ulid::Ulid::new());
                            match self
                                .harness
                                .turn_start(crate::harness::WorkerTurnStartParams {
                                    turn_id,
                                    session_id: rec.session_id,
                                    profile_id: rec.profile_id,
                                    native_session_id: rec.native_session_id,
                                    cwd: rec.cwd,
                                    extra_dirs: rec.extra_dirs,
                                    prompt: p.prompt,
                                    model: p.model.or(rec.model),
                                    effort: p.effort,
                                    mode: p.mode,
                                    config_overrides: p.config_overrides,
                                    access: p.access.unwrap_or(rec.access),
                                    approval_mode: p.approval_mode,
                                    permission_timeout_ms: p.permission_timeout_ms,
                                    mcp_servers: Vec::new(),
                                    session_mcp_servers: Vec::new(),
                                    principal_id: Some(ctx.principal.id.clone()),
                                    idempotency_key: None,
                                    parent_session_id: rec.parent_session_id,
                                    parent_turn_id: rec.parent_turn_id,
                                    parent_tool_call_id: rec.parent_tool_call_id,
                                    role_label: rec.role_label,
                                    resume_replay: p.resume_replay.unwrap_or_default(),
                                })
                                .await
                            {
                                Ok(r) => ok_json(req.id, r),
                                Err(e) => RpcResponse::err(Some(req.id), e),
                            }
                        }
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_get" => match parse_params::<AgentTurnGetParams>(&req.params) {
                Ok(p) => {
                    if let Some(rec) = self.local_sessions.get(&p.session_id) {
                        if !local_session_owned_by(&ctx.principal, &rec) {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Forbidden,
                                    "agent session belongs to another principal",
                                ),
                            );
                        }
                    }
                    match self.harness.turn_get(&p.session_id, &p.turn_id) {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    }
                }
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_attach" => {
                match (session, parse_params::<AgentTurnAttachParams>(&req.params)) {
                    (Some(s), Ok(p)) => match self
                        .harness
                        .turn_attach(
                            s,
                            crate::harness::WorkerTurnAttachParams {
                                session_id: p.session_id,
                                turn_id: p.turn_id,
                                after_seq: p.after_seq,
                            },
                        )
                        .await
                    {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    },
                    (None, _) => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                    ),
                    (_, Err(e)) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.session_attach" => {
                match (
                    session,
                    parse_params::<AgentSessionAttachParams>(&req.params),
                ) {
                    (Some(s), Ok(p)) => {
                        if let Some(rec) = self.local_sessions.get(&p.session_id) {
                            if !local_session_owned_by(&ctx.principal, &rec) {
                                return RpcResponse::err(
                                    Some(req.id),
                                    RpcError::from_kind(
                                        ErrorKind::Forbidden,
                                        "agent session belongs to another principal",
                                    ),
                                );
                            }
                        }
                        match self
                            .harness
                            .session_attach(
                                s,
                                crate::harness::WorkerSessionAttachParams {
                                    session_id: p.session_id,
                                    after_seq: p.after_seq,
                                },
                            )
                            .await
                        {
                            Ok(r) => ok_json(req.id, r),
                            Err(e) => RpcResponse::err(Some(req.id), e),
                        }
                    }
                    (None, _) => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                    ),
                    (_, Err(e)) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent.subagent_status" => match parse_params::<AgentSubagentStatusParams>(&req.params)
            {
                Ok(p) => match self.local_sessions.get(&p.session_id) {
                    None => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            format!("session `{}` not found", p.session_id),
                        ),
                    ),
                    Some(rec) => {
                        if !local_session_owned_by(&ctx.principal, &rec) {
                            return RpcResponse::err(
                                Some(req.id),
                                RpcError::from_kind(
                                    ErrorKind::Forbidden,
                                    "agent session belongs to another principal",
                                ),
                            );
                        }
                        match self
                            .harness
                            .subagent_status(crate::harness::WorkerSubagentStatusParams {
                                session_id: p.session_id,
                                profile_id: rec.profile_id,
                                child_session_id: p.child_session_id,
                                include_options: p.include_options,
                            })
                            .await
                        {
                            Ok(r) => ok_json(req.id, r),
                            Err(e) => RpcResponse::err(Some(req.id), e),
                        }
                    }
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_cancel" => match parse_params::<AgentTurnCancelParams>(&req.params) {
                Ok(p) => match self
                    .harness
                    .turn_cancel(crate::harness::WorkerTurnCancelParams {
                        session_id: p.session_id,
                        turn_id: p.turn_id,
                        reason: p.reason,
                    })
                    .await
                {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent.turn_steer" => match parse_params::<AgentTurnSteerParams>(&req.params) {
                Ok(p) => match self.local_sessions.get(&p.session_id) {
                    None => RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            format!("session `{}` not found", p.session_id),
                        ),
                    ),
                    Some(rec) => {
                        match self
                            .harness
                            .turn_steer(worker_turn_steer_params(&p, &rec, ctx))
                            .await
                        {
                            Ok(r) => ok_json(req.id, r),
                            Err(e) => RpcResponse::err(Some(req.id), e),
                        }
                    }
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- Internal Managed Agent Harness RPCs (`agent._worker_*`) ----
            "agent._worker_profile_list" => {
                let refresh = req
                    .params
                    .get("refresh")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                ok_json(
                    req.id,
                    self.harness.profile_list_with_refresh(refresh).await,
                )
            }
            "agent._worker_active_turns" => ok_json(req.id, self.harness.active_turns_result()),
            "agent._worker_session_fork" => match parse_params(&req.params) {
                Ok(p) => match self.harness.fork_session(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_session_close" => match parse_params(&req.params) {
                Ok(p) => match self.harness.session_close(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_turn_start" => match parse_params(&req.params) {
                Ok(p) => match self.harness.turn_start(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_turn_get" => {
                match parse_params::<crate::harness::WorkerTurnGetParams>(&req.params) {
                    Ok(p) => match self.harness.turn_get(&p.session_id, &p.turn_id) {
                        Ok(r) => ok_json(req.id, r),
                        Err(e) => RpcResponse::err(Some(req.id), e),
                    },
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "agent._worker_turn_steer" => match parse_params(&req.params) {
                Ok(p) => match self.harness.turn_steer(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_turn_attach" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.harness.turn_attach(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_session_attach" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match self.harness.session_attach(s, p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                (None, _) => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
                (_, Err(e)) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_subagent_status" => match parse_params(&req.params) {
                Ok(p) => match self.harness.subagent_status(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "agent._worker_turn_cancel" => match parse_params(&req.params) {
                Ok(p) => match self.harness.turn_cancel(p).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                },
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- Local events.poll (in-memory LocalEventRing) ----
            "events.poll" => match parse_params::<EventsPollParams>(&req.params) {
                Ok(p) => ok_json(req.id, self.poll_local_events(p)),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },

            // ---- Local events.subscribe (for `--via` Cloud event bridge & embedded ewe) ----
            "events.subscribe" => match session {
                Some(s) => {
                    let scopes = parse_params::<EventsSubscribeParams>(&req.params)
                        .ok()
                        .and_then(|p| p.scopes);
                    let ch = s.alloc_channel();
                    let mut brx = self.local_event_tx.subscribe();
                    let sess = s.clone();
                    tokio::spawn(async move {
                        while let Ok(env) = brx.recv().await {
                            if sess.is_closed() {
                                break;
                            }
                            if let Some(ref wanted) = scopes {
                                if !wanted.is_empty() {
                                    if let Some(sc) = env.payload.scope() {
                                        if !wanted.contains(&sc) {
                                            continue;
                                        }
                                    }
                                }
                            }
                            if let Ok(bytes) = serde_json::to_vec(&env) {
                                if !sess.send_frame_paced(Frame::data(ch, bytes)).await {
                                    break;
                                }
                            }
                        }
                    });
                    ok_json(req.id, EventsSubscribeResult { channel: ch })
                }
                None => RpcResponse::err(
                    Some(req.id),
                    RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed session"),
                ),
            },

            other => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("unknown worker method `{other}`"),
                ),
            ),
        };

        let (outcome, err_kind) = match &resp.error {
            None => ("ok", None),
            Some(e) => ("error", Some(e.kind().as_str().to_string())),
        };
        self.audit.record(
            &ctx.principal.id,
            &method,
            Some(&self.machine_id),
            trace_id.as_deref(),
            outcome,
            err_kind.as_deref(),
            None,
        );
        resp
    }
}

#[cfg(feature = "worker")]
fn local_session_owned_by(principal: &PrincipalRecord, rec: &AgentSessionRecord) -> bool {
    if principal.is_admin() || principal.id == rec.owner_principal_id {
        return true;
    }
    if let (Some(p_uid), Some(r_uid)) = (
        principal.owner_user_id.as_deref(),
        rec.owner_user_id.as_deref(),
    ) {
        if p_uid == r_uid {
            return true;
        }
    }
    false
}

#[cfg(feature = "worker")]
#[async_trait]
impl RpcDispatcher for WorkerRuntime {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(None, ctx, req).await
    }
}

#[cfg(feature = "worker")]
#[async_trait]
impl SessionAcceptor for WorkerRuntime {
    async fn accept_session(
        &self,
        principal: PrincipalRecord,
        transport: Box<dyn SessionTransport>,
    ) {
        let cfg = SessionConfig::server_default(64, 16);
        let _ = spawn_framed_session(
            principal,
            transport,
            self.weak_session_handler(),
            self.registry.clone(),
            cfg,
        );
    }
}

#[cfg(feature = "worker")]
#[async_trait]
impl SessionHandler for WorkerRuntime {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        let ctx = session.call_context();
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(Some(&session), &ctx, req).await
    }
}
