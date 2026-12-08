//! Unified `HubRuntime` and `WorkerRuntime` routers implementing all `sheepcote-core`
//! inbound traits (`RpcDispatcher`, `SessionAcceptor`, `Authenticator`, `EventStreamSource`,
//! `HealthMetricsSource`) and `SessionHandler`.

use crate::audit::AuditLogger;
use crate::holder_client::{HolderClient, HolderSpawner};
use crate::hub_relay::{
    is_cross_machine_stream_method, is_hub_local_stream_method, ConnectedMachine, HubRelay,
};
use crate::security::{HubPolicyEngine, WorkerLocalSandbox};
use crate::services::agent::AgentService;
use crate::services::events::EventBus;
use crate::services::filesystem::FilesystemService;
use crate::services::inbox::InboxService;
use crate::services::machine::{
    hub_machine_add, hub_machine_list, hub_machine_remove, hub_register_tunnel,
    spawn_via_machine_supervisor, worker_machine_exec, worker_machine_exec_stream,
};
use crate::services::store::StoreService;
use crate::services::system::{
    generate_random_token, handle_hello, handle_inspect, handle_ping, handle_principal_list,
    handle_principal_revoke, handle_principal_upsert, handle_reload, handle_status,
    handle_token_create,
};
use crate::services::terminal::TerminalService;
use crate::session::{
    spawn_framed_session, SessionConfig, SessionHandle, SessionHandler, SessionRegistry,
};
use anyhow::Result;
use async_trait::async_trait;
use base64::Engine;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};
use sheepcote_core::config::{HubConfig, HubRole, WorkerConfig};
use sheepcote_core::ports::{
    Authenticator, CallContext, ConfigReloader, EnrollmentResult, EventReceiver, EventStreamSource,
    HealthMetricsSource, HealthSnapshot, InMemoryTransport, PrincipalRecord, RpcDispatcher,
    SessionAcceptor, SessionTransport, TransportDialer, TransportKind,
};
use sheepcote_proto::frame::Frame;
use sheepcote_proto::methods::*;
use sheepcote_proto::rpc::{
    canonical_params_bytes, strip_meta, ErrorKind, RpcError, RpcNotification, RpcRequest,
    RpcResponse,
};
use sheepcote_storage::{
    sha256_hex, ActiveTerminalOwnership, BlobManager, CommandResult, IdempotencyCommit,
    StorageCommand, StorageHandle, DEFAULT_GC_GRACE_MS,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

const HUB_IDEMPOTENT_METHODS: &[&str] = &[
    "inbox.send",
    "store.put",
    "store.delete",
    "agent.register",
    "machine.add",
];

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

/// RAII guard removing an active in-memory `in_progress` idempotency lock on drop.
struct InProgressIdemGuard {
    set: Arc<Mutex<HashSet<(String, String, String)>>>,
    key: (String, String, String),
}

impl Drop for InProgressIdemGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.key);
    }
}

#[derive(Default)]
struct RpcRateLimiter {
    windows: HashMap<String, VecDeque<Instant>>,
}

impl RpcRateLimiter {
    fn check(&mut self, principal_id: &str, limit_per_min: u32) -> Result<(), u64> {
        if limit_per_min == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let cutoff = now.checked_sub(Duration::from_secs(60)).unwrap_or(now);
        let q = self.windows.entry(principal_id.to_string()).or_default();
        while q.front().is_some_and(|&t| t <= cutoff) {
            q.pop_front();
        }
        if q.len() as u32 >= limit_per_min {
            let oldest = q.front().copied().unwrap_or(now);
            let wait = Duration::from_secs(60)
                .saturating_sub(now.saturating_duration_since(oldest))
                .as_millis() as u64;
            return Err(wait.max(100));
        }
        q.push_back(now);
        Ok(())
    }
}

// ============================================================================
// HubRuntime
// ============================================================================

struct HubLifecycleGuard {
    relay: HubRelay,
    registry: SessionRegistry,
    bg_aborts: Mutex<Vec<tokio::task::AbortHandle>>,
    local_workers: Mutex<Vec<Arc<WorkerRuntime>>>,
}

impl HubLifecycleGuard {
    fn shutdown_all(&self) {
        for h in self.bg_aborts.lock().unwrap().drain(..) {
            h.abort();
        }
        self.relay.shutdown();
        self.registry.close_all();
        self.local_workers.lock().unwrap().clear();
    }
}

impl Drop for HubLifecycleGuard {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

struct WeakHubSessionHandler(Weak<HubRuntime>);

#[async_trait]
impl SessionHandler for WeakHubSessionHandler {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        match self.0.upgrade() {
            Some(hub) => hub.handle_request(session, req).await,
            None => RpcResponse::err(
                Some(req.id),
                RpcError::from_kind(ErrorKind::Unavailable, "hub shutting down"),
            ),
        }
    }

    async fn handle_notification(&self, session: SessionHandle, notif: RpcNotification) {
        if let Some(hub) = self.0.upgrade() {
            hub.handle_notification(session, notif).await;
        }
    }

    async fn intercept_channel_frame(
        &self,
        session: &SessionHandle,
        frame: Frame,
    ) -> Option<Frame> {
        self.0
            .upgrade()
            .and_then(|hub| hub.relay.intercept_frame(session, frame))
    }

    async fn on_session_closed(&self, conn_id: u64, principal_id: &str) {
        if let Some(hub) = self.0.upgrade() {
            hub.on_session_closed(conn_id, principal_id).await;
        }
    }
}

/// Authoritative Hub runtime assembling storage, blobs, relay, policy, audit, and 8 services.
#[derive(Clone)]
pub struct HubRuntime {
    pub config: Arc<RwLock<HubConfig>>,
    pub storage: StorageHandle,
    pub blobs: BlobManager,
    pub relay: HubRelay,
    pub registry: SessionRegistry,
    pub events: EventBus,
    pub agents: AgentService,
    pub store: StoreService,
    pub inbox: InboxService,
    pub policy: HubPolicyEngine,
    pub audit: AuditLogger,
    dialer: Arc<RwLock<Option<Arc<dyn TransportDialer>>>>,
    reloader: Arc<RwLock<Option<Arc<dyn ConfigReloader>>>>,
    in_progress_idem: Arc<Mutex<HashSet<(String, String, String)>>>,
    rpc_rate: Arc<Mutex<RpcRateLimiter>>,
    started_at: Instant,
    forward_latencies_us: Arc<Mutex<Vec<u64>>>,
    self_weak: Arc<RwLock<Weak<HubRuntime>>>,
    lifecycle: Arc<HubLifecycleGuard>,
}

impl HubRuntime {
    /// Initializes a Hub runtime from `HubConfig`, runs bootstrap principals if DB empty,
    /// and starts background maintenance tasks (1s leases, 15s heartbeats, 60s expiry/GC, 15m scan).
    pub async fn start(
        cfg: HubConfig,
        dialer: Option<Arc<dyn TransportDialer>>,
        reloader: Option<Arc<dyn ConfigReloader>>,
    ) -> Result<Arc<Self>> {
        cfg.validate()?;
        let storage = StorageHandle::open(&cfg.state_dir, cfg.group_commit_max_batch)?;
        let blobs = BlobManager::new(storage.clone());
        let relay = HubRelay::new(cfg.global_relay_buffer_limit_bytes()?);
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
        let audit = AuditLogger::spawn(&cfg.state_dir, cfg.role.as_str());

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

        let lifecycle = Arc::new(HubLifecycleGuard {
            relay: relay.clone(),
            registry: registry.clone(),
            bg_aborts: Mutex::new(Vec::new()),
            local_workers: Mutex::new(Vec::new()),
        });
        let hub = Arc::new(Self {
            config: Arc::new(RwLock::new(cfg.clone())),
            storage,
            blobs,
            relay,
            registry,
            events,
            agents,
            store,
            inbox,
            policy: HubPolicyEngine::new(),
            audit,
            dialer: Arc::new(RwLock::new(dialer.clone())),
            reloader: Arc::new(RwLock::new(reloader)),
            in_progress_idem: Arc::new(Mutex::new(HashSet::new())),
            rpc_rate: Arc::new(Mutex::new(RpcRateLimiter::default())),
            started_at: Instant::now(),
            forward_latencies_us: Arc::new(Mutex::new(Vec::new())),
            self_weak: Arc::new(RwLock::new(Weak::new())),
            lifecycle,
        });
        *hub.self_weak.write().unwrap() = Arc::downgrade(&hub);

        // Start persisted `--via` machine supervisors if a dialer is configured
        if let Some(d) = dialer {
            if let Ok(machines) = hub.storage.list_machines() {
                for m in machines {
                    spawn_via_machine_supervisor(
                        m,
                        hub.storage.clone(),
                        hub.relay.clone(),
                        Arc::clone(&d),
                        hub.weak_session_handler(),
                        hub.registry.clone(),
                        hub.events.clone(),
                    );
                }
            }
        }

        // Background maintenance loops
        hub.spawn_background_tasks();
        Ok(hub)
    }

    fn weak_session_handler(&self) -> Arc<dyn SessionHandler> {
        Arc::new(WeakHubSessionHandler(
            self.self_weak.read().unwrap().clone(),
        ))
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
        self.forward_latencies_us.lock().unwrap().clone()
    }

    /// Applies hot-reloaded Hub quotas/parameters (never overwrites `redb::principals`).
    pub fn apply_reloaded_config(&self, new_cfg: HubConfig) -> Result<Vec<String>> {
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
            "hub.global_relay_buffer_limit".into(),
            "hub.agent_heartbeat_timeout_s".into(),
            "hub.max_blob_size".into(),
            "hub.total_blobs_quota".into(),
            "hub.inbox_*".into(),
            "hub.rpc_rate_limit_per_principal_min".into(),
        ])
    }

    /// Attaches an in-process `"local"` `WorkerRuntime` via `InMemoryTransport::pair`
    /// (`Standalone` / `--with-local-worker` mode), routing both Ch 0 and `Ch >= 1` through `HubRelay`.
    pub fn attach_local_worker(self: &Arc<Self>, worker: Arc<WorkerRuntime>) {
        self.lifecycle
            .local_workers
            .lock()
            .unwrap()
            .push(Arc::clone(&worker));
        let (hub_side, worker_side) =
            InMemoryTransport::pair(TransportKind::LocalIpc, TransportKind::LocalIpc, 256);

        let worker_sess = spawn_framed_session(
            PrincipalRecord::local_admin(),
            worker_side,
            worker.weak_session_handler(),
            worker.registry.clone(),
            SessionConfig {
                is_initiator: true,
                enable_keepalive: false,
                ..SessionConfig::client_default()
            },
        );
        let negotiated = vec![
            FeatureFlag::FramedBinary,
            FeatureFlag::AutomaticInput,
            FeatureFlag::ResizeNotifications,
            FeatureFlag::ExecStderrFrame,
        ];
        worker_sess.set_negotiated_features(negotiated.clone());
        worker.bind_upstream_session(worker_sess);

        let hub_sess = spawn_framed_session(
            PrincipalRecord::local_admin(),
            hub_side,
            self.weak_session_handler(),
            self.registry.clone(),
            SessionConfig {
                is_initiator: false,
                enable_keepalive: false,
                ..SessionConfig::server_default(64, 16)
            },
        );
        hub_sess.set_negotiated_features(negotiated.clone());
        self.relay.register_machine(ConnectedMachine {
            machine_id: "local".to_string(),
            conn_id: hub_sess.conn_id(),
            session: hub_sess,
            capabilities: negotiated,
            os: std::env::consts::OS.to_string(),
            is_via: false,
        });
    }

    fn spawn_background_tasks(self: &Arc<Self>) {
        let mut aborts = self.lifecycle.bg_aborts.lock().unwrap();

        // 1s lease expiry sweeper (holds Weak<HubRuntime> so dropping Hub drops StorageHandle immediately)
        let hub_1s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(hub) = hub_1s.upgrade() else {
                        break;
                    };
                    hub.inbox.sweep_expired_leases().await;
                }
            })
            .abort_handle(),
        );

        // 15s agent heartbeat timeout sweeper
        let hub_15s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(15));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(hub) = hub_15s.upgrade() else {
                        break;
                    };
                    hub.agents.sweep_stale_heartbeats();
                }
            })
            .abort_handle(),
        );

        // 60s periodic maintenance + GC Phase 2
        let hub_60s = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(60));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(hub) = hub_60s.upgrade() else {
                        break;
                    };
                    let now = hub.storage.now_ms();
                    let arch_ms = hub
                        .config
                        .read()
                        .unwrap()
                        .inbox_archive_retention_days
                        .saturating_mul(86_400_000);
                    if let Ok(stale_tmps) =
                        hub.storage.sweep_periodic_maintenance(now, arch_ms).await
                    {
                        for p in stale_tmps {
                            let _ = tokio::fs::remove_file(p).await;
                        }
                    }
                    let _ = hub.blobs.gc_reclaim_expired(now, DEFAULT_GC_GRACE_MS).await;
                }
            })
            .abort_handle(),
        );

        // 15m disk blob GC Phase 1 scan
        let hub_15m = Arc::downgrade(self);
        aborts.push(
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(15 * 60));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(hub) = hub_15m.upgrade() else {
                        break;
                    };
                    let now = hub.storage.now_ms();
                    let _ = hub.blobs.gc_scan_disk_blobs(now).await;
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
            return RpcResponse::err(Some(req.id), err);
        }

        // Per-principal RPC rate limit (exempt system.ping & system.hello)
        if !matches!(req.method.as_str(), "system.ping" | "system.hello") {
            let limit = self.config.read().unwrap().rpc_rate_limit_per_principal_min;
            if let Err(retry_ms) = self
                .rpc_rate
                .lock()
                .unwrap()
                .check(&ctx.principal.id, limit)
            {
                let err = RpcError::from_kind(
                    ErrorKind::RateLimited,
                    "per-principal RPC rate limit exceeded",
                )
                .with_retry_after(retry_ms);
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
                || is_hub_local_stream_method(&req.method))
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

        // Prepare Hub authoritative write idempotency (in-memory `in_progress` Busy lock + 24h redb commit)
        let mut _idem_guard: Option<InProgressIdemGuard> = None;
        let idem_commit: Option<IdempotencyCommit> =
            if HUB_IDEMPOTENT_METHODS.contains(&req.method.as_str()) {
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
        let target_machine_opt = req
            .params
            .get("machine")
            .and_then(Value::as_str)
            .map(ToString::to_string);

        let resp = match method.as_str() {
            // ---- system ----
            "system.hello" => match parse_params::<HelloParams>(&req.params) {
                Ok(p) => ok_json(req.id, handle_hello(session, p, self.events.epoch_id())),
                Err(e) => RpcResponse::err(Some(req.id), e),
            },
            "system.ping" => ok_json(req.id, handle_ping(self.storage.now_ms())),
            "rpc.discover" => RpcResponse::ok(req.id, sheepcote_proto::generate_openrpc_document()),
            "system.status" | "server.status" => {
                let role = self.config.read().unwrap().role.as_str();
                ok_json(
                    req.id,
                    handle_status(
                        role,
                        self.started_at,
                        &self.registry,
                        &self.relay,
                        &self.storage,
                    ),
                )
            }
            "system.reload" => {
                let rel = self.reloader.read().unwrap().clone();
                match handle_reload(rel.as_ref()).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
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

            // ---- store (Hub authoritative) ----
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

            // ---- agent (Hub authoritative) ----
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

            // ---- inbox (Hub authoritative) ----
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

            // ---- events (Hub authoritative) ----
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

            // ---- machine (Hub management) ----
            "machine.add" => match parse_params(&req.params) {
                Ok(p) => {
                    let d = self.dialer.read().unwrap().clone();
                    match hub_machine_add(
                        &self.storage,
                        &self.relay,
                        d.as_ref(),
                        self.weak_session_handler(),
                        self.registry.clone(),
                        self.events.clone(),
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
                Ok(p) => match hub_machine_remove(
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
                match hub_machine_list(&self.storage, &self.relay, &self.policy, &ctx.principal) {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }
            "machine.register_tunnel" => match (session, parse_params(&req.params)) {
                (Some(s), Ok(p)) => match hub_register_tunnel(
                    s,
                    &self.storage,
                    &self.relay,
                    &self.policy,
                    &self.events,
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

    async fn forward_to_worker(
        self: &Arc<Self>,
        session: Option<&SessionHandle>,
        ctx: &CallContext,
        req: RpcRequest,
    ) -> RpcResponse {
        let machine_id = match req.params.get("machine").and_then(Value::as_str) {
            Some(mid) if !mid.is_empty() => mid.to_string(),
            _ => {
                if self.config.read().unwrap().role == HubRole::Standalone {
                    "local".to_string()
                } else {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::NotFound,
                            "pure Hub has no local worker; specify `machine`",
                        ),
                    );
                }
            }
        };

        if let Err(err) = self
            .policy
            .check_machine_allowed(&ctx.principal, &machine_id)
        {
            return RpcResponse::err(Some(req.id), err);
        }

        // Hub-authoritative terminal ownership check BEFORE forwarding to Worker!
        let method = req.method.clone();
        if method.starts_with("terminal.")
            && !matches!(method.as_str(), "terminal.run" | "terminal.list")
        {
            if let Some(tid) = req.params.get("terminal_id").and_then(Value::as_str) {
                match self.storage.get_terminal_owner(&machine_id, tid) {
                    Ok(Some(own)) => {
                        if let Err(err) = self
                            .policy
                            .check_terminal_owner(&ctx.principal, &own.owner_principal_id)
                        {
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
        self.forward_latencies_us
            .lock()
            .unwrap()
            .push(dur.as_micros() as u64);

        // Post-forward response hooks syncing Hub `redb::terminals_active` & multi-user filtering!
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
                    // Overlay Hub authoritative ownership & filter for non-admin principals!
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
                                ctx.principal.is_admin()
                                    || own.owner_principal_id == ctx.principal.id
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
}

#[async_trait]
impl RpcDispatcher for HubRuntime {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(None, ctx, req).await
    }
}

#[async_trait]
impl SessionAcceptor for HubRuntime {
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

#[async_trait]
impl SessionHandler for HubRuntime {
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
                    .handle_emit(&session, &self.relay, params, trace_id.clone())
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

#[async_trait]
impl Authenticator for HubRuntime {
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

#[async_trait]
impl EventStreamSource for HubRuntime {
    async fn subscribe_events(
        &self,
        principal: &PrincipalRecord,
        cursor: Option<EventCursor>,
        scopes: Vec<EventScope>,
    ) -> Result<EventReceiver> {
        Ok(self.events.subscribe(principal.clone(), cursor, scopes))
    }
}

impl HealthMetricsSource for HubRuntime {
    fn health_status(&self) -> HealthSnapshot {
        let role = self.config.read().unwrap().role.as_str().to_string();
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

struct WorkerLifecycleGuard {
    terminals: TerminalService,
    registry: SessionRegistry,
    upstream_session: Arc<Mutex<Option<SessionHandle>>>,
}

impl WorkerLifecycleGuard {
    fn shutdown_all(&self) {
        if let Some(sess) = self.upstream_session.lock().unwrap().take() {
            sess.close();
        }
        self.registry.close_all();
        self.terminals.shutdown();
    }
}

impl Drop for WorkerLifecycleGuard {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

struct WeakWorkerSessionHandler(Weak<WorkerRuntime>);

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
}

/// Worker `core` runtime (zero inbound network listeners; enforces `WorkerLocalSandbox`).
#[derive(Clone)]
pub struct WorkerRuntime {
    pub machine_id: String,
    pub config: Arc<RwLock<WorkerConfig>>,
    pub sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    pub filesystem: FilesystemService,
    pub terminals: TerminalService,
    pub audit: AuditLogger,
    pub registry: SessionRegistry,
    epoch_id: String,
    reloader: Arc<RwLock<Option<Arc<dyn ConfigReloader>>>>,
    upstream_session: Arc<Mutex<Option<SessionHandle>>>,
    local_event_tx: tokio::sync::broadcast::Sender<EventEnvelope>,
    local_event_seq: Arc<std::sync::atomic::AtomicU64>,
    started_at: Instant,
    self_weak: Arc<RwLock<Weak<WorkerRuntime>>>,
    lifecycle: Arc<WorkerLifecycleGuard>,
}

impl WorkerRuntime {
    pub fn new(
        machine_id: String,
        cfg: WorkerConfig,
        holder_bin: Option<PathBuf>,
        custom_holder_spawner: Option<HolderSpawner>,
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
        let (holder, holder_events) =
            HolderClient::new(cfg.state_dir.clone(), holder_bin, custom_holder_spawner);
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
        let audit = AuditLogger::spawn(&cfg.state_dir, "worker");
        let (local_event_tx, _) = tokio::sync::broadcast::channel(512);
        let epoch_id = format!("wep_{}", ulid::Ulid::new());
        let registry = SessionRegistry::new();
        let upstream_session = Arc::new(Mutex::new(None));
        let lifecycle = Arc::new(WorkerLifecycleGuard {
            terminals: terminals.clone(),
            registry: registry.clone(),
            upstream_session: Arc::clone(&upstream_session),
        });

        let worker = Arc::new(Self {
            machine_id: machine_id.clone(),
            config: Arc::new(RwLock::new(cfg)),
            sandbox,
            filesystem,
            terminals,
            audit,
            registry,
            epoch_id: epoch_id.clone(),
            reloader: Arc::new(RwLock::new(None)),
            upstream_session,
            local_event_tx,
            local_event_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            started_at: Instant::now(),
            self_weak: Arc::new(RwLock::new(Weak::new())),
            lifecycle,
        });
        *worker.self_weak.write().unwrap() = Arc::downgrade(&worker);

        // Wire WorkerEvent emission to BOTH upstream Hub tunnel (`events.emit`) AND local `--via` subscribers
        let w_weak = Arc::downgrade(&worker);
        worker
            .terminals
            .set_event_callback(Arc::new(move |ev: WorkerEvent| {
                let Some(w) = w_weak.upgrade() else {
                    return;
                };
                // 1) Forward upstream via `events.emit` notification if connected to Hub
                if let Some(sess) = w.upstream_session.lock().unwrap().clone() {
                    let _ = sess.send_notification(
                        "events.emit",
                        json!({
                            "machine_id": w.machine_id,
                            "event": ev
                        }),
                    );
                }
                // 2) Publish locally for `--via` subscribers
                let seq = w
                    .local_event_seq
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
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
                };
                let _ = w.local_event_tx.send(EventEnvelope {
                    epoch_id: w.epoch_id.clone(),
                    seq,
                    timestamp_ms: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0),
                    trace_id: None,
                    payload,
                });
            }));

        Ok(worker)
    }

    fn weak_session_handler(&self) -> Arc<dyn SessionHandler> {
        Arc::new(WeakWorkerSessionHandler(
            self.self_weak.read().unwrap().clone(),
        ))
    }

    /// Closes Worker's upstream session, local IPC sessions, and holder IPC client cleanly.
    pub fn shutdown(&self) {
        self.lifecycle.shutdown_all();
    }

    pub fn bind_upstream_session(&self, session: SessionHandle) {
        *self.upstream_session.lock().unwrap() = Some(session);
    }

    pub fn set_reloader(&self, reloader: Arc<dyn ConfigReloader>) {
        *self.reloader.write().unwrap() = Some(reloader);
    }

    /// Hot-reloads Worker sandbox & terminal/staging quotas.
    pub fn apply_reloaded_config(&self, new_cfg: WorkerConfig) -> Result<Vec<String>> {
        new_cfg.validate()?;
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
        *self.config.write().unwrap() = new_cfg;
        Ok(vec![
            "worker.machine_allowed_roots".into(),
            "worker.allowed_exec_prefixes".into(),
            "worker.strip_env_prefixes".into(),
            "worker.draft_idle_timeout_s".into(),
            "worker.vt_scrollback_bytes".into(),
            "worker.vt_kitty_image_storage_bytes".into(),
            "worker.max_terminals_per_node".into(),
        ])
    }

    /// Runs the Worker outbound reverse tunnel loop with jittered exponential backoff.
    pub async fn run_reverse_tunnel_loop(
        self: &Arc<Self>,
        dialer: Arc<dyn TransportDialer>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        // Reconnect to any surviving `sheepcote-holder` PTYs before registering with Hub!
        let _ = self.terminals.reconcile_existing_holder().await;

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
                                "framed": true,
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

                    // 2) machine.register_tunnel with surviving active_terminal_ids
                    let active_tids = self.terminals.active_terminal_ids();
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
                                "active_terminal_ids": active_tids
                            }),
                        )
                        .await;

                    // Wait for session close or shutdown
                    loop {
                        if sess.is_closed() || *shutdown.borrow() {
                            sess.close();
                            break;
                        }
                        tokio::select! {
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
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
        let method = req.method.clone();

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
            "system.status" | "server.status" => ok_json(
                req.id,
                StatusResult {
                    role: "worker".to_string(),
                    uptime_s: self.started_at.elapsed().as_secs(),
                    active_sessions: self.registry.count(),
                    active_tunnels: usize::from(self.upstream_session.lock().unwrap().is_some())
                        as u32,
                    active_terminals: self.terminals.active_terminal_ids().len() as u32,
                },
            ),
            "system.reload" => {
                let rel = self.reloader.read().unwrap().clone();
                match handle_reload(rel.as_ref()).await {
                    Ok(r) => ok_json(req.id, r),
                    Err(e) => RpcResponse::err(Some(req.id), e),
                }
            }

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

            // ---- Local events.subscribe (for `--via` Hub event bridge) ----
            "events.subscribe" => match session {
                Some(s) => {
                    let ch = s.alloc_channel();
                    let mut brx = self.local_event_tx.subscribe();
                    let sess = s.clone();
                    tokio::spawn(async move {
                        while let Ok(env) = brx.recv().await {
                            if sess.is_closed() {
                                break;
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

#[async_trait]
impl RpcDispatcher for WorkerRuntime {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse {
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(None, ctx, req).await
    }
}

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

#[async_trait]
impl SessionHandler for WorkerRuntime {
    async fn handle_request(&self, session: SessionHandle, req: RpcRequest) -> RpcResponse {
        let ctx = session.call_context();
        let arc = Arc::new(self.clone());
        arc.dispatch_inner(Some(&session), &ctx, req).await
    }
}
