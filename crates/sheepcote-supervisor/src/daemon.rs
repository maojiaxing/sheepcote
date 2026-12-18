//! Generic Mode A Supervisor daemon (`SupervisorDaemon` & `SupervisorBuilder`):
//! - Dynamic service table with DAG topological startup / reverse-DAG shutdown
//! - Pluggable `ServiceDriver` registry (`ProcessDriver`, `HttpDriver`, `LocalRpcDriver`, custom)
//! - Declarative `services.d/*.toml` hot-reload with permission checks, duplicate rejection,
//!   and automatic graceful drain+stop on deleted services (ID-1)
//! - Compatible JSON-RPC 2.0 NDJSON control plane (`service.*`, `service.ensure` + `holder.ensure`
//!   alias, `config.reload`, multi-track `update.*`, `bundle.*`, ID-2)
//! - Pluggable `UpdateHook` for host-specific preflight & smoke checks (ID-3)

use crate::client::{
    BundleActivateParams, BundleRollbackParams, BundleStatusParams, BundleTrackReport,
    ConfigReloadParams, ConfigReloadResult, HolderEnsureParams, OperationAcceptedResult,
    SecuritySummary, ServiceActionParams, ServiceEnsureParams, ServiceEnsureResult,
    ServiceStatusReport, SupervisorRestartParams, SupervisorStatusResult, SupervisorStopParams,
    UpdateCheckParams, UpdateRollbackParams, UpdateStartParams, UpdateStatusParams,
    UpdateStatusResult,
};
use crate::driver::{
    AdoptionOutcome, DriverContext, DriverRegistry, ProbeOutcome, ReloadRequest, ServiceDriver,
    SpawnPlan,
};
use crate::ipc::rpc::{
    read_ndjson_line, write_ndjson, LineReadOutcome, RpcError, RpcRequest, RpcResponse,
    SUPERVISOR_MAX_LINE_BYTES,
};
use crate::ipc::{LocalListener, LocalPeerCred, LocalStream};
use crate::layout::{AppLayout, VersionState};
use crate::process::health::{
    Clock, FailureDecision, FailureKind, ObservationOutcome, ObservationTracker,
    ServiceHealthTracker, ServiceState, SystemClock, CIRCUIT_FAILURE_THRESHOLD,
    FAST_PING_INTERVAL_MS, UPDATE_OBSERVATION_MS,
};
use crate::process::{
    is_service_lock_held, verify_record_matches_os, LiveProcess, RuntimeRecordGuard,
    ServiceLockGuard, ServiceRuntimeRecord,
};
use crate::service::{
    load_and_merge_services, HandoverStrategy, ReloadStrategy, ServiceId, ServiceLifecycle,
    ServiceSpec, UpdatePolicy,
};
use crate::update::{
    current_target_triple, sha256_bytes_hex, sha256_file_hex, NoopUpdateHook, PreflightDecision,
    PreflightInput, ShutdownIntent, SupervisorAuditEntry, SupervisorPersistentState,
    TrustedReleaseKeys, UpdateHook, UpdatePhase, UpdateTransaction, VersionStore,
};
use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::sync::{Mutex, Notify};

/// Result returned when `SupervisorDaemon::run` exits cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorExitReason {
    Stop,
    Restart,
    Upgrade,
}

/// Builder configuring a generic Mode A `SupervisorDaemon`.
pub struct SupervisorBuilder {
    layout: AppLayout,
    running_version: String,
    fallback_runtime_bin: Option<PathBuf>,
    release_keys: TrustedReleaseKeys,
    drivers: DriverRegistry,
    services: Vec<ServiceSpec>,
    update_hook: Arc<dyn UpdateHook>,
    clock: Arc<dyn Clock>,
    observation_duration_ms: u64,
    drain_timeout: Duration,
    endpoint_name: String,
    enable_services_d: bool,
    startup_grace: Duration,
}

impl SupervisorBuilder {
    pub fn new(layout: AppLayout) -> Self {
        Self {
            layout,
            running_version: env!("CARGO_PKG_VERSION").to_string(),
            fallback_runtime_bin: None,
            release_keys: TrustedReleaseKeys::empty(),
            drivers: DriverRegistry::with_builtins(),
            services: Vec::new(),
            update_hook: Arc::new(NoopUpdateHook),
            clock: Arc::new(SystemClock::new()),
            observation_duration_ms: UPDATE_OBSERVATION_MS,
            drain_timeout: Duration::from_secs(30),
            endpoint_name: "supervisor.sock".to_string(),
            enable_services_d: true,
            startup_grace: Duration::from_secs(2),
        }
    }

    pub fn running_version(mut self, version: impl Into<String>) -> Self {
        self.running_version = version.into();
        self
    }

    pub fn fallback_runtime_bin(mut self, path: PathBuf) -> Self {
        self.fallback_runtime_bin = Some(path);
        self
    }

    pub fn release_keys(mut self, keys: TrustedReleaseKeys) -> Self {
        self.release_keys = keys;
        self
    }

    pub fn register_driver(
        mut self,
        kind: impl Into<String>,
        driver: Arc<dyn ServiceDriver>,
    ) -> Self {
        self.drivers.register(kind, driver);
        self
    }

    pub fn register_service(mut self, spec: ServiceSpec) -> Self {
        self.services.push(spec);
        self
    }

    pub fn update_hook(mut self, hook: Arc<dyn UpdateHook>) -> Self {
        self.update_hook = hook;
        self
    }

    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn observation_duration_ms(mut self, ms: u64) -> Self {
        self.observation_duration_ms = ms;
        self
    }

    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain_timeout = timeout;
        self
    }

    pub fn endpoint_name(mut self, name: impl Into<String>) -> Self {
        self.endpoint_name = name.into();
        self
    }

    pub fn enable_services_d(mut self, enable: bool) -> Self {
        self.enable_services_d = enable;
        self
    }

    pub fn startup_grace(mut self, grace: Duration) -> Self {
        self.startup_grace = grace;
        self
    }

    pub fn build(self) -> Result<SupervisorDaemon> {
        Ok(SupervisorDaemon { config: self })
    }
}

/// Generic Mode A single-machine Supervisor daemon.
pub struct SupervisorDaemon {
    config: SupervisorBuilder,
}

struct ServiceSlot {
    spec: ServiceSpec,
    desired_running: bool,
    tracker: ServiceHealthTracker,
    process: Option<LiveProcess>,
    ready: bool,
    degraded: bool,
    active_slot: Option<String>,
    standby_slot: Option<String>,
    fd_handover_degraded: bool,
}

impl ServiceSlot {
    fn new(spec: ServiceSpec, persisted_failures: Vec<u64>) -> Self {
        let desired = spec.enabled && matches!(spec.lifecycle, ServiceLifecycle::Persistent);
        let policy = spec.health.clone();
        Self {
            spec,
            desired_running: desired,
            tracker: ServiceHealthTracker::with_policy(persisted_failures, policy),
            process: None,
            ready: false,
            degraded: false,
            active_slot: None,
            standby_slot: None,
            fd_handover_degraded: false,
        }
    }

    fn status_report(
        &mut self,
        current_version: &str,
        config_digest: &str,
        now_unix_ms: u64,
    ) -> ServiceStatusReport {
        let failures_in_window = self.tracker.prune_and_count_failures(now_unix_ms) as u32;
        ServiceStatusReport {
            service: self.spec.id.as_str().to_string(),
            enabled: self.spec.enabled,
            desired_running: self.desired_running,
            state: self.tracker.state,
            pid: self.process.as_ref().map(|p| p.pid),
            generation: self
                .process
                .as_ref()
                .map(|p| p.generation.clone())
                .or_else(|| self.tracker.generation.clone()),
            running_version: self.process.as_ref().map(|p| p.version.clone()),
            current_version: current_version.to_string(),
            ready: self.ready,
            degraded: self.degraded,
            active_slot: self.active_slot.clone(),
            standby_slot: self.standby_slot.clone(),
            fd_handover_degraded: self.fd_handover_degraded,
            config_digest: Some(config_digest.to_string()),
            last_probe_at_ms: self.tracker.last_probe_unix_ms,
            consecutive_probe_failures: self.tracker.consecutive_probe_failures,
            restart_failures_in_window: failures_in_window,
            restart_budget_limit: CIRCUIT_FAILURE_THRESHOLD as u32,
            backoff_level: self.tracker.backoff_level,
            next_retry_at_ms: self.tracker.next_retry_unix_ms,
            circuit_open_until_ms: self.tracker.circuit_open_until_unix_ms,
            last_error: self.tracker.last_error.clone(),
        }
    }
}

struct RecordedOperation {
    method: String,
    params_digest: String,
    response: Value,
}

struct DaemonState {
    layout: AppLayout,
    running_version: String,
    fallback_runtime_bin: Option<PathBuf>,
    release_keys: TrustedReleaseKeys,
    drivers: DriverRegistry,
    programmatic_services: Vec<ServiceSpec>,
    update_hook: Arc<dyn UpdateHook>,
    clock: Arc<dyn Clock>,
    observation_duration_ms: u64,
    drain_timeout: Duration,
    enable_services_d: bool,
    startup_grace: Duration,

    generation: String,
    pid: u32,
    config_digest: String,
    version_store: VersionStore,
    tracks: BTreeMap<String, VersionState>,
    bundles: BTreeMap<String, BundleTrackReport>,
    persistent: SupervisorPersistentState,
    slots: BTreeMap<ServiceId, ServiceSlot>,
    start_order: Vec<ServiceId>,
    active_update: Option<UpdateTransaction>,
    recovery_required: bool,
    recovery_reason: Option<String>,
    operations: HashMap<String, RecordedOperation>,
    shutdown_intent: Option<ShutdownIntent>,
}

impl DaemonState {
    fn driver_ctx(&self) -> DriverContext {
        DriverContext {
            layout: self.layout.clone(),
            runtime_dir: self.layout.runtime_dir.clone(),
            config_path: if self.layout.config_file.exists() {
                Some(self.layout.config_file.clone())
            } else {
                None
            },
            supervisor_pid: self.pid,
            supervisor_generation: self.generation.clone(),
            startup_grace: self.startup_grace,
        }
    }

    fn primary_track_id(&self) -> &str {
        &self.layout.identity.primary_track_id
    }

    fn track_version_state(&self, track_id: &str) -> VersionState {
        self.tracks
            .get(track_id)
            .cloned()
            .unwrap_or_else(|| VersionState {
                current: self.running_version.clone(),
                previous: None,
            })
    }

    fn resolve_track_bin(&self, track_id: &str, version: &str) -> Option<PathBuf> {
        let bin_name = if self.layout.is_primary_track(track_id) {
            self.layout.identity.runtime_bin.as_str()
        } else {
            track_id
        };
        if let Ok(p) = self.layout.track_binary_path(track_id, version, bin_name) {
            if p.is_file() {
                return Some(p);
            }
        }
        if self.layout.is_primary_track(track_id) {
            if let Some(ref fb) = self.fallback_runtime_bin {
                if fb.is_file() {
                    return Some(fb.clone());
                }
            }
        }
        None
    }

    fn save_persistent(&mut self) {
        for (id, slot) in &self.slots {
            self.persistent.recent_failures_unix_ms.insert(
                id.as_str().to_string(),
                slot.tracker.export_recent_failures(),
            );
        }
        let _ = self
            .persistent
            .save_atomic(&self.layout.supervisor_state_json_path());
    }

    fn build_update_status(&self, track_filter: Option<&str>) -> UpdateStatusResult {
        if let Some(ref tx) = self.active_update {
            let matches = track_filter
                .map(|t| tx.track_id.as_deref().unwrap_or(self.primary_track_id()) == t)
                .unwrap_or(true);
            if matches {
                return UpdateStatusResult {
                    active: !tx.phase.is_terminal(),
                    track_id: tx
                        .track_id
                        .clone()
                        .or_else(|| Some(self.primary_track_id().to_string())),
                    operation_id: Some(tx.operation_id.clone()),
                    phase: Some(tx.phase),
                    from_version: Some(tx.from.clone()),
                    to_version: Some(tx.to.clone()),
                    available_version: self.persistent.available_version.clone(),
                    last_check_at_ms: self.persistent.last_update_check_ms,
                    last_error: tx
                        .last_error
                        .clone()
                        .or_else(|| self.recovery_reason.clone()),
                    rollback_attempted: tx.rollback_attempted,
                    recovery_required: self.recovery_required
                        || tx.phase == UpdatePhase::RecoveryRequired,
                    unverified_services: tx.unverified_services.clone(),
                };
            }
        }
        UpdateStatusResult {
            active: false,
            track_id: track_filter
                .map(ToString::to_string)
                .or_else(|| Some(self.primary_track_id().to_string())),
            operation_id: None,
            phase: None,
            from_version: None,
            to_version: None,
            available_version: self.persistent.available_version.clone(),
            last_check_at_ms: self.persistent.last_update_check_ms,
            last_error: self
                .recovery_reason
                .clone()
                .or_else(|| self.persistent.last_update_error.clone()),
            rollback_attempted: false,
            recovery_required: self.recovery_required,
            unverified_services: Vec::new(),
        }
    }

    fn build_status(&mut self) -> SupervisorStatusResult {
        let now_unix = self.clock.now_unix_ms();
        let primary_tid = self.primary_track_id().to_string();
        let primary_state = self.track_version_state(&primary_tid);
        let cfg_digest = self.config_digest.clone();

        let mut services = BTreeMap::new();
        let ids: Vec<ServiceId> = self.slots.keys().cloned().collect();
        for id in ids {
            let tid = self.slots[&id]
                .spec
                .track_id
                .clone()
                .unwrap_or_else(|| primary_tid.clone());
            let cur_ver = self.track_version_state(&tid).current;
            if let Some(slot) = self.slots.get_mut(&id) {
                services.insert(
                    id.as_str().to_string(),
                    slot.status_report(&cur_ver, &cfg_digest, now_unix),
                );
            }
        }

        SupervisorStatusResult {
            pid: self.pid,
            generation: self.generation.clone(),
            running_version: self.running_version.clone(),
            current_version: primary_state.current,
            previous_version: primary_state.previous,
            install_mode: self.layout.mode,
            config_path: if self.layout.config_file.exists() {
                Some(self.layout.config_file.display().to_string())
            } else {
                None
            },
            config_digest: Some(cfg_digest),
            services,
            tracks: self.tracks.clone(),
            bundles: self.bundles.clone(),
            update: self.build_update_status(None),
            security_summary: SecuritySummary {
                install_mode: self.layout.mode,
                signature_verification: "ed25519_raw_manifest_required".to_string(),
                local_endpoint_auth: if cfg!(unix) {
                    "unix_0700_dir_0600_sock_so_peercred".to_string()
                } else {
                    "windows_user_sid_dacl_pipe_pid".to_string()
                },
                peer_pid_enforced: true,
            },
        }
    }
}

struct DaemonCore {
    state: Mutex<DaemonState>,
    ensure_lock: Mutex<()>,
    update_lock: Mutex<()>,
    shutdown_notify: Notify,
}

impl SupervisorDaemon {
    /// Runs the generic Mode A Supervisor daemon until stopped or restarted.
    pub async fn run(
        self,
        mut external_shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SupervisorExitReason> {
        let cfg = self.config;
        let lock_guard = ServiceLockGuard::acquire(&cfg.layout.runtime_dir, "supervisor")?;
        let listener = LocalListener::bind_in_dir(&cfg.layout.runtime_dir, &cfg.endpoint_name)
            .with_context(|| {
                format!(
                    "failed binding supervisor endpoint `{}` in {}",
                    cfg.endpoint_name,
                    cfg.layout.runtime_dir.display()
                )
            })?;

        let generation = format!("sup-{}", ulid::Ulid::new());
        let pid = std::process::id();
        let sup_record = ServiceRuntimeRecord::for_current_process(
            "supervisor",
            generation.clone(),
            cfg.running_version.clone(),
            true,
            Some(pid),
            Some(generation.clone()),
            Some(listener.endpoint_string()),
        );
        let record_guard = RuntimeRecordGuard::write(&cfg.layout.runtime_dir, &sup_record)?;

        let (merged_specs, start_order, config_digest) =
            load_specs_from_disk(&cfg.services, &cfg.layout, cfg.enable_services_d)?;

        let version_store = VersionStore::new(cfg.layout.clone());
        let mut tracks = BTreeMap::new();
        let primary_tid = cfg.layout.identity.primary_track_id.clone();
        let primary_vs = version_store
            .read_track_state(&primary_tid)?
            .unwrap_or_else(|| VersionState {
                current: cfg.running_version.clone(),
                previous: None,
            });
        tracks.insert(primary_tid.clone(), primary_vs);

        for spec in merged_specs.values() {
            if let Some(ref tid) = spec.track_id {
                if !tracks.contains_key(tid) {
                    let vs = version_store
                        .read_track_state(tid)?
                        .unwrap_or_else(|| VersionState {
                            current: cfg.running_version.clone(),
                            previous: None,
                        });
                    tracks.insert(tid.clone(), vs);
                }
            }
        }

        let persistent =
            SupervisorPersistentState::load_or_default(&cfg.layout.supervisor_state_json_path());
        let mut slots = BTreeMap::new();
        for (id, spec) in merged_specs {
            let failures = persistent
                .recent_failures_unix_ms
                .get(id.as_str())
                .cloned()
                .unwrap_or_default();
            slots.insert(id, ServiceSlot::new(spec, failures));
        }

        let core = Arc::new(DaemonCore {
            state: Mutex::new(DaemonState {
                layout: cfg.layout,
                running_version: cfg.running_version,
                fallback_runtime_bin: cfg.fallback_runtime_bin,
                release_keys: cfg.release_keys,
                drivers: cfg.drivers,
                programmatic_services: cfg.services,
                update_hook: cfg.update_hook,
                clock: cfg.clock,
                observation_duration_ms: cfg.observation_duration_ms,
                drain_timeout: cfg.drain_timeout,
                enable_services_d: cfg.enable_services_d,
                startup_grace: cfg.startup_grace,
                generation,
                pid,
                config_digest,
                version_store,
                tracks,
                bundles: BTreeMap::new(),
                persistent,
                slots,
                start_order,
                active_update: None,
                recovery_required: false,
                recovery_reason: None,
                operations: HashMap::new(),
                shutdown_intent: None,
            }),
            ensure_lock: Mutex::new(()),
            update_lock: Mutex::new(()),
            shutdown_notify: Notify::new(),
        });

        // 1. Startup adoption + cold-start in DAG topological order
        startup_adopt_and_start(&core).await;

        // 2. Background supervision loop
        let loop_core = Arc::clone(&core);
        let (loop_stop_tx, mut loop_stop_rx) = tokio::sync::watch::channel(false);
        let sup_loop_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            loop {
                tokio::select! {
                    _ = loop_stop_rx.changed() => {
                        if *loop_stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        supervision_tick(&loop_core).await;
                    }
                }
            }
        });

        // 3. Management RPC accept loop
        let exit_intent = loop {
            tokio::select! {
                _ = external_shutdown.changed() => {
                    if *external_shutdown.borrow() {
                        let mut st = core.state.lock().await;
                        let intent = st.shutdown_intent.unwrap_or(ShutdownIntent::Stop);
                        st.shutdown_intent = Some(intent);
                        break intent;
                    }
                }
                _ = core.shutdown_notify.notified() => {
                    let st = core.state.lock().await;
                    if let Some(intent) = st.shutdown_intent {
                        break intent;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok(stream) => {
                            let c = Arc::clone(&core);
                            tokio::spawn(async move {
                                if let Err(e) = handle_connection(stream, c).await {
                                    tracing::debug!(error = %e, "supervisor client connection ended");
                                }
                            });
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "supervisor accept error");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        };

        let _ = loop_stop_tx.send(true);
        let _ = sup_loop_task.await;

        // 4. Exit semantics:
        // - Stop: drain & stop persistent services in reverse DAG order; leave OnDemand services alive!
        // - Restart / Upgrade: keep all services alive for seamless adoption!
        match exit_intent {
            ShutdownIntent::Stop => {
                stop_all_persistent_reverse_dag(&core).await;
                core.state.lock().await.save_persistent();
                drop(listener);
                drop(record_guard);
                drop(lock_guard);
                Ok(SupervisorExitReason::Stop)
            }
            ShutdownIntent::Restart => {
                core.state.lock().await.save_persistent();
                drop(listener);
                drop(record_guard);
                drop(lock_guard);
                Ok(SupervisorExitReason::Restart)
            }
            ShutdownIntent::Upgrade => {
                core.state.lock().await.save_persistent();
                drop(listener);
                drop(record_guard);
                drop(lock_guard);
                Ok(SupervisorExitReason::Upgrade)
            }
        }
    }
}

fn load_specs_from_disk(
    programmatic: &[ServiceSpec],
    layout: &AppLayout,
    enable_services_d: bool,
) -> Result<(BTreeMap<ServiceId, ServiceSpec>, Vec<ServiceId>, String)> {
    let mut digest_input = Vec::new();
    let main_toml = if layout.config_file.exists() {
        let raw = std::fs::read_to_string(&layout.config_file)
            .with_context(|| format!("failed reading {}", layout.config_file.display()))?;
        digest_input.extend_from_slice(raw.as_bytes());
        Some(raw)
    } else {
        None
    };

    let services_d = if enable_services_d {
        let d = layout.services_d_dir();
        if d.is_dir() {
            if let Ok(rd) = std::fs::read_dir(&d) {
                let mut files: Vec<PathBuf> = rd
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("toml"))
                    .collect();
                files.sort();
                for f in files {
                    if let Ok(bytes) = std::fs::read(&f) {
                        digest_input.extend_from_slice(f.to_string_lossy().as_bytes());
                        digest_input.extend_from_slice(&bytes);
                    }
                }
            }
        }
        Some(d)
    } else {
        None
    };

    let (specs, order) = load_and_merge_services(
        programmatic,
        main_toml.as_deref(),
        services_d.as_deref(),
        layout.mode,
    )?;
    let digest = sha256_bytes_hex(&digest_input);
    Ok((specs, order, digest))
}

async fn startup_adopt_and_start(core: &Arc<DaemonCore>) {
    let order: Vec<ServiceId> = { core.state.lock().await.start_order.clone() };

    // 1. Adopt existing processes for every registered service
    for id in &order {
        let (ctx, spec, driver) = {
            let st = core.state.lock().await;
            let Some(slot) = st.slots.get(id) else {
                continue;
            };
            let Ok(drv) = st.drivers.get(&slot.spec.driver_kind) else {
                continue;
            };
            (st.driver_ctx(), slot.spec.clone(), drv)
        };

        let outcome = driver.adopt(&ctx, &spec).await;
        let mut st = core.state.lock().await;
        let now_mono = st.clock.monotonic_ms();
        let now_unix = st.clock.now_unix_ms();
        if let Some(slot) = st.slots.get_mut(id) {
            match outcome {
                AdoptionOutcome::Adopted {
                    record,
                    ready,
                    degraded,
                    ..
                } => {
                    let record = *record;
                    let gen = record.generation.clone();
                    let ver = record.version.clone();
                    let pid = record.pid;
                    let slot_name = record.slot.clone();
                    slot.tracker.mark_starting(gen.clone(), now_mono);
                    slot.tracker.mark_running(&gen, now_mono, now_unix);
                    slot.ready = ready;
                    slot.degraded = degraded;
                    slot.active_slot = slot_name.clone();
                    slot.process = Some(LiveProcess {
                        pid,
                        generation: gen,
                        version: ver,
                        record,
                        child: None,
                        control_token: None,
                        slot: slot_name,
                    });
                }
                AdoptionOutcome::OwnershipConflict { reason } => {
                    slot.tracker.state = ServiceState::OwnershipConflict;
                    slot.tracker.last_error = Some(reason);
                    slot.ready = false;
                }
                AdoptionOutcome::Absent => {
                    slot.tracker.mark_stopped();
                    slot.ready = false;
                }
            }
        }
    }

    // 2. Cold-start missing enabled Persistent services in DAG topological order
    let mut failed_hard: BTreeSet<ServiceId> = BTreeSet::new();
    for id in &order {
        let (should_start, blocked_by) = {
            let st = core.state.lock().await;
            let Some(slot) = st.slots.get(id) else {
                continue;
            };
            let blocked = slot
                .spec
                .depends_on
                .iter()
                .find(|dep| failed_hard.contains(*dep))
                .cloned();
            let start = slot.spec.enabled
                && matches!(slot.spec.lifecycle, ServiceLifecycle::Persistent)
                && slot.desired_running
                && slot.process.is_none()
                && slot.tracker.state == ServiceState::Stopped;
            (start, blocked)
        };
        if let Some(dep) = blocked_by {
            tracing::warn!(
                service = %id,
                dependency = %dep,
                "skipping cold-start because hard dependency failed"
            );
            continue;
        }
        if should_start {
            if let Err(e) = start_service_slot(core, id, None).await {
                tracing::warn!(service = %id, error = %e, "initial cold-start failed");
                let is_soft = {
                    core.state
                        .lock()
                        .await
                        .slots
                        .get(id)
                        .is_some_and(|s| s.spec.soft_dependency)
                };
                if !is_soft {
                    failed_hard.insert(id.clone());
                }
            }
        }
    }
}

async fn start_service_slot(
    core: &Arc<DaemonCore>,
    id: &ServiceId,
    override_version: Option<&str>,
) -> Result<()> {
    let (ctx, spec, driver, launch, gen) = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(anyhow!("supervisor is in recovery_required state"));
        }
        let primary_tid = st.primary_track_id().to_string();
        let (spec, track_id) = {
            let slot = st
                .slots
                .get(id)
                .ok_or_else(|| anyhow!("unknown service `{id}`"))?;
            let tid = slot
                .spec
                .track_id
                .clone()
                .unwrap_or_else(|| primary_tid.clone());
            (slot.spec.clone(), tid)
        };
        let driver = st.drivers.get(&spec.driver_kind)?;
        let version = override_version
            .map(ToString::to_string)
            .unwrap_or_else(|| st.track_version_state(&track_id).current);
        let track_bin = st.resolve_track_bin(&track_id, &version);
        let gen = format!("{}-{}", id.as_str(), ulid::Ulid::new());
        let now_mono = st.clock.monotonic_ms();

        if is_service_lock_held(&st.layout.runtime_dir, id.as_str()) {
            if let Some(slot) = st.slots.get_mut(id) {
                slot.tracker.state = ServiceState::OwnershipConflict;
                slot.tracker.last_error = Some(format!("{}.lock is already held", id.as_str()));
            }
            return Err(anyhow!(
                "ownership_conflict: {}.lock is already held",
                id.as_str()
            ));
        }

        let ctx = st.driver_ctx();
        let launch = SpawnPlan {
            generation: gen.clone(),
            version,
            track_bin,
            slot: None,
            bind_addr: None,
            extra_env: BTreeMap::new(),
            #[cfg(unix)]
            listen_fds: Vec::new(),
        };

        if let Some(slot) = st.slots.get_mut(id) {
            slot.desired_running = true;
            slot.ready = false;
            slot.tracker.mark_starting(gen.clone(), now_mono);
        }
        (ctx, spec, driver, launch, gen)
    };

    match driver.spawn(&ctx, &spec, launch).await {
        Ok(live) => {
            let mut st = core.state.lock().await;
            let mono = st.clock.monotonic_ms();
            let unix = st.clock.now_unix_ms();
            if let Some(slot) = st.slots.get_mut(id) {
                slot.ready = true;
                slot.degraded = false;
                slot.tracker.mark_running(&gen, mono, unix);
                slot.process = Some(live);
            }
            Ok(())
        }
        Err(e) => {
            let mut st = core.state.lock().await;
            let mono = st.clock.monotonic_ms();
            let unix = st.clock.now_unix_ms();
            if let Some(slot) = st.slots.get_mut(id) {
                let desired = slot.desired_running;
                let kind = if e.to_string().contains("exit status: 78") {
                    FailureKind::NonRetryable
                } else {
                    FailureKind::Retryable
                };
                slot.tracker
                    .record_failure(&gen, kind, desired, false, mono, unix, e.to_string());
            }
            st.save_persistent();
            Err(e)
        }
    }
}

async fn stop_service_slot(
    core: &Arc<DaemonCore>,
    id: &ServiceId,
    keep_desired: bool,
    drain_first: bool,
) -> Result<()> {
    let (ctx, spec, driver, proc_opt, drain_timeout) = {
        let mut st = core.state.lock().await;
        let ctx = st.driver_ctx();
        let drain_timeout = st.drain_timeout;
        let (spec, proc_opt) = {
            let Some(slot) = st.slots.get_mut(id) else {
                return Err(anyhow!("unknown service `{id}`"));
            };
            if !keep_desired {
                slot.desired_running = false;
            }
            slot.ready = false;
            if slot.process.is_some() {
                slot.tracker.state = if drain_first {
                    ServiceState::Draining
                } else {
                    ServiceState::Stopping
                };
            } else {
                slot.tracker.mark_stopped();
            }
            (slot.spec.clone(), slot.process.take())
        };
        let driver = st.drivers.get(&spec.driver_kind)?;
        (ctx, spec, driver, proc_opt, drain_timeout)
    };

    if let Some(mut live) = proc_opt {
        if drain_first {
            let _ = driver.drain(&ctx, &spec, &live, drain_timeout).await;
        }
        let stop_deadline = Duration::from_millis(spec.health.graceful_stop_timeout_ms);
        let res = driver.stop(&ctx, &spec, &mut live, stop_deadline).await;
        let mut st = core.state.lock().await;
        if let Some(slot) = st.slots.get_mut(id) {
            slot.tracker.mark_stopped();
        }
        res?;
    }
    Ok(())
}

async fn stop_all_persistent_reverse_dag(core: &Arc<DaemonCore>) {
    let reverse_order: Vec<ServiceId> = {
        let st = core.state.lock().await;
        st.start_order.iter().rev().cloned().collect()
    };
    for id in reverse_order {
        let is_persistent = {
            let st = core.state.lock().await;
            st.slots.get(&id).is_some_and(|s| {
                matches!(s.spec.lifecycle, ServiceLifecycle::Persistent) && s.process.is_some()
            })
        };
        if is_persistent {
            let _ = stop_service_slot(core, &id, false, true).await;
        }
    }
}

async fn supervision_tick(core: &Arc<DaemonCore>) {
    let (in_update, recovery_req, ids, now_mono, now_unix) = {
        let st = core.state.lock().await;
        let in_upd = st
            .active_update
            .as_ref()
            .is_some_and(|tx| !tx.phase.is_terminal());
        (
            in_upd,
            st.recovery_required,
            st.start_order.clone(),
            st.clock.monotonic_ms(),
            st.clock.now_unix_ms(),
        )
    };

    // Always reap OnDemand services without auto-restarting them
    for id in &ids {
        let mut st = core.state.lock().await;
        if let Some(slot) = st.slots.get_mut(id) {
            if matches!(slot.spec.lifecycle, ServiceLifecycle::OnDemand { .. }) {
                if let Some(ref mut p) = slot.process {
                    if p.try_poll_exit().is_some() {
                        slot.process = None;
                        slot.ready = false;
                        slot.tracker.mark_stopped();
                    }
                }
            }
        }
    }

    if in_update || recovery_req {
        return;
    }

    for id in &ids {
        // 1. Check unexpected exit for Persistent services
        let exited = {
            let mut st = core.state.lock().await;
            if let Some(slot) = st.slots.get_mut(id) {
                if !matches!(slot.spec.lifecycle, ServiceLifecycle::Persistent) {
                    None
                } else if let Some(ref mut p) = slot.process {
                    if let Some(code) = p.try_poll_exit() {
                        let gen = p.generation.clone();
                        slot.process = None;
                        slot.ready = false;
                        Some((gen, code))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((gen, code)) = exited {
            let mut st = core.state.lock().await;
            if let Some(slot) = st.slots.get_mut(id) {
                let desired = slot.desired_running;
                let kind = if code == Some(78) {
                    FailureKind::NonRetryable
                } else {
                    FailureKind::Retryable
                };
                let dec = slot.tracker.record_failure(
                    &gen,
                    kind,
                    desired,
                    false,
                    now_mono,
                    now_unix,
                    format!("{id} exited unexpectedly (code={code:?})"),
                );
                if !matches!(dec, FailureDecision::Ignored) {
                    st.save_persistent();
                }
            }
            continue;
        }

        // 2. Due health probe
        let probe_info = {
            let st = core.state.lock().await;
            st.slots.get(id).and_then(|slot| {
                if matches!(slot.spec.lifecycle, ServiceLifecycle::Persistent)
                    && slot.process.is_some()
                    && slot.tracker.is_probe_due(now_mono)
                {
                    let drv = st.drivers.get(&slot.spec.driver_kind).ok()?;
                    let live = slot.process.as_ref()?;
                    let rec_clone = live.record.clone();
                    let gen = live.generation.clone();
                    let ver = live.version.clone();
                    let pid = live.pid;
                    let tok = live.control_token.clone();
                    let sl = live.slot.clone();
                    Some((
                        st.driver_ctx(),
                        slot.spec.clone(),
                        drv,
                        LiveProcess {
                            pid,
                            generation: gen.clone(),
                            version: ver,
                            record: rec_clone,
                            child: None,
                            control_token: tok,
                            slot: sl,
                        },
                        gen,
                    ))
                } else {
                    None
                }
            })
        };

        if let Some((ctx, spec, drv, live_snap, gen)) = probe_info {
            let outcome = drv.probe(&ctx, &spec, &live_snap).await;
            let mut hung = false;
            {
                let mut st = core.state.lock().await;
                let m = st.clock.monotonic_ms();
                let u = st.clock.now_unix_ms();
                if let Some(slot) = st.slots.get_mut(id) {
                    match outcome {
                        ProbeOutcome::Healthy {
                            ready, degraded, ..
                        } => {
                            slot.ready = ready;
                            slot.degraded = degraded;
                            slot.tracker.on_probe_success(&gen, m, u);
                        }
                        ProbeOutcome::Unhealthy { reason } => {
                            if slot.tracker.on_probe_failure(&gen, m, u, reason) {
                                hung = true;
                            }
                        }
                    }
                }
            }
            if hung {
                let _ = stop_service_slot(core, id, true, false).await;
                let mut st = core.state.lock().await;
                let m = st.clock.monotonic_ms();
                let u = st.clock.now_unix_ms();
                if let Some(slot) = st.slots.get_mut(id) {
                    let desired = slot.desired_running;
                    slot.tracker.record_failure(
                        &gen,
                        FailureKind::Retryable,
                        desired,
                        false,
                        m,
                        u,
                        "hung: consecutive probe failures reached limit",
                    );
                }
                st.save_persistent();
            }
            continue;
        }

        // 3. Due backoff or half-open trial retry
        let due_retry = {
            let mut st = core.state.lock().await;
            if let Some(slot) = st.slots.get_mut(id) {
                if matches!(slot.spec.lifecycle, ServiceLifecycle::Persistent)
                    && slot.desired_running
                    && slot.process.is_none()
                    && slot.tracker.is_retry_due(now_mono)
                {
                    if slot.tracker.state == ServiceState::CircuitOpen {
                        slot.tracker.half_open_trial = true;
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if due_retry {
            let _ = start_service_slot(core, id, None).await;
        }
    }
}

async fn handle_connection(stream: LocalStream, core: Arc<DaemonCore>) -> Result<()> {
    let peer_cred = stream.peer_credentials().unwrap_or_default();
    let (r, mut w) = tokio::io::split(stream);
    let mut reader = BufReader::new(r);

    loop {
        match read_ndjson_line(&mut reader, SUPERVISOR_MAX_LINE_BYTES).await? {
            LineReadOutcome::Eof => return Ok(()),
            LineReadOutcome::TooLarge => {
                let resp = RpcResponse::err(
                    None,
                    RpcError::invalid_params(format!(
                        "supervisor message exceeded {SUPERVISOR_MAX_LINE_BYTES} byte limit"
                    )),
                );
                write_ndjson(&mut w, &resp).await?;
                return Ok(());
            }
            LineReadOutcome::Line(line) => {
                let trimmed = line.trim_ascii();
                if trimmed.is_empty() {
                    continue;
                }
                let resp = match serde_json::from_slice::<RpcRequest>(trimmed) {
                    Ok(req) => dispatch_request(&core, peer_cred, req).await,
                    Err(e) => RpcResponse::err(
                        None,
                        RpcError::invalid_params(format!("parse error: {e}")),
                    ),
                };
                write_ndjson(&mut w, &resp).await?;
            }
        }
    }
}

async fn dispatch_request(
    core: &Arc<DaemonCore>,
    peer_cred: LocalPeerCred,
    req: RpcRequest,
) -> RpcResponse {
    if let Err(err) = req.validate() {
        return RpcResponse::err(Some(req.id), err);
    }

    let op_id = req
        .params
        .get("operation_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let params_digest = sha256_bytes_hex(&serde_json::to_vec(&req.params).unwrap_or_default());

    if let Some(ref oid) = op_id {
        let st = core.state.lock().await;
        if let Some(prev) = st.operations.get(oid) {
            if prev.method == req.method && prev.params_digest == params_digest {
                return RpcResponse::ok(req.id, prev.response.clone());
            }
            return RpcResponse::err(
                Some(req.id),
                RpcError::invalid_params(format!(
                    "operation_id `{oid}` already used with different method or parameters"
                )),
            );
        }
    }

    let result: Result<Value, RpcError> = match req.method.as_str() {
        "supervisor.status" => {
            let mut st = core.state.lock().await;
            let status = st.build_status();
            serde_json::to_value(status).map_err(|e| RpcError::internal(e.to_string()))
        }
        "supervisor.stop" => {
            let p: SupervisorStopParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            let intent = p.intent.unwrap_or(ShutdownIntent::Stop);
            let oid = op_id
                .clone()
                .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
            {
                let mut st = core.state.lock().await;
                st.shutdown_intent = Some(intent);
                let ts = st.clock.now_unix_ms();
                let gen = st.generation.clone();
                st.persistent.record_audit(SupervisorAuditEntry {
                    ts_ms: ts,
                    actor_pid: peer_cred.pid,
                    actor_uid: peer_cred.uid,
                    operation_id: Some(oid.clone()),
                    action: format!("supervisor.{intent:?}").to_lowercase(),
                    version: None,
                    artifact_sha256: None,
                    generation: Some(gen),
                    outcome: "accepted".into(),
                    reason: None,
                });
            }
            core.shutdown_notify.notify_one();
            Ok(json!(OperationAcceptedResult {
                accepted: true,
                operation_id: oid,
                phase: "stopping".into(),
                message: None,
            }))
        }
        "supervisor.restart" => {
            let _p: SupervisorRestartParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            let oid = op_id
                .clone()
                .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
            {
                let mut st = core.state.lock().await;
                if st
                    .active_update
                    .as_ref()
                    .is_some_and(|tx| !tx.phase.is_terminal())
                {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::busy("update transaction is active; cannot restart supervisor"),
                    );
                }
                st.shutdown_intent = Some(ShutdownIntent::Restart);
            }
            core.shutdown_notify.notify_one();
            Ok(json!(OperationAcceptedResult {
                accepted: true,
                operation_id: oid,
                phase: "restarting".into(),
                message: None,
            }))
        }
        "service.status" => match serde_json::from_value::<ServiceActionParams>(req.params.clone())
        {
            Ok(p) => {
                let id = match ServiceId::new(&p.service) {
                    Ok(i) => i,
                    Err(e) => {
                        return RpcResponse::err(
                            Some(req.id),
                            RpcError::invalid_params(e.to_string()),
                        )
                    }
                };
                let mut st = core.state.lock().await;
                let now_unix = st.clock.now_unix_ms();
                let primary_tid = st.primary_track_id().to_string();
                let cfg_digest = st.config_digest.clone();
                let Some(tid) = st
                    .slots
                    .get(&id)
                    .map(|s| s.spec.track_id.clone().unwrap_or(primary_tid))
                else {
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::not_found(format!("unknown service `{}`", p.service)),
                    );
                };
                let cur_ver = st.track_version_state(&tid).current;
                let report =
                    st.slots
                        .get_mut(&id)
                        .unwrap()
                        .status_report(&cur_ver, &cfg_digest, now_unix);
                serde_json::to_value(report).map_err(|e| RpcError::internal(e.to_string()))
            }
            Err(e) => Err(RpcError::invalid_params(e.to_string())),
        },
        "service.start" => {
            match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
                Ok(p) => handle_service_start(core, peer_cred, p).await,
                Err(e) => Err(RpcError::invalid_params(e.to_string())),
            }
        }
        "service.stop" => match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
            Ok(p) => handle_service_stop(core, peer_cred, p).await,
            Err(e) => Err(RpcError::invalid_params(e.to_string())),
        },
        "service.restart" => {
            match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
                Ok(p) => handle_service_restart(core, peer_cred, p).await,
                Err(e) => Err(RpcError::invalid_params(e.to_string())),
            }
        }
        "service.reload" => match serde_json::from_value::<ServiceActionParams>(req.params.clone())
        {
            Ok(p) => handle_service_reload(core, peer_cred, p).await,
            Err(e) => Err(RpcError::invalid_params(e.to_string())),
        },
        "service.ensure" => match serde_json::from_value::<ServiceEnsureParams>(req.params.clone())
        {
            Ok(p) => handle_service_ensure(core, peer_cred, p).await,
            Err(e) => Err(RpcError::invalid_params(e.to_string())),
        },
        // Compatibility alias for Sheepcote Worker (`holder.ensure`, ID-2)
        "holder.ensure" => {
            let p: HolderEnsureParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_service_ensure(
                core,
                peer_cred,
                ServiceEnsureParams {
                    service: "holder".to_string(),
                    caller_generation: p.worker_generation,
                },
            )
            .await
        }
        "config.reload" => {
            let p: ConfigReloadParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_config_reload(core, peer_cred, p).await
        }
        "update.status" => {
            let p: UpdateStatusParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            let st = core.state.lock().await;
            serde_json::to_value(st.build_update_status(p.track_id.as_deref()))
                .map_err(|e| RpcError::internal(e.to_string()))
        }
        "update.check" => {
            let p: UpdateCheckParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            let oid = p
                .operation_id
                .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
            let mut st = core.state.lock().await;
            let now = st.clock.now_unix_ms();
            st.persistent.last_update_check_ms = Some(now);
            let avail = st.persistent.available_version.clone();
            st.save_persistent();
            Ok(json!(OperationAcceptedResult {
                accepted: true,
                operation_id: oid,
                phase: "checked".into(),
                message: avail.map(|v| format!("available version: {v}")),
            }))
        }
        "update.start" => match serde_json::from_value::<UpdateStartParams>(req.params.clone()) {
            Ok(p) => handle_update_start(core, peer_cred, p).await,
            Err(e) => Err(RpcError::invalid_params(e.to_string())),
        },
        "update.rollback" => {
            let p: UpdateRollbackParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_update_rollback(core, peer_cred, p).await
        }
        "bundle.status" => {
            let p: BundleStatusParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            let st = core.state.lock().await;
            let filtered: BTreeMap<String, BundleTrackReport> = match p.track_id {
                Some(ref tid) => st
                    .bundles
                    .get(tid)
                    .map(|b| BTreeMap::from([(tid.clone(), b.clone())]))
                    .unwrap_or_default(),
                None => st.bundles.clone(),
            };
            serde_json::to_value(filtered).map_err(|e| RpcError::internal(e.to_string()))
        }
        "bundle.activate" => {
            match serde_json::from_value::<BundleActivateParams>(req.params.clone()) {
                Ok(p) => handle_bundle_activate(core, peer_cred, p).await,
                Err(e) => Err(RpcError::invalid_params(e.to_string())),
            }
        }
        "bundle.rollback" => {
            match serde_json::from_value::<BundleRollbackParams>(req.params.clone()) {
                Ok(p) => handle_bundle_rollback(core, peer_cred, p).await,
                Err(e) => Err(RpcError::invalid_params(e.to_string())),
            }
        }
        other => Err(RpcError::not_found(format!(
            "unknown supervisor method `{other}`"
        ))),
    };

    match result {
        Ok(val) => {
            if let Some(oid) = op_id {
                let mut st = core.state.lock().await;
                st.operations.insert(
                    oid,
                    RecordedOperation {
                        method: req.method,
                        params_digest,
                        response: val.clone(),
                    },
                );
            }
            RpcResponse::ok(req.id, val)
        }
        Err(err) => RpcResponse::err(Some(req.id), err),
    }
}

async fn handle_service_start(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let id = ServiceId::new(&p.service).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let already_running = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::unavailable(
                "supervisor is in recovery_required state",
            ));
        }
        let slot = st
            .slots
            .get_mut(&id)
            .ok_or_else(|| RpcError::not_found(format!("unknown service `{id}`")))?;
        slot.desired_running = true;
        slot.process.is_some()
    };
    if !already_running {
        start_service_slot(core, &id, None)
            .await
            .map_err(|e| RpcError::internal(e.to_string()))?;
    }
    record_service_audit(core, peer, &oid, format!("service.start:{id}"), "ok").await;
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "running".into(),
        message: None,
    }))
}

async fn handle_service_stop(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let id = ServiceId::new(&p.service).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    stop_service_slot(core, &id, false, true)
        .await
        .map_err(|e| RpcError::internal(e.to_string()))?;
    record_service_audit(core, peer, &oid, format!("service.stop:{id}"), "ok").await;
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "stopped".into(),
        message: None,
    }))
}

async fn handle_service_restart(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let id = ServiceId::new(&p.service).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    {
        let mut st = core.state.lock().await;
        let slot = st
            .slots
            .get_mut(&id)
            .ok_or_else(|| RpcError::not_found(format!("unknown service `{id}`")))?;
        slot.tracker.reset_for_manual_restart();
        st.save_persistent();
    }
    stop_service_slot(core, &id, true, true)
        .await
        .map_err(|e| RpcError::internal(e.to_string()))?;
    start_service_slot(core, &id, None)
        .await
        .map_err(|e| RpcError::internal(e.to_string()))?;
    record_service_audit(core, peer, &oid, format!("service.restart:{id}"), "ok").await;
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "running".into(),
        message: None,
    }))
}

async fn handle_service_reload(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let id = ServiceId::new(&p.service).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    reload_single_service(core, &id)
        .await
        .map_err(|e| RpcError::internal(e.to_string()))?;
    record_service_audit(core, peer, &oid, format!("service.reload:{id}"), "ok").await;
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "reloaded".into(),
        message: None,
    }))
}

async fn reload_single_service(core: &Arc<DaemonCore>, id: &ServiceId) -> Result<()> {
    let (ctx, spec, driver, live_snap, req) = {
        let st = core.state.lock().await;
        let slot = st
            .slots
            .get(id)
            .ok_or_else(|| anyhow!("unknown service `{id}`"))?;
        let Some(ref live) = slot.process else {
            return Ok(());
        };
        let drv = st.drivers.get(&slot.spec.driver_kind)?;
        let req = ReloadRequest {
            supervisor_generation: st.generation.clone(),
            config_digest: Some(st.config_digest.clone()),
            bundle_track: None,
            bundle_version: None,
        };
        (
            st.driver_ctx(),
            slot.spec.clone(),
            drv,
            LiveProcess {
                pid: live.pid,
                generation: live.generation.clone(),
                version: live.version.clone(),
                record: live.record.clone(),
                child: None,
                control_token: live.control_token.clone(),
                slot: live.slot.clone(),
            },
            req,
        )
    };

    match spec.reload {
        ReloadStrategy::None => Ok(()),
        ReloadStrategy::Restart => {
            stop_service_slot(core, id, true, true).await?;
            start_service_slot(core, id, None).await
        }
        ReloadStrategy::SignalSighup | ReloadStrategy::DriverReload | ReloadStrategy::BlueGreen => {
            let ack = driver.reload(&ctx, &spec, &live_snap, req).await?;
            if ack.restart_required {
                stop_service_slot(core, id, true, true).await?;
                start_service_slot(core, id, None).await?;
            }
            Ok(())
        }
    }
}

async fn handle_service_ensure(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ServiceEnsureParams,
) -> Result<Value, RpcError> {
    let id = ServiceId::new(&p.service).map_err(|e| RpcError::invalid_params(e.to_string()))?;

    // Check caller authorization if `allowed_ensure_callers` is configured
    {
        let st = core.state.lock().await;
        let slot = st
            .slots
            .get(&id)
            .ok_or_else(|| RpcError::not_found(format!("unknown service `{id}`")))?;
        if !slot.spec.allowed_ensure_callers.is_empty() {
            let caller_pid = peer.pid.ok_or_else(|| {
                RpcError::forbidden("service.ensure rejected: peer PID could not be verified")
            })?;
            let mut authorized = false;
            for allowed in &slot.spec.allowed_ensure_callers {
                if let Some(caller_slot) = st.slots.get(allowed) {
                    if let Some(ref proc_h) = caller_slot.process {
                        if proc_h.pid == caller_pid && verify_record_matches_os(&proc_h.record) {
                            let gen_ok = p
                                .caller_generation
                                .as_deref()
                                .map(|g| g == proc_h.generation)
                                .unwrap_or(true);
                            if gen_ok {
                                authorized = true;
                                break;
                            }
                        }
                    }
                }
            }
            if !authorized {
                return Err(RpcError::forbidden(format!(
                    "service.ensure for `{id}` rejected: peer pid {caller_pid} is not an authorized managed service"
                )));
            }
        }
    }

    let _guard = core.ensure_lock.lock().await;

    // 1. Check already-tracked process
    {
        let mut st = core.state.lock().await;
        let rdir = st.layout.runtime_dir.clone();
        if let Some(slot) = st.slots.get_mut(&id) {
            if let Some(ref mut p) = slot.process {
                if p.try_poll_exit().is_none() && is_service_lock_held(&rdir, id.as_str()) {
                    return Ok(json!(ServiceEnsureResult {
                        ready: true,
                        pid: p.pid,
                        generation: p.generation.clone(),
                        version: p.version.clone(),
                        endpoint: p.record.endpoint.clone().unwrap_or_default(),
                        degraded: slot.degraded,
                    }));
                }
                slot.process = None;
                slot.tracker.mark_stopped();
            }
        }
    }

    // 2. Try adopting existing surviving process
    let (ctx, spec, driver) = {
        let st = core.state.lock().await;
        let slot = st
            .slots
            .get(&id)
            .ok_or_else(|| RpcError::not_found(format!("unknown service `{id}`")))?;
        let drv = st
            .drivers
            .get(&slot.spec.driver_kind)
            .map_err(|e| RpcError::internal(e.to_string()))?;
        (st.driver_ctx(), slot.spec.clone(), drv)
    };

    match driver.adopt(&ctx, &spec).await {
        AdoptionOutcome::Adopted {
            record,
            ready,
            degraded,
            ..
        } => {
            let record = *record;
            let res = ServiceEnsureResult {
                ready,
                pid: record.pid,
                generation: record.generation.clone(),
                version: record.version.clone(),
                endpoint: record.endpoint.clone().unwrap_or_default(),
                degraded,
            };
            let mut st = core.state.lock().await;
            let mono = st.clock.monotonic_ms();
            let unix = st.clock.now_unix_ms();
            if let Some(slot) = st.slots.get_mut(&id) {
                slot.ready = ready;
                slot.degraded = degraded;
                slot.tracker.mark_starting(record.generation.clone(), mono);
                slot.tracker.mark_running(&record.generation, mono, unix);
                slot.process = Some(LiveProcess {
                    pid: record.pid,
                    generation: record.generation.clone(),
                    version: record.version.clone(),
                    record,
                    child: None,
                    control_token: None,
                    slot: None,
                });
            }
            return Ok(json!(res));
        }
        AdoptionOutcome::OwnershipConflict { reason } => {
            return Err(RpcError::conflict(format!("ownership_conflict: {reason}")));
        }
        AdoptionOutcome::Absent => {}
    }

    // 3. Spawn on-demand service
    start_service_slot(core, &id, None)
        .await
        .map_err(|e| RpcError::unavailable(format!("failed ensuring `{id}`: {e}")))?;

    let st = core.state.lock().await;
    let slot = st
        .slots
        .get(&id)
        .ok_or_else(|| RpcError::internal("service vanished after start"))?;
    let p = slot
        .process
        .as_ref()
        .ok_or_else(|| RpcError::internal("service process missing after start"))?;
    Ok(json!(ServiceEnsureResult {
        ready: slot.ready,
        pid: p.pid,
        generation: p.generation.clone(),
        version: p.version.clone(),
        endpoint: p.record.endpoint.clone().unwrap_or_default(),
        degraded: slot.degraded,
    }))
}

/// Handles `config.reload`:
/// 1. Validates main config + `services.d/*.toml` (permissions, duplicates, DAG cycles)
/// 2. Gracefully drains & stops services removed from `services.d/` and removes them from slot table (ID-1)
/// 3. Adds and starts newly added enabled Persistent services in DAG order
/// 4. Dispatches `ReloadStrategy` to existing running services
async fn handle_config_reload(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: ConfigReloadParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));

    // Phase 1: Validate & parse whole batch before mutating any state
    let (new_specs, new_order, new_digest, removed_ids, added_ids, existing_ids) = {
        let st = core.state.lock().await;
        let (specs, order, digest) =
            load_specs_from_disk(&st.programmatic_services, &st.layout, st.enable_services_d)
                .map_err(|e| RpcError::invalid_params(format!("config reload rejected: {e}")))?;

        let old_keys: BTreeSet<ServiceId> = st.slots.keys().cloned().collect();
        let new_keys: BTreeSet<ServiceId> = specs.keys().cloned().collect();

        // Remove in reverse old DAG order
        let removed: Vec<ServiceId> = st
            .start_order
            .iter()
            .rev()
            .filter(|id| !new_keys.contains(*id))
            .cloned()
            .collect();
        let added: Vec<ServiceId> = order
            .iter()
            .filter(|id| !old_keys.contains(*id))
            .cloned()
            .collect();
        let existing: Vec<ServiceId> = order
            .iter()
            .filter(|id| old_keys.contains(*id))
            .cloned()
            .collect();
        (specs, order, digest, removed, added, existing)
    };

    // Phase 2a: Gracefully drain & stop deleted services, then remove from slot table (ID-1)
    for id in &removed_ids {
        let _ = stop_service_slot(core, id, false, true).await;
    }

    // Phase 2b: Apply updated specs & DAG order atomically to slot table
    {
        let mut st = core.state.lock().await;
        for id in &removed_ids {
            st.slots.remove(id);
        }
        for id in &added_ids {
            if let Some(spec) = new_specs.get(id) {
                let failures = st
                    .persistent
                    .recent_failures_unix_ms
                    .get(id.as_str())
                    .cloned()
                    .unwrap_or_default();
                st.slots
                    .insert(id.clone(), ServiceSlot::new(spec.clone(), failures));
            }
        }
        for id in &existing_ids {
            if let (Some(slot), Some(spec)) = (st.slots.get_mut(id), new_specs.get(id)) {
                slot.spec = spec.clone();
                slot.tracker.policy = spec.health.clone();
                if !spec.enabled {
                    slot.desired_running = false;
                }
            }
        }
        st.start_order = new_order;
        st.config_digest = new_digest.clone();
    }

    // Phase 2c: Stop newly disabled existing services, start newly added enabled services, reload running ones
    for id in &existing_ids {
        let should_stop = {
            let st = core.state.lock().await;
            st.slots
                .get(id)
                .is_some_and(|s| !s.spec.enabled && s.process.is_some())
        };
        if should_stop {
            let _ = stop_service_slot(core, id, false, true).await;
        }
    }

    for id in &added_ids {
        let should_start = {
            let st = core.state.lock().await;
            st.slots.get(id).is_some_and(|s| {
                s.spec.enabled && matches!(s.spec.lifecycle, ServiceLifecycle::Persistent)
            })
        };
        if should_start {
            let _ = start_service_slot(core, id, None).await;
        }
    }

    let mut reloaded_services = Vec::new();
    for id in &existing_ids {
        let is_running = {
            let st = core.state.lock().await;
            st.slots.get(id).is_some_and(|s| s.process.is_some())
        };
        if is_running && reload_single_service(core, id).await.is_ok() {
            reloaded_services.push(id.as_str().to_string());
        }
    }

    record_service_audit(core, peer, &oid, "config.reload".into(), "ok").await;

    Ok(json!(ConfigReloadResult {
        reloaded: true,
        config_digest: new_digest,
        added_services: added_ids.iter().map(|i| i.as_str().to_string()).collect(),
        removed_services: removed_ids.iter().map(|i| i.as_str().to_string()).collect(),
        reloaded_services,
        restart_required: false,
        immutable_fields: Vec::new(),
    }))
}

async fn handle_update_start(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    params: UpdateStartParams,
) -> Result<Value, RpcError> {
    let oid = params
        .operation_id
        .clone()
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));

    let (
        layout,
        keys,
        hook,
        running_ver,
        track_id,
        committed_cur,
        config_digest,
        staging_root,
        bin_name,
    ) = {
        let st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::unavailable(
                "supervisor is in recovery_required state",
            ));
        }
        if let Some(ref tx) = st.active_update {
            if !tx.phase.is_terminal() {
                return Err(RpcError::busy(format!(
                    "update transaction `{}` is already active",
                    tx.operation_id
                )));
            }
        }
        let tid = params
            .track_id
            .clone()
            .unwrap_or_else(|| st.primary_track_id().to_string());
        let staging_root = st
            .layout
            .track_staging_dir(&tid)
            .map_err(|e| RpcError::invalid_params(e))?;
        let cur = st.track_version_state(&tid).current;
        let bname = if st.layout.is_primary_track(&tid) {
            st.layout.identity.runtime_bin.clone()
        } else {
            tid.clone()
        };
        (
            st.layout.clone(),
            st.release_keys.clone(),
            Arc::clone(&st.update_hook),
            st.running_version.clone(),
            tid,
            cur,
            st.config_digest.clone(),
            staging_root,
            bname,
        )
    };

    let staged_dir = match params.staged_dir {
        Some(ref p_str) => {
            let p = PathBuf::from(p_str);
            let canon_staging =
                std::fs::canonicalize(&staging_root).unwrap_or_else(|_| staging_root.clone());
            let canon_cand = std::fs::canonicalize(&p).map_err(|e| {
                RpcError::invalid_params(format!("staged_dir `{p_str}` invalid: {e}"))
            })?;
            if !canon_cand.starts_with(&canon_staging) {
                return Err(RpcError::forbidden(
                    "staged_dir must reside inside track staging/ directory",
                ));
            }
            canon_cand
        }
        None => {
            let ver = params.version.as_deref().ok_or_else(|| {
                RpcError::invalid_params("update.start requires staged_dir or version")
            })?;
            crate::layout::validate_version_segment(ver).map_err(RpcError::invalid_params)?;
            staging_root.join(ver)
        }
    };

    let manifest_raw = std::fs::read(staged_dir.join("manifest.json"))
        .map_err(|e| RpcError::invalid_params(format!("missing staged manifest.json: {e}")))?;
    let sig_raw = std::fs::read(staged_dir.join("manifest.sig"))
        .map_err(|e| RpcError::invalid_params(format!("missing staged manifest.sig: {e}")))?;
    let manifest = keys
        .verify_manifest_raw(&manifest_raw, &sig_raw)
        .map_err(|e| RpcError::invalid_params(format!("manifest verification failed: {e}")))?;

    let target_triple = current_target_triple();
    let artifact = manifest
        .artifacts
        .iter()
        .find(|a| a.target == target_triple)
        .ok_or_else(|| {
            RpcError::invalid_params(format!(
                "manifest does not contain an artifact for target `{target_triple}`"
            ))
        })?;
    let staged_bin = staged_dir.join(&bin_name);
    let actual_sha = sha256_file_hex(&staged_bin).map_err(|e| {
        RpcError::invalid_params(format!("staged binary missing or unreadable: {e}"))
    })?;
    if !artifact.runtime_sha256.is_empty()
        && !actual_sha.eq_ignore_ascii_case(&artifact.runtime_sha256)
    {
        return Err(RpcError::invalid_params(format!(
            "staged binary SHA-256 mismatch: expected {}, got {actual_sha}",
            artifact.runtime_sha256
        )));
    }

    let data_rollback_safe = match hook.preflight(&PreflightInput {
        track_id: &track_id,
        manifest: &manifest,
        staged_dir: &staged_dir,
        running_supervisor_version: &running_ver,
        committed_current_version: &committed_cur,
        target_triple,
    }) {
        PreflightDecision::Allow { data_rollback_safe } => data_rollback_safe,
        PreflightDecision::Defer { reason } => return Err(RpcError::unavailable(reason)),
        PreflightDecision::Reject { reason } => return Err(RpcError::invalid_params(reason)),
    };

    let store = VersionStore::new(layout.clone());
    store
        .promote_staged_binary(
            &track_id,
            &manifest.version,
            &bin_name,
            &staged_bin,
            &actual_sha,
        )
        .map_err(|e| RpcError::conflict(e.to_string()))?;

    let now_unix = core.state.lock().await.clock.now_unix_ms();
    let tx = UpdateTransaction {
        operation_id: oid.clone(),
        track_id: Some(track_id.clone()),
        from: committed_cur,
        to: manifest.version.clone(),
        phase: UpdatePhase::Preparing,
        artifact_sha256: actual_sha,
        started_at_ms: now_unix,
        config_digest,
        rollback_attempted: false,
        data_rollback_safe,
        drained_services: Vec::new(),
        stopped_services: Vec::new(),
        candidate_generations: BTreeMap::new(),
        restored_services: Vec::new(),
        unverified_services: Vec::new(),
        last_error: None,
    };
    let tx_path = layout
        .track_transaction_path(&track_id)
        .map_err(RpcError::internal)?;
    tx.write_atomic(&tx_path)
        .map_err(|e| RpcError::internal(e.to_string()))?;

    {
        let mut st = core.state.lock().await;
        st.active_update = Some(tx.clone());
    }
    record_service_audit(
        core,
        peer,
        &oid,
        format!("update.start:{track_id}"),
        "accepted",
    )
    .await;

    let core_bg = Arc::clone(core);
    tokio::spawn(async move {
        execute_track_update(core_bg, tx, tx_path, false).await;
    });

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "preparing".into(),
        message: None,
    }))
}

async fn handle_update_rollback(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    params: UpdateRollbackParams,
) -> Result<Value, RpcError> {
    let oid = params
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let (tx, tx_path) = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::unavailable(
                "supervisor is in recovery_required state",
            ));
        }
        let tid = params
            .track_id
            .unwrap_or_else(|| st.primary_track_id().to_string());
        let vs = st.track_version_state(&tid);
        let prev = vs
            .previous
            .ok_or_else(|| RpcError::not_found(format!("no previous version on track `{tid}`")))?;
        let now_unix = st.clock.now_unix_ms();
        let tx = UpdateTransaction {
            operation_id: oid.clone(),
            track_id: Some(tid.clone()),
            from: vs.current,
            to: prev,
            phase: UpdatePhase::Preparing,
            artifact_sha256: String::new(),
            started_at_ms: now_unix,
            config_digest: st.config_digest.clone(),
            rollback_attempted: false,
            data_rollback_safe: true,
            drained_services: Vec::new(),
            stopped_services: Vec::new(),
            candidate_generations: BTreeMap::new(),
            restored_services: Vec::new(),
            unverified_services: Vec::new(),
            last_error: None,
        };
        let tx_path = st
            .layout
            .track_transaction_path(&tid)
            .map_err(RpcError::internal)?;
        tx.write_atomic(&tx_path)
            .map_err(|e| RpcError::internal(e.to_string()))?;
        st.active_update = Some(tx.clone());
        (tx, tx_path)
    };

    record_service_audit(core, peer, &oid, "update.rollback".into(), "accepted").await;
    let core_bg = Arc::clone(core);
    tokio::spawn(async move {
        execute_track_update(core_bg, tx, tx_path, true).await;
    });

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "preparing".into(),
        message: Some("rollback initiated".into()),
    }))
}

async fn execute_track_update(
    core: Arc<DaemonCore>,
    mut tx: UpdateTransaction,
    tx_path: PathBuf,
    is_manual_rollback: bool,
) {
    let _guard = core.update_lock.lock().await;
    let (track_id, obs_ms, hook, participating) = {
        let st = core.state.lock().await;
        let tid = tx
            .track_id
            .clone()
            .unwrap_or_else(|| st.primary_track_id().to_string());
        let services: Vec<ServiceId> = st
            .start_order
            .iter()
            .filter(|id| {
                st.slots.get(*id).is_some_and(|s| {
                    let s_tid = s.spec.track_id.as_deref().unwrap_or(st.primary_track_id());
                    s_tid == tid
                        && s.spec.enabled
                        && matches!(s.spec.lifecycle, ServiceLifecycle::Persistent)
                        && s.spec.update_policy != UpdatePolicy::DeferUntilIdle
                        && matches!(s.spec.handover, HandoverStrategy::StopThenStart)
                })
            })
            .cloned()
            .collect();
        (
            tid,
            st.observation_duration_ms,
            Arc::clone(&st.update_hook),
            services,
        )
    };

    // Stop participating services in reverse DAG order
    tx.phase = UpdatePhase::Stopping;
    let _ = tx.write_atomic(&tx_path);
    core.state.lock().await.active_update = Some(tx.clone());

    for id in participating.iter().rev() {
        let _ = stop_service_slot(&core, id, true, true).await;
        tx.stopped_services.push(id.as_str().to_string());
    }

    // Start candidates in DAG order
    tx.phase = UpdatePhase::Starting;
    let _ = tx.write_atomic(&tx_path);
    core.state.lock().await.active_update = Some(tx.clone());

    let mut failed_reason: Option<String> = None;
    for id in &participating {
        if let Err(e) = start_service_slot(&core, id, Some(&tx.to)).await {
            failed_reason = Some(format!("candidate `{id}` failed startup: {e}"));
            break;
        }
    }

    // Observation phase
    if failed_reason.is_none() && !participating.is_empty() && obs_ms > 0 {
        tx.phase = UpdatePhase::Observing;
        let _ = tx.write_atomic(&tx_path);
        core.state.lock().await.active_update = Some(tx.clone());

        let start_mono = core.state.lock().await.clock.monotonic_ms();
        let mut obs = ObservationTracker::new(start_mono, obs_ms);
        let probe_interval_ms = FAST_PING_INTERVAL_MS.min(obs_ms.max(50));

        loop {
            tokio::time::sleep(Duration::from_millis(probe_interval_ms.min(500))).await;
            let mut all_ok = true;
            for id in &participating {
                let probe_snap = {
                    let mut st = core.state.lock().await;
                    let ctx = st.driver_ctx();
                    let snap_opt = if let Some(slot) = st.slots.get_mut(id) {
                        if let Some(ref mut p) = slot.process {
                            if p.try_poll_exit().is_some() {
                                all_ok = false;
                                None
                            } else {
                                Some((
                                    slot.spec.clone(),
                                    LiveProcess {
                                        pid: p.pid,
                                        generation: p.generation.clone(),
                                        version: p.version.clone(),
                                        record: p.record.clone(),
                                        child: None,
                                        control_token: p.control_token.clone(),
                                        slot: p.slot.clone(),
                                    },
                                ))
                            }
                        } else {
                            all_ok = false;
                            None
                        }
                    } else {
                        None
                    };
                    snap_opt.and_then(|(spec, snap)| {
                        st.drivers
                            .get(&spec.driver_kind)
                            .ok()
                            .map(|d| (ctx, spec, d, snap))
                    })
                };
                if let Some((ctx, spec, drv, snap)) = probe_snap {
                    if matches!(
                        drv.probe(&ctx, &spec, &snap).await,
                        ProbeOutcome::Unhealthy { .. }
                    ) {
                        all_ok = false;
                    }
                }
                if !all_ok {
                    break;
                }
            }
            let now_mono = core.state.lock().await.clock.monotonic_ms();
            match if all_ok {
                obs.on_probe_ok(now_mono)
            } else {
                obs.on_probe_fail()
            } {
                ObservationOutcome::Continue => {}
                ObservationOutcome::Passed => break,
                ObservationOutcome::Rollback => {
                    failed_reason = Some("candidate failed observation window".to_string());
                    break;
                }
            }
        }
    }

    if failed_reason.is_none() {
        if let Err(e) = hook.verify_activated(&track_id, &tx.to) {
            failed_reason = Some(format!("post-activation hook failed: {e}"));
        }
    }

    if let Some(reason) = failed_reason {
        // Automatic single rollback
        tx.phase = UpdatePhase::RollingBack;
        tx.rollback_attempted = true;
        tx.last_error = Some(reason.clone());
        let _ = tx.write_atomic(&tx_path);
        core.state.lock().await.active_update = Some(tx.clone());

        for id in participating.iter().rev() {
            let _ = stop_service_slot(&core, id, true, false).await;
        }
        let mut rb_ok = true;
        for id in &participating {
            if start_service_slot(&core, id, Some(&tx.from)).await.is_err() {
                rb_ok = false;
            }
        }
        let mut st = core.state.lock().await;
        if rb_ok {
            let _ = UpdateTransaction::remove_file(&tx_path);
            if !is_manual_rollback && !tx.artifact_sha256.is_empty() {
                st.persistent
                    .mark_artifact_rejected(tx.to.clone(), tx.artifact_sha256.clone());
            }
            st.persistent.last_update_error =
                Some(format!("rolled back {} -> {}: {reason}", tx.to, tx.from));
            st.active_update = None;
        } else {
            tx.phase = UpdatePhase::RecoveryRequired;
            let _ = tx.write_atomic(&tx_path);
            st.recovery_required = true;
            st.recovery_reason = Some(format!("rollback failed: {reason}"));
            st.active_update = Some(tx);
        }
        st.save_persistent();
        return;
    }

    // Commit track state.json
    tx.phase = UpdatePhase::Committing;
    let _ = tx.write_atomic(&tx_path);
    let new_vs = VersionState {
        current: tx.to.clone(),
        previous: Some(tx.from.clone()),
    };
    let mut st = core.state.lock().await;
    if let Err(e) = st.version_store.write_track_state(&track_id, &new_vs) {
        st.recovery_required = true;
        st.recovery_reason = Some(format!("failed committing state.json: {e}"));
        st.save_persistent();
        return;
    }
    st.tracks.insert(track_id.clone(), new_vs);
    let _ = UpdateTransaction::remove_file(&tx_path);
    st.active_update = None;
    st.persistent.last_update_error = None;
    st.save_persistent();
}

async fn handle_bundle_activate(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: BundleActivateParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let archive_path = p
        .archive_path
        .as_deref()
        .map(Path::new)
        .ok_or_else(|| RpcError::invalid_params("bundle.activate requires archive_path"))?;
    let manifest_path = p
        .manifest_path
        .as_deref()
        .map(Path::new)
        .ok_or_else(|| RpcError::invalid_params("bundle.activate requires manifest_path"))?;
    let sig_path = p
        .signature_path
        .as_deref()
        .map(Path::new)
        .ok_or_else(|| RpcError::invalid_params("bundle.activate requires signature_path"))?;

    let (keys, store) = {
        let st = core.state.lock().await;
        (st.release_keys.clone(), st.version_store.clone())
    };
    let manifest_raw =
        std::fs::read(manifest_path).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let sig_raw = std::fs::read(sig_path).map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let manifest = keys
        .verify_manifest_raw(&manifest_raw, &sig_raw)
        .map_err(|e| RpcError::invalid_params(e.to_string()))?;
    let archive_sha =
        sha256_file_hex(archive_path).map_err(|e| RpcError::invalid_params(e.to_string()))?;

    let root_dir = store
        .promote_staged_bundle(&p.track_id, &manifest.version, archive_path)
        .map_err(|e| RpcError::internal(e.to_string()))?;
    let prev = store
        .read_track_state(&p.track_id)
        .ok()
        .flatten()
        .map(|s| s.current);
    let new_vs = VersionState {
        current: manifest.version.clone(),
        previous: prev.clone(),
    };
    store
        .write_track_state(&p.track_id, &new_vs)
        .map_err(|e| RpcError::internal(e.to_string()))?;

    {
        let mut st = core.state.lock().await;
        st.tracks.insert(p.track_id.clone(), new_vs);
        st.bundles.insert(
            p.track_id.clone(),
            BundleTrackReport {
                track_id: p.track_id.clone(),
                current_version: Some(manifest.version.clone()),
                previous_version: prev,
                root_dir: Some(root_dir.display().to_string()),
                digest: Some(archive_sha),
            },
        );
    }
    record_service_audit(
        core,
        peer,
        &oid,
        format!("bundle.activate:{}", p.track_id),
        "ok",
    )
    .await;

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "activated".into(),
        message: Some(manifest.version),
    }))
}

async fn handle_bundle_rollback(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    p: BundleRollbackParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let store = { core.state.lock().await.version_store.clone() };
    let cur_state = store
        .read_track_state(&p.track_id)
        .map_err(|e| RpcError::internal(e.to_string()))?
        .ok_or_else(|| RpcError::not_found(format!("bundle track `{}` not found", p.track_id)))?;
    let prev = cur_state
        .previous
        .ok_or_else(|| RpcError::not_found("no previous bundle version to roll back to"))?;
    let root_dir = store
        .layout()
        .track_version_dir(&p.track_id, &prev)
        .map_err(RpcError::internal)?;
    if !root_dir.is_dir() {
        return Err(RpcError::not_found(format!(
            "previous bundle directory missing: {}",
            root_dir.display()
        )));
    }
    let new_vs = VersionState {
        current: prev.clone(),
        previous: Some(cur_state.current),
    };
    store
        .write_track_state(&p.track_id, &new_vs)
        .map_err(|e| RpcError::internal(e.to_string()))?;
    {
        let mut st = core.state.lock().await;
        st.tracks.insert(p.track_id.clone(), new_vs.clone());
        st.bundles.insert(
            p.track_id.clone(),
            BundleTrackReport {
                track_id: p.track_id.clone(),
                current_version: Some(new_vs.current),
                previous_version: new_vs.previous,
                root_dir: Some(root_dir.display().to_string()),
                digest: None,
            },
        );
    }
    record_service_audit(
        core,
        peer,
        &oid,
        format!("bundle.rollback:{}", p.track_id),
        "ok",
    )
    .await;

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "rolled_back".into(),
        message: Some(prev),
    }))
}

async fn record_service_audit(
    core: &Arc<DaemonCore>,
    peer: LocalPeerCred,
    oid: &str,
    action: String,
    outcome: &str,
) {
    let mut st = core.state.lock().await;
    let ts = st.clock.now_unix_ms();
    let gen = st.generation.clone();
    st.persistent.record_audit(SupervisorAuditEntry {
        ts_ms: ts,
        actor_pid: peer.pid,
        actor_uid: peer.uid,
        operation_id: Some(oid.to_string()),
        action,
        version: None,
        artifact_sha256: None,
        generation: Some(gen),
        outcome: outcome.to_string(),
        reason: None,
    });
    st.save_persistent();
}
