//! Single-machine Supervisor daemon: management RPC endpoint, process supervision loop,
//! `holder.ensure` coalescing, update transaction execution, and graceful shutdown/restart (§3–§7).

use crate::runtime_record::{
    is_service_lock_held, verify_record_matches_os, RuntimeRecordGuard, ServiceLockGuard,
    ServiceRuntimeRecord,
};
use crate::supervisor::health::{
    FailureDecision, FailureKind, ObservationOutcome, ObservationTracker, ServiceHealthTracker,
    CIRCUIT_FAILURE_THRESHOLD, FAST_PING_INTERVAL_MS, PING_TIMEOUT_MS, UPDATE_OBSERVATION_MS,
};
use crate::supervisor::process::{
    call_service_drain, call_service_ping, call_service_resume, call_service_status,
    check_cross_deployment_conflict, probe_and_adopt_service, spawn_managed_process,
    stop_managed_service, AdoptionOutcome, LiveProcess, SpawnServiceSpec,
};
use crate::supervisor::update::{
    current_target_triple, plan_crash_recovery, promote_staged_to_versions,
    prune_unreferenced_versions, sha256_bytes_hex, sha256_file_hex, verify_staged_candidate,
    CandidatePreflight, PreflightContext, RecoveryAction, TrustedReleaseKeys, UpdateTransaction,
    CURRENT_CLOUD_SCHEMA_VERSION, SUPPORTED_HOLDER_PROTOCOL_VERSION,
};
use crate::supervisor::{
    Clock, HolderEnsureParams, HolderEnsureResult, HolderStatusReport, InstallMode, ManagedService,
    OperationAcceptedResult, SecuritySummary, ServiceActionParams, ServiceState,
    ServiceStatusReport, ShutdownIntent, StandardPaths, SupervisorAuditEntry,
    SupervisorPersistentState, SupervisorRestartParams, SupervisorStatusResult,
    SupervisorStopParams, SystemClock, UpdateCheckParams, UpdatePhase, UpdateRollbackParams,
    UpdateStartParams, UpdateStatusResult, VersionState, RUNTIME_BIN_NAME,
    SUPERVISOR_MAX_LINE_BYTES,
};
use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};
use sheepcote_core::config::{parse_byte_size, SupervisorConfigView};
use sheepcote_core::local_transport::{
    LocalEndpointKind, LocalListener, LocalPeerCred, LocalStream,
};
use sheepcote_proto::methods::{DrainParams, ResumeParams, StatusResult};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcMessage, RpcRequest, RpcResponse};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, Notify};

/// Configuration for running the single-machine Supervisor daemon.
#[derive(Clone)]
pub struct SupervisorDaemonOptions {
    pub paths: StandardPaths,
    pub config_path: Option<PathBuf>,
    /// Optional explicit runtime binary path (used in tests/dev when `state.json` is absent or overridden).
    pub fallback_runtime_bin: Option<PathBuf>,
    /// Running version string of this Supervisor process.
    pub running_version: String,
    /// Trusted Ed25519 release signing keys.
    pub release_keys: TrustedReleaseKeys,
    /// Check opposite deployment mode (System vs User) for active locks/endpoints on startup.
    pub check_cross_deployment: bool,
    /// Enable Unix in-place `exec()` on `supervisor.restart` to preserve main PID under systemd (§3.4).
    pub allow_in_place_exec: bool,
    /// Observation period for update transactions (defaults to 60_000 ms; overridable in tests).
    pub observation_duration_ms: u64,
    /// Optional Holder idle timeout override in milliseconds (defaults to 5 minutes).
    pub holder_idle_timeout_ms: Option<u64>,
    /// Clock implementation (defaults to `SystemClock`).
    pub clock: Arc<dyn Clock>,
}

impl SupervisorDaemonOptions {
    pub fn for_paths(paths: StandardPaths, config_path: Option<PathBuf>) -> Self {
        Self {
            paths,
            config_path,
            fallback_runtime_bin: None,
            running_version: env!("CARGO_PKG_VERSION").to_string(),
            release_keys: TrustedReleaseKeys::builtin(),
            check_cross_deployment: true,
            allow_in_place_exec: cfg!(unix),
            observation_duration_ms: UPDATE_OBSERVATION_MS,
            holder_idle_timeout_ms: None,
            clock: Arc::new(SystemClock::new()),
        }
    }
}

struct ManagedSlot {
    service: ManagedService,
    enabled: bool,
    desired_running: bool,
    tracker: ServiceHealthTracker,
    process: Option<LiveProcess>,
    last_status: Option<StatusResult>,
    ready: bool,
    degraded: bool,
}

impl ManagedSlot {
    fn new(service: ManagedService, enabled: bool, persisted_failures: Vec<u64>) -> Self {
        Self {
            service,
            enabled,
            desired_running: enabled,
            tracker: ServiceHealthTracker::new(persisted_failures),
            process: None,
            last_status: None,
            ready: false,
            degraded: false,
        }
    }

    fn status_report(&mut self, current_version: &str, now_unix_ms: u64) -> ServiceStatusReport {
        let failures_in_window = self.tracker.prune_and_count_failures(now_unix_ms) as u32;
        ServiceStatusReport {
            service: self.service,
            enabled: self.enabled,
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
            local_route_ready: self.last_status.as_ref().and_then(|s| s.local_route_ready),
            holder_status: self
                .last_status
                .as_ref()
                .and_then(|s| s.holder_status.clone()),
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

struct HolderSlot {
    state: ServiceState,
    process: Option<LiveProcess>,
    protocol_version: u32,
    degraded: bool,
}

impl HolderSlot {
    fn new() -> Self {
        Self {
            state: ServiceState::Stopped,
            process: None,
            protocol_version: SUPPORTED_HOLDER_PROTOCOL_VERSION,
            degraded: false,
        }
    }

    fn report(&self) -> HolderStatusReport {
        HolderStatusReport {
            state: self.state,
            pid: self.process.as_ref().map(|p| p.pid),
            generation: self.process.as_ref().map(|p| p.generation.clone()),
            running_version: self.process.as_ref().map(|p| p.version.clone()),
            protocol_version: self.protocol_version,
            degraded: self.degraded,
        }
    }
}

struct RecordedOperation {
    method: String,
    params_digest: String,
    response: Value,
}

struct DaemonState {
    opts: SupervisorDaemonOptions,
    generation: String,
    pid: u32,
    config: SupervisorConfigView,
    config_digest: String,
    version_state: VersionState,
    persistent: SupervisorPersistentState,
    cloud: ManagedSlot,
    worker: ManagedSlot,
    holder: HolderSlot,
    active_update: Option<UpdateTransaction>,
    recovery_required: bool,
    recovery_reason: Option<String>,
    operations: HashMap<String, RecordedOperation>,
    shutdown_intent: Option<ShutdownIntent>,
}

impl DaemonState {
    fn slot_mut(&mut self, svc: ManagedService) -> &mut ManagedSlot {
        match svc {
            ManagedService::Cloud => &mut self.cloud,
            ManagedService::Worker => &mut self.worker,
        }
    }

    fn slot(&self, svc: ManagedService) -> &ManagedSlot {
        match svc {
            ManagedService::Cloud => &self.cloud,
            ManagedService::Worker => &self.worker,
        }
    }

    fn state_dir_for(&self, svc: ManagedService) -> PathBuf {
        match svc {
            ManagedService::Cloud => self
                .config
                .cloud
                .state_dir
                .clone()
                .unwrap_or_else(|| self.opts.paths.cloud_data_dir.clone()),
            ManagedService::Worker => self
                .config
                .worker
                .state_dir
                .clone()
                .unwrap_or_else(|| self.opts.paths.worker_data_dir.clone()),
        }
    }

    fn runtime_bin_for_version(&self, version: &str) -> Result<PathBuf> {
        let candidate = self.opts.paths.version_binary_path(version)?;
        if candidate.is_file() {
            return Ok(candidate);
        }
        if let Some(ref fallback) = self.opts.fallback_runtime_bin {
            if fallback.is_file() {
                return Ok(fallback.clone());
            }
        }
        Err(anyhow!(
            "runtime binary for version `{version}` not found at {}",
            candidate.display()
        ))
    }

    fn referenced_versions(&self) -> BTreeSet<String> {
        let mut refs = BTreeSet::new();
        refs.insert(self.opts.running_version.clone());
        refs.insert(self.version_state.current.clone());
        if let Some(ref prev) = self.version_state.previous {
            refs.insert(prev.clone());
        }
        if let Some(ref p) = self.cloud.process {
            refs.insert(p.version.clone());
        }
        if let Some(ref p) = self.worker.process {
            refs.insert(p.version.clone());
        }
        if let Some(ref p) = self.holder.process {
            refs.insert(p.version.clone());
        }
        if let Some(ref tx) = self.active_update {
            refs.insert(tx.from.clone());
            refs.insert(tx.to.clone());
        }
        refs
    }

    fn save_persistent(&mut self) {
        self.persistent.recent_failures_unix_ms.insert(
            "cloud".to_string(),
            self.cloud.tracker.export_recent_failures(),
        );
        self.persistent.recent_failures_unix_ms.insert(
            "worker".to_string(),
            self.worker.tracker.export_recent_failures(),
        );
        let _ = self
            .persistent
            .save_atomic(&self.opts.paths.supervisor_state_json_path());
    }

    fn reload_config_view(&mut self) -> Result<()> {
        let (view, digest) =
            load_supervisor_config(self.opts.config_path.as_deref(), &self.opts.paths)?;
        self.cloud.enabled = view.cloud.enabled;
        self.worker.enabled = view.worker.enabled;
        self.config = view;
        self.config_digest = digest;
        Ok(())
    }

    fn build_update_status(&self) -> UpdateStatusResult {
        if let Some(ref tx) = self.active_update {
            UpdateStatusResult {
                active: !tx.phase.is_terminal(),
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
            }
        } else {
            UpdateStatusResult {
                active: false,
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
    }

    fn build_status(&mut self) -> SupervisorStatusResult {
        let now_unix = self.opts.clock.now_unix_ms();
        let current = self.version_state.current.clone();
        let mut services = BTreeMap::new();
        services.insert(
            "cloud".to_string(),
            self.cloud.status_report(&current, now_unix),
        );
        services.insert(
            "worker".to_string(),
            self.worker.status_report(&current, now_unix),
        );
        SupervisorStatusResult {
            pid: self.pid,
            generation: self.generation.clone(),
            running_version: self.opts.running_version.clone(),
            current_version: current,
            previous_version: self.version_state.previous.clone(),
            install_mode: self.opts.paths.mode,
            config_path: self
                .opts
                .config_path
                .as_ref()
                .map(|p| p.display().to_string()),
            services,
            holder: self.holder.report(),
            update: self.build_update_status(),
            security_summary: SecuritySummary {
                install_mode: self.opts.paths.mode,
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

/// Shared coordinator wrapping `DaemonState` plus single-flight locks for `holder.ensure` and updates.
struct SupervisorCore {
    state: Mutex<DaemonState>,
    holder_ensure_lock: Mutex<()>,
    update_lock: Mutex<()>,
    shutdown_notify: Notify,
}

/// Result returned when `run_supervisor_daemon` exits cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorExitReason {
    Stop,
    Restart,
    Upgrade,
}

/// Runs the single-machine Supervisor daemon until stopped or restarted.
pub async fn run_supervisor_daemon(
    opts: SupervisorDaemonOptions,
    mut external_shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<SupervisorExitReason> {
    if opts.check_cross_deployment {
        check_cross_deployment_conflict(opts.paths.mode)?;
    }

    // 1. Acquire unique supervisor.lock and bind supervisor.sock (§3.1.1)
    let lock_guard = ServiceLockGuard::acquire(&opts.paths.runtime_dir, "supervisor")?;
    let listener =
        LocalListener::bind_in_dir(&opts.paths.runtime_dir, LocalEndpointKind::Supervisor)
            .with_context(|| {
                format!(
                    "failed binding supervisor endpoint in {}",
                    opts.paths.runtime_dir.display()
                )
            })?;

    #[cfg(unix)]
    let endpoint_str = listener.socket_path().to_string_lossy().into_owned();
    #[cfg(windows)]
    let endpoint_str = listener.pipe_name().to_string();

    let generation = format!("sup-{}", ulid::Ulid::new());
    let pid = std::process::id();
    let sup_record = ServiceRuntimeRecord::for_current_process(
        "supervisor",
        generation.clone(),
        opts.running_version.clone(),
        true,
        Some(pid),
        Some(generation.clone()),
        Some(endpoint_str),
    );
    let mut record_guard = RuntimeRecordGuard::write(&opts.paths.runtime_dir, &sup_record)?;

    // 2. Load config & state.json (§3.1.2)
    let (config, config_digest) = load_supervisor_config(opts.config_path.as_deref(), &opts.paths)?;
    let version_state = load_or_fallback_version_state(&opts)?;
    let persistent =
        SupervisorPersistentState::load_or_default(&opts.paths.supervisor_state_json_path());

    let cloud_failures = persistent
        .recent_failures_unix_ms
        .get("cloud")
        .cloned()
        .unwrap_or_default();
    let worker_failures = persistent
        .recent_failures_unix_ms
        .get("worker")
        .cloned()
        .unwrap_or_default();

    let cloud_slot = ManagedSlot::new(ManagedService::Cloud, config.cloud.enabled, cloud_failures);
    let worker_slot = ManagedSlot::new(
        ManagedService::Worker,
        config.worker.enabled,
        worker_failures,
    );

    let core = Arc::new(SupervisorCore {
        state: Mutex::new(DaemonState {
            opts: opts.clone(),
            generation: generation.clone(),
            pid,
            config,
            config_digest,
            version_state,
            persistent,
            cloud: cloud_slot,
            worker: worker_slot,
            holder: HolderSlot::new(),
            active_update: None,
            recovery_required: false,
            recovery_reason: None,
            operations: HashMap::new(),
            shutdown_intent: None,
        }),
        holder_ensure_lock: Mutex::new(()),
        update_lock: Mutex::new(()),
        shutdown_notify: Notify::new(),
    });

    // 3. Inventory existing processes & recover any interrupted update transaction (§3.1.2–3.1.3)
    startup_inventory_and_recover(&core).await;

    // 4. Supervision background loop (process exit watcher + health pings + backoff/circuit retries)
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

    // 5. Management RPC accept loop
    let exit_intent = loop {
        tokio::select! {
            _ = external_shutdown.changed() => {
                if *external_shutdown.borrow() {
                    // External SIGTERM / Ctrl-C always means Stop (never guess Upgrade, §3.3)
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
                            if let Err(e) = handle_management_connection(stream, c).await {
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

    // 6. Execute exit semantics per §3.3:
    // - Stop: drain/stop Worker then Cloud, keep Holder alive
    // - Restart / Upgrade: keep Cloud, Worker, and Holder alive!
    match exit_intent {
        ShutdownIntent::Stop => {
            graceful_stop_all_business_services(&core, "supervisor_stop").await;
            core.state.lock().await.save_persistent();
            drop(listener);
            drop(record_guard);
            drop(lock_guard);
            Ok(SupervisorExitReason::Stop)
        }
        ShutdownIntent::Restart => {
            let (in_place, target_bin, cfg_path, paths_mode) = {
                let mut st = core.state.lock().await;
                st.save_persistent();
                let bin = st.runtime_bin_for_version(&st.version_state.current).ok();
                (
                    st.opts.allow_in_place_exec,
                    bin,
                    st.opts.config_path.clone(),
                    st.opts.paths.mode,
                )
            };

            #[cfg(unix)]
            if in_place {
                if let Some(ref bin) = target_bin {
                    // Release listener & lock, disarm record cleanup only if exec succeeds!
                    drop(listener);
                    drop(lock_guard);
                    let mut cmd = std::process::Command::new(bin);
                    if let Some(ref cfg) = cfg_path {
                        cmd.arg("--config").arg(cfg);
                    }
                    cmd.arg("supervisor").arg("start").arg("--foreground");
                    if paths_mode == InstallMode::System {
                        cmd.env("SHEEPCOTE_INSTALL_MODE", "system");
                    }
                    use std::os::unix::process::CommandExt;
                    record_guard.disarm();
                    let err = cmd.exec();
                    // exec only returns on failure
                    tracing::error!(error = %err, target = %bin.display(), "in-place supervisor exec failed");
                }
            }
            let _ = (in_place, target_bin, cfg_path, paths_mode);
            drop(record_guard);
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

fn load_supervisor_config(
    explicit_path: Option<&Path>,
    paths: &StandardPaths,
) -> Result<(SupervisorConfigView, String)> {
    if let Some(p) = explicit_path {
        let raw = std::fs::read_to_string(p)
            .with_context(|| format!("failed reading explicit config file {}", p.display()))?;
        let view = SupervisorConfigView::from_toml_str(&raw)?;
        return Ok((view, sha256_bytes_hex(raw.as_bytes())));
    }
    if paths.config_file.exists() {
        let raw = std::fs::read_to_string(&paths.config_file).with_context(|| {
            format!(
                "failed reading standard config file {}",
                paths.config_file.display()
            )
        })?;
        let view = SupervisorConfigView::from_toml_str(&raw)?;
        return Ok((view, sha256_bytes_hex(raw.as_bytes())));
    }
    let view = SupervisorConfigView::default();
    Ok((view, sha256_bytes_hex(b"default")))
}

fn load_or_fallback_version_state(opts: &SupervisorDaemonOptions) -> Result<VersionState> {
    let state_path = opts.paths.state_json_path();
    if state_path.exists() {
        return Ok(VersionState::read_file(&state_path)?);
    }
    if opts.fallback_runtime_bin.is_some() {
        return Ok(VersionState {
            current: opts.running_version.clone(),
            previous: None,
        });
    }
    Err(anyhow!(
        "missing version pointer file {}; install a verified Runtime first",
        state_path.display()
    ))
}

async fn startup_inventory_and_recover(core: &Arc<SupervisorCore>) {
    let runtime_dir = { core.state.lock().await.opts.paths.runtime_dir.clone() };

    // 1. Always adopt any surviving Holder first (lock + record + OS identity ONLY, no PTY Hello!)
    let holder_probe =
        probe_and_adopt_service(&runtime_dir, "holder", Duration::from_secs(2)).await;
    {
        let mut st = core.state.lock().await;
        match holder_probe {
            AdoptionOutcome::Adopted { record, .. } => {
                let record = *record;
                st.holder.state = ServiceState::Running;
                st.holder.process = Some(LiveProcess {
                    pid: record.pid,
                    generation: record.generation.clone(),
                    version: record.version.clone(),
                    record,
                    child: None,
                });
            }
            AdoptionOutcome::OwnershipConflict { reason } => {
                tracing::warn!(reason = %reason, "holder ownership conflict detected at startup");
                st.holder.state = ServiceState::OwnershipConflict;
            }
            AdoptionOutcome::Absent => {
                st.holder.state = ServiceState::Stopped;
            }
        }
    }

    // 2. Adopt any surviving Cloud and Worker before recovery / cold-start
    for svc in [ManagedService::Cloud, ManagedService::Worker] {
        let outcome =
            probe_and_adopt_service(&runtime_dir, svc.as_str(), Duration::from_secs(2)).await;
        let mut st = core.state.lock().await;
        let now_mono = st.opts.clock.monotonic_ms();
        let now_unix = st.opts.clock.now_unix_ms();
        let slot = st.slot_mut(svc);
        match outcome {
            AdoptionOutcome::Adopted { record, status } => {
                let record = *record;
                let status = status.map(|b| *b);
                let gen = record.generation.clone();
                let ver = record.version.clone();
                let pid = record.pid;
                slot.tracker.mark_starting(gen.clone(), now_mono);
                slot.tracker.mark_running(&gen, now_mono, now_unix);
                slot.ready = status.as_ref().and_then(|s| s.ready).unwrap_or(true);
                slot.degraded = status.as_ref().and_then(|s| s.degraded).unwrap_or(false);
                slot.last_status = status;
                slot.process = Some(LiveProcess {
                    pid,
                    generation: gen,
                    version: ver,
                    record,
                    child: None,
                });
            }
            AdoptionOutcome::OwnershipConflict { reason } => {
                tracing::warn!(service = svc.as_str(), reason = %reason, "service ownership conflict");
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

    // 3. Check for interrupted update.json BEFORE starting missing enabled services (§3.1.2, §7.3)
    let update_json_path = { core.state.lock().await.opts.paths.update_json_path() };
    if update_json_path.exists() {
        match UpdateTransaction::read_file(&update_json_path) {
            Ok(Some(tx)) => {
                let (plan, paths) = {
                    let mut st = core.state.lock().await;
                    st.active_update = Some(tx.clone());
                    (
                        plan_crash_recovery(&tx, &st.version_state, &st.opts.paths),
                        st.opts.paths.clone(),
                    )
                };
                execute_crash_recovery(core, tx, plan, &paths).await;
            }
            Ok(None) => {}
            Err(e) => {
                // Corrupt update.json -> recovery_required, refuse automatic business startup!
                let mut st = core.state.lock().await;
                st.recovery_required = true;
                st.recovery_reason = Some(format!("corrupt update.json: {e}"));
                return;
            }
        }
    }

    // 4. If recovery_required, stop here and only allow status/diagnostics (§3.1.2)
    if core.state.lock().await.recovery_required {
        return;
    }

    // 5. Cold-start missing enabled services: Cloud first, then Worker (§3.1.3).
    // Cloud failure MUST NOT block Worker from starting offline!
    for svc in [ManagedService::Cloud, ManagedService::Worker] {
        let should_start = {
            let st = core.state.lock().await;
            let slot = st.slot(svc);
            slot.enabled
                && slot.desired_running
                && slot.process.is_none()
                && slot.tracker.state == ServiceState::Stopped
        };
        if should_start {
            if let Err(e) = start_service_instance(core, svc, None).await {
                tracing::warn!(
                    service = svc.as_str(),
                    error = %e,
                    "initial cold-start of service failed; continuing supervision"
                );
            }
        }
    }
}

async fn execute_crash_recovery(
    core: &Arc<SupervisorCore>,
    mut tx: UpdateTransaction,
    plan: RecoveryAction,
    paths: &StandardPaths,
) {
    let sup_gen = { core.state.lock().await.generation.clone() };
    let runtime_dir = paths.runtime_dir.clone();

    match plan {
        RecoveryAction::AbortPreparing => {
            let _ = UpdateTransaction::remove_file(&paths.update_json_path());
            let mut st = core.state.lock().await;
            st.active_update = None;
            st.persistent.last_update_error = Some("aborted incomplete preparing update".into());
            st.save_persistent();
        }
        RecoveryAction::ResumeAndCancelDraining => {
            for svc in [ManagedService::Cloud, ManagedService::Worker] {
                let kind = match svc {
                    ManagedService::Cloud => LocalEndpointKind::CloudRpc,
                    ManagedService::Worker => LocalEndpointKind::WorkerRpc,
                };
                let _ = call_service_resume(
                    &runtime_dir,
                    kind,
                    &ResumeParams {
                        supervisor_generation: Some(sup_gen.clone()),
                    },
                    Duration::from_secs(3),
                )
                .await;
            }
            let _ = UpdateTransaction::remove_file(&paths.update_json_path());
            let mut st = core.state.lock().await;
            st.active_update = None;
            st.persistent.last_update_error =
                Some("resumed services after interrupted draining".into());
            st.save_persistent();
        }
        RecoveryAction::RestoreFromStopping
        | RecoveryAction::RollbackUncommitted
        | RecoveryAction::ContinueRollback => {
            let from_ver = tx.from.clone();
            tx.phase = UpdatePhase::RollingBack;
            tx.rollback_attempted = true;
            let _ = tx.write_atomic(&paths.update_json_path());

            // Stop any candidate or partial services (Worker first, then Cloud)
            for svc in [ManagedService::Worker, ManagedService::Cloud] {
                let needs_stop = {
                    let st = core.state.lock().await;
                    st.slot(svc)
                        .process
                        .as_ref()
                        .is_some_and(|p| p.version != from_ver)
                };
                if needs_stop {
                    let _ = stop_service_instance(core, svc, "crash_recovery_rollback", true).await;
                }
            }

            // Re-read config enabled flags and start `from_ver` (Cloud then Worker)
            let _ = core.state.lock().await.reload_config_view();
            let mut restore_ok = true;
            for svc in [ManagedService::Cloud, ManagedService::Worker] {
                let (enabled, already_from) = {
                    let st = core.state.lock().await;
                    let slot = st.slot(svc);
                    (
                        slot.enabled,
                        slot.process.as_ref().is_some_and(|p| p.version == from_ver),
                    )
                };
                if enabled && !already_from {
                    if let Err(e) = start_service_instance(core, svc, Some(&from_ver)).await {
                        tracing::error!(service = svc.as_str(), error = %e, "crash recovery restore failed");
                        restore_ok = false;
                    }
                }
            }

            let mut st = core.state.lock().await;
            if restore_ok {
                let _ = UpdateTransaction::remove_file(&paths.update_json_path());
                st.active_update = None;
                st.persistent
                    .mark_artifact_rejected(tx.to.clone(), tx.artifact_sha256.clone());
                st.persistent.last_update_error = Some(format!(
                    "recovered interrupted update {} -> {} by restoring {}",
                    tx.from, tx.to, tx.from
                ));
                st.save_persistent();
            } else {
                tx.phase = UpdatePhase::RecoveryRequired;
                tx.last_error =
                    Some("failed restoring previous version during crash recovery".into());
                let _ = tx.write_atomic(&paths.update_json_path());
                st.active_update = Some(tx);
                st.recovery_required = true;
                st.recovery_reason = Some("crash recovery rollback failed".into());
                st.save_persistent();
            }
        }
        RecoveryAction::FinalizeCommit => {
            let _ = UpdateTransaction::remove_file(&paths.update_json_path());
            let mut st = core.state.lock().await;
            let refs = st.referenced_versions();
            let _ = prune_unreferenced_versions(&st.opts.paths, &st.version_state, &refs);
            st.active_update = None;
            st.save_persistent();
        }
        RecoveryAction::CleanupTerminal => {
            let _ = UpdateTransaction::remove_file(&paths.update_json_path());
            let mut st = core.state.lock().await;
            st.active_update = None;
            st.save_persistent();
        }
        RecoveryAction::EnterRecoveryRequired { reason } => {
            tx.phase = UpdatePhase::RecoveryRequired;
            tx.last_error = Some(reason.clone());
            let _ = tx.write_atomic(&paths.update_json_path());
            let mut st = core.state.lock().await;
            st.active_update = Some(tx);
            st.recovery_required = true;
            st.recovery_reason = Some(reason);
            st.save_persistent();
        }
    }
}

/// Starts a single managed service (`Cloud` or `Worker`) and waits for readiness (up to 30s).
async fn start_service_instance(
    core: &Arc<SupervisorCore>,
    svc: ManagedService,
    override_version: Option<&str>,
) -> Result<()> {
    let (spec, gen, version, runtime_dir, now_mono) = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(anyhow!(
                "supervisor is in recovery_required state; manual recovery needed"
            ));
        }
        let version = override_version
            .map(ToString::to_string)
            .unwrap_or_else(|| st.version_state.current.clone());
        let runtime_bin = st.runtime_bin_for_version(&version)?;
        let state_dir = st.state_dir_for(svc);
        let runtime_dir = st.opts.paths.runtime_dir.clone();
        let gen = format!("{}-{}", svc.as_str(), ulid::Ulid::new());
        let now_mono = st.opts.clock.monotonic_ms();

        // Ensure old lock is released before starting replacement (§5.1)
        if is_service_lock_held(&runtime_dir, svc.as_str()) {
            let slot = st.slot_mut(svc);
            slot.tracker.state = ServiceState::OwnershipConflict;
            slot.tracker.last_error = Some(format!("{}.lock is already held", svc.as_str()));
            return Err(anyhow!(
                "ownership_conflict: {}.lock is already held",
                svc.as_str()
            ));
        }

        let connect_local_cloud =
            svc == ManagedService::Worker && (st.cloud.enabled || st.cloud.process.is_some());
        let spec = SpawnServiceSpec {
            runtime_bin,
            runtime_dir: runtime_dir.clone(),
            config_path: st.opts.config_path.clone(),
            state_dir,
            generation: gen.clone(),
            version: version.clone(),
            supervisor_pid: st.pid,
            supervisor_generation: st.generation.clone(),
            holder_ring_bytes: None,
            holder_idle_timeout_ms: None,
            connect_local_cloud,
            logs_dir: Some(st.opts.paths.logs_dir.clone()),
        };

        let slot = st.slot_mut(svc);
        slot.desired_running = true;
        slot.ready = false;
        slot.tracker.mark_starting(gen.clone(), now_mono);
        (spec, gen, version, runtime_dir, now_mono)
    };

    let mut child = match spawn_managed_process(svc.as_str(), &spec) {
        Ok(c) => c,
        Err(e) => {
            let mut st = core.state.lock().await;
            let mono = st.opts.clock.monotonic_ms();
            let unix = st.opts.clock.now_unix_ms();
            let desired = st.slot(svc).desired_running;
            st.slot_mut(svc).tracker.record_failure(
                &gen,
                FailureKind::Retryable,
                desired,
                false,
                mono,
                unix,
                format!("spawn failed: {e}"),
            );
            st.save_persistent();
            return Err(e);
        }
    };

    let pid = child.id().unwrap_or(0);
    let kind = match svc {
        ManagedService::Cloud => LocalEndpointKind::CloudRpc,
        ManagedService::Worker => LocalEndpointKind::WorkerRpc,
    };

    // Wait for startup readiness (up to 30s): child must stay alive, write matching record, and pass `system.status`
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut ready_status: Option<StatusResult> = None;
    let mut live_rec: Option<ServiceRuntimeRecord> = None;
    let mut non_retryable = false;
    let mut err_msg: Option<String> = None;

    while Instant::now() < deadline {
        if let Ok(Some(exit_status)) = child.try_wait() {
            let code = exit_status.code();
            // Exit code 78 (EX_CONFIG) or 2 indicates deterministic config/lock error
            if matches!(code, Some(78)) {
                non_retryable = true;
            }
            err_msg = Some(format!(
                "{} exited during startup with status {exit_status}",
                svc.as_str()
            ));
            break;
        }
        if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&runtime_dir, svc.as_str()) {
            if rec.generation == gen && rec.pid == pid {
                if let Ok(status) =
                    call_service_status(&runtime_dir, kind, Duration::from_secs(2)).await
                {
                    let gen_ok = status.generation.as_deref() == Some(gen.as_str());
                    let is_ready = status.ready.unwrap_or(true);
                    if gen_ok && is_ready {
                        ready_status = Some(status);
                        live_rec = Some(rec);
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    if let (Some(status), Some(rec)) = (ready_status, live_rec) {
        let mut st = core.state.lock().await;
        let mono = st.opts.clock.monotonic_ms();
        let unix = st.opts.clock.now_unix_ms();
        let slot = st.slot_mut(svc);
        slot.ready = true;
        slot.degraded = status.degraded.unwrap_or(false);
        slot.last_status = Some(status);
        slot.tracker.mark_running(&gen, mono, unix);
        slot.process = Some(LiveProcess {
            pid,
            generation: gen,
            version,
            record: rec,
            child: Some(child),
        });
        return Ok(());
    }

    // Startup failed or timed out: clean up child if still running
    let _ = child.kill().await;
    let _ = child.wait().await;
    let reason = err_msg.unwrap_or_else(|| {
        format!(
            "{} failed to become ready within 30s (started_mono={now_mono})",
            svc.as_str()
        )
    });

    let mut st = core.state.lock().await;
    let mono = st.opts.clock.monotonic_ms();
    let unix = st.opts.clock.now_unix_ms();
    let desired = st.slot(svc).desired_running;
    let kind_fail = if non_retryable {
        FailureKind::NonRetryable
    } else {
        FailureKind::Retryable
    };
    st.slot_mut(svc).tracker.record_failure(
        &gen,
        kind_fail,
        desired,
        false,
        mono,
        unix,
        reason.clone(),
    );
    st.save_persistent();
    Err(anyhow!(reason))
}

async fn stop_service_instance(
    core: &Arc<SupervisorCore>,
    svc: ManagedService,
    reason: &str,
    keep_desired: bool,
) -> Result<()> {
    let (runtime_dir, sup_gen, proc_opt) = {
        let mut st = core.state.lock().await;
        let runtime_dir = st.opts.paths.runtime_dir.clone();
        let sup_gen = st.generation.clone();
        let slot = st.slot_mut(svc);
        if !keep_desired {
            slot.desired_running = false;
        }
        slot.ready = false;
        if slot.process.is_some() {
            slot.tracker.state = ServiceState::Stopping;
        } else {
            slot.tracker.mark_stopped();
        }
        (runtime_dir, sup_gen, slot.process.take())
    };

    if let Some(mut proc_handle) = proc_opt {
        let res = stop_managed_service(
            &runtime_dir,
            svc,
            &mut proc_handle,
            &sup_gen,
            reason,
            None,
            true,
        )
        .await;
        let mut st = core.state.lock().await;
        st.slot_mut(svc).tracker.mark_stopped();
        res?;
    }
    Ok(())
}

async fn graceful_stop_all_business_services(core: &Arc<SupervisorCore>, reason: &str) {
    // §3.3: drain/stop Worker first, then Cloud; leave Holder untouched!
    let (runtime_dir, sup_gen) = {
        let st = core.state.lock().await;
        (st.opts.paths.runtime_dir.clone(), st.generation.clone())
    };
    for svc in [ManagedService::Worker, ManagedService::Cloud] {
        let kind = match svc {
            ManagedService::Cloud => LocalEndpointKind::CloudRpc,
            ManagedService::Worker => LocalEndpointKind::WorkerRpc,
        };
        let _ = call_service_drain(
            &runtime_dir,
            kind,
            &DrainParams {
                supervisor_generation: Some(sup_gen.clone()),
                reason: Some(reason.to_string()),
                timeout_ms: Some(5_000),
            },
            Duration::from_secs(3),
        )
        .await;
        let _ = stop_service_instance(core, svc, reason, false).await;
    }
}

/// Periodic supervision tick:
/// - Reaps/detects exited Cloud, Worker, and Holder processes
/// - Runs due `system.ping` probes (60s normal / 10s fast re-probe / 3-strike hang detection)
/// - Runs due exponential backoff & half-open circuit retries
async fn supervision_tick(core: &Arc<SupervisorCore>) {
    // Skip normal restart/probe activity while an update transaction is actively driving lifecycle
    let (in_update, recovery_req, runtime_dir, now_mono, now_unix) = {
        let st = core.state.lock().await;
        let in_upd = st
            .active_update
            .as_ref()
            .is_some_and(|tx| !tx.phase.is_terminal());
        (
            in_upd,
            st.recovery_required,
            st.opts.paths.runtime_dir.clone(),
            st.opts.clock.monotonic_ms(),
            st.opts.clock.now_unix_ms(),
        )
    };

    // 1. Always monitor Holder liveness only (never auto-restart Holder! §5.2.4)
    {
        let mut st = core.state.lock().await;
        if let Some(ref mut hp) = st.holder.process {
            if hp.try_poll_exit().is_some() {
                tracing::info!(
                    pid = hp.pid,
                    generation = %hp.generation,
                    "holder process exited; waiting for next on-demand holder.ensure"
                );
                st.holder.process = None;
                st.holder.state = ServiceState::Stopped;
                st.holder.degraded = false;
                // Opportunistically prune old versions that were only pinned by the exited Holder
                let refs = st.referenced_versions();
                let _ = prune_unreferenced_versions(&st.opts.paths, &st.version_state, &refs);
            }
        }
    }

    if in_update || recovery_req {
        return;
    }

    // 2. Check Cloud & Worker exits, due health probes, and due retries independently
    for svc in [ManagedService::Cloud, ManagedService::Worker] {
        // 2a. Check unexpected process exit (including exit 0!)
        let exited_gen = {
            let mut st = core.state.lock().await;
            let slot = st.slot_mut(svc);
            if let Some(ref mut proc_handle) = slot.process {
                if let Some(code) = proc_handle.try_poll_exit() {
                    let gen = proc_handle.generation.clone();
                    slot.process = None;
                    slot.ready = false;
                    Some((gen, code))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((gen, code)) = exited_gen {
            let mut st = core.state.lock().await;
            let desired = st.slot(svc).desired_running;
            let kind = if code == Some(78) {
                FailureKind::NonRetryable
            } else {
                FailureKind::Retryable
            };
            let decision = st.slot_mut(svc).tracker.record_failure(
                &gen,
                kind,
                desired,
                false,
                now_mono,
                now_unix,
                format!("{} exited unexpectedly (code={code:?})", svc.as_str()),
            );
            if !matches!(decision, FailureDecision::Ignored) {
                st.save_persistent();
            }
            continue;
        }

        // 2b. Run due `system.ping` probe (60s normal / 10s fast)
        let probe_gen = {
            let st = core.state.lock().await;
            let slot = st.slot(svc);
            if slot.process.is_some() && slot.tracker.is_probe_due(now_mono) {
                slot.process.as_ref().map(|p| p.generation.clone())
            } else {
                None
            }
        };

        if let Some(gen) = probe_gen {
            let kind = match svc {
                ManagedService::Cloud => LocalEndpointKind::CloudRpc,
                ManagedService::Worker => LocalEndpointKind::WorkerRpc,
            };
            let ping_res =
                call_service_ping(&runtime_dir, kind, Duration::from_millis(PING_TIMEOUT_MS)).await;
            let mut hung = false;
            {
                let mut st = core.state.lock().await;
                let m = st.opts.clock.monotonic_ms();
                let u = st.opts.clock.now_unix_ms();
                let slot = st.slot_mut(svc);
                match ping_res {
                    Ok(_) => {
                        slot.tracker.on_probe_success(&gen, m, u);
                    }
                    Err(e) => {
                        if slot.tracker.on_probe_failure(&gen, m, u, e.to_string()) {
                            hung = true;
                        }
                    }
                }
            }
            if hung {
                tracing::warn!(service = svc.as_str(), generation = %gen, "3 consecutive system.ping failures; stopping hung service");
                let _ = stop_service_instance(core, svc, "hung_probe_restart", true).await;
                let mut st = core.state.lock().await;
                let m = st.opts.clock.monotonic_ms();
                let u = st.opts.clock.now_unix_ms();
                let desired = st.slot(svc).desired_running;
                st.slot_mut(svc).tracker.record_failure(
                    &gen,
                    FailureKind::Retryable,
                    desired,
                    false,
                    m,
                    u,
                    "hung: 3 consecutive system.ping failures",
                );
                st.save_persistent();
            }
            continue;
        }

        // 2c. Run due backoff or half-open circuit trial retry
        let due_retry = {
            let mut st = core.state.lock().await;
            let slot = st.slot_mut(svc);
            if slot.desired_running && slot.process.is_none() && slot.tracker.is_retry_due(now_mono)
            {
                if slot.tracker.state == ServiceState::CircuitOpen {
                    slot.tracker.half_open_trial = true;
                }
                true
            } else {
                false
            }
        };
        if due_retry {
            let _ = start_service_instance(core, svc, None).await;
        }
    }
}

/// Handles a single local NDJSON management RPC connection on `supervisor.sock` (<= 64 KiB/line).
async fn handle_management_connection(
    stream: LocalStream,
    core: Arc<SupervisorCore>,
) -> Result<()> {
    let peer_cred = stream.peer_credentials().unwrap_or_default();
    let (r, mut w) = tokio::io::split(stream);
    let mut reader = BufReader::new(r);

    loop {
        let mut line = Vec::new();
        let mut total = 0usize;
        let mut eof = false;
        let mut too_large = false;
        loop {
            let buf = reader.fill_buf().await?;
            if buf.is_empty() {
                eof = true;
                break;
            }
            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                total += pos + 1;
                if total > SUPERVISOR_MAX_LINE_BYTES {
                    too_large = true;
                } else {
                    line.extend_from_slice(&buf[..pos]);
                }
                reader.consume(pos + 1);
                break;
            }
            let len = buf.len();
            total += len;
            if total > SUPERVISOR_MAX_LINE_BYTES {
                too_large = true;
                reader.consume(len);
                break;
            }
            line.extend_from_slice(buf);
            reader.consume(len);
        }

        if too_large {
            let resp = RpcResponse::err(
                None,
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!(
                        "supervisor message exceeded {} byte limit",
                        SUPERVISOR_MAX_LINE_BYTES
                    ),
                ),
            );
            write_ndjson(&mut w, &resp).await?;
            return Ok(());
        }
        if eof && line.is_empty() {
            return Ok(());
        }
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            if eof {
                return Ok(());
            }
            continue;
        }

        let resp = match RpcMessage::parse_slice(trimmed) {
            Ok(RpcMessage::Request(req)) => {
                dispatch_management_request(&core, peer_cred, req).await
            }
            Ok(_) => RpcResponse::err(
                None,
                RpcError::from_kind(ErrorKind::InvalidParams, "expected JSON-RPC request"),
            ),
            Err(err) => RpcResponse::err(None, err),
        };
        write_ndjson(&mut w, &resp).await?;
        if eof {
            return Ok(());
        }
    }
}

async fn write_ndjson<W: tokio::io::AsyncWrite + Unpin>(
    w: &mut W,
    resp: &RpcResponse,
) -> Result<()> {
    let mut out = serde_json::to_vec(resp)?;
    out.push(b'\n');
    w.write_all(&out).await?;
    w.flush().await?;
    Ok(())
}

async fn dispatch_management_request(
    core: &Arc<SupervisorCore>,
    peer_cred: LocalPeerCred,
    req: RpcRequest,
) -> RpcResponse {
    if let Err(err) = req.validate() {
        return RpcResponse::err(Some(req.id), err);
    }

    // Operation ID idempotency check (§4.1)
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
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!(
                        "operation_id `{oid}` already used with different method or parameters"
                    ),
                ),
            );
        }
    }

    let result: Result<Value, RpcError> = match req.method.as_str() {
        "supervisor.status" => {
            let mut st = core.state.lock().await;
            let status = st.build_status();
            serde_json::to_value(status)
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))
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
                let ts = st.opts.clock.now_unix_ms();
                let ver = st.version_state.current.clone();
                let gen = st.generation.clone();
                st.persistent.record_audit(SupervisorAuditEntry {
                    ts_ms: ts,
                    actor_pid: peer_cred.pid,
                    actor_uid: peer_cred.uid,
                    operation_id: Some(oid.clone()),
                    action: format!("supervisor.{intent:?}").to_lowercase(),
                    version: Some(ver),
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
                    let active_id = st
                        .active_update
                        .as_ref()
                        .map(|t| t.operation_id.clone())
                        .unwrap_or_default();
                    return RpcResponse::err(
                        Some(req.id),
                        RpcError::from_kind(
                            ErrorKind::Busy,
                            format!("update transaction `{active_id}` is active; cannot restart supervisor concurrently"),
                        ),
                    );
                }
                st.shutdown_intent = Some(ShutdownIntent::Restart);
                let ts = st.opts.clock.now_unix_ms();
                let ver = st.version_state.current.clone();
                let gen = st.generation.clone();
                st.persistent.record_audit(SupervisorAuditEntry {
                    ts_ms: ts,
                    actor_pid: peer_cred.pid,
                    actor_uid: peer_cred.uid,
                    operation_id: Some(oid.clone()),
                    action: "supervisor.restart".into(),
                    version: Some(ver),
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
                phase: "restarting".into(),
                message: None,
            }))
        }
        "service.status" => match serde_json::from_value::<ServiceActionParams>(req.params.clone())
        {
            Ok(p) => {
                let mut st = core.state.lock().await;
                let now_unix = st.opts.clock.now_unix_ms();
                let cur = st.version_state.current.clone();
                let report = st.slot_mut(p.service).status_report(&cur, now_unix);
                serde_json::to_value(report)
                    .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))
            }
            Err(e) => Err(RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())),
        },
        "service.start" => {
            match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
                Ok(p) => handle_service_start(core, peer_cred, p).await,
                Err(e) => Err(RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())),
            }
        }
        "service.stop" => match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
            Ok(p) => handle_service_stop(core, peer_cred, p).await,
            Err(e) => Err(RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())),
        },
        "service.restart" => {
            match serde_json::from_value::<ServiceActionParams>(req.params.clone()) {
                Ok(p) => handle_service_restart(core, peer_cred, p).await,
                Err(e) => Err(RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())),
            }
        }
        "holder.ensure" => {
            let p: HolderEnsureParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_holder_ensure(core, peer_cred, p).await
        }
        "update.status" => {
            let st = core.state.lock().await;
            serde_json::to_value(st.build_update_status())
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))
        }
        "update.check" => {
            let p: UpdateCheckParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_update_check(core, peer_cred, p).await
        }
        "update.start" => match serde_json::from_value::<UpdateStartParams>(req.params.clone()) {
            Ok(p) => handle_update_start(core, peer_cred, p).await,
            Err(e) => Err(RpcError::from_kind(ErrorKind::InvalidParams, e.to_string())),
        },
        "update.rollback" => {
            let p: UpdateRollbackParams =
                serde_json::from_value(req.params.clone()).unwrap_or_default();
            handle_update_rollback(core, peer_cred, p).await
        }
        other => Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("unknown supervisor method `{other}`"),
        )),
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
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let already_running = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "supervisor is in recovery_required state",
            ));
        }
        let slot = st.slot_mut(p.service);
        slot.desired_running = true;
        slot.process.is_some()
    };
    if !already_running {
        start_service_instance(core, p.service, None)
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;
    }
    {
        let mut st = core.state.lock().await;
        let ts = st.opts.clock.now_unix_ms();
        let ver = st.version_state.current.clone();
        let gen = st
            .slot(p.service)
            .process
            .as_ref()
            .map(|pr| pr.generation.clone());
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: peer.pid,
            actor_uid: peer.uid,
            operation_id: Some(oid.clone()),
            action: format!("service.start:{}", p.service.as_str()),
            version: Some(ver),
            artifact_sha256: None,
            generation: gen,
            outcome: "ok".into(),
            reason: None,
        });
        st.save_persistent();
    }
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "running".into(),
        message: None,
    }))
}

async fn handle_service_stop(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    stop_service_instance(core, p.service, "manual_stop", false)
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;
    {
        let mut st = core.state.lock().await;
        let ts = st.opts.clock.now_unix_ms();
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: peer.pid,
            actor_uid: peer.uid,
            operation_id: Some(oid.clone()),
            action: format!("service.stop:{}", p.service.as_str()),
            version: None,
            artifact_sha256: None,
            generation: None,
            outcome: "ok".into(),
            reason: None,
        });
        st.save_persistent();
    }
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "stopped".into(),
        message: None,
    }))
}

async fn handle_service_restart(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    p: ServiceActionParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "supervisor is in recovery_required state",
            ));
        }
        st.slot_mut(p.service).tracker.reset_for_manual_restart();
        st.save_persistent();
    }
    stop_service_instance(core, p.service, "manual_restart", true)
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;
    start_service_instance(core, p.service, None)
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;
    {
        let mut st = core.state.lock().await;
        let ts = st.opts.clock.now_unix_ms();
        let ver = st.version_state.current.clone();
        let gen = st
            .slot(p.service)
            .process
            .as_ref()
            .map(|pr| pr.generation.clone());
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: peer.pid,
            actor_uid: peer.uid,
            operation_id: Some(oid.clone()),
            action: format!("service.restart:{}", p.service.as_str()),
            version: Some(ver),
            artifact_sha256: None,
            generation: gen,
            outcome: "ok".into(),
            reason: None,
        });
        st.save_persistent();
    }
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "running".into(),
        message: None,
    }))
}

/// Ensures Holder is running and its endpoint is ready (§4.1, §5.2.1, §5.2.5).
///
/// - Strictly verifies caller OS peer PID matches the active managed Worker!
/// - Coalesces concurrent requests via `holder_ensure_lock` so at most one Holder is spawned.
/// - Never sends PTY `Hello` (only verifies lock, record, OS identity, and socket accept readiness).
async fn handle_holder_ensure(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    params: HolderEnsureParams,
) -> Result<Value, RpcError> {
    // 1. Strict peer PID & managed Worker generation verification (§4.1)
    {
        let st = core.state.lock().await;
        let Some(ref worker_proc) = st.worker.process else {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "holder.ensure rejected: no managed Worker is currently active",
            ));
        };
        let Some(caller_pid) = peer.pid else {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "holder.ensure rejected: peer process identity could not be verified",
            ));
        };
        if caller_pid != worker_proc.pid || !verify_record_matches_os(&worker_proc.record) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "holder.ensure rejected: peer pid {caller_pid} does not match managed Worker pid {}",
                    worker_proc.pid
                ),
            ));
        }
        if let Some(ref req_gen) = params.worker_generation {
            if req_gen != &worker_proc.generation {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "holder.ensure rejected: worker_generation mismatch",
                ));
            }
        }
    }

    // 2. Coalesce concurrent `holder.ensure` calls
    let _ensure_guard = core.holder_ensure_lock.lock().await;

    // 3. Check if existing Holder is alive and valid
    let runtime_dir = { core.state.lock().await.opts.paths.runtime_dir.clone() };
    {
        let mut st = core.state.lock().await;
        if let Some(ref mut hp) = st.holder.process {
            if hp.try_poll_exit().is_none() && is_service_lock_held(&runtime_dir, "holder") {
                return Ok(json!(HolderEnsureResult {
                    ready: true,
                    pid: hp.pid,
                    generation: hp.generation.clone(),
                    version: hp.version.clone(),
                    endpoint: hp.record.endpoint.clone().unwrap_or_default(),
                    degraded: st.holder.degraded,
                }));
            }
            st.holder.process = None;
            st.holder.state = ServiceState::Stopped;
        }
    }

    // Also probe disk in case a valid Holder survived independently
    match probe_and_adopt_service(&runtime_dir, "holder", Duration::from_millis(500)).await {
        AdoptionOutcome::Adopted { record, .. } => {
            let record = *record;
            let res = HolderEnsureResult {
                ready: true,
                pid: record.pid,
                generation: record.generation.clone(),
                version: record.version.clone(),
                endpoint: record.endpoint.clone().unwrap_or_default(),
                degraded: false,
            };
            let mut st = core.state.lock().await;
            st.holder.state = ServiceState::Running;
            st.holder.degraded = false;
            st.holder.process = Some(LiveProcess {
                pid: record.pid,
                generation: record.generation.clone(),
                version: record.version.clone(),
                record,
                child: None,
            });
            return Ok(json!(res));
        }
        AdoptionOutcome::OwnershipConflict { reason } => {
            return Err(RpcError::from_kind(
                ErrorKind::Conflict,
                format!("ownership_conflict: {reason}"),
            ));
        }
        AdoptionOutcome::Absent => {}
    }

    // 4. Spawn Holder from committed `current` (fallback to verified `previous` on initial launch failure, §5.2.5)
    let (primary_ver, prev_ver) = {
        let st = core.state.lock().await;
        (
            st.version_state.current.clone(),
            st.version_state.previous.clone(),
        )
    };

    match spawn_and_wait_holder(core, &primary_ver, false).await {
        Ok(res) => Ok(json!(res)),
        Err(primary_err) => {
            if let Some(prev) = prev_ver {
                if prev != primary_ver {
                    tracing::warn!(
                        error = %primary_err,
                        fallback_version = %prev,
                        "initial Holder launch from current failed; falling back to verified previous version"
                    );
                    if let Ok(res) = spawn_and_wait_holder(core, &prev, true).await {
                        return Ok(json!(res));
                    }
                }
            }
            Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                format!("failed starting Holder: {primary_err}"),
            ))
        }
    }
}

async fn spawn_and_wait_holder(
    core: &Arc<SupervisorCore>,
    version: &str,
    degraded: bool,
) -> Result<HolderEnsureResult> {
    let (spec, gen, runtime_dir) = {
        let st = core.state.lock().await;
        let runtime_bin = st.runtime_bin_for_version(version)?;
        let ring_bytes = parse_byte_size(&st.config.worker.holder_ring_buffer)
            .ok()
            .map(|v| v as usize);
        let gen = format!("holder-{}", ulid::Ulid::new());
        let runtime_dir = st.opts.paths.runtime_dir.clone();
        let spec = SpawnServiceSpec {
            runtime_bin,
            runtime_dir: runtime_dir.clone(),
            config_path: st.opts.config_path.clone(),
            state_dir: st.state_dir_for(ManagedService::Worker),
            generation: gen.clone(),
            version: version.to_string(),
            supervisor_pid: st.pid,
            supervisor_generation: st.generation.clone(),
            holder_ring_bytes: ring_bytes,
            holder_idle_timeout_ms: st.opts.holder_idle_timeout_ms,
            connect_local_cloud: false,
            logs_dir: Some(st.opts.paths.logs_dir.clone()),
        };
        (spec, gen, runtime_dir)
    };

    let mut child = spawn_managed_process("holder", &spec)?;
    let pid = child.id().unwrap_or(0);

    // Wait for `holder.lock` + `holder.json` matching `gen` + endpoint file ready (NO PTY Hello!)
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(exit)) = child.try_wait() {
            return Err(anyhow!("holder exited during startup with {exit}"));
        }
        if is_service_lock_held(&runtime_dir, "holder") {
            if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&runtime_dir, "holder") {
                if rec.generation == gen && rec.pid == pid {
                    #[cfg(unix)]
                    let sock_ready = runtime_dir
                        .join(LocalEndpointKind::Holder.unix_filename())
                        .exists();
                    #[cfg(not(unix))]
                    let sock_ready = true;
                    if sock_ready {
                        let endpoint = rec.endpoint.clone().unwrap_or_default();
                        let res = HolderEnsureResult {
                            ready: true,
                            pid,
                            generation: gen.clone(),
                            version: version.to_string(),
                            endpoint,
                            degraded,
                        };
                        let mut st = core.state.lock().await;
                        st.holder.state = ServiceState::Running;
                        st.holder.degraded = degraded;
                        st.holder.process = Some(LiveProcess {
                            pid,
                            generation: gen,
                            version: version.to_string(),
                            record: rec,
                            child: Some(child),
                        });
                        return Ok(res);
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let _ = child.kill().await;
    let _ = child.wait().await;
    Err(anyhow!("timed out waiting for Holder readiness"))
}

async fn handle_update_check(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    p: UpdateCheckParams,
) -> Result<Value, RpcError> {
    let oid = p
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));
    let mut st = core.state.lock().await;
    let now = st.opts.clock.now_unix_ms();
    st.persistent.last_update_check_ms = Some(now);
    let avail = st.persistent.available_version.clone();
    let gen = st.generation.clone();
    st.persistent.record_audit(SupervisorAuditEntry {
        ts_ms: now,
        actor_pid: peer.pid,
        actor_uid: peer.uid,
        operation_id: Some(oid.clone()),
        action: "update.check".into(),
        version: avail.clone(),
        artifact_sha256: None,
        generation: Some(gen),
        outcome: "ok".into(),
        reason: None,
    });
    st.save_persistent();
    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "checked".into(),
        message: avail.map(|v| format!("available version: {v}")),
    }))
}

/// Validates a staged candidate and starts an asynchronous unified update transaction (§7.1).
async fn handle_update_start(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    params: UpdateStartParams,
) -> Result<Value, RpcError> {
    let oid = params
        .operation_id
        .clone()
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));

    // Check single-transaction guard & recovery_required state
    let (
        paths,
        keys,
        running_sup_ver,
        committed_cur,
        holder_proto,
        config_digest,
        cloud_schema,
        staging_root,
    ) = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "supervisor is in recovery_required state; resolve recovery before updating",
            ));
        }
        if let Some(ref tx) = st.active_update {
            if !tx.phase.is_terminal() {
                return Err(RpcError::from_kind(
                    ErrorKind::Busy,
                    format!("update transaction `{}` is already active", tx.operation_id),
                ));
            }
        }
        st.reload_config_view()
            .map_err(|e| RpcError::from_kind(ErrorKind::InvalidParams, e.to_string()))?;
        let cloud_schema = st.cloud.last_status.as_ref().and_then(|s| s.schema_version);
        let holder_proto = st
            .holder
            .process
            .as_ref()
            .map(|_| st.holder.protocol_version);
        (
            st.opts.paths.clone(),
            st.opts.release_keys.clone(),
            st.opts.running_version.clone(),
            st.version_state.current.clone(),
            holder_proto,
            st.config_digest.clone(),
            cloud_schema,
            st.opts.paths.staging_dir(),
        )
    };

    // Restrict staged_dir strictly inside `<runtime_root>/staging/` so RPC callers cannot read arbitrary files (§4.1)!
    let staged_dir = match params.staged_dir {
        Some(ref rel_or_abs) => {
            let p = PathBuf::from(rel_or_abs);
            let canon_staging =
                std::fs::canonicalize(&staging_root).unwrap_or_else(|_| staging_root.clone());
            let canon_cand = std::fs::canonicalize(&p).map_err(|e| {
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("staged_dir `{rel_or_abs}` invalid: {e}"),
                )
            })?;
            if !canon_cand.starts_with(&canon_staging) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "staged_dir must reside inside runtime staging/ directory",
                ));
            }
            canon_cand
        }
        None => {
            let ver = params.version.as_deref().ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "update.start requires staged_dir or version prepared in staging/",
                )
            })?;
            crate::supervisor::validate_version_segment(ver)
                .map_err(|e| RpcError::from_kind(ErrorKind::InvalidParams, e.to_string()))?;
            staging_root.join(ver)
        }
    };

    let manifest_path = staged_dir.join("manifest.json");
    let sig_path = staged_dir.join("manifest.sig");
    let staged_bin = staged_dir.join(RUNTIME_BIN_NAME);

    let manifest_raw = std::fs::read(&manifest_path).map_err(|e| {
        RpcError::from_kind(
            ErrorKind::InvalidParams,
            format!("missing staged manifest.json: {e}"),
        )
    })?;
    let sig_raw = std::fs::read(&sig_path).map_err(|e| {
        RpcError::from_kind(
            ErrorKind::InvalidParams,
            format!("missing staged manifest.sig: {e}"),
        )
    })?;

    // Independent Supervisor verification (§6.2.3)
    let preflight = verify_staged_candidate(
        &keys,
        &manifest_raw,
        &sig_raw,
        &staged_bin,
        &PreflightContext {
            running_supervisor_version: &running_sup_ver,
            committed_current_version: &committed_cur,
            running_holder_protocol: holder_proto,
            target_triple: current_target_triple(),
            existing_cloud_schema_version: cloud_schema,
            current_binary_max_schema: CURRENT_CLOUD_SCHEMA_VERSION,
        },
    );

    let (target_version, artifact_sha256, data_rollback_safe) = match preflight {
        CandidatePreflight::Ready {
            version,
            runtime_sha256,
            data_rollback_safe,
        } => (version, runtime_sha256, data_rollback_safe),
        CandidatePreflight::Deferred { reason } => {
            return Err(RpcError::from_kind(ErrorKind::Unavailable, reason));
        }
        CandidatePreflight::Rejected { reason } => {
            return Err(RpcError::from_kind(ErrorKind::InvalidParams, reason));
        }
    };

    // Promote from staging/ into immutable versions/<target_version>/
    let _promoted_bin =
        promote_staged_to_versions(&paths, &target_version, &staged_bin, &artifact_sha256)
            .map_err(|e| RpcError::from_kind(ErrorKind::Conflict, e.to_string()))?;

    // Persist Preparing transaction
    let now_unix = core.state.lock().await.opts.clock.now_unix_ms();
    let tx = UpdateTransaction {
        operation_id: oid.clone(),
        from: committed_cur,
        to: target_version.clone(),
        phase: UpdatePhase::Preparing,
        artifact_sha256: artifact_sha256.clone(),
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
    tx.write_atomic(&paths.update_json_path())
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;

    {
        let mut st = core.state.lock().await;
        let gen = st.generation.clone();
        st.active_update = Some(tx.clone());
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: now_unix,
            actor_pid: peer.pid,
            actor_uid: peer.uid,
            operation_id: Some(oid.clone()),
            action: "update.start".into(),
            version: Some(target_version),
            artifact_sha256: Some(artifact_sha256),
            generation: Some(gen),
            outcome: "accepted".into(),
            reason: None,
        });
        st.save_persistent();
    }

    // Spawn transaction runner asynchronously so CLI disconnect never cancels the update (§4.1)
    let core_bg = Arc::clone(core);
    tokio::spawn(async move {
        execute_update_transaction(core_bg, tx, false).await;
    });

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "preparing".into(),
        message: None,
    }))
}

/// Initiates manual rollback to committed `previous` version using the same drain/observe/commit flow (§7.3).
async fn handle_update_rollback(
    core: &Arc<SupervisorCore>,
    peer: LocalPeerCred,
    params: UpdateRollbackParams,
) -> Result<Value, RpcError> {
    let oid = params
        .operation_id
        .unwrap_or_else(|| format!("op-{}", ulid::Ulid::new()));

    let (tx, paths) = {
        let mut st = core.state.lock().await;
        if st.recovery_required {
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "supervisor is in recovery_required state",
            ));
        }
        if let Some(ref active) = st.active_update {
            if !active.phase.is_terminal() {
                return Err(RpcError::from_kind(
                    ErrorKind::Busy,
                    format!(
                        "update transaction `{}` is already active",
                        active.operation_id
                    ),
                ));
            }
        }
        let prev = st.version_state.previous.clone().ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                "no previous committed version available for rollback",
            )
        })?;
        let prev_bin = st
            .runtime_bin_for_version(&prev)
            .map_err(|e| RpcError::from_kind(ErrorKind::NotFound, e.to_string()))?;
        let prev_sha = sha256_file_hex(&prev_bin)
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;
        st.reload_config_view()
            .map_err(|e| RpcError::from_kind(ErrorKind::InvalidParams, e.to_string()))?;
        let now_unix = st.opts.clock.now_unix_ms();
        let tx = UpdateTransaction {
            operation_id: oid.clone(),
            from: st.version_state.current.clone(),
            to: prev.clone(),
            phase: UpdatePhase::Preparing,
            artifact_sha256: prev_sha.clone(),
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
        let gen = st.generation.clone();
        st.active_update = Some(tx.clone());
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: now_unix,
            actor_pid: peer.pid,
            actor_uid: peer.uid,
            operation_id: Some(oid.clone()),
            action: "update.rollback".into(),
            version: Some(prev),
            artifact_sha256: Some(prev_sha),
            generation: Some(gen),
            outcome: "accepted".into(),
            reason: Some("manual_rollback".into()),
        });
        st.save_persistent();
        (tx, st.opts.paths.clone())
    };

    tx.write_atomic(&paths.update_json_path())
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?;

    let core_bg = Arc::clone(core);
    tokio::spawn(async move {
        execute_update_transaction(core_bg, tx, true).await;
    });

    Ok(json!(OperationAcceptedResult {
        accepted: true,
        operation_id: oid,
        phase: "preparing".into(),
        message: Some("manual rollback initiated".into()),
    }))
}

/// Full §7.1 update transaction state machine:
/// `Preparing -> Draining -> Stopping -> Starting -> Observing (60s) -> Committing -> Completed`
/// with safe resume on drain failure and single automatic rollback on post-stop failure.
async fn execute_update_transaction(
    core: Arc<SupervisorCore>,
    mut tx: UpdateTransaction,
    is_manual_rollback: bool,
) {
    let _upd_guard = core.update_lock.lock().await;
    let (paths, sup_gen, drain_timeout, obs_ms) = {
        let st = core.state.lock().await;
        let dt = st
            .config
            .update
            .drain_timeout_duration()
            .unwrap_or(Duration::from_secs(300));
        (
            st.opts.paths.clone(),
            st.generation.clone(),
            dt,
            st.opts.observation_duration_ms,
        )
    };
    let tx_path = paths.update_json_path();
    let runtime_dir = paths.runtime_dir.clone();

    let persist_tx = |tx: &UpdateTransaction| {
        let _ = tx.write_atomic(&tx_path);
    };

    // ---- Phase 1: Draining ----
    // Participating drain set = actually running Cloud/Worker (even if disabled in config, §7.1.1)
    let running_services: Vec<ManagedService> = {
        let st = core.state.lock().await;
        let mut list = Vec::new();
        if st.cloud.process.is_some() {
            list.push(ManagedService::Cloud);
        }
        if st.worker.process.is_some() {
            list.push(ManagedService::Worker);
        }
        list
    };

    tx.phase = UpdatePhase::Draining;
    persist_tx(&tx);
    core.state.lock().await.active_update = Some(tx.clone());

    let mut drained: Vec<ManagedService> = Vec::new();
    let mut drain_failed: Option<String> = None;

    let drain_deadline = Instant::now() + drain_timeout;
    for svc in &running_services {
        let kind = match svc {
            ManagedService::Cloud => LocalEndpointKind::CloudRpc,
            ManagedService::Worker => LocalEndpointKind::WorkerRpc,
        };
        let mut svc_drained = false;
        while Instant::now() < drain_deadline {
            match call_service_drain(
                &runtime_dir,
                kind,
                &DrainParams {
                    supervisor_generation: Some(sup_gen.clone()),
                    reason: Some(format!("update_to_{}", tx.to)),
                    timeout_ms: Some(drain_timeout.as_millis() as u64),
                },
                Duration::from_secs(5),
            )
            .await
            {
                Ok(res) if res.drained => {
                    svc_drained = true;
                    break;
                }
                Ok(res) => {
                    if Instant::now() + Duration::from_millis(250) >= drain_deadline {
                        drain_failed = Some(format!(
                            "{} drain timed out (active_turns={}, pending_approvals={}, active_transfers={}, reasons={:?})",
                            svc.as_str(),
                            res.active_agent_turns,
                            res.pending_approvals,
                            res.active_transfers,
                            res.blocking_reasons
                        ));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => {
                    drain_failed = Some(format!("{} drain RPC failed: {e}", svc.as_str()));
                    break;
                }
            }
        }
        if svc_drained {
            drained.push(*svc);
            tx.drained_services.push(svc.as_str().to_string());
            persist_tx(&tx);
        } else {
            if drain_failed.is_none() {
                drain_failed = Some(format!("{} drain timed out", svc.as_str()));
            }
            break;
        }
    }

    // If either service failed/timed out drain BEFORE stopping any process -> resume drained services & defer! (§7.1.2)
    if let Some(reason) = drain_failed {
        for svc in drained {
            let kind = match svc {
                ManagedService::Cloud => LocalEndpointKind::CloudRpc,
                ManagedService::Worker => LocalEndpointKind::WorkerRpc,
            };
            let _ = call_service_resume(
                &runtime_dir,
                kind,
                &ResumeParams {
                    supervisor_generation: Some(sup_gen.clone()),
                },
                Duration::from_secs(5),
            )
            .await;
        }
        let _ = UpdateTransaction::remove_file(&tx_path);
        let mut st = core.state.lock().await;
        st.active_update = None;
        st.persistent.last_update_error = Some(format!("update deferred: {reason}"));
        let ts = st.opts.clock.now_unix_ms();
        let gen = st.generation.clone();
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: None,
            actor_uid: None,
            operation_id: Some(tx.operation_id),
            action: "update.deferred".into(),
            version: Some(tx.to),
            artifact_sha256: Some(tx.artifact_sha256),
            generation: Some(gen),
            outcome: "deferred".into(),
            reason: Some(reason),
        });
        st.save_persistent();
        return;
    }

    // ---- Phase 2: Stopping (Worker first, then Cloud, §7.1.3) ----
    tx.phase = UpdatePhase::Stopping;
    persist_tx(&tx);
    core.state.lock().await.active_update = Some(tx.clone());

    let mut stop_failed: Option<String> = None;
    for svc in [ManagedService::Worker, ManagedService::Cloud] {
        if running_services.contains(&svc) {
            match stop_service_instance(&core, svc, "update_stop", true).await {
                Ok(()) => {
                    tx.stopped_services.push(svc.as_str().to_string());
                    persist_tx(&tx);
                }
                Err(e) => {
                    stop_failed = Some(format!("failed stopping {}: {e}", svc.as_str()));
                    break;
                }
            }
        }
    }

    if let Some(reason) = stop_failed {
        rollback_transaction(&core, tx, reason, is_manual_rollback).await;
        return;
    }

    // ---- Phase 3: Starting candidates per freshly reloaded `enabled` (Cloud first, then Worker, §7.1.4) ----
    let (cloud_enabled, worker_enabled) = {
        let mut st = core.state.lock().await;
        if let Err(e) = st.reload_config_view() {
            rollback_transaction(
                &core,
                tx,
                format!("config became invalid during update: {e}"),
                is_manual_rollback,
            )
            .await;
            return;
        }
        tx.config_digest = st.config_digest.clone();
        tx.phase = UpdatePhase::Starting;
        tx.unverified_services.clear();
        if !st.cloud.enabled {
            tx.unverified_services.push("cloud".into());
        }
        if !st.worker.enabled {
            tx.unverified_services.push("worker".into());
        }
        persist_tx(&tx);
        st.active_update = Some(tx.clone());
        (st.cloud.enabled, st.worker.enabled)
    };

    let mut participating_candidates = Vec::new();
    if cloud_enabled {
        participating_candidates.push(ManagedService::Cloud);
    }
    if worker_enabled {
        participating_candidates.push(ManagedService::Worker);
    }

    for svc in &participating_candidates {
        match start_service_instance(&core, *svc, Some(&tx.to)).await {
            Ok(()) => {
                let st = core.state.lock().await;
                if let Some(ref p) = st.slot(*svc).process {
                    tx.candidate_generations
                        .insert(svc.as_str().to_string(), p.generation.clone());
                }
                persist_tx(&tx);
            }
            Err(e) => {
                rollback_transaction(
                    &core,
                    tx,
                    format!("candidate {} failed startup: {e}", svc.as_str()),
                    is_manual_rollback,
                )
                .await;
                return;
            }
        }
    }

    // ---- Phase 4: Stable Observation (fixed 60s continuous healthy, 10s ping / 5s timeout, §7.1.5) ----
    tx.phase = UpdatePhase::Observing;
    persist_tx(&tx);
    core.state.lock().await.active_update = Some(tx.clone());

    if !participating_candidates.is_empty() && obs_ms > 0 {
        let start_mono = core.state.lock().await.opts.clock.monotonic_ms();
        let mut obs = ObservationTracker::new(start_mono, obs_ms);
        let probe_interval_ms = FAST_PING_INTERVAL_MS.min(obs_ms.max(50));

        loop {
            tokio::time::sleep(Duration::from_millis(probe_interval_ms.min(500))).await;

            // Check candidate crashes immediately
            let mut crashed: Option<String> = None;
            {
                let mut st = core.state.lock().await;
                for svc in &participating_candidates {
                    if let Some(ref mut p) = st.slot_mut(*svc).process {
                        if let Some(code) = p.try_poll_exit() {
                            crashed = Some(format!(
                                "candidate {} exited during observation (code={code:?})",
                                svc.as_str()
                            ));
                            break;
                        }
                    } else {
                        crashed = Some(format!(
                            "candidate {} missing during observation",
                            svc.as_str()
                        ));
                        break;
                    }
                }
            }
            if let Some(reason) = crashed {
                rollback_transaction(&core, tx, reason, is_manual_rollback).await;
                return;
            }

            // Probe all participating candidates
            let mut all_ok = true;
            for svc in &participating_candidates {
                let kind = match svc {
                    ManagedService::Cloud => LocalEndpointKind::CloudRpc,
                    ManagedService::Worker => LocalEndpointKind::WorkerRpc,
                };
                if call_service_ping(&runtime_dir, kind, Duration::from_millis(PING_TIMEOUT_MS))
                    .await
                    .is_err()
                {
                    all_ok = false;
                    break;
                }
            }

            // If both Cloud & Worker are enabled, verify `local` route readiness at least once
            if all_ok && cloud_enabled && worker_enabled {
                if let Ok(cloud_st) = call_service_status(
                    &runtime_dir,
                    LocalEndpointKind::CloudRpc,
                    Duration::from_millis(PING_TIMEOUT_MS),
                )
                .await
                {
                    if cloud_st.local_route_ready == Some(false) {
                        // Allow brief convergence during early observation window; require true before passing
                        let now_mono = core.state.lock().await.opts.clock.monotonic_ms();
                        if now_mono.saturating_sub(start_mono) >= obs_ms {
                            all_ok = false;
                        }
                    }
                }
            }

            let now_mono = core.state.lock().await.opts.clock.monotonic_ms();
            let outcome = if all_ok {
                obs.on_probe_ok(now_mono)
            } else {
                obs.on_probe_fail()
            };
            match outcome {
                ObservationOutcome::Continue => {}
                ObservationOutcome::Passed => break,
                ObservationOutcome::Rollback => {
                    rollback_transaction(
                        &core,
                        tx,
                        "candidate failed 3 consecutive probes during observation window".into(),
                        is_manual_rollback,
                    )
                    .await;
                    return;
                }
            }
        }
    }

    // ---- Phase 5: Committing (atomic state.json swap: previous = old current, current = to, §7.1.6) ----
    tx.phase = UpdatePhase::Committing;
    persist_tx(&tx);
    core.state.lock().await.active_update = Some(tx.clone());

    let new_state = VersionState {
        current: tx.to.clone(),
        previous: Some(tx.from.clone()),
    };
    if let Err(e) = new_state.write_atomic(&paths.state_json_path()) {
        rollback_transaction(
            &core,
            tx,
            format!("failed committing state.json: {e}"),
            is_manual_rollback,
        )
        .await;
        return;
    }

    // ---- Phase 6: Completed + Prune unreferenced versions (§7.1.7) ----
    tx.phase = UpdatePhase::Completed;
    persist_tx(&tx);
    let _ = UpdateTransaction::remove_file(&tx_path);

    let mut st = core.state.lock().await;
    st.version_state = new_state;
    let refs = st.referenced_versions();
    let _ = prune_unreferenced_versions(&st.opts.paths, &st.version_state, &refs);
    st.active_update = None;
    st.persistent.last_update_error = None;
    let ts = st.opts.clock.now_unix_ms();
    let gen = st.generation.clone();
    st.persistent.record_audit(SupervisorAuditEntry {
        ts_ms: ts,
        actor_pid: None,
        actor_uid: None,
        operation_id: Some(tx.operation_id),
        action: if is_manual_rollback {
            "update.rollback.completed".into()
        } else {
            "update.completed".into()
        },
        version: Some(tx.to),
        artifact_sha256: Some(tx.artifact_sha256),
        generation: Some(gen),
        outcome: "completed".into(),
        reason: None,
    });
    st.save_persistent();
}

/// Executes atomic single rollback back to `tx.from` (or enters `recovery_required` if unsafe or rollback fails, §7.3).
async fn rollback_transaction(
    core: &Arc<SupervisorCore>,
    mut tx: UpdateTransaction,
    reason: String,
    is_manual_rollback: bool,
) {
    let paths = { core.state.lock().await.opts.paths.clone() };
    let tx_path = paths.update_json_path();

    if !tx.data_rollback_safe || tx.rollback_attempted {
        tx.phase = UpdatePhase::RecoveryRequired;
        tx.last_error = Some(reason.clone());
        let _ = tx.write_atomic(&tx_path);
        let mut st = core.state.lock().await;
        st.active_update = Some(tx);
        st.recovery_required = true;
        st.recovery_reason = Some(reason);
        st.save_persistent();
        return;
    }

    tx.phase = UpdatePhase::RollingBack;
    tx.rollback_attempted = true;
    tx.last_error = Some(reason.clone());
    let _ = tx.write_atomic(&tx_path);
    core.state.lock().await.active_update = Some(tx.clone());

    // Stop candidate Worker then Cloud
    for svc in [ManagedService::Worker, ManagedService::Cloud] {
        let _ = stop_service_instance(core, svc, "update_rollback", true).await;
    }

    // Re-read config enabled flags and start `tx.from` (Cloud then Worker)
    let (cloud_enabled, worker_enabled) = {
        let mut st = core.state.lock().await;
        let _ = st.reload_config_view();
        (st.cloud.enabled, st.worker.enabled)
    };

    let mut rollback_ok = true;
    for (svc, enabled) in [
        (ManagedService::Cloud, cloud_enabled),
        (ManagedService::Worker, worker_enabled),
    ] {
        if enabled {
            if let Err(e) = start_service_instance(core, svc, Some(&tx.from)).await {
                tracing::error!(service = svc.as_str(), error = %e, "rollback service start failed");
                rollback_ok = false;
            } else {
                tx.restored_services.push(svc.as_str().to_string());
                let _ = tx.write_atomic(&tx_path);
            }
        }
    }

    let mut st = core.state.lock().await;
    let ts = st.opts.clock.now_unix_ms();
    let gen = st.generation.clone();
    if rollback_ok {
        tx.phase = UpdatePhase::RolledBack;
        let _ = tx.write_atomic(&tx_path);
        let _ = UpdateTransaction::remove_file(&tx_path);
        if !is_manual_rollback {
            st.persistent
                .mark_artifact_rejected(tx.to.clone(), tx.artifact_sha256.clone());
        }
        st.persistent.last_update_error =
            Some(format!("rolled back {} -> {}: {reason}", tx.to, tx.from));
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: None,
            actor_uid: None,
            operation_id: Some(tx.operation_id),
            action: "update.rolled_back".into(),
            version: Some(tx.to),
            artifact_sha256: Some(tx.artifact_sha256),
            generation: Some(gen),
            outcome: "rolled_back".into(),
            reason: Some(reason),
        });
        st.active_update = None;
        st.save_persistent();
    } else {
        tx.phase = UpdatePhase::RecoveryRequired;
        tx.last_error = Some(format!("rollback failed after: {reason}"));
        let _ = tx.write_atomic(&tx_path);
        st.active_update = Some(tx.clone());
        st.recovery_required = true;
        let rec_reason = tx.last_error.clone();
        st.recovery_reason = rec_reason.clone();
        st.persistent.record_audit(SupervisorAuditEntry {
            ts_ms: ts,
            actor_pid: None,
            actor_uid: None,
            operation_id: Some(tx.operation_id),
            action: "update.recovery_required".into(),
            version: Some(tx.to),
            artifact_sha256: Some(tx.artifact_sha256),
            generation: Some(gen),
            outcome: "recovery_required".into(),
            reason: rec_reason,
        });
        st.save_persistent();
    }
}
