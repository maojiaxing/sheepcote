//! Mode B in-process embedded controller (`EmbeddedSupervisor`, OQ-2, OQ-3, ID-9):
//! - Zero background Supervisor daemon required
//! - Default `UpdateMode::Notify` (never silently force-restarts a user's desktop app)
//! - Manual update apply flow with `boot_guard.json` automatic crash rollback in Launcher
//! - In-process `OnDemandManager` for detached helper processes (e.g. PTY Holder surviving restarts)
//! - `ConnectionMode` (`Auto` | `Embedded` | `Managed`) with external daemon detection (OQ-3)

use crate::client::ServiceEnsureResult;
use crate::driver::{AdoptionOutcome, DriverContext, DriverRegistry, SpawnPlan};
use crate::ipc::LocalStream;
use crate::layout::{atomic_write_bytes_io, AppLayout, BootGuard, BootRollbackRecord, VersionState};
use crate::process::{
    is_service_lock_held, now_unix_ms, sync_dir, LiveProcess, ServiceRuntimeRecord,
};
use crate::service::{ServiceId, ServiceSpec};
use crate::update::{
    current_target_triple, sha256_file_hex, TrustedReleaseKeys, UpdateMode, VersionStore,
};
use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{broadcast, Mutex};

/// Persisted user lifecycle intent for an embedded on-demand service
/// (`<runtime_dir>/<service_id>.intent.json`). Defaults to `desired_running = true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceIntent {
    #[serde(default = "default_desired_running")]
    pub desired_running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub updated_at_ms: u64,
}

fn default_desired_running() -> bool {
    true
}

impl Default for ServiceIntent {
    fn default() -> Self {
        Self {
            desired_running: true,
            reason: None,
            updated_at_ms: 0,
        }
    }
}

/// Structured lifecycle errors returned by `EmbeddedSupervisor` / `OnDemandManager`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EmbeddedServiceError {
    #[error("service `{service_id}` is stopped by user intent (desired_running = false)")]
    UserStopped { service_id: String },
}

/// Returns true if `err` represents `EmbeddedServiceError::UserStopped`.
pub fn is_user_stopped_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<EmbeddedServiceError>()
        .is_some_and(|e| matches!(e, EmbeddedServiceError::UserStopped { .. }))
}

/// Event emitted when `EmbeddedSupervisor` detects a newer signed release under `UpdateMode::Notify`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateAvailableEvent {
    pub track_id: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
}

/// Connection mode for hosts (such as Ewe Desktop) supporting both Mode A and Mode B (OQ-3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    /// Detect active external Supervisor/Worker; if live connect via Mode A, else run embedded Mode B.
    #[default]
    Auto,
    /// Force Mode B in-process embedded runtime with private `embedded runtime_dir`.
    Embedded,
    /// Force Mode A connection to an external managed Supervisor/Worker.
    Managed,
}

/// Detected active mode resolved from `ConnectionMode::Auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedConnectionMode {
    ManagedExternal,
    EmbeddedLocal,
}

/// Probes whether an external Mode A Supervisor or Worker is actively serving in `standard_runtime_dir` (OQ-3).
pub async fn detect_external_supervisor(standard_runtime_dir: &Path) -> bool {
    if is_service_lock_held(standard_runtime_dir, "supervisor") {
        return true;
    }
    if LocalStream::connect_in_dir(standard_runtime_dir, "supervisor.sock")
        .await
        .is_ok()
    {
        return true;
    }
    if LocalStream::connect_in_dir(standard_runtime_dir, "worker.sock")
        .await
        .is_ok()
    {
        return true;
    }
    false
}

/// Resolves whether a host should attach to an external Mode A daemon or run Mode B embedded (OQ-3).
pub async fn resolve_connection_mode(
    mode: ConnectionMode,
    standard_runtime_dir: &Path,
) -> ResolvedConnectionMode {
    match mode {
        ConnectionMode::Managed => ResolvedConnectionMode::ManagedExternal,
        ConnectionMode::Embedded => ResolvedConnectionMode::EmbeddedLocal,
        ConnectionMode::Auto => {
            if detect_external_supervisor(standard_runtime_dir).await {
                ResolvedConnectionMode::ManagedExternal
            } else {
                ResolvedConnectionMode::EmbeddedLocal
            }
        }
    }
}

struct OnDemandEntry {
    spec: ServiceSpec,
    process: Option<LiveProcess>,
    /// Optional socket filename to wait for inside `runtime_dir` before reporting ready (e.g. `"holder.sock"`).
    wait_socket: Option<String>,
}

/// In-process single-flight manager for detached on-demand helper processes (e.g. PTY Holder).
///
/// Spawned helpers run detached in their own OS session/process group so restarting or updating
/// the embedding desktop app keeps live PTYs and helper sessions intact.
pub struct OnDemandManager {
    layout: AppLayout,
    running_version: String,
    host_generation: String,
    drivers: DriverRegistry,
    entries: Mutex<BTreeMap<ServiceId, OnDemandEntry>>,
    ensure_lock: Mutex<()>,
}

impl OnDemandManager {
    pub fn new(layout: AppLayout, running_version: impl Into<String>) -> Self {
        Self {
            layout,
            running_version: running_version.into(),
            host_generation: format!("emb-{}", ulid::Ulid::new()),
            drivers: DriverRegistry::with_builtins(),
            entries: Mutex::new(BTreeMap::new()),
            ensure_lock: Mutex::new(()),
        }
    }

    pub async fn register(&self, spec: ServiceSpec, wait_socket: Option<String>) -> Result<()> {
        spec.validate()?;
        let mut map = self.entries.lock().await;
        map.insert(
            spec.id.clone(),
            OnDemandEntry {
                spec,
                process: None,
                wait_socket,
            },
        );
        Ok(())
    }

    fn intent_path(&self, id: &ServiceId) -> PathBuf {
        self.layout
            .runtime_dir
            .join(format!("{}.intent.json", id.as_str()))
    }

    pub fn read_intent(&self, service_id: &str) -> Result<ServiceIntent> {
        let id = ServiceId::new(service_id)?;
        let path = self.intent_path(&id);
        if !path.exists() {
            return Ok(ServiceIntent::default());
        }
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed reading service intent {}", path.display()))?;
        let intent: ServiceIntent = serde_json::from_str(&raw)
            .with_context(|| format!("failed parsing service intent {}", path.display()))?;
        Ok(intent)
    }

    fn write_intent(
        &self,
        id: &ServiceId,
        desired_running: bool,
        reason: Option<String>,
    ) -> Result<ServiceIntent> {
        std::fs::create_dir_all(&self.layout.runtime_dir)?;
        let intent = ServiceIntent {
            desired_running,
            reason,
            updated_at_ms: now_unix_ms(),
        };
        let bytes = serde_json::to_vec_pretty(&intent)?;
        let path = self.intent_path(id);
        atomic_write_bytes_io(&path, &bytes)
            .with_context(|| format!("failed writing service intent {}", path.display()))?;
        Ok(intent)
    }

    fn driver_context(&self) -> DriverContext {
        DriverContext {
            layout: self.layout.clone(),
            runtime_dir: self.layout.runtime_dir.clone(),
            config_path: if self.layout.config_file.exists() {
                Some(self.layout.config_file.clone())
            } else {
                None
            },
            supervisor_pid: std::process::id(),
            supervisor_generation: self.host_generation.clone(),
            startup_grace: Duration::from_secs(2),
        }
    }

    pub fn desired_running(&self, service_id: &str) -> Result<bool> {
        Ok(self.read_intent(service_id)?.desired_running)
    }

    /// Ensures the named on-demand helper is alive and ready (single-flight coalesced).
    ///
    /// Respects persisted `<runtime_dir>/<service_id>.intent.json`: when `desired_running == false`,
    /// returns `EmbeddedServiceError::UserStopped` without adopting or spawning the service.
    pub async fn ensure(&self, service_id: &str) -> Result<ServiceEnsureResult> {
        self.ensure_with_options(service_id, false).await
    }

    /// Like `ensure`, with optional `force_start = true` that clears a persisted stop intent
    /// (`desired_running = true`) before adopting or spawning the service.
    pub async fn ensure_with_options(
        &self,
        service_id: &str,
        force_start: bool,
    ) -> Result<ServiceEnsureResult> {
        let id = ServiceId::new(service_id)?;
        let _guard = self.ensure_lock.lock().await;
        if force_start {
            self.write_intent(&id, true, None)?;
        } else {
            let intent = self.read_intent(id.as_str())?;
            if !intent.desired_running {
                return Err(EmbeddedServiceError::UserStopped {
                    service_id: id.to_string(),
                }
                .into());
            }
        }
        self.ensure_locked(&id, true).await
    }

    /// Persists `desired_running = false` and gracefully stops the named service (if running or
    /// surviving from a previous host run).
    pub async fn stop_service(&self, service_id: &str, timeout: Duration) -> Result<()> {
        let id = ServiceId::new(service_id)?;
        let _guard = self.ensure_lock.lock().await;
        self.write_intent(&id, false, Some("user_stopped".to_string()))?;
        self.stop_locked(&id, timeout).await
    }

    /// Clears any persisted stop intent (`desired_running = true`) and starts/adopts the service.
    pub async fn start_service(&self, service_id: &str) -> Result<ServiceEnsureResult> {
        self.ensure_with_options(service_id, true).await
    }

    /// Clears any persisted stop intent (`desired_running = true`), gracefully stops any running
    /// instance, and spawns a fresh instance.
    pub async fn restart_service(
        &self,
        service_id: &str,
        timeout: Duration,
    ) -> Result<ServiceEnsureResult> {
        let id = ServiceId::new(service_id)?;
        let _guard = self.ensure_lock.lock().await;
        self.stop_locked(&id, timeout).await?;
        self.write_intent(&id, true, None)?;
        self.ensure_locked(&id, false).await
    }

    async fn stop_locked(&self, id: &ServiceId, timeout: Duration) -> Result<()> {
        let (spec, driver, tracked) = {
            let mut map = self.entries.lock().await;
            let Some(entry) = map.get_mut(id) else {
                return Ok(());
            };
            let drv = self.drivers.get(&entry.spec.driver_kind)?;
            (entry.spec.clone(), drv, entry.process.take())
        };

        let ctx = self.driver_context();
        if let Some(mut live) = tracked {
            if live.try_poll_exit().is_none()
                || is_service_lock_held(&self.layout.runtime_dir, id.as_str())
            {
                driver.stop(&ctx, &spec, &mut live, timeout).await?;
            }
            return Ok(());
        }

        if let AdoptionOutcome::Adopted { record, .. } = driver.adopt(&ctx, &spec).await {
            let record = *record;
            let mut live = LiveProcess {
                pid: record.pid,
                generation: record.generation.clone(),
                version: record.version.clone(),
                record,
                child: None,
                control_token: None,
                slot: None,
            };
            driver.stop(&ctx, &spec, &mut live, timeout).await?;
        }
        Ok(())
    }

    async fn ensure_locked(
        &self,
        id: &ServiceId,
        allow_adopt_or_reuse: bool,
    ) -> Result<ServiceEnsureResult> {
        let (spec, driver, wait_socket) = {
            let mut map = self.entries.lock().await;
            let entry = map.get_mut(id).ok_or_else(|| {
                anyhow!("no on-demand service `{id}` registered in EmbeddedSupervisor")
            })?;
            if allow_adopt_or_reuse {
                if let Some(ref mut live) = entry.process {
                    if live.try_poll_exit().is_none()
                        && is_service_lock_held(&self.layout.runtime_dir, id.as_str())
                    {
                        return Ok(ServiceEnsureResult {
                            ready: true,
                            pid: live.pid,
                            generation: live.generation.clone(),
                            version: live.version.clone(),
                            endpoint: live.record.endpoint.clone().unwrap_or_default(),
                            degraded: false,
                        });
                    }
                    entry.process = None;
                }
            } else {
                entry.process = None;
            }
            let drv = self.drivers.get(&entry.spec.driver_kind)?;
            (entry.spec.clone(), drv, entry.wait_socket.clone())
        };

        let ctx = self.driver_context();

        // Try adopting surviving detached process first (preserves PTYs across host restarts!)
        if allow_adopt_or_reuse {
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
                    let mut map = self.entries.lock().await;
                    if let Some(entry) = map.get_mut(id) {
                        entry.process = Some(LiveProcess {
                            pid: record.pid,
                            generation: record.generation.clone(),
                            version: record.version.clone(),
                            record,
                            child: None,
                            control_token: None,
                            slot: None,
                        });
                    }
                    return Ok(res);
                }
                AdoptionOutcome::OwnershipConflict { reason } => {
                    return Err(anyhow!("ownership_conflict: {reason}"));
                }
                AdoptionOutcome::Absent => {}
            }
        }

        // Spawn fresh detached helper process
        let gen = format!("{}-{}", id.as_str(), ulid::Ulid::new());
        let launch = SpawnPlan {
            generation: gen.clone(),
            version: self.running_version.clone(),
            track_bin: None,
            slot: None,
            bind_addr: None,
            extra_env: BTreeMap::new(),
            #[cfg(unix)]
            listen_fds: Vec::new(),
        };

        // Substitute `${generation}` / `${version}` / `${runtime_dir}` placeholders in args if present
        let mut resolved_spec = spec.clone();
        for arg in &mut resolved_spec.command.args {
            *arg = arg
                .replace("${generation}", &gen)
                .replace("${version}", &self.running_version)
                .replace("${runtime_dir}", &self.layout.runtime_dir.to_string_lossy());
        }

        let mut live = driver.spawn(&ctx, &resolved_spec, launch).await?;

        // Wait until lock + runtime record + optional socket are ready (up to 5s)
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Some(code) = live.try_poll_exit() {
                return Err(anyhow!(
                    "on-demand service `{id}` exited during startup (code={code:?})"
                ));
            }
            let lock_ok = is_service_lock_held(&self.layout.runtime_dir, id.as_str());
            let rec_opt = ServiceRuntimeRecord::read_from(&self.layout.runtime_dir, id.as_str())
                .ok()
                .flatten();
            let sock_ok = match &wait_socket {
                #[cfg(unix)]
                Some(sock) => self.layout.runtime_dir.join(sock).exists(),
                #[cfg(not(unix))]
                Some(_) => true,
                None => true,
            };
            if lock_ok && sock_ok {
                if let Some(rec) = rec_opt {
                    if rec.pid == live.pid {
                        live.record = rec;
                        break;
                    }
                } else if wait_socket.is_none() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }

        let res = ServiceEnsureResult {
            ready: true,
            pid: live.pid,
            generation: live.generation.clone(),
            version: live.version.clone(),
            endpoint: live.record.endpoint.clone().unwrap_or_default(),
            degraded: false,
        };
        let mut map = self.entries.lock().await;
        if let Some(entry) = map.get_mut(id) {
            entry.process = Some(live);
        }
        Ok(res)
    }
}

/// Configuration for Mode B `EmbeddedSupervisor`.
#[derive(Debug, Clone)]
pub struct EmbeddedSupervisorConfig {
    pub layout: AppLayout,
    pub running_version: String,
    pub release_keys: TrustedReleaseKeys,
    /// Defaults to `UpdateMode::Notify` (OQ-2: never auto-restarts desktop app).
    pub update_mode: UpdateMode,
    /// Default Launcher boot-guard retry attempts before auto-rollback (default 2, ID-9).
    pub boot_guard_attempts: u32,
}

impl EmbeddedSupervisorConfig {
    pub fn new(layout: AppLayout, running_version: impl Into<String>) -> Self {
        Self {
            layout,
            running_version: running_version.into(),
            release_keys: TrustedReleaseKeys::empty(),
            update_mode: UpdateMode::Notify,
            boot_guard_attempts: 2,
        }
    }
}

/// Mode B in-process embedded Supervisor facade (OQ-2, OQ-3, ID-9).
pub struct EmbeddedSupervisor {
    layout: AppLayout,
    running_version: String,
    release_keys: TrustedReleaseKeys,
    update_mode: UpdateMode,
    boot_guard_attempts: u32,
    version_store: VersionStore,
    on_demand: OnDemandManager,
    update_events_tx: broadcast::Sender<UpdateAvailableEvent>,
}

impl EmbeddedSupervisor {
    pub fn new(cfg: EmbeddedSupervisorConfig) -> Self {
        let (update_events_tx, _) = broadcast::channel(32);
        let version_store = VersionStore::new(cfg.layout.clone());
        let on_demand = OnDemandManager::new(cfg.layout.clone(), cfg.running_version.clone());
        Self {
            layout: cfg.layout,
            running_version: cfg.running_version,
            release_keys: cfg.release_keys,
            update_mode: cfg.update_mode,
            boot_guard_attempts: cfg.boot_guard_attempts,
            version_store,
            on_demand,
            update_events_tx,
        }
    }

    pub fn layout(&self) -> &AppLayout {
        &self.layout
    }

    pub fn update_mode(&self) -> UpdateMode {
        self.update_mode
    }

    pub fn running_version(&self) -> &str {
        &self.running_version
    }

    pub fn subscribe_update_events(&self) -> broadcast::Receiver<UpdateAvailableEvent> {
        self.update_events_tx.subscribe()
    }

    /// Emits an `UpdateAvailableEvent` (used by background update checkers under `UpdateMode::Notify`).
    pub fn notify_update_available(&self, event: UpdateAvailableEvent) {
        let _ = self.update_events_tx.send(event);
    }

    /// Registers an on-demand detached helper (such as `"holder"`).
    pub async fn register_on_demand(
        &self,
        spec: ServiceSpec,
        wait_socket: Option<String>,
    ) -> Result<()> {
        self.on_demand.register(spec, wait_socket).await
    }

    /// Returns the persisted `desired_running` intent for `service_id` (defaults to `true`).
    pub fn desired_running(&self, service_id: &str) -> Result<bool> {
        self.on_demand.desired_running(service_id)
    }

    /// Ensures the named on-demand helper is running and ready.
    /// Returns `EmbeddedServiceError::UserStopped` if `stop_service` persisted `desired_running = false`.
    pub async fn ensure_on_demand(&self, service_id: &str) -> Result<ServiceEnsureResult> {
        self.on_demand.ensure(service_id).await
    }

    /// Like `ensure_on_demand`, optionally overriding a persisted stop intent when `force_start` is true.
    pub async fn ensure_on_demand_with_options(
        &self,
        service_id: &str,
        force_start: bool,
    ) -> Result<ServiceEnsureResult> {
        self.on_demand
            .ensure_with_options(service_id, force_start)
            .await
    }

    /// Persists `desired_running = false` and gracefully stops the named service.
    pub async fn stop_service(&self, service_id: &str, timeout: Duration) -> Result<()> {
        self.on_demand.stop_service(service_id, timeout).await
    }

    /// Clears any persisted stop intent (`desired_running = true`) and starts/adopts the service.
    pub async fn start_service(&self, service_id: &str) -> Result<ServiceEnsureResult> {
        self.on_demand.start_service(service_id).await
    }

    /// Clears any persisted stop intent (`desired_running = true`), gracefully stops any running
    /// instance, and starts a fresh instance.
    pub async fn restart_service(
        &self,
        service_id: &str,
        timeout: Duration,
    ) -> Result<ServiceEnsureResult> {
        self.on_demand.restart_service(service_id, timeout).await
    }

    /// Prepares a user-confirmed manual desktop update with Launcher `boot_guard.json` protection (OQ-2 + ID-9):
    /// 1. Verifies Ed25519 raw-byte signature on `staged_dir/manifest.json` + `manifest.sig`
    /// 2. Verifies SHA-256 of the staged runtime binary
    /// 3. Atomically promotes binary into `<runtime_root>/versions/<new>/<runtime_bin>`
    /// 4. Atomically writes `<runtime_root>/boot_guard.json` (`attempts_remaining` = default 2)
    /// 5. Atomically updates `<runtime_root>/state.json` (`current = new`, `previous = old`)
    ///
    /// After this returns `Ok(new_state)`, the desktop host restarts itself through the thin Launcher.
    pub fn apply_manual_update_with_boot_guard(&self, staged_dir: &Path) -> Result<VersionState> {
        let manifest_raw = std::fs::read(staged_dir.join("manifest.json"))
            .context("missing staged manifest.json")?;
        let sig_raw = std::fs::read(staged_dir.join("manifest.sig"))
            .context("missing staged manifest.sig")?;
        let manifest = self
            .release_keys
            .verify_manifest_raw(&manifest_raw, &sig_raw)?;

        let target_triple = current_target_triple();
        let artifact = manifest
            .artifacts
            .iter()
            .find(|a| a.target == target_triple)
            .ok_or_else(|| anyhow!("manifest has no artifact for target `{target_triple}`"))?;

        let bin_name = &self.layout.identity.runtime_bin;
        let staged_bin = staged_dir.join(bin_name);
        let actual_sha = sha256_file_hex(&staged_bin)?;
        if !artifact.runtime_sha256.is_empty()
            && !actual_sha.eq_ignore_ascii_case(&artifact.runtime_sha256)
        {
            return Err(anyhow!(
                "staged binary SHA-256 mismatch: expected {}, got {actual_sha}",
                artifact.runtime_sha256
            ));
        }

        let primary_tid = &self.layout.identity.primary_track_id;
        let previous_version = self
            .version_store
            .read_track_state(primary_tid)?
            .map(|s| s.current)
            .unwrap_or_else(|| self.running_version.clone());

        self.version_store.promote_staged_binary(
            primary_tid,
            &manifest.version,
            bin_name,
            &staged_bin,
            &actual_sha,
        )?;

        // Write boot_guard.json BEFORE switching state.json.current (ID-9)
        let guard = BootGuard {
            target_version: manifest.version.clone(),
            previous_version: previous_version.clone(),
            attempts_remaining: self.boot_guard_attempts,
            created_at_ms: now_unix_ms(),
        };
        guard.write_atomic(&self.layout.boot_guard_path())?;

        let new_state = VersionState {
            current: manifest.version,
            previous: Some(previous_version),
        };
        self.version_store
            .write_track_state(primary_tid, &new_state)?;
        Ok(new_state)
    }

    /// Confirms the newly booted version initialized cleanly by atomically deleting `boot_guard.json` (ID-9).
    /// Returns `Ok(true)` if a boot guard was present and cleared.
    pub fn confirm_boot_health(&self) -> Result<bool> {
        let guard_path = self.layout.boot_guard_path();
        if !guard_path.exists() {
            return Ok(false);
        }
        std::fs::remove_file(&guard_path)?;
        sync_dir(&self.layout.runtime_root);
        Ok(true)
    }

    /// Reads and clears `last_boot_rollback.json` if Launcher previously auto-rolled back a crashing update.
    pub fn take_last_boot_rollback(&self) -> Result<Option<BootRollbackRecord>> {
        let path = self.layout.last_boot_rollback_path();
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(&path)?;
        let rec: BootRollbackRecord = serde_json::from_str(&raw)?;
        let _ = std::fs::remove_file(&path);
        sync_dir(&self.layout.runtime_root);
        Ok(Some(rec))
    }

    /// Helper to locate a staged binary path for convenience.
    pub fn primary_versions_dir(&self) -> PathBuf {
        self.layout.versions_dir()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::AppIdentity;
    use crate::update::{ArtifactKind, ReleaseArtifact, ReleaseManifest};
    use ed25519_dalek::{Signer, SigningKey};
    use tempfile::TempDir;

    #[test]
    fn embedded_defaults_to_notify_and_boot_guard_lifecycle_works() {
        let dir = TempDir::new().unwrap();
        let layout = AppLayout::for_embedded(
            AppIdentity::new("ewe", "Ewe"),
            dir.path().to_path_buf(),
            dir.path().join("run"),
            dir.path().join("ewe.toml"),
        );

        // Seed v1.0.0
        let v1_bin = layout.version_binary_path("1.0.0").unwrap();
        std::fs::create_dir_all(v1_bin.parent().unwrap()).unwrap();
        std::fs::write(&v1_bin, b"#!/bin/sh\nexit 0\n").unwrap();
        VersionState {
            current: "1.0.0".into(),
            previous: None,
        }
        .write_atomic(&layout.state_json_path())
        .unwrap();

        let signing = SigningKey::from_bytes(&[55u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("ewe-k1", signing.verifying_key().to_bytes());

        let mut cfg = EmbeddedSupervisorConfig::new(layout.clone(), "1.0.0");
        cfg.release_keys = keys;
        let emb = EmbeddedSupervisor::new(cfg);
        assert_eq!(emb.update_mode(), UpdateMode::Notify);

        // Stage signed v1.1.0
        let staged = dir.path().join("staged-1.1.0");
        std::fs::create_dir_all(&staged).unwrap();
        let new_bin = staged.join(&layout.identity.runtime_bin);
        std::fs::write(&new_bin, b"#!/bin/sh\necho v1.1.0\n").unwrap();
        let sha = sha256_file_hex(&new_bin).unwrap();

        let manifest = ReleaseManifest {
            version: "1.1.0".into(),
            key_id: "ewe-k1".into(),
            track_id: None,
            kind: ArtifactKind::Binary,
            artifacts: vec![ReleaseArtifact {
                target: current_target_triple().into(),
                file: "ewe-1.1.0.tar.gz".into(),
                size: 0,
                sha256: String::new(),
                runtime_sha256: sha,
            }],
            extra: BTreeMap::new(),
        };
        let raw = serde_json::to_vec_pretty(&manifest).unwrap();
        let sig = signing.sign(&raw).to_bytes();
        std::fs::write(staged.join("manifest.json"), &raw).unwrap();
        std::fs::write(staged.join("manifest.sig"), sig).unwrap();

        let vs = emb.apply_manual_update_with_boot_guard(&staged).unwrap();
        assert_eq!(vs.current, "1.1.0");
        assert_eq!(vs.previous.as_deref(), Some("1.0.0"));
        assert!(layout.boot_guard_path().exists());

        // Confirming boot health clears boot_guard.json
        assert!(emb.confirm_boot_health().unwrap());
        assert!(!layout.boot_guard_path().exists());
        assert!(!emb.confirm_boot_health().unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn embedded_stop_intent_persists_across_recreation_and_clears_on_start_or_restart() {
        use crate::process::process_is_alive;
        use crate::service::{CommandSpec, ServiceLifecycle};
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();

        // Simple detached helper script that holds a lockfile? ProcessDriver only needs an
        // executable that stays alive; ProcessDriver writes/adopts via lock+record or PID!
        // Let's write a helper script that writes a valid worker-style runtime record & sleeps.
        let helper = dir.path().join("fake-worker.sh");
        std::fs::write(
            &helper,
            "#!/bin/sh\ntrap 'exit 0' TERM INT\nwhile true; do sleep 1; done\n",
        )
        .unwrap();
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

        let make_spec = || {
            let mut spec = ServiceSpec::new("worker", "process").unwrap();
            spec.lifecycle = ServiceLifecycle::OnDemand {
                idle_timeout_ms: None,
            };
            spec.command = CommandSpec {
                program: helper.to_string_lossy().into_owned(),
                args: vec![],
                env: BTreeMap::new(),
                cwd: None,
            };
            spec
        };

        let layout = AppLayout::for_embedded(
            AppIdentity::new("ewe", "Ewe"),
            dir.path().to_path_buf(),
            runtime_dir.clone(),
            dir.path().join("ewe.toml"),
        );

        let emb1 = EmbeddedSupervisor::new(EmbeddedSupervisorConfig::new(layout.clone(), "1.0.0"));
        emb1.register_on_demand(make_spec(), None).await.unwrap();
        assert!(emb1.desired_running("worker").unwrap());

        // First ensure spawns the helper process.
        let started1 = emb1.ensure_on_demand("worker").await.unwrap();
        assert!(started1.pid > 0 && process_is_alive(started1.pid));

        // stop_service persists desired_running=false and stops the process.
        emb1.stop_service("worker", Duration::from_secs(3))
            .await
            .unwrap();
        assert!(!emb1.desired_running("worker").unwrap());
        assert!(runtime_dir.join("worker.intent.json").exists());
        // Wait briefly for OS reap
        for _ in 0..20 {
            if !process_is_alive(started1.pid) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !process_is_alive(started1.pid),
            "stopped process must exit"
        );
        drop(emb1);

        // Recreate a brand-new EmbeddedSupervisor instance against the same runtime_dir.
        let emb2 = EmbeddedSupervisor::new(EmbeddedSupervisorConfig::new(layout.clone(), "1.0.0"));
        emb2.register_on_demand(make_spec(), None).await.unwrap();
        assert!(!emb2.desired_running("worker").unwrap());

        // ensure_on_demand MUST NOT start the stopped service and MUST return UserStopped!
        let err = emb2.ensure_on_demand("worker").await.unwrap_err();
        assert!(
            is_user_stopped_error(&err),
            "expected EmbeddedServiceError::UserStopped, got: {err:?}"
        );

        // start_service clears desired_running=false and starts a fresh process.
        let started2 = emb2.start_service("worker").await.unwrap();
        assert!(emb2.desired_running("worker").unwrap());
        assert!(started2.pid > 0 && process_is_alive(started2.pid));
        assert_ne!(started2.pid, started1.pid);

        // restart_service stops started2 and spawns a fresh PID while keeping desired_running=true.
        let restarted = emb2
            .restart_service("worker", Duration::from_secs(3))
            .await
            .unwrap();
        assert!(emb2.desired_running("worker").unwrap());
        assert!(restarted.pid > 0 && process_is_alive(restarted.pid));
        assert_ne!(restarted.pid, started2.pid);

        // Clean up child process
        emb2.stop_service("worker", Duration::from_secs(3))
            .await
            .unwrap();
    }
}
