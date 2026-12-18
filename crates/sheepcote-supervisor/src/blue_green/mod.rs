//! Blue-Green zero-downtime handover engine (`BlueGreenEngine`, §5.3, OQ-5, ID-5, ID-6):
//! - State machine: `Preparing -> StartingGreen -> VerifyingGreen -> SwitchingTraffic
//!   -> ObservingGreen -> DrainingBlue -> Committing -> Completed` (with <10ms warm-Blue rollback)
//! - Dual-slot locks & records: `<service>.blue.lock/.json`, `<service>.green.lock/.json`,
//!   and atomic `<service>.active_slot`
//! - Both `ProxyHandover` (Unix private UDS or TCP `127.0.0.1:0`) and Unix `FdHandover` (`LISTEN_FDS`)
//! - Crash recovery scanning both slots + cold-crash `fd_handover_degraded` safe degradation

pub mod fd;
pub mod proxy;

pub use fd::FdListenerHolder;
pub use proxy::{BackendEndpoint, L4Switchboard};

use crate::driver::{DriverContext, ProbeOutcome, ServiceDriver, SpawnPlan};
use crate::process::{
    atomic_write_bytes, is_service_lock_held, verify_record_matches_os, LiveProcess,
    ServiceRuntimeRecord,
};
use crate::service::{BlueGreenMode, BlueGreenSpec, ServiceSpec};
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Active or standby slot identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Slot {
    Blue,
    Green,
}

impl Slot {
    pub fn as_str(self) -> &'static str {
        match self {
            Slot::Blue => "blue",
            Slot::Green => "green",
        }
    }

    pub fn other(self) -> Self {
        match self {
            Slot::Blue => Slot::Green,
            Slot::Green => Slot::Blue,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "blue" => Some(Slot::Blue),
            "green" => Some(Slot::Green),
            _ => None,
        }
    }
}

/// Blue-Green state machine phase (§5.3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlueGreenPhase {
    Preparing,
    StartingGreen,
    VerifyingGreen,
    SwitchingTraffic,
    ObservingGreen,
    DrainingBlue,
    Committing,
    Completed,
    RolledBack,
}

/// Outcome of a Blue-Green upgrade attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlueGreenUpgradeOutcome {
    Completed {
        active_slot: Slot,
        version: String,
        pid: u32,
        degraded_stop_then_start: bool,
    },
    RolledBack {
        active_slot: Slot,
        version: String,
        reason: String,
        rollback_duration_ms: u64,
    },
}

enum HandoverTransport {
    Proxy(L4Switchboard),
    #[cfg(unix)]
    Fd(Option<FdListenerHolder>),
}

/// Dual-slot Blue-Green orchestrator for a single stateless / HTTP / gateway service.
pub struct BlueGreenEngine {
    spec: ServiceSpec,
    bg_spec: BlueGreenSpec,
    ctx: DriverContext,
    driver: Arc<dyn ServiceDriver>,
    transport: HandoverTransport,
    active_slot: Option<Slot>,
    blue: Option<LiveProcess>,
    green: Option<LiveProcess>,
    fd_handover_degraded: bool,
    last_phase: BlueGreenPhase,
}

impl BlueGreenEngine {
    /// Creates a `BlueGreenEngine` and binds either the `L4Switchboard` (`ProxyHandover`)
    /// or `FdListenerHolder` (`FdHandover`).
    pub async fn new(
        spec: ServiceSpec,
        bg_spec: BlueGreenSpec,
        ctx: DriverContext,
        driver: Arc<dyn ServiceDriver>,
    ) -> Result<Self> {
        let transport = match bg_spec.mode {
            BlueGreenMode::ProxyHandover => {
                let sw = L4Switchboard::bind(&bg_spec.public_listen).await?;
                HandoverTransport::Proxy(sw)
            }
            BlueGreenMode::FdHandover { fallback_to_proxy } => {
                #[cfg(unix)]
                {
                    let _ = fallback_to_proxy;
                    let holder = FdListenerHolder::bind(&bg_spec.public_listen)?;
                    HandoverTransport::Fd(Some(holder))
                }
                #[cfg(not(unix))]
                {
                    if fallback_to_proxy {
                        let sw = L4Switchboard::bind(&bg_spec.public_listen).await?;
                        HandoverTransport::Proxy(sw)
                    } else {
                        return Err(anyhow!(
                            "FdHandover is unsupported on this platform and fallback_to_proxy is false"
                        ));
                    }
                }
            }
        };

        Ok(Self {
            spec,
            bg_spec,
            ctx,
            driver,
            transport,
            active_slot: None,
            blue: None,
            green: None,
            fd_handover_degraded: false,
            last_phase: BlueGreenPhase::Preparing,
        })
    }

    /// Creates a `BlueGreenEngine` in cold-crash recovery mode (ID-5) where an adopted `FdHandover`
    /// service is already holding the public port so Supervisor cannot bind the FD yet.
    #[cfg(unix)]
    pub fn recover_after_cold_crash(
        spec: ServiceSpec,
        bg_spec: BlueGreenSpec,
        ctx: DriverContext,
        driver: Arc<dyn ServiceDriver>,
    ) -> Result<Self> {
        let mut eng = Self {
            spec,
            bg_spec,
            ctx,
            driver,
            transport: HandoverTransport::Fd(None),
            active_slot: None,
            blue: None,
            green: None,
            fd_handover_degraded: true,
            last_phase: BlueGreenPhase::Completed,
        };
        eng.scan_and_adopt_slots()?;
        Ok(eng)
    }

    pub fn public_addr(&self) -> Option<SocketAddr> {
        match &self.transport {
            HandoverTransport::Proxy(sw) => Some(sw.public_addr()),
            #[cfg(unix)]
            HandoverTransport::Fd(holder) => holder.as_ref().map(|h| h.local_addr()),
        }
    }

    pub fn active_slot(&self) -> Option<Slot> {
        self.active_slot
    }

    pub fn active_process(&self) -> Option<&LiveProcess> {
        match self.active_slot {
            Some(Slot::Blue) => self.blue.as_ref(),
            Some(Slot::Green) => self.green.as_ref(),
            None => None,
        }
    }

    pub fn fd_handover_degraded(&self) -> bool {
        self.fd_handover_degraded
    }

    pub fn last_phase(&self) -> BlueGreenPhase {
        self.last_phase
    }

    fn slot_process_mut(&mut self, slot: Slot) -> &mut Option<LiveProcess> {
        match slot {
            Slot::Blue => &mut self.blue,
            Slot::Green => &mut self.green,
        }
    }

    fn active_slot_file(&self) -> PathBuf {
        self.ctx
            .runtime_dir
            .join(format!("{}.active_slot", self.spec.id.as_str()))
    }

    fn persist_active_slot(&self, slot: Slot) -> Result<()> {
        atomic_write_bytes(&self.active_slot_file(), slot.as_str().as_bytes())
    }

    fn read_persisted_active_slot(&self) -> Option<Slot> {
        std::fs::read_to_string(self.active_slot_file())
            .ok()
            .and_then(|s| Slot::parse(&s))
    }

    /// Computes the backend bind address passed via `SUPERVISOR_BIND_ADDR` for `slot` (ID-6).
    fn bind_addr_for_slot(&self, slot: Slot) -> Option<String> {
        match &self.transport {
            HandoverTransport::Proxy(_) => {
                #[cfg(unix)]
                if !self.bg_spec.use_tcp_slots {
                    let sock = self.ctx.runtime_dir.join(format!(
                        "{}.{}.sock",
                        self.spec.id.as_str(),
                        slot.as_str()
                    ));
                    return Some(sock.to_string_lossy().into_owned());
                }
                Some("127.0.0.1:0".to_string())
            }
            #[cfg(unix)]
            HandoverTransport::Fd(_) => self.public_addr().map(|a| a.to_string()),
        }
    }

    /// Scans both `<service>.blue.json` and `<service>.green.json` plus `<service>.active_slot`
    /// during crash recovery (§5.3.3).
    pub fn scan_and_adopt_slots(&mut self) -> Result<()> {
        let preferred = self.read_persisted_active_slot();
        for slot in [Slot::Blue, Slot::Green] {
            let stem = format!("{}.{}", self.spec.id.as_str(), slot.as_str());
            if is_service_lock_held(&self.ctx.runtime_dir, &stem) {
                if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&self.ctx.runtime_dir, &stem)
                {
                    if rec.managed && verify_record_matches_os(&rec) {
                        let live = LiveProcess {
                            pid: rec.pid,
                            generation: rec.generation.clone(),
                            version: rec.version.clone(),
                            record: rec,
                            child: None,
                            control_token: None,
                            slot: Some(slot.as_str().to_string()),
                        };
                        *self.slot_process_mut(slot) = Some(live);
                    }
                }
            }
        }
        self.active_slot = match preferred {
            Some(Slot::Blue) if self.blue.is_some() => Some(Slot::Blue),
            Some(Slot::Green) if self.green.is_some() => Some(Slot::Green),
            _ if self.blue.is_some() => Some(Slot::Blue),
            _ if self.green.is_some() => Some(Slot::Green),
            _ => None,
        };
        if let Some(active) = self.active_slot {
            if let HandoverTransport::Proxy(ref sw) = self.transport {
                if let Some(live) = self.active_process() {
                    if let Some(ep) = resolve_slot_endpoint(live) {
                        sw.switch_target(active.as_str(), ep);
                    }
                }
            }
        }
        Ok(())
    }

    /// Starts the initial `Blue` slot and begins serving traffic.
    pub async fn start_initial(
        &mut self,
        version: &str,
        track_bin: Option<PathBuf>,
    ) -> Result<&LiveProcess> {
        let slot = Slot::Blue;
        let live = self.spawn_slot(slot, version, track_bin).await?;
        if let HandoverTransport::Proxy(ref sw) = self.transport {
            let ep = resolve_slot_endpoint(&live).ok_or_else(|| {
                anyhow!(
                    "Blue slot for `{}` did not report listen_addr/endpoint",
                    self.spec.id
                )
            })?;
            sw.switch_target(slot.as_str(), ep);
        }
        self.blue = Some(live);
        self.active_slot = Some(slot);
        self.persist_active_slot(slot)?;
        self.last_phase = BlueGreenPhase::Completed;
        Ok(self.blue.as_ref().unwrap())
    }

    /// Executes the full Blue-Green upgrade state machine (§5.3.3):
    /// `Preparing -> StartingGreen -> VerifyingGreen -> SwitchingTraffic -> ObservingGreen -> DrainingBlue -> Committing -> Completed`
    /// with warm-Blue millisecond rollback on Green failure.
    pub async fn upgrade(
        &mut self,
        new_version: &str,
        new_track_bin: Option<PathBuf>,
    ) -> Result<BlueGreenUpgradeOutcome> {
        self.last_phase = BlueGreenPhase::Preparing;

        // Cold-crash FdHandover degradation path (ID-5):
        // If FD was lost across Supervisor crash, safely degrade ONCE to StopThenStart,
        // re-bind FdListenerHolder, and restore normal FdHandover!
        #[cfg(unix)]
        if self.fd_handover_degraded {
            if let Some(active) = self.active_slot {
                if let Some(mut old_live) = self.slot_process_mut(active).take() {
                    let _ = self
                        .driver
                        .drain(
                            &self.ctx,
                            &self.spec,
                            &old_live,
                            Duration::from_millis(self.bg_spec.drain_timeout_ms),
                        )
                        .await;
                    let _ = self
                        .driver
                        .stop(
                            &self.ctx,
                            &self.spec,
                            &mut old_live,
                            Duration::from_millis(self.spec.health.graceful_stop_timeout_ms),
                        )
                        .await;
                }
            }
            let holder = FdListenerHolder::bind(&self.bg_spec.public_listen)?;
            self.transport = HandoverTransport::Fd(Some(holder));
            self.fd_handover_degraded = false;

            let target_slot = self.active_slot.map(Slot::other).unwrap_or(Slot::Blue);
            let live = self
                .spawn_slot(target_slot, new_version, new_track_bin)
                .await?;
            let pid = live.pid;
            *self.slot_process_mut(target_slot) = Some(live);
            self.active_slot = Some(target_slot);
            self.persist_active_slot(target_slot)?;
            self.last_phase = BlueGreenPhase::Completed;
            return Ok(BlueGreenUpgradeOutcome::Completed {
                active_slot: target_slot,
                version: new_version.to_string(),
                pid,
                degraded_stop_then_start: true,
            });
        }

        let old_slot = match self.active_slot {
            Some(s) => s,
            None => {
                let live = self.start_initial(new_version, new_track_bin).await?;
                return Ok(BlueGreenUpgradeOutcome::Completed {
                    active_slot: Slot::Blue,
                    version: new_version.to_string(),
                    pid: live.pid,
                    degraded_stop_then_start: false,
                });
            }
        };
        let new_slot = old_slot.other();
        let old_version = self
            .active_process()
            .map(|p| p.version.clone())
            .unwrap_or_default();
        let old_endpoint = self.active_process().and_then(resolve_slot_endpoint);

        // 1. StartingGreen & VerifyingGreen (Blue stays completely untouched!)
        self.last_phase = BlueGreenPhase::StartingGreen;
        let mut green_live = match self.spawn_slot(new_slot, new_version, new_track_bin).await {
            Ok(live) => live,
            Err(e) => {
                self.last_phase = BlueGreenPhase::RolledBack;
                return Ok(BlueGreenUpgradeOutcome::RolledBack {
                    active_slot: old_slot,
                    version: old_version,
                    reason: format!("green slot failed startup: {e}"),
                    rollback_duration_ms: 0,
                });
            }
        };

        self.last_phase = BlueGreenPhase::VerifyingGreen;
        if let ProbeOutcome::Unhealthy { reason } =
            self.driver.probe(&self.ctx, &self.spec, &green_live).await
        {
            let _ = self
                .driver
                .stop(
                    &self.ctx,
                    &self.spec,
                    &mut green_live,
                    Duration::from_secs(5),
                )
                .await;
            self.last_phase = BlueGreenPhase::RolledBack;
            return Ok(BlueGreenUpgradeOutcome::RolledBack {
                active_slot: old_slot,
                version: old_version,
                reason: format!("green verification probe failed: {reason}"),
                rollback_duration_ms: 0,
            });
        }

        // 2. SwitchingTraffic (atomic <1ms switch on Switchboard; for FdHandover, Green is already accepting on shared fd 3!)
        self.last_phase = BlueGreenPhase::SwitchingTraffic;
        if let HandoverTransport::Proxy(ref sw) = self.transport {
            let Some(green_ep) = resolve_slot_endpoint(&green_live) else {
                let _ = self
                    .driver
                    .stop(
                        &self.ctx,
                        &self.spec,
                        &mut green_live,
                        Duration::from_secs(5),
                    )
                    .await;
                self.last_phase = BlueGreenPhase::RolledBack;
                return Ok(BlueGreenUpgradeOutcome::RolledBack {
                    active_slot: old_slot,
                    version: old_version,
                    reason: "green slot reported no listen_addr/endpoint".into(),
                    rollback_duration_ms: 0,
                });
            };
            sw.switch_target(new_slot.as_str(), green_ep);
        }

        // 3. ObservingGreen while keeping Blue WARM (`keep_blue_warm = true`) for <10ms rollback!
        self.last_phase = BlueGreenPhase::ObservingGreen;
        let obs_dur = Duration::from_millis(self.bg_spec.observation_ms);
        let obs_deadline = Instant::now() + obs_dur;
        let mut obs_failure: Option<String> = None;

        while Instant::now() < obs_deadline {
            if let Some(code) = green_live.try_poll_exit() {
                obs_failure = Some(format!(
                    "green slot exited during observation (code={code:?})"
                ));
                break;
            }
            match self.driver.probe(&self.ctx, &self.spec, &green_live).await {
                ProbeOutcome::Healthy { ready: true, .. } => {}
                ProbeOutcome::Healthy { ready: false, .. } => {
                    obs_failure = Some("green slot reported ready=false during observation".into());
                    break;
                }
                ProbeOutcome::Unhealthy { reason } => {
                    obs_failure =
                        Some(format!("green slot unhealthy during observation: {reason}"));
                    break;
                }
            }
            let remaining = obs_deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(remaining.min(Duration::from_millis(50))).await;
        }

        if let Some(reason) = obs_failure {
            // MILLISECOND ROLLBACK TO WARM BLUE!
            let rb_start = Instant::now();
            if let HandoverTransport::Proxy(ref sw) = self.transport {
                if let Some(ep) = old_endpoint {
                    sw.switch_target(old_slot.as_str(), ep);
                }
            }
            let rb_ms = rb_start.elapsed().as_millis() as u64;
            let _ = self
                .driver
                .stop(
                    &self.ctx,
                    &self.spec,
                    &mut green_live,
                    Duration::from_secs(5),
                )
                .await;
            self.last_phase = BlueGreenPhase::RolledBack;
            return Ok(BlueGreenUpgradeOutcome::RolledBack {
                active_slot: old_slot,
                version: old_version,
                reason,
                rollback_duration_ms: rb_ms,
            });
        }

        // 4. DrainingBlue: drain old Blue slot gracefully and wait for all in-flight connections to finish!
        self.last_phase = BlueGreenPhase::DrainingBlue;
        let drain_dur = Duration::from_millis(self.bg_spec.drain_timeout_ms);
        if let Some(mut blue_live) = self.slot_process_mut(old_slot).take() {
            let _ = self
                .driver
                .drain(&self.ctx, &self.spec, &blue_live, drain_dur)
                .await;
            if let HandoverTransport::Proxy(ref sw) = self.transport {
                let _ = sw.wait_slot_drained(old_slot.as_str(), drain_dur).await;
            }
            let _ = self
                .driver
                .stop(
                    &self.ctx,
                    &self.spec,
                    &mut blue_live,
                    Duration::from_millis(self.spec.health.graceful_stop_timeout_ms),
                )
                .await;
        }

        // 5. Committing
        self.last_phase = BlueGreenPhase::Committing;
        let green_pid = green_live.pid;
        *self.slot_process_mut(new_slot) = Some(green_live);
        self.active_slot = Some(new_slot);
        self.persist_active_slot(new_slot)?;
        self.last_phase = BlueGreenPhase::Completed;

        Ok(BlueGreenUpgradeOutcome::Completed {
            active_slot: new_slot,
            version: new_version.to_string(),
            pid: green_pid,
            degraded_stop_then_start: false,
        })
    }

    /// Gracefully stops both slots and shuts down the Switchboard.
    pub async fn shutdown(mut self) {
        for slot in [Slot::Blue, Slot::Green] {
            if let Some(mut live) = self.slot_process_mut(slot).take() {
                let _ = self
                    .driver
                    .stop(&self.ctx, &self.spec, &mut live, Duration::from_secs(5))
                    .await;
            }
        }
        if let HandoverTransport::Proxy(sw) = self.transport {
            sw.shutdown().await;
        }
    }

    async fn spawn_slot(
        &self,
        slot: Slot,
        version: &str,
        track_bin: Option<PathBuf>,
    ) -> Result<LiveProcess> {
        let gen = format!(
            "{}-{}-{}",
            self.spec.id.as_str(),
            slot.as_str(),
            ulid::Ulid::new()
        );
        let bind_addr = self.bind_addr_for_slot(slot);
        #[cfg(unix)]
        let listen_fds = match &self.transport {
            HandoverTransport::Fd(Some(holder)) => vec![holder.raw_fd()],
            _ => Vec::new(),
        };

        let launch = SpawnPlan {
            generation: gen,
            version: version.to_string(),
            track_bin,
            slot: Some(slot.as_str().to_string()),
            bind_addr,
            extra_env: BTreeMap::new(),
            #[cfg(unix)]
            listen_fds,
        };
        self.driver.spawn(&self.ctx, &self.spec, launch).await
    }
}

fn resolve_slot_endpoint(live: &LiveProcess) -> Option<BackendEndpoint> {
    if let Some(ref addr) = live.record.listen_addr {
        if !addr.is_empty() {
            return Some(BackendEndpoint::parse(addr));
        }
    }
    if let Some(ref ep) = live.record.endpoint {
        if !ep.is_empty() {
            return Some(BackendEndpoint::parse(ep));
        }
    }
    None
}

/// Helper to read `<service>.active_slot` from `runtime_dir` (used during crash recovery).
pub fn read_active_slot(runtime_dir: &Path, service_id: &str) -> Option<Slot> {
    std::fs::read_to_string(runtime_dir.join(format!("{service_id}.active_slot")))
        .ok()
        .and_then(|s| Slot::parse(&s))
}
