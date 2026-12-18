//! Built-in `ProcessDriver`: OS lock + `<service>.json` identity adoption, detached spawn,
//! optional `SIGHUP` reload, and verified OS signal termination.

use super::{
    build_service_command, record_stem, AdoptionOutcome, DrainAck, DriverContext, ProbeOutcome,
    ReloadAck, ReloadRequest, ServiceDriver, SpawnPlan,
};
use crate::process::{
    is_service_lock_held, send_sighup_verified_pid, stop_verified_process_os,
    verify_record_matches_os, LiveProcess, ServiceRuntimeRecord,
};
use crate::service::{ReloadStrategy, ServiceSpec};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessDriver;

#[async_trait]
impl ServiceDriver for ProcessDriver {
    async fn adopt(&self, ctx: &DriverContext, spec: &ServiceSpec) -> AdoptionOutcome {
        let stem = spec.id.as_str();
        let lock_held = is_service_lock_held(&ctx.runtime_dir, stem);
        if !lock_held {
            let rec_path = ServiceRuntimeRecord::record_path(&ctx.runtime_dir, stem);
            if rec_path.exists() {
                if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&ctx.runtime_dir, stem) {
                    if verify_record_matches_os(&rec) {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "{stem} pid {} still matches OS identity without holding lock",
                                rec.pid
                            ),
                        };
                    }
                }
                let _ = std::fs::remove_file(&rec_path);
            }
            return AdoptionOutcome::Absent;
        }

        let deadline = Instant::now() + ctx.startup_grace;
        loop {
            match ServiceRuntimeRecord::read_from(&ctx.runtime_dir, stem) {
                Ok(Some(rec)) => {
                    if !rec.managed {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "existing {stem} (pid {}) is running unmanaged",
                                rec.pid
                            ),
                        };
                    }
                    if !verify_record_matches_os(&rec) {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "runtime record for {stem} (pid {}) failed OS identity verification",
                                rec.pid
                            ),
                        };
                    }
                    return AdoptionOutcome::Adopted {
                        record: Box::new(rec),
                        ready: true,
                        degraded: false,
                        details: None,
                    };
                }
                Ok(None) | Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                }
                Ok(None) => {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!("{stem}.lock is held but {stem}.json is missing"),
                    };
                }
                Err(e) => {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!("{stem}.lock is held but {stem}.json is invalid: {e}"),
                    };
                }
            }
        }
    }

    async fn spawn(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        launch: SpawnPlan,
    ) -> Result<LiveProcess> {
        let stem = record_stem(spec.id.as_str(), launch.slot.as_deref());
        let mut cmd = build_service_command(ctx, spec, &launch, None)?;
        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed spawning process service `{stem}`"))?;
        let pid = child.id().unwrap_or(0);

        // Give the child a brief window to either write its own runtime record or prove it didn't crash immediately.
        let startup_wait = Duration::from_millis(spec.health.startup_timeout_ms.min(2_000));
        let deadline = Instant::now() + startup_wait;
        let mut discovered_record: Option<ServiceRuntimeRecord> = None;

        while Instant::now() < deadline {
            if let Ok(Some(exit)) = child.try_wait() {
                return Err(anyhow!(
                    "service `{stem}` exited immediately during startup ({exit})"
                ));
            }
            if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&ctx.runtime_dir, &stem) {
                if rec.pid == pid && (rec.generation == launch.generation || rec.service == stem) {
                    discovered_record = Some(rec);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }

        // If the process does not self-publish `<service>.json`, synthesize a verified OS record.
        let record = match discovered_record {
            Some(r) => r,
            None => {
                let os_info = crate::process::inspect_os_process(pid);
                ServiceRuntimeRecord {
                    service: spec.id.as_str().to_string(),
                    pid,
                    started_at_ms: crate::process::now_unix_ms(),
                    os_start_ticks: os_info.as_ref().and_then(|i| i.start_ticks),
                    generation: launch.generation.clone(),
                    version: launch.version.clone(),
                    managed: true,
                    supervisor_pid: Some(ctx.supervisor_pid),
                    supervisor_generation: Some(ctx.supervisor_generation.clone()),
                    executable: os_info
                        .as_ref()
                        .and_then(|i| i.executable.as_ref())
                        .map(|p| p.to_string_lossy().into_owned()),
                    endpoint: None,
                    uid: os_info.and_then(|i| i.uid),
                    listen_addr: launch.bind_addr.clone(),
                    slot: launch.slot.clone(),
                }
            }
        };

        Ok(LiveProcess {
            pid,
            generation: launch.generation,
            version: launch.version,
            record,
            child: Some(child),
            control_token: None,
            slot: launch.slot,
        })
    }

    async fn probe(
        &self,
        _ctx: &DriverContext,
        _spec: &ServiceSpec,
        live: &LiveProcess,
    ) -> ProbeOutcome {
        if verify_record_matches_os(&live.record) {
            ProbeOutcome::Healthy {
                ready: true,
                degraded: false,
                details: None,
            }
        } else {
            ProbeOutcome::Unhealthy {
                reason: format!("pid {} failed OS identity liveness check", live.pid),
            }
        }
    }

    async fn reload(
        &self,
        _ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
        _req: ReloadRequest,
    ) -> Result<ReloadAck> {
        match spec.reload {
            ReloadStrategy::SignalSighup => {
                send_sighup_verified_pid(&live.record)?;
                Ok(ReloadAck {
                    reloaded: true,
                    reloaded_keys: Vec::new(),
                    restart_required: false,
                    message: Some("SIGHUP delivered".to_string()),
                })
            }
            ReloadStrategy::None => Ok(ReloadAck {
                reloaded: false,
                reloaded_keys: Vec::new(),
                restart_required: false,
                message: Some("reload strategy is none".to_string()),
            }),
            _ => Ok(ReloadAck {
                reloaded: false,
                reloaded_keys: Vec::new(),
                restart_required: true,
                message: Some("restart required for ProcessDriver".to_string()),
            }),
        }
    }

    async fn drain(
        &self,
        _ctx: &DriverContext,
        _spec: &ServiceSpec,
        _live: &LiveProcess,
        _deadline: Duration,
    ) -> Result<DrainAck> {
        Ok(DrainAck {
            draining: true,
            drained: true,
            active_requests: 0,
            blocking_reasons: Vec::new(),
        })
    }

    async fn resume(
        &self,
        _ctx: &DriverContext,
        _spec: &ServiceSpec,
        _live: &LiveProcess,
    ) -> Result<()> {
        Ok(())
    }

    async fn stop(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &mut LiveProcess,
        deadline: Duration,
    ) -> Result<()> {
        let stem = record_stem(spec.id.as_str(), live.slot.as_deref());
        stop_verified_process_os(&ctx.runtime_dir, &stem, live, deadline, true).await
    }
}
