//! Built-in `LocalRpcDriver`: communicates with local UDS/Named Pipe NDJSON JSON-RPC 2.0 services
//! supporting `system.{ping,status,reload,drain,resume,shutdown}` with OS peer identity checks.

use super::{
    build_service_command, record_stem, AdoptionOutcome, DrainAck, DriverContext, ProbeOutcome,
    ReloadAck, ReloadRequest, ServiceDriver, SpawnPlan,
};
use crate::ipc::rpc::call_local_rpc;
use crate::ipc::LocalStream;
use crate::process::{
    is_service_lock_held, stop_verified_process_os, verify_record_matches_os,
    wait_for_exit_and_lock, LiveProcess, ServiceRuntimeRecord,
};
use crate::service::ServiceSpec;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default)]
pub struct LocalRpcDriver;

impl LocalRpcDriver {
    fn endpoint_name(spec: &ServiceSpec) -> String {
        spec.local_rpc
            .as_ref()
            .and_then(|c| c.endpoint_name.clone())
            .unwrap_or_else(|| format!("{}.sock", spec.id.as_str()))
    }
}

#[async_trait]
impl ServiceDriver for LocalRpcDriver {
    async fn adopt(&self, ctx: &DriverContext, spec: &ServiceSpec) -> AdoptionOutcome {
        let stem = spec.id.as_str();
        let endpoint = Self::endpoint_name(spec);
        let lock_held = is_service_lock_held(&ctx.runtime_dir, stem);

        if !lock_held {
            if LocalStream::connect_in_dir(&ctx.runtime_dir, &endpoint)
                .await
                .is_ok()
            {
                return AdoptionOutcome::OwnershipConflict {
                    reason: format!(
                        "{stem} endpoint `{endpoint}` is active even though {stem}.lock is not held"
                    ),
                };
            }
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
                    match call_local_rpc::<_, Value>(
                        &ctx.runtime_dir,
                        &endpoint,
                        "system.status",
                        &json!({}),
                        Duration::from_secs(3),
                    )
                    .await
                    {
                        Ok(st) => {
                            let expected_role = spec
                                .local_rpc
                                .as_ref()
                                .and_then(|c| c.expected_role.as_deref())
                                .unwrap_or(stem);
                            let role = st.get("role").and_then(Value::as_str).unwrap_or("");
                            let role_ok = role.is_empty()
                                || role == expected_role
                                || (expected_role == "cloud" && role == "standalone");
                            let gen_ok = st
                                .get("generation")
                                .and_then(Value::as_str)
                                .map(|g| g == rec.generation)
                                .unwrap_or(true);
                            let ver_ok = st
                                .get("version")
                                .and_then(Value::as_str)
                                .map(|v| v == rec.version)
                                .unwrap_or(true);
                            if role_ok && gen_ok && ver_ok {
                                let ready =
                                    st.get("ready").and_then(Value::as_bool).unwrap_or(true);
                                let degraded =
                                    st.get("degraded").and_then(Value::as_bool).unwrap_or(false);
                                return AdoptionOutcome::Adopted {
                                    record: Box::new(rec),
                                    ready,
                                    degraded,
                                    details: Some(st),
                                };
                            }
                            return AdoptionOutcome::OwnershipConflict {
                                reason: format!(
                                    "{stem} status mismatch (role={role}, status={st})"
                                ),
                            };
                        }
                        Err(_) if Instant::now() < deadline => {
                            tokio::time::sleep(Duration::from_millis(80)).await;
                            continue;
                        }
                        Err(e) => {
                            return AdoptionOutcome::OwnershipConflict {
                                reason: format!(
                                    "{stem} holds lock (pid {}) but local system.status failed: {e}",
                                    rec.pid
                                ),
                            };
                        }
                    }
                }
                Ok(None) | Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(80)).await;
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
        let endpoint = Self::endpoint_name(spec);
        let mut cmd = build_service_command(ctx, spec, &launch, None)?;
        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed spawning local_rpc service `{stem}`"))?;
        let pid = child.id().unwrap_or(0);

        let deadline = Instant::now() + Duration::from_millis(spec.health.startup_timeout_ms);
        while Instant::now() < deadline {
            if let Ok(Some(exit)) = child.try_wait() {
                return Err(anyhow!("{stem} exited during startup with status {exit}"));
            }
            if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&ctx.runtime_dir, &stem) {
                if rec.generation == launch.generation && rec.pid == pid {
                    if let Ok(st) = call_local_rpc::<_, Value>(
                        &ctx.runtime_dir,
                        &endpoint,
                        "system.status",
                        &json!({}),
                        Duration::from_secs(2),
                    )
                    .await
                    {
                        let gen_ok = st
                            .get("generation")
                            .and_then(Value::as_str)
                            .map(|g| g == launch.generation)
                            .unwrap_or(true);
                        let ready = st.get("ready").and_then(Value::as_bool).unwrap_or(true);
                        if gen_ok && ready {
                            return Ok(LiveProcess {
                                pid,
                                generation: launch.generation,
                                version: launch.version,
                                record: rec,
                                child: Some(child),
                                control_token: None,
                                slot: launch.slot,
                            });
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }

        let _ = child.kill().await;
        let _ = child.wait().await;
        Err(anyhow!(
            "{stem} failed to become ready within {}ms",
            spec.health.startup_timeout_ms
        ))
    }

    async fn probe(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        _live: &LiveProcess,
    ) -> ProbeOutcome {
        let endpoint = Self::endpoint_name(spec);
        let timeout = Duration::from_millis(spec.health.probe_timeout_ms);
        match call_local_rpc::<_, Value>(
            &ctx.runtime_dir,
            &endpoint,
            "system.ping",
            &json!({}),
            timeout,
        )
        .await
        {
            Ok(v) => ProbeOutcome::Healthy {
                ready: true,
                degraded: false,
                details: Some(v),
            },
            Err(e) => ProbeOutcome::Unhealthy {
                reason: e.to_string(),
            },
        }
    }

    async fn reload(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        _live: &LiveProcess,
        req: ReloadRequest,
    ) -> Result<ReloadAck> {
        let endpoint = Self::endpoint_name(spec);
        let val: Value = call_local_rpc(
            &ctx.runtime_dir,
            &endpoint,
            "system.reload",
            &json!({
                "supervisor_generation": req.supervisor_generation,
                "config_digest": req.config_digest,
            }),
            Duration::from_secs(5),
        )
        .await?;
        let reloaded_keys = val
            .get("reloaded_keys")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default();
        Ok(ReloadAck {
            reloaded: true,
            reloaded_keys,
            restart_required: false,
            message: None,
        })
    }

    async fn drain(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        _live: &LiveProcess,
        deadline: Duration,
    ) -> Result<DrainAck> {
        let endpoint = Self::endpoint_name(spec);
        let val: Value = call_local_rpc(
            &ctx.runtime_dir,
            &endpoint,
            "system.drain",
            &json!({
                "supervisor_generation": ctx.supervisor_generation,
                "timeout_ms": deadline.as_millis() as u64,
            }),
            deadline.min(Duration::from_secs(5)),
        )
        .await?;
        Ok(DrainAck {
            draining: val.get("draining").and_then(Value::as_bool).unwrap_or(true),
            drained: val.get("drained").and_then(Value::as_bool).unwrap_or(true),
            active_requests: val
                .get("active_requests")
                .and_then(Value::as_u64)
                .unwrap_or(0) as u32,
            blocking_reasons: val
                .get("blocking_reasons")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default(),
        })
    }

    async fn resume(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        _live: &LiveProcess,
    ) -> Result<()> {
        let endpoint = Self::endpoint_name(spec);
        let _: Value = call_local_rpc(
            &ctx.runtime_dir,
            &endpoint,
            "system.resume",
            &json!({
                "supervisor_generation": ctx.supervisor_generation,
            }),
            Duration::from_secs(5),
        )
        .await?;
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
        let endpoint = Self::endpoint_name(spec);
        if verify_record_matches_os(&live.record) {
            let _ = call_local_rpc::<_, Value>(
                &ctx.runtime_dir,
                &endpoint,
                "system.shutdown",
                &json!({
                    "supervisor_generation": ctx.supervisor_generation,
                    "reason": "supervisor_stop",
                }),
                Duration::from_secs(3),
            )
            .await;
            if wait_for_exit_and_lock(&ctx.runtime_dir, &stem, live, deadline).await {
                return Ok(());
            }
        }
        stop_verified_process_os(&ctx.runtime_dir, &stem, live, Duration::from_secs(3), true).await
    }
}
