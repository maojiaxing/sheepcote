//! Service process spawning, lock/record adoption, local OpenRPC control calls,
//! graceful shutdown, verified fallback termination, and cross-deployment conflict checks (§1.2, §3.2, §3.3).

use crate::runtime_record::{
    is_service_lock_held, process_is_alive, verify_record_matches_os, ServiceRuntimeRecord,
};
use crate::supervisor::health::GRACEFUL_STOP_TIMEOUT_MS;
use crate::supervisor::{InstallMode, ManagedService, StandardPaths};
use anyhow::{anyhow, Context, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use sheepcote_proto::methods::{
    DrainParams, DrainResult, PingResult, ResumeParams, ResumeResult, ShutdownParams,
    ShutdownResult, StatusResult,
};
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Child;

/// Result of inspecting an existing service's lock, runtime record, OS identity, and RPC status (§3.2).
#[derive(Debug, Clone)]
pub enum AdoptionOutcome {
    /// Lock is free and no active process/endpoint exists (stale record cleaned if present).
    Absent,
    /// Verified live managed service ready to be adopted without restart.
    Adopted {
        record: Box<ServiceRuntimeRecord>,
        status: Option<Box<StatusResult>>,
    },
    /// Lock is held or endpoint active, but ownership/identity cannot be verified (e.g. unmanaged
    /// direct process, PID mismatch, missing/corrupt record). Never steal lock or kill blindly!
    OwnershipConflict { reason: String },
}

/// Handle to a running supervised process (either directly spawned child or adopted non-child).
pub struct LiveProcess {
    pub pid: u32,
    pub generation: String,
    pub version: String,
    pub record: ServiceRuntimeRecord,
    pub child: Option<Child>,
}

impl LiveProcess {
    /// Checks if the process has exited (reaping if direct child, checking OS liveness if adopted).
    /// Returns `Some(exit_code_opt)` if exited, `None` if still alive.
    pub fn try_poll_exit(&mut self) -> Option<Option<i32>> {
        if let Some(ref mut child) = self.child {
            match child.try_wait() {
                Ok(Some(status)) => return Some(status.code()),
                Ok(None) => return None,
                Err(_) => {}
            }
        }
        if !verify_record_matches_os(&self.record) {
            return Some(None);
        }
        None
    }
}

/// Checks whether the opposite deployment mode (`System` vs `User`) already has an active
/// Supervisor lock or management endpoint (§1.2).
pub fn check_cross_deployment_conflict(current_mode: InstallMode) -> Result<()> {
    let opposite = current_mode.opposite();
    let Ok(other_paths) = StandardPaths::for_mode(opposite) else {
        return Ok(());
    };
    if is_service_lock_held(&other_paths.runtime_dir, "supervisor") {
        return Err(anyhow!(
            "ownership_conflict: {} deployment Supervisor lock is already active at {}",
            opposite.as_str(),
            other_paths.runtime_dir.join("supervisor.lock").display()
        ));
    }
    #[cfg(unix)]
    {
        let sock = other_paths
            .runtime_dir
            .join(LocalEndpointKind::Supervisor.unix_filename());
        if sock.exists() && std::os::unix::net::UnixStream::connect(&sock).is_ok() {
            return Err(anyhow!(
                "ownership_conflict: {} deployment Supervisor endpoint is already active at {}",
                opposite.as_str(),
                sock.display()
            ));
        }
    }
    Ok(())
}

/// Inspects an existing service (`cloud`, `worker`, or `holder`) per §3.2 adoption table.
///
/// - For `cloud` / `worker`: verifies lock + record + OS identity + local `system.status` (role/version/generation).
/// - For `holder`: verifies lock + record + OS identity ONLY — NEVER sends PTY `Hello` (§3.2).
pub async fn probe_and_adopt_service(
    runtime_dir: &Path,
    service: &str,
    startup_grace: Duration,
) -> AdoptionOutcome {
    let lock_held = is_service_lock_held(runtime_dir, service);
    let endpoint_kind = endpoint_for_service(service);

    if !lock_held {
        // Confirm endpoint is not actively accepting connections either
        if let Some(kind) = endpoint_kind {
            if LocalStream::connect_in_dir(runtime_dir, kind).await.is_ok() {
                return AdoptionOutcome::OwnershipConflict {
                    reason: format!(
                        "{service} endpoint is active even though {service}.lock is not held"
                    ),
                };
            }
        }
        // Clean stale runtime record if lock is free and endpoint confirmed absent
        let rec_path = ServiceRuntimeRecord::record_path(runtime_dir, service);
        if rec_path.exists() {
            if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(runtime_dir, service) {
                if verify_record_matches_os(&rec) {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!(
                            "{service} pid {} still matches OS identity without holding lock",
                            rec.pid
                        ),
                    };
                }
            }
            let _ = std::fs::remove_file(&rec_path);
        }
        return AdoptionOutcome::Absent;
    }

    // Lock is held: allow brief readiness grace while a freshly-launched service finishes writing its record/socket.
    let deadline = Instant::now() + startup_grace;
    loop {
        match ServiceRuntimeRecord::read_from(runtime_dir, service) {
            Ok(Some(rec)) => {
                if rec.service != service {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!(
                            "runtime record service `{}` does not match `{service}`",
                            rec.service
                        ),
                    };
                }
                if !rec.managed {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!(
                            "existing {service} (pid {}) is running unmanaged (direct launch)",
                            rec.pid
                        ),
                    };
                }
                if !verify_record_matches_os(&rec) {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!(
                            "runtime record for {service} (pid {}) failed OS identity verification",
                            rec.pid
                        ),
                    };
                }

                // Holder adoption MUST NOT perform a PTY Hello handshake (§3.2)
                if service == "holder" {
                    return AdoptionOutcome::Adopted {
                        record: Box::new(rec),
                        status: None,
                    };
                }

                // Cloud & Worker: additionally verify local `system.status` role, version, and generation
                if let Some(kind) = endpoint_kind {
                    match call_service_status(runtime_dir, kind, Duration::from_secs(3)).await {
                        Ok(st) => {
                            let role_ok = st.role == service
                                || (service == "cloud" && st.role == "standalone");
                            let gen_ok = st.generation.as_deref() == Some(rec.generation.as_str());
                            let ver_ok = st.version.as_deref() == Some(rec.version.as_str());
                            if role_ok && gen_ok && ver_ok {
                                return AdoptionOutcome::Adopted {
                                    record: Box::new(rec),
                                    status: Some(Box::new(st)),
                                };
                            }
                            return AdoptionOutcome::OwnershipConflict {
                                reason: format!(
                                    "{service} status mismatch (role={}, gen={:?}, ver={:?} vs record gen={}, ver={})",
                                    st.role, st.generation, st.version, rec.generation, rec.version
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
                                    "{service} holds lock (pid {}) but local system.status failed: {e}",
                                    rec.pid
                                ),
                            };
                        }
                    }
                }
                return AdoptionOutcome::Adopted {
                    record: Box::new(rec),
                    status: None,
                };
            }
            Ok(None) | Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Ok(None) => {
                return AdoptionOutcome::OwnershipConflict {
                    reason: format!("{service}.lock is held but {service}.json is missing"),
                };
            }
            Err(e) => {
                return AdoptionOutcome::OwnershipConflict {
                    reason: format!("{service}.lock is held but {service}.json is invalid: {e}"),
                };
            }
        }
    }
}

pub fn endpoint_for_service(service: &str) -> Option<LocalEndpointKind> {
    match service {
        "cloud" => Some(LocalEndpointKind::CloudRpc),
        "worker" => Some(LocalEndpointKind::WorkerRpc),
        "holder" => Some(LocalEndpointKind::Holder),
        "supervisor" => Some(LocalEndpointKind::Supervisor),
        _ => None,
    }
}

/// Parameters for spawning a managed Cloud, Worker, or Holder process directly from
/// a verified absolute Runtime binary path (never via Launcher, §2.2).
#[derive(Debug, Clone)]
pub struct SpawnServiceSpec {
    pub runtime_bin: PathBuf,
    pub runtime_dir: PathBuf,
    pub config_path: Option<PathBuf>,
    pub state_dir: PathBuf,
    pub generation: String,
    pub version: String,
    pub supervisor_pid: u32,
    pub supervisor_generation: String,
    /// For Holder only: ring buffer capacity in bytes.
    pub holder_ring_bytes: Option<usize>,
    /// For Holder only: optional override for idle timeout seconds (tests).
    pub holder_idle_timeout_ms: Option<u64>,
    /// For Worker: whether local Cloud is enabled / expected in the same runtime_dir.
    pub connect_local_cloud: bool,
    /// Optional logs directory.
    pub logs_dir: Option<PathBuf>,
}

/// Spawns Cloud, Worker, or Holder in its own isolated process group / session so closing
/// Supervisor handles or stopping Supervisor does NOT kill peer services or Holder (§3.3).
pub fn spawn_managed_process(service: &str, spec: &SpawnServiceSpec) -> Result<Child> {
    let mut cmd = tokio::process::Command::new(&spec.runtime_bin);
    if let Some(ref cfg) = spec.config_path {
        cmd.arg("--config").arg(cfg);
    }

    match service {
        "cloud" => {
            cmd.arg("_run-cloud")
                .arg("--runtime-dir")
                .arg(&spec.runtime_dir)
                .arg("--state-dir")
                .arg(&spec.state_dir)
                .arg("--generation")
                .arg(&spec.generation)
                .arg("--version")
                .arg(&spec.version)
                .arg("--supervisor-pid")
                .arg(spec.supervisor_pid.to_string())
                .arg("--supervisor-generation")
                .arg(&spec.supervisor_generation);
        }
        "worker" => {
            cmd.arg("_run-worker")
                .arg("--runtime-dir")
                .arg(&spec.runtime_dir)
                .arg("--state-dir")
                .arg(&spec.state_dir)
                .arg("--generation")
                .arg(&spec.generation)
                .arg("--version")
                .arg(&spec.version)
                .arg("--supervisor-pid")
                .arg(spec.supervisor_pid.to_string())
                .arg("--supervisor-generation")
                .arg(&spec.supervisor_generation);
            if spec.connect_local_cloud {
                cmd.arg("--local-cloud");
            }
        }
        "holder" => {
            cmd.arg("_run-holder")
                .arg("--runtime-dir")
                .arg(&spec.runtime_dir)
                .arg("--generation")
                .arg(&spec.generation)
                .arg("--version")
                .arg(&spec.version)
                .arg("--supervisor-pid")
                .arg(spec.supervisor_pid.to_string())
                .arg("--supervisor-generation")
                .arg(&spec.supervisor_generation);
            if let Some(ring) = spec.holder_ring_bytes {
                cmd.arg("--ring-bytes").arg(ring.to_string());
            }
            if let Some(idle_ms) = spec.holder_idle_timeout_ms {
                cmd.arg("--idle-timeout-ms").arg(idle_ms.to_string());
            }
        }
        other => return Err(anyhow!("unsupported managed service `{other}`")),
    }

    cmd.stdin(Stdio::null());
    if let Some(ref logs_dir) = spec.logs_dir {
        let _ = std::fs::create_dir_all(logs_dir);
        let log_path = logs_dir.join(format!("{service}.log"));
        if let Ok(file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
        {
            if let Ok(file2) = file.try_clone() {
                cmd.stdout(Stdio::from(file));
                cmd.stderr(Stdio::from(file2));
            } else {
                cmd.stdout(Stdio::null());
                cmd.stderr(Stdio::null());
            }
        } else {
            cmd.stdout(Stdio::null());
            cmd.stderr(Stdio::null());
        }
    } else {
        cmd.stdout(Stdio::null());
        cmd.stderr(Stdio::null());
    }

    #[cfg(unix)]
    {
        // SAFETY: `setsid()` is async-signal-safe and detaches the child into its own session/pgroup
        // so Supervisor exit or signals never cascade to surviving services or Holder (§3.3).
        unsafe {
            cmd.pre_exec(|| {
                let _ = nix::libc::setsid();
                Ok(())
            });
        }
    }

    #[cfg(windows)]
    {
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS);
    }

    cmd.spawn().with_context(|| {
        format!(
            "failed spawning managed `{service}` from {}",
            spec.runtime_bin.display()
        )
    })
}

/// Sends a single Plain NDJSON JSON-RPC 2.0 request to a local Cloud or Worker OpenRPC endpoint.
pub async fn call_service_rpc<P: Serialize, R: DeserializeOwned>(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    method: &str,
    params: &P,
    timeout: Duration,
) -> Result<R> {
    let req = RpcRequest::new(RpcId::Number(1), method, serde_json::to_value(params)?);
    let mut line = serde_json::to_vec(&req)?;
    line.push(b'\n');

    let fut = async {
        let stream = LocalStream::connect_in_dir(runtime_dir, kind).await?;
        let (r, mut w) = tokio::io::split(stream);
        w.write_all(&line).await?;
        w.flush().await?;

        let mut reader = BufReader::new(r);
        let mut resp_line = String::new();
        reader.read_line(&mut resp_line).await?;
        if resp_line.is_empty() {
            return Err(anyhow!("EOF waiting for `{method}` response"));
        }
        let msg = RpcMessage::parse_slice(resp_line.trim().as_bytes())
            .map_err(|e| anyhow!("invalid JSON-RPC response for `{method}`: {e}"))?;
        match msg {
            RpcMessage::Response(resp) => {
                if let Some(err) = resp.error {
                    return Err(anyhow!(
                        "RPC `{method}` error ({}): {}",
                        err.code,
                        err.message
                    ));
                }
                let val = resp.result.unwrap_or(serde_json::Value::Null);
                serde_json::from_value(val)
                    .with_context(|| format!("failed decoding `{method}` result"))
            }
            _ => Err(anyhow!("unexpected non-response from `{method}`")),
        }
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| anyhow!("local RPC `{method}` timed out"))?
}

pub async fn call_service_ping(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    timeout: Duration,
) -> Result<PingResult> {
    call_service_rpc(
        runtime_dir,
        kind,
        "system.ping",
        &serde_json::json!({}),
        timeout,
    )
    .await
}

pub async fn call_service_status(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    timeout: Duration,
) -> Result<StatusResult> {
    call_service_rpc(
        runtime_dir,
        kind,
        "system.status",
        &serde_json::json!({}),
        timeout,
    )
    .await
}

pub async fn call_service_drain(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    params: &DrainParams,
    timeout: Duration,
) -> Result<DrainResult> {
    call_service_rpc(runtime_dir, kind, "system.drain", params, timeout).await
}

pub async fn call_service_resume(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    params: &ResumeParams,
    timeout: Duration,
) -> Result<ResumeResult> {
    call_service_rpc(runtime_dir, kind, "system.resume", params, timeout).await
}

pub async fn call_service_shutdown(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    params: &ShutdownParams,
    timeout: Duration,
) -> Result<ShutdownResult> {
    call_service_rpc(runtime_dir, kind, "system.shutdown", params, timeout).await
}

/// Gracefully stops a verified managed Cloud or Worker process:
/// 1. Verifies OS process identity before any shutdown/signal.
/// 2. Calls `system.shutdown` over LocalTransport.
/// 3. Waits up to `grace` (default 15s) for process exit AND service lock release.
/// 4. Only if still alive and OS identity still matches, sends SIGTERM then SIGKILL (Unix) or TerminateProcess (Windows).
/// 5. Verifies process exit AND lock release before returning `Ok(())` (§5.1).
pub async fn stop_managed_service(
    runtime_dir: &Path,
    service: ManagedService,
    proc_handle: &mut LiveProcess,
    supervisor_generation: &str,
    reason: &str,
    grace: Option<Duration>,
    allow_force_kill: bool,
) -> Result<()> {
    let svc_name = service.as_str();
    let kind = match service {
        ManagedService::Cloud => LocalEndpointKind::CloudRpc,
        ManagedService::Worker => LocalEndpointKind::WorkerRpc,
    };

    if !verify_record_matches_os(&proc_handle.record) {
        // Already exited or PID reused — verify lock is released before proceeding
        wait_for_lock_release(runtime_dir, svc_name, Duration::from_secs(3)).await?;
        return Ok(());
    }

    // 1. Graceful RPC shutdown
    let _ = call_service_shutdown(
        runtime_dir,
        kind,
        &ShutdownParams {
            supervisor_generation: Some(supervisor_generation.to_string()),
            reason: Some(reason.to_string()),
        },
        Duration::from_secs(3),
    )
    .await;

    let grace_dur = grace.unwrap_or(Duration::from_millis(GRACEFUL_STOP_TIMEOUT_MS));
    if wait_for_exit_and_lock(runtime_dir, svc_name, proc_handle, grace_dur).await {
        return Ok(());
    }

    if !allow_force_kill {
        return Err(anyhow!(
            "{svc_name} (pid {}) did not exit within {}ms and force kill is disabled",
            proc_handle.pid,
            grace_dur.as_millis()
        ));
    }

    // 2. Re-verify OS identity before sending OS termination signal (§3.2)
    if verify_record_matches_os(&proc_handle.record) {
        terminate_verified_pid(proc_handle.pid, false);
        if wait_for_exit_and_lock(runtime_dir, svc_name, proc_handle, Duration::from_secs(3)).await
        {
            return Ok(());
        }
    }

    if verify_record_matches_os(&proc_handle.record) {
        terminate_verified_pid(proc_handle.pid, true);
        if wait_for_exit_and_lock(runtime_dir, svc_name, proc_handle, Duration::from_secs(3)).await
        {
            return Ok(());
        }
    }

    if process_is_alive(proc_handle.pid) && verify_record_matches_os(&proc_handle.record) {
        return Err(anyhow!(
            "failed terminating {svc_name} (pid {}): process still alive",
            proc_handle.pid
        ));
    }
    wait_for_lock_release(runtime_dir, svc_name, Duration::from_secs(3)).await?;
    Ok(())
}

async fn wait_for_exit_and_lock(
    runtime_dir: &Path,
    service: &str,
    proc_handle: &mut LiveProcess,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if proc_handle.try_poll_exit().is_some() && !is_service_lock_held(runtime_dir, service) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    proc_handle.try_poll_exit().is_some() && !is_service_lock_held(runtime_dir, service)
}

async fn wait_for_lock_release(runtime_dir: &Path, service: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !is_service_lock_held(runtime_dir, service) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !is_service_lock_held(runtime_dir, service) {
        Ok(())
    } else {
        Err(anyhow!(
            "{service}.lock is still held after process exit; refusing to launch replacement"
        ))
    }
}

fn terminate_verified_pid(pid: u32, force: bool) {
    #[cfg(unix)]
    {
        let sig = if force {
            nix::libc::SIGKILL
        } else {
            nix::libc::SIGTERM
        };
        unsafe {
            let _ = nix::libc::kill(pid as i32, sig);
        }
    }
    #[cfg(windows)]
    {
        let _ = force;
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Threading::{
            OpenProcess, TerminateProcess, PROCESS_TERMINATE,
        };
        unsafe {
            let h = OpenProcess(PROCESS_TERMINATE, 0, pid);
            if !h.is_null() {
                let _ = TerminateProcess(h, 1);
                CloseHandle(h);
            }
        }
    }
}
