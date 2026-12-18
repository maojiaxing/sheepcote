//! Process supervision foundation: exclusive locks, atomic runtime records, OS identity verification,
//! health/backoff/circuit-breaker state machines, neutral `SUPERVISOR_*` env contracts, and verified signals.

pub mod health;
pub mod runtime_record;

pub use health::{
    Clock, FailureDecision, FailureKind, HealthPolicy, MockClock, ObservationOutcome,
    ObservationTracker, ServiceHealthTracker, ServiceState, SystemClock, BACKOFF_RESET_HEALTHY_MS,
    BACKOFF_SCHEDULE_MS, CIRCUIT_COOLDOWN_MS, CIRCUIT_FAILURE_THRESHOLD, CIRCUIT_WINDOW_MS,
    FAST_PING_INTERVAL_MS, GRACEFUL_STOP_TIMEOUT_MS, MAX_CONSECUTIVE_PING_FAILURES,
    NORMAL_PING_INTERVAL_MS, PING_TIMEOUT_MS, STARTUP_TIMEOUT_MS, UPDATE_OBSERVATION_MS,
};
pub use runtime_record::{
    atomic_write_bytes, current_process_start_ticks, current_process_uid, ensure_private_dir,
    inspect_os_process, is_lock_path_held, is_service_lock_held, now_unix_ms, process_is_alive,
    sync_dir, verify_record_matches_os, OsProcessInfo, RuntimeRecordGuard, ServiceLockGuard,
    ServiceRuntimeRecord,
};

use anyhow::{anyhow, Result};
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::process::Child;

// Neutral subprocess contract environment variables (OQ-1).
pub const ENV_SERVICE_ID: &str = "SUPERVISOR_SERVICE_ID";
pub const ENV_GENERATION: &str = "SUPERVISOR_GENERATION";
pub const ENV_VERSION: &str = "SUPERVISOR_VERSION";
pub const ENV_RUNTIME_DIR: &str = "SUPERVISOR_RUNTIME_DIR";
pub const ENV_CONTROL_TOKEN: &str = "SUPERVISOR_CONTROL_TOKEN";
pub const ENV_SLOT: &str = "SUPERVISOR_SLOT";
pub const ENV_BIND_ADDR: &str = "SUPERVISOR_BIND_ADDR";
pub const ENV_LISTEN_FDS: &str = "LISTEN_FDS";
pub const ENV_LISTEN_PID: &str = "LISTEN_PID";

/// Handle to a running supervised process (either directly spawned child or adopted non-child).
pub struct LiveProcess {
    pub pid: u32,
    pub generation: String,
    pub version: String,
    pub record: ServiceRuntimeRecord,
    pub child: Option<Child>,
    /// Per-generation control token for `HttpDriver` (`Authorization: Bearer <token>`).
    pub control_token: Option<String>,
    /// Slot name (`"blue"` or `"green"`) if managed under Blue-Green.
    pub slot: Option<String>,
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

/// Configures a `tokio::process::Command` to run in a detached process group/session so
/// Supervisor exit or signals never cascade to managed services or on-demand helpers.
pub fn detach_command(cmd: &mut tokio::process::Command) {
    #[cfg(unix)]
    {
        // SAFETY: `setsid()` is async-signal-safe and detaches the child into its own session/pgroup.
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
}

/// Sends `SIGTERM` or `SIGKILL` (Unix) / `TerminateProcess` (Windows) ONLY to a verified PID.
pub fn terminate_verified_pid(pid: u32, force: bool) {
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

/// Sends `SIGHUP` on Unix to a verified PID (returns error on non-Unix platforms).
pub fn send_sighup_verified_pid(rec: &ServiceRuntimeRecord) -> Result<()> {
    if !verify_record_matches_os(rec) {
        return Err(anyhow!(
            "refusing to send SIGHUP to pid {}: OS identity verification failed",
            rec.pid
        ));
    }
    #[cfg(unix)]
    {
        let res = unsafe { nix::libc::kill(rec.pid as i32, nix::libc::SIGHUP) };
        if res != 0 {
            return Err(anyhow!(
                "failed sending SIGHUP to pid {}: {}",
                rec.pid,
                std::io::Error::last_os_error()
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        Err(anyhow!("SIGHUP reload is not supported on this platform"))
    }
}

/// Waits until `proc_handle` exits AND `<runtime_dir>/<lock_name>.lock` is released.
pub async fn wait_for_exit_and_lock(
    runtime_dir: &Path,
    lock_name: &str,
    proc_handle: &mut LiveProcess,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if proc_handle.try_poll_exit().is_some() && !is_service_lock_held(runtime_dir, lock_name) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    proc_handle.try_poll_exit().is_some() && !is_service_lock_held(runtime_dir, lock_name)
}

/// Waits until `<runtime_dir>/<lock_name>.lock` is released.
pub async fn wait_for_lock_release(
    runtime_dir: &Path,
    lock_name: &str,
    timeout: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !is_service_lock_held(runtime_dir, lock_name) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !is_service_lock_held(runtime_dir, lock_name) {
        Ok(())
    } else {
        Err(anyhow!(
            "{lock_name}.lock is still held after process exit; refusing to launch replacement"
        ))
    }
}

/// Stops a verified process using OS signals (`SIGTERM` -> `SIGKILL` on Unix, `TerminateProcess` on Windows)
/// and verifies lock release.
pub async fn stop_verified_process_os(
    runtime_dir: &Path,
    lock_name: &str,
    proc_handle: &mut LiveProcess,
    grace: Duration,
    allow_force_kill: bool,
) -> Result<()> {
    if !verify_record_matches_os(&proc_handle.record) {
        wait_for_lock_release(runtime_dir, lock_name, Duration::from_secs(3)).await?;
        return Ok(());
    }

    terminate_verified_pid(proc_handle.pid, false);
    if wait_for_exit_and_lock(runtime_dir, lock_name, proc_handle, grace).await {
        return Ok(());
    }

    if !allow_force_kill {
        return Err(anyhow!(
            "{lock_name} (pid {}) did not exit within {}ms and force kill is disabled",
            proc_handle.pid,
            grace.as_millis()
        ));
    }

    if verify_record_matches_os(&proc_handle.record) {
        terminate_verified_pid(proc_handle.pid, true);
        if wait_for_exit_and_lock(runtime_dir, lock_name, proc_handle, Duration::from_secs(3)).await
        {
            return Ok(());
        }
    }

    if process_is_alive(proc_handle.pid) && verify_record_matches_os(&proc_handle.record) {
        return Err(anyhow!(
            "failed terminating {lock_name} (pid {}): process still alive",
            proc_handle.pid
        ));
    }
    wait_for_lock_release(runtime_dir, lock_name, Duration::from_secs(3)).await?;
    Ok(())
}
