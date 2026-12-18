//! Pluggable `ServiceDriver` trait and built-in drivers (`ProcessDriver`, `HttpDriver`, `LocalRpcDriver`).

pub mod http_driver;
pub mod local_rpc_driver;
pub mod process_driver;

pub use http_driver::HttpDriver;
pub use local_rpc_driver::LocalRpcDriver;
pub use process_driver::ProcessDriver;

use crate::layout::AppLayout;
use crate::process::{LiveProcess, ServiceRuntimeRecord};
use crate::service::ServiceSpec;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Context provided by the Supervisor to `ServiceDriver` methods.
#[derive(Debug, Clone)]
pub struct DriverContext {
    pub layout: AppLayout,
    pub runtime_dir: PathBuf,
    pub config_path: Option<PathBuf>,
    pub supervisor_pid: u32,
    pub supervisor_generation: String,
    pub startup_grace: Duration,
}

/// Parameters for spawning a specific service generation / slot.
#[derive(Debug, Clone)]
pub struct SpawnPlan {
    pub generation: String,
    pub version: String,
    /// Resolved executable path for `${track_bin}` if the service belongs to a track.
    pub track_bin: Option<PathBuf>,
    /// Optional Blue-Green slot (`"blue"` or `"green"`).
    pub slot: Option<String>,
    /// Optional bind address hint passed via `SUPERVISOR_BIND_ADDR` (ID-6).
    pub bind_addr: Option<String>,
    /// Extra environment overrides injected for this launch.
    pub extra_env: BTreeMap<String, String>,
    /// Optional inherited Unix listening FDs mapped to fd `3..3+N` (`LISTEN_FDS`, ID-5).
    #[cfg(unix)]
    pub listen_fds: Vec<std::os::fd::RawFd>,
}

/// Result of attempting to adopt an already-running OS process for a service.
#[derive(Debug, Clone)]
pub enum AdoptionOutcome {
    /// Lock is free and no active endpoint/process exists.
    Absent,
    /// Verified live managed process ready to be adopted without restart.
    Adopted {
        record: Box<ServiceRuntimeRecord>,
        ready: bool,
        degraded: bool,
        details: Option<Value>,
    },
    /// Lock or endpoint is active but ownership/identity cannot be verified.
    OwnershipConflict { reason: String },
}

/// Result of a live health probe.
#[derive(Debug, Clone)]
pub enum ProbeOutcome {
    Healthy {
        ready: bool,
        degraded: bool,
        details: Option<Value>,
    },
    Unhealthy {
        reason: String,
    },
}

/// Request payload delivered to `ServiceDriver::reload`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReloadRequest {
    pub supervisor_generation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_track: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_version: Option<String>,
}

/// Acknowledgement returned by `ServiceDriver::reload`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReloadAck {
    pub reloaded: bool,
    #[serde(default)]
    pub reloaded_keys: Vec<String>,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Acknowledgement returned by `ServiceDriver::drain`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DrainAck {
    pub draining: bool,
    pub drained: bool,
    #[serde(default)]
    pub active_requests: u32,
    #[serde(default)]
    pub blocking_reasons: Vec<String>,
}

/// Abstraction decoupling Supervisor orchestration from concrete service protocols.
#[async_trait]
pub trait ServiceDriver: Send + Sync {
    async fn adopt(&self, ctx: &DriverContext, spec: &ServiceSpec) -> AdoptionOutcome;

    async fn spawn(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        launch: SpawnPlan,
    ) -> Result<LiveProcess>;

    async fn probe(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
    ) -> ProbeOutcome;

    async fn reload(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
        req: ReloadRequest,
    ) -> Result<ReloadAck>;

    async fn drain(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
        deadline: Duration,
    ) -> Result<DrainAck>;

    async fn resume(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
    ) -> Result<()>;

    async fn stop(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &mut LiveProcess,
        deadline: Duration,
    ) -> Result<()>;
}

/// Registry mapping `driver_kind` strings to concrete `ServiceDriver` implementations.
#[derive(Clone, Default)]
pub struct DriverRegistry {
    drivers: BTreeMap<String, Arc<dyn ServiceDriver>>,
}

impl DriverRegistry {
    /// Creates a registry pre-populated with `"process"`, `"http"`, and `"local_rpc"`.
    pub fn with_builtins() -> Self {
        let mut reg = Self::default();
        reg.register("process", Arc::new(ProcessDriver));
        reg.register("http", Arc::new(HttpDriver));
        reg.register("local_rpc", Arc::new(LocalRpcDriver));
        reg
    }

    pub fn register(&mut self, kind: impl Into<String>, driver: Arc<dyn ServiceDriver>) {
        self.drivers.insert(kind.into(), driver);
    }

    pub fn get(&self, kind: &str) -> Result<Arc<dyn ServiceDriver>> {
        self.drivers
            .get(kind)
            .cloned()
            .ok_or_else(|| anyhow!("no ServiceDriver registered for driver_kind `{kind}`"))
    }
}

/// Helper computing the lock/record stem name for a service or Blue-Green slot.
pub fn record_stem(service_id: &str, slot: Option<&str>) -> String {
    match slot {
        Some(s) if !s.is_empty() => format!("{service_id}.{s}"),
        _ => service_id.to_string(),
    }
}

/// Generates a 32-byte cryptographically random lowercase hex control token (ID-4).
pub fn generate_control_token() -> String {
    use rand::RngCore;
    let mut raw = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw);
    let mut out = String::with_capacity(64);
    for b in raw {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Builds a detached `tokio::process::Command` populated with neutral `SUPERVISOR_*` env vars,
/// optional log file redirection, and optional Unix `LISTEN_FDS` FD inheritance (ID-5).
pub fn build_service_command(
    ctx: &DriverContext,
    spec: &ServiceSpec,
    launch: &SpawnPlan,
    control_token: Option<&str>,
) -> Result<tokio::process::Command> {
    use crate::process::{
        ENV_BIND_ADDR, ENV_CONTROL_TOKEN, ENV_GENERATION, ENV_RUNTIME_DIR, ENV_SERVICE_ID,
        ENV_SLOT, ENV_VERSION,
    };
    use std::process::Stdio;

    let program = spec.command.resolve_program(launch.track_bin.as_deref())?;
    let mut cmd = tokio::process::Command::new(&program);
    for arg in &spec.command.args {
        if let Some(ref tb) = launch.track_bin {
            cmd.arg(arg.replace("${track_bin}", &tb.to_string_lossy()));
        } else {
            cmd.arg(arg);
        }
    }
    if let Some(ref cwd) = spec.command.cwd {
        cmd.current_dir(cwd);
    }

    for (k, v) in &spec.command.env {
        cmd.env(k, v);
    }
    for (k, v) in &launch.extra_env {
        cmd.env(k, v);
    }

    // Standard neutral SUPERVISOR_* contract env vars (OQ-1)
    cmd.env(ENV_SERVICE_ID, spec.id.as_str());
    cmd.env(ENV_GENERATION, &launch.generation);
    cmd.env(ENV_VERSION, &launch.version);
    cmd.env(ENV_RUNTIME_DIR, &ctx.runtime_dir);
    if let Some(tok) = control_token {
        cmd.env(ENV_CONTROL_TOKEN, tok);
    }
    if let Some(ref slot) = launch.slot {
        cmd.env(ENV_SLOT, slot);
    }
    if let Some(ref bind) = launch.bind_addr {
        cmd.env(ENV_BIND_ADDR, bind);
    }

    cmd.stdin(Stdio::null());
    let log_name = format!(
        "{}.log",
        record_stem(spec.id.as_str(), launch.slot.as_deref())
    );
    let _ = std::fs::create_dir_all(&ctx.layout.logs_dir);
    let log_path = ctx.layout.logs_dir.join(log_name);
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

    #[cfg(unix)]
    {
        let listen_fds = launch.listen_fds.clone();
        if !listen_fds.is_empty() {
            cmd.env(crate::process::ENV_LISTEN_FDS, listen_fds.len().to_string());
        }
        // SAFETY: only async-signal-safe syscalls (`setsid`, `dup2`, `fcntl`, `getpid`, `setenv`)
        // or simple pre-computed values are used in `pre_exec`.
        unsafe {
            cmd.pre_exec(move || {
                let _ = nix::libc::setsid();
                if !listen_fds.is_empty() {
                    // Duplicate inherited listening sockets onto systemd standard fd 3..3+N
                    // and clear FD_CLOEXEC so they survive execve().
                    let n = listen_fds.len();
                    let mut tmp_fds = Vec::with_capacity(n);
                    for &src_fd in &listen_fds {
                        let dup_fd =
                            nix::libc::fcntl(src_fd, nix::libc::F_DUPFD_CLOEXEC, 3 + n as i32);
                        if dup_fd < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        tmp_fds.push(dup_fd);
                    }
                    for (idx, tmp_fd) in tmp_fds.into_iter().enumerate() {
                        let target_fd = 3 + idx as i32;
                        if nix::libc::dup2(tmp_fd, target_fd) < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        // Clear FD_CLOEXEC on target_fd
                        let flags = nix::libc::fcntl(target_fd, nix::libc::F_GETFD);
                        if flags >= 0 {
                            let _ = nix::libc::fcntl(
                                target_fd,
                                nix::libc::F_SETFD,
                                flags & !nix::libc::FD_CLOEXEC,
                            );
                        }
                        let _ = nix::libc::close(tmp_fd);
                    }
                    // Set LISTEN_PID to the child's actual PID (standard systemd sd_listen_fds)
                    let pid = nix::libc::getpid();
                    let pid_str = format!("{pid}\0");
                    let _ = nix::libc::setenv(
                        b"LISTEN_PID\0".as_ptr() as *const nix::libc::c_char,
                        pid_str.as_ptr() as *const nix::libc::c_char,
                        1,
                    );
                }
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

    Ok(cmd)
}
