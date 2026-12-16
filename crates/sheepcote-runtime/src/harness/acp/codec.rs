//! ACP v1 NDJSON JSON-RPC 2.0 bidirectional stdio transport (`AcpConn`),
//! non-blocking request/notification demuxing, bounded redacted stderr ring buffer,
//! and cross-platform process-group / Job Object tree termination.

use crate::harness::HarnessError;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

/// Bounded stderr diagnostic ring buffer capacity (32 KiB).
const STDERR_RING_CAP: usize = 32 * 1024;

/// Inbound Agent->Client JSON-RPC request (`method` + `id`).
#[derive(Debug, Clone)]
pub struct InboundAgentRequest {
    pub id: Value,
    pub method: String,
    pub params: Value,
}

/// Inbound Agent->Client JSON-RPC notification (`method` without `id`).
#[derive(Debug, Clone)]
pub struct InboundAgentNotification {
    pub method: String,
    pub params: Value,
}

/// Handler installed per active turn to process Agent notifications and reverse RPC requests.
pub type NotificationHandler = Arc<dyn Fn(InboundAgentNotification) + Send + Sync>;
pub type RequestHandler = Arc<
    dyn Fn(
            InboundAgentRequest,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, (i32, String)>> + Send>,
        > + Send
        + Sync,
>;

#[derive(Clone, Default)]
struct ActiveTurnCallbacks {
    on_notification: Option<NotificationHandler>,
    on_request: Option<RequestHandler>,
}

struct StderrRing {
    buf: VecDeque<u8>,
    secrets: Vec<String>,
}

impl StderrRing {
    fn new(secrets: Vec<String>) -> Self {
        let filtered: Vec<String> = secrets.into_iter().filter(|s| s.len() >= 6).collect();
        Self {
            buf: VecDeque::with_capacity(4096),
            secrets: filtered,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if self.buf.len() >= STDERR_RING_CAP {
                self.buf.pop_front();
            }
            self.buf.push_back(b);
        }
    }

    fn snapshot_redacted(&self) -> String {
        let raw: Vec<u8> = self.buf.iter().copied().collect();
        let mut s = String::from_utf8_lossy(&raw).into_owned();
        for secret in &self.secrets {
            if s.contains(secret.as_str()) {
                s = s.replace(secret.as_str(), "[REDACTED]");
            }
        }
        s
    }
}

type RpcReplyResult = Result<Value, (i32, String)>;
type PendingReplies = Arc<Mutex<HashMap<i64, oneshot::Sender<RpcReplyResult>>>>;

/// Bidirectional NDJSON JSON-RPC 2.0 connection to a spawned ACP child process.
pub struct AcpConn {
    write_tx: mpsc::Sender<String>,
    next_id: AtomicI64,
    pending: PendingReplies,
    callbacks: Arc<Mutex<ActiveTurnCallbacks>>,
    stderr_ring: Arc<Mutex<StderrRing>>,
    closed: Arc<AtomicBool>,
    child_pid: Option<u32>,
    #[cfg(windows)]
    #[allow(dead_code)]
    job_handle: Option<WindowsJobGuard>,
    child: Arc<tokio::sync::Mutex<Option<Child>>>,
}

#[cfg(windows)]
struct WindowsJobGuard(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
unsafe impl Send for WindowsJobGuard {}
#[cfg(windows)]
unsafe impl Sync for WindowsJobGuard {}

#[cfg(windows)]
impl Drop for WindowsJobGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(self.0);
            }
        }
    }
}

impl AcpConn {
    /// Spawns an ACP child process in its own process group (Unix) / Job Object (Windows)
    /// and starts independent stdin writer, stdout JSON-RPC demuxer, and stderr ring reader tasks.
    pub fn spawn(
        program: &str,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
        secrets_to_redact: Vec<String>,
    ) -> Result<Arc<Self>, HarnessError> {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(cwd)
            .env_clear()
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        #[cfg(windows)]
        {
            // A GUI host (e.g. ewe) has no console, so `CREATE_NO_WINDOW` used to keep this child
            // quiet. That flag also strips the console from the child, and a backend that shells
            // out (`pi-acp` -> `cmd.exe` -> `pi.cmd`, without `windowsHide`) then makes Windows
            // allocate a fresh *visible* console for that grandchild. So instead of stripping the
            // console, give this process a hidden one and let the child inherit it: the flags stay
            // default (no CREATE_NO_WINDOW, no CREATE_NEW_CONSOLE) and the whole tree shares a
            // console that is never shown.
            ensure_hidden_console();
        }

        let mut child = cmd.spawn().map_err(|e| {
            HarnessError::Unavailable(format!("failed to spawn ACP process `{program}`: {e}"))
        })?;

        let child_pid = child.id();

        #[cfg(windows)]
        let job_handle = attach_windows_kill_on_close_job(&child);

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| HarnessError::Internal("spawned ACP child missing stdin pipe".into()))?;
        let stdout = child.stdout.take().ok_or_else(|| {
            HarnessError::Internal("spawned ACP child missing stdout pipe".into())
        })?;
        let mut stderr = child.stderr.take().ok_or_else(|| {
            HarnessError::Internal("spawned ACP child missing stderr pipe".into())
        })?;

        let (write_tx, mut write_rx) = mpsc::channel::<String>(256);
        let pending: PendingReplies = Arc::new(Mutex::new(HashMap::new()));
        let callbacks = Arc::new(Mutex::new(ActiveTurnCallbacks::default()));
        let stderr_ring = Arc::new(Mutex::new(StderrRing::new(secrets_to_redact)));
        let closed = Arc::new(AtomicBool::new(false));

        // 1) Stdin writer task
        let closed_w = Arc::clone(&closed);
        tokio::spawn(async move {
            while let Some(line) = write_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if stdin.write_all(b"\n").await.is_err() {
                    break;
                }
                if stdin.flush().await.is_err() {
                    break;
                }
            }
            closed_w.store(true, Ordering::Release);
        });

        // 2) Stderr bounded ring collector task
        let stderr_ring_bg = Arc::clone(&stderr_ring);
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match stderr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        stderr_ring_bg.lock().unwrap().push(&buf[..n]);
                    }
                }
            }
        });

        // 3) Stdout NDJSON JSON-RPC 2.0 demuxer task (NEVER awaits interactive callbacks inline!)
        let pending_r = Arc::clone(&pending);
        let callbacks_r = Arc::clone(&callbacks);
        let closed_r = Arc::clone(&closed);
        let write_tx_r = write_tx.clone();
        let stderr_r = Arc::clone(&stderr_ring);
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line_buf = Vec::with_capacity(4096);
            loop {
                line_buf.clear();
                match reader.read_until(b'\n', &mut line_buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = String::from_utf8_lossy(&line_buf);
                        let trimmed = trimmed.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                            // Silently skip non-JSON noise lines on stdout per §5.1.1
                            continue;
                        };
                        let Some(obj) = val.as_object() else {
                            continue;
                        };

                        let method = obj.get("method").and_then(Value::as_str);
                        let id = obj.get("id").cloned();

                        match (method, id) {
                            // Agent -> Client Request (MUST spawn independent task so read loop never blocks!)
                            (Some(m), Some(req_id)) if !m.is_empty() && !req_id.is_null() => {
                                let req = InboundAgentRequest {
                                    id: req_id.clone(),
                                    method: m.to_string(),
                                    params: obj.get("params").cloned().unwrap_or(Value::Null),
                                };
                                let handler = callbacks_r.lock().unwrap().on_request.clone();
                                let wtx = write_tx_r.clone();
                                tokio::spawn(async move {
                                    let resp = match handler {
                                        Some(h) => match h(req).await {
                                            Ok(result) => json!({
                                                "jsonrpc": "2.0",
                                                "id": req_id,
                                                "result": result,
                                            }),
                                            Err((code, message)) => json!({
                                                "jsonrpc": "2.0",
                                                "id": req_id,
                                                "error": { "code": code, "message": message },
                                            }),
                                        },
                                        None => json!({
                                            "jsonrpc": "2.0",
                                            "id": req_id,
                                            "error": { "code": -32601, "message": "method not found" },
                                        }),
                                    };
                                    if let Ok(encoded) = serde_json::to_string(&resp) {
                                        let _ = wtx.send(encoded).await;
                                    }
                                });
                            }
                            // Agent -> Client Notification (e.g. `session/update`)
                            (Some(m), _) if !m.is_empty() => {
                                let notif = InboundAgentNotification {
                                    method: m.to_string(),
                                    params: obj.get("params").cloned().unwrap_or(Value::Null),
                                };
                                let handler = callbacks_r.lock().unwrap().on_notification.clone();
                                if let Some(h) = handler {
                                    h(notif);
                                }
                            }
                            // Response to our Client -> Agent Request
                            (None, Some(resp_id)) => {
                                let numeric_id = resp_id
                                    .as_i64()
                                    .or_else(|| resp_id.as_str().and_then(|s| s.parse().ok()));
                                if let Some(nid) = numeric_id {
                                    if let Some(tx) = pending_r.lock().unwrap().remove(&nid) {
                                        if let Some(err_obj) = obj.get("error") {
                                            let code = err_obj
                                                .get("code")
                                                .and_then(Value::as_i64)
                                                .unwrap_or(-32000)
                                                as i32;
                                            let msg = err_obj
                                                .get("message")
                                                .and_then(Value::as_str)
                                                .unwrap_or("ACP error")
                                                .to_string();
                                            let _ = tx.send(Err((code, msg)));
                                        } else {
                                            let res =
                                                obj.get("result").cloned().unwrap_or(Value::Null);
                                            let _ = tx.send(Ok(res));
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            closed_r.store(true, Ordering::Release);
            let tail = stderr_r.lock().unwrap().snapshot_redacted();
            let err_msg = if tail.trim().is_empty() {
                "ACP process closed stdout unexpectedly".to_string()
            } else {
                format!(
                    "ACP process closed stdout unexpectedly (stderr: {})",
                    tail.trim()
                )
            };
            let mut map = pending_r.lock().unwrap();
            for (_, tx) in map.drain() {
                let _ = tx.send(Err((-32099, err_msg.clone())));
            }
        });

        Ok(Arc::new(Self {
            write_tx,
            next_id: AtomicI64::new(1),
            pending,
            callbacks,
            stderr_ring,
            closed,
            child_pid,
            #[cfg(windows)]
            job_handle,
            child: Arc::new(tokio::sync::Mutex::new(Some(child))),
        }))
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn child_pid(&self) -> Option<u32> {
        self.child_pid
    }

    pub fn stderr_tail(&self) -> String {
        self.stderr_ring.lock().unwrap().snapshot_redacted()
    }

    /// Installs turn-scoped handlers for inbound notifications and Agent->Client requests.
    pub fn set_handlers(
        &self,
        on_notification: Option<NotificationHandler>,
        on_request: Option<RequestHandler>,
    ) {
        let mut cb = self.callbacks.lock().unwrap();
        cb.on_notification = on_notification;
        cb.on_request = on_request;
    }

    pub fn clear_handlers(&self) {
        self.set_handlers(None, None);
    }

    /// Enqueues a JSON-RPC 2.0 request onto `stdin` immediately and returns the response `oneshot::Receiver`.
    /// Splitting enqueue from await guarantees ordering (e.g. `session/prompt` is always written before
    /// a subsequent `session/cancel` notification in `tokio::select!`).
    pub async fn send_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<oneshot::Receiver<Result<Value, (i32, String)>>, (i32, String)> {
        if self.is_closed() {
            return Err((-32099, "ACP connection already closed".to_string()));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);

        let msg = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let encoded = serde_json::to_string(&msg).map_err(|e| (-32603, e.to_string()))?;
        if self.write_tx.send(encoded).await.is_err() {
            self.pending.lock().unwrap().remove(&id);
            return Err((-32099, "failed writing to ACP process stdin".to_string()));
        }
        Ok(rx)
    }

    /// Sends a JSON-RPC 2.0 request and awaits the matching response.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, (i32, String)> {
        let rx = self.send_request(method, params).await?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err((-32099, "ACP pending response channel dropped".to_string())),
        }
    }

    /// Sends a JSON-RPC 2.0 notification (no `id`, no response expected).
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), HarnessError> {
        if self.is_closed() {
            return Err(HarnessError::Unavailable(
                "ACP connection already closed".into(),
            ));
        }
        let msg = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        let encoded =
            serde_json::to_string(&msg).map_err(|e| HarnessError::Internal(e.to_string()))?;
        self.write_tx.send(encoded).await.map_err(|_| {
            HarnessError::Unavailable("failed writing notification to ACP stdin".into())
        })
    }

    /// Terminates the ACP process tree cleanly:
    /// - Unix: `SIGTERM` to `-pgid`, wait up to 2s, then `SIGKILL` to `-pgid`, and `wait()` to reap.
    /// - Windows: `child.kill()` + dropping Job Object kills entire tree.
    pub async fn terminate_and_wait(&self) {
        self.closed.store(true, Ordering::Release);
        self.clear_handlers();

        let mut child_guard = self.child.lock().await;
        let Some(mut child) = child_guard.take() else {
            return;
        };

        #[cfg(unix)]
        {
            if let Some(pid) = child.id() {
                let pgid = nix::unistd::Pid::from_raw(-(pid as i32));
                let _ = nix::sys::signal::kill(pgid, nix::sys::signal::Signal::SIGTERM);
                match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
                    Ok(_) => {
                        // Even after the direct child exits, straggler grandchildren in `-pgid`
                        // (e.g. processes ignoring SIGTERM or mid-exit) may still be alive; give
                        // them a brief moment and SIGKILL any remaining members of `-pgid`.
                        for _ in 0..10 {
                            if nix::sys::signal::kill(pgid, None).is_err() {
                                return;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        let _ = nix::sys::signal::kill(pgid, nix::sys::signal::Signal::SIGKILL);
                        return;
                    }
                    Err(_) => {
                        let _ = nix::sys::signal::kill(pgid, nix::sys::signal::Signal::SIGKILL);
                    }
                }
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }

        #[cfg(not(unix))]
        {
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }
    }

    /// Best-effort synchronous process-group kill used from Drop / shutdown paths.
    pub fn force_kill_process_group_sync(&self) {
        self.closed.store(true, Ordering::Release);
        #[cfg(unix)]
        if let Some(pid) = self.child_pid {
            let pgid = nix::unistd::Pid::from_raw(-(pid as i32));
            let _ = nix::sys::signal::kill(pgid, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

/// Ensures this process owns a console window that is hidden, so children inherit it.
///
/// Windows allocates a brand-new **visible** console for a console-subsystem process that has no
/// console to inherit. Backends built on Node shell out through `cmd.exe` for `.cmd` shims (and
/// `pi-acp` does so without `windowsHide`), so leaving this process console-less made every
/// `session/new` / `session/resume` flash a `cmd`/`pi` window. Giving the process a hidden console
/// fixes the whole tree instead of patching each backend.
///
/// Best-effort and idempotent: when the host already has a console (the worker was started from a
/// terminal) it is left untouched, because children inheriting it do not create new windows.
#[cfg(windows)]
fn ensure_hidden_console() {
    use windows_sys::Win32::System::Console::{AllocConsole, GetConsoleWindow};
    use windows_sys::Win32::UI::WindowsAndMessaging::{ShowWindow, SW_HIDE};

    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| unsafe {
        if !GetConsoleWindow().is_null() {
            return;
        }
        if AllocConsole() == 0 {
            tracing::debug!(
                "could not allocate a hidden console; a backend shelling out may flash a window"
            );
            return;
        }
        let hwnd = GetConsoleWindow();
        if !hwnd.is_null() {
            ShowWindow(hwnd, SW_HIDE);
        }
    });
}

#[cfg(windows)]
fn attach_windows_kill_on_close_job(child: &Child) -> Option<WindowsJobGuard> {
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
        SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };
    let raw_handle = child.raw_handle()?;
    unsafe {
        let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if job.is_null() {
            return None;
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            &info as *const _ as *const _,
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        );
        if ok == 0 {
            windows_sys::Win32::Foundation::CloseHandle(job);
            return None;
        }
        let assigned = AssignProcessToJobObject(job, raw_handle as _);
        if assigned == 0 {
            windows_sys::Win32::Foundation::CloseHandle(job);
            return None;
        }
        Some(WindowsJobGuard(job))
    }
}
