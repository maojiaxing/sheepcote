//! ACP v1/v2 NDJSON JSON-RPC 2.0 bidirectional stdio transport (`AcpConn`),
//! non-blocking request/notification demuxing, bounded redacted stderr ring buffer,
//! and cross-platform process-group / Job Object tree termination.

use crate::harness::workspace::WorkspaceClaim;
use crate::harness::HarnessError;
use crate::local_sessions::exec::Execution;
use futures::future::{FutureExt, Shared};
#[cfg(unix)]
use nix::{
    errno::Errno,
    libc,
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

#[cfg(windows)]
mod windows;

/// Keep Windows managed admission off until native process-tree tests pass.
pub(crate) const MANAGED_TREE_SUPPORTED: bool = cfg!(unix);

const EXIT_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(any(unix, windows))]
const EXIT_POLL: Duration = Duration::from_millis(10);

/// Bounded stderr diagnostic ring buffer capacity (32 KiB).
const STDERR_RING_CAP: usize = 32 * 1024;

/// Inbound Agent->Client JSON-RPC request (`method` + `id`).
#[derive(Debug, Clone)]
pub struct InboundAgentRequest {
    pub received_seq: u64,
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

// Drop without exit evidence (including an aborted reaper) must not admit a new writer.
#[derive(Default)]
pub(super) struct LegacyWriter {
    pub(super) claim: Option<WorkspaceClaim>,
}

impl Drop for LegacyWriter {
    fn drop(&mut self) {
        if let Some(claim) = &self.claim {
            claim.quarantine();
        }
    }
}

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
    job_handle: Arc<windows::Job>,
    child: Arc<Mutex<Option<Child>>>,
    termination: OnceLock<Shared<oneshot::Receiver<bool>>>,
    pub(super) execution: OnceLock<Execution>,
    pub(super) writer: Mutex<LegacyWriter>,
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
            .stderr(Stdio::piped());

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let unavailable =
            |e| HarnessError::Unavailable(format!("failed to spawn ACP process `{program}`: {e}"));
        #[cfg(not(windows))]
        let mut child = cmd.kill_on_drop(true).spawn().map_err(unavailable)?;
        #[cfg(windows)]
        let (mut child, job) = windows::Job::spawn(&mut cmd).map_err(unavailable)?;
        let child_pid = child.id();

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
            let mut received_seq = 0u64;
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
                                // Assign wire order before independent handlers can race.
                                received_seq += 1;
                                let req = InboundAgentRequest {
                                    received_seq,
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
            // A v2 prompt can be acknowledged while the turn still awaits its idle notification.
            *callbacks_r.lock().unwrap() = ActiveTurnCallbacks::default();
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
            job_handle: Arc::new(job),
            child: Arc::new(Mutex::new(Some(child))),
            termination: OnceLock::new(),
            execution: OnceLock::new(),
            writer: Mutex::default(),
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
        if let Some(run) = self.execution.get() {
            if !run.enter(method, &params).await || run.cancel.is_cancelled() {
                return Err((-32800, "execution no longer authorized".into()));
            }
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
        if method == "session/prompt" {
            if let Some(run) = self.execution.get() {
                run.running(false)
                    .await
                    .map_err(|_| (-32099, "execution store unavailable".into()))?;
            }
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

    /// True only after reaping the leader and observing an empty managed group.
    /// Unix allows up to 2s for TERM, then 2s for wait + group disappearance after KILL.
    /// All callers share one result, even if the first waiter is cancelled.
    pub async fn terminate_and_wait(&self) -> bool {
        let result = self.termination.get_or_init(|| {
            self.closed.store(true, Ordering::Release);
            self.clear_handlers();
            #[cfg(not(unix))]
            self.force_kill_process_group_sync();

            let child = Arc::clone(&self.child);
            #[cfg(windows)]
            let job = Arc::clone(&self.job_handle);
            // Status readers can retain the connection after the process has exited.
            let mut writer = std::mem::take(&mut *self.writer.lock().unwrap());
            let (tx, rx) = oneshot::channel();
            tokio::spawn(async move {
                let exited = terminate_child(
                    child,
                    #[cfg(windows)]
                    job,
                )
                .await;
                if exited {
                    writer.claim.take();
                }
                drop(writer);
                let _ = tx.send(exited);
            });
            rx.shared()
        });
        result.clone().await.unwrap_or(false)
    }

    /// Best-effort synchronous process-group kill used from Drop / shutdown paths.
    pub fn force_kill_process_group_sync(&self) {
        self.closed.store(true, Ordering::Release);
        #[cfg(unix)]
        let _ = signal_group(&self.child, Signal::SIGKILL);
        #[cfg(windows)]
        self.job_handle.terminate();
        #[cfg(not(unix))]
        if let Some(child) = self.child.lock().unwrap().as_mut() {
            let _ = child.start_kill();
        }
    }
}

#[cfg(unix)]
fn leader_exited(pid: Pid) -> nix::Result<bool> {
    // WNOWAIT leaves even an exited leader unreaped, pinning its PID through the last signal.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        Errno::result(libc::waitid(
            libc::P_PID,
            pid.as_raw() as libc::id_t,
            &mut info,
            libc::WNOHANG | libc::WEXITED | libc::WNOWAIT,
        ))?;
        Ok(info.si_pid() == pid.as_raw())
    }
}

#[cfg(unix)]
fn signal_group(slot: &Mutex<Option<Child>>, signal: Signal) -> Option<Pid> {
    // Keep the guard through killpg: the reaper must invalidate this slot before wait().
    let child = slot.lock().unwrap();
    let pid = i32::try_from(child.as_ref()?.id()?).ok()?;
    if pid <= 1 {
        return None;
    }
    let pgid = Pid::from_raw(pid);
    leader_exited(pgid).ok()?;
    let _ = killpg(pgid, signal);
    Some(pgid)
}

async fn terminate_child(
    slot: Arc<Mutex<Option<Child>>>,
    #[cfg(windows)] job: Arc<windows::Job>,
) -> bool {
    #[cfg(unix)]
    let group = {
        if let Some(pgid) = signal_group(&slot, Signal::SIGTERM) {
            let _ = tokio::time::timeout(EXIT_TIMEOUT, async {
                while matches!(leader_exited(pgid), Ok(false)) {
                    tokio::time::sleep(EXIT_POLL).await;
                }
            })
            .await;
        }
        // A launcher can exit before a TERM-resistant descendant. Never signal after wait().
        signal_group(&slot, Signal::SIGKILL)
    };

    let Some(mut child) = slot.lock().unwrap().take() else {
        return false;
    };
    tokio::time::timeout(EXIT_TIMEOUT, async {
        if child.wait().await.is_err() {
            return false;
        }
        #[cfg(windows)]
        loop {
            match job.active_processes() {
                Ok(0) => return true,
                Ok(_) => tokio::time::sleep(EXIT_POLL).await,
                Err(_) => return false,
            }
        }
        #[cfg(unix)]
        if let Some(pgid) = group {
            loop {
                match killpg(pgid, None) {
                    Err(Errno::ESRCH) => return true,
                    Ok(()) => tokio::time::sleep(EXIT_POLL).await,
                    Err(_) => return false,
                }
            }
        }
        #[cfg(not(windows))]
        false
    })
    .await
    .unwrap_or(false)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    use crate::harness::workspace::{WorkspaceGate, WriteScope};

    fn spawn_reader() -> Arc<AcpConn> {
        AcpConn::spawn(
            "/bin/sh",
            &["-c".into(), "read line".into()],
            Path::new("/"),
            &BTreeMap::new(),
            vec![],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn cancelled_waiter_and_sync_shutdown_share_one_reap() {
        let conn = spawn_reader();
        let gate = WorkspaceGate::default();
        conn.writer.lock().unwrap().claim = gate.try_claim(WriteScope::all());
        let pid = Pid::from_raw(conn.child_pid().unwrap() as i32);
        let mut first = Box::pin(conn.terminate_and_wait());
        assert!(futures::poll!(&mut first).is_pending());
        drop(first);
        conn.force_kill_process_group_sync();

        let results = tokio::join!(conn.terminate_and_wait(), conn.terminate_and_wait());
        assert_eq!(results, (true, true));
        assert_eq!(leader_exited(pid), Err(Errno::ECHILD));
        assert_eq!(killpg(pid, None), Err(Errno::ESRCH));
        assert!(signal_group(&conn.child, Signal::SIGKILL).is_none());
        assert!(gate.try_claim(WriteScope::all()).is_some());
        assert!(conn.terminate_and_wait().await);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn exited_launcher_is_not_evidence_while_group_still_exists() {
        use std::os::unix::process::ExitStatusExt;

        let conn = spawn_reader();
        let gate = WorkspaceGate::default();
        conn.writer.lock().unwrap().claim = gate.try_claim(WriteScope::all());
        let group = Pid::from_raw(conn.child_pid().unwrap() as i32);
        // Own the other group member so the test, not PID 1, controls when it is reaped.
        let mut member = Command::new("/bin/sh")
            .args(["-c", "trap '' TERM; echo ready; read line"])
            .process_group(group.as_raw())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(EXIT_TIMEOUT, async {
            assert_eq!(
                member.stdout.as_mut().unwrap().read_u8().await.unwrap(),
                b'r'
            );
            conn.notify("exit", Value::Null).await.unwrap();
            while !leader_exited(group).unwrap() {
                tokio::time::sleep(EXIT_POLL).await;
            }
        })
        .await
        .unwrap();

        // Even a zombie keeps the group observable on Linux. The deadline must fail closed.
        let results = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(conn.terminate_and_wait(), conn.terminate_and_wait())
        })
        .await
        .unwrap();
        assert_eq!(results, (false, false));
        let status = member.try_wait().unwrap().expect("member was not killed");
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert_eq!(killpg(group, None), Err(Errno::ESRCH));
        assert!(!conn.terminate_and_wait().await);
        drop(conn);
        assert!(gate.try_claim(WriteScope::all()).is_none());
    }
}

#[cfg(all(test, windows))]
#[tokio::test]
async fn windows_job_retains_child_and_grandchild_after_launcher_exit() {
    const DEPTH: &str = "SHEEPCOTE_JOB_TEST_DEPTH";
    const TEST: &str = "windows_job_retains_child_and_grandchild_after_launcher_exit";
    let exe = std::env::current_exe().unwrap();
    // Reuse the test executable as the launcher, child and grandchild; no shell or Node needed.
    if let Ok(depth) = std::env::var(DEPTH) {
        if depth != "2" {
            let _child = std::process::Command::new(exe)
                .arg(TEST)
                .env(DEPTH, if depth == "0" { "1" } else { "2" })
                .spawn()
                .unwrap();
        }
        if depth != "0" {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        return;
    }
    let conn = AcpConn::spawn(
        exe.to_str().unwrap(),
        &[TEST.into()],
        Path::new("."),
        &BTreeMap::from([
            (DEPTH.into(), "0".into()),
            ("SystemRoot".into(), std::env::var("SystemRoot").unwrap()),
        ]),
        vec![],
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let exited = conn
                .child
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .try_wait()
                .unwrap();
            if let Some(status) = exited {
                assert!(status.success());
                if conn.job_handle.active_processes().unwrap() == 2 {
                    break;
                }
            }
            tokio::time::sleep(EXIT_POLL).await;
        }
    })
    .await
    .unwrap();
    let results = tokio::join!(conn.terminate_and_wait(), conn.terminate_and_wait());
    assert_eq!(results, (true, true));
    assert_eq!(conn.job_handle.active_processes().unwrap(), 0);
}
