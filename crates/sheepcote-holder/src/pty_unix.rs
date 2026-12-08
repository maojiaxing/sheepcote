//! POSIX PTY backend using `portable-pty`, process-group tree termination, and `TIOCSWINSZ`
//! `cols ± 1` jitter redraw (`SIGWINCH`).

#![cfg(unix)]

use crate::ring::OffsetRingBuffer;
use anyhow::{anyhow, Context, Result};
use nix::sys::signal::{killpg, Signal};
use nix::unistd::Pid;
use portable_pty::{native_pty_system, Child, CommandBuilder, MasterPty, PtySize};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, Notify};

/// Event emitted asynchronously from a PTY session to the holder IPC server.
#[derive(Debug, Clone)]
pub enum PtyEvent {
    OutputAvailable {
        terminal_id: String,
    },
    Exited {
        terminal_id: String,
        exit_code: Option<i32>,
        signal: Option<String>,
    },
}

/// Live POSIX PTY managed by `sheepcote-holder`.
pub struct UnixPtySession {
    pub terminal_id: String,
    pub pid: u32,
    cols: Mutex<u16>,
    rows: Mutex<u16>,
    pixel_width: Mutex<u16>,
    pixel_height: Mutex<u16>,
    master: Mutex<Box<dyn MasterPty + Send>>,
    writer: Mutex<Box<dyn Write + Send>>,
    child: Arc<Mutex<Option<Box<dyn Child + Send + Sync>>>>,
    pub ring: Arc<Mutex<OffsetRingBuffer>>,
    pub output_notify: Arc<Notify>,
    exited: Arc<AtomicBool>,
}

impl UnixPtySession {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        terminal_id: String,
        argv: &[String],
        cwd: Option<&str>,
        env: &BTreeMap<String, String>,
        strip_env_prefixes: &[String],
        cols: u16,
        rows: u16,
        ring_capacity: usize,
        event_tx: mpsc::UnboundedSender<PtyEvent>,
    ) -> Result<Arc<Self>> {
        if argv.is_empty() || argv[0].is_empty() {
            return Err(anyhow!("argv must not be empty"));
        }

        let pty_system = native_pty_system();
        let pair = pty_system
            .openpty(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .context("openpty failed")?;

        let mut cmd = CommandBuilder::new(&argv[0]);
        for arg in &argv[1..] {
            cmd.arg(arg);
        }
        if let Some(dir) = cwd {
            cmd.cwd(dir);
        }

        // Clear inherited env, rebuild filtered environment stripping `strip_env_prefixes`.
        cmd.env_clear();
        for (k, v) in std::env::vars() {
            if !is_stripped(&k, strip_env_prefixes) {
                cmd.env(k, v);
            }
        }
        for (k, v) in env {
            if !is_stripped(k, strip_env_prefixes) {
                cmd.env(k, v);
            }
        }
        if !env.contains_key("TERM") && std::env::var("TERM").is_err() {
            cmd.env("TERM", "xterm-256color");
        }

        let child = pair
            .slave
            .spawn_command(cmd)
            .with_context(|| format!("failed spawning PTY command `{}`", argv[0]))?;
        let pid = child.process_id().unwrap_or(0);

        let mut reader = pair
            .master
            .try_clone_reader()
            .context("try_clone_reader failed")?;
        let writer = pair.master.take_writer().context("take_writer failed")?;

        // Drop slave handle in parent so EOF propagates promptly when child exits.
        drop(pair.slave);

        let ring = Arc::new(Mutex::new(OffsetRingBuffer::new(ring_capacity)));
        let output_notify = Arc::new(Notify::new());
        let exited = Arc::new(AtomicBool::new(false));
        let child_arc = Arc::new(Mutex::new(Some(child)));

        let session = Arc::new(Self {
            terminal_id: terminal_id.clone(),
            pid,
            cols: Mutex::new(cols),
            rows: Mutex::new(rows),
            pixel_width: Mutex::new(0),
            pixel_height: Mutex::new(0),
            master: Mutex::new(pair.master),
            writer: Mutex::new(writer),
            child: Arc::clone(&child_arc),
            ring: Arc::clone(&ring),
            output_notify: Arc::clone(&output_notify),
            exited: Arc::clone(&exited),
        });

        // Dedicated non-blocking PTY stdout pump thread (NEVER blocks on slow `core`!)
        let tid_read = terminal_id.clone();
        let ring_read = Arc::clone(&ring);
        let notify_read = Arc::clone(&output_notify);
        let tx_read = event_tx.clone();
        std::thread::Builder::new()
            .name(format!("pty-read-{tid_read}"))
            .spawn(move || {
                let mut buf = [0u8; 16 * 1024];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            {
                                let mut r = ring_read.lock().unwrap();
                                r.push(&buf[..n]);
                            }
                            notify_read.notify_waiters();
                            let _ = tx_read.send(PtyEvent::OutputAvailable {
                                terminal_id: tid_read.clone(),
                            });
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
            })
            .context("failed spawning PTY reader thread")?;

        // Child waiter thread emitting Exited & reaping zombie
        let tid_wait = terminal_id;
        let exited_wait = Arc::clone(&exited);
        std::thread::Builder::new()
            .name(format!("pty-wait-{tid_wait}"))
            .spawn(move || {
                let status = {
                    let mut guard = child_arc.lock().unwrap();
                    guard.take()
                }
                .and_then(|mut c| c.wait().ok());

                exited_wait.store(true, Ordering::Release);
                let (exit_code, signal) = match status {
                    Some(st) => {
                        let desc = st.to_string();
                        if desc.contains("Terminated by ") {
                            let sig = desc
                                .split("Terminated by ")
                                .nth(1)
                                .map(|s| s.trim().to_string());
                            (None, sig)
                        } else {
                            (Some(st.exit_code() as i32), None)
                        }
                    }
                    None => (None, None),
                };
                let _ = event_tx.send(PtyEvent::Exited {
                    terminal_id: tid_wait,
                    exit_code,
                    signal,
                });
            })
            .context("failed spawning PTY waiter thread")?;

        Ok(session)
    }

    pub fn is_exited(&self) -> bool {
        self.exited.load(Ordering::Acquire)
    }

    /// Returns the current foreground process group leader PID of the PTY (`tcgetpgrp`),
    /// falling back to the spawned child PID if unavailable.
    pub fn foreground_pid(&self) -> Option<u32> {
        if self.is_exited() {
            return None;
        }
        let pgid = {
            let master = self.master.lock().unwrap();
            master.process_group_leader()
        };
        match pgid {
            Some(p) if p > 0 => Some(p as u32),
            _ if self.pid > 0 => Some(self.pid),
            _ => None,
        }
    }

    pub fn size(&self) -> (u16, u16) {
        (*self.cols.lock().unwrap(), *self.rows.lock().unwrap())
    }

    pub fn current_offset(&self) -> u64 {
        self.ring.lock().unwrap().write_offset()
    }

    pub fn write_input(&self, bytes: &[u8]) -> Result<()> {
        let mut w = self.writer.lock().unwrap();
        w.write_all(bytes)?;
        w.flush()?;
        Ok(())
    }

    pub fn resize(
        &self,
        cols: u16,
        rows: u16,
        pixel_width: Option<u16>,
        pixel_height: Option<u16>,
    ) -> Result<()> {
        let c = cols.max(2);
        let r = rows.max(1);
        *self.cols.lock().unwrap() = c;
        *self.rows.lock().unwrap() = r;
        let pw = {
            let mut g = self.pixel_width.lock().unwrap();
            if let Some(w) = pixel_width {
                *g = w;
            }
            *g
        };
        let ph = {
            let mut g = self.pixel_height.lock().unwrap();
            if let Some(h) = pixel_height {
                *g = h;
            }
            *g
        };
        let master = self.master.lock().unwrap();
        master
            .resize(PtySize {
                rows: r,
                cols: c,
                pixel_width: pw,
                pixel_height: ph,
            })
            .map_err(|e| anyhow!("PTY resize failed: {e}"))
    }

    /// Triggers platform-native full-screen redraw via `TIOCSWINSZ` `cols ± 1` jitter (`SIGWINCH`).
    pub fn trigger_redraw(&self) -> Result<()> {
        let (cols, rows) = self.size();
        let pixel_width = *self.pixel_width.lock().unwrap();
        let pixel_height = *self.pixel_height.lock().unwrap();
        let jitter = if cols > 2 { cols - 1 } else { cols + 1 };
        let master = self.master.lock().unwrap();
        let _ = master.resize(PtySize {
            rows,
            cols: jitter,
            pixel_width,
            pixel_height,
        });
        master
            .resize(PtySize {
                rows,
                cols,
                pixel_width,
                pixel_height,
            })
            .map_err(|e| anyhow!("PTY trigger_redraw failed: {e}"))
    }

    /// Sends a signal (`SIGINT`, `SIGTERM`, `SIGKILL`, etc.) to the terminal's process group.
    pub fn send_signal(&self, sig_name: &str) -> Result<()> {
        let sig = match sig_name.to_ascii_uppercase().as_str() {
            "SIGINT" | "INT" => Signal::SIGINT,
            "SIGTERM" | "TERM" => Signal::SIGTERM,
            "SIGKILL" | "KILL" => Signal::SIGKILL,
            "SIGHUP" | "HUP" => Signal::SIGHUP,
            other => return Err(anyhow!("unsupported signal `{other}`")),
        };

        // Try foreground process group first (via master.process_group_leader), then child's own PGID.
        let pgid = {
            let master = self.master.lock().unwrap();
            master.process_group_leader().unwrap_or(self.pid as i32)
        };
        if pgid > 0 {
            let _ = killpg(Pid::from_raw(pgid), sig);
        }
        if self.pid > 0 && self.pid as i32 != pgid {
            let _ = killpg(Pid::from_raw(self.pid as i32), sig);
        }
        if sig == Signal::SIGINT {
            let _ = self.write_input(&[0x03]);
        }
        Ok(())
    }

    /// Terminates the entire child process group cleanly (no orphan subprocesses left behind).
    pub fn kill_tree(&self) -> Result<()> {
        #[cfg(target_os = "linux")]
        let extra_descendants = collect_linux_descendants(self.pid);

        if self.pid > 0 {
            let pgid = Pid::from_raw(self.pid as i32);
            let _ = killpg(pgid, Signal::SIGTERM);
            std::thread::sleep(std::time::Duration::from_millis(50));
            let _ = killpg(pgid, Signal::SIGKILL);
        }
        let fg_pgid = {
            let master = self.master.lock().unwrap();
            master.process_group_leader()
        };
        if let Some(fg) = fg_pgid {
            if fg > 0 {
                let _ = killpg(Pid::from_raw(fg), Signal::SIGKILL);
            }
        }
        if let Ok(mut guard) = self.child.lock() {
            if let Some(ref mut c) = *guard {
                let _ = c.kill();
            }
        }
        #[cfg(target_os = "linux")]
        {
            for dpid in collect_linux_descendants(self.pid)
                .into_iter()
                .chain(extra_descendants)
            {
                let _ = nix::sys::signal::kill(Pid::from_raw(dpid as i32), Signal::SIGKILL);
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn collect_linux_descendants(root_pid: u32) -> Vec<u32> {
    if root_pid == 0 {
        return Vec::new();
    }
    let mut children_map: std::collections::HashMap<u32, Vec<u32>> =
        std::collections::HashMap::new();
    if let Ok(entries) = std::fs::read_dir("/proc") {
        for ent in entries.flatten() {
            let Ok(pid) = ent.file_name().to_string_lossy().parse::<u32>() else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(ent.path().join("stat")) else {
                continue;
            };
            let Some(rparen) = stat.rfind(')') else {
                continue;
            };
            let after = stat[rparen + 1..].trim_start();
            let mut parts = after.split_whitespace();
            let _state = parts.next();
            if let Some(Ok(ppid)) = parts.next().map(|s| s.parse::<u32>()) {
                children_map.entry(ppid).or_default().push(pid);
            }
        }
    }
    let mut result = Vec::new();
    let mut queue = std::collections::VecDeque::new();
    queue.push_back(root_pid);
    while let Some(cur) = queue.pop_front() {
        if let Some(kids) = children_map.get(&cur) {
            for &k in kids {
                if k != root_pid && !result.contains(&k) {
                    result.push(k);
                    queue.push_back(k);
                }
            }
        }
    }
    result
}

fn is_stripped(key: &str, prefixes: &[String]) -> bool {
    let upper = key.to_ascii_uppercase();
    prefixes
        .iter()
        .any(|p| key.starts_with(p.as_str()) || upper.starts_with(&p.to_ascii_uppercase()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pixel_dimensions_survive_resize_and_trigger_redraw() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let sess = UnixPtySession::spawn(
            "px_test".into(),
            &["sh".into(), "-c".into(), "sleep 5".into()],
            None,
            &BTreeMap::new(),
            &[],
            80,
            24,
            64 * 1024,
            tx,
        )
        .expect("spawn pty");

        sess.resize(100, 30, Some(900), Some(540))
            .expect("resize with pixels");
        {
            let master = sess.master.lock().unwrap();
            let sz = master.get_size().expect("TIOCGWINSZ");
            assert_eq!(sz.cols, 100);
            assert_eq!(sz.rows, 30);
            assert_eq!(sz.pixel_width, 900);
            assert_eq!(sz.pixel_height, 540);
        }

        // trigger_redraw jitters cols and restores exact cols/rows AND pixel dimensions!
        sess.trigger_redraw().expect("trigger_redraw");
        {
            let master = sess.master.lock().unwrap();
            let sz = master.get_size().expect("TIOCGWINSZ after redraw");
            assert_eq!(sz.cols, 100);
            assert_eq!(sz.rows, 30);
            assert_eq!(sz.pixel_width, 900);
            assert_eq!(sz.pixel_height, 540);
        }

        // Subsequent char-only resize (None pixels) preserves stored pixel dims
        sess.resize(110, 32, None, None).expect("char-only resize");
        {
            let master = sess.master.lock().unwrap();
            let sz = master.get_size().expect("TIOCGWINSZ after char resize");
            assert_eq!(sz.cols, 110);
            assert_eq!(sz.rows, 32);
            assert_eq!(sz.pixel_width, 900);
            assert_eq!(sz.pixel_height, 540);
        }

        let _ = sess.kill_tree();
    }
}
