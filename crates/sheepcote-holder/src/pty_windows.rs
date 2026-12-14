//! Windows direct Win32 ConPTY + Windows Job Object backend:
//! - `CreatePseudoConsole` + `CommandLineToArgvW` inverse argument quoting
//! - `CREATE_SUSPENDED` -> `CreateJobObjectW(JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)` ->
//!   `AssignProcessToJobObject` -> `ResumeThread` (eliminating mount race)
//! - ETX `0x03` via ConPTY input pipe for interrupt
//! - `TerminateJobObject` for complete child process tree cleanup
//! - `ResizePseudoConsole` `cols ± 1` jitter for screen redraw

#![cfg(windows)]

use crate::ring::OffsetRingBuffer;
use anyhow::{anyhow, Result};
use std::collections::BTreeMap;
use std::ffi::c_void;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, Notify};
use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};
use windows_sys::Win32::System::Console::{
    ClosePseudoConsole, CreatePseudoConsole, ResizePseudoConsole, COORD, HPCON,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Pipes::CreatePipe;
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, GetExitCodeProcess,
    InitializeProcThreadAttributeList, ResumeThread, UpdateProcThreadAttribute,
    WaitForSingleObject, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
    EXTENDED_STARTUPINFO_PRESENT, INFINITE, LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION,
    PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, STARTF_USESTDHANDLES, STARTUPINFOEXW,
};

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

struct SendHandle(HANDLE);
unsafe impl Send for SendHandle {}
unsafe impl Sync for SendHandle {}

impl SendHandle {
    fn raw(&self) -> HANDLE {
        self.0
    }
}

struct SendHpcon(HPCON);
unsafe impl Send for SendHpcon {}
unsafe impl Sync for SendHpcon {}

/// Live Windows ConPTY + Job Object terminal managed by `sheepcote-holder`.
pub struct WindowsPtySession {
    pub terminal_id: String,
    pub pid: u32,
    cols: Mutex<u16>,
    rows: Mutex<u16>,
    hpcon: Mutex<SendHpcon>,
    input_write: Mutex<SendHandle>,
    job_handle: Mutex<SendHandle>,
    pub ring: Arc<Mutex<OffsetRingBuffer>>,
    pub output_notify: Arc<Notify>,
    exited: Arc<AtomicBool>,
}

impl WindowsPtySession {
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

        let mut pty_in_read: HANDLE = INVALID_HANDLE_VALUE;
        let mut pty_in_write: HANDLE = INVALID_HANDLE_VALUE;
        let mut pty_out_read: HANDLE = INVALID_HANDLE_VALUE;
        let mut pty_out_write: HANDLE = INVALID_HANDLE_VALUE;

        unsafe {
            if CreatePipe(&mut pty_in_read, &mut pty_in_write, ptr::null(), 0) == 0 {
                return Err(anyhow!("CreatePipe(in) failed: {}", GetLastError()));
            }
            if CreatePipe(&mut pty_out_read, &mut pty_out_write, ptr::null(), 0) == 0 {
                CloseHandle(pty_in_read);
                CloseHandle(pty_in_write);
                return Err(anyhow!("CreatePipe(out) failed: {}", GetLastError()));
            }
        }

        let size = COORD {
            X: cols as i16,
            Y: rows as i16,
        };
        let mut hpcon: HPCON = 0;
        let hr = unsafe { CreatePseudoConsole(size, pty_in_read, pty_out_write, 0, &mut hpcon) };
        unsafe {
            CloseHandle(pty_in_read);
            CloseHandle(pty_out_write);
        }
        if hr != 0 {
            unsafe {
                CloseHandle(pty_in_write);
                CloseHandle(pty_out_read);
            }
            return Err(anyhow!("CreatePseudoConsole failed HRESULT=0x{hr:08x}"));
        }

        // Build STARTUPINFOEXW with PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE
        let mut attr_size: usize = 0;
        unsafe {
            InitializeProcThreadAttributeList(ptr::null_mut(), 1, 0, &mut attr_size);
        }
        let mut attr_buf = vec![0u8; attr_size];
        let attr_list = attr_buf.as_mut_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST;
        unsafe {
            if InitializeProcThreadAttributeList(attr_list, 1, 0, &mut attr_size) == 0 {
                ClosePseudoConsole(hpcon);
                CloseHandle(pty_in_write);
                CloseHandle(pty_out_read);
                return Err(anyhow!(
                    "InitializeProcThreadAttributeList failed: {}",
                    GetLastError()
                ));
            }
            if UpdateProcThreadAttribute(
                attr_list,
                0,
                PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize,
                hpcon as *const c_void,
                std::mem::size_of::<HPCON>(),
                ptr::null_mut(),
                ptr::null_mut(),
            ) == 0
            {
                DeleteProcThreadAttributeList(attr_list);
                ClosePseudoConsole(hpcon);
                CloseHandle(pty_in_write);
                CloseHandle(pty_out_read);
                return Err(anyhow!(
                    "UpdateProcThreadAttribute failed: {}",
                    GetLastError()
                ));
            }
        }

        let mut si: STARTUPINFOEXW = unsafe { std::mem::zeroed() };
        si.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
        // Prevent the ConPTY child from inheriting the daemonized holder's redirected NUL stdio
        // handles (which would cause shells like `cmd.exe` to read immediate EOF and exit).
        si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        si.StartupInfo.hStdInput = INVALID_HANDLE_VALUE;
        si.StartupInfo.hStdOutput = INVALID_HANDLE_VALUE;
        si.StartupInfo.hStdError = INVALID_HANDLE_VALUE;
        si.lpAttributeList = attr_list;

        let cmdline = quote_windows_cmdline(argv);
        let mut cmdline_w: Vec<u16> = cmdline.encode_utf16().chain(Some(0)).collect();
        let cwd_w: Option<Vec<u16>> = cwd.map(|c| c.encode_utf16().chain(Some(0)).collect());
        let env_block = build_windows_env_block(env, strip_env_prefixes);

        let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
        let created = unsafe {
            CreateProcessW(
                ptr::null(),
                cmdline_w.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                0,
                EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_SUSPENDED,
                env_block.as_ptr() as *const c_void,
                cwd_w.as_ref().map_or(ptr::null(), |v| v.as_ptr()),
                &si.StartupInfo,
                &mut pi,
            )
        };
        unsafe {
            DeleteProcThreadAttributeList(attr_list);
        }
        if created == 0 {
            let err = unsafe { GetLastError() };
            unsafe {
                ClosePseudoConsole(hpcon);
                CloseHandle(pty_in_write);
                CloseHandle(pty_out_read);
            }
            return Err(anyhow!("CreateProcessW failed: {err}"));
        }

        // Bind child to a Windows Job Object BEFORE ResumeThread to eliminate mount race
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if !job.is_null() {
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const c_void,
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                AssignProcessToJobObject(job, pi.hProcess);
            }
        }
        unsafe {
            ResumeThread(pi.hThread);
            CloseHandle(pi.hThread);
        }

        let pid = pi.dwProcessId;
        let ring = Arc::new(Mutex::new(OffsetRingBuffer::new(ring_capacity)));
        let output_notify = Arc::new(Notify::new());
        let exited = Arc::new(AtomicBool::new(false));

        let session = Arc::new(Self {
            terminal_id: terminal_id.clone(),
            pid,
            cols: Mutex::new(cols),
            rows: Mutex::new(rows),
            hpcon: Mutex::new(SendHpcon(hpcon)),
            input_write: Mutex::new(SendHandle(pty_in_write)),
            job_handle: Mutex::new(SendHandle(job)),
            ring: Arc::clone(&ring),
            output_notify: Arc::clone(&output_notify),
            exited: Arc::clone(&exited),
        });

        // Reader thread
        let out_h = SendHandle(pty_out_read);
        let tid_r = terminal_id.clone();
        let ring_r = Arc::clone(&ring);
        let notify_r = Arc::clone(&output_notify);
        let tx_r = event_tx.clone();
        std::thread::Builder::new()
            .name(format!("conpty-read-{tid_r}"))
            .spawn(move || {
                let mut buf = [0u8; 16 * 1024];
                loop {
                    let mut read_bytes: u32 = 0;
                    let ok = unsafe {
                        ReadFile(
                            out_h.raw(),
                            buf.as_mut_ptr(),
                            buf.len() as u32,
                            &mut read_bytes,
                            ptr::null_mut(),
                        )
                    };
                    if ok == 0 || read_bytes == 0 {
                        break;
                    }
                    {
                        let mut r = ring_r.lock().unwrap();
                        r.push(&buf[..read_bytes as usize]);
                    }
                    notify_r.notify_waiters();
                    let _ = tx_r.send(PtyEvent::OutputAvailable {
                        terminal_id: tid_r.clone(),
                    });
                }
                unsafe {
                    CloseHandle(out_h.raw());
                }
            })?;

        // Process waiter thread
        let proc_h = SendHandle(pi.hProcess);
        let tid_w = terminal_id;
        let exited_w = Arc::clone(&exited);
        std::thread::Builder::new()
            .name(format!("conpty-wait-{tid_w}"))
            .spawn(move || {
                unsafe {
                    WaitForSingleObject(proc_h.raw(), INFINITE);
                }
                let mut code: u32 = 0;
                let ok = unsafe { GetExitCodeProcess(proc_h.raw(), &mut code) };
                unsafe {
                    CloseHandle(proc_h.raw());
                }
                exited_w.store(true, Ordering::Release);
                let _ = event_tx.send(PtyEvent::Exited {
                    terminal_id: tid_w,
                    exit_code: if ok != 0 { Some(code as i32) } else { None },
                    signal: None,
                });
            })?;

        Ok(session)
    }

    pub fn is_exited(&self) -> bool {
        self.exited.load(Ordering::Acquire)
    }

    pub fn foreground_pid(&self) -> Option<u32> {
        if self.is_exited() || self.pid == 0 {
            None
        } else {
            Some(self.pid)
        }
    }

    pub fn size(&self) -> (u16, u16) {
        (*self.cols.lock().unwrap(), *self.rows.lock().unwrap())
    }

    pub fn current_offset(&self) -> u64 {
        self.ring.lock().unwrap().write_offset()
    }

    pub fn write_input(&self, bytes: &[u8]) -> Result<()> {
        let h = self.input_write.lock().unwrap();
        let mut written: u32 = 0;
        let ok = unsafe {
            WriteFile(
                h.0,
                bytes.as_ptr(),
                bytes.len() as u32,
                &mut written,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(anyhow!("ConPTY WriteFile failed: {}", unsafe {
                GetLastError()
            }));
        }
        Ok(())
    }

    pub fn resize(
        &self,
        cols: u16,
        rows: u16,
        _pixel_width: Option<u16>,
        _pixel_height: Option<u16>,
    ) -> Result<()> {
        let c = cols.max(2);
        let r = rows.max(1);
        *self.cols.lock().unwrap() = c;
        *self.rows.lock().unwrap() = r;
        let hp = self.hpcon.lock().unwrap();
        let hr = unsafe {
            ResizePseudoConsole(
                hp.0,
                COORD {
                    X: c as i16,
                    Y: r as i16,
                },
            )
        };
        if hr != 0 {
            return Err(anyhow!("ResizePseudoConsole failed HRESULT=0x{hr:08x}"));
        }
        Ok(())
    }

    pub fn trigger_redraw(&self) -> Result<()> {
        let (cols, rows) = self.size();
        let jitter = if cols > 2 { cols - 1 } else { cols + 1 };
        let hp = self.hpcon.lock().unwrap();
        unsafe {
            let _ = ResizePseudoConsole(
                hp.0,
                COORD {
                    X: jitter as i16,
                    Y: rows as i16,
                },
            );
            let hr = ResizePseudoConsole(
                hp.0,
                COORD {
                    X: cols as i16,
                    Y: rows as i16,
                },
            );
            if hr != 0 {
                return Err(anyhow!(
                    "ResizePseudoConsole redraw failed HRESULT=0x{hr:08x}"
                ));
            }
        }
        Ok(())
    }

    pub fn send_signal(&self, sig_name: &str) -> Result<()> {
        match sig_name.to_ascii_uppercase().as_str() {
            "SIGINT" | "INT" => self.write_input(&[0x03]),
            "SIGTERM" | "TERM" | "SIGKILL" | "KILL" => self.kill_tree(),
            other => Err(anyhow!("unsupported Windows signal `{other}`")),
        }
    }

    pub fn kill_tree(&self) -> Result<()> {
        let job = self.job_handle.lock().unwrap();
        if !job.0.is_null() {
            unsafe {
                TerminateJobObject(job.0, 1);
            }
        }
        Ok(())
    }
}

impl Drop for WindowsPtySession {
    fn drop(&mut self) {
        if let Ok(hp) = self.hpcon.lock() {
            if hp.0 != 0 {
                unsafe {
                    ClosePseudoConsole(hp.0);
                }
            }
        }
        if let Ok(h) = self.input_write.lock() {
            if !h.0.is_null() && h.0 != INVALID_HANDLE_VALUE {
                unsafe {
                    CloseHandle(h.0);
                }
            }
        }
        if let Ok(j) = self.job_handle.lock() {
            if !j.0.is_null() {
                unsafe {
                    CloseHandle(j.0);
                }
            }
        }
    }
}

/// Quotes Windows command-line arguments per inverse `CommandLineToArgvW` rules.
pub fn quote_windows_cmdline(argv: &[String]) -> String {
    let mut out = String::new();
    for (idx, arg) in argv.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        if !arg.is_empty()
            && !arg
                .bytes()
                .any(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\x0b' | b'"'))
        {
            out.push_str(arg);
            continue;
        }
        out.push('"');
        let mut backslashes = 0usize;
        for ch in arg.chars() {
            if ch == '\\' {
                backslashes += 1;
            } else if ch == '"' {
                for _ in 0..(backslashes * 2 + 1) {
                    out.push('\\');
                }
                out.push('"');
                backslashes = 0;
            } else {
                for _ in 0..backslashes {
                    out.push('\\');
                }
                backslashes = 0;
                out.push(ch);
            }
        }
        for _ in 0..(backslashes * 2) {
            out.push('\\');
        }
        out.push('"');
    }
    out
}

fn build_windows_env_block(
    extra: &BTreeMap<String, String>,
    strip_prefixes: &[String],
) -> Vec<u16> {
    // Windows environment variable names are case-insensitive and `CreateProcessW` expects
    // deduplicated, case-insensitively sorted entries.
    let mut merged: BTreeMap<String, (String, String)> = BTreeMap::new();
    for (k, v) in std::env::vars() {
        if !is_stripped(&k, strip_prefixes) {
            merged.insert(k.to_ascii_uppercase(), (k, v));
        }
    }
    for (k, v) in extra {
        if !is_stripped(k, strip_prefixes) {
            merged.insert(k.to_ascii_uppercase(), (k.clone(), v.clone()));
        }
    }
    let mut wide = Vec::new();
    for (_upper, (k, v)) in merged {
        let entry = format!("{k}={v}");
        wide.extend(entry.encode_utf16());
        wide.push(0);
    }
    wide.push(0);
    wide
}

fn is_stripped(key: &str, prefixes: &[String]) -> bool {
    let upper = key.to_ascii_uppercase();
    prefixes
        .iter()
        .any(|p| key.starts_with(p.as_str()) || upper.starts_with(&p.to_ascii_uppercase()))
}
