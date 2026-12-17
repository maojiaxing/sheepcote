//! Cross-role exclusive service locks (`<service>.lock`), atomic runtime records (`<service>.json`),
//! atomic durable file replacement, and OS process identity inspection.

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Returns current Unix wall-clock timestamp in milliseconds.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Ensures `dir` exists with owner-only `0700` permissions on Unix.
pub fn ensure_private_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)
        .with_context(|| format!("failed creating directory {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

/// Atomically writes `data` to `path` via a sibling temporary file, `sync_all()`, rename,
/// and parent directory fsync on Unix.
pub fn atomic_write_bytes(path: &Path, data: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| {
        anyhow!(
            "cannot atomically write path without parent: {}",
            path.display()
        )
    })?;
    std::fs::create_dir_all(parent)
        .with_context(|| format!("failed creating parent dir {}", parent.display()))?;

    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let tmp_name = format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        ulid::Ulid::new()
    );
    let tmp_path = parent.join(tmp_name);

    {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)
            .with_context(|| format!("failed creating temp file {}", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = f.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
        f.write_all(data)
            .with_context(|| format!("failed writing temp file {}", tmp_path.display()))?;
        f.sync_all()
            .with_context(|| format!("failed syncing temp file {}", tmp_path.display()))?;
    }

    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e).with_context(|| {
            format!(
                "failed atomically replacing {} from {}",
                path.display(),
                tmp_path.display()
            )
        });
    }

    sync_dir(parent);
    Ok(())
}

/// Best-effort parent directory fsync on Unix after atomic rename or unlink.
pub fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

/// Exclusive non-inheritable OS file lock guard for `<runtime_dir>/<service>.lock`.
pub struct ServiceLockGuard {
    _file: File,
    path: PathBuf,
}

impl ServiceLockGuard {
    /// Acquires a non-blocking exclusive lock at `<runtime_dir>/<service>.lock`.
    pub fn acquire(runtime_dir: &Path, service: &str) -> Result<Self> {
        ensure_private_dir(runtime_dir)?;
        let lock_path = runtime_dir.join(format!("{service}.lock"));
        Self::acquire_path(lock_path)
    }

    /// Acquires a non-blocking exclusive lock at the exact `lock_path`.
    pub fn acquire_path(lock_path: PathBuf) -> Result<Self> {
        if let Some(parent) = lock_path.parent() {
            ensure_private_dir(parent)?;
        }
        let file = open_lock_file(&lock_path)?;
        lock_file_exclusive_nonblocking(&file, &lock_path)?;
        Ok(Self {
            _file: file,
            path: lock_path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Probes whether `<runtime_dir>/<service>.lock` is currently held by a live process
/// without leaving it locked.
pub fn is_service_lock_held(runtime_dir: &Path, service: &str) -> bool {
    let lock_path = runtime_dir.join(format!("{service}.lock"));
    is_lock_path_held(&lock_path)
}

/// Probes whether `lock_path` is currently held by another process.
pub fn is_lock_path_held(lock_path: &Path) -> bool {
    if !lock_path.exists() {
        return false;
    }
    let Ok(file) = OpenOptions::new().read(true).write(true).open(lock_path) else {
        return false;
    };
    lock_file_exclusive_nonblocking(&file, lock_path).is_err()
}

fn open_lock_file(lock_path: &Path) -> Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // O_CLOEXEC ensures child processes (PTY shells, agents, etc.) never inherit locks.
        opts.custom_flags(nix::libc::O_CLOEXEC);
        opts.mode(0o600);
    }
    opts.open(lock_path)
        .with_context(|| format!("failed opening lock file {}", lock_path.display()))
}

#[cfg(unix)]
fn lock_file_exclusive_nonblocking(file: &File, lock_path: &Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    // Ensure FD_CLOEXEC is set even if platform ignored custom_flags.
    unsafe {
        let flags = nix::libc::fcntl(fd, nix::libc::F_GETFD);
        if flags >= 0 {
            let _ = nix::libc::fcntl(fd, nix::libc::F_SETFD, flags | nix::libc::FD_CLOEXEC);
        }
    }
    let ret = unsafe { nix::libc::flock(fd, nix::libc::LOCK_EX | nix::libc::LOCK_NB) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        return Err(anyhow!(
            "lock {} is already held by another instance: {err}",
            lock_path.display()
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn lock_file_exclusive_nonblocking(file: &File, lock_path: &Path) -> Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{SetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT};
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let handle = file.as_raw_handle() as HANDLE;
    unsafe {
        let _ = SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
    }
    let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        LockFileEx(
            handle,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut ov,
        )
    };
    if ok == 0 {
        return Err(anyhow!(
            "lock {} is already held by another instance: {}",
            lock_path.display(),
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Self-published runtime record written atomically to `<runtime_dir>/<service>.json` (§3.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceRuntimeRecord {
    pub service: String,
    pub pid: u32,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os_start_ticks: Option<u64>,
    pub generation: String,
    pub version: String,
    pub managed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
}

impl ServiceRuntimeRecord {
    /// Builds a runtime record populated with the current process's OS identity.
    pub fn for_current_process(
        service: impl Into<String>,
        generation: impl Into<String>,
        version: impl Into<String>,
        managed: bool,
        supervisor_pid: Option<u32>,
        supervisor_generation: Option<String>,
        endpoint: Option<String>,
    ) -> Self {
        let pid = std::process::id();
        let exe = std::env::current_exe()
            .ok()
            .and_then(|p| std::fs::canonicalize(&p).ok().or(Some(p)))
            .map(|p| p.to_string_lossy().into_owned());
        Self {
            service: service.into(),
            pid,
            started_at_ms: now_unix_ms(),
            os_start_ticks: current_process_start_ticks(),
            generation: generation.into(),
            version: version.into(),
            managed,
            supervisor_pid,
            supervisor_generation,
            executable: exe,
            endpoint,
            uid: current_process_uid(),
        }
    }

    pub fn record_path(runtime_dir: &Path, service: &str) -> PathBuf {
        runtime_dir.join(format!("{service}.json"))
    }

    pub fn read_from(runtime_dir: &Path, service: &str) -> Result<Option<Self>> {
        let path = Self::record_path(runtime_dir, service);
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed reading runtime record {}", path.display()))?;
        let rec: Self = serde_json::from_str(&raw)
            .with_context(|| format!("failed parsing runtime record {}", path.display()))?;
        Ok(Some(rec))
    }

    pub fn write_atomic(&self, runtime_dir: &Path) -> Result<PathBuf> {
        ensure_private_dir(runtime_dir)?;
        let path = Self::record_path(runtime_dir, &self.service);
        let bytes = serde_json::to_vec(self)?;
        atomic_write_bytes(&path, &bytes)?;
        Ok(path)
    }
}

/// RAII guard that atomically writes `<runtime_dir>/<service>.json` and removes it on drop
/// ONLY if the on-disk record still belongs to this exact `generation` (§3.2).
pub struct RuntimeRecordGuard {
    path: PathBuf,
    generation: String,
    active: bool,
}

impl RuntimeRecordGuard {
    pub fn write(runtime_dir: &Path, record: &ServiceRuntimeRecord) -> Result<Self> {
        let path = record.write_atomic(runtime_dir)?;
        Ok(Self {
            path,
            generation: record.generation.clone(),
            active: true,
        })
    }

    /// Disarms automatic cleanup on drop (used when handing off in-place via `exec`).
    pub fn disarm(&mut self) {
        self.active = false;
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for RuntimeRecordGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Ok(raw) = std::fs::read_to_string(&self.path) {
            if let Ok(rec) = serde_json::from_str::<ServiceRuntimeRecord>(&raw) {
                if rec.generation == self.generation {
                    let _ = std::fs::remove_file(&self.path);
                    if let Some(parent) = self.path.parent() {
                        sync_dir(parent);
                    }
                }
            }
        }
    }
}

/// Snapshot of real OS process identity used to guard against PID reuse and spoofing (§3.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OsProcessInfo {
    pub pid: u32,
    pub alive: bool,
    pub start_ticks: Option<u64>,
    pub uid: Option<u32>,
    pub executable: Option<PathBuf>,
}

/// Returns true if `pid` is currently an active non-zombie OS process.
pub fn process_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            if let Some(rparen) = stat.rfind(')') {
                let state = stat[rparen + 1..].trim_start().chars().next();
                if matches!(state, Some('Z' | 'X' | 'x')) {
                    return false;
                }
            }
            return true;
        }
        false
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let res = unsafe { nix::libc::kill(pid as i32, 0) };
        if res == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(nix::libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        unsafe {
            let h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if h.is_null() {
                return false;
            }
            let mut code: u32 = 0;
            let ok = GetExitCodeProcess(h, &mut code);
            CloseHandle(h);
            ok != 0 && code == STILL_ACTIVE as u32
        }
    }
}

/// Returns the current process's OS start timestamp / ticks.
pub fn current_process_start_ticks() -> Option<u64> {
    inspect_os_process(std::process::id()).and_then(|i| i.start_ticks)
}

/// Returns the current effective Unix UID, or `None` on non-Unix platforms.
pub fn current_process_uid() -> Option<u32> {
    #[cfg(unix)]
    {
        Some(unsafe { nix::libc::geteuid() })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Queries OS-level process identity (`alive`, `start_ticks`, `uid`, `executable`) for `pid`.
pub fn inspect_os_process(pid: u32) -> Option<OsProcessInfo> {
    if pid == 0 {
        return None;
    }

    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let rparen = stat.rfind(')')?;
        let after = stat[rparen + 1..].trim_start();
        let mut fields = after.split_whitespace();
        let state = fields.next()?.chars().next()?;
        if matches!(state, 'Z' | 'X' | 'x') {
            return None;
        }
        // Field 3 is state (index 0 in `after`), field 22 is starttime (index 19 in `after`).
        let start_ticks = fields.nth(18).and_then(|s| s.parse::<u64>().ok());

        let uid = std::fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    let rest = line.strip_prefix("Uid:")?;
                    rest.split_whitespace().nth(1)?.parse::<u32>().ok()
                })
            });

        let executable = std::fs::read_link(format!("/proc/{pid}/exe"))
            .ok()
            .map(|p| {
                // Linux appends " (deleted)" if the binary was unlinked while running.
                let s = p.to_string_lossy();
                if let Some(stripped) = s.strip_suffix(" (deleted)") {
                    PathBuf::from(stripped)
                } else {
                    p
                }
            });

        Some(OsProcessInfo {
            pid,
            alive: true,
            start_ticks,
            uid,
            executable,
        })
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    {
        if !process_is_alive(pid) {
            return None;
        }
        // Portable POSIX fallback using `ps` for uid & start time on macOS/BSD.
        let output = std::process::Command::new("ps")
            .args(["-o", "uid=,lstart=", "-p", &pid.to_string()])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let line = String::from_utf8_lossy(&output.stdout);
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return None;
        }
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let uid = parts.next().and_then(|s| s.trim().parse::<u32>().ok());
        let lstart = parts.next().map(|s| s.trim().to_string());
        let start_ticks = lstart.map(|s| fnv1a_hash(s.as_bytes()));
        Some(OsProcessInfo {
            pid,
            alive: true,
            start_ticks,
            uid,
            executable: None,
        })
    }

    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, STILL_ACTIVE};
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, GetProcessTimes, OpenProcess, QueryFullProcessImageNameW,
            PROCESS_QUERY_LIMITED_INFORMATION,
        };
        unsafe {
            let h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if h.is_null() {
                return None;
            }
            let mut code: u32 = 0;
            let alive = GetExitCodeProcess(h, &mut code) != 0 && code == STILL_ACTIVE as u32;
            if !alive {
                CloseHandle(h);
                return None;
            }
            let mut creation = FILETIME {
                dwLowDateTime: 0,
                dwHighDateTime: 0,
            };
            let mut exit = creation;
            let mut kernel = creation;
            let mut user = creation;
            let start_ticks =
                if GetProcessTimes(h, &mut creation, &mut exit, &mut kernel, &mut user) != 0 {
                    Some(((creation.dwHighDateTime as u64) << 32) | (creation.dwLowDateTime as u64))
                } else {
                    None
                };
            let mut buf = vec![0u16; 1024];
            let mut len = buf.len() as u32;
            let executable = if QueryFullProcessImageNameW(h, 0, buf.as_mut_ptr(), &mut len) != 0 {
                Some(PathBuf::from(String::from_utf16_lossy(
                    &buf[..len as usize],
                )))
            } else {
                None
            };
            CloseHandle(h);
            Some(OsProcessInfo {
                pid,
                alive: true,
                start_ticks,
                uid: None,
                executable,
            })
        }
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn fnv1a_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Verifies that a recorded `ServiceRuntimeRecord` genuinely matches the live OS process
/// (checking PID liveness, OS process start ticks, Unix UID, and executable path when available).
pub fn verify_record_matches_os(rec: &ServiceRuntimeRecord) -> bool {
    let Some(info) = inspect_os_process(rec.pid) else {
        return false;
    };
    if !info.alive {
        return false;
    }
    if let (Some(expected_ticks), Some(actual_ticks)) = (rec.os_start_ticks, info.start_ticks) {
        if expected_ticks != actual_ticks {
            return false;
        }
    }
    if let (Some(expected_uid), Some(actual_uid)) = (rec.uid, info.uid) {
        if expected_uid != actual_uid {
            return false;
        }
    }
    if let (Some(ref expected_exe), Some(ref actual_exe)) = (&rec.executable, &info.executable) {
        let exp =
            std::fs::canonicalize(expected_exe).unwrap_or_else(|_| PathBuf::from(expected_exe));
        let act = std::fs::canonicalize(actual_exe).unwrap_or_else(|_| actual_exe.clone());
        if exp != act {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn service_lock_and_generation_checked_runtime_record() {
        let dir = TempDir::new().unwrap();
        let _lock = ServiceLockGuard::acquire(dir.path(), "worker").unwrap();
        assert!(ServiceLockGuard::acquire(dir.path(), "worker").is_err());

        let rec1 = ServiceRuntimeRecord::for_current_process(
            "worker",
            "gen-1",
            "0.2.2",
            true,
            Some(1234),
            Some("sup-1".into()),
            None,
        );
        let guard1 = RuntimeRecordGuard::write(dir.path(), &rec1).unwrap();
        assert!(verify_record_matches_os(&rec1));

        // Overwrite with gen-2; dropping guard1 MUST NOT delete gen-2's record!
        let rec2 = ServiceRuntimeRecord::for_current_process(
            "worker",
            "gen-2",
            "0.2.2",
            true,
            Some(1234),
            Some("sup-1".into()),
            None,
        );
        let guard2 = RuntimeRecordGuard::write(dir.path(), &rec2).unwrap();
        drop(guard1);
        let read_back = ServiceRuntimeRecord::read_from(dir.path(), "worker")
            .unwrap()
            .expect("gen-2 record must survive gen-1 drop");
        assert_eq!(read_back.generation, "gen-2");

        drop(guard2);
        assert!(ServiceRuntimeRecord::read_from(dir.path(), "worker")
            .unwrap()
            .is_none());
    }

    #[test]
    fn verify_record_rejects_mismatched_start_ticks_or_pid() {
        let mut rec = ServiceRuntimeRecord::for_current_process(
            "worker", "gen-1", "0.2.2", true, None, None, None,
        );
        assert!(verify_record_matches_os(&rec));

        if let Some(ticks) = rec.os_start_ticks {
            rec.os_start_ticks = Some(ticks.wrapping_add(1));
            assert!(!verify_record_matches_os(&rec));
        }
    }
}
