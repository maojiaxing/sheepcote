//! Network-free, parser-free single-per-node PTY daemon (`sheepcote-holder`).
//!
//! Strictly depends ONLY on `sheepcote-proto`, `sheepcote-core`, and OS PTY primitives —
//! zero HTTP, SSH, TLS, or VT parser dependencies.

pub mod ipc_server;
#[cfg(unix)]
pub mod pty_unix;
#[cfg(windows)]
pub mod pty_windows;
pub mod ring;

use anyhow::{anyhow, Context, Result};
use sheepcote_core::local_ipc::resolve_runtime_dir;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

/// Exclusive OS file lock guard for `<runtime_dir>/holder.lock` preventing duplicate daemons.
pub struct HolderLockGuard {
    _file: File,
    path: PathBuf,
}

impl HolderLockGuard {
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        let runtime_dir = resolve_runtime_dir(state_dir);
        std::fs::create_dir_all(&runtime_dir)
            .with_context(|| format!("failed creating runtime dir {}", runtime_dir.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&runtime_dir, std::fs::Permissions::from_mode(0o700));
        }
        let lock_path = runtime_dir.join("holder.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("failed opening holder lock {}", lock_path.display()))?;

        lock_file_exclusive_nonblocking(&file)?;

        Ok(Self {
            _file: file,
            path: lock_path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(unix)]
fn lock_file_exclusive_nonblocking(file: &File) -> Result<()> {
    use nix::fcntl::{Flock, FlockArg};
    // Acquire non-blocking exclusive flock via raw libc::flock without moving File ownership
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let _ = Flock::<File>::lock; // keep nix::fcntl referenced cleanly
    let ret = unsafe { nix::libc::flock(fd, nix::libc::LOCK_EX | nix::libc::LOCK_NB) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        return Err(anyhow!(
            "holder.lock is already held by another sheepcote-holder instance: {err}"
        ));
    }
    let _ = FlockArg::LockExclusiveNonblock;
    Ok(())
}

#[cfg(windows)]
fn lock_file_exclusive_nonblocking(file: &File) -> Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as HANDLE,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut ov,
        )
    };
    if ok == 0 {
        return Err(anyhow!(
            "holder.lock is already held by another sheepcote-holder instance: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Starts the `sheepcote-holder` daemon: acquires `<runtime_dir>/holder.lock` and serves
/// `HolderIpcProto` over `LocalEndpointKind::Holder` until `shutdown` signals `true`.
pub async fn run_holder_daemon(
    state_dir: &Path,
    ring_capacity: usize,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let _lock = HolderLockGuard::acquire(state_dir)?;
    ipc_server::run_holder_ipc_server(state_dir, ring_capacity, shutdown).await
}
