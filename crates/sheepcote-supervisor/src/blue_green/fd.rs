//! Unix standard systemd `LISTEN_FDS` / `LISTEN_PID` listening socket holder for `FdHandover` (ID-5).
//!
//! Strictly implements standard `LISTEN_FDS` FD inheritance (fd `3..3+N`) — NO `SCM_RIGHTS`.
//! If Supervisor cold-crashes and loses the listening FD, `fd_handover_degraded` is set so
//! the next upgrade safely degrades to `StopThenStart`, re-binds the listener, and restores
//! zero-downtime `FdHandover`.

use anyhow::{Context, Result};
use std::net::{SocketAddr, TcpListener};

/// Holds a bound listening TCP socket whose raw FD is inherited by Blue & Green children
/// via `LISTEN_FDS=1` / `LISTEN_PID=<child_pid>` on Unix.
pub struct FdListenerHolder {
    listener: TcpListener,
    local_addr: SocketAddr,
}

impl FdListenerHolder {
    pub fn bind(public_listen: &str) -> Result<Self> {
        let listener = TcpListener::bind(public_listen).with_context(|| {
            format!("FdHandover failed binding public listener {public_listen}")
        })?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    #[cfg(unix)]
    pub fn raw_fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.listener.as_raw_fd()
    }
}

/// Child-side helper: adopts inherited `LISTEN_FDS` fd `3` into a non-blocking `std::net::TcpListener`
/// when `LISTEN_PID` matches current PID and `LISTEN_FDS >= 1` (standard systemd `sd_listen_fds`).
#[cfg(unix)]
pub fn adopt_inherited_listen_fd() -> Result<Option<TcpListener>> {
    use std::os::fd::FromRawFd;

    let Some(fds_str) = std::env::var("LISTEN_FDS").ok() else {
        return Ok(None);
    };
    let count: usize = fds_str.trim().parse().unwrap_or(0);
    if count == 0 {
        return Ok(None);
    }
    if let Ok(pid_str) = std::env::var("LISTEN_PID") {
        let expected_pid: u32 = pid_str.trim().parse().unwrap_or(0);
        if expected_pid != 0 && expected_pid != std::process::id() {
            return Ok(None);
        }
    }
    // Set FD_CLOEXEC on fd 3 after adoption so grandchildren don't inherit it.
    unsafe {
        let flags = nix::libc::fcntl(3, nix::libc::F_GETFD);
        if flags >= 0 {
            let _ = nix::libc::fcntl(3, nix::libc::F_SETFD, flags | nix::libc::FD_CLOEXEC);
        }
    }
    let listener = unsafe { TcpListener::from_raw_fd(3) };
    listener.set_nonblocking(true)?;
    Ok(Some(listener))
}
