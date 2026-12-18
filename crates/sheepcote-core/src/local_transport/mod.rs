//! Cross-platform OS-user-boundary local IPC (`sheepcote.sock` / `holder.sock` on Unix,
//! Named Pipes with current-user SID DACL + `reject_remote_clients` on Windows).
//!
//! Thin wrapper delegating OS transport primitives to `sheepcote-supervisor::ipc` while
//! preserving Sheepcote's `LocalEndpointKind` naming contract.

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub use sheepcote_supervisor::ipc::{
    assert_stream_traits, session_id_for_state_dir, LocalPeerCred, PrefixedStream,
};

/// Distinguishes local IPC endpoints by service role so endpoints never collide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalEndpointKind {
    /// Generic OpenRPC endpoint (`sheepcote.sock` / `\\.\pipe\sheepcote-rpc-<session>`).
    Rpc,
    /// Cloud OpenRPC endpoint (`cloud.sock` / `\\.\pipe\sheepcote-cloud-<session>`).
    CloudRpc,
    /// Worker OpenRPC endpoint (`worker.sock` / `\\.\pipe\sheepcote-worker-<session>`).
    WorkerRpc,
    /// Holder daemon endpoint (`holder.sock` / `\\.\pipe\sheepcote-holder-<session>`).
    Holder,
    /// Supervisor management endpoint (`supervisor.sock` / `\\.\pipe\sheepcote-supervisor`).
    Supervisor,
}

impl LocalEndpointKind {
    pub fn unix_filename(self) -> &'static str {
        match self {
            LocalEndpointKind::Rpc => "sheepcote.sock",
            LocalEndpointKind::CloudRpc => "cloud.sock",
            LocalEndpointKind::WorkerRpc => "worker.sock",
            LocalEndpointKind::Holder => "holder.sock",
            LocalEndpointKind::Supervisor => "supervisor.sock",
        }
    }

    pub fn windows_pipe_name(self, session: &str) -> String {
        match self {
            LocalEndpointKind::Rpc => format!(r"\\.\pipe\sheepcote-rpc-{session}"),
            LocalEndpointKind::CloudRpc => format!(r"\\.\pipe\sheepcote-cloud-{session}"),
            LocalEndpointKind::WorkerRpc => format!(r"\\.\pipe\sheepcote-worker-{session}"),
            LocalEndpointKind::Holder => format!(r"\\.\pipe\sheepcote-holder-{session}"),
            LocalEndpointKind::Supervisor => {
                if session.is_empty() {
                    r"\\.\pipe\sheepcote-supervisor".to_string()
                } else {
                    format!(r"\\.\pipe\sheepcote-supervisor-{session}")
                }
            }
        }
    }
}

/// Resolves the runtime directory for sockets and `holder.lock`.
///
/// On POSIX, prefers `$XDG_RUNTIME_DIR/sheepcote-<session>` if `XDG_RUNTIME_DIR` is set
/// and valid, otherwise falls back to `<state_dir>/run`.
pub fn resolve_runtime_dir(state_dir: &Path) -> PathBuf {
    sheepcote_supervisor::ipc::resolve_runtime_dir_for_app("sheepcote", state_dir)
}

/// Resolves the platform-specific endpoint string/path for a given `state_dir` and endpoint kind.
pub fn endpoint_address(state_dir: &Path, kind: LocalEndpointKind) -> String {
    #[cfg(unix)]
    {
        let dir = resolve_runtime_dir(state_dir);
        dir.join(kind.unix_filename()).to_string_lossy().to_string()
    }
    #[cfg(windows)]
    {
        let session = session_id_for_state_dir(state_dir);
        kind.windows_pipe_name(&session)
    }
}

/// Cross-platform local IPC listener wrapping `sheepcote_supervisor::ipc::LocalListener`.
pub struct LocalListener {
    inner: sheepcote_supervisor::ipc::LocalListener,
}

impl LocalListener {
    pub fn bind(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let runtime_dir = resolve_runtime_dir(state_dir);
            Self::bind_in_dir(&runtime_dir, kind)
        }
        #[cfg(windows)]
        {
            Self::bind_in_dir(state_dir, kind)
        }
    }

    pub fn bind_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let inner = sheepcote_supervisor::ipc::LocalListener::bind_in_dir(
                runtime_dir,
                kind.unix_filename(),
            )?;
            Ok(Self { inner })
        }
        #[cfg(windows)]
        {
            let session = session_id_for_state_dir(runtime_dir);
            let pipe_name = kind.windows_pipe_name(&session);
            Self::bind_name(pipe_name)
        }
    }

    #[cfg(unix)]
    pub fn bind_path(socket_path: PathBuf) -> io::Result<Self> {
        let inner = sheepcote_supervisor::ipc::LocalListener::bind_path(socket_path)?;
        Ok(Self { inner })
    }

    #[cfg(unix)]
    pub fn socket_path(&self) -> &Path {
        self.inner.socket_path()
    }

    #[cfg(windows)]
    pub fn bind_name(pipe_name: String) -> io::Result<Self> {
        let inner = sheepcote_supervisor::ipc::LocalListener::bind_name(pipe_name)?;
        Ok(Self { inner })
    }

    #[cfg(windows)]
    pub fn pipe_name(&self) -> &str {
        self.inner.pipe_name()
    }

    pub async fn accept(&self) -> io::Result<LocalStream> {
        let inner = self.inner.accept().await?;
        Ok(LocalStream { inner })
    }
}

/// Cross-platform local IPC stream wrapping `sheepcote_supervisor::ipc::LocalStream`.
pub struct LocalStream {
    inner: sheepcote_supervisor::ipc::LocalStream,
}

impl LocalStream {
    pub async fn connect(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let runtime_dir = resolve_runtime_dir(state_dir);
            Self::connect_in_dir(&runtime_dir, kind).await
        }
        #[cfg(windows)]
        {
            Self::connect_in_dir(state_dir, kind).await
        }
    }

    pub async fn connect_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let inner = sheepcote_supervisor::ipc::LocalStream::connect_in_dir(
                runtime_dir,
                kind.unix_filename(),
            )
            .await?;
            Ok(Self { inner })
        }
        #[cfg(windows)]
        {
            let session = session_id_for_state_dir(runtime_dir);
            let pipe_name = kind.windows_pipe_name(&session);
            Self::connect_name(&pipe_name).await
        }
    }

    #[cfg(unix)]
    pub async fn connect_path(socket_path: &Path) -> io::Result<Self> {
        let inner = sheepcote_supervisor::ipc::LocalStream::connect_path(socket_path).await?;
        Ok(Self { inner })
    }

    #[cfg(windows)]
    pub async fn connect_name(pipe_name: &str) -> io::Result<Self> {
        let inner = sheepcote_supervisor::ipc::LocalStream::connect_name(pipe_name).await?;
        Ok(Self { inner })
    }

    pub fn peer_credentials(&self) -> io::Result<LocalPeerCred> {
        self.inner.peer_credentials()
    }
}

impl AsyncRead for LocalStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for LocalStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_id_is_12_lowercase_hex_chars() {
        let id = session_id_for_state_dir(Path::new("/tmp/sheepcote-test-dir"));
        assert_eq!(id.len(), 12);
        assert!(id.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')));
    }
}
