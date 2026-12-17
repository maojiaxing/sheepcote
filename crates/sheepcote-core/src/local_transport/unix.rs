//! POSIX Unix Domain Socket `local_transport` (`0700` runtime dir + `0600` socket + stale probe).

use super::{resolve_runtime_dir, LocalEndpointKind, LocalPeerCred};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{UnixListener, UnixStream};

/// POSIX Unix Domain Socket listener bound inside a `0700` runtime directory with `0600` socket mode.
pub struct LocalListener {
    listener: UnixListener,
    socket_path: PathBuf,
}

impl LocalListener {
    pub fn bind(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        let runtime_dir = resolve_runtime_dir(state_dir);
        Self::bind_in_dir(&runtime_dir, kind)
    }

    pub fn bind_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        ensure_private_dir(runtime_dir)?;
        let socket_path = runtime_dir.join(kind.unix_filename());
        Self::bind_path(socket_path)
    }

    pub fn bind_path(socket_path: PathBuf) -> io::Result<Self> {
        if let Some(parent) = socket_path.parent() {
            ensure_private_dir(parent)?;
        }

        // Probe existing socket before unlinking: only remove stale sockets on ConnectionRefused.
        if socket_path.exists() {
            match std::os::unix::net::UnixStream::connect(&socket_path) {
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        format!(
                            "local IPC endpoint already active: {}",
                            socket_path.display()
                        ),
                    ));
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                    ) =>
                {
                    let _ = std::fs::remove_file(&socket_path);
                }
                Err(e) => return Err(e),
            }
        }

        let listener = UnixListener::bind(&socket_path)?;
        std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))?;

        Ok(Self {
            listener,
            socket_path,
        })
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub async fn accept(&self) -> io::Result<LocalStream> {
        let (stream, _addr) = self.listener.accept().await?;
        Ok(LocalStream { inner: stream })
    }
}

impl Drop for LocalListener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

/// POSIX Unix Domain Socket client/accepted stream.
pub struct LocalStream {
    inner: UnixStream,
}

impl LocalStream {
    pub async fn connect(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        let runtime_dir = resolve_runtime_dir(state_dir);
        Self::connect_in_dir(&runtime_dir, kind).await
    }

    pub async fn connect_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        let socket_path = runtime_dir.join(kind.unix_filename());
        Self::connect_path(&socket_path).await
    }

    pub async fn connect_path(socket_path: &Path) -> io::Result<Self> {
        let stream = UnixStream::connect(socket_path).await?;
        Ok(Self { inner: stream })
    }

    /// Returns OS-kernel-verified peer credentials (`SO_PEERCRED` / `LOCAL_PEERPID`).
    pub fn peer_credentials(&self) -> io::Result<LocalPeerCred> {
        let cred = self.inner.peer_cred()?;
        Ok(LocalPeerCred {
            pid: cred.pid().and_then(|p| u32::try_from(p).ok()),
            uid: Some(cred.uid()),
        })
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

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}
