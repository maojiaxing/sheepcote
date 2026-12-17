//! Cross-platform OS-user-boundary local IPC (`sheepcote.sock` / `holder.sock` on Unix,
//! Named Pipes with current-user SID DACL + `reject_remote_clients` on Windows).

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[cfg(unix)]
pub use unix::{LocalListener, LocalStream};
#[cfg(windows)]
pub use windows::{LocalListener, LocalStream};

/// OS-kernel-verified peer credentials for a `LocalStream` connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalPeerCred {
    pub pid: Option<u32>,
    pub uid: Option<u32>,
}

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

/// Derives the 12-character lowercase hex `<session>` identifier from the canonicalized
/// `state_dir` path using SHA-256 (FIPS 180-4, zero external crypto crate dependencies).
pub fn session_id_for_state_dir(state_dir: &Path) -> String {
    let canonical = std::fs::canonicalize(state_dir).unwrap_or_else(|_| state_dir.to_path_buf());
    let path_str = canonical.to_string_lossy();
    let digest = sha256_bytes(path_str.as_bytes());
    let mut hex = String::with_capacity(12);
    for b in &digest[..6] {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

/// Resolves the runtime directory for sockets and `holder.lock`.
///
/// On POSIX, prefers `$XDG_RUNTIME_DIR/sheepcote-<session>` if `XDG_RUNTIME_DIR` is set
/// and valid, otherwise falls back to `<state_dir>/run`.
pub fn resolve_runtime_dir(state_dir: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
            let xdg_path = PathBuf::from(xdg);
            if !xdg_path.as_os_str().is_empty() && xdg_path.is_dir() {
                let session = session_id_for_state_dir(state_dir);
                return xdg_path.join(format!("sheepcote-{session}"));
            }
        }
    }
    state_dir.join("run")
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

/// Ensures `LocalStream` always implements `AsyncRead + AsyncWrite + Unpin + Send`.
pub fn assert_stream_traits<S: AsyncRead + AsyncWrite + Unpin + Send>() {}

/// Helper wrapper that prepends already-buffered bytes ahead of an `AsyncRead + AsyncWrite`
/// stream for lossless Plain -> Framed handoff.
pub struct PrefixedStream<S> {
    prefix: bytes::BytesMut,
    inner: S,
}

impl<S> PrefixedStream<S> {
    pub fn new(prefix: bytes::BytesMut, inner: S) -> Self {
        Self { prefix, inner }
    }

    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixedStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.prefix.is_empty() {
            let take = self.prefix.len().min(buf.remaining());
            let chunk = self.prefix.split_to(take);
            buf.put_slice(&chunk);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixedStream<S> {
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

/// Compact pure-Rust FIPS 180-4 SHA-256 (avoids pulling crypto crates into `sheepcote-core`).
fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64) * 8;
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_standard_vector() {
        let digest = sha256_bytes(b"abc");
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn session_id_is_12_lowercase_hex_chars() {
        let id = session_id_for_state_dir(Path::new("/tmp/sheepcote-test-dir"));
        assert_eq!(id.len(), 12);
        assert!(id.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')));
    }
}
