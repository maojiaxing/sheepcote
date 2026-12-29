//! Dual-stack transport crate (`LocalTransport`, embedded `russh`, `axum` 0.8 HTTPS/WSS/SSE, `--via`).
//!
//! Strictly depends only on `sheepcote-proto` and `sheepcote-core`.

#[cfg(feature = "server")]
pub mod herdr;
pub mod http;
#[cfg(any(feature = "ssh-client", feature = "server"))]
pub mod ssh;

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::BytesMut;
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use sheepcote_core::local_transport::{
    LocalEndpointKind, LocalListener, LocalPeerCred, LocalStream, PrefixedStream,
};
use sheepcote_core::ports::{
    CallContext, FrameReader, FrameWriter, PrincipalRecord, RpcDispatcher, SessionAcceptor,
    SessionTransport, TransportDialer, TransportKind,
};
use sheepcote_core::WorkerConfig;
use sheepcote_proto::frame::{Frame, FrameCodec};
use sheepcote_proto::methods::HelloParams;
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcMessage, RpcResponse};
use std::path::Path;
use std::sync::{Arc, Once};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{FramedRead, FramedWrite};

static RING_INIT: Once = Once::new();

/// Installs `rustls::crypto::ring::default_provider()` process-wide (idempotent).
#[allow(deprecated)]
pub fn install_ring_crypto_provider() {
    RING_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Persisted worker enrollment credentials stored at `<worker_state_dir>/node_token.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeTokenFile {
    #[serde(alias = "hub_url")]
    pub cloud_url: String,
    pub machine_id: String,
    pub principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "hub_ssh_fingerprint"
    )]
    pub cloud_ssh_fingerprint: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "hub_tls_fingerprint"
    )]
    pub cloud_tls_fingerprint: Option<String>,
}

/// Generic `SessionTransport` wrapping any `AsyncRead + AsyncWrite + Unpin + Send + 'static` stream
/// using the 9-byte `FrameCodec`.
pub struct FramedStreamTransport<S> {
    kind: TransportKind,
    authenticated_cloud: bool,
    stream: S,
    peer_cred: Option<LocalPeerCred>,
}

impl<S> FramedStreamTransport<S> {
    pub fn new(kind: TransportKind, stream: S) -> Self {
        Self {
            kind,
            stream,
            authenticated_cloud: false,
            peer_cred: None,
        }
    }

    pub fn with_peer_cred(mut self, peer_cred: Option<LocalPeerCred>) -> Self {
        self.peer_cred = peer_cred;
        self
    }
}

struct AsyncFrameReader<R> {
    framed: FramedRead<R, FrameCodec>,
}

struct AsyncFrameWriter<W> {
    framed: FramedWrite<W, FrameCodec>,
}

#[async_trait]
impl<R: AsyncRead + Unpin + Send + 'static> FrameReader for AsyncFrameReader<R> {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        match self.framed.next().await {
            Some(Ok(frame)) => Ok(Some(frame)),
            Some(Err(e)) => Err(e.into()),
            None => Ok(None),
        }
    }
}

#[async_trait]
impl<W: AsyncWrite + Unpin + Send + 'static> FrameWriter for AsyncFrameWriter<W> {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        self.framed.feed(frame).await?;
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.framed.flush().await?;
        Ok(())
    }
}

impl<S> SessionTransport for FramedStreamTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn authenticated_cloud(&self) -> bool {
        self.authenticated_cloud
    }

    fn peer_credentials(&self) -> Option<LocalPeerCred> {
        self.peer_cred
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (r, w) = tokio::io::split(self.stream);
        (
            Box::new(AsyncFrameReader {
                framed: FramedRead::new(r, FrameCodec::new()),
            }),
            Box::new(AsyncFrameWriter {
                framed: FramedWrite::new(w, FrameCodec::new()),
            }),
        )
    }
}

/// `SessionTransport` over a split `(AsyncRead, AsyncWrite)` pair (used by `ViaPipe`).
pub struct SplitStreamTransport<R, W> {
    kind: TransportKind,
    reader: R,
    writer: W,
}

impl<R, W> SplitStreamTransport<R, W> {
    pub fn new(kind: TransportKind, reader: R, writer: W) -> Self {
        Self {
            kind,
            reader,
            writer,
        }
    }
}

impl<R, W> SessionTransport for SplitStreamTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        (
            Box::new(AsyncFrameReader {
                framed: FramedRead::new(self.reader, FrameCodec::new()),
            }),
            Box::new(AsyncFrameWriter {
                framed: FramedWrite::new(self.writer, FrameCodec::new()),
            }),
        )
    }
}

#[doc(hidden)]
pub use serve_local as serve_local_ipc;

/// Starts the OS-user-boundary `LocalTransport` OpenRPC server (`sheepcote.sock` / Named Pipe).
///
/// Accepts connections in Plain newline-delimited JSON-RPC 2.0 mode with synthetic
/// `PrincipalRecord::local_admin()`. When a client sends `system.hello { framed: true }`
/// (or `FeatureFlag::FramedBinary`), writes the `\n`-terminated response and losslessly
/// hands off remaining buffered bytes + stream as `FramedStreamTransport` to `SessionAcceptor`.
pub async fn serve_local(
    state_dir: &Path,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    serve_local_kind(
        state_dir,
        LocalEndpointKind::Rpc,
        dispatcher,
        acceptor,
        shutdown,
    )
    .await
}

/// Starts `LocalTransport` for a specific role endpoint derived from `state_dir`.
pub async fn serve_local_kind(
    state_dir: &Path,
    kind: LocalEndpointKind,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let listener = LocalListener::bind(state_dir, kind)
        .with_context(|| format!("failed to bind LocalTransport in {}", state_dir.display()))?;
    serve_local_listener(listener, dispatcher, acceptor, shutdown).await
}

/// Starts `LocalTransport` directly inside `runtime_dir` for a specific `LocalEndpointKind`.
pub async fn serve_local_in_dir(
    runtime_dir: &Path,
    kind: LocalEndpointKind,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let listener = LocalListener::bind_in_dir(runtime_dir, kind).with_context(|| {
        format!(
            "failed to bind LocalTransport ({kind:?}) in {}",
            runtime_dir.display()
        )
    })?;
    serve_local_listener(listener, dispatcher, acceptor, shutdown).await
}

async fn serve_local_listener(
    listener: LocalListener,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok(stream) => {
                        let d = Arc::clone(&dispatcher);
                        let a = Arc::clone(&acceptor);
                        let mut conn_sd = shutdown.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                res = handle_local_connection(stream, d, a) => {
                                    if let Err(e) = res {
                                        tracing::debug!(error = %e, "LocalTransport connection ended");
                                    }
                                }
                                _ = conn_sd.wait_for(|&v| v) => {}
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "LocalTransport accept error");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
    Ok(())
}

async fn handle_local_connection(
    mut stream: LocalStream,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
) -> Result<()> {
    let peer_cred = stream.peer_credentials().ok();
    let principal = PrincipalRecord::local_admin();
    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    loop {
        if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
            let line = buf.split_to(nl_pos + 1);
            let trimmed = line.as_ref().trim_ascii();
            if trimmed.is_empty() {
                continue;
            }

            let msg = match RpcMessage::parse_slice(trimmed) {
                Ok(m) => m,
                Err(err) => {
                    let resp = RpcResponse::err(None, err);
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                    continue;
                }
            };

            match msg {
                RpcMessage::Request(req) => {
                    let wants_framed = if req.method == "system.hello" {
                        serde_json::from_value::<HelloParams>(sheepcote_proto::rpc::strip_meta(
                            &req.params,
                        ))
                        .map(|h| h.wants_framed())
                        .unwrap_or(false)
                    } else {
                        false
                    };

                    let mut ctx = CallContext::new(principal.clone(), TransportKind::Local, 0);
                    ctx.is_framed = false;
                    if let Some(cred) = peer_cred {
                        ctx.peer_pid = cred.pid;
                        ctx.peer_uid = cred.uid;
                    }
                    let resp = dispatcher.dispatch(&ctx, req).await;
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;

                    if wants_framed && resp.error.is_none() {
                        // Losslessly hand off remaining BytesMut prefix + LocalStream to framed mode.
                        let prefixed = PrefixedStream::new(buf, stream);
                        let transport = Box::new(
                            FramedStreamTransport::new(TransportKind::Local, prefixed)
                                .with_peer_cred(peer_cred),
                        );
                        acceptor.accept_session(principal, transport).await;
                        return Ok(());
                    }
                }
                RpcMessage::Notification(_) => {
                    // Notifications in Plain LocalTransport mode are ignored before framing upgrade.
                }
                RpcMessage::Response(_) => {
                    let resp = RpcResponse::err(
                        None,
                        RpcError::from_kind(
                            ErrorKind::InvalidParams,
                            "unexpected response on LocalTransport Plain listener",
                        ),
                    );
                    let mut out = serde_json::to_vec(&resp)?;
                    out.push(b'\n');
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                }
            }
            continue;
        }

        if buf.len() > sheepcote_proto::frame::MAX_CH0_FRAME_LEN {
            return Err(anyhow::anyhow!(
                "Plain LocalTransport line exceeded 2 MiB limit"
            ));
        }

        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

/// Default `TransportDialer` dispatching outbound SSH/WSS reverse tunnels and `--via` pipes.
#[cfg(any(feature = "websocket-client", feature = "ssh-client"))]
#[derive(Debug, Default, Clone)]
pub struct DefaultTransportDialer;

#[cfg(any(feature = "websocket-client", feature = "ssh-client"))]
#[async_trait]
impl TransportDialer for DefaultTransportDialer {
    async fn dial_reverse_tunnel(&self, cfg: &WorkerConfig) -> Result<Box<dyn SessionTransport>> {
        install_ring_crypto_provider();
        let token_path = cfg.state_dir.join("node_token.json");
        let raw = tokio::fs::read_to_string(&token_path)
            .await
            .with_context(|| format!("failed reading {}", token_path.display()))?;
        let tok: NodeTokenFile = serde_json::from_str(&raw)?;

        #[cfg(feature = "ssh-client")]
        if tok.cloud_url.starts_with("ssh://") {
            let key_path = cfg.state_dir.join("node_identity.key");
            return ssh::client::connect_ssh_tunnel(
                &tok.cloud_url,
                &tok.principal_id,
                &key_path,
                tok.cloud_ssh_fingerprint.as_deref(),
            )
            .await;
        }
        #[cfg(feature = "websocket-client")]
        if http::client::is_http_url(&tok.cloud_url) {
            let bearer = tok
                .bearer_token
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("missing bearer_token in node_token.json"))?;
            return http::client::connect_ws_tunnel(
                &tok.cloud_url,
                &tok.machine_id,
                bearer,
                tok.cloud_tls_fingerprint.as_deref(),
            )
            .await;
        }
        Err(anyhow::anyhow!(
            "unsupported cloud_url scheme: {}",
            tok.cloud_url
        ))
    }

    async fn spawn_via_pipe(
        &self,
        cmd: &str,
        args: &[String],
    ) -> Result<Box<dyn SessionTransport>> {
        #[cfg(any(feature = "ssh-client", feature = "server"))]
        {
            ssh::via::spawn_via_pipe(cmd, args).await
        }
        #[cfg(not(any(feature = "ssh-client", feature = "server")))]
        {
            let _ = (cmd, args);
            Err(anyhow::anyhow!(
                "via pipe requires ssh-client or server feature"
            ))
        }
    }
}
