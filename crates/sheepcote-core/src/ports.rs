//! Dyn-compatible cross-crate port traits and transport abstractions.

use crate::config::WorkerConfig;
use crate::local_transport::LocalPeerCred;
use anyhow::Result;
use async_trait::async_trait;
use sheepcote_proto::frame::Frame;
use sheepcote_proto::methods::{EventCursor, EventEnvelope, EventScope};
pub use sheepcote_proto::methods::{NamespaceAccess, PrincipalRecord};
use sheepcote_proto::rpc::{RpcRequest, RpcResponse};
use std::time::Duration;
use tokio::sync::mpsc;

/// Transport channel kind carrying an RPC session or single HTTP call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
    Local,
    SshDirect,
    SshReverseTunnel,
    WebSocketDirect,
    WebSocketReverseTunnel,
    ViaPipe,
    HttpRpc,
}

impl TransportKind {
    #[doc(hidden)]
    #[allow(non_upper_case_globals)]
    pub const LocalIpc: Self = Self::Local;

    /// Returns true if this transport runs over a full-duplex 9-byte framed stream.
    pub fn is_framed(self) -> bool {
        !matches!(self, TransportKind::HttpRpc)
    }

    /// Returns true if this transport represents a worker outbound reverse tunnel.
    pub fn is_reverse_tunnel(self) -> bool {
        matches!(
            self,
            TransportKind::SshReverseTunnel | TransportKind::WebSocketReverseTunnel
        )
    }
}

/// Per-RPC invocation context supplied by transport adapters to `RpcDispatcher`.
#[derive(Debug, Clone)]
pub struct CallContext {
    pub principal: PrincipalRecord,
    pub transport_kind: TransportKind,
    pub is_framed: bool,
    pub max_blocking_timeout: Option<Duration>,
    pub conn_id: u64,
    /// OS-verified peer process ID for `TransportKind::Local` connections (never self-reported).
    pub peer_pid: Option<u32>,
    /// OS-verified peer user ID on Unix for `TransportKind::Local` connections.
    pub peer_uid: Option<u32>,
}

impl CallContext {
    pub fn new(principal: PrincipalRecord, transport_kind: TransportKind, conn_id: u64) -> Self {
        let is_framed = transport_kind.is_framed();
        let max_blocking_timeout = if transport_kind == TransportKind::HttpRpc {
            Some(Duration::from_secs(25))
        } else {
            None
        };
        Self {
            principal,
            transport_kind,
            is_framed,
            max_blocking_timeout,
            conn_id,
            peer_pid: None,
            peer_uid: None,
        }
    }

    pub fn with_peer_cred(mut self, pid: Option<u32>, uid: Option<u32>) -> Self {
        self.peer_pid = pid;
        self.peer_uid = uid;
        self
    }
}

/// Read half of a split full-duplex framed transport.
#[async_trait]
pub trait FrameReader: Send + 'static {
    async fn next_frame(&mut self) -> Result<Option<Frame>>;
}

/// Write half of a split full-duplex framed transport.
#[async_trait]
pub trait FrameWriter: Send + 'static {
    async fn write_frame(&mut self, frame: Frame) -> Result<()>;
    async fn flush(&mut self) -> Result<()>;
}

/// Full-duplex 9-byte framed transport accepted by `SessionAcceptor`.
pub trait SessionTransport: Send + 'static {
    fn kind(&self) -> TransportKind;
    /// Only pinned reverse tunnels or private in-process links can vouch for a controller.
    fn authenticated_cloud(&self) -> bool {
        false
    }
    /// Optional OS-verified peer credentials (populated for `TransportKind::Local`).
    fn peer_credentials(&self) -> Option<LocalPeerCred> {
        None
    }
    /// Optional pre-negotiated session feature flags (e.g. for `herdr` connections whose
    /// `hello` upgrade occurred in Plain NDJSON mode before framing began).
    fn initial_features(&self) -> Vec<sheepcote_proto::methods::FeatureFlag> {
        Vec::new()
    }
    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>);
}

/// In-memory duplex `SessionTransport` backed by bounded `tokio::sync::mpsc` channels.
///
/// Used for `Standalone` (`--with-local-worker`) and integration tests.
pub struct InMemoryTransport {
    kind: TransportKind,
    rx: mpsc::Receiver<Frame>,
    tx: mpsc::Sender<Frame>,
}

struct MpscFrameReader(mpsc::Receiver<Frame>);
struct MpscFrameWriter(mpsc::Sender<Frame>);

#[async_trait]
impl FrameReader for MpscFrameReader {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        Ok(self.0.recv().await)
    }
}

#[async_trait]
impl FrameWriter for MpscFrameWriter {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        self.0
            .send(frame)
            .await
            .map_err(|_| anyhow::anyhow!("in-memory transport peer closed"))
    }

    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

impl InMemoryTransport {
    pub fn pair(
        kind_a: TransportKind,
        kind_b: TransportKind,
        capacity: usize,
    ) -> (Box<dyn SessionTransport>, Box<dyn SessionTransport>) {
        let (tx_a, rx_b) = mpsc::channel(capacity);
        let (tx_b, rx_a) = mpsc::channel(capacity);
        (
            Box::new(Self {
                kind: kind_a,
                rx: rx_a,
                tx: tx_a,
            }),
            Box::new(Self {
                kind: kind_b,
                rx: rx_b,
                tx: tx_b,
            }),
        )
    }
}

impl SessionTransport for InMemoryTransport {
    fn authenticated_cloud(&self) -> bool {
        true
    }

    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        (
            Box::new(MpscFrameReader(self.rx)),
            Box::new(MpscFrameWriter(self.tx)),
        )
    }
}

/// Inbound RPC dispatcher implemented by `sheepcote-runtime` (used by `POST /v1/rpc` & `LocalTransport` Plain).
#[async_trait]
pub trait RpcDispatcher: Send + Sync + 'static {
    async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse;
}

/// Inbound framed session acceptor implemented by `sheepcote-runtime`.
#[async_trait]
pub trait SessionAcceptor: Send + Sync + 'static {
    async fn accept_session(
        &self,
        principal: PrincipalRecord,
        transport: Box<dyn SessionTransport>,
    );
}

/// Outbound dialer implemented by `sheepcote-transport` and injected into `sheepcote-runtime`.
#[async_trait]
pub trait TransportDialer: Send + Sync + 'static {
    async fn dial_reverse_tunnel(&self, cfg: &WorkerConfig) -> Result<Box<dyn SessionTransport>>;
    async fn spawn_via_pipe(&self, cmd: &str, args: &[String])
        -> Result<Box<dyn SessionTransport>>;
}

/// Receiver wrapper for live filtered `EventEnvelope` subscriptions (Framed + SSE).
pub type EventReceiver = mpsc::Receiver<EventEnvelope>;

/// Event subscription port implemented by `sheepcote-runtime` for HTTP SSE `/v1/events`.
#[async_trait]
pub trait EventStreamSource: Send + Sync + 'static {
    async fn subscribe_events(
        &self,
        principal: &PrincipalRecord,
        cursor: Option<EventCursor>,
        scopes: Vec<EventScope>,
    ) -> Result<EventReceiver>;
}

/// Result returned when a worker consumes a short-lived one-time enrollment token.
#[derive(Debug, Clone)]
pub struct EnrollmentResult {
    pub principal_id: String,
    pub bearer_token: String,
}

/// Authentication & enrollment port implemented by `sheepcote-runtime` and called by `sheepcote-transport`.
#[async_trait]
pub trait Authenticator: Send + Sync + 'static {
    async fn verify_ssh_pubkey(&self, fp: &str) -> Result<Option<PrincipalRecord>>;
    async fn verify_bearer_token(&self, raw: &str) -> Result<Option<PrincipalRecord>>;
    async fn verify_mtls_cert(&self, der_sha256: &str) -> Result<Option<PrincipalRecord>>;
    async fn enroll_with_token(
        &self,
        raw: &str,
        machine_id: &str,
        ssh_pubkey: &str,
    ) -> Result<EnrollmentResult>;
}

/// Snapshot returned by `HealthMetricsSource::health_status`.
#[derive(Debug, Clone)]
pub struct HealthSnapshot {
    pub ok: bool,
    pub role: String,
    pub uptime_s: u64,
    pub active_sessions: u32,
    pub active_tunnels: u32,
    pub active_terminals: u32,
}

/// Observability port for `/healthz` and `/metrics`.
pub trait HealthMetricsSource: Send + Sync + 'static {
    fn health_status(&self) -> HealthSnapshot;
    fn render_prometheus_metrics(&self) -> String;
}

/// Dynamic config reload port injected by the root CLI into `sheepcote-runtime`.
#[async_trait]
pub trait ConfigReloader: Send + Sync + 'static {
    async fn reload_from_disk(&self) -> Result<Vec<String>>;
}
