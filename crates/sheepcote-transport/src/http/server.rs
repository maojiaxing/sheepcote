//! Cloud-only `axum` 0.8 HTTP/WS or HTTPS/WSS server driven by a `tokio-rustls` + `hyper-util`
//! accept loop (`set_nodelay(true)` + client mTLS DER leaf certificate SHA-256 extraction).

use crate::http::cert_der_sha256_hex;
use crate::http::sse::handle_sse_events;
use crate::http::websocket_adapter::AxumWebSocketTransport;
use crate::install_ring_crypto_provider;
use anyhow::{anyhow, Context, Result};
use axum::body::Bytes;
use axum::extract::{Extension, Path as AxumPath, State, WebSocketUpgrade};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HyperBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use serde::{Deserialize, Serialize};
use sheepcote_core::ports::{
    Authenticator, CallContext, EventStreamSource, HealthMetricsSource, PrincipalRecord,
    RpcDispatcher, SessionAcceptor, TransportKind,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcErrorData, RpcMessage, RpcResponse};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

/// Request extension populated from the TLS peer certificate chain (if mTLS client cert present).
#[derive(Debug, Clone, Default)]
pub struct ClientCertFingerprint(pub Option<String>);

#[derive(Clone)]
pub struct HttpAppState {
    pub dispatcher: Arc<dyn RpcDispatcher>,
    pub acceptor: Arc<dyn SessionAcceptor>,
    pub authenticator: Arc<dyn Authenticator>,
    pub events: Arc<dyn EventStreamSource>,
    pub health: Arc<dyn HealthMetricsSource>,
}

/// Loads TLS server cert/key PEMs and optional mTLS client CA PEM into a `rustls::ServerConfig`.
pub fn build_tls_server_config(
    cert_path: &Path,
    key_path: &Path,
    mtls_ca_path: Option<&Path>,
) -> Result<Arc<ServerConfig>> {
    install_ring_crypto_provider();
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let builder = ServerConfig::builder();
    let cfg = if let Some(ca_path) = mtls_ca_path {
        let ca_certs = load_certs(ca_path)?;
        let mut roots = RootCertStore::empty();
        for c in ca_certs {
            roots
                .add(c)
                .map_err(|e| anyhow!("invalid mTLS CA certificate: {e}"))?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .allow_unauthenticated()
            .build()
            .map_err(|e| anyhow!("failed building mTLS client verifier: {e}"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("failed configuring TLS server with mTLS")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("failed configuring TLS server")?
    };

    Ok(Arc::new(cfg))
}

/// Builds a `ServerConfig` directly from DER cert/key bytes (handy for tests).
pub fn build_tls_server_config_der(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    mtls_ca_ders: Option<Vec<CertificateDer<'static>>>,
) -> Result<Arc<ServerConfig>> {
    install_ring_crypto_provider();
    let builder = ServerConfig::builder();
    let cfg = if let Some(cas) = mtls_ca_ders {
        let mut roots = RootCertStore::empty();
        for c in cas {
            roots
                .add(c)
                .map_err(|e| anyhow!("invalid mTLS CA cert: {e}"))?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .allow_unauthenticated()
            .build()
            .map_err(|e| anyhow!("failed building mTLS verifier: {e}"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)?
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)?
    };
    Ok(Arc::new(cfg))
}

/// Runs the Cloud HTTPS/WSS/SSE server with explicit `set_nodelay(true)` and mTLS cert extraction.
pub async fn serve_https(
    listener: TcpListener,
    tls_config: Arc<ServerConfig>,
    state: HttpAppState,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    serve_http(listener, Some(tls_config), state, shutdown).await
}

/// Runs the same HTTP, WebSocket and SSE routes with TLS if configured, otherwise over TCP.
pub async fn serve_http(
    listener: TcpListener,
    tls_config: Option<Arc<ServerConfig>>,
    state: HttpAppState,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let tls_acceptor = tls_config.map(TlsAcceptor::from);
    let router = build_router(state);

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (tcp, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(error = %e, "HTTP accept error");
                        continue;
                    }
                };
                if let Err(e) = tcp.set_nodelay(true) {
                    tracing::debug!(error = %e, %peer, "set_nodelay failed");
                }
                let acceptor = tls_acceptor.clone();
                let app = router.clone();
                let mut conn_sd = shutdown.clone();
                tokio::spawn(async move {
                    let conn_fut = async move {
                        let Some(acceptor) = acceptor else {
                            serve_connection(tcp, app, ClientCertFingerprint::default(), peer)
                                .await;
                            return;
                        };
                        let tls_stream = match acceptor.accept(tcp).await {
                            Ok(s) => s,
                            Err(e) => {
                                tracing::debug!(%peer, error = %e, "TLS handshake failed");
                                return;
                            }
                        };

                        // Extract client leaf certificate DER SHA-256 fingerprint if mTLS was presented.
                        let client_fp = tls_stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|certs| certs.first())
                            .map(|leaf| cert_der_sha256_hex(leaf.as_ref()));
                        serve_connection(tls_stream, app, ClientCertFingerprint(client_fp), peer)
                            .await;
                    };
                    tokio::select! {
                        _ = conn_fut => {}
                        _ = conn_sd.wait_for(|&v| v) => {}
                    }
                });
            }
        }
    }
    Ok(())
}

async fn serve_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    app: Router,
    cert_ext: ClientCertFingerprint,
    peer: std::net::SocketAddr,
) {
    let svc = tower::service_fn(move |mut req: Request<Incoming>| {
        req.extensions_mut().insert(cert_ext.clone());
        let app = app.clone();
        async move { app.oneshot(req.map(axum::body::Body::new)).await }
    });
    let builder = HyperBuilder::new(TokioExecutor::new());
    if let Err(e) = builder
        .serve_connection_with_upgrades(TokioIo::new(stream), TowerToHyperService::new(svc))
        .await
    {
        tracing::debug!(%peer, error = %e, "HTTP connection ended");
    }
}

fn build_router(state: HttpAppState) -> Router {
    Router::new()
        .route("/v1/enroll", post(handle_enroll))
        .route("/v1/websocket", get(handle_ws_direct))
        .route("/v1/tunnel/{machine}", get(handle_ws_tunnel))
        .route("/v1/rpc", post(handle_http_rpc))
        .route("/v1/events", get(handle_sse_events))
        .route("/healthz", get(handle_healthz))
        .route("/metrics", get(handle_metrics))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct EnrollBody {
    token: String,
    machine_id: String,
    ssh_pubkey: String,
}

#[derive(Debug, Serialize)]
struct EnrollResponse {
    principal_id: String,
    bearer_token: String,
}

async fn handle_enroll(
    State(state): State<HttpAppState>,
    Json(body): Json<EnrollBody>,
) -> Response {
    if body.token.is_empty() || body.machine_id.is_empty() {
        let data = RpcErrorData {
            kind: ErrorKind::InvalidParams,
            hint: "token and machine_id are required".into(),
            retryable: false,
            retry_after_ms: None,
            details: None,
        };
        return (StatusCode::BAD_REQUEST, Json(data)).into_response();
    }

    match state
        .authenticator
        .enroll_with_token(&body.token, &body.machine_id, &body.ssh_pubkey)
        .await
    {
        Ok(res) => (
            StatusCode::OK,
            Json(EnrollResponse {
                principal_id: res.principal_id,
                bearer_token: res.bearer_token,
            }),
        )
            .into_response(),
        Err(e) => {
            if let Some(rpc_err) = e.downcast_ref::<RpcError>() {
                let status = match rpc_err.kind() {
                    ErrorKind::Unauthorized => StatusCode::UNAUTHORIZED,
                    ErrorKind::Forbidden => StatusCode::FORBIDDEN,
                    ErrorKind::InvalidParams => StatusCode::BAD_REQUEST,
                    _ => StatusCode::INTERNAL_SERVER_ERROR,
                };
                let data = rpc_err.data.as_deref().cloned().unwrap_or(RpcErrorData {
                    kind: rpc_err.kind(),
                    hint: rpc_err.message.clone(),
                    retryable: false,
                    retry_after_ms: None,
                    details: None,
                });
                return (status, Json(data)).into_response();
            }
            let data = RpcErrorData {
                kind: ErrorKind::Unauthorized,
                hint: e.to_string(),
                retryable: false,
                retry_after_ms: None,
                details: None,
            };
            (StatusCode::UNAUTHORIZED, Json(data)).into_response()
        }
    }
}

async fn handle_ws_direct(
    State(state): State<HttpAppState>,
    Extension(client_cert): Extension<ClientCertFingerprint>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let principal = match authenticate_http(&state, &headers, &client_cert).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let acceptor = Arc::clone(&state.acceptor);
    ws.on_upgrade(move |socket| async move {
        let transport = Box::new(AxumWebSocketTransport::new(
            TransportKind::WebSocketDirect,
            socket,
        ));
        acceptor.accept_session(principal, transport).await;
    })
}

async fn handle_ws_tunnel(
    State(state): State<HttpAppState>,
    Extension(client_cert): Extension<ClientCertFingerprint>,
    headers: HeaderMap,
    AxumPath(_machine): AxumPath<String>,
    ws: WebSocketUpgrade,
) -> Response {
    let principal = match authenticate_http(&state, &headers, &client_cert).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let acceptor = Arc::clone(&state.acceptor);
    ws.on_upgrade(move |socket| async move {
        let transport = Box::new(AxumWebSocketTransport::new(
            TransportKind::WebSocketReverseTunnel,
            socket,
        ));
        acceptor.accept_session(principal, transport).await;
    })
}

async fn handle_http_rpc(
    State(state): State<HttpAppState>,
    Extension(client_cert): Extension<ClientCertFingerprint>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let principal = match authenticate_http(&state, &headers, &client_cert).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let req = match RpcMessage::parse_slice(&body) {
        Ok(RpcMessage::Request(r)) => r,
        Ok(_) => {
            let err = RpcError::from_kind(
                ErrorKind::InvalidParams,
                "POST /v1/rpc requires a single JSON-RPC 2.0 request object with id",
            );
            return (StatusCode::BAD_REQUEST, Json(RpcResponse::err(None, err))).into_response();
        }
        Err(err) => {
            return (StatusCode::BAD_REQUEST, Json(RpcResponse::err(None, err))).into_response();
        }
    };

    let ctx = CallContext::new(principal, TransportKind::HttpRpc, 0);
    let resp = state.dispatcher.dispatch(&ctx, req).await;
    (StatusCode::OK, Json(resp)).into_response()
}

async fn handle_healthz(State(state): State<HttpAppState>) -> Response {
    let snap = state.health.health_status();
    let status = if snap.ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(serde_json::json!({
            "ok": snap.ok,
            "role": snap.role,
            "uptime_s": snap.uptime_s,
            "active_sessions": snap.active_sessions,
            "active_tunnels": snap.active_tunnels,
            "active_terminals": snap.active_terminals,
        })),
    )
        .into_response()
}

async fn handle_metrics(State(state): State<HttpAppState>) -> Response {
    let body = state.health.render_prometheus_metrics();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// Authenticates an HTTP/WSS/SSE request via `Authorization: Bearer <token>` or mTLS leaf cert.
pub(crate) async fn authenticate_http(
    state: &HttpAppState,
    headers: &HeaderMap,
    client_cert: &ClientCertFingerprint,
) -> std::result::Result<PrincipalRecord, Response> {
    if let Some(auth_val) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth_val.strip_prefix("Bearer ").map(str::trim) {
            if let Ok(Some(p)) = state.authenticator.verify_bearer_token(token).await {
                return Ok(p);
            }
        }
    }
    if let Some(ref cert_fp) = client_cert.0 {
        if let Ok(Some(p)) = state.authenticator.verify_mtls_cert(cert_fp).await {
            return Ok(p);
        }
    }
    let err = RpcError::from_kind(
        ErrorKind::Unauthorized,
        "missing or invalid Bearer token / mTLS client certificate",
    );
    Err((StatusCode::UNAUTHORIZED, Json(RpcResponse::err(None, err))).into_response())
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let f = File::open(path)
        .with_context(|| format!("failed opening TLS cert file {}", path.display()))?;
    let mut reader = BufReader::new(f);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed parsing TLS cert PEM")?;
    if certs.is_empty() {
        return Err(anyhow!("no certificates found in {}", path.display()));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let f = File::open(path)
        .with_context(|| format!("failed opening TLS private key file {}", path.display()))?;
    let mut reader = BufReader::new(f);
    rustls_pemfile::private_key(&mut reader)
        .context("failed parsing TLS private key PEM")?
        .ok_or_else(|| anyhow!("no private key found in {}", path.display()))
}
