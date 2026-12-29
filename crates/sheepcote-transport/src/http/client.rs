//! Outbound HTTP(S)/WS(S)/SSE client (`set_nodelay(true)`, custom leaf DER SHA-256 fingerprint
//! `ServerCertVerifier` or `webpki-roots`, optional mTLS client identity).

use crate::http::cert_der_sha256_hex;
use crate::http::websocket_adapter::TungsteniteWebSocketTransport;
use crate::install_ring_crypto_provider;
use anyhow::{anyhow, Context, Result};
use http::{header, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use serde::{Deserialize, Serialize};
use sheepcote_core::ports::{SessionTransport, TransportKind};
use sheepcote_proto::methods::{EventCursor, EventEnvelope, EventScope};
use sheepcote_proto::rpc::{RpcRequest, RpcResponse};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Result of `POST /v1/enroll` over HTTP(S).
#[derive(Debug, Clone)]
pub struct HttpEnrollmentOutcome {
    pub principal_id: String,
    pub bearer_token: String,
    pub cloud_tls_fingerprint: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct TlsClientAuth {
    pub certs: Vec<CertificateDer<'static>>,
    pub key: Option<Vec<u8>>, // PKCS8 DER bytes for cloning convenience
}

/// Whether the URL explicitly selects the plaintext transport.
pub fn is_plain_http_url(cloud_url: &str) -> bool {
    cloud_url.starts_with("http://") || cloud_url.starts_with("ws://")
}

/// Whether the URL selects an HTTP-based transport.
pub fn is_http_url(cloud_url: &str) -> bool {
    is_plain_http_url(cloud_url)
        || cloud_url.starts_with("https://")
        || cloud_url.starts_with("wss://")
}

/// Parses an HTTP(S) or WS(S) URL into `(host, port, host_header)`.
pub fn parse_http_target(cloud_url: &str) -> Result<(String, u16, String)> {
    let rest = cloud_url
        .strip_prefix("https://")
        .or_else(|| cloud_url.strip_prefix("wss://"))
        .or_else(|| cloud_url.strip_prefix("http://"))
        .or_else(|| cloud_url.strip_prefix("ws://"))
        .unwrap_or(cloud_url);
    let authority = rest.split('/').next().unwrap_or("").trim();
    if authority.is_empty() {
        return Err(anyhow!("empty HTTP/WSS cloud authority in `{cloud_url}`"));
    }
    if !authority.ends_with(']') {
        if let Some((host, port)) = authority.rsplit_once(':') {
            let port = port.parse().context("invalid port in cloud_url")?;
            return Ok((
                host.trim_matches(['[', ']']).to_string(),
                port,
                authority.to_string(),
            ));
        }
    }
    Ok((
        authority.trim_matches(['[', ']']).to_string(),
        8443,
        format!("{authority}:8443"),
    ))
}

/// Builds a `rustls::ClientConfig` with either fingerprint pinning / TOFU or `webpki-roots`.
pub fn build_tls_client_config(
    expected_tls_fingerprint: Option<&str>,
    trust_on_first_use: bool,
    observed_fp: Arc<Mutex<Option<String>>>,
    mtls_identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<Arc<ClientConfig>> {
    install_ring_crypto_provider();
    let builder = ClientConfig::builder();

    let cfg = if expected_tls_fingerprint.is_some() || trust_on_first_use {
        let verifier = Arc::new(PinnedCertVerifier {
            expected_sha256: expected_tls_fingerprint.map(|s| s.to_ascii_lowercase()),
            trust_on_first_use,
            observed_fp,
        });
        let b = builder
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        if let Some((certs, key)) = mtls_identity {
            b.with_client_auth_cert(certs, key)?
        } else {
            b.with_no_client_auth()
        }
    } else {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let b = builder.with_root_certificates(roots);
        if let Some((certs, key)) = mtls_identity {
            b.with_client_auth_cert(certs, key)?
        } else {
            b.with_no_client_auth()
        }
    };

    Ok(Arc::new(cfg))
}

trait HttpIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> HttpIo for T {}

type HttpStream = Box<dyn HttpIo>;

async fn connect_http(
    cloud_url: &str,
    expected_tls_fingerprint: Option<&str>,
    trust_on_first_use: bool,
    mtls_identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<(HttpStream, String, Option<String>)> {
    let plain = is_plain_http_url(cloud_url);
    if plain && (expected_tls_fingerprint.is_some() || mtls_identity.is_some()) {
        return Err(anyhow!(
            "TLS fingerprints and client certificates require https:// or wss://"
        ));
    }
    let (host, port, authority) = parse_http_target(cloud_url)?;
    let tcp = TcpStream::connect((host.as_str(), port))
        .await
        .with_context(|| format!("failed TCP connect to {host}:{port}"))?;
    tcp.set_nodelay(true)?;
    if plain {
        return Ok((Box::new(tcp), authority, None));
    }

    let observed = Arc::new(Mutex::new(None));
    let tls_cfg = build_tls_client_config(
        expected_tls_fingerprint,
        trust_on_first_use,
        Arc::clone(&observed),
        mtls_identity,
    )?;
    let connector = TlsConnector::from(tls_cfg);
    let server_name = ServerName::try_from(host.clone())
        .map_err(|_| anyhow!("invalid TLS server name `{host}`"))?;
    let tls = connector
        .connect(server_name, tcp)
        .await
        .context("TLS client handshake failed")?;

    let fp = observed.lock().unwrap().clone().or_else(|| {
        tls.get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .map(|leaf| cert_der_sha256_hex(leaf.as_ref()))
    });

    Ok((Box::new(tls), authority, fp))
}

#[derive(Serialize)]
struct EnrollReq<'a> {
    token: &'a str,
    machine_id: &'a str,
    ssh_pubkey: &'a str,
}

#[derive(Deserialize)]
struct EnrollResp {
    principal_id: String,
    bearer_token: String,
}

/// Calls `POST /v1/enroll`, with fingerprint pinning or TOFU available for HTTPS.
pub async fn post_enroll(
    cloud_url: &str,
    short_token: &str,
    machine_id: &str,
    ssh_pubkey: &str,
    expected_tls_fingerprint: Option<&str>,
    trust_on_first_use: bool,
) -> Result<HttpEnrollmentOutcome> {
    if is_plain_http_url(cloud_url) && trust_on_first_use {
        return Err(anyhow!("trust on first use requires https:// or wss://"));
    }
    let (stream, authority, fp) = connect_http(
        cloud_url,
        expected_tls_fingerprint,
        trust_on_first_use,
        None,
    )
    .await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let body = serde_json::to_vec(&EnrollReq {
        token: short_token,
        machine_id,
        ssh_pubkey,
    })?;
    let req = Request::builder()
        .method(Method::POST)
        .uri("/v1/enroll")
        .header(header::HOST, &authority)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body)))?;

    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        return Err(anyhow!(
            "HTTP enrollment failed ({status}): {}",
            String::from_utf8_lossy(&bytes)
        ));
    }
    let parsed: EnrollResp = serde_json::from_slice(&bytes)?;
    Ok(HttpEnrollmentOutcome {
        principal_id: parsed.principal_id,
        bearer_token: parsed.bearer_token,
        cloud_tls_fingerprint: fp,
    })
}

/// Executes a single JSON-RPC 2.0 request over `POST /v1/rpc`.
pub async fn post_rpc(
    cloud_url: &str,
    bearer_token: Option<&str>,
    expected_tls_fingerprint: Option<&str>,
    mtls_identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    rpc_req: &RpcRequest,
) -> Result<RpcResponse> {
    let (stream, authority, _) = connect_http(
        cloud_url,
        expected_tls_fingerprint,
        expected_tls_fingerprint.is_none(),
        mtls_identity,
    )
    .await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let body = serde_json::to_vec(rpc_req)?;
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v1/rpc")
        .header(header::HOST, &authority)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(tok) = bearer_token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = builder.body(Full::new(Bytes::from(body)))?;
    let resp = sender.send_request(req).await?;
    let bytes = resp.into_body().collect().await?.to_bytes();
    let parsed: RpcResponse = serde_json::from_slice(&bytes).with_context(|| {
        format!(
            "failed parsing POST /v1/rpc response: {}",
            String::from_utf8_lossy(&bytes)
        )
    })?;
    Ok(parsed)
}

/// Opens a direct framed WebSocket session to `/v1/websocket`.
pub async fn connect_ws_direct(
    cloud_url: &str,
    bearer_token: Option<&str>,
    expected_tls_fingerprint: Option<&str>,
    mtls_identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<Box<dyn SessionTransport>> {
    connect_ws_path(
        cloud_url,
        "/v1/websocket",
        bearer_token,
        expected_tls_fingerprint,
        mtls_identity,
        TransportKind::WebSocketDirect,
    )
    .await
}

/// Opens a Worker outbound reverse tunnel WebSocket session to `/v1/tunnel/{machine}`.
pub async fn connect_ws_tunnel(
    cloud_url: &str,
    machine_id: &str,
    bearer_token: &str,
    expected_tls_fingerprint: Option<&str>,
) -> Result<Box<dyn SessionTransport>> {
    let path = format!("/v1/tunnel/{machine_id}");
    connect_ws_path(
        cloud_url,
        &path,
        Some(bearer_token),
        expected_tls_fingerprint,
        None,
        TransportKind::WebSocketReverseTunnel,
    )
    .await
}

async fn connect_ws_path(
    cloud_url: &str,
    path: &str,
    bearer_token: Option<&str>,
    expected_tls_fingerprint: Option<&str>,
    mtls_identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    kind: TransportKind,
) -> Result<Box<dyn SessionTransport>> {
    let (stream, authority, _) = connect_http(
        cloud_url,
        expected_tls_fingerprint,
        expected_tls_fingerprint.is_none(),
        mtls_identity,
    )
    .await?;

    let scheme = if is_plain_http_url(cloud_url) {
        "ws"
    } else {
        "wss"
    };
    let ws_uri = format!("{scheme}://{authority}{path}");
    let mut req =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(ws_uri)?;
    if let Some(tok) = bearer_token {
        req.headers_mut()
            .insert(header::AUTHORIZATION, format!("Bearer {tok}").parse()?);
    }

    let (websocket_stream, _resp) = tokio_tungstenite::client_async(req, stream)
        .await
        .context("WebSocket handshake failed")?;

    let mut transport = TungsteniteWebSocketTransport::new(kind, websocket_stream);
    transport.authenticated_cloud =
        kind.is_reverse_tunnel() && scheme == "wss" && expected_tls_fingerprint.is_some();
    Ok(Box::new(transport))
}

/// Connects to `GET /v1/events` (SSE) and streams parsed `EventEnvelope` items over an mpsc channel.
pub async fn connect_sse(
    cloud_url: &str,
    bearer_token: Option<&str>,
    expected_tls_fingerprint: Option<&str>,
    cursor: Option<&EventCursor>,
    scopes: &[EventScope],
) -> Result<tokio::sync::mpsc::Receiver<EventEnvelope>> {
    let (stream, authority, _) = connect_http(
        cloud_url,
        expected_tls_fingerprint,
        expected_tls_fingerprint.is_none(),
        None,
    )
    .await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let scope_q: Vec<&str> = scopes
        .iter()
        .map(|s| match s {
            EventScope::Terminal => "terminal",
            EventScope::Agent => "agent",
            EventScope::Inbox => "inbox",
            EventScope::Store => "store",
            EventScope::Machine => "machine",
        })
        .collect();
    let uri = if scope_q.is_empty() {
        "/v1/events".to_string()
    } else {
        format!("/v1/events?scopes={}", scope_q.join(","))
    };

    let mut builder = Request::builder()
        .method(Method::GET)
        .uri(&uri)
        .header(header::HOST, &authority)
        .header(header::ACCEPT, "text/event-stream");
    if let Some(tok) = bearer_token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Some(c) = cursor {
        builder = builder.header("Last-Event-ID", c.to_sse_id());
    }

    let resp = sender
        .send_request(builder.body(Full::new(Bytes::new()))?)
        .await?;
    if !resp.status().is_success() {
        return Err(anyhow!("SSE connect failed with HTTP {}", resp.status()));
    }

    let (tx, rx) = tokio::sync::mpsc::channel(256);
    tokio::spawn(async move {
        let mut body = resp.into_body();
        let mut line_buf = String::new();
        loop {
            let next_frame = tokio::select! {
                _ = tx.closed() => return,
                frame = body.frame() => frame,
            };
            let Some(Ok(frame)) = next_frame else {
                break;
            };
            if let Ok(data) = frame.into_data() {
                line_buf.push_str(&String::from_utf8_lossy(&data));
                while let Some(pos) = line_buf.find('\n') {
                    let line = line_buf.drain(..=pos).collect::<String>();
                    let trimmed = line.trim_end_matches(['\r', '\n']);
                    if let Some(json_str) = trimmed.strip_prefix("data:") {
                        if let Ok(env) = serde_json::from_str::<EventEnvelope>(json_str.trim()) {
                            if tx.send(env).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        }
    });

    Ok(rx)
}

/// Performs a raw GET request (used for `/healthz` and `/metrics`).
pub async fn get_raw(
    cloud_url: &str,
    path: &str,
    expected_tls_fingerprint: Option<&str>,
) -> Result<(u16, String)> {
    let (stream, authority, _) = connect_http(
        cloud_url,
        expected_tls_fingerprint,
        expected_tls_fingerprint.is_none(),
        None,
    )
    .await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::HOST, &authority)
        .body(Full::new(Bytes::new()))?;
    let resp = sender.send_request(req).await?;
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await?.to_bytes();
    Ok((status, String::from_utf8_lossy(&bytes).to_string()))
}

/// Custom `rustls` certificate verifier checking leaf DER SHA-256 fingerprint (or TOFU).
#[derive(Debug)]
struct PinnedCertVerifier {
    expected_sha256: Option<String>,
    trust_on_first_use: bool,
    observed_fp: Arc<Mutex<Option<String>>>,
}

impl ServerCertVerifier for PinnedCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let actual = cert_der_sha256_hex(end_entity.as_ref());
        *self.observed_fp.lock().unwrap() = Some(actual.clone());

        if let Some(ref expected) = self.expected_sha256 {
            if actual == *expected {
                Ok(ServerCertVerified::assertion())
            } else {
                Err(rustls::Error::General(format!(
                    "cloud TLS fingerprint mismatch: expected {expected}, got {actual}"
                )))
            }
        } else if self.trust_on_first_use {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General(
                "no TLS fingerprint pinned and trust_on_first_use is false".into(),
            ))
        }
    }

    #[allow(deprecated)]
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    #[allow(deprecated)]
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    #[allow(deprecated)]
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
