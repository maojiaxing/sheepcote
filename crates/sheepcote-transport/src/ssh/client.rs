//! Pure-Rust outbound `russh` client (CLI direct, Worker reverse tunnel, `sheepcote-enroll`).
//!
//! Always establishes `TcpStream::connect` + `set_nodelay(true)` before `connect_stream`.

use crate::ssh::{
    openssh_sha256_fingerprint, SUBSYSTEM_CONNECT, SUBSYSTEM_ENROLL, SUBSYSTEM_TUNNEL,
};
use crate::FramedStreamTransport;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use russh::client;
use serde::{Deserialize, Serialize};
use sheepcote_core::ports::{SessionTransport, TransportKind};
use ssh_key::{LineEnding, PrivateKey};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

/// Result of one-time SSH enrollment (`sheepcote-enroll` subsystem).
#[derive(Debug, Clone)]
pub struct SshEnrollmentOutcome {
    pub principal_id: String,
    pub bearer_token: Option<String>,
    pub cloud_ssh_fingerprint: String,
}

#[derive(Serialize)]
struct SshEnrollRequest<'a> {
    machine_id: &'a str,
    ssh_pubkey: &'a str,
}

#[derive(Deserialize)]
struct SshEnrollResponse {
    ok: bool,
    principal_id: Option<String>,
    bearer_token: Option<String>,
    error: Option<String>,
}

/// Loads or creates a local Ed25519 client/node identity key (`0600` on Unix).
pub fn load_or_generate_identity_key(path: &Path) -> Result<PrivateKey> {
    if path.exists() {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed reading identity key {}", path.display()))?;
        return PrivateKey::from_openssh(&raw)
            .map_err(|e| anyhow!("invalid OpenSSH identity key: {e}"));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let key = PrivateKey::random(&mut rand::rngs::OsRng, ssh_key::Algorithm::Ed25519)
        .map_err(|e| anyhow!("failed generating Ed25519 identity key: {e}"))?;
    let pem = key
        .to_openssh(LineEnding::LF)
        .map_err(|e| anyhow!("failed encoding Ed25519 identity key: {e}"))?;
    std::fs::write(path, pem.as_bytes())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

/// Parses `ssh://host:port` into `host:port`.
pub fn parse_ssh_addr(cloud_url: &str) -> Result<String> {
    let stripped = cloud_url
        .strip_prefix("ssh://")
        .unwrap_or(cloud_url)
        .trim_end_matches('/');
    if stripped.is_empty() {
        return Err(anyhow!("empty SSH target address"));
    }
    if stripped.contains(':') {
        Ok(stripped.to_string())
    } else {
        Ok(format!("{stripped}:2222"))
    }
}

/// Opens a direct framed SSH session (`sheepcote-connect`).
pub async fn connect_ssh_direct(
    cloud_url: &str,
    user: &str,
    key: PrivateKey,
    expected_fingerprint: Option<&str>,
) -> Result<Box<dyn SessionTransport>> {
    connect_ssh_subsystem(
        cloud_url,
        user,
        key,
        expected_fingerprint,
        SUBSYSTEM_CONNECT,
        TransportKind::SshDirect,
    )
    .await
}

/// Opens a Worker outbound reverse tunnel (`sheepcote-tunnel`) using an on-disk Ed25519 key.
pub async fn connect_ssh_tunnel(
    cloud_url: &str,
    user: &str,
    key_path: &Path,
    expected_fingerprint: Option<&str>,
) -> Result<Box<dyn SessionTransport>> {
    let key = load_or_generate_identity_key(key_path)?;
    connect_ssh_subsystem(
        cloud_url,
        user,
        key,
        expected_fingerprint,
        SUBSYSTEM_TUNNEL,
        TransportKind::SshReverseTunnel,
    )
    .await
}

/// Opens a Worker outbound reverse tunnel using an in-memory `PrivateKey`.
pub async fn connect_ssh_tunnel_with_key(
    cloud_url: &str,
    user: &str,
    key: PrivateKey,
    expected_fingerprint: Option<&str>,
) -> Result<Box<dyn SessionTransport>> {
    connect_ssh_subsystem(
        cloud_url,
        user,
        key,
        expected_fingerprint,
        SUBSYSTEM_TUNNEL,
        TransportKind::SshReverseTunnel,
    )
    .await
}

async fn connect_ssh_subsystem(
    cloud_url: &str,
    user: &str,
    key: PrivateKey,
    expected_fingerprint: Option<&str>,
    subsystem: &str,
    kind: TransportKind,
) -> Result<Box<dyn SessionTransport>> {
    let addr = parse_ssh_addr(cloud_url)?;
    let tcp = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("failed TCP connect to SSH cloud {addr}"))?;
    tcp.set_nodelay(true)?;

    let seen_fp = Arc::new(Mutex::new(None));
    let handler = SshClientHandler {
        expected_fingerprint: expected_fingerprint.map(ToString::to_string),
        trust_on_first_use: expected_fingerprint.is_none(),
        observed_fingerprint: Arc::clone(&seen_fp),
    };
    let config = Arc::new(client::Config {
        inactivity_timeout: Some(std::time::Duration::from_secs(120)),
        ..Default::default()
    });

    let mut handle = client::connect_stream(config, tcp, handler)
        .await
        .context("SSH handshake failed")?;

    let key_with_alg = russh_keys::key::PrivateKeyWithHashAlg::new(Arc::new(key), None)
        .map_err(|e| anyhow!("invalid SSH key algorithm: {e}"))?;
    let authed = handle
        .authenticate_publickey(user, key_with_alg)
        .await
        .context("SSH publickey auth failed")?;
    if !authed {
        return Err(anyhow!("SSH publickey authentication rejected by cloud"));
    }

    let channel = handle
        .channel_open_session()
        .await
        .context("SSH channel_open_session failed")?;
    channel
        .request_subsystem(true, subsystem)
        .await
        .with_context(|| format!("SSH subsystem `{subsystem}` request failed"))?;

    let stream = channel.into_stream();
    // Keep SSH client handle alive by wrapping stream alongside the handle so dropping
    // the transport cleanly closes the underlying SSH session.
    let mut transport = FramedStreamTransport::new(
        kind,
        SshOwnedStream {
            stream,
            _handle: handle,
        },
    );
    transport.authenticated_cloud = kind.is_reverse_tunnel() && expected_fingerprint.is_some();
    Ok(Box::new(transport))
}

/// Performs one-time SSH enrollment (`username = "enroll"`, password = `<short_token>`,
/// subsystem = `sheepcote-enroll`).
pub async fn enroll_over_ssh(
    cloud_url: &str,
    short_token: &str,
    machine_id: &str,
    ssh_pubkey_openssh: &str,
    expected_fingerprint: Option<&str>,
    trust_on_first_use: bool,
) -> Result<SshEnrollmentOutcome> {
    if expected_fingerprint.is_none() && !trust_on_first_use {
        return Err(anyhow!(
            "SSH enrollment requires either --cloud-fingerprint or --trust-on-first-use"
        ));
    }

    let addr = parse_ssh_addr(cloud_url)?;
    let tcp = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("failed TCP connect to SSH cloud {addr}"))?;
    tcp.set_nodelay(true)?;

    let observed = Arc::new(Mutex::new(None));
    let handler = SshClientHandler {
        expected_fingerprint: expected_fingerprint.map(ToString::to_string),
        trust_on_first_use,
        observed_fingerprint: Arc::clone(&observed),
    };
    let config = Arc::new(client::Config::default());
    let mut handle = client::connect_stream(config, tcp, handler)
        .await
        .context("SSH enrollment handshake failed")?;

    let authed = handle
        .authenticate_password("enroll", short_token)
        .await
        .context("SSH enrollment auth failed")?;
    if !authed {
        return Err(anyhow!("SSH enrollment password authentication rejected"));
    }

    let channel = handle.channel_open_session().await?;
    channel.request_subsystem(true, SUBSYSTEM_ENROLL).await?;

    let stream = channel.into_stream();
    let (r, mut w) = tokio::io::split(stream);
    let mut payload = serde_json::to_vec(&SshEnrollRequest {
        machine_id,
        ssh_pubkey: ssh_pubkey_openssh,
    })?;
    payload.push(b'\n');
    w.write_all(&payload).await?;
    w.flush().await?;

    let mut reader = BufReader::new(r);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let resp: SshEnrollResponse = serde_json::from_str(line.trim())
        .with_context(|| format!("invalid SSH enroll response: {line}"))?;

    if !resp.ok {
        return Err(anyhow!(
            "SSH enrollment rejected: {}",
            resp.error.unwrap_or_else(|| "unknown error".into())
        ));
    }

    let fp = observed
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| anyhow!("missing server host fingerprint"))?;

    Ok(SshEnrollmentOutcome {
        principal_id: resp
            .principal_id
            .ok_or_else(|| anyhow!("missing principal_id in enroll response"))?,
        bearer_token: resp.bearer_token,
        cloud_ssh_fingerprint: fp,
    })
}

struct SshClientHandler {
    expected_fingerprint: Option<String>,
    trust_on_first_use: bool,
    observed_fingerprint: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl client::Handler for SshClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &ssh_key::PublicKey,
    ) -> std::result::Result<bool, Self::Error> {
        let actual = openssh_sha256_fingerprint(server_public_key);
        *self.observed_fingerprint.lock().unwrap() = Some(actual.clone());
        if let Some(ref expected) = self.expected_fingerprint {
            Ok(actual == *expected)
        } else {
            Ok(self.trust_on_first_use)
        }
    }
}

/// Combines a `russh::ChannelStream` with its owning `client::Handle` so the SSH connection
/// stays open for the lifetime of the `SessionTransport`.
struct SshOwnedStream {
    stream: russh::ChannelStream<russh::client::Msg>,
    _handle: client::Handle<SshClientHandler>,
}

impl tokio::io::AsyncRead for SshOwnedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for SshOwnedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
