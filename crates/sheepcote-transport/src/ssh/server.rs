//! Cloud-only embedded `russh` SSH server (`:2222`).
//!
//! - Explicit `TcpListener::accept()` + `set_nodelay(true)` + `russh::server::run_stream`
//! - Persistent Ed25519 host key
//! - `sheepcote-connect` (`SshDirect`) & `sheepcote-tunnel` (`SshReverseTunnel`): byte-0 Framed
//! - `sheepcote-enroll` (`username = "enroll"` + short token password): 1-line JSON enrollment

use crate::ssh::{
    openssh_sha256_fingerprint, SUBSYSTEM_CONNECT, SUBSYSTEM_ENROLL, SUBSYSTEM_TUNNEL,
};
use crate::FramedStreamTransport;
use anyhow::{Context, Result};
use async_trait::async_trait;
use russh::server::{Auth, Handler, Msg, Session};
use russh::{Channel, ChannelId};
use serde::{Deserialize, Serialize};
use sheepcote_core::ports::{Authenticator, PrincipalRecord, SessionAcceptor, TransportKind};
use ssh_key::{LineEnding, PrivateKey};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// Maximum byte length of a single-line SSH enrollment JSON payload (anti-OOM).
const MAX_SSH_ENROLL_LINE_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
struct SshEnrollRequest {
    machine_id: String,
    ssh_pubkey: String,
}

#[derive(Debug, Serialize)]
struct SshEnrollResponse {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    principal_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bearer_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// Loads an existing Ed25519 SSH host key or generates and saves a new one.
pub fn load_or_generate_host_key(path: &Path) -> Result<PrivateKey> {
    if path.exists() {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed reading SSH host key at {}", path.display()))?;
        let key = PrivateKey::from_openssh(&raw)
            .map_err(|e| anyhow::anyhow!("invalid SSH host key at {}: {e}", path.display()))?;
        return Ok(key);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let key = PrivateKey::random(&mut rand::rngs::OsRng, ssh_key::Algorithm::Ed25519)
        .map_err(|e| anyhow::anyhow!("failed generating Ed25519 host key: {e}"))?;
    let pem = key
        .to_openssh(LineEnding::LF)
        .map_err(|e| anyhow::anyhow!("failed encoding Ed25519 host key: {e}"))?;
    std::fs::write(path, pem.as_bytes())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

/// Binds and runs the Cloud embedded `russh` server until `shutdown` signals `true`.
pub async fn serve_ssh(
    listener: TcpListener,
    host_key: PrivateKey,
    authenticator: Arc<dyn Authenticator>,
    acceptor: Arc<dyn SessionAcceptor>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut cfg = russh::server::Config {
        auth_rejection_time: std::time::Duration::from_millis(100),
        auth_rejection_time_initial: Some(std::time::Duration::from_millis(0)),
        inactivity_timeout: Some(std::time::Duration::from_secs(120)),
        ..Default::default()
    };
    cfg.keys.push(host_key);
    let cfg = Arc::new(cfg);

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
                        tracing::warn!(error = %e, "SSH accept error");
                        continue;
                    }
                };
                if let Err(e) = tcp.set_nodelay(true) {
                    tracing::debug!(error = %e, %peer, "set_nodelay failed");
                }
                let cfg_c = Arc::clone(&cfg);
                let auth_c = Arc::clone(&authenticator);
                let acc_c = Arc::clone(&acceptor);
                let mut conn_sd = shutdown.clone();
                tokio::spawn(async move {
                    let conn_fut = async move {
                        let handler = SshServerHandler {
                            peer,
                            authenticator: auth_c,
                            acceptor: acc_c,
                            authenticated_principal: None,
                            enroll_token: None,
                            channels: HashMap::new(),
                        };
                        match russh::server::run_stream(cfg_c, tcp, handler).await {
                            Ok(session) => {
                                if let Err(e) = session.await {
                                    tracing::debug!(%peer, error = %e, "SSH session ended with error");
                                }
                            }
                            Err(e) => {
                                tracing::debug!(%peer, error = %e, "SSH handshake failed");
                            }
                        }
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

/// Convenience helper returning the host key fingerprint (`SHA256:...`).
pub fn host_key_fingerprint(key: &PrivateKey) -> String {
    openssh_sha256_fingerprint(key.public_key())
}

struct SshServerHandler {
    peer: SocketAddr,
    authenticator: Arc<dyn Authenticator>,
    acceptor: Arc<dyn SessionAcceptor>,
    authenticated_principal: Option<PrincipalRecord>,
    enroll_token: Option<String>,
    channels: HashMap<ChannelId, Channel<Msg>>,
}

#[async_trait]
impl Handler for SshServerHandler {
    type Error = russh::Error;

    async fn auth_publickey(
        &mut self,
        _user: &str,
        public_key: &ssh_key::PublicKey,
    ) -> std::result::Result<Auth, Self::Error> {
        let fp = openssh_sha256_fingerprint(public_key);
        match self.authenticator.verify_ssh_pubkey(&fp).await {
            Ok(Some(principal)) => {
                self.authenticated_principal = Some(principal);
                Ok(Auth::Accept)
            }
            _ => Ok(Auth::Reject {
                proceed_with_methods: None,
            }),
        }
    }

    async fn auth_password(
        &mut self,
        user: &str,
        password: &str,
    ) -> std::result::Result<Auth, Self::Error> {
        if user == "enroll" && !password.is_empty() {
            self.enroll_token = Some(password.to_string());
            Ok(Auth::Accept)
        } else {
            Ok(Auth::Reject {
                proceed_with_methods: None,
            })
        }
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        _session: &mut Session,
    ) -> std::result::Result<bool, Self::Error> {
        self.channels.insert(channel.id(), channel);
        Ok(true)
    }

    async fn channel_close(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> std::result::Result<(), Self::Error> {
        self.channels.remove(&channel);
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        channel_id: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> std::result::Result<(), Self::Error> {
        let Some(channel) = self.channels.remove(&channel_id) else {
            let _ = session.channel_failure(channel_id);
            return Ok(());
        };

        match name {
            SUBSYSTEM_CONNECT | SUBSYSTEM_TUNNEL => {
                let Some(principal) = self.authenticated_principal.clone() else {
                    let _ = session.channel_failure(channel_id);
                    return Ok(());
                };
                let _ = session.channel_success(channel_id);
                let kind = if name == SUBSYSTEM_TUNNEL {
                    TransportKind::SshReverseTunnel
                } else {
                    TransportKind::SshDirect
                };
                let stream = channel.into_stream();
                let transport = Box::new(FramedStreamTransport::new(kind, stream));
                let acceptor = Arc::clone(&self.acceptor);
                tokio::spawn(async move {
                    acceptor.accept_session(principal, transport).await;
                });
            }
            SUBSYSTEM_ENROLL => {
                let Some(token) = self.enroll_token.take() else {
                    let _ = session.channel_failure(channel_id);
                    return Ok(());
                };
                let _ = session.channel_success(channel_id);
                let auth = Arc::clone(&self.authenticator);
                let peer = self.peer;
                tokio::spawn(async move {
                    let stream = channel.into_stream();
                    let (r, mut w) = tokio::io::split(stream);
                    let mut reader = BufReader::new(r.take((MAX_SSH_ENROLL_LINE_BYTES + 1) as u64));
                    let mut line = String::new();
                    let resp = match reader.read_line(&mut line).await {
                        Ok(0) => SshEnrollResponse {
                            ok: false,
                            principal_id: None,
                            bearer_token: None,
                            error: Some("empty enrollment request".into()),
                        },
                        Ok(_) if line.len() > MAX_SSH_ENROLL_LINE_BYTES => SshEnrollResponse {
                            ok: false,
                            principal_id: None,
                            bearer_token: None,
                            error: Some("enrollment request exceeded 64 KiB limit".into()),
                        },
                        Ok(_) => match serde_json::from_str::<SshEnrollRequest>(line.trim()) {
                            Ok(req) => match auth
                                .enroll_with_token(&token, &req.machine_id, &req.ssh_pubkey)
                                .await
                            {
                                Ok(res) => SshEnrollResponse {
                                    ok: true,
                                    principal_id: Some(res.principal_id),
                                    bearer_token: Some(res.bearer_token),
                                    error: None,
                                },
                                Err(e) => SshEnrollResponse {
                                    ok: false,
                                    principal_id: None,
                                    bearer_token: None,
                                    error: Some(e.to_string()),
                                },
                            },
                            Err(e) => SshEnrollResponse {
                                ok: false,
                                principal_id: None,
                                bearer_token: None,
                                error: Some(format!("invalid enrollment JSON: {e}")),
                            },
                        },
                        Err(e) => SshEnrollResponse {
                            ok: false,
                            principal_id: None,
                            bearer_token: None,
                            error: Some(e.to_string()),
                        },
                    };
                    if let Ok(mut bytes) = serde_json::to_vec(&resp) {
                        bytes.push(b'\n');
                        let _ = w.write_all(&bytes).await;
                        let _ = w.flush().await;
                        let _ = w.shutdown().await;
                    }
                    tracing::debug!(%peer, ok = resp.ok, "SSH enrollment completed");
                });
            }
            _ => {
                let _ = session.channel_failure(channel_id);
            }
        }
        Ok(())
    }
}
