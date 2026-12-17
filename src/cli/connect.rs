//! `sheepcote connect <cloud_url> --token <short_token>`, `connect --stdio` bridge, and `sheepcote rpc`.

use crate::cli::config::{active_standard_paths, default_hostname, load_config};
use anyhow::{anyhow, Context, Result};
use clap::Args;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest, RpcResponse};
use sheepcote_transport::http::client::{is_http_url, is_plain_http_url, post_enroll};
use sheepcote_transport::ssh::client::{enroll_over_ssh, load_or_generate_identity_key};
use sheepcote_transport::NodeTokenFile;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Debug, Args)]
pub struct ConnectArgs {
    /// Target Cloud URL (`ssh://`, `wss://`, `https://`, `ws://`, or `http://`)
    pub cloud_url: Option<String>,
    /// One-time short-lived enrollment token issued by Cloud
    #[arg(long)]
    pub token: Option<String>,
    /// Logical machine_id to claim (defaults to system hostname)
    #[arg(long)]
    pub machine_id: Option<String>,
    /// Expected Cloud SSH host fingerprint (`SHA256:...`) or TLS leaf cert SHA-256 hex (not for HTTP/WS)
    #[arg(long, alias = "hub-fingerprint")]
    pub cloud_fingerprint: Option<String>,
    /// Explicitly trust and pin the Cloud fingerprint on first enrollment over SSH or TLS
    #[arg(long)]
    pub trust_on_first_use: bool,
    /// Hidden: transparent bidirectional byte bridge `stdin/stdout <-> LocalTransport` (used by `--via`)
    #[arg(long, hide = true)]
    pub stdio: bool,
    /// Override worker/target state directory
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct RpcArgs {
    /// OpenRPC method name (e.g. `system.status`, `inbox.list`)
    pub method: String,
    /// Optional JSON params object (defaults to `{}`)
    pub params: Option<String>,
    /// Target state directory hosting `LocalTransport` (`sheepcote.sock` / Named Pipe)
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

pub async fn run(config_path: Option<&Path>, args: ConnectArgs) -> Result<()> {
    let cfg = load_config(config_path)?;
    let state_dir = args
        .state_dir
        .clone()
        .unwrap_or_else(|| cfg.worker.state_dir.clone());

    if args.stdio {
        return run_stdio_bridge(&state_dir).await;
    }

    let cloud_url = args.cloud_url.ok_or_else(|| {
        anyhow!("missing <cloud_url> (e.g. ssh://cloud:2222 or wss://cloud:8443)")
    })?;
    let token = args
        .token
        .ok_or_else(|| anyhow!("missing --token <short_token>"))?;
    if !cloud_url.starts_with("ssh://") && !is_http_url(&cloud_url) {
        return Err(anyhow!(
            "unsupported cloud_url `{cloud_url}`: expected ssh://, wss://, https://, ws://, or http://"
        ));
    }
    if is_plain_http_url(&cloud_url) {
        if args.cloud_fingerprint.is_some() || args.trust_on_first_use {
            return Err(anyhow!(
                "--cloud-fingerprint and --trust-on-first-use require SSH or TLS, not HTTP/WS"
            ));
        }
        eprintln!(
            "Warning: HTTP/WS is unencrypted; enrollment and bearer tokens are sent in plaintext."
        );
    } else if args.cloud_fingerprint.is_none() && !args.trust_on_first_use {
        return Err(anyhow!(
            "enrollment requires either --cloud-fingerprint <sha256> or --trust-on-first-use"
        ));
    }

    std::fs::create_dir_all(&state_dir)?;
    let machine_id = args.machine_id.unwrap_or_else(default_hostname);

    let key_path = state_dir.join("node_identity.key");
    let key = load_or_generate_identity_key(&key_path)?;
    let ssh_pubkey = key
        .public_key()
        .to_openssh()
        .map_err(|e| anyhow!("failed formatting OpenSSH public key: {e}"))?;

    let token_file = if cloud_url.starts_with("ssh://") {
        let out = enroll_over_ssh(
            &cloud_url,
            &token,
            &machine_id,
            &ssh_pubkey,
            args.cloud_fingerprint.as_deref(),
            args.trust_on_first_use,
        )
        .await?;
        NodeTokenFile {
            cloud_url: cloud_url.clone(),
            machine_id: machine_id.clone(),
            principal_id: out.principal_id,
            bearer_token: out.bearer_token,
            cloud_ssh_fingerprint: Some(out.cloud_ssh_fingerprint),
            cloud_tls_fingerprint: None,
        }
    } else {
        let out = post_enroll(
            &cloud_url,
            &token,
            &machine_id,
            &ssh_pubkey,
            args.cloud_fingerprint.as_deref(),
            args.trust_on_first_use,
        )
        .await?;
        NodeTokenFile {
            cloud_url: cloud_url.clone(),
            machine_id: machine_id.clone(),
            principal_id: out.principal_id,
            bearer_token: Some(out.bearer_token),
            cloud_ssh_fingerprint: None,
            cloud_tls_fingerprint: out.cloud_tls_fingerprint,
        }
    };

    let token_path = state_dir.join("node_token.json");
    let json = serde_json::to_string_pretty(&token_file)?;
    std::fs::write(&token_path, json.as_bytes())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600));
    }

    println!(
        "{}",
        serde_json::json!({
            "enrolled": true,
            "machine_id": token_file.machine_id,
            "principal_id": token_file.principal_id,
            "cloud_url": token_file.cloud_url,
            "token_file": token_path.display().to_string(),
        })
    );
    Ok(())
}

/// Transparent bidirectional byte bridge between `stdin`/`stdout` and `LocalTransport` (`--via` endpoint).
async fn run_stdio_bridge(state_dir: &Path) -> Result<()> {
    let local_res = LocalStream::connect(state_dir, LocalEndpointKind::WorkerRpc).await;
    let mut local = match local_res {
        Ok(s) => s,
        Err(_) => match LocalStream::connect(state_dir, LocalEndpointKind::Rpc).await {
            Ok(s) => s,
            Err(_) => {
                let paths = active_standard_paths()?;
                LocalStream::connect_in_dir(&paths.runtime_dir, LocalEndpointKind::WorkerRpc)
                    .await
                    .with_context(|| {
                        format!(
                            "failed connecting to LocalTransport endpoint for state_dir {}",
                            state_dir.display()
                        )
                    })?
            }
        },
    };
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let (mut local_r, mut local_w) = tokio::io::split(&mut local);

    let c2s = tokio::io::copy(&mut stdin, &mut local_w);
    let s2c = tokio::io::copy(&mut local_r, &mut stdout);
    tokio::select! {
        r = c2s => { r?; }
        r = s2c => { r?; }
    }
    Ok(())
}

/// Sends a single Plain newline-delimited JSON-RPC 2.0 request to `LocalTransport`.
pub async fn call_local_once(
    state_dir: &Path,
    method: &str,
    params: serde_json::Value,
) -> Result<RpcResponse> {
    let stream = match LocalStream::connect(state_dir, LocalEndpointKind::CloudRpc).await {
        Ok(s) => s,
        Err(_) => match LocalStream::connect(state_dir, LocalEndpointKind::Rpc).await {
            Ok(s) => s,
            Err(_) => {
                let paths = active_standard_paths()?;
                LocalStream::connect_in_dir(&paths.runtime_dir, LocalEndpointKind::CloudRpc)
                    .await
                    .with_context(|| {
                        format!(
                            "failed connecting to LocalTransport in {}",
                            state_dir.display()
                        )
                    })?
            }
        },
    };
    let (r, mut w) = tokio::io::split(stream);
    let req = RpcRequest::new(RpcId::Number(1), method, params);
    let mut line = serde_json::to_vec(&req)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await?;

    let mut reader = BufReader::new(r);
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).await?;
    let msg = RpcMessage::parse_slice(resp_line.trim().as_bytes())
        .map_err(|e| anyhow!("invalid JSON-RPC response: {e}"))?;
    match msg {
        RpcMessage::Response(resp) => Ok(resp),
        _ => Err(anyhow!("unexpected non-response from LocalTransport")),
    }
}

pub async fn run_rpc(config_path: Option<&Path>, args: RpcArgs) -> Result<()> {
    let cfg = load_config(config_path)?;
    let state_dir = args
        .state_dir
        .unwrap_or_else(|| cfg.cloud.state_dir.clone());
    let params: serde_json::Value = match args.params {
        Some(raw) => serde_json::from_str(&raw).context("invalid JSON params")?,
        None => serde_json::json!({}),
    };
    let resp = call_local_once(&state_dir, &args.method, params).await?;
    println!("{}", serde_json::to_string_pretty(&resp)?);
    if resp.error.is_some() {
        std::process::exit(1);
    }
    Ok(())
}
