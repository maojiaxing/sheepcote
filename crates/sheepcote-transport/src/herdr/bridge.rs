//! Bidirectional `stdin/stdout <-> herdr Socket` bridge (`sheepcote herdr-connect`)
//! and Plain NDJSON `rpc.discover` helper (`sheepcote herdr-schema`).

use anyhow::{anyhow, Context, Result};
use sheepcote_core::local_ipc::LocalIpcStream;
use std::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn connect_herdr_endpoint(socket_path: &Path) -> std::io::Result<LocalIpcStream> {
    #[cfg(unix)]
    {
        LocalIpcStream::connect_path(socket_path).await
    }
    #[cfg(windows)]
    {
        LocalIpcStream::connect_name(&socket_path.to_string_lossy()).await
    }
}

/// Transparent bidirectional byte bridge between `stdin`/`stdout` and the local `herdr` endpoint.
///
/// Designed for host `sshd` remote access (`ssh <host> hc connect` -> `sheepcote herdr-connect`).
pub async fn run_stdio_bridge(socket_path: &Path) -> Result<()> {
    let mut stream = connect_herdr_endpoint(socket_path).await.with_context(|| {
        format!(
            "failed connecting to herdr-core compat endpoint at {}",
            socket_path.display()
        )
    })?;
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let (mut r, mut w) = tokio::io::split(&mut stream);

    let c2s = tokio::io::copy(&mut stdin, &mut w);
    let s2c = tokio::io::copy(&mut r, &mut stdout);
    tokio::select! {
        res = c2s => { res?; }
        res = s2c => { res?; }
    }
    Ok(())
}

/// Queries `rpc.discover` over Plain NDJSON from a running `herdr` compat endpoint.
pub async fn query_herdr_schema(socket_path: &Path) -> Result<serde_json::Value> {
    let stream = connect_herdr_endpoint(socket_path).await.with_context(|| {
        format!(
            "failed connecting to herdr-core compat endpoint at {}",
            socket_path.display()
        )
    })?;
    let (r, mut w) = tokio::io::split(stream);
    let req = br#"{"jsonrpc":"2.0","id":1,"method":"rpc.discover","params":{}}"#;
    w.write_all(req).await?;
    w.write_all(b"\n").await?;
    w.flush().await?;

    let mut line = String::new();
    let mut reader = BufReader::new(r);
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(anyhow!(
            "herdr endpoint closed before returning rpc.discover"
        ));
    }
    let val: serde_json::Value =
        serde_json::from_str(line.trim()).context("invalid JSON response from rpc.discover")?;
    if let Some(err) = val.get("error") {
        return Err(anyhow!("rpc.discover error: {err}"));
    }
    val.get("result")
        .cloned()
        .ok_or_else(|| anyhow!("rpc.discover response missing `result`"))
}
