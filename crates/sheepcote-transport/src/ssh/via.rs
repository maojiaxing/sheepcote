//! `--via` external pipe transport (`wsl.exe`, `kubectl exec -i`, SSH stdio pipes, etc.).
//!
//! Starts in Plain newline-delimited JSON-RPC 2.0, sends `system.hello { framed: true }`,
//! reads the `\n`-terminated response with `BytesMut`, and losslessly upgrades remaining
//! buffered bytes + child stdio into a 9-byte framed `SessionTransport`.

use crate::SplitStreamTransport;
use anyhow::{anyhow, Context, Result};
use bytes::BytesMut;
use serde_json::json;
use sheepcote_core::local_ipc::PrefixedStream;
use sheepcote_core::ports::{SessionTransport, TransportKind};
use sheepcote_proto::methods::FeatureFlag;
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest};
use std::pin::Pin;
use std::process::Stdio;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Spawns `cmd args...`, performs the Plain -> Framed `system.hello` upgrade, and returns
/// a `TransportKind::ViaPipe` framed transport.
pub async fn spawn_via_pipe(cmd: &str, args: &[String]) -> Result<Box<dyn SessionTransport>> {
    let mut command = Command::new(cmd);
    command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);

    let mut child = command
        .spawn()
        .with_context(|| format!("failed spawning --via command `{cmd}`"))?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("missing child stdin"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("missing child stdout"))?;

    // Send Plain newline-delimited `system.hello { framed: true }` to trigger lossless upgrade.
    let hello = RpcRequest::new(
        RpcId::Number(1),
        "system.hello",
        json!({
            "client_name": "sheepcote-via-pipe",
            "protocol_generation": 1,
            "framed": true,
            "features": [
                FeatureFlag::FramedBinary,
                FeatureFlag::AutomaticInput,
                FeatureFlag::ResizeNotifications,
                FeatureFlag::LongPoll,
                FeatureFlag::Idempotency,
                FeatureFlag::ReverseTunnel,
                FeatureFlag::ExecStderrFrame
            ]
        }),
    );
    let mut line_bytes = serde_json::to_vec(&hello)?;
    line_bytes.push(b'\n');
    stdin.write_all(&line_bytes).await?;
    stdin.flush().await?;

    // Read until `\n` using BytesMut so any bytes arriving immediately after `\n` (framed mode!)
    // are preserved verbatim in the PrefixedStream!
    let mut buf = BytesMut::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let resp_line = loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            break buf.split_to(pos + 1);
        }
        let n = stdout.read(&mut tmp).await?;
        if n == 0 {
            return Err(anyhow!(
                "--via peer closed stdout before system.hello reply"
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let parsed = RpcMessage::parse_slice(resp_line.as_ref().trim_ascii())
        .map_err(|e| anyhow!("invalid --via system.hello response: {e}"))?;
    match parsed {
        RpcMessage::Response(resp) if resp.error.is_none() => {}
        RpcMessage::Response(resp) => {
            return Err(anyhow!("--via system.hello failed: {:?}", resp.error));
        }
        _ => return Err(anyhow!("unexpected non-response to --via system.hello")),
    }

    let reader = PrefixedStream::new(
        buf,
        ViaChildStdout {
            stdout,
            _child: child,
        },
    );
    let writer = ViaChildStdin { stdin };
    Ok(Box::new(SplitStreamTransport::new(
        TransportKind::ViaPipe,
        reader,
        writer,
    )))
}

struct ViaChildStdout {
    stdout: ChildStdout,
    _child: Child,
}

impl AsyncRead for ViaChildStdout {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdout).poll_read(cx, buf)
    }
}

struct ViaChildStdin {
    stdin: ChildStdin,
}

impl AsyncWrite for ViaChildStdin {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stdin).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdin).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdin).poll_shutdown(cx)
    }
}
