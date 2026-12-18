//! Lightweight JSON-RPC 2.0 NDJSON framing for local Supervisor & service control IPC.
//! Zero dependency on `sheepcote-proto`.

use super::LocalStream;
use anyhow::{anyhow, Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

/// Hard single-line NDJSON message cap on local management endpoints (64 KiB).
pub const SUPERVISOR_MAX_LINE_BYTES: usize = 64 * 1024;

// Standard JSON-RPC 2.0 + application error codes (aligned with sheepcote-proto).
pub const ERR_INVALID_PARAMS: i32 = -32602;
pub const ERR_NOT_FOUND: i32 = -32001;
pub const ERR_CONFLICT: i32 = -32002;
pub const ERR_BUSY: i32 = -32006;
pub const ERR_FORBIDDEN: i32 = -32008;
pub const ERR_UNAVAILABLE: i32 = -32012;
pub const ERR_INTERNAL: i32 = -32603;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RpcId {
    Number(i64),
    String(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: RpcId,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl RpcRequest {
    pub fn new(id: RpcId, method: impl Into<String>, params: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            method: method.into(),
            params,
        }
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        if self.jsonrpc != "2.0" {
            return Err(RpcError::invalid_params("jsonrpc must be \"2.0\""));
        }
        if self.method.trim().is_empty() {
            return Err(RpcError::invalid_params("method must not be empty"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn invalid_params(msg: impl Into<String>) -> Self {
        Self::new(ERR_INVALID_PARAMS, msg)
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::new(ERR_NOT_FOUND, msg)
    }

    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::new(ERR_CONFLICT, msg)
    }

    pub fn busy(msg: impl Into<String>) -> Self {
        Self::new(ERR_BUSY, msg)
    }

    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self::new(ERR_FORBIDDEN, msg)
    }

    pub fn unavailable(msg: impl Into<String>) -> Self {
        Self::new(ERR_UNAVAILABLE, msg)
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self::new(ERR_INTERNAL, msg)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcResponse {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<RpcId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl RpcResponse {
    pub fn ok(id: RpcId, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id: Some(id),
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Option<RpcId>, error: RpcError) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Outcome of reading a bounded NDJSON line.
pub enum LineReadOutcome {
    Line(Vec<u8>),
    Eof,
    TooLarge,
}

/// Reads a single `\n`-delimited line from `reader` bounded by `max_bytes`.
pub async fn read_ndjson_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<LineReadOutcome> {
    let mut line = Vec::new();
    let mut total = 0usize;
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            if line.is_empty() {
                return Ok(LineReadOutcome::Eof);
            }
            return Ok(LineReadOutcome::Line(line));
        }
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            total += pos + 1;
            if total > max_bytes {
                reader.consume(pos + 1);
                return Ok(LineReadOutcome::TooLarge);
            }
            line.extend_from_slice(&buf[..pos]);
            reader.consume(pos + 1);
            return Ok(LineReadOutcome::Line(line));
        }
        let len = buf.len();
        total += len;
        if total > max_bytes {
            reader.consume(len);
            return Ok(LineReadOutcome::TooLarge);
        }
        line.extend_from_slice(buf);
        reader.consume(len);
    }
}

/// Writes a serialized JSON value followed by `\n` and flushes.
pub async fn write_ndjson<W: AsyncWrite + Unpin, T: Serialize>(w: &mut W, msg: &T) -> Result<()> {
    let mut out = serde_json::to_vec(msg)?;
    out.push(b'\n');
    w.write_all(&out).await?;
    w.flush().await?;
    Ok(())
}

/// Sends a single JSON-RPC 2.0 NDJSON request over a `LocalStream` endpoint in `runtime_dir`.
pub async fn call_local_rpc<P: Serialize, R: DeserializeOwned>(
    runtime_dir: &Path,
    endpoint_name: &str,
    method: &str,
    params: &P,
    timeout: Duration,
) -> Result<R> {
    let req = RpcRequest::new(RpcId::Number(1), method, serde_json::to_value(params)?);
    let mut line = serde_json::to_vec(&req)?;
    line.push(b'\n');
    if line.len() > SUPERVISOR_MAX_LINE_BYTES {
        return Err(anyhow!(
            "local RPC request `{method}` exceeds {SUPERVISOR_MAX_LINE_BYTES} byte limit"
        ));
    }

    let fut = async {
        let stream = LocalStream::connect_in_dir(runtime_dir, endpoint_name)
            .await
            .with_context(|| {
                format!(
                    "failed connecting to local endpoint `{endpoint_name}` in {}",
                    runtime_dir.display()
                )
            })?;
        let (r, mut w) = tokio::io::split(stream);
        w.write_all(&line).await?;
        w.flush().await?;

        let mut reader = BufReader::new(r);
        match read_ndjson_line(&mut reader, SUPERVISOR_MAX_LINE_BYTES).await? {
            LineReadOutcome::TooLarge => Err(anyhow!(
                "local RPC response for `{method}` exceeded {SUPERVISOR_MAX_LINE_BYTES} byte limit"
            )),
            LineReadOutcome::Eof => Err(anyhow!("EOF waiting for `{method}` response")),
            LineReadOutcome::Line(bytes) => {
                let resp: RpcResponse = serde_json::from_slice(bytes.trim_ascii())
                    .with_context(|| format!("invalid JSON-RPC response for `{method}`"))?;
                if let Some(err) = resp.error {
                    return Err(anyhow!(
                        "RPC `{method}` error ({}): {}",
                        err.code,
                        err.message
                    ));
                }
                let val = resp.result.unwrap_or(Value::Null);
                serde_json::from_value(val)
                    .with_context(|| format!("failed decoding `{method}` result"))
            }
        }
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| anyhow!("local RPC `{method}` timed out"))?
}
