//! Local JSON-RPC 2.0 NDJSON client for the single-machine Supervisor (`supervisor.sock` / Named Pipe).
//!
//! Available under both `worker` and `supervisor` Cargo features so Worker can invoke
//! `holder.ensure` without compiling the Supervisor daemon (§1.1).

use crate::supervisor::{
    HolderEnsureParams, HolderEnsureResult, ManagedService, OperationAcceptedResult,
    ServiceActionParams, ServiceStatusReport, ShutdownIntent, SupervisorRestartParams,
    SupervisorStatusResult, SupervisorStopParams, UpdateCheckParams, UpdateRollbackParams,
    UpdateStartParams, UpdateStatusResult, SUPERVISOR_MAX_LINE_BYTES,
};
use anyhow::{anyhow, Context, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use sheepcote_proto::rpc::{RpcId, RpcMessage, RpcRequest};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Client communicating with the local Supervisor over `LocalTransport` (NDJSON, <= 64 KiB).
#[derive(Debug, Clone)]
pub struct SupervisorClient {
    runtime_dir: PathBuf,
    timeout: Duration,
}

impl SupervisorClient {
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir,
            timeout: Duration::from_secs(30),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    /// Sends a single JSON-RPC 2.0 NDJSON request to the local Supervisor and parses the result.
    pub async fn call<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<R> {
        let params_val = serde_json::to_value(params)?;
        let req = RpcRequest::new(RpcId::Number(1), method, params_val);
        let mut line = serde_json::to_vec(&req)?;
        line.push(b'\n');
        if line.len() > SUPERVISOR_MAX_LINE_BYTES {
            return Err(anyhow!(
                "supervisor request `{method}` exceeds {} byte limit",
                SUPERVISOR_MAX_LINE_BYTES
            ));
        }

        let fut = async {
            let stream =
                LocalStream::connect_in_dir(&self.runtime_dir, LocalEndpointKind::Supervisor)
                    .await
                    .with_context(|| {
                        format!(
                            "failed connecting to Supervisor endpoint in {}",
                            self.runtime_dir.display()
                        )
                    })?;
            let (r, mut w) = tokio::io::split(stream);
            w.write_all(&line).await?;
            w.flush().await?;

            let mut reader = BufReader::new(r);
            let mut resp_bytes = Vec::new();
            let mut total = 0usize;
            loop {
                let buf = reader.fill_buf().await?;
                if buf.is_empty() {
                    break;
                }
                if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    total += pos + 1;
                    if total > SUPERVISOR_MAX_LINE_BYTES {
                        return Err(anyhow!(
                            "supervisor response exceeded {} byte limit",
                            SUPERVISOR_MAX_LINE_BYTES
                        ));
                    }
                    resp_bytes.extend_from_slice(&buf[..pos]);
                    reader.consume(pos + 1);
                    break;
                }
                let len = buf.len();
                total += len;
                if total > SUPERVISOR_MAX_LINE_BYTES {
                    return Err(anyhow!(
                        "supervisor response exceeded {} byte limit",
                        SUPERVISOR_MAX_LINE_BYTES
                    ));
                }
                resp_bytes.extend_from_slice(buf);
                reader.consume(len);
            }

            if resp_bytes.is_empty() {
                return Err(anyhow!("supervisor closed connection without response"));
            }

            let msg = RpcMessage::parse_slice(&resp_bytes)
                .map_err(|e| anyhow!("invalid JSON-RPC response from supervisor: {e}"))?;
            match msg {
                RpcMessage::Response(resp) => {
                    if let Some(err) = resp.error {
                        return Err(anyhow!("supervisor error ({}): {}", err.code, err.message));
                    }
                    let val = resp.result.unwrap_or(serde_json::Value::Null);
                    serde_json::from_value(val).with_context(|| {
                        format!("failed decoding supervisor response for `{method}`")
                    })
                }
                _ => Err(anyhow!("unexpected non-response frame from supervisor")),
            }
        };

        tokio::time::timeout(self.timeout, fut)
            .await
            .map_err(|_| anyhow!("supervisor RPC `{method}` timed out"))?
    }

    pub async fn status(&self) -> Result<SupervisorStatusResult> {
        self.call("supervisor.status", &serde_json::json!({})).await
    }

    pub async fn stop(
        &self,
        operation_id: Option<String>,
        intent: Option<ShutdownIntent>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "supervisor.stop",
            &SupervisorStopParams {
                operation_id,
                intent,
            },
        )
        .await
    }

    pub async fn restart(&self, operation_id: Option<String>) -> Result<OperationAcceptedResult> {
        self.call(
            "supervisor.restart",
            &SupervisorRestartParams { operation_id },
        )
        .await
    }

    pub async fn service_status(&self, service: ManagedService) -> Result<ServiceStatusReport> {
        self.call(
            "service.status",
            &ServiceActionParams {
                service,
                operation_id: None,
            },
        )
        .await
    }

    pub async fn service_start(
        &self,
        service: ManagedService,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.start",
            &ServiceActionParams {
                service,
                operation_id,
            },
        )
        .await
    }

    pub async fn service_stop(
        &self,
        service: ManagedService,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.stop",
            &ServiceActionParams {
                service,
                operation_id,
            },
        )
        .await
    }

    pub async fn service_restart(
        &self,
        service: ManagedService,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.restart",
            &ServiceActionParams {
                service,
                operation_id,
            },
        )
        .await
    }

    /// Called by managed Worker on demand when a PTY is needed (§5.2.1).
    pub async fn holder_ensure(
        &self,
        worker_generation: Option<&str>,
    ) -> Result<HolderEnsureResult> {
        self.call(
            "holder.ensure",
            &HolderEnsureParams {
                worker_generation: worker_generation.map(ToString::to_string),
            },
        )
        .await
    }

    pub async fn update_check(
        &self,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call("update.check", &UpdateCheckParams { operation_id })
            .await
    }

    pub async fn update_start(
        &self,
        params: &UpdateStartParams,
    ) -> Result<OperationAcceptedResult> {
        self.call("update.start", params).await
    }

    pub async fn update_status(&self) -> Result<UpdateStatusResult> {
        self.call("update.status", &serde_json::json!({})).await
    }

    pub async fn update_rollback(
        &self,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call("update.rollback", &UpdateRollbackParams { operation_id })
            .await
    }
}
