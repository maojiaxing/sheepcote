//! Generic local JSON-RPC 2.0 NDJSON client & management DTOs for `SupervisorDaemon` (ID-2).

use crate::ipc::rpc::{call_local_rpc, SUPERVISOR_MAX_LINE_BYTES};
use crate::layout::{InstallMode, VersionState};
use crate::process::health::ServiceState;
use crate::update::{ShutdownIntent, UpdatePhase};
use anyhow::Result;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorStopParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<ShutdownIntent>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorRestartParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceActionParams {
    pub service: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceEnsureParams {
    pub service: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_generation: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HolderEnsureParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_generation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceEnsureResult {
    pub ready: bool,
    pub pid: u32,
    pub generation: String,
    pub version: String,
    pub endpoint: String,
    pub degraded: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfigReloadParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfigReloadResult {
    pub reloaded: bool,
    pub config_digest: String,
    #[serde(default)]
    pub added_services: Vec<String>,
    #[serde(default)]
    pub removed_services: Vec<String>,
    #[serde(default)]
    pub reloaded_services: Vec<String>,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default)]
    pub immutable_fields: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateCheckParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateStartParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateStatusParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateRollbackParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BundleStatusParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BundleActivateParams {
    pub track_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BundleRollbackParams {
    pub track_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationAcceptedResult {
    pub accepted: bool,
    pub operation_id: String,
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceStatusReport {
    pub service: String,
    pub enabled: bool,
    pub desired_running: bool,
    pub state: ServiceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_version: Option<String>,
    pub current_version: String,
    pub ready: bool,
    pub degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_slot: Option<String>,
    #[serde(default)]
    pub fd_handover_degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_probe_at_ms: Option<u64>,
    pub consecutive_probe_failures: u32,
    pub restart_failures_in_window: u32,
    pub restart_budget_limit: u32,
    pub backoff_level: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_open_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BundleTrackReport {
    pub track_id: String,
    pub current_version: Option<String>,
    pub previous_version: Option<String>,
    pub root_dir: Option<String>,
    pub digest: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStatusResult {
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<UpdatePhase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub rollback_attempted: bool,
    #[serde(default)]
    pub recovery_required: bool,
    #[serde(default)]
    pub unverified_services: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecuritySummary {
    pub install_mode: InstallMode,
    pub signature_verification: String,
    pub local_endpoint_auth: String,
    pub peer_pid_enforced: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorStatusResult {
    pub pid: u32,
    pub generation: String,
    pub running_version: String,
    pub current_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_version: Option<String>,
    pub install_mode: InstallMode,
    pub config_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
    pub services: BTreeMap<String, ServiceStatusReport>,
    #[serde(default)]
    pub tracks: BTreeMap<String, VersionState>,
    #[serde(default)]
    pub bundles: BTreeMap<String, BundleTrackReport>,
    pub update: UpdateStatusResult,
    pub security_summary: SecuritySummary,
}

/// Generic local NDJSON JSON-RPC 2.0 client for `SupervisorDaemon`.
#[derive(Debug, Clone)]
pub struct GenericSupervisorClient {
    runtime_dir: PathBuf,
    endpoint_name: String,
    timeout: Duration,
}

impl GenericSupervisorClient {
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir,
            endpoint_name: "supervisor.sock".to_string(),
            timeout: Duration::from_secs(30),
        }
    }

    pub fn with_endpoint_name(mut self, name: impl Into<String>) -> Self {
        self.endpoint_name = name.into();
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    pub fn max_line_bytes() -> usize {
        SUPERVISOR_MAX_LINE_BYTES
    }

    pub async fn call<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<R> {
        call_local_rpc(
            &self.runtime_dir,
            &self.endpoint_name,
            method,
            params,
            self.timeout,
        )
        .await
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

    pub async fn service_status(&self, service: &str) -> Result<ServiceStatusReport> {
        self.call(
            "service.status",
            &ServiceActionParams {
                service: service.to_string(),
                operation_id: None,
            },
        )
        .await
    }

    pub async fn service_start(
        &self,
        service: &str,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.start",
            &ServiceActionParams {
                service: service.to_string(),
                operation_id,
            },
        )
        .await
    }

    pub async fn service_stop(
        &self,
        service: &str,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.stop",
            &ServiceActionParams {
                service: service.to_string(),
                operation_id,
            },
        )
        .await
    }

    pub async fn service_restart(
        &self,
        service: &str,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.restart",
            &ServiceActionParams {
                service: service.to_string(),
                operation_id,
            },
        )
        .await
    }

    pub async fn service_reload(
        &self,
        service: &str,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "service.reload",
            &ServiceActionParams {
                service: service.to_string(),
                operation_id,
            },
        )
        .await
    }

    pub async fn service_ensure(
        &self,
        service: &str,
        caller_generation: Option<&str>,
    ) -> Result<ServiceEnsureResult> {
        self.call(
            "service.ensure",
            &ServiceEnsureParams {
                service: service.to_string(),
                caller_generation: caller_generation.map(ToString::to_string),
            },
        )
        .await
    }

    pub async fn config_reload(&self, operation_id: Option<String>) -> Result<ConfigReloadResult> {
        self.call("config.reload", &ConfigReloadParams { operation_id })
            .await
    }

    pub async fn update_check(
        &self,
        track_id: Option<String>,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "update.check",
            &UpdateCheckParams {
                track_id,
                operation_id,
            },
        )
        .await
    }

    pub async fn update_start(
        &self,
        params: &UpdateStartParams,
    ) -> Result<OperationAcceptedResult> {
        self.call("update.start", params).await
    }

    pub async fn update_status(&self, track_id: Option<String>) -> Result<UpdateStatusResult> {
        self.call("update.status", &UpdateStatusParams { track_id })
            .await
    }

    pub async fn update_rollback(
        &self,
        track_id: Option<String>,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "update.rollback",
            &UpdateRollbackParams {
                track_id,
                operation_id,
            },
        )
        .await
    }

    pub async fn bundle_status(
        &self,
        track_id: Option<String>,
    ) -> Result<BTreeMap<String, BundleTrackReport>> {
        self.call("bundle.status", &BundleStatusParams { track_id })
            .await
    }

    pub async fn bundle_activate(
        &self,
        params: &BundleActivateParams,
    ) -> Result<OperationAcceptedResult> {
        self.call("bundle.activate", params).await
    }

    pub async fn bundle_rollback(
        &self,
        track_id: &str,
        operation_id: Option<String>,
    ) -> Result<OperationAcceptedResult> {
        self.call(
            "bundle.rollback",
            &BundleRollbackParams {
                track_id: track_id.to_string(),
                operation_id,
            },
        )
        .await
    }
}
