//! Strict JSON-RPC 2.0 envelope, `params._meta`, and open `ErrorKind` mapping.

use crate::methods::ExecId;
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;

/// Required JSON-RPC protocol version string.
pub const JSONRPC_VERSION: &str = "2.0";

/// JSON-RPC request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum RpcId {
    Number(i64),
    String(String),
}

impl std::fmt::Display for RpcId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RpcId::Number(n) => write!(f, "{n}"),
            RpcId::String(s) => write!(f, "{s}"),
        }
    }
}

/// Optional metadata nested strictly inside `params._meta`.
///
/// Reserves arbitrary extension fields via `extra` for future v1.x+ features
/// (e.g. end-to-end encryption / caller signing).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RequestMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// Strict JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: RpcId,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

impl RpcRequest {
    pub fn new(id: RpcId, method: impl Into<String>, params: serde_json::Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id,
            method: method.into(),
            params,
        }
    }

    /// Validates that `jsonrpc == "2.0"`.
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.jsonrpc != JSONRPC_VERSION {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("unsupported jsonrpc version: {}", self.jsonrpc),
            ));
        }
        if self.method.is_empty() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "method must not be empty",
            ));
        }
        Ok(())
    }

    /// Extracts optional `params._meta` if `params` is a JSON object containing `_meta`.
    pub fn extract_meta(&self) -> Result<Option<RequestMeta>, RpcError> {
        extract_meta_from_params(&self.params)
    }

    /// Injects or updates `params._meta.trace_id`.
    pub fn ensure_trace_id(&mut self, trace_id: &str) {
        if !self.params.is_object() {
            if self.params.is_null() {
                self.params = serde_json::Value::Object(serde_json::Map::new());
            } else {
                return;
            }
        }
        if let Some(obj) = self.params.as_object_mut() {
            let meta = obj
                .entry("_meta".to_string())
                .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
            if let Some(meta_obj) = meta.as_object_mut() {
                let missing = meta_obj
                    .get("trace_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.is_empty())
                    .unwrap_or(true);
                if missing {
                    meta_obj.insert(
                        "trace_id".to_string(),
                        serde_json::Value::String(trace_id.to_string()),
                    );
                }
            }
        }
    }
}

/// Strict JSON-RPC 2.0 notification envelope (no `id`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

impl RpcNotification {
    pub fn new(method: impl Into<String>, params: serde_json::Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            method: method.into(),
            params,
        }
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        if self.jsonrpc != JSONRPC_VERSION {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("unsupported jsonrpc version: {}", self.jsonrpc),
            ));
        }
        Ok(())
    }
}

/// Strict JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Option<RpcId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl RpcResponse {
    pub fn ok(id: RpcId, result: serde_json::Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: Some(id),
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Option<RpcId>, error: RpcError) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Unified Channel 0 JSON-RPC 2.0 message discriminator.
///
/// Disambiguates Request (`method` + `id`), Notification (`method` without `id`),
/// and Response (`result`/`error` + `id`) strictly by field presence.
#[derive(Debug, Clone, PartialEq)]
pub enum RpcMessage {
    Request(RpcRequest),
    Notification(RpcNotification),
    Response(RpcResponse),
}

impl RpcMessage {
    pub fn parse_slice(bytes: &[u8]) -> Result<Self, RpcError> {
        let val: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| {
            RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid JSON: {e}"))
        })?;
        let obj = val.as_object().ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::InvalidParams,
                "JSON-RPC 2.0 message must be a single JSON object (batch arrays are rejected)",
            )
        })?;
        let has_method = obj.contains_key("method");
        let has_id = obj.contains_key("id");
        let has_result_or_error = obj.contains_key("result") || obj.contains_key("error");

        if has_method && has_result_or_error {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "JSON-RPC message cannot contain both method and result/error",
            ));
        }
        if has_method && has_id {
            let req: RpcRequest = serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid request: {e}"))
            })?;
            req.validate()?;
            Ok(RpcMessage::Request(req))
        } else if has_method {
            let notif: RpcNotification = serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("invalid notification: {e}"),
                )
            })?;
            notif.validate()?;
            Ok(RpcMessage::Notification(notif))
        } else if has_result_or_error {
            let resp: RpcResponse = serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid response: {e}"))
            })?;
            if resp.jsonrpc != JSONRPC_VERSION {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("unsupported jsonrpc version: {}", resp.jsonrpc),
                ));
            }
            Ok(RpcMessage::Response(resp))
        } else {
            Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "JSON-RPC message must have method or result/error",
            ))
        }
    }

    pub fn to_vec(&self) -> Result<Vec<u8>, serde_json::Error> {
        match self {
            RpcMessage::Request(r) => serde_json::to_vec(r),
            RpcMessage::Notification(n) => serde_json::to_vec(n),
            RpcMessage::Response(r) => serde_json::to_vec(r),
        }
    }
}

/// Extracts `params._meta` from a JSON-RPC `params` value.
pub fn extract_meta_from_params(
    params: &serde_json::Value,
) -> Result<Option<RequestMeta>, RpcError> {
    let Some(obj) = params.as_object() else {
        return Ok(None);
    };
    let Some(meta_val) = obj.get("_meta") else {
        return Ok(None);
    };
    if meta_val.is_null() {
        return Ok(None);
    }
    let meta: RequestMeta = serde_json::from_value(meta_val.clone()).map_err(|e| {
        RpcError::from_kind(
            ErrorKind::InvalidParams,
            format!("invalid params._meta: {e}"),
        )
    })?;
    Ok(Some(meta))
}

/// Returns a copy of `params` without `_meta` so typed method parsers with
/// `#[serde(deny_unknown_fields)]` or clean structs can deserialize seamlessly.
pub fn strip_meta(params: &serde_json::Value) -> serde_json::Value {
    match params {
        serde_json::Value::Object(map) => {
            let mut cloned = map.clone();
            cloned.remove("_meta");
            serde_json::Value::Object(cloned)
        }
        serde_json::Value::Null => serde_json::Value::Object(serde_json::Map::new()),
        other => other.clone(),
    }
}

/// Recursively sorts JSON object keys into `BTreeMap` order, strips top-level `_meta`,
/// and produces compact canonical JSON bytes for deterministic idempotency parameter hashing.
pub fn canonical_params_bytes(params: &serde_json::Value) -> Vec<u8> {
    let stripped = strip_meta(params);
    let canonical = canonicalize_value(&stripped);
    serde_json::to_vec(&canonical).unwrap_or_default()
}

fn canonicalize_value(v: &serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<&String, serde_json::Value> = map
                .iter()
                .map(|(k, val)| (k, canonicalize_value(val)))
                .collect();
            let mut out = serde_json::Map::with_capacity(sorted.len());
            for (k, val) in sorted {
                out.insert(k.clone(), val);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(canonicalize_value).collect())
        }
        other => other.clone(),
    }
}

/// Open enum of semantic error kinds with forward-compatible `Unknown(String)` fallback.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    InvalidParams,
    Internal,
    NotFound,
    Unauthorized,
    Forbidden,
    Conflict,
    Blocked,
    Busy,
    Unavailable,
    UnsupportedMode,
    QuotaExceeded,
    RateLimited,
    Unknown(String),
}

impl ErrorKind {
    pub fn as_str(&self) -> &str {
        match self {
            ErrorKind::InvalidParams => "invalid_params",
            ErrorKind::Internal => "internal",
            ErrorKind::NotFound => "not_found",
            ErrorKind::Unauthorized => "unauthorized",
            ErrorKind::Forbidden => "forbidden",
            ErrorKind::Conflict => "conflict",
            ErrorKind::Blocked => "blocked",
            ErrorKind::Busy => "busy",
            ErrorKind::Unavailable => "unavailable",
            ErrorKind::UnsupportedMode => "unsupported_mode",
            ErrorKind::QuotaExceeded => "quota_exceeded",
            ErrorKind::RateLimited => "rate_limited",
            ErrorKind::Unknown(s) => s.as_str(),
        }
    }

    pub fn from_str_open(s: &str) -> Self {
        match s {
            "invalid_params" => ErrorKind::InvalidParams,
            "internal" => ErrorKind::Internal,
            "not_found" => ErrorKind::NotFound,
            "unauthorized" => ErrorKind::Unauthorized,
            "forbidden" => ErrorKind::Forbidden,
            "conflict" => ErrorKind::Conflict,
            "blocked" => ErrorKind::Blocked,
            "busy" => ErrorKind::Busy,
            "unavailable" => ErrorKind::Unavailable,
            "unsupported_mode" => ErrorKind::UnsupportedMode,
            "quota_exceeded" => ErrorKind::QuotaExceeded,
            "rate_limited" => ErrorKind::RateLimited,
            other => ErrorKind::Unknown(other.to_string()),
        }
    }

    /// Maps `ErrorKind` to the standard JSON-RPC 2.0 integer code.
    pub fn rpc_code(&self) -> i32 {
        match self {
            ErrorKind::InvalidParams => -32602,
            ErrorKind::Internal => -32603,
            ErrorKind::NotFound => -32001,
            ErrorKind::Unauthorized => -32002,
            ErrorKind::Forbidden => -32003,
            ErrorKind::Conflict => -32004,
            ErrorKind::Blocked => -32005,
            ErrorKind::Busy => -32006,
            ErrorKind::Unavailable => -32007,
            ErrorKind::UnsupportedMode => -32008,
            ErrorKind::QuotaExceeded => -32009,
            ErrorKind::RateLimited => -32010,
            ErrorKind::Unknown(_) => -32099,
        }
    }

    /// Default `retryable` flag for this error kind.
    pub fn default_retryable(&self) -> bool {
        matches!(
            self,
            ErrorKind::Internal | ErrorKind::Busy | ErrorKind::Unavailable | ErrorKind::RateLimited
        )
    }
}

impl Serialize for ErrorKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ErrorKind {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(ErrorKind::from_str_open(&s))
    }
}

impl JsonSchema for ErrorKind {
    fn schema_name() -> String {
        "ErrorKind".to_string()
    }

    fn json_schema(_gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut obj = schemars::schema::SchemaObject {
            instance_type: Some(schemars::schema::InstanceType::String.into()),
            ..Default::default()
        };
        obj.metadata().description = Some(
            "Open semantic error kind (known values: invalid_params, internal, not_found, \
             unauthorized, forbidden, conflict, blocked, busy, unavailable, unsupported_mode, \
             quota_exceeded, rate_limited; forward-compatible with unknown strings)."
                .to_string(),
        );
        schemars::schema::Schema::Object(obj)
    }
}

/// Evidence for the target operation, not the success of this delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecOutcome {
    NotStarted,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecErrorReason {
    SessionBusy,
    WorkspaceBusy,
    Capacity,
    StartPrevented,
    InvalidSpec,
    AccessDenied,
    Unsupported,
    BindingConflict,
    PermissionStale,
    ControlConflict,
    StaleControl,
    StoreMismatch,
    WindowExpired,
    OperationConflict,
    NotFound,
    ReceiptRetired,
    CursorGap,
    StorageUnavailable,
    ExecutionUnknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecErrorDetails {
    pub reason: ExecErrorReason,
    pub outcome: ExecOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<ExecId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_start_id: Option<ExecId>,
}

impl ExecErrorDetails {
    pub fn into_rpc_error(self, hint: impl Into<String>) -> RpcError {
        use ExecErrorReason::*;
        let kind = match self.reason {
            SessionBusy | WorkspaceBusy | Capacity => ErrorKind::Busy,
            InvalidSpec => ErrorKind::InvalidParams,
            AccessDenied => ErrorKind::Forbidden,
            Unsupported => ErrorKind::UnsupportedMode,
            StartPrevented | BindingConflict | PermissionStale | ControlConflict | StaleControl
            | StoreMismatch | WindowExpired | OperationConflict | ReceiptRetired | CursorGap => {
                ErrorKind::Conflict
            }
            NotFound => ErrorKind::NotFound,
            StorageUnavailable | ExecutionUnknown => ErrorKind::Unavailable,
        };
        RpcError::from_kind(kind, hint)
            .with_details(serde_json::to_value(self).expect("serializable execution error"))
    }
}

/// Structured error payload carried in `RpcError.data`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcErrorData {
    pub kind: ErrorKind,
    pub hint: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Box<RpcErrorData>>,
}

impl RpcError {
    pub fn from_kind(kind: ErrorKind, hint: impl Into<String>) -> Self {
        let hint_str = hint.into();
        let code = kind.rpc_code();
        let retryable = kind.default_retryable();
        Self {
            code,
            message: hint_str.clone(),
            data: Some(Box::new(RpcErrorData {
                kind,
                hint: hint_str,
                retryable,
                retry_after_ms: None,
                details: None,
            })),
        }
    }

    pub fn with_retry_after(mut self, retry_after_ms: u64) -> Self {
        if let Some(ref mut data) = self.data {
            data.retry_after_ms = Some(retry_after_ms);
        }
        self
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        if let Some(ref mut data) = self.data {
            data.details = Some(details);
        }
        self
    }

    pub fn kind(&self) -> ErrorKind {
        self.data
            .as_ref()
            .map(|d| d.kind.clone())
            .unwrap_or_else(|| match self.code {
                -32602 => ErrorKind::InvalidParams,
                -32603 => ErrorKind::Internal,
                -32001 => ErrorKind::NotFound,
                -32002 => ErrorKind::Unauthorized,
                -32003 => ErrorKind::Forbidden,
                -32004 => ErrorKind::Conflict,
                -32005 => ErrorKind::Blocked,
                -32006 => ErrorKind::Busy,
                -32007 => ErrorKind::Unavailable,
                -32008 => ErrorKind::UnsupportedMode,
                -32009 => ErrorKind::QuotaExceeded,
                -32010 => ErrorKind::RateLimited,
                _ => ErrorKind::Unknown(format!("code_{}", self.code)),
            })
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}
