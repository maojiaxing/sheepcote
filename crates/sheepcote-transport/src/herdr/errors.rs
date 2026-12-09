//! Normalization of `sheepcote` RPC errors into strongly-typed `herdr-core`
//! `HerdrErrorObject` / `HerdrErrorData` envelopes.

use serde_json::{json, Value};
use sheepcote_proto::herdr::types::{HerdrErrorData, HerdrErrorKind, HerdrErrorObject};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcId, JSONRPC_VERSION};

/// Maps a `sheepcote` `ErrorKind` to the `herdr-core` `HerdrErrorKind`.
pub fn herdr_error_kind(kind: &ErrorKind) -> HerdrErrorKind {
    HerdrErrorKind::from(kind)
}

/// Converts a `sheepcote` `RpcError` into a strongly-typed `HerdrErrorObject`.
pub fn normalize_rpc_error(err: &RpcError) -> HerdrErrorObject {
    let kind = err.kind();
    let herdr_kind = herdr_error_kind(&kind);

    let default_hint = match &kind {
        ErrorKind::UnsupportedMode => {
            "this method requires framed mode; send hello with {\"framed\": true} first"
        }
        ErrorKind::Forbidden => {
            "operation denied by policy or worker sandbox; check [worker] allowed_exec_prefixes / machine_allowed_roots"
        }
        ErrorKind::NotFound => "verify the target terminal, machine, or path exists",
        ErrorKind::Conflict => "re-read the latest document version and retry",
        ErrorKind::Busy => "target is busy; retry shortly",
        _ => err.message.as_str(),
    };

    let hint = err
        .data
        .as_ref()
        .map(|d| d.hint.as_str())
        .filter(|h| !h.is_empty())
        .unwrap_or(default_hint);

    let retryable = err
        .data
        .as_ref()
        .map(|d| d.retryable)
        .unwrap_or_else(|| kind.default_retryable());
    let retry_after_ms = err.data.as_ref().and_then(|d| d.retry_after_ms);
    let details = err.data.as_ref().and_then(|d| d.details.clone());
    // Surface `current_version` directly on `data` for herdr-core CAS conflict consumers.
    let current_version = details
        .as_ref()
        .and_then(|d| d.get("current_version"))
        .and_then(Value::as_u64);

    HerdrErrorObject {
        code: err.code,
        message: err.message.clone(),
        data: HerdrErrorData {
            kind: herdr_kind,
            hint: if kind == ErrorKind::UnsupportedMode {
                default_hint.to_string()
            } else {
                hint.to_string()
            },
            retryable,
            retry_after_ms,
            current_version,
            details,
        },
    }
}

fn envelope_error(id: Option<&RpcId>, error: HerdrErrorObject) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": error,
    })
}

/// Builds a full JSON-RPC 2.0 error response envelope for a normalized `RpcError`.
pub fn error_response_value(id: Option<&RpcId>, err: &RpcError) -> Value {
    envelope_error(id, normalize_rpc_error(err))
}

/// Builds a `not_supported` JSON-RPC error response (e.g. for `template.*`).
pub fn not_supported_response(id: &RpcId, method: &str) -> Value {
    envelope_error(
        Some(id),
        HerdrErrorObject {
            code: HerdrErrorKind::NotSupported.rpc_code(),
            message: format!("method `{method}` is not supported by sheepcote herdr compat"),
            data: HerdrErrorData {
                kind: HerdrErrorKind::NotSupported,
                hint: format!("`{method}` is outside sheepcote's herdr-core compatibility surface"),
                retryable: false,
                retry_after_ms: None,
                current_version: None,
                details: None,
            },
        },
    )
}

/// Builds a JSON-RPC `-32601 Method not found` error response for undeclared methods.
pub fn method_not_found_response(id: &RpcId, method: &str) -> Value {
    envelope_error(
        Some(id),
        HerdrErrorObject {
            code: HerdrErrorKind::NotSupported.rpc_code(),
            message: format!("method `{method}` not found on herdr compat endpoint"),
            data: HerdrErrorData {
                kind: HerdrErrorKind::NotSupported,
                hint: format!(
                    "`{method}` is not part of the herdr-core compatibility protocol; call rpc.discover to inspect supported methods"
                ),
                retryable: false,
                retry_after_ms: None,
                current_version: None,
                details: None,
            },
        },
    )
}

/// Builds an `invalid_state` JSON-RPC error response (e.g. framed-only method called in Plain mode).
pub fn invalid_state_response(id: &RpcId, message: &str, hint: &str) -> Value {
    envelope_error(
        Some(id),
        HerdrErrorObject {
            code: HerdrErrorKind::InvalidState.rpc_code(),
            message: message.to_string(),
            data: HerdrErrorData {
                kind: HerdrErrorKind::InvalidState,
                hint: hint.to_string(),
                retryable: false,
                retry_after_ms: None,
                current_version: None,
                details: None,
            },
        },
    )
}

/// Builds an `invalid_params` JSON-RPC error response.
pub fn invalid_params_response(id: &RpcId, message: impl Into<String>) -> Value {
    let msg = message.into();
    envelope_error(
        Some(id),
        HerdrErrorObject {
            code: HerdrErrorKind::InvalidParams.rpc_code(),
            message: msg.clone(),
            data: HerdrErrorData {
                kind: HerdrErrorKind::InvalidParams,
                hint: msg,
                retryable: false,
                retry_after_ms: None,
                current_version: None,
                details: None,
            },
        },
    )
}

/// Builds a `not_found` JSON-RPC error response.
pub fn not_found_response(id: &RpcId, message: impl Into<String>) -> Value {
    let msg = message.into();
    envelope_error(
        Some(id),
        HerdrErrorObject {
            code: HerdrErrorKind::NotFound.rpc_code(),
            message: msg.clone(),
            data: HerdrErrorData {
                kind: HerdrErrorKind::NotFound,
                hint: msg,
                retryable: false,
                retry_after_ms: None,
                current_version: None,
                details: None,
            },
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_conflict_with_current_version_and_unsupported_mode() {
        let conflict = RpcError::from_kind(ErrorKind::Conflict, "version conflict")
            .with_details(json!({ "expected_version": 1, "current_version": 3 }));
        let v = normalize_rpc_error(&conflict);
        assert_eq!(v.data.kind, HerdrErrorKind::Conflict);
        assert_eq!(v.data.current_version, Some(3));

        let unsup = RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed");
        let v2 = normalize_rpc_error(&unsup);
        assert_eq!(v2.data.kind, HerdrErrorKind::InvalidState);
        assert!(v2.data.hint.contains("framed"));
    }

    #[test]
    fn builds_not_supported_and_method_not_found_responses() {
        let resp = not_supported_response(&RpcId::Number(9), "template.list");
        assert_eq!(resp["id"], 9);
        assert_eq!(resp["error"]["code"], -32601);
        assert_eq!(resp["error"]["data"]["kind"], "not_supported");

        let mnf = method_not_found_response(&RpcId::Number(10), "agent.list");
        assert_eq!(mnf["id"], 10);
        assert_eq!(mnf["error"]["code"], -32601);
        assert_eq!(mnf["error"]["data"]["kind"], "not_supported");
    }
}
