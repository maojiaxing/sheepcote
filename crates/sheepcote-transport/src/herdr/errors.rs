//! Normalization of `sheepcote` RPC errors into `herdr-core` `data.kind` / `data.hint` envelopes.

use serde_json::{json, Map, Value};
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcId, JSONRPC_VERSION};

/// Maps a `sheepcote` `ErrorKind` to the `herdr-core` `data.kind` string.
pub fn herdr_error_kind(kind: &ErrorKind) -> &str {
    match kind {
        ErrorKind::NotFound => "not_found",
        ErrorKind::Conflict => "conflict",
        ErrorKind::InvalidParams => "invalid_params",
        ErrorKind::UnsupportedMode => "invalid_state",
        ErrorKind::Busy => "busy",
        ErrorKind::Blocked => "blocked",
        ErrorKind::Forbidden => "forbidden",
        ErrorKind::Unauthorized => "unauthorized",
        ErrorKind::QuotaExceeded => "quota_exceeded",
        ErrorKind::RateLimited => "rate_limited",
        ErrorKind::Unavailable => "unavailable",
        ErrorKind::Internal => "internal",
        ErrorKind::Unknown(s) => s.as_str(),
    }
}

/// Converts a `sheepcote` `RpcError` into a `herdr-core`-compatible JSON-RPC error object.
pub fn normalize_rpc_error(err: &RpcError) -> Value {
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

    let mut data_obj = Map::new();
    data_obj.insert("kind".to_string(), json!(herdr_kind));
    data_obj.insert(
        "hint".to_string(),
        json!(if kind == ErrorKind::UnsupportedMode {
            default_hint
        } else {
            hint
        }),
    );
    data_obj.insert(
        "retryable".to_string(),
        json!(err
            .data
            .as_ref()
            .map(|d| d.retryable)
            .unwrap_or_else(|| kind.default_retryable())),
    );

    if let Some(ref d) = err.data {
        if let Some(retry_ms) = d.retry_after_ms {
            data_obj.insert("retry_after_ms".to_string(), json!(retry_ms));
        }
        if let Some(ref details) = d.details {
            // Surface `current_version` directly on `data` for herdr-core CAS conflict consumers
            if let Some(cv) = details.get("current_version") {
                data_obj.insert("current_version".to_string(), cv.clone());
            }
            data_obj.insert("details".to_string(), details.clone());
        }
    }

    json!({
        "code": err.code,
        "message": err.message,
        "data": Value::Object(data_obj),
    })
}

/// Builds a full JSON-RPC 2.0 error response envelope for a normalized `RpcError`.
pub fn error_response_value(id: Option<&RpcId>, err: &RpcError) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": normalize_rpc_error(err),
    })
}

/// Builds a `not_supported` JSON-RPC error response (e.g. for `template.*`).
pub fn not_supported_response(id: &RpcId, method: &str) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": {
            "code": -32601,
            "message": format!("method `{method}` is not supported by sheepcote herdr compat"),
            "data": {
                "kind": "not_supported",
                "hint": format!("`{method}` is outside sheepcote's herdr-core compatibility surface"),
                "retryable": false
            }
        }
    })
}

/// Builds an `invalid_state` JSON-RPC error response (e.g. framed-only method called in Plain mode).
pub fn invalid_state_response(id: &RpcId, message: &str, hint: &str) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": {
            "code": ErrorKind::UnsupportedMode.rpc_code(),
            "message": message,
            "data": {
                "kind": "invalid_state",
                "hint": hint,
                "retryable": false
            }
        }
    })
}

/// Builds an `invalid_params` JSON-RPC error response.
pub fn invalid_params_response(id: &RpcId, message: impl Into<String>) -> Value {
    let msg = message.into();
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": {
            "code": ErrorKind::InvalidParams.rpc_code(),
            "message": msg,
            "data": {
                "kind": "invalid_params",
                "hint": msg,
                "retryable": false
            }
        }
    })
}

/// Builds a `not_found` JSON-RPC error response.
pub fn not_found_response(id: &RpcId, message: impl Into<String>) -> Value {
    let msg = message.into();
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": {
            "code": ErrorKind::NotFound.rpc_code(),
            "message": msg,
            "data": {
                "kind": "not_found",
                "hint": msg,
                "retryable": false
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_conflict_with_current_version_and_unsupported_mode() {
        let conflict = RpcError::from_kind(ErrorKind::Conflict, "version conflict")
            .with_details(json!({ "expected_version": 1, "current_version": 3 }));
        let v = normalize_rpc_error(&conflict);
        assert_eq!(v["data"]["kind"], "conflict");
        assert_eq!(v["data"]["current_version"], 3);

        let unsup = RpcError::from_kind(ErrorKind::UnsupportedMode, "requires framed");
        let v2 = normalize_rpc_error(&unsup);
        assert_eq!(v2["data"]["kind"], "invalid_state");
        assert!(v2["data"]["hint"].as_str().unwrap().contains("framed"));
    }

    #[test]
    fn builds_not_supported_response() {
        let resp = not_supported_response(&RpcId::Number(9), "template.list");
        assert_eq!(resp["id"], 9);
        assert_eq!(resp["error"]["data"]["kind"], "not_supported");
    }
}
