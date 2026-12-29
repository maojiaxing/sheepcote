//! SC0 codec checks, not Worker execution tests. The fixture is a verbatim snapshot
//! of ewe/docs/designs/turn_execution_v1_cases.json so CI needs only this checkout.
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use sheepcote_proto::methods::*;
use sheepcote_proto::{ExecErrorDetails, RpcId, RpcMessage, RpcRequest, RpcResponse};
use std::collections::HashMap;

fn vectors() -> Value {
    serde_json::from_str(include_str!("fixtures/turn_execution_v1_cases.json")).unwrap()
}

fn round_trip<T: DeserializeOwned + Serialize>(value: &Value) -> Value {
    let typed: T = serde_json::from_value(value.clone()).unwrap();
    let encoded = serde_json::to_value(typed).unwrap();
    assert_eq!(encoded, *value);
    encoded
}

fn assert_projection(actual: &Value, expected: &Value) {
    if let Some(fields) = expected.as_object() {
        for (key, value) in fields {
            assert_projection(
                actual.get(key).unwrap_or_else(|| panic!("missing {key}")),
                value,
            );
        }
    } else {
        assert_eq!(actual, expected);
    }
}

#[test]
fn openrpc_separates_handshakes_writes_and_reads() {
    let doc = sheepcote_proto::generate_openrpc_document();
    let methods = doc["methods"].as_array().unwrap();
    for (method, required) in [
        ("capabilities", "machine_id profile_id"),
        ("control_acquire", "machine_id worker_store_id domain_id runtime_id request_id"),
        ("control_renew", "scope request_id"),
        ("control_release", "scope request_id"),
        ("session_open", "scope window_id operation_id profile_id cwd extra_dirs access mcp_servers"),
        ("session_close", "scope window_id operation_id binding"),
        ("start", "scope window_id operation_id binding prompt access approval_mode"),
        ("cancel", "scope window_id operation_id target_start_id reason"),
        ("permission_reply", "scope window_id operation_id start_id turn_id permission_id permission_revision decision"),
        ("ack", "scope window_id operation_id target_operation_id"),
        ("get_operation", "scope operation_id"),
        ("inspect_session", "scope binding"),
        ("list_unsettled", "scope"),
        ("watch", "scope after_cursor"),
        ("output_attach", "scope start_id after_seq"),
    ] {
        let name = format!("agent.exec.{method}");
        let rpc = methods.iter().find(|m| m["name"] == name).unwrap_or_else(|| panic!("missing {name}"));
        let schema = rpc["params"][0]["schema"]["$ref"].as_str().unwrap();
        let params = doc.pointer(schema.strip_prefix('#').unwrap()).unwrap();
        let mut fields: Vec<_> = required.split_whitespace().collect();
        fields.sort_unstable();
        assert_eq!(params["required"], json!(fields), "{name}");
    }
}

#[test]
fn typed_results_errors_and_read_only_stream_frames() {
    let start = &vectors()["requests"]["start_a"]["params"];
    let id = &start["operation_id"];
    let binding = &start["binding"];
    let store = &start["scope"]["worker_store_id"];
    round_trip::<ExecCapabilitiesResult>(
        &json!({"protocol":"turn_execution_v1","machine_id":"test-worker","worker_store_id":store,"features":ExecFeature::REQUIRED,"lease_ms":30000,"window_ms":30000}),
    );
    round_trip::<ExecControlAcquireResult>(
        &json!({"control_generation":"1","lease_ms":10,"window_id":id,"window_ms":10}),
    );
    round_trip::<ExecControlRenewResult>(&json!({"lease_ms":10,"window_id":id,"window_ms":10}));
    round_trip::<ExecControlReleaseResult>(&json!({"released":true}));
    let session = json!({"binding":binding,"effective_profile_id":"fixture","effective_cwd":"/tmp","effective_access":"read_only","healthy":true});
    let committed = |value: Value| json!({"status":"committed","operation_id":id,"value":value});
    let open = round_trip::<ExecSessionOpenResult>(&committed(session.clone()));
    let close = round_trip::<ExecSessionCloseResult>(&committed(json!({"closed":true})));
    let reply = round_trip::<ExecPermissionReplyResult>(&committed(
        json!({"permission_id":id,"disposition":"allowed"}),
    ));
    let ack = round_trip::<ExecAckResult>(&committed(json!({"acknowledged":true})));
    let emergency = round_trip::<ExecCancelResult>(&committed(
        json!({"target_start_id":id,"disposition":"already_finished","reason":"emergency"}),
    ));
    let prevented = json!({"status":"prevented","operation_id":id,"value":{"start_id":id,"reason":"emergency"}});
    let rejection = json!({"status":"rejected","operation_id":id,"value":{"reason":"access_denied","outcome":"not_started"}});
    round_trip::<ExecListUnsettledResult>(
        &json!({"items":[open,close,reply,ack,emergency,prevented,rejection],"snapshot_cursor":"12","next_page_token":"opaque"}),
    );
    let mut inspect = session;
    inspect["pending_permissions"] = json!([]);
    inspect["cursor"] = json!("0");
    round_trip::<ExecInspectSessionResult>(&inspect);
    round_trip::<ExecWatchResult>(&json!({"channel":1}));
    round_trip::<ExecOutputAttachResult>(
        &json!({"channel":2,"earliest_seq":"12","last_seq":"15","truncated":true}),
    );
    let mut frame = json!({"seq":"9007199254740993","timestamp_ms":0,"event":{"type":"text_delta","text":"ok"}});
    round_trip::<ExecOutputFrame>(&frame);
    frame["seq"] = json!(1);
    assert!(serde_json::from_value::<ExecOutputFrame>(frame.clone()).is_err());
    round_trip::<AgentTurnStreamEnvelope>(&frame);
    let schemas = &sheepcote_proto::generate_openrpc_document()["components"]["schemas"];
    assert_eq!(
        schemas["ExecOutputFrame"]["properties"]["seq"]["$ref"],
        "#/components/schemas/ExecCounter"
    );
    assert_eq!(schemas["ExecCounter"]["type"], "string");
    for reason in [
        "session_busy",
        "workspace_busy",
        "capacity",
        "start_prevented",
        "invalid_spec",
        "access_denied",
        "unsupported",
        "binding_conflict",
        "permission_stale",
        "control_conflict",
        "stale_control",
        "store_mismatch",
        "window_expired",
        "operation_conflict",
        "not_found",
        "receipt_retired",
        "cursor_gap",
        "storage_unavailable",
        "execution_unknown",
    ] {
        let value =
            json!({"reason":reason,"outcome":"unknown","operation_id":id,"target_start_id":id});
        let details: ExecErrorDetails = serde_json::from_value(value.clone()).unwrap();
        let error = details.into_rpc_error("test");
        assert_eq!(error.data.unwrap().details, Some(value));
    }
    assert!(serde_json::from_value::<ExecErrorDetails>(json!({"reason":"not_found"})).is_err());
}

#[test]
fn shared_v01_through_v08_wire_contract() {
    let v = vectors();
    assert_eq!(v["protocol"], json!(ExecProtocol::TurnExecutionV1));
    let cases = v["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    for (i, case) in cases.iter().enumerate() {
        assert_eq!(case["id"], format!("V{:02}", i + 1));
        let mut receipts = HashMap::new();
        let mut released = false;
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            if let Some(barrier) = step["harness"].as_str() {
                released |= barrier == "release_a";
                continue;
            }
            let request = &v["requests"][step["request"].as_str().unwrap()];
            let id = RpcId::Number(index as i64);
            let message = RpcMessage::Request(RpcRequest::new(
                id.clone(),
                request["method"].as_str().unwrap(),
                request["params"].clone(),
            ));
            let RpcMessage::Request(req) =
                RpcMessage::parse_slice(&message.to_vec().unwrap()).unwrap()
            else {
                panic!()
            };
            let params = match req.method.as_str() {
                "agent.exec.start" => round_trip::<ExecStartParams>(&req.params),
                "agent.exec.cancel" => round_trip::<ExecCancelParams>(&req.params),
                "agent.exec.get_operation" => round_trip::<ExecGetOperationParams>(&req.params),
                other => panic!("unexpected method {other}"),
            };
            let op = params["operation_id"].as_str().unwrap();
            let expected = &step["expect"];
            let response = if let Some(error) = expected.get("error") {
                let mut details: ExecErrorDetails =
                    serde_json::from_value(error["data"]["details"].clone()).unwrap();
                details.operation_id = Some(ExecId::try_from(op.to_owned()).unwrap());
                RpcResponse::err(Some(req.id), details.into_rpc_error("fixture rejection"))
            } else {
                let result = &expected["result"];
                let encoded = match req.method.as_str() {
                    "agent.exec.start" => {
                        let receipt = round_trip::<ExecStartResult>(result);
                        assert_eq!(receipt["value"]["start_id"], op);
                        assert_eq!(receipt["value"]["binding"], params["binding"]);
                        receipt
                    }
                    "agent.exec.cancel" => {
                        let receipt = round_trip::<ExecCancelResult>(result);
                        assert_eq!(
                            receipt["value"]["target_start_id"],
                            params["target_start_id"]
                        );
                        receipt
                    }
                    "agent.exec.get_operation" if result.get("execution").is_some() => {
                        // V03 projects only part of the response. Supply the required evidence
                        // from the original Start and the fixture's two distinct barriers.
                        let mut receipt: Value = receipts.get(op).cloned().unwrap();
                        let start = &receipt["value"];
                        receipt["execution"] = json!({
                            "start_id": op, "turn_id": start["turn_id"], "binding": start["binding"],
                            "phase": "finished", "stop_reason": "cancelled", "cancel_requested": true,
                            "released": released, "effects": "unknown", "last_seq": "1"
                        });
                        round_trip::<ExecGetOperationResult>(&receipt)
                    }
                    _ => round_trip::<ExecGetOperationResult>(result),
                };
                assert_eq!(encoded["operation_id"], op);
                if encoded.get("execution").is_none() {
                    if let Some(previous) = receipts.insert(op.to_owned(), encoded.clone()) {
                        assert_eq!(previous, encoded);
                    }
                }
                RpcResponse::ok(req.id, encoded)
            };
            let bytes = RpcMessage::Response(response).to_vec().unwrap();
            let RpcMessage::Response(parsed) = RpcMessage::parse_slice(&bytes).unwrap() else {
                panic!()
            };
            assert_eq!(parsed.id, Some(id));
            assert_projection(&json!(parsed), expected);
        }
    }
}

#[test]
fn reject_legacy_ids_numeric_counters_and_implicit_authority() {
    let start = &vectors()["requests"]["start_a"]["params"];
    for (path, bad) in [
        ("/operation_id", json!("as_legacy")),
        (
            "/scope/domain_id",
            json!("B57E8729-4CA5-4C30-A5CA-757B2D4CC14B"),
        ),
        (
            "/scope/runtime_id",
            json!("73fa4491-79c1-1a86-9de4-30035b5023b5"),
        ),
        (
            "/scope/worker_store_id",
            json!("401b34e6-f3e6-4708-4402-1676763eecd0"),
        ),
        ("/scope/control_generation", json!(7)),
        ("/binding/binding_generation", json!("-1")),
        ("/binding/binding_generation", json!("")),
    ] {
        let mut invalid = start.clone();
        *invalid.pointer_mut(path).unwrap() = bad;
        assert!(
            serde_json::from_value::<ExecStartParams>(invalid).is_err(),
            "{path}"
        );
    }
    for key in [
        "scope",
        "window_id",
        "operation_id",
        "binding",
        "access",
        "approval_mode",
    ] {
        let mut invalid = start.clone();
        invalid.as_object_mut().unwrap().remove(key);
        assert!(
            serde_json::from_value::<ExecStartParams>(invalid).is_err(),
            "{key}"
        );
    }
    let mut invalid = start.clone();
    invalid["scope"]["owner"] = json!("untrusted");
    assert!(serde_json::from_value::<ExecStartParams>(invalid).is_err());
}

#[test]
fn control_events_preserve_string_cursors_and_absent_evidence() {
    let v = vectors();
    let params = &v["requests"]["start_a"]["params"];
    let start = &v["cases"][1]["steps"][0]["expect"]["result"]["value"];
    let mut event = json!({
        "worker_store_id": params["scope"]["worker_store_id"],
        "domain_id": params["scope"]["domain_id"], "cursor": "9007199254740993",
        "kind": "turn_finished", "payload": {
            "start_id": start["start_id"], "turn_id": start["turn_id"], "binding": start["binding"],
            "phase": "finished", "cancel_requested": false, "released": false,
            "effects": "unknown", "last_seq": "0"
        }
    });
    round_trip::<ExecControlEvent>(&event);
    event["kind"] = json!("permission_changed");
    assert!(serde_json::from_value::<ExecControlEvent>(event.clone()).is_err());
    event["payload"] = json!({
        "start_id": start["start_id"], "turn_id": start["turn_id"],
        "permission_id": "f0ecb5c4-1967-4017-8110-948a370c76bf", "permission_revision": "2",
        "state": "pending", "expires_at_ms": 1234567890123_u64, "tool_summary": "edit"
    });
    round_trip::<ExecControlEvent>(&event);
}
