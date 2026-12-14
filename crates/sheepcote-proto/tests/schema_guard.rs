use bytes::{BufMut, BytesMut};
use serde_json::json;
use sheepcote_proto::frame::{
    ClosePayload, FactsPayload, FocusState, Frame, FrameCodec, FrameError, FrameKind,
    DECODE_RESERVE_CAP, MAX_CH0_FRAME_LEN, MAX_STREAM_FRAME_LEN,
};
use sheepcote_proto::methods::{FeatureFlag, HelloParams};
use sheepcote_proto::openrpc::{
    bundle_split_openrpc_documents, generate_namespace_openrpc_document, generate_openrpc_document,
    generate_split_openrpc_documents, schema_is_backward_compatible, OPENRPC_NAMESPACES,
};
use sheepcote_proto::rpc::{
    canonical_params_bytes, ErrorKind, RpcError, RpcId, RpcMessage, RpcRequest, RpcResponse,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use tokio_util::codec::{Decoder, Encoder};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn schema_is_fresh() {
    let expected_files = generate_split_openrpc_documents();
    let schema_dir = workspace_root().join("schema").join("current");
    let legacy_single = workspace_root().join("schema").join("current.openrpc.json");

    if std::env::var("UPDATE_SCHEMA").as_deref() == Ok("1") {
        std::fs::create_dir_all(&schema_dir).unwrap();
        let expected_names: BTreeSet<&String> = expected_files.keys().collect();
        if let Ok(entries) = std::fs::read_dir(&schema_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !expected_names.contains(&name) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        for (filename, doc) in &expected_files {
            let pretty = serde_json::to_string_pretty(doc).unwrap() + "\n";
            std::fs::write(schema_dir.join(filename), &pretty).unwrap();
        }
        if legacy_single.exists() {
            let _ = std::fs::remove_file(&legacy_single);
        }
        return;
    }

    assert!(
        !legacy_single.exists(),
        "legacy schema/current.openrpc.json still exists; remove it or run UPDATE_SCHEMA=1"
    );

    let mut actual_names = BTreeSet::new();
    let entries = std::fs::read_dir(&schema_dir).unwrap_or_else(|e| {
        panic!(
            "Failed to read {}: {e}. Run `UPDATE_SCHEMA=1 cargo test -p sheepcote-proto --test schema_guard`",
            schema_dir.display()
        )
    });
    for entry in entries {
        let entry = entry.unwrap();
        actual_names.insert(entry.file_name().to_string_lossy().into_owned());
    }
    let expected_names: BTreeSet<String> = expected_files.keys().cloned().collect();
    assert_eq!(
        actual_names, expected_names,
        "schema/current/ file set mismatch; regenerate with UPDATE_SCHEMA=1"
    );

    for (filename, doc) in &expected_files {
        let pretty = serde_json::to_string_pretty(doc).unwrap() + "\n";
        let path = schema_dir.join(filename);
        let on_disk = std::fs::read_to_string(&path).unwrap_or_else(|e| {
            panic!("Failed to read {}: {e}", path.display());
        });
        assert_eq!(
            on_disk, pretty,
            "schema/current/{filename} is stale; regenerate with UPDATE_SCHEMA=1"
        );
    }
}

#[test]
fn schema_backward_compatibility_guard() {
    let released_dir = workspace_root().join("schema").join("released");
    let released_single = workspace_root()
        .join("schema")
        .join("released.openrpc.json");
    let current = generate_openrpc_document();

    // Verify self-compatibility and negative detection regardless of whether released exists yet.
    assert!(schema_is_backward_compatible(&current, &current).is_ok());

    let mut broken = current.clone();
    broken
        .get_mut("methods")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .retain(|m| m.get("name").and_then(|v| v.as_str()) != Some("system.ping"));
    let errs = schema_is_backward_compatible(&current, &broken).unwrap_err();
    assert!(errs.iter().any(|e| e.contains("system.ping")));

    let released = if released_dir.is_dir() {
        let mut map = BTreeMap::new();
        for entry in std::fs::read_dir(&released_dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".json") {
                let val: serde_json::Value =
                    serde_json::from_str(&std::fs::read_to_string(entry.path()).unwrap()).unwrap();
                map.insert(name, val);
            }
        }
        bundle_split_openrpc_documents(&map).expect("failed bundling schema/released/ directory")
    } else if released_single.exists() {
        serde_json::from_str(&std::fs::read_to_string(&released_single).unwrap()).unwrap()
    } else {
        // Pre-v1.0: skip released check until schema/released/ is frozen.
        return;
    };
    schema_is_backward_compatible(&released, &current)
        .expect("breaking schema change against released OpenRPC schema");
}

#[test]
fn openrpc_refs_are_deduplicated_and_valid() {
    let doc = generate_openrpc_document();

    fn walk_and_check(root: &serde_json::Value, node: &serde_json::Value, path: &str) {
        match node {
            serde_json::Value::Object(map) => {
                assert!(
                    !map.contains_key("definitions"),
                    "unexpected inline `definitions` found at {path}; all subschemas must be hoisted into #/components/schemas/"
                );
                if let Some(ref_str) = map.get("$ref").and_then(|v| v.as_str()) {
                    let ptr = ref_str
                        .strip_prefix('#')
                        .unwrap_or_else(|| panic!("non-local $ref `{ref_str}` at {path}"));
                    assert!(
                        root.pointer(ptr).is_some(),
                        "dangling $ref `{ref_str}` at {path}"
                    );
                }
                for (k, v) in map {
                    walk_and_check(root, v, &format!("{path}/{k}"));
                }
            }
            serde_json::Value::Array(arr) => {
                for (idx, v) in arr.iter().enumerate() {
                    walk_and_check(root, v, &format!("{path}[{idx}]"));
                }
            }
            _ => {}
        }
    }

    walk_and_check(&doc, &doc, "");

    // Verify `schema_is_backward_compatible` detects breaking changes through `$ref`.
    let mut added_req = doc.clone();
    added_req["components"]["schemas"]["HelloParams"]["required"] = json!(["features", "new_req"]);
    let errs = schema_is_backward_compatible(&doc, &added_req).unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.contains("system.hello") && e.contains("new_req")),
        "expected breaking required param detection through $ref, got: {errs:?}"
    );

    let mut removed_prop = doc.clone();
    removed_prop["components"]["schemas"]["HelloResult"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove("protocol_generation");
    let errs = schema_is_backward_compatible(&doc, &removed_prop).unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.contains("system.hello") && e.contains("protocol_generation")),
        "expected breaking removed result property detection through $ref, got: {errs:?}"
    );

    // Cross-format compatibility: legacy inline schema vs new `$ref` schema.
    let legacy_inline = json!({
        "methods": [
            {
                "name": "system.hello",
                "params": [{
                    "name": "params",
                    "schema": { "type": "object", "properties": {}, "required": [] }
                }],
                "result": {
                    "name": "result",
                    "schema": {
                        "type": "object",
                        "properties": {
                            "protocol_generation": { "type": "integer" }
                        }
                    }
                }
            }
        ]
    });
    assert!(schema_is_backward_compatible(&legacy_inline, &doc).is_ok());

    // Verify split multi-file layout round-trips identically to the bundled single document,
    // and every cross-file `$ref` resolves cleanly.
    let split = generate_split_openrpc_documents();
    assert_eq!(split.len(), OPENRPC_NAMESPACES.len() + 2);
    for (filename, file_doc) in &split {
        fn check_split_refs(
            all_files: &BTreeMap<String, serde_json::Value>,
            cur_file: &str,
            cur_doc: &serde_json::Value,
            node: &serde_json::Value,
            path: &str,
        ) {
            match node {
                serde_json::Value::Object(map) => {
                    assert!(
                        !map.contains_key("definitions"),
                        "unexpected inline `definitions` in {cur_file}:{path}"
                    );
                    if let Some(ref_str) = map.get("$ref").and_then(|v| v.as_str()) {
                        if let Some(ptr) = ref_str.strip_prefix('#') {
                            assert!(
                                cur_doc.pointer(ptr).is_some(),
                                "dangling local $ref `{ref_str}` in {cur_file}:{path}"
                            );
                        } else if let Some((file_part, ptr)) = ref_str.split_once('#') {
                            let target_name = file_part.trim_start_matches("./");
                            let target_doc = all_files.get(target_name).unwrap_or_else(|| {
                                panic!("missing target file `{target_name}` referenced by `{ref_str}` in {cur_file}:{path}")
                            });
                            assert!(
                                target_doc.pointer(ptr).is_some(),
                                "dangling cross-file $ref `{ref_str}` in {cur_file}:{path}"
                            );
                        } else {
                            let target_name = ref_str.trim_start_matches("./");
                            assert!(
                                all_files.contains_key(target_name),
                                "missing target file `{target_name}` referenced by `{ref_str}` in {cur_file}:{path}"
                            );
                        }
                    }
                    for (k, v) in map {
                        check_split_refs(all_files, cur_file, cur_doc, v, &format!("{path}/{k}"));
                    }
                }
                serde_json::Value::Array(arr) => {
                    for (idx, v) in arr.iter().enumerate() {
                        check_split_refs(
                            all_files,
                            cur_file,
                            cur_doc,
                            v,
                            &format!("{path}[{idx}]"),
                        );
                    }
                }
                _ => {}
            }
        }
        check_split_refs(&split, filename, file_doc, file_doc, "");
    }

    let rebundled = bundle_split_openrpc_documents(&split).unwrap();
    assert_eq!(
        rebundled, doc,
        "re-bundling schema/current/ must match generate_openrpc_document() verbatim"
    );

    // Verify per-namespace self-contained export has zero dangling refs.
    for &ns in OPENRPC_NAMESPACES {
        let ns_doc = generate_namespace_openrpc_document(ns).unwrap();
        walk_and_check(&ns_doc, &ns_doc, ns);
    }
    assert!(generate_namespace_openrpc_document("nonexistent").is_none());
}

#[test]
fn strict_jsonrpc_and_meta_nesting() {
    // Valid strict request with params._meta
    let raw = br#"{
        "jsonrpc": "2.0",
        "id": 7,
        "method": "inbox.send",
        "params": {
            "_meta": {
                "idempotency_key": "idem-1",
                "trace_id": "tr-1",
                "custom_ext": "v1x-placeholder"
            },
            "payload": {"b": 1, "a": 2}
        }
    }"#;
    let msg = RpcMessage::parse_slice(raw).unwrap();
    let RpcMessage::Request(req) = msg else {
        panic!("expected request");
    };
    let meta = req.extract_meta().unwrap().unwrap();
    assert_eq!(meta.idempotency_key.as_deref(), Some("idem-1"));
    assert_eq!(meta.trace_id.as_deref(), Some("tr-1"));
    assert_eq!(
        meta.extra.get("custom_ext"),
        Some(&json!("v1x-placeholder"))
    );

    // Top-level unknown field (e.g., top-level idempotency_key) must be rejected.
    let bad_top = br#"{
        "jsonrpc": "2.0",
        "id": 1,
        "method": "system.ping",
        "idempotency_key": "forbidden-here",
        "params": {}
    }"#;
    assert!(RpcMessage::parse_slice(bad_top).is_err());

    // Batch arrays must be rejected.
    let batch = br#"[{"jsonrpc":"2.0","id":1,"method":"system.ping","params":{}}]"#;
    assert!(RpcMessage::parse_slice(batch).is_err());

    // Canonical parameter hashing ignores _meta and sorts keys deterministically.
    let p1 = json!({"_meta": {"trace_id": "a"}, "z": 1, "a": {"y": 2, "x": 3}});
    let p2 = json!({"_meta": {"trace_id": "b"}, "a": {"x": 3, "y": 2}, "z": 1});
    assert_eq!(canonical_params_bytes(&p1), canonical_params_bytes(&p2));
}

#[test]
fn native_hello_schema_purity_and_open_enums() {
    // Native HelloParams uses FeatureFlag::FramedBinary (no herdr `framed` field)
    let h: HelloParams = serde_json::from_value(json!({
        "features": ["framed_binary", "automatic_input", "future_ext_flag"]
    }))
    .unwrap();
    assert!(h.wants_framed());
    assert!(h
        .features
        .contains(&FeatureFlag::Unknown("future_ext_flag".to_string())));

    // Passing legacy `framed: true` alone does NOT enable framing on native HelloParams
    let legacy_only: HelloParams = serde_json::from_value(json!({
        "framed": true
    }))
    .unwrap();
    assert!(!legacy_only.wants_framed());

    // Native OpenRPC document excludes herdr-core aliases (`server.status`, `HelloParams.framed`)
    let doc = generate_openrpc_document();
    let methods = doc["methods"].as_array().unwrap();
    let names: Vec<&str> = methods.iter().filter_map(|m| m["name"].as_str()).collect();
    assert!(!names.contains(&"server.status"));
    assert!(names.contains(&"system.status"));
    assert!(names.contains(&"rpc.discover"));

    let hello_method = methods
        .iter()
        .find(|m| m["name"] == "system.hello")
        .expect("system.hello registered");
    assert_eq!(
        hello_method["params"][0]["schema"]["$ref"],
        "#/components/schemas/HelloParams"
    );
    let hello_props = doc["components"]["schemas"]["HelloParams"]["properties"]
        .as_object()
        .unwrap();
    assert!(
        !hello_props.contains_key("framed"),
        "native system.hello schema must not contain herdr `framed` field"
    );

    // Open ErrorKind deserialization & -32099 fallback
    let unknown_kind: ErrorKind = serde_json::from_str("\"brand_new_future_err\"").unwrap();
    assert_eq!(
        unknown_kind,
        ErrorKind::Unknown("brand_new_future_err".to_string())
    );
    assert_eq!(unknown_kind.rpc_code(), -32099);

    let err = RpcError::from_kind(ErrorKind::Busy, "human typing").with_retry_after(2500);
    assert_eq!(err.code, -32006);
    assert_eq!(err.data.as_ref().unwrap().retry_after_ms, Some(2500));

    let resp = RpcResponse::err(Some(RpcId::Number(1)), err);
    let encoded = RpcMessage::Response(resp.clone()).to_vec().unwrap();
    assert_eq!(
        RpcMessage::parse_slice(&encoded).unwrap(),
        RpcMessage::Response(resp)
    );
}

#[cfg(feature = "herdr")]
#[test]
fn herdr_schema_is_fresh() {
    use sheepcote_proto::herdr::generate_herdr_openrpc_document;

    let doc = generate_herdr_openrpc_document();
    let pretty = serde_json::to_string_pretty(&doc).unwrap() + "\n";
    let schema_path = workspace_root().join("schema").join("herdr.openrpc.json");

    if std::env::var("UPDATE_HERDR_SCHEMA").as_deref() == Ok("1") {
        if let Some(parent) = schema_path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&schema_path, &pretty).unwrap();
        return;
    }

    let on_disk = std::fs::read_to_string(&schema_path).unwrap_or_else(|e| {
        panic!(
            "Failed to read {}: {e}. Run `UPDATE_HERDR_SCHEMA=1 cargo test -p sheepcote-proto --test schema_guard`",
            schema_path.display()
        )
    });
    assert_eq!(
        on_disk, pretty,
        "schema/herdr.openrpc.json is stale; regenerate with UPDATE_HERDR_SCHEMA=1"
    );
}

#[cfg(feature = "herdr")]
#[test]
fn herdr_schema_backward_compatibility_guard() {
    use sheepcote_proto::herdr::generate_herdr_openrpc_document;

    let released_path = workspace_root()
        .join("schema")
        .join("herdr.released.openrpc.json");
    let current = generate_herdr_openrpc_document();

    // Verify self-compatibility and negative breaking-change detection
    assert!(schema_is_backward_compatible(&current, &current).is_ok());

    let mut broken = current.clone();
    broken
        .get_mut("methods")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .retain(|m| m.get("name").and_then(|v| v.as_str()) != Some("server.status"));
    let errs = schema_is_backward_compatible(&current, &broken).unwrap_err();
    assert!(errs.iter().any(|e| e.contains("server.status")));

    if !released_path.exists() {
        // Pre-v1.0: skip released check until schema/herdr.released.openrpc.json is frozen.
        return;
    }
    let released: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&released_path).unwrap()).unwrap();
    schema_is_backward_compatible(&released, &current)
        .expect("breaking schema change against schema/herdr.released.openrpc.json");
}

#[cfg(feature = "herdr")]
#[test]
fn herdr_schema_matches_public_methods_and_components() {
    use sheepcote_proto::herdr::{
        generate_herdr_openrpc_document, herdr_public_method_names, HERDR_SCHEMA_VERSION,
    };

    let doc = generate_herdr_openrpc_document();
    assert_eq!(doc["openrpc"], "1.2.6");
    assert_eq!(doc["info"]["version"], HERDR_SCHEMA_VERSION);

    let names: Vec<&str> = doc["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    let expected = herdr_public_method_names();
    assert_eq!(names.len(), 31, "herdr public surface must have 31 methods");
    assert_eq!(names, expected);

    // Non-public internal compat methods & native-only methods must not leak into herdr.openrpc.json
    for excluded in [
        "exec",
        "doc.delete",
        "doc.list",
        "events.poll",
        "terminal.report_status",
        "system.hello",
        "system.status",
        "agent.list",
        "inbox.send",
        "store.get",
    ] {
        assert!(
            !names.contains(&excluded),
            "`{excluded}` must not appear in public schema/herdr.openrpc.json"
        );
    }

    let schemas = doc["components"]["schemas"].as_object().unwrap();
    for expected_comp in [
        "HerdrCoreInfo",
        "HerdrTerminal",
        "HerdrTerminalStatus",
        "HerdrTerminalForeground",
        "HerdrErrorKind",
        "HerdrErrorData",
        "HerdrEvent",
    ] {
        assert!(
            schemas.contains_key(expected_comp),
            "missing component schema `{expected_comp}`"
        );
    }
}

#[cfg(feature = "herdr")]
#[test]
fn herdr_dto_serde_roundtrip_and_aliases() {
    use sheepcote_proto::herdr::*;

    // HelloParams aliases & framing detection
    let h1: HerdrHelloParams = serde_json::from_value(json!({
        "framed": true,
        "generation": 1,
        "features": ["automatic_input"]
    }))
    .unwrap();
    assert!(h1.wants_framed());
    assert_eq!(h1.protocol_generation, Some(1));

    let h2: HerdrHelloParams = serde_json::from_value(json!({
        "features": ["framed_binary"]
    }))
    .unwrap();
    assert!(h2.wants_framed());

    let h3: HerdrHelloParams = serde_json::from_value(json!({})).unwrap();
    assert!(!h3.wants_framed());

    // Terminal target aliases (`target`, `id`, `terminal_id`, `machine` -> `on`)
    let t1: HerdrTerminalTargetParams =
        serde_json::from_value(json!({ "target": "box/t1", "machine": "m1" })).unwrap();
    assert_eq!(t1.terminal, "box/t1");
    assert_eq!(t1.on.as_deref(), Some("m1"));

    let t2: HerdrTerminalRunParams =
        serde_json::from_value(json!({ "cmd": "echo hi", "size": { "cols": 80, "rows": 24 } }))
            .unwrap();
    assert_eq!(t2.argv, Some(HerdrCommandSpec::Shell("echo hi".into())));
    assert_eq!(t2.size.unwrap().cols, Some(80));

    let t3: HerdrTerminalSendParams =
        serde_json::from_value(json!({ "id": "t2", "input": "ls", "force": true })).unwrap();
    assert_eq!(t3.terminal, "t2");
    assert_eq!(t3.text, "ls");
    assert_eq!(t3.force, Some(true));

    let w1: HerdrTerminalWaitParams =
        serde_json::from_value(json!({ "terminal": "t2", "until": "exited", "timeout": 2.5 }))
            .unwrap();
    assert_eq!(w1.until, Some(HerdrWaitUntil::Shorthand("exited".into())));

    // File, doc, put, machine aliases
    let fe: HerdrFileEditParams =
        serde_json::from_value(json!({ "path": "a.txt", "old_text": "a", "new_text": "b" }))
            .unwrap();
    assert_eq!(fe.old.as_deref(), Some("a"));
    assert_eq!(fe.new.as_deref(), Some("b"));

    let dg: HerdrDocGetParams = serde_json::from_value(json!({ "key": "layout" })).unwrap();
    assert_eq!(dg.name, "layout");

    let pb: HerdrTerminalPutBeginParams = serde_json::from_value(json!({
        "terminal_id": "t1",
        "filename": "a.bin",
        "size": 12
    }))
    .unwrap();
    assert_eq!(pb.terminal, "t1");
    assert_eq!(pb.name, "a.bin");
    assert_eq!(pb.bytes, Some(12));

    let pc: HerdrTerminalPutChunkParams =
        serde_json::from_value(json!({ "upload_id": "u1", "data_b64": "YWJj" })).unwrap();
    assert_eq!(pc.transfer, "u1");
    assert_eq!(pc.data.as_deref(), Some("YWJj"));

    let ma: HerdrMachineAddParams =
        serde_json::from_value(json!({ "machine_id": "m2", "command": "ssh" })).unwrap();
    assert_eq!(ma.name, "m2");
    assert_eq!(ma.via_command.as_deref(), Some("ssh"));

    // HerdrErrorKind complete coverage + open-enum roundtrip + From<&ErrorKind>
    let all_herdr_kinds = [
        HerdrErrorKind::NotFound,
        HerdrErrorKind::Conflict,
        HerdrErrorKind::InvalidParams,
        HerdrErrorKind::InvalidState,
        HerdrErrorKind::NotSupported,
        HerdrErrorKind::Busy,
        HerdrErrorKind::Blocked,
        HerdrErrorKind::Forbidden,
        HerdrErrorKind::Unauthorized,
        HerdrErrorKind::QuotaExceeded,
        HerdrErrorKind::RateLimited,
        HerdrErrorKind::Unavailable,
        HerdrErrorKind::Internal,
        HerdrErrorKind::Unknown("future_herdr_err".into()),
    ];
    for k in &all_herdr_kinds {
        let s = serde_json::to_string(k).unwrap();
        let parsed: HerdrErrorKind = serde_json::from_str(&s).unwrap();
        assert_eq!(&parsed, k);
        assert_eq!(&HerdrErrorKind::from_str_open(k.as_str()), k);
        let _ = k.rpc_code();
        let _ = k.default_retryable();
    }
    let all_native_kinds = [
        ErrorKind::NotFound,
        ErrorKind::Conflict,
        ErrorKind::InvalidParams,
        ErrorKind::UnsupportedMode,
        ErrorKind::Busy,
        ErrorKind::Blocked,
        ErrorKind::Forbidden,
        ErrorKind::Unauthorized,
        ErrorKind::QuotaExceeded,
        ErrorKind::RateLimited,
        ErrorKind::Unavailable,
        ErrorKind::Internal,
        ErrorKind::Unknown("custom_x".into()),
    ];
    for nk in &all_native_kinds {
        let hk = HerdrErrorKind::from(nk);
        if *nk == ErrorKind::UnsupportedMode {
            assert_eq!(hk, HerdrErrorKind::InvalidState);
        }
    }

    // HerdrEventNotification serialization roundtrip
    let notif = HerdrEventNotification::new(HerdrEvent::Doc {
        seq: 7,
        data: HerdrDocEventData {
            name: "layout".into(),
            version: 3,
        },
    });
    let val = serde_json::to_value(&notif).unwrap();
    assert_eq!(val["method"], "event");
    assert_eq!(val["params"]["type"], "doc");
    assert_eq!(val["params"]["seq"], 7);
    assert_eq!(val["params"]["data"]["name"], "layout");
    let roundtrip: HerdrEventNotification = serde_json::from_value(val).unwrap();
    assert_eq!(roundtrip, notif);
}

#[test]
fn frame_codec_roundtrip_dos_bounds_and_truncated_eof() {
    let mut codec = FrameCodec::new();
    let mut buf = BytesMut::new();

    let frames = vec![
        Frame::data(
            0,
            br#"{"jsonrpc":"2.0","id":1,"method":"system.ping"}"#.as_slice(),
        ),
        Frame::credit(3, 65536),
        Frame::close(
            3,
            Some(&ClosePayload {
                code: Some(0),
                reason: Some("ok".to_string()),
                exit_code: Some(0),
                signal: None,
                sha256: Some("abc".to_string()),
            }),
        )
        .unwrap(),
        Frame::resize(5, 120, 40),
        Frame::focus(5, FocusState::Gained),
        Frame::facts(
            5,
            &FactsPayload {
                cols: Some(120),
                rows: Some(40),
                cell_width_px: Some(9),
                cell_height_px: Some(18),
                cell: None,
                color_depth: Some(24),
                fg_color: Some("#eeeeee".to_string()),
                bg_color: Some("#111111".to_string()),
                cursor_color: None,
                readonly: Some(true),
            },
        )
        .unwrap(),
        Frame::automatic_input(5, b"\x1b[1;2R".as_slice()),
        Frame::stderr(7, b"stderr bytes".as_slice()),
    ];

    for f in &frames {
        codec.encode(f.clone(), &mut buf).unwrap();
    }

    for expected in &frames {
        let got = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(&got, expected);
    }
    assert!(codec.decode_eof(&mut buf).unwrap().is_none());

    // Verify control payload parsers
    assert_eq!(frames[1].parse_credit().unwrap(), 65536);
    assert_eq!(frames[2].parse_close().unwrap().unwrap().exit_code, Some(0));
    assert_eq!(frames[3].parse_resize().unwrap(), (120, 40));
    assert_eq!(frames[4].parse_focus().unwrap(), FocusState::Gained);
    assert_eq!(frames[5].parse_facts().unwrap().readonly, Some(true));

    // Anti-DoS: declaring a 2 MiB Ch 0 frame with only 9 bytes received must NOT reserve 2 MiB
    let mut dos_buf = BytesMut::with_capacity(16);
    dos_buf.put_u32_le(0);
    dos_buf.put_u8(FrameKind::Data as u8);
    dos_buf.put_u32_le(MAX_CH0_FRAME_LEN as u32);
    assert!(codec.decode(&mut dos_buf).unwrap().is_none());
    assert!(
        dos_buf.capacity() <= DECODE_RESERVE_CAP + 64,
        "excessive pre-allocation: {}",
        dos_buf.capacity()
    );

    // Truncated trailing frame at EOF must error
    let err = codec.decode_eof(&mut dos_buf).unwrap_err();
    assert!(matches!(err, FrameError::TruncatedFrame { remaining: 9 }));

    // Oversized Ch >= 1 frame must be rejected
    let mut big_stream = BytesMut::new();
    big_stream.put_u32_le(1);
    big_stream.put_u8(FrameKind::Data as u8);
    big_stream.put_u32_le((MAX_STREAM_FRAME_LEN + 1) as u32);
    assert!(matches!(
        codec.decode(&mut big_stream).unwrap_err(),
        FrameError::FrameTooLarge { channel: 1, .. }
    ));

    // Verify RpcRequest::ensure_trace_id
    let mut req = RpcRequest::new(RpcId::String("r1".into()), "system.ping", json!({}));
    req.ensure_trace_id("01JTEST");
    assert_eq!(
        req.extract_meta().unwrap().unwrap().trace_id.as_deref(),
        Some("01JTEST")
    );
}

#[test]
fn proto_methods_errors_and_frame_edge_cases() {
    use sheepcote_proto::methods::*;
    use sheepcote_proto::rpc::{strip_meta, RpcNotification};

    // FrameCodec custom limits & errors
    let mut codec = FrameCodec::with_limits(16, 8, 8);
    assert!(matches!(
        FrameKind::from_u8(255),
        Err(FrameError::UnknownKind(255))
    ));
    assert!(FrameKind::Credit.is_control());
    assert!(FrameKind::Close.is_control());
    assert!(FrameKind::Resize.is_control());
    assert!(FrameKind::Focus.is_control());
    assert!(FrameKind::Facts.is_control());
    assert!(!FrameKind::Data.is_control());
    assert!(!FrameKind::Stderr.is_control());
    assert!(!FrameKind::AutomaticInput.is_control());

    let mut bad_enc = BytesMut::new();
    assert!(matches!(
        codec.encode(Frame::data(0, vec![0u8; 32]), &mut bad_enc),
        Err(FrameError::FrameTooLarge { channel: 0, .. })
    ));
    assert!(matches!(
        codec.encode(Frame::data(2, vec![0u8; 16]), &mut bad_enc),
        Err(FrameError::FrameTooLarge { channel: 2, .. })
    ));

    // Parser error paths for Credit, Close, Resize, Focus, Facts
    let bad_credit = Frame::new(1, FrameKind::Credit, vec![1u8, 2]);
    assert!(bad_credit.parse_credit().is_err());
    let empty_close = Frame::close(1, None).unwrap();
    assert!(empty_close.parse_close().unwrap().is_none());
    let bad_close = Frame::new(1, FrameKind::Close, b"{bad".as_slice());
    assert!(bad_close.parse_close().is_err());
    assert!(Frame::data(1, b"{}".as_slice()).parse_close().is_err());
    assert!(Frame::data(1, [0u8; 4].as_slice()).parse_resize().is_err());
    assert!(Frame::resize(1, 80, 24).parse_resize().unwrap() == (80, 24));
    assert!(Frame::focus(1, FocusState::Lost).parse_focus().unwrap() == FocusState::Lost);
    assert!(Frame::new(1, FrameKind::Focus, vec![9])
        .parse_focus()
        .is_err());
    assert!(Frame::data(1, vec![0]).parse_focus().is_err());
    assert!(Frame::data(1, b"{}".as_slice()).parse_facts().is_err());
    assert!(Frame::new(1, FrameKind::Facts, b"{bad".as_slice())
        .parse_facts()
        .is_err());

    // RpcRequest, RpcNotification, RpcResponse, strip_meta, ErrorKind
    assert_eq!(RpcId::Number(42).to_string(), "42");
    assert_eq!(RpcId::String("id-1".into()).to_string(), "id-1");

    let mut bad_ver = RpcRequest::new(RpcId::Number(1), "system.ping", json!(null));
    bad_ver.jsonrpc = "1.0".into();
    assert!(bad_ver.validate().is_err());
    let empty_m = RpcRequest::new(RpcId::Number(1), "", json!({}));
    assert!(empty_m.validate().is_err());

    let mut null_req = RpcRequest::new(RpcId::Number(1), "system.ping", serde_json::Value::Null);
    null_req.ensure_trace_id("t-1");
    assert_eq!(
        null_req
            .extract_meta()
            .unwrap()
            .unwrap()
            .trace_id
            .as_deref(),
        Some("t-1")
    );
    // Non-object params skipped gracefully
    let mut arr_req = RpcRequest::new(RpcId::Number(1), "system.ping", json!([1, 2]));
    arr_req.ensure_trace_id("t-2");
    assert_eq!(strip_meta(&serde_json::Value::Null), json!({}));
    assert_eq!(strip_meta(&json!([1, 2])), json!([1, 2]));

    let mut bad_notif = RpcNotification::new("events.emit", json!({}));
    assert!(bad_notif.validate().is_ok());
    bad_notif.jsonrpc = "1.0".into();
    assert!(bad_notif.validate().is_err());

    // Parse all RpcMessage invalid branches
    assert!(RpcMessage::parse_slice(b"not json").is_err());
    assert!(
        RpcMessage::parse_slice(br#"{"jsonrpc":"2.0","id":1,"method":"a","result":{}}"#).is_err()
    );
    assert!(RpcMessage::parse_slice(br#"{"jsonrpc":"2.0"}"#).is_err());
    assert!(RpcMessage::parse_slice(br#"{"jsonrpc":"1.0","id":1,"result":{}}"#).is_err());
    let notif_bytes = RpcMessage::Notification(RpcNotification::new("n", json!({"_meta": null})))
        .to_vec()
        .unwrap();
    assert!(matches!(
        RpcMessage::parse_slice(&notif_bytes).unwrap(),
        RpcMessage::Notification(_)
    ));

    // All ErrorKind variants + code-only kind() fallback
    let all_kinds = [
        ErrorKind::InvalidParams,
        ErrorKind::Internal,
        ErrorKind::NotFound,
        ErrorKind::Unauthorized,
        ErrorKind::Forbidden,
        ErrorKind::Conflict,
        ErrorKind::Blocked,
        ErrorKind::Busy,
        ErrorKind::Unavailable,
        ErrorKind::UnsupportedMode,
        ErrorKind::QuotaExceeded,
        ErrorKind::RateLimited,
        ErrorKind::Unknown("custom".into()),
    ];
    for k in &all_kinds {
        let s = k.as_str();
        assert_eq!(&ErrorKind::from_str_open(s), k);
        let err = RpcError::from_kind(k.clone(), "h").with_details(json!({"k": 1}));
        assert_eq!(err.kind(), *k);
        assert!(err.to_string().contains("RPC error"));
        let _ = k.default_retryable();
        // Code fallback without data
        let nodata = RpcError {
            code: k.rpc_code(),
            message: "x".into(),
            data: None,
        };
        let _ = nodata.kind();
    }

    // EventCursor, EventScope, EventPayload, InboxState, FeatureFlag, PrincipalRecord, clamp_list_limit
    let cur = EventCursor::parse_sse_id("ep_123:42").unwrap();
    assert_eq!(cur.epoch_id, "ep_123");
    assert_eq!(cur.seq, 42);
    assert_eq!(cur.to_sse_id(), "ep_123:42");
    assert!(EventCursor::parse_sse_id(":42").is_none());
    assert!(EventCursor::parse_sse_id("nocolon").is_none());
    assert!(EventCursor::parse_sse_id("ep:nan").is_none());

    for s in EventScope::ALL {
        let txt = match s {
            EventScope::Terminal => "terminal",
            EventScope::Agent => "agent",
            EventScope::Inbox => "inbox",
            EventScope::Store => "store",
            EventScope::Machine => "machine",
        };
        assert_eq!(EventScope::from_str_opt(txt), Some(s));
    }
    assert!(EventScope::from_str_opt("unknown").is_none());

    let payloads = [
        EventPayload::TerminalStatusChanged {
            machine_id: "m".into(),
            terminal_id: "t".into(),
            status: TerminalStatus::Working,
            turn: 1,
        },
        EventPayload::TerminalForegroundChanged {
            machine_id: "m".into(),
            terminal_id: "t".into(),
            foreground: Some(sheepcote_proto::methods::TerminalForeground {
                pid: 42,
                name: "zsh".into(),
                argv: vec!["zsh".into()],
                cwd: "/tmp".into(),
            }),
        },
        EventPayload::TerminalExited {
            machine_id: "m".into(),
            terminal_id: "t".into(),
            exit_code: Some(0),
            signal: None,
        },
        EventPayload::AgentPresenceChanged {
            agent_id: "a".into(),
            presence: AgentPresence::Online,
            machine_id: None,
        },
        EventPayload::InboxStateChanged {
            msg_id: "m".into(),
            thread_id: None,
            agent_id: "a".into(),
            state: InboxState::Delivered,
            reason: None,
        },
        EventPayload::InboxCancelRequested {
            msg_id: "m".into(),
            agent_id: "a".into(),
        },
        EventPayload::StoreUpdated {
            namespace: "n".into(),
            key: "k".into(),
            version: 1,
            sha256: "s".into(),
        },
        EventPayload::StoreDeleted {
            namespace: "n".into(),
            key: "k".into(),
            version: 2,
        },
        EventPayload::MachineConnectionChanged {
            machine_id: "m".into(),
            online: true,
        },
        EventPayload::ResyncRequired {
            new_epoch_id: "ep".into(),
            current_seq: 1,
            dropped_count: 2,
            affected_scopes: vec![EventScope::Inbox],
        },
    ];
    for p in &payloads {
        let _ = p.scope();
    }

    for i in 0..=6u8 {
        if let Some(st) = InboxState::from_u8(i) {
            assert_eq!(st.as_u8(), i);
            let _ = st.is_terminal();
            let _ = st.is_leased();
        }
    }

    let flags = [
        FeatureFlag::FramedBinary,
        FeatureFlag::AutomaticInput,
        FeatureFlag::ResizeNotifications,
        FeatureFlag::LongPoll,
        FeatureFlag::Idempotency,
        FeatureFlag::ReverseTunnel,
        FeatureFlag::ExecStderrFrame,
        FeatureFlag::Unknown("x".into()),
    ];
    for f in &flags {
        assert_eq!(&FeatureFlag::from_str_open(f.as_str()), f);
    }

    assert!(NamespaceAccess::Read.allows_read());
    assert!(!NamespaceAccess::Read.allows_write());
    assert!(!NamespaceAccess::Write.allows_read());
    assert!(NamespaceAccess::Write.allows_write());
    assert!(NamespaceAccess::ReadWrite.allows_read());
    assert!(NamespaceAccess::ReadWrite.allows_write());

    let p = PrincipalRecord::local_admin();
    assert!(p.is_admin());
    assert!(!p.is_node());
    let mut node = PrincipalRecord {
        id: "n".into(),
        roles: vec!["node".into()],
        token_hashes: vec!["h1".into()],
        ..Default::default()
    };
    assert!(node.is_node());
    assert_eq!(node.redacted().token_hashes, vec!["[REDACTED]"]);
    node.roles.clear();
    assert!(!node.is_admin());

    assert_eq!(clamp_list_limit(None), DEFAULT_LIST_LIMIT as usize);
    assert_eq!(clamp_list_limit(Some(0)), 1);
    assert_eq!(clamp_list_limit(Some(999)), MAX_LIST_LIMIT as usize);

    for (s, st) in [
        ("idle", Some(TerminalStatus::Idle)),
        ("working", Some(TerminalStatus::Working)),
        ("done", Some(TerminalStatus::Done)),
        ("blocked", Some(TerminalStatus::Blocked)),
        ("error", Some(TerminalStatus::Error)),
        ("unknown", None),
    ] {
        assert_eq!(TerminalStatus::from_osc_str(s), st);
    }
}
