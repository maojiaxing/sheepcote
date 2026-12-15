//! End-to-end integration tests for the `herdr-core` compatible transport layer
//! backed by a real `CloudRuntime` (Standalone local worker) + `serve_herdr`.

#![cfg(unix)]

use base64::Engine;
use bytes::BytesMut;
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use sheepcote_core::config::{CloudConfig, CloudRole, WorkerConfig};
use sheepcote_core::local_ipc::LocalIpcStream;
use sheepcote_core::ports::{CallContext, PrincipalRecord, RpcDispatcher, TransportKind};
use sheepcote_proto::frame::{Frame, FrameKind};
use sheepcote_proto::rpc::{RpcId, RpcRequest};
use sheepcote_runtime::{
    spawn_framed_session, CloudRuntime, SessionConfig, SessionRegistry, WorkerRuntime,
};
use sheepcote_transport::herdr::codec::herdr_wire_codec;
use sheepcote_transport::herdr::{
    query_herdr_schema, serve_herdr, HerdrConfig, HerdrFramedTransport,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::codec::{Encoder, FramedRead, FramedWrite};

fn sheepcote_bin() -> PathBuf {
    let exe_suffix = std::env::consts::EXE_SUFFIX;
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("target"));
    let candidate = target_dir
        .join("debug")
        .join(format!("sheepcote{exe_suffix}"));
    if candidate.exists() {
        return candidate;
    }
    let status = std::process::Command::new(env!("CARGO"))
        .args(["build", "--offline", "--bin", "sheepcote"])
        .status()
        .expect("build sheepcote binary");
    assert!(status.success(), "failed building sheepcote binary");
    candidate
}

async fn start_standalone_cloud_with_herdr() -> (
    TempDir,
    PathBuf,
    PathBuf,
    Arc<CloudRuntime>,
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let dir = TempDir::new().expect("tempdir");
    let cloud_state = dir.path().join("cloud");
    let worker_state = dir.path().join("worker");
    let work_root = dir.path().join("work");
    std::fs::create_dir_all(&work_root).unwrap();

    let cloud_cfg = CloudConfig {
        role: CloudRole::Standalone,
        state_dir: cloud_state,
        ..CloudConfig::default()
    };
    let cloud = CloudRuntime::start(cloud_cfg, None, None).await.unwrap();

    let worker_cfg = WorkerConfig {
        state_dir: worker_state,
        machine_allowed_roots: vec![work_root.clone()],
        allowed_exec_prefixes: vec![vec!["sh".into()], vec!["cat".into()]],
        ..WorkerConfig::default()
    };
    let worker =
        WorkerRuntime::new("local".to_string(), worker_cfg, Some(sheepcote_bin()), None).unwrap();
    cloud.attach_local_worker(worker);

    let sock_path = dir.path().join("herdr-test.sock");
    let herdr_cfg = HerdrConfig {
        socket_path: Some(sock_path.clone()),
        session_name: "test".to_string(),
        ..HerdrConfig::default()
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let cloud_c = Arc::clone(&cloud);
    let server_task = tokio::spawn(async move {
        let _ = serve_herdr(herdr_cfg, cloud_c.clone(), cloud_c, shutdown_rx).await;
    });

    // Wait until socket binds
    for _ in 0..50 {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sock_path.exists(), "herdr socket did not bind");

    (dir, sock_path, work_root, cloud, shutdown_tx, server_task)
}

async fn plain_rpc(
    writer: &mut tokio::io::WriteHalf<LocalIpcStream>,
    reader: &mut BufReader<tokio::io::ReadHalf<LocalIpcStream>>,
    id: i64,
    method: &str,
    params: Value,
) -> Value {
    let req = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    let mut bytes = serde_json::to_vec(&req).unwrap();
    bytes.push(b'\n');
    writer.write_all(&bytes).await.unwrap();
    writer.flush().await.unwrap();

    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    serde_json::from_str(line.trim()).expect("valid JSON-RPC response")
}

async fn framed_rpc<R, W>(
    reader: &mut FramedRead<R, sheepcote_proto::frame::FrameCodec>,
    writer: &mut FramedWrite<W, sheepcote_proto::frame::FrameCodec>,
    id: i64,
    method: &str,
    params: Value,
) -> Value
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let request = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    writer
        .send(Frame::data(0, serde_json::to_vec(&request).unwrap()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = reader.next().await.unwrap().unwrap();
            if frame.channel == 0 && frame.kind == FrameKind::Data {
                let response: Value = serde_json::from_slice(&frame.payload).unwrap();
                if response.get("id").and_then(Value::as_i64) == Some(id) {
                    return response;
                }
            }
        }
    })
    .await
    .expect("framed RPC response")
}

#[cfg(unix)]
#[tokio::test]
async fn app_reopen_lists_and_attaches_existing_terminal_with_legacy_layout() {
    let (_dir, sock_path, _work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let hello = plain_rpc(
        &mut write_half,
        &mut reader,
        1,
        "hello",
        json!({ "framed": true }),
    )
    .await;
    assert_eq!(hello["result"]["framed"], true);
    let mut frame_reader = FramedRead::new(reader, herdr_wire_codec());
    let mut frame_writer = FramedWrite::new(write_half, herdr_wire_codec());

    let started = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        2,
        "terminal.run",
        json!({ "argv": ["sh", "-c", "exec sleep 60"], "keep": true }),
    )
    .await;
    assert!(started.get("error").is_none(), "terminal.run: {started}");
    let internal_id = started["result"]["terminal_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let legacy_layout = json!({
        "spaces": [{
            "id": "space-1",
            "tabs": [{
                "id": "tab-1",
                "root": {
                    "id": "pane-1",
                    "type": "block",
                    "content": { "terminal": internal_id }
                }
            }]
        }]
    });
    let written = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        3,
        "doc.set",
        json!({ "name": "herdr-app", "value": legacy_layout, "version": 0 }),
    )
    .await;
    assert!(
        written.get("error").is_none(),
        "legacy layout save: {written}"
    );

    // Closing the app's session must not kill its running PTY.
    drop(frame_writer);
    drop(frame_reader);

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let hello = plain_rpc(
        &mut write_half,
        &mut reader,
        1,
        "hello",
        json!({ "framed": true }),
    )
    .await;
    assert_eq!(hello["result"]["framed"], true);
    let mut frame_reader = FramedRead::new(reader, herdr_wire_codec());
    let mut frame_writer = FramedWrite::new(write_half, herdr_wire_codec());

    let subscription = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        2,
        "events.subscribe",
        json!({}),
    )
    .await;
    assert!(
        subscription.get("error").is_none(),
        "subscribe: {subscription}"
    );
    let address = subscription["result"]["terminals"][0]["address"]
        .as_str()
        .expect("live terminal address")
        .to_owned();
    assert!(address.starts_with('t'));
    assert_ne!(address, internal_id);

    let document = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        3,
        "doc.get",
        json!({ "name": "herdr-app" }),
    )
    .await;
    assert_eq!(
        document["result"]["value"]["spaces"][0]["tabs"][0]["root"]["content"]["terminal"],
        address
    );

    let attach = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        4,
        "terminal.attach",
        json!({ "terminal": address, "cols": 80, "rows": 24 }),
    )
    .await;
    assert!(attach.get("error").is_none(), "reattach: {attach}");
    assert_eq!(attach["result"]["terminal"]["address"], address);
    assert_eq!(attach["result"]["terminal"]["terminal_id"], internal_id);
    assert!(attach["result"]["channel"].as_u64().is_some());

    let killed = framed_rpc(
        &mut frame_reader,
        &mut frame_writer,
        5,
        "terminal.kill",
        json!({ "terminal": address }),
    )
    .await;
    assert!(killed.get("error").is_none(), "cleanup terminal: {killed}");

    drop(frame_writer);
    drop(frame_reader);
    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;
}

#[tokio::test]
async fn plain_mode_status_docs_cas_exec_file_and_schema() {
    let (_dir, sock_path, work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (r, mut w) = tokio::io::split(stream);
    let mut br = BufReader::new(r);

    // 1. server.status
    let st = plain_rpc(&mut w, &mut br, 1, "server.status", json!({})).await;
    assert!(st.get("error").is_none());
    assert_eq!(st["result"]["role"], "standalone");
    assert!(st["result"]["pid"].as_u64().is_some());

    // 2. rpc.discover via query_herdr_schema helper (independent 31-method herdr schema)
    let schema = query_herdr_schema(&sock_path).await.unwrap();
    let method_names: Vec<&str> = schema["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert_eq!(method_names.len(), 31);
    assert_eq!(
        method_names,
        sheepcote_proto::herdr::herdr_public_method_names()
    );
    for expected in [
        "hello",
        "server.status",
        "terminal.run",
        "terminal.attach",
        "terminal.put_begin",
        "machine.exec",
        "doc.get",
        "doc.set",
        "events.subscribe",
        "file.read",
        "file.write",
        "file.edit",
    ] {
        assert!(
            method_names.contains(&expected),
            "missing `{expected}` in herdr OpenRPC schema"
        );
    }
    assert!(
        !method_names.contains(&"exec"),
        "non-public legacy `exec` must not appear in public herdr OpenRPC schema"
    );

    // 3. template.* and undeclared native methods return -32601; framed-only methods return invalid_state in Plain mode
    let tmpl = plain_rpc(&mut w, &mut br, 2, "template.list", json!({})).await;
    assert_eq!(tmpl["error"]["data"]["kind"], "not_supported");

    let native_rejected = plain_rpc(&mut w, &mut br, 22, "agent.list", json!({})).await;
    assert_eq!(native_rejected["error"]["code"], -32601);
    assert_eq!(native_rejected["error"]["data"]["kind"], "not_supported");

    let att = plain_rpc(
        &mut w,
        &mut br,
        3,
        "terminal.attach",
        json!({ "terminal": "t1" }),
    )
    .await;
    assert_eq!(att["error"]["data"]["kind"], "invalid_state");

    let put_plain = plain_rpc(
        &mut w,
        &mut br,
        4,
        "terminal.put_begin",
        json!({ "terminal": "t1", "filename": "a.txt" }),
    )
    .await;
    assert_eq!(put_plain["error"]["data"]["kind"], "invalid_state");

    // 4. doc.get / doc.set CAS + null preserves monotonic version
    let g0 = plain_rpc(&mut w, &mut br, 10, "doc.get", json!({ "name": "layout" })).await;
    assert!(g0.get("error").is_none());
    assert_eq!(g0["result"]["value"], Value::Null);
    assert_eq!(g0["result"]["version"], 0);

    let s1 = plain_rpc(
        &mut w,
        &mut br,
        11,
        "doc.set",
        json!({ "name": "layout", "value": { "panes": ["t1"] }, "version": 0 }),
    )
    .await;
    assert!(s1.get("error").is_none(), "s1: {s1}");
    assert_eq!(s1["result"]["version"], 1);

    let g1 = plain_rpc(&mut w, &mut br, 12, "doc.get", json!({ "name": "layout" })).await;
    assert_eq!(g1["result"]["version"], 1);
    assert_eq!(g1["result"]["value"]["panes"][0], "t1");

    // Stale CAS write must fail with conflict + current_version = 1
    let conflict = plain_rpc(
        &mut w,
        &mut br,
        13,
        "doc.set",
        json!({ "name": "layout", "value": { "panes": ["stale"] }, "version": 0 }),
    )
    .await;
    assert_eq!(conflict["error"]["data"]["kind"], "conflict");
    assert_eq!(conflict["error"]["data"]["current_version"], 1);

    // Writing value: null clears value while preserving monotonic version (1 -> 2)
    let s_null = plain_rpc(
        &mut w,
        &mut br,
        14,
        "doc.set",
        json!({ "name": "layout", "value": null, "version": 1 }),
    )
    .await;
    assert_eq!(s_null["result"]["version"], 2);

    let g2 = plain_rpc(&mut w, &mut br, 15, "doc.get", json!({ "name": "layout" })).await;
    assert_eq!(g2["result"]["value"], Value::Null);
    assert_eq!(g2["result"]["version"], 2);

    let stale_after_null = plain_rpc(
        &mut w,
        &mut br,
        16,
        "doc.set",
        json!({ "name": "layout", "value": { "recreate": true }, "version": 0 }),
    )
    .await;
    assert_eq!(stale_after_null["error"]["data"]["kind"], "conflict");
    assert_eq!(stale_after_null["error"]["data"]["current_version"], 2);

    // Unrelated store namespace must not appear in doc.list
    let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::LocalIpc, 0);
    let _ = cloud
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(999),
                "store.put",
                json!({
                    "namespace": "other_ns",
                    "key": "secret",
                    "content_utf8": "hidden"
                }),
            ),
        )
        .await;
    let dlist = plain_rpc(&mut w, &mut br, 17, "doc.list", json!({})).await;
    let doc_names: Vec<&str> = dlist["result"]["docs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|d| d["name"].as_str())
        .collect();
    assert_eq!(doc_names, vec!["layout"]);

    // 5. exec -> machine.exec (decoded stdout/stderr)
    let ex = plain_rpc(
        &mut w,
        &mut br,
        20,
        "exec",
        json!({ "argv": ["sh", "-c", "printf 'out-ok'; printf 'err-ok' >&2"] }),
    )
    .await;
    assert!(ex.get("error").is_none(), "exec: {ex}");
    assert_eq!(ex["result"]["exit_code"], 0);
    assert_eq!(ex["result"]["stdout"], "out-ok");
    assert_eq!(ex["result"]["stderr"], "err-ok");

    // 6. file.write / file.read / file.edit
    let target_file = work_root.join("sub").join("hello.txt");
    let fw = plain_rpc(
        &mut w,
        &mut br,
        30,
        "file.write",
        json!({ "path": target_file.to_string_lossy(), "content": "hello world\n" }),
    )
    .await;
    assert!(fw.get("error").is_none(), "file.write: {fw}");

    let fe = plain_rpc(
        &mut w,
        &mut br,
        31,
        "file.edit",
        json!({ "path": target_file.to_string_lossy(), "old": "world", "new": "herdr" }),
    )
    .await;
    assert!(fe.get("error").is_none(), "file.edit: {fe}");

    let fr = plain_rpc(
        &mut w,
        &mut br,
        32,
        "file.read",
        json!({ "path": target_file.to_string_lossy() }),
    )
    .await;
    assert!(fr.get("error").is_none(), "file.read: {fr}");
    assert_eq!(fr["result"]["content"], "hello herdr\n");

    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;
}

#[tokio::test]
async fn framed_upgrade_events_doc_notifications_pty_attach_and_put_upload() {
    let (_dir, sock_path, _work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (r, mut w) = tokio::io::split(stream);

    // Sticky-packet upgrade: write hello{framed:true}\n + first Ch 0 events.subscribe frame together
    let mut init_buf = BytesMut::from(
        &br#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"framed":true}}"#[..],
    );
    init_buf.extend_from_slice(b"\n");

    let sub_req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "events.subscribe",
        "params": { "docs": ["layout", "ws.*"] }
    });
    let mut enc = herdr_wire_codec();
    enc.encode(
        Frame::data(0, serde_json::to_vec(&sub_req).unwrap()),
        &mut init_buf,
    )
    .unwrap();

    w.write_all(&init_buf).await.unwrap();
    w.flush().await.unwrap();

    // Read the Plain NDJSON hello reply first, keeping any buffered post-hello bytes via BufReader
    let mut br = BufReader::new(r);
    let mut hello_line = String::new();
    br.read_line(&mut hello_line).await.unwrap();
    let hello_resp: Value = serde_json::from_str(hello_line.trim()).unwrap();
    assert_eq!(hello_resp["id"], 1);
    assert_eq!(hello_resp["result"]["framed"], true);

    // Switch client side into 9-byte Framed mode using the remaining BufReader
    let mut frame_r = FramedRead::new(br, herdr_wire_codec());
    let mut frame_w = FramedWrite::new(w, herdr_wire_codec());

    // Helper: read next Ch 0 JSON message (skipping non-Ch0 or collecting as needed)
    async fn recv_ch0<R: tokio::io::AsyncRead + Unpin>(
        fr: &mut FramedRead<R, sheepcote_proto::frame::FrameCodec>,
    ) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let f = fr.next().await.expect("stream open").expect("valid frame");
                if f.channel == 0 && f.kind == FrameKind::Data {
                    return serde_json::from_slice::<Value>(&f.payload).unwrap();
                }
            }
        })
        .await
        .expect("timeout awaiting Ch 0 message")
    }

    // Expect events.subscribe response (id = 2) with upstream { channel, seq, terminals }
    let sub_resp = recv_ch0(&mut frame_r).await;
    assert_eq!(sub_resp["id"], 2);
    assert_eq!(sub_resp["result"]["subscribed"], true);
    let event_ch = sub_resp["result"]["channel"].as_u64().unwrap() as u32;
    assert!(event_ch >= 1);
    assert!(sub_resp["result"]["seq"].as_u64().is_some());
    assert!(sub_resp["result"]["terminals"].is_array());

    // Trigger doc.set on matching ("layout", "ws.main") and non-matching ("ignored") docs
    for (id, name, val) in [
        (3, "ignored", json!({"skip": true})),
        (4, "layout", json!({"tabs": 2})),
        (5, "ws.main", json!({"active": true})),
    ] {
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "doc.set",
            "params": { "name": name, "value": val, "version": 0 }
        });
        frame_w
            .send(Frame::data(0, serde_json::to_vec(&req).unwrap()))
            .await
            .unwrap();
    }

    // Also write an unrelated store namespace directly on Cloud (must be filtered out)
    let ctx = CallContext::new(PrincipalRecord::local_admin(), TransportKind::LocalIpc, 0);
    let _ = cloud
        .dispatch(
            &ctx,
            RpcRequest::new(
                RpcId::Number(888),
                "store.put",
                json!({
                    "namespace": "unrelated",
                    "key": "layout",
                    "content_utf8": "{}"
                }),
            ),
        )
        .await;

    let mut seen_rpc_ids = Vec::new();
    let mut seen_doc_notifs = Vec::new();
    while seen_rpc_ids.len() < 3 || seen_doc_notifs.len() < 2 {
        let f = tokio::time::timeout(Duration::from_secs(5), frame_r.next())
            .await
            .expect("timeout awaiting frame")
            .expect("stream open")
            .expect("valid frame");
        if f.channel == 0 && f.kind == FrameKind::Data {
            let msg: Value = serde_json::from_slice(&f.payload).unwrap();
            if let Some(id) = msg.get("id").and_then(Value::as_i64) {
                seen_rpc_ids.push(id);
            }
        } else if f.channel == event_ch && f.kind == FrameKind::Data {
            let n = f.payload.len() as u32;
            frame_w.send(Frame::credit(event_ch, n)).await.unwrap();
            let msg: Value = serde_json::from_slice(f.payload.as_ref().trim_ascii()).unwrap();
            if msg.get("method").and_then(Value::as_str) == Some("event") {
                let p = &msg["params"];
                if p.get("type").and_then(Value::as_str) == Some("doc") {
                    seen_doc_notifs.push((
                        p["data"]["name"].as_str().unwrap().to_string(),
                        p["data"]["version"].as_u64().unwrap(),
                    ));
                }
            }
        }
    }
    seen_rpc_ids.sort();
    assert_eq!(seen_rpc_ids, vec![3, 4, 5]);
    assert_eq!(
        seen_doc_notifs,
        vec![("layout".to_string(), 1), ("ws.main".to_string(), 1)]
    );

    // Spawn a real interactive PTY terminal (`sh`) and attach to it
    let run_req = json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "terminal.run",
        "params": { "argv": ["sh"], "cols": 80, "rows": 24 }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&run_req).unwrap()))
        .await
        .unwrap();
    let run_resp = loop {
        let m = recv_ch0(&mut frame_r).await;
        if m.get("id").and_then(Value::as_i64) == Some(10) {
            break m;
        }
    };
    assert!(run_resp.get("error").is_none(), "terminal.run: {run_resp}");
    let tid = run_resp["result"]["address"].as_str().unwrap().to_string();
    assert!(tid.starts_with('t'));
    assert!(run_resp["result"]["terminal_id"]
        .as_str()
        .unwrap()
        .starts_with("term_"));
    assert_eq!(run_resp["result"]["state"], "live");

    // Attach to PTY using `local/<tid>` composite address with initial cols/rows resize!
    let attach_req = json!({
        "jsonrpc": "2.0",
        "id": 11,
        "method": "terminal.attach",
        "params": { "target": format!("local/{tid}"), "cols": 100, "rows": 30 }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&attach_req).unwrap()))
        .await
        .unwrap();
    let attach_resp = loop {
        let m = recv_ch0(&mut frame_r).await;
        if m.get("id").and_then(Value::as_i64) == Some(11) {
            break m;
        }
    };
    assert!(attach_resp.get("error").is_none(), "attach: {attach_resp}");
    let pty_ch = attach_resp["result"]["channel"].as_u64().unwrap() as u32;
    assert_eq!(attach_resp["result"]["terminal"]["address"], tid);
    assert_eq!(attach_resp["result"]["terminal"]["cols"], 100);
    assert_eq!(attach_resp["result"]["terminal"]["rows"], 30);
    assert_eq!(attach_resp["result"]["resize_notifications"], true);
    assert_eq!(attach_resp["result"]["automatic_input"], true);

    // Send Resize + Focus + command input on pty_ch
    frame_w.send(Frame::resize(pty_ch, 100, 30)).await.unwrap();
    frame_w
        .send(Frame::data(pty_ch, b"echo HERDR_PTY_OK\n".as_slice()))
        .await
        .unwrap();

    // Collect PTY output until marker appears
    let mut pty_out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !String::from_utf8_lossy(&pty_out).contains("HERDR_PTY_OK") {
            let f = frame_r.next().await.unwrap().unwrap();
            if f.channel == pty_ch && f.kind == FrameKind::Data {
                let n = f.payload.len() as u32;
                pty_out.extend_from_slice(&f.payload);
                frame_w.send(Frame::credit(pty_ch, n)).await.unwrap();
            }
        }
    })
    .await
    .expect("expected echoed marker from attached PTY");

    // Phase 2: terminal.put_* multi-chunk upload > 256 KiB (exercises real Credit pacing + SHA-256)
    let put_begin = json!({
        "jsonrpc": "2.0",
        "id": 20,
        "method": "terminal.put_begin",
        "params": { "terminal": tid, "filename": "big.bin", "size": 320 * 1024 }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&put_begin).unwrap()))
        .await
        .unwrap();
    let begin_resp = loop {
        let m = recv_ch0(&mut frame_r).await;
        if m.get("id").and_then(Value::as_i64) == Some(20) {
            break m;
        }
    };
    assert!(begin_resp.get("error").is_none(), "put_begin: {begin_resp}");
    let upload_id = begin_resp["result"]["upload_id"]
        .as_str()
        .unwrap()
        .to_string();

    let raw_upload: Vec<u8> = (0..(320 * 1024)).map(|i| (i % 251) as u8).collect();
    for (idx, chunk) in raw_upload.chunks(80 * 1024).enumerate() {
        let cid = 21 + idx as i64;
        let b64 = base64::engine::general_purpose::STANDARD.encode(chunk);
        let chunk_req = json!({
            "jsonrpc": "2.0",
            "id": cid,
            "method": "terminal.put_chunk",
            "params": { "upload_id": upload_id, "data": b64 }
        });
        frame_w
            .send(Frame::data(0, serde_json::to_vec(&chunk_req).unwrap()))
            .await
            .unwrap();
        let ack = loop {
            let m = recv_ch0(&mut frame_r).await;
            if m.get("id").and_then(Value::as_i64) == Some(cid) {
                break m;
            }
        };
        assert_eq!(ack["result"]["ok"], true);
    }

    let finish_req = json!({
        "jsonrpc": "2.0",
        "id": 30,
        "method": "terminal.put_finish",
        "params": { "upload_id": upload_id }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&finish_req).unwrap()))
        .await
        .unwrap();
    let finish_resp = loop {
        let m = recv_ch0(&mut frame_r).await;
        if m.get("id").and_then(Value::as_i64) == Some(30) {
            break m;
        }
    };
    assert!(
        finish_resp.get("error").is_none(),
        "put_finish: {finish_resp}"
    );
    let staged_path = PathBuf::from(finish_resp["result"]["path"].as_str().unwrap());
    assert_eq!(finish_resp["result"]["bytes_written"], 320 * 1024);
    assert_eq!(std::fs::read(&staged_path).unwrap(), raw_upload);

    // Clean up terminal
    let kill_req = json!({
        "jsonrpc": "2.0",
        "id": 40,
        "method": "terminal.kill",
        "params": { "id": tid }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&kill_req).unwrap()))
        .await
        .unwrap();
    let kill_resp = loop {
        let m = recv_ch0(&mut frame_r).await;
        if m.get("id").and_then(Value::as_i64) == Some(40) {
            break m;
        }
    };
    assert_eq!(kill_resp["result"]["ok"], true);

    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;
}

#[tokio::test]
async fn silent_framed_herdr_client_survives_cloud_keepalive_eviction_window() {
    let dir = TempDir::new().unwrap();
    let cloud = CloudRuntime::start(
        CloudConfig {
            role: CloudRole::Cloud,
            state_dir: dir.path().join("cloud"),
            ..CloudConfig::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    let (client_end, server_end) = tokio::io::duplex(64 * 1024);
    let transport = Box::new(HerdrFramedTransport::new(server_end, 64 * 1024));

    // Use accelerated keepalive window (100ms interval / 250ms dead timeout) to verify
    // local `system.ping` auto-reply keeps a completely silent herdr client alive past 600ms.
    let sess = spawn_framed_session(
        PrincipalRecord::local_admin(),
        transport,
        cloud.clone(),
        SessionRegistry::new(),
        SessionConfig {
            is_initiator: false,
            immediate_concurrency: 16,
            long_wait_concurrency: 4,
            enable_keepalive: true,
            keepalive_interval: Duration::from_millis(100),
            keepalive_dead_timeout: Duration::from_millis(250),
        },
    );

    let (cr, cw) = tokio::io::split(client_end);
    let mut frame_r = FramedRead::new(cr, herdr_wire_codec());
    let mut frame_w = FramedWrite::new(cw, herdr_wire_codec());

    // Stay completely silent for 600ms (2.4x dead timeout, 6 keepalive intervals)
    let leaked_frame = tokio::time::timeout(Duration::from_millis(600), frame_r.next()).await;
    assert!(
        leaked_frame.is_err(),
        "herdr client must not receive any Cloud system.ping frames"
    );
    assert!(
        !sess.is_closed(),
        "silent herdr session must remain alive thanks to local system.ping auto-reply"
    );

    // Confirm session is still responsive to RPCs after the silent window
    let req = json!({ "jsonrpc": "2.0", "id": 77, "method": "server.status", "params": {} });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&req).unwrap()))
        .await
        .unwrap();
    let resp_frame = tokio::time::timeout(Duration::from_secs(2), frame_r.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let resp: Value = serde_json::from_slice(&resp_frame.payload).unwrap();
    assert_eq!(resp["id"], 77);
    assert!(resp.get("error").is_none());

    sess.close();
    cloud.shutdown();
}

#[tokio::test]
async fn cli_herdr_connect_stdio_bridge_herdr_schema_and_put_abort() {
    let (_dir, sock_path, _work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;
    let bin = sheepcote_bin();

    // 1. Verify scripts/hc --version outputs `hc ...` prefix expected by herdr-app / hc machine add
    let wrapper = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("scripts")
        .join("hc");
    let ver_out = tokio::process::Command::new(&wrapper)
        .arg("--version")
        .output()
        .await
        .expect("run scripts/hc --version");
    assert!(ver_out.status.success());
    let ver_str = String::from_utf8_lossy(&ver_out.stdout);
    assert!(
        ver_str.starts_with("hc "),
        "unexpected hc --version output: {ver_str:?}"
    );

    // 2. Verify `sheepcote herdr-schema --socket <sock>` returns valid OpenRPC JSON
    let schema_out = tokio::process::Command::new(&bin)
        .args(["herdr-schema", "--socket"])
        .arg(&sock_path)
        .output()
        .await
        .expect("run sheepcote herdr-schema");
    assert!(
        schema_out.status.success(),
        "herdr-schema failed: {}",
        String::from_utf8_lossy(&schema_out.stderr)
    );
    let schema_json: Value = serde_json::from_slice(&schema_out.stdout).unwrap();
    assert_eq!(schema_json["openrpc"], "1.2.6");

    // 3. Verify `sheepcote herdr-connect --socket <sock>` bridges Plain + Framed + put_abort + doc.delete
    let mut child = tokio::process::Command::new(&bin)
        .args(["herdr-connect", "--socket"])
        .arg(&sock_path)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn sheepcote herdr-connect");

    let mut child_in = child.stdin.take().unwrap();
    let child_out = child.stdout.take().unwrap();
    let mut br = BufReader::new(child_out);

    // Send doc.set -> doc.delete -> doc.get over stdio bridge in Plain mode
    for (id, method, params) in [
        (
            1,
            "doc.set",
            json!({ "name": "notes", "value": {"a": 1}, "version": 0 }),
        ),
        (2, "doc.delete", json!({ "name": "notes", "version": 1 })),
        (3, "doc.get", json!({ "name": "notes" })),
    ] {
        let mut line = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))
        .unwrap();
        line.push(b'\n');
        child_in.write_all(&line).await.unwrap();
        child_in.flush().await.unwrap();

        let mut resp_line = String::new();
        br.read_line(&mut resp_line).await.unwrap();
        let resp: Value = serde_json::from_str(resp_line.trim()).unwrap();
        assert_eq!(resp["id"], id);
        if id == 2 {
            assert_eq!(resp["result"]["deleted"], true);
            assert_eq!(resp["result"]["version"], 2);
        } else if id == 3 {
            assert_eq!(resp["result"]["value"], Value::Null);
            assert_eq!(resp["result"]["version"], 2);
        }
    }

    // Upgrade to Framed over stdio bridge and test terminal.put_begin -> terminal.put_abort
    let mut hello = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "hello",
        "params": { "framed": true }
    }))
    .unwrap();
    hello.push(b'\n');
    child_in.write_all(&hello).await.unwrap();
    child_in.flush().await.unwrap();
    let mut hline = String::new();
    br.read_line(&mut hline).await.unwrap();
    let hresp: Value = serde_json::from_str(hline.trim()).unwrap();
    assert_eq!(hresp["result"]["framed"], true);

    let mut frame_r = FramedRead::new(br, herdr_wire_codec());
    let mut frame_w = FramedWrite::new(child_in, herdr_wire_codec());

    // Begin upload for a terminal and abort it cleanly
    let begin = json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "terminal.put_begin",
        "params": { "terminal": "t_abort_test", "filename": "tmp.bin" }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&begin).unwrap()))
        .await
        .unwrap();
    let b_frame = tokio::time::timeout(Duration::from_secs(3), frame_r.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let b_resp: Value = serde_json::from_slice(&b_frame.payload).unwrap();
    let up_id = b_resp["result"]["upload_id"].as_str().unwrap().to_string();

    let abort = json!({
        "jsonrpc": "2.0",
        "id": 6,
        "method": "terminal.put_abort",
        "params": { "upload_id": up_id }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&abort).unwrap()))
        .await
        .unwrap();
    let a_frame = tokio::time::timeout(Duration::from_secs(3), frame_r.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let a_resp: Value = serde_json::from_slice(&a_frame.payload).unwrap();
    assert_eq!(a_resp["result"]["aborted"], true);

    drop(frame_w);
    drop(frame_r);
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;

    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;
}

#[tokio::test]
async fn terminal_run_without_cwd_uses_allowed_default_and_second_space_inherits_valid_cwd() {
    // 1. Restricted sandbox (home not in machine_allowed_roots): defaults to work_root, never Cloud's cwd
    let (_dir, sock_path, work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;
    let work_root_canon = std::fs::canonicalize(&work_root)
        .unwrap_or_else(|_| work_root.clone())
        .to_string_lossy()
        .into_owned();

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (r, mut w) = tokio::io::split(stream);
    let mut br = BufReader::new(r);

    // First space.new: empty cwd + empty argv (same as herdr-app's initial space.new)
    let first = plain_rpc(
        &mut w,
        &mut br,
        1,
        "terminal.run",
        json!({ "argv": ["sh"], "cwd": "" }),
    )
    .await;
    assert!(first.get("error").is_none(), "first terminal.run: {first}");
    let first_cwd = first["result"]["cwd"]
        .as_str()
        .expect("cwd string")
        .to_string();
    assert_eq!(first_cwd, work_root_canon);

    // Second space.new: herdr-app inherits first pane's cwd and passes it explicitly
    let second = plain_rpc(
        &mut w,
        &mut br,
        2,
        "terminal.run",
        json!({ "argv": ["sh"], "cwd": first_cwd }),
    )
    .await;
    assert!(
        second.get("error").is_none(),
        "second terminal.run inheriting cwd failed: {second}"
    );
    assert_eq!(second["result"]["cwd"], work_root_canon);

    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;

    // 2. When user's home directory is permitted in machine_allowed_roots, omitting cwd enters home
    if let Some(home_dir) = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
    {
        let dir2 = TempDir::new().expect("tempdir");
        let cloud_state = dir2.path().join("cloud");
        let worker_state = dir2.path().join("worker");
        let other_root = dir2.path().join("other");
        std::fs::create_dir_all(&other_root).unwrap();

        let hub2 = CloudRuntime::start(
            CloudConfig {
                role: CloudRole::Standalone,
                state_dir: cloud_state,
                ..CloudConfig::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
        let worker2 = WorkerRuntime::new(
            "local".to_string(),
            WorkerConfig {
                state_dir: worker_state,
                machine_allowed_roots: vec![other_root, home_dir.clone()],
                allowed_exec_prefixes: vec![vec!["sh".into()]],
                ..WorkerConfig::default()
            },
            Some(sheepcote_bin()),
            None,
        )
        .unwrap();
        hub2.attach_local_worker(worker2);

        let sock2 = dir2.path().join("herdr-home.sock");
        let (tx2, rx2) = tokio::sync::watch::channel(false);
        let hub2_c = Arc::clone(&hub2);
        let srv2 = tokio::spawn(async move {
            let _ = serve_herdr(
                HerdrConfig {
                    socket_path: Some(sock2.clone()),
                    session_name: "home-test".to_string(),
                    ..HerdrConfig::default()
                },
                hub2_c.clone(),
                hub2_c,
                rx2,
            )
            .await;
        });
        for _ in 0..50 {
            if dir2.path().join("herdr-home.sock").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let stream2 = LocalIpcStream::connect_path(&dir2.path().join("herdr-home.sock"))
            .await
            .unwrap();
        let (r2, mut w2) = tokio::io::split(stream2);
        let mut br2 = BufReader::new(r2);

        let home_canon = std::fs::canonicalize(&home_dir)
            .unwrap_or(home_dir)
            .to_string_lossy()
            .into_owned();

        let run_home = plain_rpc(
            &mut w2,
            &mut br2,
            10,
            "terminal.run",
            json!({ "argv": ["sh"] }),
        )
        .await;
        assert!(
            run_home.get("error").is_none(),
            "home terminal.run: {run_home}"
        );
        assert_eq!(run_home["result"]["cwd"], home_canon);

        // Follow-up space.new inheriting home cwd also succeeds
        let run_home2 = plain_rpc(
            &mut w2,
            &mut br2,
            11,
            "terminal.run",
            json!({ "argv": ["sh"], "cwd": home_canon }),
        )
        .await;
        assert!(
            run_home2.get("error").is_none(),
            "second home terminal.run: {run_home2}"
        );

        let _ = tx2.send(true);
        hub2.shutdown();
        let _ = srv2.await;
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn foreground_cwd_change_emits_herdr_foreground_event_and_updates_terminal_record() {
    let (_dir, sock_path, work_root, cloud, shutdown_tx, server_task) =
        start_standalone_cloud_with_herdr().await;
    let sub_dir = work_root.join("project-alpha");
    std::fs::create_dir_all(&sub_dir).unwrap();
    let sub_dir_canon = std::fs::canonicalize(&sub_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let stream = LocalIpcStream::connect_path(&sock_path).await.unwrap();
    let (r, mut w) = tokio::io::split(stream);
    let mut br = BufReader::new(r);

    // Upgrade to framed mode
    let hello = plain_rpc(&mut w, &mut br, 1, "hello", json!({ "framed": true })).await;
    assert_eq!(hello["result"]["framed"], true);

    let mut frame_r = FramedRead::new(br, herdr_wire_codec());
    let mut frame_w = FramedWrite::new(w, herdr_wire_codec());

    // Subscribe to all events
    let sub_req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "events.subscribe",
        "params": {}
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&sub_req).unwrap()))
        .await
        .unwrap();

    let event_ch = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let f = frame_r.next().await.unwrap().unwrap();
            if f.channel == 0 && f.kind == FrameKind::Data {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v.get("id").and_then(Value::as_i64) == Some(2) {
                    return v["result"]["channel"].as_u64().unwrap() as u32;
                }
            }
        }
    })
    .await
    .expect("events.subscribe reply");

    // Start interactive shell terminal
    let run_req = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "terminal.run",
        "params": { "argv": ["sh"] }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&run_req).unwrap()))
        .await
        .unwrap();

    let tid = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let f = frame_r.next().await.unwrap().unwrap();
            if f.channel == 0 && f.kind == FrameKind::Data {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v.get("id").and_then(Value::as_i64) == Some(3) {
                    assert!(v.get("error").is_none(), "terminal.run failed: {v}");
                    return v["result"]["address"].as_str().unwrap().to_string();
                }
            }
        }
    })
    .await
    .expect("terminal.run reply");

    // Send `cd <sub_dir>` into the shell
    let send_req = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "terminal.send",
        "params": {
            "terminal": tid,
            "text": format!("cd '{}'\n", sub_dir_canon),
        }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&send_req).unwrap()))
        .await
        .unwrap();

    // Expect a `foreground` event on `event_ch` carrying the new `cwd`
    let observed_fg = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let f = frame_r.next().await.unwrap().unwrap();
            if f.channel == event_ch && f.kind == FrameKind::Data {
                let text = String::from_utf8_lossy(&f.payload);
                for line in text.lines().filter(|l| !l.trim().is_empty()) {
                    let msg: Value = serde_json::from_str(line).unwrap();
                    if msg.get("method").and_then(Value::as_str) == Some("event")
                        && msg["params"]["type"] == "foreground"
                        && msg["params"]["terminal"] == tid
                    {
                        if let Some(cwd) = msg["params"]["data"]["cwd"].as_str() {
                            if std::fs::canonicalize(cwd)
                                .map(|p| p.to_string_lossy().into_owned())
                                .ok()
                                .as_deref()
                                == Some(sub_dir_canon.as_str())
                            {
                                return msg["params"]["data"].clone();
                            }
                        }
                    }
                }
            }
        }
    })
    .await
    .expect("timeout awaiting herdr foreground event after cd");

    assert!(observed_fg["pid"].as_u64().unwrap_or(0) > 0);
    assert!(observed_fg["name"].as_str().is_some_and(|s| !s.is_empty()));

    // Verify terminal.get also reflects the updated foreground.cwd
    let get_req = json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "terminal.get",
        "params": { "terminal": tid }
    });
    frame_w
        .send(Frame::data(0, serde_json::to_vec(&get_req).unwrap()))
        .await
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let f = frame_r.next().await.unwrap().unwrap();
            if f.channel == 0 && f.kind == FrameKind::Data {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v.get("id").and_then(Value::as_i64) == Some(5) {
                    return v;
                }
            }
        }
    })
    .await
    .expect("terminal.get reply");

    let got_fg_cwd = got["result"]["foreground"]["cwd"]
        .as_str()
        .expect("terminal.get foreground.cwd");
    assert_eq!(
        std::fs::canonicalize(got_fg_cwd).unwrap().to_string_lossy(),
        sub_dir_canon
    );

    // Clean up shell
    let kill_req = json!({
        "jsonrpc": "2.0",
        "id": 6,
        "method": "terminal.kill",
        "params": { "terminal": tid }
    });
    let _ = frame_w
        .send(Frame::data(0, serde_json::to_vec(&kill_req).unwrap()))
        .await;

    let _ = shutdown_tx.send(true);
    cloud.shutdown();
    let _ = server_task.await;
}
