use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sheepcote_proto::rpc::{ErrorKind, RpcId, RpcRequest};
use sheepcote_transport::http::client::{connect_ws_direct, get_raw, post_rpc};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

fn sheepcote_runtime(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sheepcote-runtime"));
    command
        .current_dir(dir)
        .env("XDG_CONFIG_HOME", dir.join("xdg_config"))
        .env("XDG_DATA_HOME", dir.join("xdg_data"))
        .env("XDG_STATE_HOME", dir.join("xdg_state"))
        .env("XDG_CACHE_HOME", dir.join("xdg_cache"))
        .args(["--config", "sheepcote.toml"])
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn cloud_and_worker_use_http_and_websocket_without_tls_files() {
    let dir = TempDir::new().unwrap();
    let admin_token = "test-only-bearer-token";
    let hash = hex::encode(Sha256::digest(admin_token));
    std::fs::write(
        dir.path().join("sheepcote.toml"),
        format!(
            r#"[cloud]
ssh_listen = "127.0.0.1:0"
http_listen = "127.0.0.1:0"

[[cloud.bootstrap_principals]]
id = "test-admin"
roles = ["admin"]
token_hashes = ["{hash}"]
allowed_methods = ["*"]
allowed_machines = ["*"]
"#
        ),
    )
    .unwrap();

    let run_dir = dir.path().join("run");
    std::fs::create_dir_all(&run_dir).unwrap();
    let mut cloud = sheepcote_runtime(dir.path())
        .args([
            "_run-cloud",
            "--runtime-dir",
            run_dir.to_str().unwrap(),
            "--generation",
            "cloud-test-1",
        ])
        .env("RUST_LOG", "info")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(cloud.stderr.take().unwrap()).lines();
    let http_url = tokio::time::timeout(Duration::from_secs(10), async {
        let mut startup_log = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            startup_log.push_str(&line);
            startup_log.push('\n');
            if line.contains("sheepcote cloud started") {
                // The startup log can contain ANSI escapes around fields.
                let addr = line.split("http://").nth(1).expect(&startup_log);
                let end = addr.find(|c: char| !c.is_ascii_digit() && c != '.' && c != ':');
                return format!("http://{}", &addr[..end.unwrap_or(addr.len())]);
            }
        }
        panic!("Cloud did not start: {startup_log}");
    })
    .await
    .expect("Cloud startup timeout");
    let ws_url = http_url.replacen("http://", "ws://", 1);

    let (status, _) = get_raw(&http_url, "/healthz", None).await.unwrap();
    assert_eq!(status, 200);
    let status_request = RpcRequest::new(RpcId::Number(1), "system.status", json!({}));
    let response = post_rpc(&http_url, None, None, None, &status_request)
        .await
        .unwrap();
    assert_eq!(response.error.unwrap().kind(), ErrorKind::Unauthorized);
    assert!(connect_ws_direct(&ws_url, None, None, None).await.is_err());
    assert!(connect_ws_direct(&ws_url, Some(admin_token), None, None)
        .await
        .is_ok());
    assert!(get_raw(&http_url, "/healthz", Some("test-fingerprint"))
        .await
        .is_err());

    let token_request = RpcRequest::new(
        RpcId::Number(2),
        "system.token_create",
        json!({"role": "node", "allowed_machines": ["test-worker"], "ttl_seconds": 900}),
    );
    let response = post_rpc(&http_url, Some(admin_token), None, None, &token_request)
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    let result = response.result.unwrap();
    let token = result["raw_token"].as_str().unwrap();
    let enroll_out = sheepcote_runtime(dir.path())
        .args([
            "connect",
            &ws_url,
            "--machine-id",
            "test-worker",
            "--token",
            token,
        ])
        .output()
        .await
        .unwrap();
    assert!(
        enroll_out.status.success(),
        "enroll failed: {}",
        String::from_utf8_lossy(&enroll_out.stderr)
    );
    let mut worker = sheepcote_runtime(dir.path())
        .args([
            "_run-worker",
            "--runtime-dir",
            run_dir.to_str().unwrap(),
            "--machine-id",
            "test-worker",
            "--generation",
            "worker-test-1",
        ])
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(worker.try_wait().unwrap().is_none(), "Worker exited");
            let (_, health) = get_raw(&http_url, "/healthz", None).await.unwrap();
            let health: Value = serde_json::from_str(&health).unwrap();
            if health["active_tunnels"].as_u64() == Some(1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Worker did not connect over its WS tunnel");

    worker.kill().await.unwrap();
    cloud.kill().await.unwrap();
}

#[tokio::test]
async fn cloud_rejects_bad_tls_files_and_implicit_non_loopback_plaintext() {
    let dir = TempDir::new().unwrap();
    for (config, message) in [
        (
            "[cloud]\ntls_cert = 'missing.crt'\ntls_key = 'missing.key'\n",
            "failed opening TLS cert file",
        ),
        (
            "[cloud]\nhttp_listen = '0.0.0.0:0'\n",
            "refusing plaintext HTTP/WebSocket",
        ),
    ] {
        std::fs::write(dir.path().join("sheepcote.toml"), config).unwrap();
        let run_dir = dir.path().join("run-bad");
        std::fs::create_dir_all(&run_dir).unwrap();
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            sheepcote_runtime(dir.path())
                .args([
                    "_run-cloud",
                    "--runtime-dir",
                    run_dir.to_str().unwrap(),
                    "--generation",
                    "cloud-bad",
                ])
                .output(),
        )
        .await
        .expect("Cloud should exit on invalid configuration")
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains(message),
            "{stderr}"
        );
    }
}
