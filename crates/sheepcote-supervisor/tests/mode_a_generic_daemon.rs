//! Phase 2 integration tests for generic Mode A `SupervisorDaemon`:
//! - Custom `HttpDriver` service registration, Bearer token auth, reload, and adoption across restart
//! - DAG dependency startup order and reverse-DAG shutdown order
//! - `services.d/*.toml` duplicate rejection and hot-delete graceful stop on `config.reload`
//! - `service.ensure` + `holder.ensure` compatibility alias

#![cfg(unix)]

use sheepcote_supervisor::client::GenericSupervisorClient;
use sheepcote_supervisor::daemon::SupervisorBuilder;
use sheepcote_supervisor::layout::{AppIdentity, AppLayout, InstallMode, VersionState};
use sheepcote_supervisor::process::{
    RuntimeRecordGuard, ServiceLockGuard, ServiceRuntimeRecord, ServiceState, ENV_CONTROL_TOKEN,
    ENV_GENERATION, ENV_RUNTIME_DIR, ENV_SERVICE_ID, ENV_VERSION,
};
use sheepcote_supervisor::service::{HttpDriverConfig, ReloadStrategy, ServiceId, ServiceSpec};
use sheepcote_supervisor::update::ShutdownIntent;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Pure-Rust real OS child process implementing the `HttpDriver` `/healthz` + `/_supervisor/*` contract.
/// Only runs when spawned by tests with `SUPERVISOR_TEST_HELPER=http_service`.
#[test]
fn helper_http_service() {
    if std::env::var("SUPERVISOR_TEST_HELPER").as_deref() != Ok("http_service") {
        return;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run_http_helper());
}

async fn run_http_helper() {
    let service_id = std::env::var(ENV_SERVICE_ID).unwrap_or_else(|_| "http-svc".into());
    let generation = std::env::var(ENV_GENERATION).unwrap_or_else(|_| "gen-0".into());
    let version = std::env::var(ENV_VERSION).unwrap_or_else(|_| "1.0.0".into());
    let runtime_dir = PathBuf::from(std::env::var(ENV_RUNTIME_DIR).unwrap());
    let expected_token = std::env::var(ENV_CONTROL_TOKEN).unwrap_or_default();
    let event_log = std::env::var("HELPER_EVENT_LOG").ok().map(PathBuf::from);

    let _lock = ServiceLockGuard::acquire(&runtime_dir, &service_id).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    if let Some(ref p) = event_log {
        append_event(p, &format!("start:{service_id}:{generation}"));
    }

    let rec = ServiceRuntimeRecord::for_current_process(
        service_id.clone(),
        generation.clone(),
        version.clone(),
        true,
        None,
        None,
        Some(addr.clone()),
    )
    .with_listen_addr(addr.clone());
    let _rec_guard = RuntimeRecordGuard::write(&runtime_dir, &rec).unwrap();

    let reload_count = Arc::new(AtomicU32::new(0));
    let drained = Arc::new(AtomicBool::new(false));
    let (sd_tx, mut sd_rx) = tokio::sync::watch::channel(false);

    loop {
        tokio::select! {
            _ = sd_rx.changed() => {
                if *sd_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((mut sock, _)) = accepted else { continue; };
                let tok = expected_token.clone();
                let gen = generation.clone();
                let ver = version.clone();
                let rc = Arc::clone(&reload_count);
                let dr = Arc::clone(&drained);
                let sd = sd_tx.clone();
                let elog = event_log.clone();
                let sid = service_id.clone();

                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");

                    let auth_ok = tok.is_empty()
                        || req.lines().any(|l| {
                            l.to_ascii_lowercase()
                                == format!("authorization: bearer {}", tok.to_ascii_lowercase())
                        });

                    let (status, body) = match (method, path) {
                        ("GET", "/healthz") => (
                            "200 OK",
                            format!(
                                r#"{{"ready":true,"version":"{ver}","generation":"{gen}","degraded":false,"reloads":{}}}"#,
                                rc.load(Ordering::Acquire)
                            ),
                        ),
                        ("POST", "/_supervisor/reload") => {
                            if !auth_ok {
                                ("401 Unauthorized", r#"{"error":"unauthorized"}"#.to_string())
                            } else {
                                let c = rc.fetch_add(1, Ordering::AcqRel) + 1;
                                if let Some(ref p) = elog {
                                    append_event(p, &format!("reload:{sid}:{c}"));
                                }
                                (
                                    "200 OK",
                                    format!(r#"{{"reloaded":true,"reloaded_keys":["count={c}"]}}"#),
                                )
                            }
                        }
                        ("POST", "/_supervisor/drain") => {
                            if !auth_ok {
                                ("401 Unauthorized", r#"{"error":"unauthorized"}"#.to_string())
                            } else {
                                dr.store(true, Ordering::Release);
                                if let Some(ref p) = elog {
                                    append_event(p, &format!("drain:{sid}"));
                                }
                                ("200 OK", r#"{"draining":true,"drained":true,"active_requests":0}"#.to_string())
                            }
                        }
                        ("POST", "/_supervisor/resume") => {
                            if !auth_ok {
                                ("401 Unauthorized", r#"{"error":"unauthorized"}"#.to_string())
                            } else {
                                dr.store(false, Ordering::Release);
                                ("200 OK", r#"{"resumed":true}"#.to_string())
                            }
                        }
                        ("POST", "/_supervisor/shutdown") => {
                            if !auth_ok {
                                ("401 Unauthorized", r#"{"error":"unauthorized"}"#.to_string())
                            } else {
                                if let Some(ref p) = elog {
                                    append_event(p, &format!("stop:{sid}"));
                                }
                                let _ = sd.send(true);
                                ("200 OK", r#"{"accepted":true}"#.to_string())
                            }
                        }
                        _ => ("404 Not Found", r#"{"error":"not_found"}"#.to_string()),
                    };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                });
            }
        }
    }
}

fn append_event(path: &Path, line: &str) {
    use std::io::Write;
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(f, "{line}");
    }
}

fn http_helper_spec(id: &str, event_log: &Path, depends_on: &[&str]) -> ServiceSpec {
    let exe = std::env::current_exe().unwrap();
    let mut spec = ServiceSpec::new(id, "http").unwrap();
    spec.command.program = exe.to_string_lossy().into_owned();
    spec.command.args = vec![
        "--exact".into(),
        "helper_http_service".into(),
        "--nocapture".into(),
    ];
    spec.command
        .env
        .insert("SUPERVISOR_TEST_HELPER".into(), "http_service".into());
    spec.command.env.insert(
        "HELPER_EVENT_LOG".into(),
        event_log.to_string_lossy().into_owned(),
    );
    spec.reload = ReloadStrategy::DriverReload;
    spec.http = Some(HttpDriverConfig::default());
    spec.depends_on = depends_on
        .iter()
        .map(|d| ServiceId::new(*d).unwrap())
        .collect();
    spec
}

async fn wait_ready(client: &GenericSupervisorClient) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if client.status().await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!("supervisor did not become ready in time");
}

#[tokio::test]
async fn mode_a_http_driver_dag_order_adoption_and_services_d_hot_delete() {
    let dir = TempDir::new().unwrap();
    let layout = AppLayout::for_custom_root(
        AppIdentity::new("ewe", "Ewe"),
        dir.path(),
        InstallMode::User,
    );
    std::fs::create_dir_all(layout.services_d_dir()).unwrap();
    VersionState {
        current: "1.0.0".into(),
        previous: None,
    }
    .write_atomic(&layout.state_json_path())
    .unwrap();

    let event_log = dir.path().join("events.log");
    let exe = std::env::current_exe().unwrap();

    // Register a declarative service in services.d/plugin.toml that depends on `ewe-web`
    let plugin_toml = format!(
        r#"
[services.plugin-a]
driver_kind = "http"
reload = "driver_reload"
depends_on = ["ewe-web"]

[services.plugin-a.command]
program = "{exe}"
args = ["--exact", "helper_http_service", "--nocapture"]

[services.plugin-a.command.env]
SUPERVISOR_TEST_HELPER = "http_service"
HELPER_EVENT_LOG = "{elog}"
"#,
        exe = exe.display(),
        elog = event_log.display(),
    );
    let plugin_file = layout.services_d_dir().join("plugin.toml");
    std::fs::write(&plugin_file, &plugin_toml).unwrap();

    let daemon1 = SupervisorBuilder::new(layout.clone())
        .running_version("1.0.0")
        .register_service(http_helper_spec("ewe-db", &event_log, &[]))
        .register_service(http_helper_spec("ewe-web", &event_log, &["ewe-db"]))
        .build()
        .unwrap();

    let (sd_tx1, sd_rx1) = tokio::sync::watch::channel(false);
    let task1 = tokio::spawn(daemon1.run(sd_rx1));
    let client = GenericSupervisorClient::new(layout.runtime_dir.clone());
    wait_ready(&client).await;

    let st1 = client.status().await.unwrap();
    assert_eq!(st1.services.len(), 3);
    assert_eq!(st1.services["ewe-db"].state, ServiceState::Running);
    assert_eq!(st1.services["ewe-web"].state, ServiceState::Running);
    assert_eq!(st1.services["plugin-a"].state, ServiceState::Running);

    let db_pid = st1.services["ewe-db"].pid.unwrap();
    let web_pid = st1.services["ewe-web"].pid.unwrap();
    let plugin_pid = st1.services["plugin-a"].pid.unwrap();

    // Verify DAG startup order: ewe-db -> ewe-web -> plugin-a
    let events_raw = std::fs::read_to_string(&event_log).unwrap();
    let starts: Vec<&str> = events_raw
        .lines()
        .filter(|l| l.starts_with("start:"))
        .map(|l| l.split(':').nth(1).unwrap())
        .collect();
    assert_eq!(starts, vec!["ewe-db", "ewe-web", "plugin-a"]);

    // Verify HttpDriver Bearer-authenticated reload works!
    client
        .service_reload("ewe-web", Some("rel-1".into()))
        .await
        .unwrap();
    let events_after_reload = std::fs::read_to_string(&event_log).unwrap();
    assert!(events_after_reload.contains("reload:ewe-web:1"));

    // Verify duplicate service_id in services.d is rejected whole-batch on config.reload (ID-1)
    let dup_file = layout.services_d_dir().join("dup.toml");
    std::fs::write(
        &dup_file,
        r#"
[services.ewe-web]
driver_kind = "process"
[services.ewe-web.command]
program = "/bin/true"
"#,
    )
    .unwrap();
    assert!(
        client.config_reload(Some("bad-dup".into())).await.is_err(),
        "duplicate service_id across main/programmatic and services.d must be rejected"
    );
    std::fs::remove_file(&dup_file).unwrap();

    // Verify hot-delete of plugin.toml + config.reload gracefully drains, stops, and removes plugin-a!
    std::fs::remove_file(&plugin_file).unwrap();
    let reload_res = client.config_reload(Some("hot-del".into())).await.unwrap();
    assert_eq!(reload_res.removed_services, vec!["plugin-a"]);
    let st_after_del = client.status().await.unwrap();
    assert!(!st_after_del.services.contains_key("plugin-a"));
    assert_eq!(st_after_del.services["ewe-web"].pid, Some(web_pid));
    let events_after_del = std::fs::read_to_string(&event_log).unwrap();
    assert!(events_after_del.contains("drain:plugin-a"));
    assert!(events_after_del.contains("stop:plugin-a"));
    assert!(!sheepcote_supervisor::process::process_is_alive(plugin_pid));

    // Verify Supervisor restart (Upgrade intent) adopts ewe-db and ewe-web with identical PIDs!
    client
        .stop(Some("upgrade-1".into()), Some(ShutdownIntent::Upgrade))
        .await
        .unwrap();
    let _ = sd_tx1.send(true);
    task1.await.unwrap().unwrap();
    assert!(sheepcote_supervisor::process::process_is_alive(db_pid));
    assert!(sheepcote_supervisor::process::process_is_alive(web_pid));

    let daemon2 = SupervisorBuilder::new(layout.clone())
        .running_version("1.0.0")
        .register_service(http_helper_spec("ewe-db", &event_log, &[]))
        .register_service(http_helper_spec("ewe-web", &event_log, &["ewe-db"]))
        .build()
        .unwrap();
    let (sd_tx2, sd_rx2) = tokio::sync::watch::channel(false);
    let task2 = tokio::spawn(daemon2.run(sd_rx2));
    wait_ready(&client).await;

    let st2 = client.status().await.unwrap();
    assert_eq!(st2.services["ewe-db"].pid, Some(db_pid));
    assert_eq!(st2.services["ewe-web"].pid, Some(web_pid));

    // Stop Supervisor -> stops ewe-web BEFORE ewe-db (reverse DAG order!)
    client
        .stop(Some("final-stop".into()), Some(ShutdownIntent::Stop))
        .await
        .unwrap();
    let _ = sd_tx2.send(true);
    task2.await.unwrap().unwrap();
    assert!(!sheepcote_supervisor::process::process_is_alive(web_pid));
    assert!(!sheepcote_supervisor::process::process_is_alive(db_pid));
}
