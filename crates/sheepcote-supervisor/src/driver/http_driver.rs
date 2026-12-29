//! Built-in `HttpDriver` (ID-4): minimal HTTP/1.1 client over loopback TCP or Unix Domain Socket
//! with `Authorization: Bearer <SUPERVISOR_CONTROL_TOKEN>` and fixed `/healthz` + `/_supervisor/*`
//! control endpoints. Zero `hyper` dependency.

use super::{
    build_service_command, generate_control_token, record_stem, AdoptionOutcome, DrainAck,
    DriverContext, ProbeOutcome, ReloadAck, ReloadRequest, ServiceDriver, SpawnPlan,
};
use crate::ipc::LocalStream;
use crate::process::{
    is_service_lock_held, stop_verified_process_os, verify_record_matches_os,
    wait_for_exit_and_lock, LiveProcess, ServiceRuntimeRecord,
};
use crate::service::{HttpDriverConfig, ServiceSpec};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

/// Fixed cap on HTTP/1.1 control/health response size (256 KiB).
const MAX_HTTP_RESPONSE_BYTES: usize = 256 * 1024;

/// Parsed HTTP/1.1 response from the minimal built-in client.
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Optional JSON payload returned by `GET <health_path>`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct HealthzBody {
    #[serde(default)]
    pub ready: Option<bool>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub generation: Option<String>,
    #[serde(default)]
    pub degraded: Option<bool>,
}

/// Endpoint target for minimal HTTP/1.1 requests: TCP (`127.0.0.1:port`) or UDS (`unix:/path` or `/path`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpTarget {
    Tcp(String),
    #[cfg(unix)]
    Unix(std::path::PathBuf),
}

impl HttpTarget {
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("empty HTTP endpoint"));
        }
        #[cfg(unix)]
        if let Some(rest) = trimmed.strip_prefix("unix://") {
            return Ok(HttpTarget::Unix(std::path::PathBuf::from(rest)));
        }
        #[cfg(unix)]
        if let Some(rest) = trimmed.strip_prefix("unix:") {
            return Ok(HttpTarget::Unix(std::path::PathBuf::from(rest)));
        }
        #[cfg(unix)]
        if trimmed.starts_with('/') {
            return Ok(HttpTarget::Unix(std::path::PathBuf::from(trimmed)));
        }
        let host_port = trimmed
            .strip_prefix("http://")
            .unwrap_or(trimmed)
            .trim_end_matches('/');
        Ok(HttpTarget::Tcp(host_port.to_string()))
    }
}

/// Sends a single HTTP/1.1 short request (`Connection: close`) over TCP or UDS without `hyper` (ID-4).
pub async fn send_http1_request(
    target: &HttpTarget,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    json_body: Option<&[u8]>,
    timeout: Duration,
) -> Result<HttpResponse> {
    let body = json_body.unwrap_or(&[]);
    let mut req = String::with_capacity(256 + body.len());
    req.push_str(method);
    req.push(' ');
    req.push_str(if path.starts_with('/') { path } else { "/" });
    req.push_str(" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(tok) = bearer_token {
        req.push_str("Authorization: Bearer ");
        req.push_str(tok);
        req.push_str("\r\n");
    }
    if !body.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    } else if method == "POST" {
        req.push_str("Content-Length: 0\r\n");
    }
    req.push_str("\r\n");

    let mut req_bytes = req.into_bytes();
    req_bytes.extend_from_slice(body);

    let fut = async {
        match target {
            HttpTarget::Tcp(addr) => {
                let mut stream = TcpStream::connect(addr)
                    .await
                    .with_context(|| format!("HTTP connect failed to {addr}"))?;
                exchange_http1(&mut stream, &req_bytes).await
            }
            #[cfg(unix)]
            HttpTarget::Unix(path) => {
                let mut stream = LocalStream::connect_path(path)
                    .await
                    .with_context(|| format!("HTTP UDS connect failed to {}", path.display()))?;
                exchange_http1(&mut stream, &req_bytes).await
            }
        }
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| anyhow!("HTTP {method} {path} timed out"))?
}

async fn exchange_http1<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    req_bytes: &[u8],
) -> Result<HttpResponse> {
    stream.write_all(req_bytes).await?;
    stream.flush().await?;

    let mut raw = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;

    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if raw.len() + n > MAX_HTTP_RESPONSE_BYTES {
            return Err(anyhow!(
                "HTTP response exceeded {MAX_HTTP_RESPONSE_BYTES} byte cap"
            ));
        }
        raw.extend_from_slice(&chunk[..n]);

        if header_end.is_none() {
            if let Some(pos) = find_header_end(&raw) {
                header_end = Some(pos);
                let headers_str = std::str::from_utf8(&raw[..pos])
                    .map_err(|_| anyhow!("non-UTF8 HTTP response headers"))?;
                for line in headers_str.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            if let Ok(len) = v.trim().parse::<usize>() {
                                content_length = Some(len);
                            }
                        }
                    }
                }
            }
        }
        if let (Some(hend), Some(clen)) = (header_end, content_length) {
            if raw.len() >= hend + 4 + clen {
                break;
            }
        }
    }

    let hend = header_end.ok_or_else(|| anyhow!("incomplete HTTP/1.1 response (no header end)"))?;
    let header_block = std::str::from_utf8(&raw[..hend])
        .map_err(|_| anyhow!("invalid UTF-8 in HTTP response headers"))?;
    let status_line = header_block
        .lines()
        .next()
        .ok_or_else(|| anyhow!("empty HTTP response status line"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| anyhow!("malformed HTTP status line `{status_line}`"))?;

    let body_start = hend + 4;
    let body = if let Some(clen) = content_length {
        let end = (body_start + clen).min(raw.len());
        raw[body_start..end].to_vec()
    } else {
        raw[body_start..].to_vec()
    };

    Ok(HttpResponse { status, body })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Built-in HTTP/1.1 `ServiceDriver` (ID-4).
#[derive(Debug, Clone, Copy, Default)]
pub struct HttpDriver;

impl HttpDriver {
    fn cfg(spec: &ServiceSpec) -> HttpDriverConfig {
        spec.http.clone().unwrap_or_default()
    }

    fn resolve_target(spec: &ServiceSpec, rec: &ServiceRuntimeRecord) -> Result<HttpTarget> {
        if let Some(ref addr) = rec.listen_addr {
            if !addr.is_empty() {
                return HttpTarget::parse(addr);
            }
        }
        if let Some(ref ep) = rec.endpoint {
            if !ep.is_empty() {
                return HttpTarget::parse(ep);
            }
        }
        if let Some(ref cfg) = spec.http {
            if let Some(ref ep) = cfg.endpoint {
                return HttpTarget::parse(ep);
            }
        }
        Err(anyhow!(
            "cannot resolve HTTP endpoint for service `{}` (no listen_addr, endpoint, or http.endpoint)",
            spec.id
        ))
    }

    async fn probe_target(
        target: &HttpTarget,
        cfg: &HttpDriverConfig,
        token: Option<&str>,
        timeout: Duration,
    ) -> Result<(HealthzBody, Option<Value>)> {
        let resp =
            send_http1_request(target, "GET", &cfg.health_path, token, None, timeout).await?;
        if resp.status != 200 {
            return Err(anyhow!(
                "GET {} returned HTTP {}",
                cfg.health_path,
                resp.status
            ));
        }
        if resp.body.is_empty() {
            return Ok((HealthzBody::default(), None));
        }
        let val: Option<Value> = serde_json::from_slice(&resp.body).ok();
        let parsed: HealthzBody = val
            .as_ref()
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        Ok((parsed, val))
    }
}

/// Helper for adopting or resolving an HTTP target from a runtime record path (reused by BlueGreen).
#[allow(clippy::too_many_arguments)]
pub async fn wait_for_http_slot_ready(
    runtime_dir: &Path,
    stem: &str,
    pid: u32,
    expected_gen: &str,
    spec: &ServiceSpec,
    token: Option<&str>,
    explicit_bind: Option<&str>,
    child: &mut tokio::process::Child,
    startup_timeout: Duration,
) -> Result<ServiceRuntimeRecord> {
    let cfg = HttpDriver::cfg(spec);
    let deadline = Instant::now() + startup_timeout;
    let mut last_err: Option<String> = None;

    while Instant::now() < deadline {
        if let Ok(Some(exit)) = child.try_wait() {
            return Err(anyhow!(
                "HTTP service `{stem}` exited during startup with {exit}"
            ));
        }

        // Discover runtime record written by child (required for 127.0.0.1:0 ephemeral TCP discovery, ID-6),
        // or fall back to explicit configured endpoint / Unix bind address if child doesn't write one.
        let rec_opt = ServiceRuntimeRecord::read_from(runtime_dir, stem)
            .ok()
            .flatten();
        let candidate_target = if let Some(ref rec) = rec_opt {
            if rec.pid == pid && rec.generation == expected_gen {
                HttpDriver::resolve_target(spec, rec).ok()
            } else {
                None
            }
        } else if let Some(b) = explicit_bind {
            if !b.ends_with(":0") {
                HttpTarget::parse(b).ok()
            } else {
                None
            }
        } else if let Some(ref ep) = cfg.endpoint {
            HttpTarget::parse(ep).ok()
        } else {
            None
        };

        if let Some(target) = candidate_target {
            match HttpDriver::probe_target(&target, &cfg, token, Duration::from_secs(2)).await {
                Ok((hz, _)) => {
                    let ready = hz.ready.unwrap_or(true);
                    let gen_ok = hz
                        .generation
                        .as_deref()
                        .map(|g| g == expected_gen)
                        .unwrap_or(true);
                    if ready && gen_ok {
                        let rec = match rec_opt {
                            Some(r) if r.pid == pid && r.generation == expected_gen => r,
                            _ => {
                                let os_info = crate::process::inspect_os_process(pid);
                                let addr_str = match &target {
                                    HttpTarget::Tcp(a) => a.clone(),
                                    #[cfg(unix)]
                                    HttpTarget::Unix(p) => p.to_string_lossy().into_owned(),
                                };
                                ServiceRuntimeRecord {
                                    service: spec.id.as_str().to_string(),
                                    pid,
                                    started_at_ms: crate::process::now_unix_ms(),
                                    os_start_ticks: os_info.as_ref().and_then(|i| i.start_ticks),
                                    generation: expected_gen.to_string(),
                                    version: hz.version.unwrap_or_default(),
                                    managed: true,
                                    supervisor_pid: None,
                                    supervisor_generation: None,
                                    executable: os_info
                                        .as_ref()
                                        .and_then(|i| i.executable.as_ref())
                                        .map(|p| p.to_string_lossy().into_owned()),
                                    endpoint: Some(addr_str.clone()),
                                    uid: os_info.and_then(|i| i.uid),
                                    listen_addr: Some(addr_str),
                                    slot: None,
                                }
                            }
                        };
                        return Ok(rec);
                    }
                    last_err = Some("healthz reported not ready or generation mismatch".into());
                }
                Err(e) => {
                    last_err = Some(e.to_string());
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    Err(anyhow!(
        "HTTP service `{stem}` failed to become ready within {}ms (last_error={:?})",
        startup_timeout.as_millis(),
        last_err
    ))
}

#[async_trait]
impl ServiceDriver for HttpDriver {
    async fn adopt(&self, ctx: &DriverContext, spec: &ServiceSpec) -> AdoptionOutcome {
        let stem = spec.id.as_str();
        let cfg = Self::cfg(spec);

        let lock_held = is_service_lock_held(&ctx.runtime_dir, stem);
        if !lock_held {
            let rec_path = ServiceRuntimeRecord::record_path(&ctx.runtime_dir, stem);
            if rec_path.exists() {
                if let Ok(Some(rec)) = ServiceRuntimeRecord::read_from(&ctx.runtime_dir, stem) {
                    if verify_record_matches_os(&rec) {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "{stem} pid {} matches OS identity without holding lock",
                                rec.pid
                            ),
                        };
                    }
                }
                let _ = std::fs::remove_file(&rec_path);
            }
            return AdoptionOutcome::Absent;
        }

        let deadline = Instant::now() + ctx.startup_grace;
        loop {
            match ServiceRuntimeRecord::read_from(&ctx.runtime_dir, stem) {
                Ok(Some(rec)) => {
                    if !rec.managed {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "existing HTTP service {stem} (pid {}) is unmanaged",
                                rec.pid
                            ),
                        };
                    }
                    if !verify_record_matches_os(&rec) {
                        return AdoptionOutcome::OwnershipConflict {
                            reason: format!(
                                "HTTP service {stem} (pid {}) failed OS identity verification",
                                rec.pid
                            ),
                        };
                    }
                    let target = match Self::resolve_target(spec, &rec) {
                        Ok(t) => t,
                        Err(e) => {
                            return AdoptionOutcome::OwnershipConflict {
                                reason: e.to_string(),
                            };
                        }
                    };
                    match Self::probe_target(&target, &cfg, None, Duration::from_secs(3)).await {
                        Ok((hz, val)) => {
                            let gen_ok = hz
                                .generation
                                .as_deref()
                                .map(|g| g == rec.generation)
                                .unwrap_or(true);
                            let ver_ok = hz
                                .version
                                .as_deref()
                                .map(|v| v == rec.version)
                                .unwrap_or(true);
                            if gen_ok && ver_ok {
                                return AdoptionOutcome::Adopted {
                                    record: Box::new(rec),
                                    ready: hz.ready.unwrap_or(true),
                                    degraded: hz.degraded.unwrap_or(false),
                                    details: val,
                                };
                            }
                            return AdoptionOutcome::OwnershipConflict {
                                reason: format!(
                                    "HTTP service {stem} healthz identity mismatch (gen={:?}, ver={:?} vs record gen={}, ver={})",
                                    hz.generation, hz.version, rec.generation, rec.version
                                ),
                            };
                        }
                        Err(_) if Instant::now() < deadline => {
                            tokio::time::sleep(Duration::from_millis(80)).await;
                            continue;
                        }
                        Err(e) => {
                            return AdoptionOutcome::OwnershipConflict {
                                reason: format!(
                                    "HTTP service {stem} holds lock (pid {}) but health probe failed: {e}",
                                    rec.pid
                                ),
                            };
                        }
                    }
                }
                Ok(None) | Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                Ok(None) => {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!("{stem}.lock is held but {stem}.json is missing"),
                    };
                }
                Err(e) => {
                    return AdoptionOutcome::OwnershipConflict {
                        reason: format!("{stem}.lock is held but {stem}.json is invalid: {e}"),
                    };
                }
            }
        }
    }

    async fn spawn(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        launch: SpawnPlan,
    ) -> Result<LiveProcess> {
        let stem = record_stem(spec.id.as_str(), launch.slot.as_deref());
        let token = generate_control_token();
        let mut cmd = build_service_command(ctx, spec, &launch, Some(&token))?;
        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed spawning HTTP service `{stem}`"))?;
        let pid = child.id().unwrap_or(0);

        let startup_timeout = Duration::from_millis(spec.health.startup_timeout_ms);
        match wait_for_http_slot_ready(
            &ctx.runtime_dir,
            &stem,
            pid,
            &launch.generation,
            spec,
            Some(&token),
            launch.bind_addr.as_deref(),
            &mut child,
            startup_timeout,
        )
        .await
        {
            Ok(mut rec) => {
                if rec.version.is_empty() {
                    rec.version = launch.version.clone();
                }
                rec.slot = launch.slot.clone();
                Ok(LiveProcess {
                    pid,
                    generation: launch.generation,
                    version: launch.version,
                    record: rec,
                    child: Some(child),
                    control_token: Some(token),
                    slot: launch.slot,
                })
            }
            Err(e) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(e)
            }
        }
    }

    async fn probe(
        &self,
        _ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
    ) -> ProbeOutcome {
        let cfg = Self::cfg(spec);
        let target = match Self::resolve_target(spec, &live.record) {
            Ok(t) => t,
            Err(e) => {
                return ProbeOutcome::Unhealthy {
                    reason: e.to_string(),
                };
            }
        };
        let timeout = Duration::from_millis(spec.health.probe_timeout_ms);
        match Self::probe_target(&target, &cfg, live.control_token.as_deref(), timeout).await {
            Ok((hz, val)) => {
                let ready = hz.ready.unwrap_or(true);
                if !ready {
                    ProbeOutcome::Unhealthy {
                        reason: "healthz reported ready=false".to_string(),
                    }
                } else {
                    ProbeOutcome::Healthy {
                        ready: true,
                        degraded: hz.degraded.unwrap_or(false),
                        details: val,
                    }
                }
            }
            Err(e) => ProbeOutcome::Unhealthy {
                reason: e.to_string(),
            },
        }
    }

    async fn reload(
        &self,
        _ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
        req: ReloadRequest,
    ) -> Result<ReloadAck> {
        let cfg = Self::cfg(spec);
        let target = Self::resolve_target(spec, &live.record)?;
        let path = format!("{}/reload", cfg.control_prefix.trim_end_matches('/'));
        let body = serde_json::to_vec(&req)?;
        let resp = send_http1_request(
            &target,
            "POST",
            &path,
            live.control_token.as_deref(),
            Some(&body),
            Duration::from_secs(5),
        )
        .await?;
        if !(200..300).contains(&resp.status) {
            return Err(anyhow!("POST {path} returned HTTP {}", resp.status));
        }
        if resp.body.is_empty() {
            return Ok(ReloadAck {
                reloaded: true,
                reloaded_keys: Vec::new(),
                restart_required: false,
                message: None,
            });
        }
        Ok(serde_json::from_slice(&resp.body).unwrap_or(ReloadAck {
            reloaded: true,
            reloaded_keys: Vec::new(),
            restart_required: false,
            message: None,
        }))
    }

    async fn drain(
        &self,
        _ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
        deadline: Duration,
    ) -> Result<DrainAck> {
        let cfg = Self::cfg(spec);
        let target = Self::resolve_target(spec, &live.record)?;
        let path = format!("{}/drain", cfg.control_prefix.trim_end_matches('/'));
        let payload = serde_json::to_vec(&serde_json::json!({
            "timeout_ms": deadline.as_millis() as u64
        }))?;
        let resp = send_http1_request(
            &target,
            "POST",
            &path,
            live.control_token.as_deref(),
            Some(&payload),
            deadline.min(Duration::from_secs(5)),
        )
        .await?;
        if !(200..300).contains(&resp.status) {
            return Err(anyhow!("POST {path} returned HTTP {}", resp.status));
        }
        Ok(serde_json::from_slice(&resp.body).unwrap_or(DrainAck {
            draining: true,
            drained: true,
            active_requests: 0,
            blocking_reasons: Vec::new(),
        }))
    }

    async fn resume(
        &self,
        _ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &LiveProcess,
    ) -> Result<()> {
        let cfg = Self::cfg(spec);
        let target = Self::resolve_target(spec, &live.record)?;
        let path = format!("{}/resume", cfg.control_prefix.trim_end_matches('/'));
        let resp = send_http1_request(
            &target,
            "POST",
            &path,
            live.control_token.as_deref(),
            None,
            Duration::from_secs(5),
        )
        .await?;
        if !(200..300).contains(&resp.status) {
            return Err(anyhow!("POST {path} returned HTTP {}", resp.status));
        }
        Ok(())
    }

    async fn stop(
        &self,
        ctx: &DriverContext,
        spec: &ServiceSpec,
        live: &mut LiveProcess,
        deadline: Duration,
    ) -> Result<()> {
        let stem = record_stem(spec.id.as_str(), live.slot.as_deref());
        let cfg = Self::cfg(spec);
        if verify_record_matches_os(&live.record) {
            if let Ok(target) = Self::resolve_target(spec, &live.record) {
                let path = format!("{}/shutdown", cfg.control_prefix.trim_end_matches('/'));
                if let Ok(resp) = send_http1_request(
                    &target,
                    "POST",
                    &path,
                    live.control_token.as_deref(),
                    None,
                    Duration::from_secs(3),
                )
                .await
                {
                    if (200..300).contains(&resp.status)
                        && wait_for_exit_and_lock(&ctx.runtime_dir, &stem, live, deadline).await
                    {
                        return Ok(());
                    }
                }
            }
        }
        stop_verified_process_os(&ctx.runtime_dir, &stem, live, Duration::from_secs(3), true).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn minimal_http1_client_sends_bearer_token_and_parses_json() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(req.starts_with("POST /_supervisor/reload HTTP/1.1\r\n"));
            assert!(req.contains("Authorization: Bearer secret-tok-123\r\n"));
            let body = r#"{"reloaded":true,"reloaded_keys":["log_level"]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let target = HttpTarget::Tcp(addr.to_string());
        let resp = send_http1_request(
            &target,
            "POST",
            "/_supervisor/reload",
            Some("secret-tok-123"),
            Some(br#"{"supervisor_generation":"sup-1"}"#),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        let ack: ReloadAck = serde_json::from_slice(&resp.body).unwrap();
        assert!(ack.reloaded);
        assert_eq!(ack.reloaded_keys, vec!["log_level"]);
        srv.await.unwrap();
    }
}
