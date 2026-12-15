//! Asynchronous buffered daily-rotated JSONL audit logger (`audit/YYYY-MM-DD.jsonl`, 30d retention).
//!
//! Shared by both Cloud and Worker. Always propagates `trace_id` and redacts credential fields.

use serde::Serialize;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

const AUDIT_RETENTION_DAYS: u64 = 30;
const SENSITIVE_KEYS: &[&str] = &[
    "token",
    "bearer_token",
    "raw_token",
    "token_hash",
    "token_hashes",
    "password",
    "secret",
    "api_key",
    "private_key",
];

#[derive(Debug, Clone, Serialize)]
pub struct AuditEntry {
    pub timestamp_ms: u64,
    pub role: String,
    pub principal_id: String,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// Non-blocking handle to the async JSONL audit writer task.
#[derive(Clone)]
pub struct AuditLogger {
    tx: mpsc::Sender<AuditEntry>,
    role: String,
}

impl AuditLogger {
    /// Spawns a background async audit writer targeting `<state_dir>/audit/YYYY-MM-DD.jsonl`.
    pub fn spawn(state_dir: &Path, role: impl Into<String>) -> Self {
        let audit_dir = state_dir.join("audit");
        let _ = std::fs::create_dir_all(&audit_dir);
        let (tx, rx) = mpsc::channel::<AuditEntry>(4096);
        let role_s = role.into();
        tokio::spawn(run_audit_writer(audit_dir, rx));
        Self { tx, role: role_s }
    }

    /// Creates a no-op logger (useful for unit tests without disk state).
    pub fn noop(role: impl Into<String>) -> Self {
        let (tx, mut rx) = mpsc::channel::<AuditEntry>(64);
        tokio::spawn(async move { while rx.recv().await.is_some() {} });
        Self {
            tx,
            role: role.into(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &self,
        principal_id: &str,
        method: &str,
        machine_id: Option<&str>,
        trace_id: Option<&str>,
        outcome: &str,
        error_kind: Option<&str>,
        details: Option<serde_json::Value>,
    ) {
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let sanitized = details.map(redact_sensitive_value);
        let entry = AuditEntry {
            timestamp_ms,
            role: self.role.clone(),
            principal_id: principal_id.to_string(),
            method: method.to_string(),
            machine_id: machine_id.map(ToString::to_string),
            trace_id: trace_id.map(ToString::to_string),
            outcome: outcome.to_string(),
            error_kind: error_kind.map(ToString::to_string),
            details: sanitized,
        };
        let _ = self.tx.try_send(entry);
    }
}

fn redact_sensitive_value(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, val) in map {
                let lower = k.to_ascii_lowercase();
                if SENSITIVE_KEYS.iter().any(|s| lower.contains(s)) {
                    out.insert(k, serde_json::Value::String("[REDACTED]".to_string()));
                } else {
                    out.insert(k, redact_sensitive_value(val));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(redact_sensitive_value).collect())
        }
        other => other,
    }
}

async fn run_audit_writer(audit_dir: PathBuf, mut rx: mpsc::Receiver<AuditEntry>) {
    prune_old_audit_files(&audit_dir).await;
    let mut current_date = String::new();
    let mut file: Option<tokio::fs::File> = None;

    while let Some(entry) = rx.recv().await {
        let date = format_utc_date(entry.timestamp_ms);
        if date != current_date || file.is_none() {
            current_date = date.clone();
            let path = audit_dir.join(format!("{date}.jsonl"));
            match tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .await
            {
                Ok(f) => file = Some(f),
                Err(e) => {
                    tracing::warn!(error = %e, path = %path.display(), "failed opening audit log");
                    file = None;
                }
            }
            prune_old_audit_files(&audit_dir).await;
        }

        if let Some(ref mut f) = file {
            if let Ok(mut line) = serde_json::to_vec(&entry) {
                line.push(b'\n');
                if let Err(e) = f.write_all(&line).await {
                    tracing::warn!(error = %e, "audit log write failed");
                }
            }
        }
    }
}

async fn prune_old_audit_files(audit_dir: &Path) {
    let cutoff = SystemTime::now()
        .checked_sub(std::time::Duration::from_secs(
            AUDIT_RETENTION_DAYS * 86_400,
        ))
        .unwrap_or(UNIX_EPOCH);
    let Ok(mut rd) = tokio::fs::read_dir(audit_dir).await else {
        return;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        if let Ok(meta) = entry.metadata().await {
            if let Ok(modified) = meta.modified() {
                if modified < cutoff {
                    let _ = tokio::fs::remove_file(&path).await;
                }
            }
        }
    }
}

/// Converts Unix Epoch ms into `YYYY-MM-DD` UTC (Howard Hinnant's civil-from-days algorithm).
fn format_utc_date(unix_ms: u64) -> String {
    let days = (unix_ms / 86_400_000) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}
