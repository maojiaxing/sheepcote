//! Pure-Rust `redb` Group Commit persistence, `inline_blobs`, off-actor `blobs/`,
//! offline read-only `db-dump` (redacted), and offline `compact_database`.

pub mod actor;
pub mod blobs;
pub mod migrations;
pub mod schema;

pub use actor::{
    CommandResult, HotIndexes, IdempotencyCommit, MonotonicClock, StorageCommand, StorageHandle,
    StorageInspectStats,
};
pub use blobs::{sha256_hex, BlobManager, DEFAULT_GC_GRACE_MS, GC_SCAN_CHUNK_SIZE};
pub use migrations::{validate_and_migrate, validate_and_migrate_default, MigrationError};
pub use schema::*;

use anyhow::{Context, Result};
use redb::{Database, ReadableTable, ReadableTableMetadata, StorageBackend};
use serde_json::{json, Value};
use sheepcote_proto::methods::{AgentSessionRecord, InboxMessage, PrincipalRecord};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Mutex;

#[derive(Debug)]
struct OverlayState {
    len: u64,
    writes: Vec<(u64, Vec<u8>)>,
}

/// Strictly non-mutating read-only `StorageBackend` backed by `std::fs::File::open`
/// with an in-memory copy-on-write overlay so `redb` open/recovery never modifies
/// stopped `.redb` or `.bak` files on disk.
#[derive(Debug)]
struct ReadOnlyFileBackend {
    file: Mutex<std::fs::File>,
    orig_len: u64,
    overlay: Mutex<OverlayState>,
}

impl ReadOnlyFileBackend {
    fn open(path: &Path) -> std::io::Result<Self> {
        let file = std::fs::File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            file: Mutex::new(file),
            orig_len: len,
            overlay: Mutex::new(OverlayState {
                len,
                writes: Vec::new(),
            }),
        })
    }
}

impl StorageBackend for ReadOnlyFileBackend {
    fn len(&self) -> std::result::Result<u64, std::io::Error> {
        Ok(self.overlay.lock().expect("overlay lock").len)
    }

    fn read(&self, offset: u64, len: usize) -> std::result::Result<Vec<u8>, std::io::Error> {
        let mut buf = vec![0u8; len];
        if offset < self.orig_len {
            let disk_avail = (self.orig_len - offset).min(len as u64) as usize;
            if disk_avail > 0 {
                let mut f = self.file.lock().expect("ro file lock poisoned");
                f.seek(SeekFrom::Start(offset))?;
                f.read_exact(&mut buf[..disk_avail])?;
            }
        }
        let guard = self.overlay.lock().expect("overlay lock");
        let req_end = offset.saturating_add(len as u64);
        for (w_off, w_data) in &guard.writes {
            let w_end = w_off.saturating_add(w_data.len() as u64);
            let overlap_start = offset.max(*w_off);
            let overlap_end = req_end.min(w_end);
            if overlap_start < overlap_end {
                let dst_start = (overlap_start - offset) as usize;
                let src_start = (overlap_start - *w_off) as usize;
                let count = (overlap_end - overlap_start) as usize;
                buf[dst_start..dst_start + count]
                    .copy_from_slice(&w_data[src_start..src_start + count]);
            }
        }
        Ok(buf)
    }

    fn set_len(&self, len: u64) -> std::result::Result<(), std::io::Error> {
        self.overlay.lock().expect("overlay lock").len = len;
        Ok(())
    }

    fn sync_data(&self, _eventual: bool) -> std::result::Result<(), std::io::Error> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), std::io::Error> {
        let mut guard = self.overlay.lock().expect("overlay lock");
        let end = offset.saturating_add(data.len() as u64);
        if end > guard.len {
            guard.len = end;
        }
        guard.writes.push((offset, data.to_vec()));
        Ok(())
    }
}

/// Opens a stopped or `.bak` `state.redb` file strictly read-only
/// and produces a redacted JSON dump (masking `token_hashes` and `token_hash`).
pub fn open_readonly_dump(db_path: &Path) -> Result<Value> {
    let backend = ReadOnlyFileBackend::open(db_path)
        .with_context(|| format!("failed to open read-only redb at {}", db_path.display()))?;
    let db = Database::builder()
        .create_with_backend(backend)
        .with_context(|| format!("failed to load read-only redb at {}", db_path.display()))?;
    let tx = db.begin_read()?;

    let schema_version = tx
        .open_table(META_SCHEMA)
        .ok()
        .and_then(|t| t.get(SCHEMA_VERSION_KEY).ok().flatten().map(|v| v.value()));

    let mut principals = Vec::new();
    if let Ok(tbl) = tx.open_table(PRINCIPALS) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: PrincipalRecord = serde_json::from_slice(v.value())?;
            principals.push(rec.redacted());
        }
    }

    let mut enrollment_tokens = Vec::new();
    if let Ok(tbl) = tx.open_table(ENROLLMENT_TOKENS) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let mut rec: EnrollmentTokenRecord = serde_json::from_slice(v.value())?;
            rec.token_hash = "[REDACTED]".to_string();
            enrollment_tokens.push(rec);
        }
    }

    let mut machines = Vec::new();
    if let Ok(tbl) = tx.open_table(MACHINES) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: StoredMachineRecord = serde_json::from_slice(v.value())?;
            machines.push(rec);
        }
    }

    let mut terminals_active = Vec::new();
    if let Ok(tbl) = tx.open_table(TERMINALS_ACTIVE) {
        for entry in tbl.iter()? {
            let (k, v) = entry?;
            let (mid, tid) = k.value();
            let own: ActiveTerminalOwnership = serde_json::from_slice(v.value())?;
            terminals_active.push(json!({
                "machine_id": mid,
                "terminal_id": tid,
                "owner_principal_id": own.owner_principal_id,
                "labels": own.labels,
            }));
        }
    }

    let mut agents = Vec::new();
    if let Ok(tbl) = tx.open_table(AGENTS) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: StoredAgentRecord = serde_json::from_slice(v.value())?;
            agents.push(rec);
        }
    }

    let mut agent_sessions = Vec::new();
    if let Ok(tbl) = tx.open_table(AGENT_SESSIONS) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: AgentSessionRecord = serde_json::from_slice(v.value())?;
            agent_sessions.push(rec);
        }
    }

    let mut inbox_active = Vec::new();
    if let Ok(tbl) = tx.open_table(INBOX_ACTIVE) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: InboxMessage = serde_json::from_slice(v.value())?;
            inbox_active.push(rec);
        }
    }

    let mut inbox_archive = Vec::new();
    if let Ok(tbl) = tx.open_table(INBOX_ARCHIVE) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: InboxMessage = serde_json::from_slice(v.value())?;
            inbox_archive.push(rec);
        }
    }

    let mut store_meta = Vec::new();
    if let Ok(tbl) = tx.open_table(STORE_META) {
        for entry in tbl.iter()? {
            let (_, v) = entry?;
            let rec: StoredStoreMeta = serde_json::from_slice(v.value())?;
            store_meta.push(rec);
        }
    }

    let mut gc_candidates = Vec::new();
    if let Ok(tbl) = tx.open_table(GC_CANDIDATES) {
        for entry in tbl.iter()? {
            let (k, v) = entry?;
            gc_candidates.push(json!({ "sha256": k.value(), "marked_at_ms": v.value() }));
        }
    }

    let inline_blobs_count = tx
        .open_table(INLINE_BLOBS)
        .ok()
        .and_then(|t| t.len().ok())
        .unwrap_or(0);
    let active_uploads_count = tx
        .open_table(ACTIVE_UPLOADS)
        .ok()
        .and_then(|t| t.len().ok())
        .unwrap_or(0);
    let idempotency_keys_count = tx
        .open_table(IDEMPOTENCY_KEYS)
        .ok()
        .and_then(|t| t.len().ok())
        .unwrap_or(0);

    Ok(json!({
        "schema_version": schema_version,
        "principals": principals,
        "enrollment_tokens": enrollment_tokens,
        "machines": machines,
        "terminals_active": terminals_active,
        "agents": agents,
        "agent_sessions": agent_sessions,
        "inbox_active": inbox_active,
        "inbox_archive": inbox_archive,
        "store_meta": store_meta,
        "gc_candidates": gc_candidates,
        "counts": {
            "inline_blobs": inline_blobs_count,
            "active_uploads": active_uploads_count,
            "idempotency_keys": idempotency_keys_count,
        }
    }))
}

/// Reads `META_SCHEMA` version from a `state.redb` file strictly read-only (never mutating disk).
pub fn inspect_schema_version_readonly(db_path: &Path) -> Result<Option<u32>> {
    if !db_path.exists() {
        return Ok(None);
    }
    let backend = ReadOnlyFileBackend::open(db_path)
        .with_context(|| format!("failed to open read-only redb at {}", db_path.display()))?;
    let db = Database::builder()
        .create_with_backend(backend)
        .with_context(|| format!("failed to load read-only redb at {}", db_path.display()))?;
    let tx = db.begin_read()?;
    let schema_version = tx
        .open_table(META_SCHEMA)
        .ok()
        .and_then(|t| t.get(SCHEMA_VERSION_KEY).ok().flatten().map(|v| v.value()));
    Ok(schema_version)
}

/// Offline maintenance compaction loop (`while db.compact()? {}`) reclaiming fragmented CoW pages.
pub fn compact_database(db_path: &Path) -> Result<u32> {
    let mut db = Database::open(db_path).with_context(|| {
        format!(
            "failed to open redb for compaction at {}",
            db_path.display()
        )
    })?;
    let mut rounds = 0u32;
    while db.compact()? {
        rounds += 1;
        if rounds >= 64 {
            break;
        }
    }
    Ok(rounds)
}
