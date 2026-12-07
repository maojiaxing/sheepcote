//! Off-actor blocking I/O decoupled disk `blobs/` manager & two-phase GC.
//!
//! Guarantees:
//! - All filesystem operations run outside the `redb` Group Commit Actor thread.
//! - Per-`sha256` async mutex eliminates race between GC deletion and concurrent upload reuse.
//! - Bounded retry handles transient sharing-violation locks (e.g. Windows Defender AV scans).

use crate::actor::{CommandResult, StorageCommand, StorageHandle};
use crate::schema::{StoredStoreMeta, INLINE_BLOB_THRESHOLD};
use anyhow::Result;
use sha2::{Digest, Sha256};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

/// Default GC grace period before deleting unreferenced disk blobs (1 hour).
pub const DEFAULT_GC_GRACE_MS: u64 = 60 * 60 * 1000;
/// Number of files scanned per transaction-free chunk in GC Phase 1.
pub const GC_SCAN_CHUNK_SIZE: usize = 500;

/// Off-actor disk blob manager & two-phase garbage collector.
#[derive(Clone)]
pub struct BlobManager {
    storage: StorageHandle,
    blobs_dir: PathBuf,
    staging_dir: PathBuf,
    sha_locks: Arc<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>>,
}

impl BlobManager {
    pub fn new(storage: StorageHandle) -> Self {
        let blobs_dir = storage.state_dir().join("blobs");
        let staging_dir = storage.state_dir().join("staging");
        Self {
            storage,
            blobs_dir,
            staging_dir,
            sha_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn blobs_dir(&self) -> &Path {
        &self.blobs_dir
    }

    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    pub fn blob_path(&self, sha256: &str) -> PathBuf {
        let prefix = if sha256.len() >= 2 {
            &sha256[..2]
        } else {
            "00"
        };
        self.blobs_dir.join(prefix).join(sha256)
    }

    pub fn staging_path(&self, upload_id: &str) -> PathBuf {
        self.staging_dir.join(format!("{upload_id}.tmp"))
    }

    fn lock_for_sha(&self, sha256: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.sha_locks.lock().expect("sha_locks poisoned");
        if let Some(weak) = map.get(sha256) {
            if let Some(arc) = weak.upgrade() {
                return arc;
            }
        }
        // Opportunistic prune of dead entries
        if map.len() > 1024 {
            map.retain(|_, v| v.strong_count() > 0);
        }
        let arc = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(sha256.to_string(), Arc::downgrade(&arc));
        arc
    }

    /// Writes a non-streaming `> 64 KiB` (up to `1 MiB`) payload to disk blobs off-actor,
    /// then commits metadata in `redb`.
    #[allow(clippy::too_many_arguments)]
    pub async fn put_bytes(
        &self,
        namespace: String,
        key: String,
        bytes: Vec<u8>,
        expected_version: Option<u64>,
        ttl_seconds: Option<u64>,
        content_encoding: Option<String>,
        now_ms: u64,
    ) -> Result<StoredStoreMeta, RpcError> {
        let sha256 = sha256_hex(&bytes);
        if bytes.len() <= INLINE_BLOB_THRESHOLD {
            match self
                .storage
                .execute(StorageCommand::StorePutInline {
                    namespace,
                    key,
                    bytes,
                    sha256,
                    expected_version,
                    ttl_seconds,
                    content_encoding,
                    now_ms,
                })
                .await?
            {
                CommandResult::StoreMeta(m) => Ok(m),
                _ => Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                )),
            }
        } else {
            let size_bytes = bytes.len() as u64;
            let sha_lock = self.lock_for_sha(&sha256);
            let _guard = sha_lock.lock().await;

            // Cancel any pending GC mark for this sha256 by writing a temp file & moving atomically.
            let tmp_path = self.staging_path(&format!("put-{}", ulid::Ulid::new()));
            let dest_path = self.blob_path(&sha256);
            let tmp_clone = tmp_path.clone();
            let dest_clone = dest_path.clone();
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                if let Some(parent) = tmp_clone.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&tmp_clone, &bytes)?;
                atomic_install_blob(&tmp_clone, &dest_clone)
            })
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("io join: {e}")))?
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("blob write: {e}")))?;

            let res = self
                .storage
                .execute(StorageCommand::StorePutDiskBlob {
                    namespace,
                    key,
                    size_bytes,
                    sha256,
                    expected_version,
                    ttl_seconds,
                    content_encoding,
                    now_ms,
                })
                .await?;
            match res {
                CommandResult::StoreMeta(m) => Ok(m),
                _ => Err(RpcError::from_kind(
                    ErrorKind::Internal,
                    "unexpected storage result",
                )),
            }
        }
    }

    /// Commits a staged streaming upload following the exact race-free 5-step sequence:
    /// (a) acquire per-`sha256` async mutex off-actor;
    /// (b) Short Metadata Tx #1: remove `sha256` from `gc_candidates` and pin `finalized_sha256` in `active_uploads`;
    /// (c) Off-actor blocking I/O: atomic move `staging/<upload_id>.tmp -> blobs/<ab>/<sha256>` (with sharing-lock retry);
    /// (d) Short Metadata Tx #2: write `store_meta`/`store_by_blob` and delete `active_uploads` (even on `Conflict`);
    /// (e) Clean any leftover `.tmp` and release mutex.
    pub async fn commit_staged_upload(
        &self,
        upload_id: &str,
        expected_sha256: &str,
        now_ms: u64,
    ) -> Result<StoredStoreMeta, RpcError> {
        let sess = self.storage.get_active_upload(upload_id)?.ok_or_else(|| {
            RpcError::from_kind(
                ErrorKind::NotFound,
                format!("upload session `{upload_id}` not found"),
            )
        })?;
        let tmp_path = PathBuf::from(&sess.tmp_path);

        // Compute actual size & sha256 off-actor
        let tmp_verify = tmp_path.clone();
        let (actual_sha256, size_bytes) =
            tokio::task::spawn_blocking(move || hash_file(&tmp_verify))
                .await
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("io join: {e}")))?
                .map_err(|e| {
                    RpcError::from_kind(
                        ErrorKind::Internal,
                        format!("failed reading staging file: {e}"),
                    )
                })?;

        if actual_sha256 != expected_sha256 {
            let _ = self
                .storage
                .execute(StorageCommand::DeleteUploadSession {
                    upload_id: upload_id.to_string(),
                })
                .await;
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!(
                    "upload sha256 mismatch: expected {expected_sha256}, computed {actual_sha256}"
                ),
            ));
        }

        // (a) Acquire per-sha256 async mutex off-actor
        let sha_lock = self.lock_for_sha(&actual_sha256);
        let _guard = sha_lock.lock().await;

        // (b) Short Metadata Tx #1: cancel gc_candidates & pin finalized_sha256 on active_uploads
        self.storage
            .execute(StorageCommand::PinUploadBlob {
                upload_id: upload_id.to_string(),
                sha256: actual_sha256.clone(),
            })
            .await?;

        // (c) Off-actor blocking I/O: inline if <= 64 KiB, else atomic move to blobs/<ab>/<sha256>
        let inline_bytes = if size_bytes <= INLINE_BLOB_THRESHOLD as u64 {
            let p = tmp_path.clone();
            let raw = tokio::task::spawn_blocking(move || std::fs::read(&p))
                .await
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("io join: {e}")))?
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("read tmp: {e}")))?;
            Some(raw)
        } else {
            let src = tmp_path.clone();
            let dest = self.blob_path(&actual_sha256);
            tokio::task::spawn_blocking(move || atomic_install_blob(&src, &dest))
                .await
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("io join: {e}")))?
                .map_err(|e| {
                    RpcError::from_kind(ErrorKind::Internal, format!("blob move failed: {e}"))
                })?;
            None
        };

        // (d) Short Metadata Tx #2: write store_meta/store_by_blob and delete active_uploads
        let commit_res = self
            .storage
            .execute(StorageCommand::FinalizeUploadStore {
                upload_id: upload_id.to_string(),
                sha256: actual_sha256,
                size_bytes,
                inline_bytes,
                now_ms,
            })
            .await;

        // (e) Clean any residual .tmp file regardless of Tx #2 result
        let _ = tokio::fs::remove_file(&tmp_path).await;

        match commit_res? {
            CommandResult::StoreMeta(m) => Ok(m),
            _ => Err(RpcError::from_kind(
                ErrorKind::Internal,
                "unexpected storage result",
            )),
        }
    }

    /// Reads content by `(sha256, size_bytes)` from `inline_blobs` (`<= 64 KiB`) or disk `blobs/`.
    pub async fn read_blob_bytes(
        &self,
        sha256: &str,
        size_bytes: u64,
    ) -> Result<Vec<u8>, RpcError> {
        if size_bytes <= INLINE_BLOB_THRESHOLD as u64 {
            if let Some(bytes) = self.storage.get_inline_blob(sha256)? {
                return Ok(bytes);
            }
        }
        let path = self.blob_path(sha256);
        tokio::task::spawn_blocking(move || std::fs::read(&path))
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("io join: {e}")))?
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    RpcError::from_kind(ErrorKind::NotFound, "blob payload not found on disk")
                } else {
                    RpcError::from_kind(ErrorKind::Internal, format!("blob read error: {e}"))
                }
            })
    }

    /// Computes total disk bytes currently occupied under `blobs/`.
    pub async fn total_disk_blobs_bytes(&self) -> u64 {
        let dir = self.blobs_dir.clone();
        tokio::task::spawn_blocking(move || sum_dir_bytes(&dir))
            .await
            .unwrap_or(0)
    }

    /// GC Phase 1 (15m cadence): transaction-free disk walk in chunks of 500 files,
    /// short `< 1 ms` `ReadTransaction` per chunk, then Actor marks unreferenced `gc_candidates`.
    pub async fn gc_scan_disk_blobs(&self, now_ms: u64) -> Result<usize, RpcError> {
        let dir = self.blobs_dir.clone();
        let all_shas = tokio::task::spawn_blocking(move || enumerate_blob_shas(&dir))
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("gc walk join: {e}")))?;

        let mut marked = 0usize;
        for chunk in all_shas.chunks(GC_SCAN_CHUNK_SIZE) {
            let unref = self.storage.find_unreferenced_blobs(chunk)?;
            if !unref.is_empty() {
                marked += unref.len();
                self.storage
                    .execute(StorageCommand::MarkGcCandidates {
                        sha256s: unref,
                        now_ms,
                    })
                    .await?;
            }
        }
        Ok(marked)
    }

    /// GC Phase 2 (60s cadence): reclaims `gc_candidates` older than `grace_ms` (default 1 hour).
    pub async fn gc_reclaim_expired(&self, now_ms: u64, grace_ms: u64) -> Result<usize, RpcError> {
        let grace_cutoff = now_ms.saturating_sub(grace_ms);
        let candidates = self.storage.list_gc_candidates()?;
        let mut deleted = 0usize;

        for (sha, marked_at) in candidates {
            if marked_at > grace_cutoff {
                continue;
            }
            let sha_lock = self.lock_for_sha(&sha);
            let Ok(_guard) = sha_lock.try_lock() else {
                // Active upload holds this sha256 lock -> skip safely.
                continue;
            };

            let should_delete = match self
                .storage
                .execute(StorageCommand::ConfirmGcDelete {
                    sha256: sha.clone(),
                    grace_cutoff_ms: grace_cutoff,
                })
                .await?
            {
                CommandResult::Bool(b) => b,
                _ => false,
            };

            if should_delete {
                let path = self.blob_path(&sha);
                let _ = tokio::task::spawn_blocking(move || remove_file_with_retry(&path)).await;
                deleted += 1;
            }
        }
        Ok(deleted)
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn hash_file(path: &Path) -> std::io::Result<(String, u64)> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), total))
}

/// Atomically moves `tmp_path` into immutable `dest_path`, retrying boundedly on transient
/// sharing-violation locks (Windows Defender / AV scanners).
fn atomic_install_blob(tmp_path: &Path, dest_path: &Path) -> std::io::Result<()> {
    if let Some(parent) = dest_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if dest_path.exists() {
        // Content-addressed immutable blob already present: clean up duplicate temp file.
        let _ = remove_file_with_retry(tmp_path);
        return Ok(());
    }

    let mut delay = Duration::from_millis(10);
    for attempt in 0..8 {
        match std::fs::rename(tmp_path, dest_path) {
            Ok(()) => return Ok(()),
            Err(e) if dest_path.exists() => {
                let _ = remove_file_with_retry(tmp_path);
                let _ = e;
                return Ok(());
            }
            Err(e) if is_retryable_fs_lock(&e) && attempt < 7 => {
                std::thread::sleep(delay);
                delay = (delay * 2).min(Duration::from_millis(250));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn remove_file_with_retry(path: &Path) -> std::io::Result<()> {
    let mut delay = Duration::from_millis(10);
    for attempt in 0..6 {
        match std::fs::remove_file(path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) if is_retryable_fs_lock(&e) && attempt < 5 => {
                std::thread::sleep(delay);
                delay = (delay * 2).min(Duration::from_millis(200));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn is_retryable_fs_lock(e: &std::io::Error) -> bool {
    if e.kind() == std::io::ErrorKind::PermissionDenied {
        return true;
    }
    // Windows ERROR_SHARING_VIOLATION (32) and ERROR_LOCK_VIOLATION (33)
    matches!(e.raw_os_error(), Some(32) | Some(33))
}

fn enumerate_blob_shas(blobs_dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(buckets) = std::fs::read_dir(blobs_dir) else {
        return out;
    };
    for bucket in buckets.flatten() {
        if !bucket.path().is_dir() {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(bucket.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            if entry.path().is_file() {
                if let Some(name) = entry.file_name().to_str() {
                    out.push(name.to_string());
                }
            }
        }
    }
    out
}

fn sum_dir_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(buckets) = std::fs::read_dir(dir) else {
        return 0;
    };
    for bucket in buckets.flatten() {
        let p = bucket.path();
        if p.is_dir() {
            if let Ok(entries) = std::fs::read_dir(p) {
                for entry in entries.flatten() {
                    if let Ok(m) = entry.metadata() {
                        if m.is_file() {
                            total = total.saturating_add(m.len());
                        }
                    }
                }
            }
        }
    }
    total
}
