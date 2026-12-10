//! Worker-side `filesystem` service (`read`, `write`, `edit`, streaming `upload`/`download`
//! with `Path` + `TerminalStaging` quotas, `WorkerLocalSandbox`, and 30s stream completion barrier).

use crate::security::WorkerLocalSandbox;
use crate::session::{await_stream_barrier, SessionHandle, STREAM_BARRIER_TIMEOUT};
use base64::Engine;
use serde_json::json;
use sha2::{Digest, Sha256};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind, DEFAULT_STREAM_CHUNK_LEN};
use sheepcote_proto::methods::{
    FilesystemAbortResult, FilesystemDownloadAbortParams, FilesystemDownloadBeginParams,
    FilesystemDownloadBeginResult, FilesystemEditParams, FilesystemEditResult,
    FilesystemReadParams, FilesystemReadResult, FilesystemUploadAbortParams,
    FilesystemUploadBeginParams, FilesystemUploadBeginResult, FilesystemUploadFinishParams,
    FilesystemUploadFinishResult, FilesystemUploadTarget, FilesystemWriteParams,
    FilesystemWriteResult, MAX_INLINE_FILESYSTEM_READ_BYTES,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

struct ActiveFsUpload {
    conn_id: u64,
    tmp_path: PathBuf,
    dest_path: PathBuf,
    channel: u32,
    barrier_rx: oneshot::Receiver<Result<Option<ClosePayload>, RpcError>>,
    computed: Arc<Mutex<Option<(String, u64)>>>,
}

type ActiveDownloads = HashMap<(u64, u32), oneshot::Sender<()>>;

/// Worker-side filesystem service enforcing `WorkerLocalSandbox` unconditionally.
#[derive(Clone)]
pub struct FilesystemService {
    state_dir: PathBuf,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    terminal_staging_quota: Arc<AtomicU64>,
    node_staging_quota: Arc<AtomicU64>,
    uploads: Arc<Mutex<HashMap<String, ActiveFsUpload>>>,
    downloads: Arc<Mutex<ActiveDownloads>>,
}

impl FilesystemService {
    pub fn new(
        state_dir: PathBuf,
        sandbox: Arc<RwLock<WorkerLocalSandbox>>,
        terminal_staging_quota: u64,
        node_staging_quota: u64,
    ) -> Self {
        let _ = std::fs::create_dir_all(state_dir.join("staging").join("terminals"));
        Self {
            state_dir,
            sandbox,
            terminal_staging_quota: Arc::new(AtomicU64::new(terminal_staging_quota)),
            node_staging_quota: Arc::new(AtomicU64::new(node_staging_quota)),
            uploads: Arc::new(Mutex::new(HashMap::new())),
            downloads: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn update_quotas(&self, terminal_quota: u64, node_quota: u64) {
        self.terminal_staging_quota
            .store(terminal_quota, Ordering::Relaxed);
        self.node_staging_quota.store(node_quota, Ordering::Relaxed);
    }

    /// Removes staging directory for an exited/killed terminal.
    pub fn cleanup_terminal_staging(&self, terminal_id: &str) {
        let dir = self
            .state_dir
            .join("staging")
            .join("terminals")
            .join(terminal_id);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Cleans up any unfinished uploads and active downloads owned by a disconnected session.
    pub fn cleanup_session(&self, conn_id: u64) {
        let orphan_tmps: Vec<PathBuf> = {
            let mut map = self.uploads.lock().unwrap();
            let ids: Vec<String> = map
                .iter()
                .filter(|(_, u)| u.conn_id == conn_id)
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| map.remove(&id).map(|u| u.tmp_path))
                .collect()
        };
        for tmp in orphan_tmps {
            let _ = std::fs::remove_file(tmp);
        }

        let mut dls = self.downloads.lock().unwrap();
        let keys: Vec<(u64, u32)> = dls
            .keys()
            .copied()
            .filter(|(cid, _)| *cid == conn_id)
            .collect();
        for key in keys {
            if let Some(cancel) = dls.remove(&key) {
                let _ = cancel.send(());
            }
        }
    }

    pub async fn read(
        &self,
        params: FilesystemReadParams,
    ) -> Result<FilesystemReadResult, RpcError> {
        let resolved = self
            .sandbox
            .read()
            .unwrap()
            .validate_path(&params.path, false)?;
        let max_bytes = params
            .max_bytes
            .map(|m| m as usize)
            .unwrap_or(MAX_INLINE_FILESYSTEM_READ_BYTES);
        if max_bytes > MAX_INLINE_FILESYSTEM_READ_BYTES {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("max_bytes {max_bytes} exceeds 1 MiB inline limit; use filesystem.download_begin"),
            ));
        }
        let offset = params.offset_bytes.unwrap_or(0);

        tokio::task::spawn_blocking(move || -> Result<FilesystemReadResult, RpcError> {
            let mut file = std::fs::File::open(&resolved).map_err(map_io)?;
            let total_size = file.metadata().map_err(map_io)?.len();
            if offset > total_size {
                return Ok(FilesystemReadResult {
                    content_b64: String::new(),
                    size_bytes: total_size,
                    truncated: false,
                });
            }
            file.seek(SeekFrom::Start(offset)).map_err(map_io)?;
            let remaining = (total_size - offset) as usize;
            let to_read = remaining.min(max_bytes);
            let mut buf = vec![0u8; to_read];
            file.read_exact(&mut buf).map_err(map_io)?;
            let truncated = remaining > to_read;
            Ok(FilesystemReadResult {
                content_b64: base64::engine::general_purpose::STANDARD.encode(&buf),
                size_bytes: total_size,
                truncated,
            })
        })
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?
    }

    pub async fn write(
        &self,
        params: FilesystemWriteParams,
    ) -> Result<FilesystemWriteResult, RpcError> {
        let resolved = self
            .sandbox
            .read()
            .unwrap()
            .validate_path(&params.path, true)?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(params.content_b64.as_bytes())
            .map_err(|e| {
                RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid base64: {e}"))
            })?;
        let create_parents = params.create_parents.unwrap_or(false);

        tokio::task::spawn_blocking(move || -> Result<FilesystemWriteResult, RpcError> {
            let sha = sha256_bytes(&bytes);
            let written = bytes.len() as u64;
            atomic_write_with_retry(&resolved, &bytes, create_parents).map_err(map_io)?;
            Ok(FilesystemWriteResult {
                bytes_written: written,
                sha256: sha,
            })
        })
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?
    }

    pub async fn edit(
        &self,
        params: FilesystemEditParams,
    ) -> Result<FilesystemEditResult, RpcError> {
        let resolved = self
            .sandbox
            .read()
            .unwrap()
            .validate_path(&params.path, false)?;
        let edits = params.edits;

        tokio::task::spawn_blocking(move || -> Result<FilesystemEditResult, RpcError> {
            let mut content = std::fs::read_to_string(&resolved).map_err(map_io)?;
            for (idx, edit) in edits.iter().enumerate() {
                if edit.old_text.is_empty() {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        "old_text must not be empty",
                    )
                    .with_details(json!({ "edit_index": idx, "match_count": 0 })));
                }
                let count = content.matches(&edit.old_text).count();
                if count != 1 {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("edit at index {idx} expected exactly 1 match, found {count}"),
                    )
                    .with_details(json!({ "edit_index": idx, "match_count": count })));
                }
                content = content.replacen(&edit.old_text, &edit.new_text, 1);
            }
            let bytes = content.into_bytes();
            let sha = sha256_bytes(&bytes);
            atomic_write_with_retry(&resolved, &bytes, false).map_err(map_io)?;
            Ok(FilesystemEditResult {
                edits_applied: edits.len() as u32,
                sha256: sha,
            })
        })
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?
    }

    pub async fn upload_begin(
        &self,
        session: &SessionHandle,
        params: FilesystemUploadBeginParams,
    ) -> Result<FilesystemUploadBeginResult, RpcError> {
        let (dest_path, size_cap) = match params.target {
            FilesystemUploadTarget::Path { path } => {
                let resolved = self.sandbox.read().unwrap().validate_path(&path, true)?;
                (resolved, 256 * 1024 * 1024u64)
            }
            FilesystemUploadTarget::TerminalStaging {
                terminal_id,
                filename,
            } => {
                let clean_name = WorkerLocalSandbox::sanitize_staging_filename(&filename)?;
                let clean_tid = WorkerLocalSandbox::sanitize_staging_filename(&terminal_id)?;
                let term_dir = self
                    .state_dir
                    .join("staging")
                    .join("terminals")
                    .join(&clean_tid);
                let node_root = self.state_dir.join("staging").join("terminals");
                let term_quota = self.terminal_staging_quota.load(Ordering::Relaxed);
                let node_quota = self.node_staging_quota.load(Ordering::Relaxed);
                let term_used = dir_size_bytes(&term_dir);
                let node_used = dir_size_bytes(&node_root);
                let expected = params.expected_size_bytes.unwrap_or(0);
                if term_used.saturating_add(expected) > term_quota {
                    return Err(RpcError::from_kind(
                        ErrorKind::QuotaExceeded,
                        "terminal staging quota exceeded",
                    ));
                }
                if node_used.saturating_add(expected) > node_quota {
                    return Err(RpcError::from_kind(
                        ErrorKind::QuotaExceeded,
                        "node staging quota exceeded",
                    ));
                }
                std::fs::create_dir_all(&term_dir).map_err(map_io)?;
                let rem = (term_quota - term_used).min(node_quota - node_used);
                (term_dir.join(clean_name), rem)
            }
        };

        let upload_id = format!("fup_{}", ulid::Ulid::new());
        let staging_dir = self.state_dir.join("staging");
        std::fs::create_dir_all(&staging_dir).map_err(map_io)?;
        let tmp_path = staging_dir.join(format!("{upload_id}.tmp"));

        let ch = session.alloc_channel();
        let mut rx = session.register_channel(ch, 64);
        let (barrier_tx, barrier_rx) = oneshot::channel();
        let computed = Arc::new(Mutex::new(None));
        let computed_c = Arc::clone(&computed);
        let sess = session.clone();
        let tmp_c = tmp_path.clone();
        let uploads_bg = Arc::clone(&self.uploads);
        let upload_id_bg = upload_id.clone();

        tokio::spawn(async move {
            let mut file = match tokio::fs::File::create(&tmp_c).await {
                Ok(f) => f,
                Err(e) => {
                    let _ = barrier_tx.send(Err(RpcError::from_kind(
                        ErrorKind::Internal,
                        format!("create upload tmp failed: {e}"),
                    )));
                    sess.unregister_channel(ch);
                    return;
                }
            };
            let mut hasher = Sha256::new();
            let mut written = 0u64;
            let mut res = Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "upload channel closed before Close frame",
            ));

            while let Some(frame) = rx.recv().await {
                match frame.kind {
                    FrameKind::Data => {
                        written = written.saturating_add(frame.payload.len() as u64);
                        if written > size_cap {
                            res = Err(RpcError::from_kind(
                                ErrorKind::QuotaExceeded,
                                "upload exceeded allowed size quota",
                            ));
                            break;
                        }
                        hasher.update(&frame.payload);
                        if let Err(e) = file.write_all(&frame.payload).await {
                            res = Err(RpcError::from_kind(
                                ErrorKind::Internal,
                                format!("upload write failed: {e}"),
                            ));
                            break;
                        }
                        sess.send_credit(ch, frame.payload.len() as u32);
                    }
                    FrameKind::Close => {
                        let _ = file.flush().await;
                        let sha = hex::encode(hasher.finalize());
                        *computed_c.lock().unwrap() = Some((sha, written));
                        res = Ok(frame.parse_close().ok().flatten());
                        break;
                    }
                    _ => {}
                }
            }
            drop(file);
            let session_gone = sess.is_closed();
            let _ = barrier_tx.send(res);
            sess.unregister_channel(ch);
            if session_gone {
                let orphan_tmp = uploads_bg
                    .lock()
                    .unwrap()
                    .remove(&upload_id_bg)
                    .map(|o| o.tmp_path);
                if let Some(tmp_path) = orphan_tmp {
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                }
            }
        });

        self.uploads.lock().unwrap().insert(
            upload_id.clone(),
            ActiveFsUpload {
                conn_id: session.conn_id(),
                tmp_path,
                dest_path,
                channel: ch,
                barrier_rx,
                computed,
            },
        );

        Ok(FilesystemUploadBeginResult {
            upload_id,
            channel: ch,
        })
    }

    pub async fn upload_finish(
        &self,
        params: FilesystemUploadFinishParams,
    ) -> Result<FilesystemUploadFinishResult, RpcError> {
        let up = self
            .uploads
            .lock()
            .unwrap()
            .remove(&params.upload_id)
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("upload_id `{}` not found", params.upload_id),
                )
            })?;

        let _close = match await_stream_barrier(up.barrier_rx, STREAM_BARRIER_TIMEOUT).await {
            Ok(c) => c,
            Err(e) => {
                let _ = tokio::fs::remove_file(&up.tmp_path).await;
                return Err(e);
            }
        };

        let (actual_sha, bytes_written) = up.computed.lock().unwrap().clone().unwrap_or_default();
        if actual_sha != params.sha256 {
            let _ = tokio::fs::remove_file(&up.tmp_path).await;
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!(
                    "upload sha256 mismatch: expected {}, got {actual_sha}",
                    params.sha256
                ),
            ));
        }

        let tmp = up.tmp_path.clone();
        let dest = up.dest_path.clone();
        tokio::task::spawn_blocking(move || move_file_with_retry(&tmp, &dest))
            .await
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?
            .map_err(map_io)?;

        Ok(FilesystemUploadFinishResult {
            path: up.dest_path.to_string_lossy().to_string(),
            bytes_written,
            sha256: actual_sha,
        })
    }

    pub async fn upload_abort(
        &self,
        session: &SessionHandle,
        params: FilesystemUploadAbortParams,
    ) -> Result<FilesystemAbortResult, RpcError> {
        let Some(up) = self.uploads.lock().unwrap().remove(&params.upload_id) else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("upload_id `{}` not found", params.upload_id),
            ));
        };
        session.send_close(up.channel, None);
        session.unregister_channel(up.channel);
        let _ = tokio::fs::remove_file(&up.tmp_path).await;
        Ok(FilesystemAbortResult { aborted: true })
    }

    pub async fn download_begin(
        &self,
        session: &SessionHandle,
        params: FilesystemDownloadBeginParams,
    ) -> Result<FilesystemDownloadBeginResult, RpcError> {
        let resolved = self
            .sandbox
            .read()
            .unwrap()
            .validate_path(&params.path, false)?;
        let meta = tokio::fs::metadata(&resolved).await.map_err(map_io)?;
        if !meta.is_file() {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "download path is not a regular file",
            ));
        }
        let size_bytes = meta.len();

        let ch = session.alloc_channel();
        let mut rx = session.register_channel(ch, 16);
        let (abort_tx, mut abort_rx) = oneshot::channel::<()>();
        self.downloads
            .lock()
            .unwrap()
            .insert((session.conn_id(), ch), abort_tx);

        let sess = session.clone();
        let downloads_map = Arc::clone(&self.downloads);

        tokio::spawn(async move {
            let mut file = match tokio::fs::File::open(&resolved).await {
                Ok(f) => f,
                Err(e) => {
                    sess.send_close(
                        ch,
                        Some(&ClosePayload {
                            code: Some(ErrorKind::Internal.rpc_code()),
                            reason: Some(e.to_string()),
                            ..Default::default()
                        }),
                    );
                    downloads_map.lock().unwrap().remove(&(sess.conn_id(), ch));
                    sess.unregister_channel(ch);
                    return;
                }
            };

            let mut buf = vec![0u8; DEFAULT_STREAM_CHUNK_LEN];
            let mut hasher = Sha256::new();
            let mut aborted = false;

            loop {
                if abort_rx.try_recv().is_ok() || sess.is_closed() {
                    aborted = true;
                    break;
                }
                while let Ok(f) = rx.try_recv() {
                    if f.kind == FrameKind::Close {
                        aborted = true;
                        break;
                    }
                }
                if aborted {
                    break;
                }
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        hasher.update(&buf[..n]);
                        if !sess
                            .send_frame_paced(Frame::data(
                                ch,
                                bytes::Bytes::copy_from_slice(&buf[..n]),
                            ))
                            .await
                        {
                            aborted = true;
                            break;
                        }
                    }
                    Err(_) => {
                        aborted = true;
                        break;
                    }
                }
            }

            if !aborted {
                let sha = hex::encode(hasher.finalize());
                sess.send_close(
                    ch,
                    Some(&ClosePayload {
                        code: Some(0),
                        reason: Some("eof".into()),
                        sha256: Some(sha),
                        ..Default::default()
                    }),
                );
            }
            downloads_map.lock().unwrap().remove(&(sess.conn_id(), ch));
            sess.unregister_channel(ch);
        });

        Ok(FilesystemDownloadBeginResult {
            channel: ch,
            size_bytes,
        })
    }

    pub fn download_abort(
        &self,
        session: &SessionHandle,
        params: FilesystemDownloadAbortParams,
    ) -> Result<FilesystemAbortResult, RpcError> {
        let Some(cancel) = self
            .downloads
            .lock()
            .unwrap()
            .remove(&(session.conn_id(), params.channel))
        else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("active download channel {} not found", params.channel),
            ));
        };
        let _ = cancel.send(());
        Ok(FilesystemAbortResult { aborted: true })
    }
}

fn sha256_bytes(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

fn map_io(e: std::io::Error) -> RpcError {
    match e.kind() {
        std::io::ErrorKind::NotFound => RpcError::from_kind(ErrorKind::NotFound, e.to_string()),
        std::io::ErrorKind::PermissionDenied => {
            RpcError::from_kind(ErrorKind::Forbidden, e.to_string())
        }
        _ => RpcError::from_kind(ErrorKind::Internal, e.to_string()),
    }
}

fn atomic_write_with_retry(dest: &Path, bytes: &[u8], create_parents: bool) -> std::io::Result<()> {
    if let Some(parent) = dest.parent() {
        if create_parents {
            std::fs::create_dir_all(parent)?;
        }
    }
    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(".sheepcote-write-{}.tmp", ulid::Ulid::new()));
    std::fs::write(&tmp, bytes)?;
    move_file_with_retry(&tmp, dest)
}

fn move_file_with_retry(tmp: &Path, dest: &Path) -> std::io::Result<()> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut delay = Duration::from_millis(10);
    for attempt in 0..8 {
        match std::fs::rename(tmp, dest) {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 7 => {
                // Handle cross-device move or Windows sharing violation
                if e.raw_os_error() == Some(18) {
                    // EXDEV: stage into dest's directory first, then rename atomically so we never
                    // follow a symlink at `dest` or leave a partial file on crash.
                    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
                    let staged = parent.join(format!(".sheepcote-exdev-{}.tmp", ulid::Ulid::new()));
                    let copy_res =
                        std::fs::copy(tmp, &staged).and_then(|_| std::fs::rename(&staged, dest));
                    if let Err(ce) = copy_res {
                        let _ = std::fs::remove_file(&staged);
                        let _ = std::fs::remove_file(tmp);
                        return Err(ce);
                    }
                    let _ = std::fs::remove_file(tmp);
                    return Ok(());
                }
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    || matches!(e.raw_os_error(), Some(32) | Some(33))
                {
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_millis(250));
                    continue;
                }
                let _ = std::fs::remove_file(tmp);
                return Err(e);
            }
            Err(e) => {
                let _ = std::fs::remove_file(tmp);
                return Err(e);
            }
        }
    }
    Ok(())
}

fn dir_size_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            total = total.saturating_add(dir_size_bytes(&p));
        } else if let Ok(m) = entry.metadata() {
            total = total.saturating_add(m.len());
        }
    }
    total
}
