//! `store` namespace service (domain-agnostic versioned KV + off-actor streaming blobs +
//! `msg_id` message-level implicit read authorization fallback via `inline_blobs`/`blobs/`).

use crate::security::CloudPolicyEngine;
use crate::services::events::EventBus;
use crate::services::paginate_sorted;
use crate::session::{await_stream_barrier, SessionHandle, STREAM_BARRIER_TIMEOUT};
use base64::Engine;
use sheepcote_core::ports::PrincipalRecord;
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind};
use sheepcote_proto::methods::{
    EventPayload, StoreAbortResult, StoreDeleteParams, StoreDeleteResult, StoreGetParams,
    StoreGetResult, StoreListParams, StoreListResult, StoreObjectMeta, StorePutParams, StoreRef,
    StoreStreamGetAbortParams, StoreStreamGetBeginParams, StoreStreamGetBeginResult,
    StoreStreamPutAbortParams, StoreStreamPutBeginParams, StoreStreamPutBeginResult,
    StoreStreamPutFinishParams, MAX_INLINE_STORE_GET_BYTES,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use sheepcote_storage::{
    BlobManager, CommandResult, IdempotencyCommit, StorageCommand, StorageHandle, UploadSession,
    UploadTargetStore,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot;

struct ActiveStreamUpload {
    conn_id: u64,
    tmp_path: PathBuf,
    barrier_rx: oneshot::Receiver<Result<Option<ClosePayload>, RpcError>>,
    channel: u32,
}

type ActiveStoreDownloads = HashMap<(u64, u32), oneshot::Sender<()>>;

/// Cloud-authoritative domain-agnostic `store` service.
#[derive(Clone)]
pub struct StoreService {
    storage: StorageHandle,
    blobs: BlobManager,
    events: EventBus,
    policy: CloudPolicyEngine,
    tombstone_ttl_ms: Arc<AtomicU64>,
    max_blob_size_bytes: Arc<AtomicU64>,
    total_blobs_quota_bytes: Arc<AtomicU64>,
    active_uploads: Arc<Mutex<HashMap<String, ActiveStreamUpload>>>,
    active_downloads: Arc<Mutex<ActiveStoreDownloads>>,
}

impl StoreService {
    pub fn new(
        storage: StorageHandle,
        blobs: BlobManager,
        events: EventBus,
        tombstone_retention_days: u64,
        max_blob_size_bytes: u64,
        total_blobs_quota_bytes: u64,
    ) -> Self {
        Self {
            storage,
            blobs,
            events,
            policy: CloudPolicyEngine::new(),
            tombstone_ttl_ms: Arc::new(AtomicU64::new(
                tombstone_retention_days.saturating_mul(86_400_000),
            )),
            max_blob_size_bytes: Arc::new(AtomicU64::new(max_blob_size_bytes)),
            total_blobs_quota_bytes: Arc::new(AtomicU64::new(total_blobs_quota_bytes)),
            active_uploads: Arc::new(Mutex::new(HashMap::new())),
            active_downloads: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn update_quotas(&self, max_blob: u64, total_quota: u64, tombstone_days: u64) {
        self.max_blob_size_bytes.store(max_blob, Ordering::Relaxed);
        self.total_blobs_quota_bytes
            .store(total_quota, Ordering::Relaxed);
        self.tombstone_ttl_ms
            .store(tombstone_days.saturating_mul(86_400_000), Ordering::Relaxed);
    }

    /// Cleans up in-memory upload/download state and staging files owned by a disconnected session.
    pub fn cleanup_session(&self, conn_id: u64) {
        let orphan_tmps: Vec<PathBuf> = {
            let mut map = self.active_uploads.lock().unwrap();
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

        let mut dls = self.active_downloads.lock().unwrap();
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

    pub fn list(
        &self,
        principal: &PrincipalRecord,
        params: StoreListParams,
    ) -> Result<StoreListResult, RpcError> {
        if !self.policy.can_read_namespace(principal, &params.namespace) {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "principal lacks read access to namespace `{}`",
                    params.namespace
                ),
            ));
        }
        let now = self.storage.now_ms();
        let all: Vec<StoreObjectMeta> = self
            .storage
            .list_store_meta(&params.namespace, params.prefix.as_deref(), now)?
            .into_iter()
            .map(|m| m.to_public())
            .collect();
        let (items, next_cursor) =
            paginate_sorted(all, params.cursor.as_deref(), params.limit, |m| {
                m.key.as_str()
            });
        Ok(StoreListResult { items, next_cursor })
    }

    /// Resolves `(StoreObjectMeta)` with support for `msg_id` message-level implicit read auth
    /// AND fallback to pinned `StoreRef` even if `store_meta` was overwritten/expired/deleted.
    fn resolve_readable_meta(
        &self,
        principal: &PrincipalRecord,
        namespace: &str,
        key: &str,
        msg_id: Option<&str>,
    ) -> Result<StoreObjectMeta, RpcError> {
        let now = self.storage.now_ms();
        let has_ns_read = self.policy.can_read_namespace(principal, namespace);

        // If `msg_id` is supplied, verify implicit message attachment access first!
        if let Some(mid) = msg_id {
            let msg = self.storage.get_inbox_message(mid)?.ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("inbox message `{mid}` not found"),
                )
            })?;
            let target_agent = self.storage.get_agent(&msg.to_agent_id);
            if !self
                .policy
                .can_read_message_attachment(principal, &msg, target_agent.as_ref())
            {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "caller not authorized for message attachment",
                ));
            }
            let matched_ref: Option<&StoreRef> = msg
                .attachments
                .iter()
                .chain(msg.reply_attachments.iter().flatten())
                .find(|r| r.namespace == namespace && r.key == key);
            if let Some(r) = matched_ref {
                // Always read the exact pinned sha256/version from the message's StoreRef!
                // This guarantees overwritten/expired/deleted store_meta NEVER breaks inbox attachments.
                return Ok(StoreObjectMeta {
                    namespace: r.namespace.clone(),
                    key: r.key.clone(),
                    version: r.version,
                    size_bytes: r.size_bytes,
                    sha256: r.sha256.clone(),
                    updated_at_ms: msg.updated_at_ms,
                    ttl_expires_at_ms: None,
                    content_encoding: None,
                });
            }
            if !has_ns_read {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "requested object is not an attachment of the specified msg_id",
                ));
            }
        } else if !has_ns_read {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!("principal lacks read access to namespace `{namespace}`"),
            ));
        }

        let stored = self
            .storage
            .get_store_meta(namespace, key)?
            .filter(|m| m.is_live(now))
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("store object `{namespace}/{key}` not found"),
                )
            })?;
        Ok(stored.to_public())
    }

    pub async fn get(
        &self,
        principal: &PrincipalRecord,
        params: StoreGetParams,
    ) -> Result<StoreGetResult, RpcError> {
        let meta = self.resolve_readable_meta(
            principal,
            &params.namespace,
            &params.key,
            params.msg_id.as_deref(),
        )?;
        if meta.size_bytes as usize > MAX_INLINE_STORE_GET_BYTES {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!(
                    "object size {} exceeds 1 MiB inline limit; use store.stream_get_begin",
                    meta.size_bytes
                ),
            ));
        }

        let bytes = self
            .blobs
            .read_blob_bytes(&meta.sha256, meta.size_bytes)
            .await?;
        let content_b64 = Some(base64::engine::general_purpose::STANDARD.encode(&bytes));
        let content_utf8 = String::from_utf8(bytes).ok();
        Ok(StoreGetResult {
            meta,
            content_b64,
            content_utf8,
        })
    }

    pub async fn put(
        &self,
        principal: &PrincipalRecord,
        params: StorePutParams,
        idempotency: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> Result<StoreObjectMeta, RpcError> {
        if !self
            .policy
            .can_write_namespace(principal, &params.namespace)
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "principal lacks write access to namespace `{}`",
                    params.namespace
                ),
            ));
        }
        let bytes = match (params.content_b64, params.content_utf8) {
            (Some(b64), None) => base64::engine::general_purpose::STANDARD
                .decode(b64.as_bytes())
                .map_err(|e| {
                    RpcError::from_kind(ErrorKind::InvalidParams, format!("invalid base64: {e}"))
                })?,
            (None, Some(s)) => s.into_bytes(),
            _ => {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "exactly one of content_b64 or content_utf8 must be provided",
                ));
            }
        };

        let max_blob = self.max_blob_size_bytes.load(Ordering::Relaxed);
        if bytes.len() as u64 > max_blob {
            return Err(RpcError::from_kind(
                ErrorKind::QuotaExceeded,
                format!("payload exceeds max_blob_size ({max_blob} bytes)"),
            ));
        }

        let now = self.storage.now_ms();
        // Check idempotency replay before writing disk blob
        if let Some(ref idem) = idempotency {
            if let Some(rec) =
                self.storage
                    .get_idempotency(&idem.principal_id, &idem.method, &idem.key, now)?
            {
                if rec.params_hash != idem.params_hash {
                    return Err(RpcError::from_kind(
                        ErrorKind::Conflict,
                        "idempotency_key reused with different parameters",
                    ));
                }
                return serde_json::from_value(rec.response_json).map_err(|e| {
                    RpcError::from_kind(ErrorKind::Internal, format!("replay decode: {e}"))
                });
            }
        }

        let stored = self
            .blobs
            .put_bytes(
                params.namespace.clone(),
                params.key.clone(),
                bytes,
                params.expected_version,
                params.ttl_seconds,
                params.content_encoding,
                now,
            )
            .await?;
        let public = stored.to_public();

        if let Some(idem) = idempotency {
            let _ = self
                .storage
                .execute_with_idempotency(
                    StorageCommand::RecordIdempotencyOnly,
                    Some(idem),
                    serde_json::to_value(&public).ok(),
                )
                .await?;
        }

        self.events.publish(
            EventPayload::StoreUpdated {
                namespace: public.namespace.clone(),
                key: public.key.clone(),
                version: public.version,
                sha256: public.sha256.clone(),
            },
            trace_id,
        );
        Ok(public)
    }

    pub async fn delete(
        &self,
        principal: &PrincipalRecord,
        params: StoreDeleteParams,
        idempotency: Option<IdempotencyCommit>,
        trace_id: Option<String>,
    ) -> Result<StoreDeleteResult, RpcError> {
        if !self
            .policy
            .can_write_namespace(principal, &params.namespace)
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "principal lacks write access to namespace `{}`",
                    params.namespace
                ),
            ));
        }
        let now = self.storage.now_ms();
        let tomb_ttl = self.tombstone_ttl_ms.load(Ordering::Relaxed);
        let idem_val = serde_json::to_value(StoreDeleteResult { deleted: true }).ok();

        let res = self
            .storage
            .execute_with_idempotency(
                StorageCommand::StoreDelete {
                    namespace: params.namespace.clone(),
                    key: params.key.clone(),
                    expected_version: params.expected_version,
                    tombstone_ttl_ms: tomb_ttl,
                    now_ms: now,
                },
                idempotency,
                idem_val,
            )
            .await?;

        match res {
            CommandResult::IdempotentReplay(val) => serde_json::from_value(val).map_err(|e| {
                RpcError::from_kind(ErrorKind::Internal, format!("replay decode: {e}"))
            }),
            CommandResult::StoreMeta(m) => {
                self.events.publish(
                    EventPayload::StoreDeleted {
                        namespace: m.namespace,
                        key: m.key,
                        version: m.version,
                    },
                    trace_id,
                );
                Ok(StoreDeleteResult { deleted: true })
            }
            _ => Err(RpcError::from_kind(
                ErrorKind::Internal,
                "unexpected storage result",
            )),
        }
    }

    pub async fn stream_put_begin(
        &self,
        session: &SessionHandle,
        params: StoreStreamPutBeginParams,
    ) -> Result<StoreStreamPutBeginResult, RpcError> {
        if !self
            .policy
            .can_write_namespace(session.principal(), &params.namespace)
        {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "principal lacks write access to namespace `{}`",
                    params.namespace
                ),
            ));
        }

        let max_blob = self.max_blob_size_bytes.load(Ordering::Relaxed);
        let total_quota = self.total_blobs_quota_bytes.load(Ordering::Relaxed);
        if let Some(exp) = params.expected_size_bytes {
            if exp > max_blob {
                return Err(RpcError::from_kind(
                    ErrorKind::QuotaExceeded,
                    format!("expected_size_bytes {exp} exceeds max_blob_size {max_blob}"),
                ));
            }
        }
        let current_disk = self.blobs.total_disk_blobs_bytes().await;
        if current_disk >= total_quota {
            return Err(RpcError::from_kind(
                ErrorKind::QuotaExceeded,
                "Cloud total disk blob quota exceeded",
            ));
        }

        let upload_id = format!("sup_{}", ulid::Ulid::new());
        let tmp_path = self.blobs.staging_path(&upload_id);
        let now = self.storage.now_ms();
        let sess_rec = UploadSession {
            upload_id: upload_id.clone(),
            tmp_path: tmp_path.to_string_lossy().to_string(),
            finalized_sha256: None,
            target: UploadTargetStore {
                namespace: params.namespace,
                key: params.key,
                expected_version: params.expected_version,
                ttl_seconds: params.ttl_seconds,
                content_encoding: params.content_encoding,
            },
            expires_at_ms: now.saturating_add(15 * 60 * 1000),
        };
        self.storage
            .execute(StorageCommand::CreateUploadSession { session: sess_rec })
            .await?;

        let ch = session.alloc_channel();
        let mut rx = session.register_channel(ch, 64);
        let (barrier_tx, barrier_rx) = oneshot::channel();
        let sess_c = session.clone();
        let tmp_c = tmp_path.clone();
        let uploads_bg = Arc::clone(&self.active_uploads);
        let upload_id_bg = upload_id.clone();

        tokio::spawn(async move {
            let mut file = match tokio::fs::File::create(&tmp_c).await {
                Ok(f) => f,
                Err(e) => {
                    let _ = barrier_tx.send(Err(RpcError::from_kind(
                        ErrorKind::Internal,
                        format!("create staging file failed: {e}"),
                    )));
                    sess_c.unregister_channel(ch);
                    return;
                }
            };
            let mut written = 0u64;
            let mut result = Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                "upload channel closed before Close frame",
            ));

            while let Some(frame) = rx.recv().await {
                match frame.kind {
                    FrameKind::Data => {
                        written = written.saturating_add(frame.payload.len() as u64);
                        if written > max_blob {
                            result = Err(RpcError::from_kind(
                                ErrorKind::QuotaExceeded,
                                "streaming upload exceeded max_blob_size",
                            ));
                            break;
                        }
                        if let Err(e) = file.write_all(&frame.payload).await {
                            result = Err(RpcError::from_kind(
                                ErrorKind::Internal,
                                format!("staging write failed: {e}"),
                            ));
                            break;
                        }
                        sess_c.send_credit(ch, frame.payload.len() as u32);
                    }
                    FrameKind::Close => {
                        let _ = file.flush().await;
                        let payload = frame.parse_close().ok().flatten();
                        result = Ok(payload);
                        break;
                    }
                    _ => {}
                }
            }
            drop(file);
            let session_gone = sess_c.is_closed();
            let _ = barrier_tx.send(result);
            sess_c.unregister_channel(ch);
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

        self.active_uploads.lock().unwrap().insert(
            upload_id.clone(),
            ActiveStreamUpload {
                conn_id: session.conn_id(),
                tmp_path,
                barrier_rx,
                channel: ch,
            },
        );

        Ok(StoreStreamPutBeginResult {
            upload_id,
            channel: ch,
        })
    }

    pub async fn stream_put_finish(
        &self,
        params: StoreStreamPutFinishParams,
        trace_id: Option<String>,
    ) -> Result<StoreObjectMeta, RpcError> {
        let up = self
            .active_uploads
            .lock()
            .unwrap()
            .remove(&params.upload_id)
            .ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("upload_id `{}` not found", params.upload_id),
                )
            })?;

        // Stream completion barrier (30s timeout -> Unavailable)
        let _close_payload = await_stream_barrier(up.barrier_rx, STREAM_BARRIER_TIMEOUT).await?;

        let now = self.storage.now_ms();
        let stored = self
            .blobs
            .commit_staged_upload(&params.upload_id, &params.sha256, now)
            .await?;
        let public = stored.to_public();
        self.events.publish(
            EventPayload::StoreUpdated {
                namespace: public.namespace.clone(),
                key: public.key.clone(),
                version: public.version,
                sha256: public.sha256.clone(),
            },
            trace_id,
        );
        Ok(public)
    }

    pub async fn stream_put_abort(
        &self,
        session: &SessionHandle,
        params: StoreStreamPutAbortParams,
    ) -> Result<StoreAbortResult, RpcError> {
        let up = self
            .active_uploads
            .lock()
            .unwrap()
            .remove(&params.upload_id);
        let sess_rec = self.storage.get_active_upload(&params.upload_id)?;
        let _ = self
            .storage
            .execute(StorageCommand::DeleteUploadSession {
                upload_id: params.upload_id,
            })
            .await?;
        if let Some(s) = sess_rec {
            let _ = tokio::fs::remove_file(&s.tmp_path).await;
        }
        if let Some(u) = up {
            session.send_close(u.channel, None);
            session.unregister_channel(u.channel);
        }
        Ok(StoreAbortResult { aborted: true })
    }

    pub async fn stream_get_begin(
        &self,
        session: &SessionHandle,
        params: StoreStreamGetBeginParams,
    ) -> Result<StoreStreamGetBeginResult, RpcError> {
        let meta = self.resolve_readable_meta(
            session.principal(),
            &params.namespace,
            &params.key,
            params.msg_id.as_deref(),
        )?;

        let ch = session.alloc_channel();
        let mut rx = session.register_channel(ch, 16);
        let (abort_tx, mut abort_rx) = oneshot::channel::<()>();
        self.active_downloads
            .lock()
            .unwrap()
            .insert((session.conn_id(), ch), abort_tx);

        let sess = session.clone();
        let blobs = self.blobs.clone();
        let downloads_map = Arc::clone(&self.active_downloads);
        let sha = meta.sha256.clone();
        let size = meta.size_bytes;

        tokio::spawn(async move {
            let bytes = match blobs.read_blob_bytes(&sha, size).await {
                Ok(b) => b,
                Err(e) => {
                    sess.send_close(
                        ch,
                        Some(&ClosePayload {
                            code: Some(e.code),
                            reason: Some(e.message),
                            ..Default::default()
                        }),
                    );
                    downloads_map.lock().unwrap().remove(&(sess.conn_id(), ch));
                    sess.unregister_channel(ch);
                    return;
                }
            };

            let mut aborted = false;
            for chunk in bytes.chunks(sheepcote_proto::frame::DEFAULT_STREAM_CHUNK_LEN) {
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
                if !sess
                    .send_frame_paced(Frame::data(ch, bytes::Bytes::copy_from_slice(chunk)))
                    .await
                {
                    aborted = true;
                    break;
                }
            }

            if !aborted {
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

        Ok(StoreStreamGetBeginResult { channel: ch, meta })
    }

    pub fn stream_get_abort(
        &self,
        session: &SessionHandle,
        params: StoreStreamGetAbortParams,
    ) -> Result<StoreAbortResult, RpcError> {
        let tx = self
            .active_downloads
            .lock()
            .unwrap()
            .remove(&(session.conn_id(), params.channel));
        if let Some(cancel) = tx {
            let _ = cancel.send(());
            Ok(StoreAbortResult { aborted: true })
        } else {
            Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("active download channel {} not found", params.channel),
            ))
        }
    }
}
