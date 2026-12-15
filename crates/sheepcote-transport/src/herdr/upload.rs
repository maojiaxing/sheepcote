//! Phase 2 `terminal.put_*` upload bridge mapping `herdr-core` Ch 0 chunked RPC uploads
//! onto `sheepcote` `filesystem.upload_*` (`FilesystemUploadTarget::TerminalStaging`).
//!
//! Connection-scoped only: tracks active uploads (`channel`, incremental `Sha256`,
//! credit-paced pending `Ch >= 1` chunks, and deferred `filesystem.upload_finish` frame).

use bytes::Bytes;
use sha2::{Digest, Sha256};
use sheepcote_proto::frame::{Frame, INITIAL_CHANNEL_CREDIT};
use std::collections::{HashMap, VecDeque};

/// Per-upload state held strictly for the duration of an active `terminal.put_*` session.
pub struct ActiveHerdrUpload {
    /// Upload ID issued by `CloudRuntime` (`filesystem.upload_begin`), used for `upload_finish`/`upload_abort`.
    pub cloud_upload_id: String,
    pub channel: u32,
    pub machine: Option<String>,
    pub hasher: Sha256,
    pub available_credit: u32,
    pub pending_chunks: VecDeque<Bytes>,
    pub total_bytes: u64,
    /// When `terminal.put_finish` arrives while chunks still await `Credit`, we store the
    /// ready-to-send Ch 0 `filesystem.upload_finish` frame here and emit `FrameKind::Close`
    /// followed by this frame the moment `pending_chunks` drains.
    pub deferred_finish: Option<Frame>,
}

impl ActiveHerdrUpload {
    pub fn new(cloud_upload_id: String, channel: u32, machine: Option<String>) -> Self {
        Self {
            cloud_upload_id,
            channel,
            machine,
            hasher: Sha256::new(),
            available_credit: INITIAL_CHANNEL_CREDIT,
            pending_chunks: VecDeque::new(),
            total_bytes: 0,
            deferred_finish: None,
        }
    }

    /// Appends decoded bytes to the SHA-256 hasher and queues `<= max_chunk_len` slices.
    pub fn push_chunk(&mut self, bytes: &[u8], max_chunk_len: usize) {
        self.hasher.update(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes.len() as u64);
        let chunk_sz = max_chunk_len.max(1);
        for slice in bytes.chunks(chunk_sz) {
            self.pending_chunks.push_back(Bytes::copy_from_slice(slice));
        }
    }

    /// Drains as many `FrameKind::Data` frames as `available_credit` currently permits.
    /// If all chunks drain and `deferred_finish` is set, also appends `FrameKind::Close`
    /// followed by the deferred Ch 0 `filesystem.upload_finish` frame.
    pub fn drain_ready_frames(&mut self) -> Vec<Frame> {
        let mut out = Vec::new();
        while let Some(front) = self.pending_chunks.front() {
            let need = front.len() as u32;
            if need > self.available_credit {
                break;
            }
            let chunk = self.pending_chunks.pop_front().unwrap();
            self.available_credit -= need;
            out.push(Frame::data(self.channel, chunk));
        }
        if self.pending_chunks.is_empty() {
            if let Some(finish_frame) = self.deferred_finish.take() {
                if let Ok(close) = Frame::close(self.channel, None) {
                    out.push(close);
                }
                out.push(finish_frame);
            }
        }
        out
    }

    /// Computes lowercase hex SHA-256 of all bytes pushed so far.
    pub fn current_sha256_hex(&self) -> String {
        hex::encode(self.hasher.clone().finalize())
    }
}

/// Connection-scoped registry of in-flight `terminal.put_*` uploads.
#[derive(Default)]
pub struct HerdrUploadRegistry {
    by_upload_id: HashMap<String, ActiveHerdrUpload>,
    by_channel: HashMap<u32, String>,
}

impl HerdrUploadRegistry {
    pub fn register(&mut self, upload_id: String, channel: u32, machine: Option<String>) {
        self.register_aliased(upload_id.clone(), upload_id, channel, machine);
    }

    pub fn register_aliased(
        &mut self,
        client_id: String,
        cloud_upload_id: String,
        channel: u32,
        machine: Option<String>,
    ) {
        self.by_channel.insert(channel, client_id.clone());
        self.by_upload_id.insert(
            client_id,
            ActiveHerdrUpload::new(cloud_upload_id, channel, machine),
        );
    }

    pub fn is_upload_channel(&self, channel: u32) -> bool {
        self.by_channel.contains_key(&channel)
    }

    pub fn get_mut(&mut self, upload_id: &str) -> Option<&mut ActiveHerdrUpload> {
        self.by_upload_id.get_mut(upload_id)
    }

    /// Replenishes `Credit` on `channel` and returns any newly unblocked frames
    /// (including `Close` + deferred `upload_finish` once drained).
    pub fn on_credit(&mut self, channel: u32, delta: u32) -> Vec<Frame> {
        let Some(upload_id) = self.by_channel.get(&channel).cloned() else {
            return Vec::new();
        };
        let Some(up) = self.by_upload_id.get_mut(&upload_id) else {
            return Vec::new();
        };
        up.available_credit = up.available_credit.saturating_add(delta);
        up.drain_ready_frames()
    }

    /// Removes an upload on finish or abort.
    pub fn remove(&mut self, upload_id: &str) -> Option<ActiveHerdrUpload> {
        let up = self.by_upload_id.remove(upload_id)?;
        self.by_channel.remove(&up.channel);
        Some(up)
    }

    /// Returns all active upload channels (used to clean up if connection drops).
    pub fn clear(&mut self) {
        self.by_upload_id.clear();
        self.by_channel.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_proto::frame::{FrameKind, MAX_STREAM_FRAME_LEN};

    #[test]
    fn paces_large_upload_with_credit_and_emits_close_before_finish() {
        let mut reg = HerdrUploadRegistry::default();
        reg.register("fup_1".into(), 2, Some("local".into()));

        // Push 320 KiB (> 256 KiB initial credit)
        let payload = vec![0x42u8; 320 * 1024];
        let expected_sha = {
            let mut h = Sha256::new();
            h.update(&payload);
            hex::encode(h.finalize())
        };

        let first_batch = {
            let up = reg.get_mut("fup_1").unwrap();
            up.push_chunk(&payload, MAX_STREAM_FRAME_LEN);
            assert_eq!(up.current_sha256_hex(), expected_sha);
            up.drain_ready_frames()
        };
        // Initial credit = 256 KiB => 4 chunks of 64 KiB sent immediately; 1 chunk (64 KiB) pending
        assert_eq!(first_batch.len(), 4);
        assert_eq!(reg.get_mut("fup_1").unwrap().pending_chunks.len(), 1);
        assert_eq!(reg.get_mut("fup_1").unwrap().available_credit, 0);

        // Queue deferred finish while 1 chunk is still awaiting credit
        let finish_rpc = Frame::data(
            0,
            br#"{"jsonrpc":"2.0","id":9,"method":"filesystem.upload_finish"}"#.as_slice(),
        );
        {
            let up = reg.get_mut("fup_1").unwrap();
            up.deferred_finish = Some(finish_rpc.clone());
            // Not drained yet -> nothing emitted
            assert!(up.drain_ready_frames().is_empty());
        }

        // Cloud grants 64 KiB credit -> remaining Data chunk, then Close, then Ch 0 upload_finish!
        let drained = reg.on_credit(2, 64 * 1024);
        assert_eq!(drained.len(), 3);
        assert_eq!(drained[0].kind, FrameKind::Data);
        assert_eq!(drained[0].channel, 2);
        assert_eq!(drained[1].kind, FrameKind::Close);
        assert_eq!(drained[1].channel, 2);
        assert_eq!(drained[2], finish_rpc);
    }
}
