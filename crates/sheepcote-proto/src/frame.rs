//! `herdr-core`-compatible 9-byte binary frame wire codec.
//!
//! Wire header layout (9 bytes):
//! ```text
//! | channel: u32 LE (4B) | kind: u8 (1B) | len: u32 LE (4B) | payload (len bytes) |
//! ```

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

/// Fixed 9-byte binary frame header length.
pub const FRAME_HEADER_LEN: usize = 9;
/// Maximum payload size on Channel 0 (JSON-RPC control plane): 2 MiB.
pub const MAX_CH0_FRAME_LEN: usize = 2 * 1024 * 1024;
/// Maximum single frame payload size on data channels (`channel >= 1`): 64 KiB.
pub const MAX_STREAM_FRAME_LEN: usize = 64 * 1024;
/// Default streaming chunk size on `channel >= 1`: 16 KiB.
pub const DEFAULT_STREAM_CHUNK_LEN: usize = 16 * 1024;
/// Default initial credit window granted on newly opened channels: 256 KiB.
pub const INITIAL_CHANNEL_CREDIT: u32 = 256 * 1024;
/// Maximum incremental pre-allocation cap per decode call (anti-DoS): 64 KiB.
pub const DECODE_RESERVE_CAP: usize = 64 * 1024;

/// Binary frame kinds (`0..=6` `herdr-core`-compatible, `7` negotiated via `ExecStderrFrame`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FrameKind {
    Data = 0,
    Credit = 1,
    Close = 2,
    Resize = 3,
    Focus = 4,
    Facts = 5,
    AutomaticInput = 6,
    Stderr = 7,
}

impl FrameKind {
    pub fn from_u8(v: u8) -> Result<Self, FrameError> {
        match v {
            0 => Ok(FrameKind::Data),
            1 => Ok(FrameKind::Credit),
            2 => Ok(FrameKind::Close),
            3 => Ok(FrameKind::Resize),
            4 => Ok(FrameKind::Focus),
            5 => Ok(FrameKind::Facts),
            6 => Ok(FrameKind::AutomaticInput),
            7 => Ok(FrameKind::Stderr),
            other => Err(FrameError::UnknownKind(other)),
        }
    }

    /// Returns true if this frame kind is a control frame (does not consume flow-control credit).
    pub fn is_control(&self) -> bool {
        !matches!(
            self,
            FrameKind::Data | FrameKind::Stderr | FrameKind::AutomaticInput
        )
    }
}

/// Optional JSON payload carried by `FrameKind::Close`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosePayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// Terminal display facts carried by `FrameKind::Facts`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactsPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "cell_width")]
    pub cell_width_px: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "cell_height"
    )]
    pub cell_height_px: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cell: Option<[u32; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_depth: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "fg")]
    pub fg_color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "bg")]
    pub bg_color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "cursor")]
    pub cursor_color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readonly: Option<bool>,
}

impl FactsPayload {
    /// Resolves cell pixel dimensions from either explicit `cell_width_px`/`cell_height_px`
    /// fields or upstream `herdr-core` `cell: [width, height]`.
    pub fn resolved_cell_px(&self) -> (Option<u32>, Option<u32>) {
        let cw = self.cell_width_px.or_else(|| self.cell.map(|c| c[0]));
        let ch = self.cell_height_px.or_else(|| self.cell.map(|c| c[1]));
        (cw, ch)
    }
}

/// Focus event carried by `FrameKind::Focus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FocusState {
    Lost,
    Gained,
}

/// A decoded 9-byte framed protocol unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub channel: u32,
    pub kind: FrameKind,
    pub payload: Bytes,
}

impl Frame {
    pub fn new(channel: u32, kind: FrameKind, payload: impl Into<Bytes>) -> Self {
        Self {
            channel,
            kind,
            payload: payload.into(),
        }
    }

    pub fn data(channel: u32, payload: impl Into<Bytes>) -> Self {
        Self::new(channel, FrameKind::Data, payload)
    }

    pub fn stderr(channel: u32, payload: impl Into<Bytes>) -> Self {
        Self::new(channel, FrameKind::Stderr, payload)
    }

    pub fn automatic_input(channel: u32, payload: impl Into<Bytes>) -> Self {
        Self::new(channel, FrameKind::AutomaticInput, payload)
    }

    pub fn credit(channel: u32, bytes: u32) -> Self {
        let mut buf = BytesMut::with_capacity(4);
        buf.put_u32_le(bytes);
        Self::new(channel, FrameKind::Credit, buf.freeze())
    }

    pub fn close(channel: u32, payload: Option<&ClosePayload>) -> Result<Self, FrameError> {
        let bytes = match payload {
            Some(p) => Bytes::from(
                serde_json::to_vec(p).map_err(|e| FrameError::InvalidPayload(e.to_string()))?,
            ),
            None => Bytes::new(),
        };
        Ok(Self::new(channel, FrameKind::Close, bytes))
    }

    pub fn resize(channel: u32, cols: u16, rows: u16) -> Self {
        let mut buf = BytesMut::with_capacity(4);
        buf.put_u16_le(cols);
        buf.put_u16_le(rows);
        Self::new(channel, FrameKind::Resize, buf.freeze())
    }

    pub fn focus(channel: u32, state: FocusState) -> Self {
        let b = match state {
            FocusState::Lost => 0u8,
            FocusState::Gained => 1u8,
        };
        Self::new(channel, FrameKind::Focus, Bytes::copy_from_slice(&[b]))
    }

    pub fn facts(channel: u32, facts: &FactsPayload) -> Result<Self, FrameError> {
        let bytes =
            serde_json::to_vec(facts).map_err(|e| FrameError::InvalidPayload(e.to_string()))?;
        Ok(Self::new(channel, FrameKind::Facts, bytes))
    }

    pub fn parse_credit(&self) -> Result<u32, FrameError> {
        if self.kind != FrameKind::Credit || self.payload.len() != 4 {
            return Err(FrameError::InvalidPayload(
                "Credit frame requires exactly 4 bytes".to_string(),
            ));
        }
        Ok(u32::from_le_bytes([
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ]))
    }

    pub fn parse_close(&self) -> Result<Option<ClosePayload>, FrameError> {
        if self.kind != FrameKind::Close {
            return Err(FrameError::InvalidPayload("not a Close frame".to_string()));
        }
        if self.payload.is_empty() {
            return Ok(None);
        }
        let parsed: ClosePayload = serde_json::from_slice(&self.payload)
            .map_err(|e| FrameError::InvalidPayload(format!("invalid Close JSON: {e}")))?;
        Ok(Some(parsed))
    }

    pub fn parse_resize(&self) -> Result<(u16, u16), FrameError> {
        if self.kind != FrameKind::Resize || self.payload.len() != 4 {
            return Err(FrameError::InvalidPayload(
                "Resize frame requires exactly 4 bytes".to_string(),
            ));
        }
        let cols = u16::from_le_bytes([self.payload[0], self.payload[1]]);
        let rows = u16::from_le_bytes([self.payload[2], self.payload[3]]);
        Ok((cols, rows))
    }

    pub fn parse_focus(&self) -> Result<FocusState, FrameError> {
        if self.kind != FrameKind::Focus || self.payload.len() != 1 {
            return Err(FrameError::InvalidPayload(
                "Focus frame requires exactly 1 byte".to_string(),
            ));
        }
        match self.payload[0] {
            0 => Ok(FocusState::Lost),
            1 => Ok(FocusState::Gained),
            other => Err(FrameError::InvalidPayload(format!(
                "invalid Focus byte: {other}"
            ))),
        }
    }

    pub fn parse_facts(&self) -> Result<FactsPayload, FrameError> {
        if self.kind != FrameKind::Facts {
            return Err(FrameError::InvalidPayload("not a Facts frame".to_string()));
        }
        serde_json::from_slice(&self.payload)
            .map_err(|e| FrameError::InvalidPayload(format!("invalid Facts JSON: {e}")))
    }
}

/// Frame wire codec errors.
#[derive(Debug, Error)]
pub enum FrameError {
    #[error("unknown frame kind: {0}")]
    UnknownKind(u8),
    #[error("frame payload length {len} exceeds maximum {max} for channel {channel}")]
    FrameTooLarge {
        channel: u32,
        len: usize,
        max: usize,
    },
    #[error("truncated frame at EOF ({remaining} bytes remaining)")]
    TruncatedFrame { remaining: usize },
    #[error("invalid frame payload: {0}")]
    InvalidPayload(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Stateless 9-byte binary `FrameCodec` with anti-DoS incremental reserve bounds
/// and EOF truncated-frame detection.
#[derive(Debug, Clone)]
pub struct FrameCodec {
    max_ch0_len: usize,
    max_stream_len: usize,
    reserve_cap: usize,
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameCodec {
    pub fn new() -> Self {
        Self {
            max_ch0_len: MAX_CH0_FRAME_LEN,
            max_stream_len: MAX_STREAM_FRAME_LEN,
            reserve_cap: DECODE_RESERVE_CAP,
        }
    }

    pub fn with_limits(max_ch0_len: usize, max_stream_len: usize, reserve_cap: usize) -> Self {
        Self {
            max_ch0_len,
            max_stream_len,
            reserve_cap,
        }
    }

    fn max_len_for_channel(&self, channel: u32) -> usize {
        if channel == 0 {
            self.max_ch0_len
        } else {
            self.max_stream_len
        }
    }
}

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = FrameError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < FRAME_HEADER_LEN {
            return Ok(None);
        }

        let channel = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);
        let kind = FrameKind::from_u8(src[4])?;
        let payload_len = u32::from_le_bytes([src[5], src[6], src[7], src[8]]) as usize;

        let max_len = self.max_len_for_channel(channel);
        if payload_len > max_len {
            return Err(FrameError::FrameTooLarge {
                channel,
                len: payload_len,
                max: max_len,
            });
        }

        let total_len = FRAME_HEADER_LEN + payload_len;
        if src.len() < total_len {
            // Anti-DoS bounded incremental reserve: never pre-allocate more than `reserve_cap`
            // ahead of what has already been received.
            let missing = total_len - src.len();
            let to_reserve = missing.min(self.reserve_cap);
            if src.capacity() - src.len() < to_reserve {
                src.reserve(to_reserve);
            }
            return Ok(None);
        }

        src.advance(FRAME_HEADER_LEN);
        let payload = src.split_to(payload_len).freeze();
        Ok(Some(Frame {
            channel,
            kind,
            payload,
        }))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.decode(buf)? {
            Some(frame) => Ok(Some(frame)),
            None => {
                if buf.is_empty() {
                    Ok(None)
                } else {
                    Err(FrameError::TruncatedFrame {
                        remaining: buf.len(),
                    })
                }
            }
        }
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = FrameError;

    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let max_len = self.max_len_for_channel(item.channel);
        if item.payload.len() > max_len {
            return Err(FrameError::FrameTooLarge {
                channel: item.channel,
                len: item.payload.len(),
                max: max_len,
            });
        }

        dst.reserve(FRAME_HEADER_LEN + item.payload.len());
        dst.put_u32_le(item.channel);
        dst.put_u8(item.kind as u8);
        dst.put_u32_le(item.payload.len() as u32);
        dst.extend_from_slice(&item.payload);
        Ok(())
    }
}
