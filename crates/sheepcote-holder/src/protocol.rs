//! `core <-> holder` multiplexed binary IPC wire protocol (`HolderProtocol`).
//!
//! Framing layout:
//! `| len: u32 LE (1 + payload_len) | tag: u8 | payload ... |`
//! Hard frame limit: 4 MiB. `protocol_version = 1`.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

/// Current `core <-> holder` wire protocol version.
pub const HOLDER_PROTOCOL_VERSION: u32 = 1;
/// Hard upper bound on a single `HolderProtocol` frame (`len` field): 4 MiB.
pub const HOLDER_MAX_FRAME_LEN: usize = 4 * 1024 * 1024;

// Frame tags
pub const TAG_HELLO: u8 = 0x01;
pub const TAG_HELLO_ACK: u8 = 0x02;
pub const TAG_SPAWN: u8 = 0x03;
pub const TAG_RESIZE: u8 = 0x04;
pub const TAG_SIGNAL: u8 = 0x05;
pub const TAG_KILL: u8 = 0x06;
pub const TAG_ATTACH_FROM_OFFSET: u8 = 0x07;
pub const TAG_LIST_ACTIVE: u8 = 0x08;
pub const TAG_TRIGGER_REDRAW: u8 = 0x09;
pub const TAG_WRITE: u8 = 0x10;
pub const TAG_RPC_REPLY: u8 = 0x1F;
pub const TAG_OUTPUT: u8 = 0x20;
pub const TAG_STREAM_GAP: u8 = 0x21;
pub const TAG_FOREGROUND_PROCESS: u8 = 0x22;
pub const TAG_EXITED: u8 = 0x23;

#[derive(Debug, Error)]
pub enum HolderProtocolError {
    #[error("frame length {0} exceeds 4 MiB limit")]
    FrameTooLarge(usize),
    #[error("empty holder IPC frame")]
    EmptyFrame,
    #[error("unknown holder IPC tag: 0x{0:02x}")]
    UnknownTag(u8),
    #[error("malformed binary payload: {0}")]
    MalformedPayload(String),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Structured error carried inside `HolderFrame::RpcReply` or version mismatch disconnect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderErrorPayload {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_version: Option<u32>,
}

/// Active terminal summary returned by `HolderFrame::ListActive`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderActiveTerminal {
    pub terminal_id: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground_pid: Option<u32>,
    pub cols: u16,
    pub rows: u16,
    pub current_offset: u64,
    pub exited: bool,
}

/// All frames exchanged over the single multiplexed `core <-> holder` connection.
#[derive(Debug, Clone, PartialEq)]
pub enum HolderFrame {
    // JSON handshake
    Hello {
        protocol_version: u32,
    },
    HelloAck {
        protocol_version: u32,
        holder_pid: u32,
    },

    // JSON control requests (paired with RpcReply via req_id)
    Spawn {
        req_id: u64,
        terminal_id: String,
        argv: Vec<String>,
        cwd: Option<String>,
        env: BTreeMap<String, String>,
        strip_env_prefixes: Vec<String>,
        cols: u16,
        rows: u16,
    },
    Resize {
        req_id: u64,
        terminal_id: String,
        cols: u16,
        rows: u16,
        pixel_width: Option<u16>,
        pixel_height: Option<u16>,
    },
    Signal {
        req_id: u64,
        terminal_id: String,
        signal: String,
    },
    Kill {
        req_id: u64,
        terminal_id: String,
    },
    AttachFromOffset {
        req_id: u64,
        terminal_id: String,
        from_offset: u64,
    },
    ListActive {
        req_id: u64,
    },
    TriggerRedraw {
        req_id: u64,
        terminal_id: String,
    },

    // Raw binary frames (zero Base64 overhead)
    Write {
        terminal_id: String,
        data: Bytes,
    },
    Output {
        terminal_id: String,
        stream_offset: u64,
        data: Bytes,
    },

    // JSON reply & asynchronous events
    RpcReply {
        req_id: u64,
        ok: bool,
        result: Option<serde_json::Value>,
        error: Option<HolderErrorPayload>,
    },
    StreamGap {
        terminal_id: String,
        skipped_bytes: u64,
        new_offset: u64,
    },
    ForegroundProcess {
        terminal_id: String,
        pid: u32,
        command: String,
    },
    Exited {
        terminal_id: String,
        exit_code: Option<i32>,
        signal: Option<String>,
    },
}

// Helper JSON body structs
#[derive(Serialize, Deserialize)]
struct HelloBody {
    protocol_version: u32,
}
#[derive(Serialize, Deserialize)]
struct HelloAckBody {
    protocol_version: u32,
    holder_pid: u32,
}
#[derive(Serialize, Deserialize)]
struct SpawnBody {
    req_id: u64,
    terminal_id: String,
    argv: Vec<String>,
    cwd: Option<String>,
    env: BTreeMap<String, String>,
    #[serde(default)]
    strip_env_prefixes: Vec<String>,
    cols: u16,
    rows: u16,
}
#[derive(Serialize, Deserialize)]
struct ResizeBody {
    req_id: u64,
    terminal_id: String,
    cols: u16,
    rows: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pixel_width: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pixel_height: Option<u16>,
}
#[derive(Serialize, Deserialize)]
struct SignalBody {
    req_id: u64,
    terminal_id: String,
    signal: String,
}
#[derive(Serialize, Deserialize)]
struct KillBody {
    req_id: u64,
    terminal_id: String,
}
#[derive(Serialize, Deserialize)]
struct AttachBody {
    req_id: u64,
    terminal_id: String,
    from_offset: u64,
}
#[derive(Serialize, Deserialize)]
struct ListActiveBody {
    req_id: u64,
}
#[derive(Serialize, Deserialize)]
struct TriggerRedrawBody {
    req_id: u64,
    terminal_id: String,
}
#[derive(Serialize, Deserialize)]
struct RpcReplyBody {
    req_id: u64,
    ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<HolderErrorPayload>,
}
#[derive(Serialize, Deserialize)]
struct StreamGapBody {
    terminal_id: String,
    skipped_bytes: u64,
    new_offset: u64,
}
#[derive(Serialize, Deserialize)]
struct ForegroundProcessBody {
    terminal_id: String,
    pid: u32,
    command: String,
}
#[derive(Serialize, Deserialize)]
struct ExitedBody {
    terminal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signal: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct HolderCodec;

impl Decoder for HolderCodec {
    type Item = HolderFrame;
    type Error = HolderProtocolError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 4 {
            return Ok(None);
        }
        let body_len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if body_len == 0 {
            return Err(HolderProtocolError::EmptyFrame);
        }
        if body_len > HOLDER_MAX_FRAME_LEN {
            return Err(HolderProtocolError::FrameTooLarge(body_len));
        }
        if src.len() < 4 + body_len {
            let missing = 4 + body_len - src.len();
            src.reserve(missing.min(64 * 1024));
            return Ok(None);
        }

        src.advance(4);
        let mut frame_bytes = src.split_to(body_len);
        let tag = frame_bytes.get_u8();

        let frame = match tag {
            TAG_HELLO => {
                let b: HelloBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Hello {
                    protocol_version: b.protocol_version,
                }
            }
            TAG_HELLO_ACK => {
                let b: HelloAckBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::HelloAck {
                    protocol_version: b.protocol_version,
                    holder_pid: b.holder_pid,
                }
            }
            TAG_SPAWN => {
                let b: SpawnBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Spawn {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                    argv: b.argv,
                    cwd: b.cwd,
                    env: b.env,
                    strip_env_prefixes: b.strip_env_prefixes,
                    cols: b.cols,
                    rows: b.rows,
                }
            }
            TAG_RESIZE => {
                let b: ResizeBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Resize {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                    cols: b.cols,
                    rows: b.rows,
                    pixel_width: b.pixel_width,
                    pixel_height: b.pixel_height,
                }
            }
            TAG_SIGNAL => {
                let b: SignalBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Signal {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                    signal: b.signal,
                }
            }
            TAG_KILL => {
                let b: KillBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Kill {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                }
            }
            TAG_ATTACH_FROM_OFFSET => {
                let b: AttachBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::AttachFromOffset {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                    from_offset: b.from_offset,
                }
            }
            TAG_LIST_ACTIVE => {
                let b: ListActiveBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::ListActive { req_id: b.req_id }
            }
            TAG_TRIGGER_REDRAW => {
                let b: TriggerRedrawBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::TriggerRedraw {
                    req_id: b.req_id,
                    terminal_id: b.terminal_id,
                }
            }
            TAG_WRITE => {
                if frame_bytes.len() < 2 {
                    return Err(HolderProtocolError::MalformedPayload(
                        "Write missing tid_len".into(),
                    ));
                }
                let tid_len = frame_bytes.get_u16_le() as usize;
                if frame_bytes.len() < tid_len {
                    return Err(HolderProtocolError::MalformedPayload(
                        "Write truncated tid".into(),
                    ));
                }
                let tid_bytes = frame_bytes.split_to(tid_len);
                let terminal_id = String::from_utf8(tid_bytes.to_vec())
                    .map_err(|e| HolderProtocolError::MalformedPayload(e.to_string()))?;
                HolderFrame::Write {
                    terminal_id,
                    data: frame_bytes.freeze(),
                }
            }
            TAG_OUTPUT => {
                if frame_bytes.len() < 2 {
                    return Err(HolderProtocolError::MalformedPayload(
                        "Output missing tid_len".into(),
                    ));
                }
                let tid_len = frame_bytes.get_u16_le() as usize;
                if frame_bytes.len() < tid_len + 8 {
                    return Err(HolderProtocolError::MalformedPayload(
                        "Output truncated tid or offset".into(),
                    ));
                }
                let tid_bytes = frame_bytes.split_to(tid_len);
                let terminal_id = String::from_utf8(tid_bytes.to_vec())
                    .map_err(|e| HolderProtocolError::MalformedPayload(e.to_string()))?;
                let stream_offset = frame_bytes.get_u64_le();
                HolderFrame::Output {
                    terminal_id,
                    stream_offset,
                    data: frame_bytes.freeze(),
                }
            }
            TAG_RPC_REPLY => {
                let b: RpcReplyBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::RpcReply {
                    req_id: b.req_id,
                    ok: b.ok,
                    result: b.result,
                    error: b.error,
                }
            }
            TAG_STREAM_GAP => {
                let b: StreamGapBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::StreamGap {
                    terminal_id: b.terminal_id,
                    skipped_bytes: b.skipped_bytes,
                    new_offset: b.new_offset,
                }
            }
            TAG_FOREGROUND_PROCESS => {
                let b: ForegroundProcessBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::ForegroundProcess {
                    terminal_id: b.terminal_id,
                    pid: b.pid,
                    command: b.command,
                }
            }
            TAG_EXITED => {
                let b: ExitedBody = serde_json::from_slice(&frame_bytes)?;
                HolderFrame::Exited {
                    terminal_id: b.terminal_id,
                    exit_code: b.exit_code,
                    signal: b.signal,
                }
            }
            other => return Err(HolderProtocolError::UnknownTag(other)),
        };

        Ok(Some(frame))
    }
}

impl Encoder<HolderFrame> for HolderCodec {
    type Error = HolderProtocolError;

    fn encode(&mut self, item: HolderFrame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let mut body = BytesMut::new();
        match item {
            HolderFrame::Hello { protocol_version } => {
                body.put_u8(TAG_HELLO);
                body.extend_from_slice(&serde_json::to_vec(&HelloBody { protocol_version })?);
            }
            HolderFrame::HelloAck {
                protocol_version,
                holder_pid,
            } => {
                body.put_u8(TAG_HELLO_ACK);
                body.extend_from_slice(&serde_json::to_vec(&HelloAckBody {
                    protocol_version,
                    holder_pid,
                })?);
            }
            HolderFrame::Spawn {
                req_id,
                terminal_id,
                argv,
                cwd,
                env,
                strip_env_prefixes,
                cols,
                rows,
            } => {
                body.put_u8(TAG_SPAWN);
                body.extend_from_slice(&serde_json::to_vec(&SpawnBody {
                    req_id,
                    terminal_id,
                    argv,
                    cwd,
                    env,
                    strip_env_prefixes,
                    cols,
                    rows,
                })?);
            }
            HolderFrame::Resize {
                req_id,
                terminal_id,
                cols,
                rows,
                pixel_width,
                pixel_height,
            } => {
                body.put_u8(TAG_RESIZE);
                body.extend_from_slice(&serde_json::to_vec(&ResizeBody {
                    req_id,
                    terminal_id,
                    cols,
                    rows,
                    pixel_width,
                    pixel_height,
                })?);
            }
            HolderFrame::Signal {
                req_id,
                terminal_id,
                signal,
            } => {
                body.put_u8(TAG_SIGNAL);
                body.extend_from_slice(&serde_json::to_vec(&SignalBody {
                    req_id,
                    terminal_id,
                    signal,
                })?);
            }
            HolderFrame::Kill {
                req_id,
                terminal_id,
            } => {
                body.put_u8(TAG_KILL);
                body.extend_from_slice(&serde_json::to_vec(&KillBody {
                    req_id,
                    terminal_id,
                })?);
            }
            HolderFrame::AttachFromOffset {
                req_id,
                terminal_id,
                from_offset,
            } => {
                body.put_u8(TAG_ATTACH_FROM_OFFSET);
                body.extend_from_slice(&serde_json::to_vec(&AttachBody {
                    req_id,
                    terminal_id,
                    from_offset,
                })?);
            }
            HolderFrame::ListActive { req_id } => {
                body.put_u8(TAG_LIST_ACTIVE);
                body.extend_from_slice(&serde_json::to_vec(&ListActiveBody { req_id })?);
            }
            HolderFrame::TriggerRedraw {
                req_id,
                terminal_id,
            } => {
                body.put_u8(TAG_TRIGGER_REDRAW);
                body.extend_from_slice(&serde_json::to_vec(&TriggerRedrawBody {
                    req_id,
                    terminal_id,
                })?);
            }
            HolderFrame::Write { terminal_id, data } => {
                let tid = terminal_id.as_bytes();
                let tid_len = u16::try_from(tid.len()).map_err(|_| {
                    HolderProtocolError::MalformedPayload("terminal_id too long".into())
                })?;
                body.reserve(1 + 2 + tid.len() + data.len());
                body.put_u8(TAG_WRITE);
                body.put_u16_le(tid_len);
                body.extend_from_slice(tid);
                body.extend_from_slice(&data);
            }
            HolderFrame::Output {
                terminal_id,
                stream_offset,
                data,
            } => {
                let tid = terminal_id.as_bytes();
                let tid_len = u16::try_from(tid.len()).map_err(|_| {
                    HolderProtocolError::MalformedPayload("terminal_id too long".into())
                })?;
                body.reserve(1 + 2 + tid.len() + 8 + data.len());
                body.put_u8(TAG_OUTPUT);
                body.put_u16_le(tid_len);
                body.extend_from_slice(tid);
                body.put_u64_le(stream_offset);
                body.extend_from_slice(&data);
            }
            HolderFrame::RpcReply {
                req_id,
                ok,
                result,
                error,
            } => {
                body.put_u8(TAG_RPC_REPLY);
                body.extend_from_slice(&serde_json::to_vec(&RpcReplyBody {
                    req_id,
                    ok,
                    result,
                    error,
                })?);
            }
            HolderFrame::StreamGap {
                terminal_id,
                skipped_bytes,
                new_offset,
            } => {
                body.put_u8(TAG_STREAM_GAP);
                body.extend_from_slice(&serde_json::to_vec(&StreamGapBody {
                    terminal_id,
                    skipped_bytes,
                    new_offset,
                })?);
            }
            HolderFrame::ForegroundProcess {
                terminal_id,
                pid,
                command,
            } => {
                body.put_u8(TAG_FOREGROUND_PROCESS);
                body.extend_from_slice(&serde_json::to_vec(&ForegroundProcessBody {
                    terminal_id,
                    pid,
                    command,
                })?);
            }
            HolderFrame::Exited {
                terminal_id,
                exit_code,
                signal,
            } => {
                body.put_u8(TAG_EXITED);
                body.extend_from_slice(&serde_json::to_vec(&ExitedBody {
                    terminal_id,
                    exit_code,
                    signal,
                })?);
            }
        }

        if body.len() > HOLDER_MAX_FRAME_LEN {
            return Err(HolderProtocolError::FrameTooLarge(body.len()));
        }
        dst.reserve(4 + body.len());
        dst.put_u32_le(body.len() as u32);
        dst.extend_from_slice(&body);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_matches_the_existing_v1_wire_format() {
        let wire = b"\x17\x00\x00\x00\x01{\"protocol_version\":1}";
        let mut bytes = BytesMut::new();
        let hello = HolderFrame::Hello {
            protocol_version: HOLDER_PROTOCOL_VERSION,
        };
        HolderCodec.encode(hello.clone(), &mut bytes).unwrap();
        assert_eq!(&bytes[..], wire);
        assert_eq!(HolderCodec.decode(&mut bytes).unwrap(), Some(hello));
        assert!(bytes.is_empty());
    }
}
