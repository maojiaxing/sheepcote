//! 9-byte frame codec wrapper for `herdr-core` (16 MiB wire ceiling + 64 KiB read-path slicing).

use sheepcote_proto::frame::{Frame, FrameCodec, FrameKind, DECODE_RESERVE_CAP};

/// Maximum single-frame payload permitted by the `herdr-core` Generation 1 wire protocol (16 MiB).
pub const HERDR_MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Builds a `FrameCodec` accepting `herdr-core` frames up to `16 MiB` with anti-DoS reserve cap.
pub fn herdr_wire_codec() -> FrameCodec {
    FrameCodec::with_limits(HERDR_MAX_FRAME_LEN, HERDR_MAX_FRAME_LEN, DECODE_RESERVE_CAP)
}

/// Splits oversized inbound `Ch >= 1` `Data` / `AutomaticInput` frames into chunks of at most
/// `max_chunk_len` bytes using zero-copy `Bytes::slice`, preserving `channel`, `kind`, and
/// exact total byte count for `Credit` flow-control accounting.
///
/// Control frames (`Credit`, `Close`, `Resize`, `Focus`, `Facts`) and `Ch 0` frames are
/// returned untouched.
pub fn split_inbound_frame(frame: Frame, max_chunk_len: usize) -> Vec<Frame> {
    if frame.channel == 0
        || !matches!(frame.kind, FrameKind::Data | FrameKind::AutomaticInput)
        || max_chunk_len == 0
        || frame.payload.len() <= max_chunk_len
    {
        return vec![frame];
    }

    let total = frame.payload.len();
    let count = total.div_ceil(max_chunk_len);
    let mut out = Vec::with_capacity(count);
    let mut offset = 0;
    while offset < total {
        let end = (offset + max_chunk_len).min(total);
        out.push(Frame::new(
            frame.channel,
            frame.kind,
            frame.payload.slice(offset..end),
        ));
        offset = end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use sheepcote_proto::frame::MAX_STREAM_FRAME_LEN;

    #[test]
    fn splits_oversized_data_frame_preserving_total_bytes_and_order() {
        let raw: Vec<u8> = (0..(200 * 1024)).map(|i| (i % 251) as u8).collect();
        let frame = Frame::data(1, Bytes::from(raw.clone()));
        let chunks = split_inbound_frame(frame, MAX_STREAM_FRAME_LEN);

        assert_eq!(chunks.len(), 4); // 64 + 64 + 64 + 8 KiB
        assert_eq!(chunks[0].payload.len(), 64 * 1024);
        assert_eq!(chunks[3].payload.len(), 8 * 1024);

        let reassembled: Vec<u8> = chunks
            .iter()
            .flat_map(|f| {
                assert_eq!(f.channel, 1);
                assert_eq!(f.kind, FrameKind::Data);
                f.payload.iter().copied()
            })
            .collect();
        assert_eq!(reassembled, raw);
    }

    #[test]
    fn passes_through_control_and_ch0_frames_unchanged() {
        let ch0 = Frame::data(0, vec![b'x'; 128 * 1024]);
        assert_eq!(split_inbound_frame(ch0, 64 * 1024).len(), 1);

        let resize = Frame::resize(2, 120, 40);
        assert_eq!(split_inbound_frame(resize.clone(), 2), vec![resize]);

        let auto = Frame::automatic_input(3, vec![b'a'; 100]);
        let chunks = split_inbound_frame(auto, 40);
        assert_eq!(chunks.len(), 3);
        assert!(chunks
            .iter()
            .all(|f| f.channel == 3 && f.kind == FrameKind::AutomaticInput));
    }
}
