//! Single `2 MiB` offset-indexed ring buffer per PTY terminal.
//!
//! Never blocks the PTY output reader; when a consumer falls behind by more than
//! `capacity` bytes, returns an explicit `RingRead::Gap { skipped_bytes, new_offset }`.

use bytes::Bytes;

/// Default per-terminal ring buffer size (2 MiB).
pub const DEFAULT_RING_CAPACITY: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingRead {
    /// No new bytes available at `from_offset`.
    Empty,
    /// Contiguous bytes starting at `from_offset`, advancing to `next_offset`.
    Data { bytes: Bytes, next_offset: u64 },
    /// Consumer fell behind by more than ring capacity; cursor jumped to `new_offset`.
    Gap {
        skipped_bytes: u64,
        new_offset: u64,
        bytes: Bytes,
    },
}

/// Fixed-capacity offset-indexed circular byte buffer.
#[derive(Debug)]
pub struct OffsetRingBuffer {
    buf: Vec<u8>,
    capacity: usize,
    /// Monotonic total bytes ever written (end offset, exclusive).
    write_offset: u64,
}

impl OffsetRingBuffer {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1024);
        Self {
            buf: vec![0u8; cap],
            capacity: cap,
            write_offset: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Exclusive upper stream offset (total bytes appended so far).
    pub fn write_offset(&self) -> u64 {
        self.write_offset
    }

    /// Earliest stream offset still retained in the ring buffer.
    pub fn oldest_offset(&self) -> u64 {
        self.write_offset.saturating_sub(self.capacity as u64)
    }

    /// Appends `data` unconditionally (overwriting oldest bytes if needed; never blocks).
    pub fn push(&mut self, data: &[u8]) -> u64 {
        if data.is_empty() {
            return self.write_offset;
        }
        let len = data.len();
        if len >= self.capacity {
            // Only the trailing `capacity` bytes fit in the ring.
            let tail = &data[len - self.capacity..];
            self.write_offset = self.write_offset.saturating_add(len as u64);
            let start_pos = (self.oldest_offset() as usize) % self.capacity;
            let first = (self.capacity - start_pos).min(self.capacity);
            self.buf[start_pos..start_pos + first].copy_from_slice(&tail[..first]);
            if first < self.capacity {
                self.buf[..self.capacity - first].copy_from_slice(&tail[first..]);
            }
            return self.write_offset;
        }

        let pos = (self.write_offset as usize) % self.capacity;
        let first = (self.capacity - pos).min(len);
        self.buf[pos..pos + first].copy_from_slice(&data[..first]);
        if first < len {
            self.buf[..len - first].copy_from_slice(&data[first..]);
        }
        self.write_offset = self.write_offset.saturating_add(len as u64);
        self.write_offset
    }

    /// Reads up to `max_bytes` starting at `from_offset`.
    ///
    /// If `from_offset < oldest_offset()`, reports `RingRead::Gap` with exact `skipped_bytes`
    /// and returns up to `max_bytes` starting from `oldest_offset()`.
    pub fn read_from(&self, from_offset: u64, max_bytes: usize) -> RingRead {
        if from_offset >= self.write_offset {
            return RingRead::Empty;
        }
        let oldest = self.oldest_offset();
        if from_offset < oldest {
            let skipped = oldest - from_offset;
            let avail = (self.write_offset - oldest) as usize;
            let take = avail.min(max_bytes);
            let bytes = self.copy_range(oldest, take);
            return RingRead::Gap {
                skipped_bytes: skipped,
                new_offset: oldest,
                bytes,
            };
        }

        let avail = (self.write_offset - from_offset) as usize;
        let take = avail.min(max_bytes);
        let bytes = self.copy_range(from_offset, take);
        RingRead::Data {
            bytes,
            next_offset: from_offset + take as u64,
        }
    }

    fn copy_range(&self, start_offset: u64, len: usize) -> Bytes {
        if len == 0 {
            return Bytes::new();
        }
        let mut out = vec![0u8; len];
        let pos = (start_offset as usize) % self.capacity;
        let first = (self.capacity - pos).min(len);
        out[..first].copy_from_slice(&self.buf[pos..pos + first]);
        if first < len {
            out[first..].copy_from_slice(&self.buf[..len - first]);
        }
        Bytes::from(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_buffer_contiguous_and_gap_detection() {
        let mut ring = OffsetRingBuffer::new(1024);
        ring.push(b"hello world");
        match ring.read_from(0, 64) {
            RingRead::Data { bytes, next_offset } => {
                assert_eq!(&bytes[..], b"hello world");
                assert_eq!(next_offset, 11);
            }
            other => panic!("expected Data, got {other:?}"),
        }

        // Overwrite > capacity so offset 0 falls behind oldest_offset
        let burst = vec![b'X'; 3000];
        ring.push(&burst);
        match ring.read_from(11, 1024) {
            RingRead::Gap {
                skipped_bytes,
                new_offset,
                bytes,
            } => {
                assert_eq!(new_offset, 3011 - 1024);
                assert_eq!(skipped_bytes, new_offset - 11);
                assert_eq!(bytes.len(), 1024);
            }
            other => panic!("expected Gap, got {other:?}"),
        }
    }
}
