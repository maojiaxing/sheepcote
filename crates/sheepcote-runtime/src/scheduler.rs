//! 2-tier inbound concurrency isolation (`Immediate` / `LongWait`, `system.ping` bypass)
//! and unified 2-tier outbound priority scheduler (Ch 0 control > Ch >= 1 credit-gated data
//! with strict FIFO `Close` ordering after buffered `Data`).

use sheepcote_proto::frame::{Frame, FrameKind, INITIAL_CHANNEL_CREDIT};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::{Notify, Semaphore};

/// Runtime-owned 2-tier inbound concurrency class (kept out of `sheepcote-proto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyTier {
    /// `system.ping` bypasses both semaphores so heartbeats are never starved.
    Bypass,
    /// Blocking / long-poll RPCs (`terminal.wait`, `inbox.poll`, `events.poll`, `machine.exec`).
    LongWait,
    /// Fast control-plane RPCs (`terminal.kill`, `inbox.cancel`, `system.status`, etc.).
    Immediate,
}

/// Classifies an OpenRPC method into its runtime inbound concurrency tier.
pub fn classify_method(method: &str) -> ConcurrencyTier {
    match method {
        "system.ping" => ConcurrencyTier::Bypass,
        "terminal.wait" | "inbox.poll" | "events.poll" | "machine.exec" => {
            ConcurrencyTier::LongWait
        }
        _ => ConcurrencyTier::Immediate,
    }
}

/// Per-session 2-tier inbound concurrency isolator.
#[derive(Clone)]
pub struct InboundConcurrency {
    immediate: Arc<Semaphore>,
    long_wait: Arc<Semaphore>,
}

impl InboundConcurrency {
    pub fn new(immediate_limit: usize, long_wait_limit: usize) -> Self {
        Self {
            immediate: Arc::new(Semaphore::new(immediate_limit.max(1))),
            long_wait: Arc::new(Semaphore::new(long_wait_limit.max(1))),
        }
    }

    pub async fn acquire(&self, method: &str) -> Option<tokio::sync::OwnedSemaphorePermit> {
        match classify_method(method) {
            ConcurrencyTier::Bypass => None,
            ConcurrencyTier::Immediate => self.immediate.clone().acquire_owned().await.ok(),
            ConcurrencyTier::LongWait => self.long_wait.clone().acquire_owned().await.ok(),
        }
    }
}

/// Internal per-channel outbound queue preserving FIFO `Close` after buffered `Data`.
struct ChannelOutQueue {
    credit: u32,
    frames: VecDeque<Frame>,
    stalled: bool,
}

impl ChannelOutQueue {
    fn new() -> Self {
        Self {
            credit: INITIAL_CHANNEL_CREDIT,
            frames: VecDeque::new(),
            stalled: false,
        }
    }

    fn front_is_ready(&self) -> bool {
        match self.frames.front() {
            None => false,
            Some(f) if f.kind.is_control() => true,
            Some(f) => self.credit >= f.payload.len() as u32,
        }
    }
}

struct SchedulerState {
    control_queue: VecDeque<Frame>,
    channels: HashMap<u32, ChannelOutQueue>,
    rr_order: VecDeque<u32>,
    closed: bool,
}

impl SchedulerState {
    fn ensure_channel_mut(&mut self, channel: u32) -> &mut ChannelOutQueue {
        self.channels.entry(channel).or_insert_with(|| {
            self.rr_order.push_back(channel);
            ChannelOutQueue::new()
        })
    }
}

/// Unified 2-tier outbound priority scheduler shared between session writer and producers.
///
/// Tier 1 (strict priority): Channel 0 frames + non-FIFO control frames (`Credit`, `Resize`, `Focus`, `Facts`).
/// Tier 2 (round-robin, credit-gated): `Ch >= 1` `Data`/`Stderr`/`AutomaticInput` frames AND
/// `FrameKind::Close` queued strictly FIFO behind any buffered data frames on that channel.
#[derive(Clone)]
pub struct OutboundScheduler {
    state: Arc<std::sync::Mutex<SchedulerState>>,
    notify: Arc<Notify>,
    space_notify: Arc<Notify>,
    stalled_channels: Arc<AtomicU32>,
}

impl Default for OutboundScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboundScheduler {
    pub fn new() -> Self {
        Self {
            state: Arc::new(std::sync::Mutex::new(SchedulerState {
                control_queue: VecDeque::new(),
                channels: HashMap::new(),
                rr_order: VecDeque::new(),
                closed: false,
            })),
            notify: Arc::new(Notify::new()),
            space_notify: Arc::new(Notify::new()),
            stalled_channels: Arc::new(AtomicU32::new(0)),
        }
    }

    /// Waits until `channel` has fewer than `limit_bytes` queued in outbound memory,
    /// then enqueues `frame` (returns `false` if scheduler closed).
    pub async fn enqueue_paced(&self, frame: Frame, limit_bytes: usize) -> bool {
        let ch = frame.channel;
        if ch == 0 || frame.kind.is_control() {
            return self.enqueue(frame);
        }
        loop {
            let notified = self.space_notify.notified();
            {
                let st = self.state.lock().unwrap();
                if st.closed {
                    return false;
                }
                let queued: usize = st
                    .channels
                    .get(&ch)
                    .map(|q| q.frames.iter().map(|f| f.payload.len()).sum())
                    .unwrap_or(0);
                if queued < limit_bytes {
                    drop(st);
                    return self.enqueue(frame);
                }
            }
            notified.await;
        }
    }

    /// Keep lease and timeout checks alive until even the last frame passes the credit gate.
    /// Used by revocable streams with one producer per channel.
    #[cfg(feature = "worker")]
    pub(crate) async fn enqueue_and_wait(&self, frame: Frame) -> bool {
        let channel = frame.channel;
        if !self.enqueue(frame) {
            return false;
        }
        loop {
            let notified = self.space_notify.notified();
            {
                let st = self.state.lock().unwrap();
                if st.closed {
                    return false;
                }
                if st
                    .channels
                    .get(&channel)
                    .is_none_or(|q| q.frames.is_empty())
                {
                    return true;
                }
            }
            notified.await;
        }
    }

    /// Initializes a channel entry with implicit `INITIAL_CHANNEL_CREDIT` (256 KiB).
    pub fn open_channel(&self, channel: u32) {
        if channel == 0 {
            return;
        }
        let mut st = self.state.lock().unwrap();
        st.ensure_channel_mut(channel);
    }

    /// Returns all currently open `Ch >= 1` channel IDs tracked by this scheduler.
    pub fn open_channel_ids(&self) -> Vec<u32> {
        self.state
            .lock()
            .unwrap()
            .channels
            .keys()
            .copied()
            .collect()
    }

    /// Removes channel state after final close/teardown.
    pub fn remove_channel(&self, channel: u32) {
        let mut st = self.state.lock().unwrap();
        if let Some(q) = st.channels.remove(&channel) {
            if q.stalled {
                self.stalled_channels.fetch_sub(1, Ordering::Relaxed);
            }
        }
        st.rr_order.retain(|&c| c != channel);
    }

    /// Enqueues an outbound frame into Tier 1 (control) or Tier 2 (per-channel FIFO stream).
    pub fn enqueue(&self, frame: Frame) -> bool {
        let mut st = self.state.lock().unwrap();
        if st.closed {
            return false;
        }

        if frame.channel == 0 {
            st.control_queue.push_back(frame);
            drop(st);
            self.notify.notify_one();
            return true;
        }

        match frame.kind {
            // Immediate control frames bypass channel data queues
            FrameKind::Credit | FrameKind::Resize | FrameKind::Focus | FrameKind::Facts => {
                st.control_queue.push_back(frame);
            }
            // Close MUST remain FIFO after any queued Data/Stderr on the same channel!
            FrameKind::Close => {
                let ch = frame.channel;
                if let Some(q) = st.channels.get_mut(&ch) {
                    if q.frames.is_empty() {
                        st.channels.remove(&ch);
                        st.rr_order.retain(|&c| c != ch);
                        st.control_queue.push_back(frame);
                    } else {
                        q.frames.push_back(frame);
                    }
                } else {
                    st.control_queue.push_back(frame);
                }
            }
            // Data / Stderr / AutomaticInput go into credit-gated per-channel queue
            FrameKind::Data | FrameKind::Stderr | FrameKind::AutomaticInput => {
                let ch = frame.channel;
                let q = st.ensure_channel_mut(ch);
                q.frames.push_back(frame);
                if !q.front_is_ready() && !q.stalled {
                    q.stalled = true;
                    self.stalled_channels.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        drop(st);
        self.notify.notify_one();
        true
    }

    /// Applies an inbound `FrameKind::Credit` replenishment for `channel`.
    pub fn add_credit(&self, channel: u32, delta: u32) {
        let mut st = self.state.lock().unwrap();
        let q = st.ensure_channel_mut(channel);
        q.credit = q.credit.saturating_add(delta);
        if q.stalled && q.front_is_ready() {
            q.stalled = false;
            self.stalled_channels.fetch_sub(1, Ordering::Relaxed);
        }
        drop(st);
        self.notify.notify_one();
    }

    /// Returns current available send credit for `channel`.
    pub fn available_credit(&self, channel: u32) -> u32 {
        let st = self.state.lock().unwrap();
        st.channels
            .get(&channel)
            .map(|q| q.credit)
            .unwrap_or(INITIAL_CHANNEL_CREDIT)
    }

    /// Returns current queued payload bytes waiting for credit/write on `channel`.
    pub fn queued_bytes(&self, channel: u32) -> usize {
        let st = self.state.lock().unwrap();
        st.channels
            .get(&channel)
            .map(|q| q.frames.iter().map(|f| f.payload.len()).sum())
            .unwrap_or(0)
    }

    /// Returns count of channels currently stalled awaiting peer `Credit`.
    pub fn stalled_channels_count(&self) -> u32 {
        self.stalled_channels.load(Ordering::Relaxed)
    }

    /// Signals EOF to the writer loop.
    pub fn close(&self) {
        let mut st = self.state.lock().unwrap();
        st.closed = true;
        drop(st);
        self.notify.notify_waiters();
        self.space_notify.notify_waiters();
    }

    /// Waits for and pops the next highest-priority ready frame (`None` on close & drain).
    pub async fn next_frame(&self) -> Option<Frame> {
        loop {
            let notified = self.notify.notified();
            {
                let mut st = self.state.lock().unwrap();

                // Tier 1: Ch 0 and immediate control frames ALWAYS preempt Ch >= 1 data
                if let Some(f) = st.control_queue.pop_front() {
                    return Some(f);
                }

                // Tier 2: Round-robin across channels whose head frame is ready
                let len = st.rr_order.len();
                for _ in 0..len {
                    let Some(ch) = st.rr_order.pop_front() else {
                        break;
                    };
                    let mut popped = None;
                    let mut should_remove = false;
                    if let Some(q) = st.channels.get_mut(&ch) {
                        if q.front_is_ready() {
                            if let Some(f) = q.frames.pop_front() {
                                if !f.kind.is_control() {
                                    q.credit = q.credit.saturating_sub(f.payload.len() as u32);
                                }
                                if f.kind == FrameKind::Close {
                                    should_remove = true;
                                }
                                // Update stalled flag for next frame
                                if !q.frames.is_empty() && !q.front_is_ready() && !q.stalled {
                                    q.stalled = true;
                                    self.stalled_channels.fetch_add(1, Ordering::Relaxed);
                                } else if q.frames.is_empty() && q.stalled {
                                    q.stalled = false;
                                    self.stalled_channels.fetch_sub(1, Ordering::Relaxed);
                                }
                                popped = Some(f);
                            }
                        }
                    }
                    if should_remove {
                        if let Some(q) = st.channels.remove(&ch) {
                            if q.stalled {
                                self.stalled_channels.fetch_sub(1, Ordering::Relaxed);
                            }
                        }
                    } else if st.channels.contains_key(&ch) {
                        st.rr_order.push_back(ch);
                    }
                    if let Some(f) = popped {
                        drop(st);
                        self.space_notify.notify_waiters();
                        return Some(f);
                    }
                }

                if st.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_proto::frame::ClosePayload;

    #[tokio::test]
    async fn control_frames_preempt_data_and_close_stays_fifo_behind_data() {
        let sched = OutboundScheduler::new();
        sched.open_channel(1);
        // Drain credit by enqueuing 256 KiB + 16 KiB + Close
        for _ in 0..17 {
            sched.enqueue(Frame::data(1, vec![0xAAu8; 16 * 1024]));
        }
        sched.enqueue(
            Frame::close(
                1,
                Some(&ClosePayload {
                    sha256: Some("abc".into()),
                    ..Default::default()
                }),
            )
            .unwrap(),
        );
        // Enqueue a Ch 0 RPC while Ch 1 is full
        sched.enqueue(Frame::data(0, b"rpc-ping".as_slice()));

        // Ch 0 MUST come out FIRST!
        let f0 = sched.next_frame().await.unwrap();
        assert_eq!(f0.channel, 0);

        // Next 16 chunks (256 KiB) drain; 17th chunk + Close are held until credit returns
        for _ in 0..16 {
            let f = sched.next_frame().await.unwrap();
            assert_eq!(f.channel, 1);
            assert_eq!(f.kind, FrameKind::Data);
        }
        assert_eq!(sched.stalled_channels_count(), 1);

        // Return 16 KiB credit -> 17th Data drains BEFORE Close!
        sched.add_credit(1, 16 * 1024);
        let f17 = sched.next_frame().await.unwrap();
        assert_eq!(f17.kind, FrameKind::Data);
        let fclose = sched.next_frame().await.unwrap();
        assert_eq!(fclose.kind, FrameKind::Close);
        assert_eq!(
            fclose.parse_close().unwrap().unwrap().sha256.as_deref(),
            Some("abc")
        );
    }
}
