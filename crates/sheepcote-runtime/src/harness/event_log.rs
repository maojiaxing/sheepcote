//! Bounded in-memory `TurnEventLog` with monotonic `seq`, `48 KiB` frame-budget slicing/truncation,
//! adjacent delta coalescing, critical-event preservation, and global Worker memory budget tracking.

use crate::harness::{now_unix_ms, EventScope, TurnEventSink};
use async_trait::async_trait;
use sheepcote_proto::methods::{AgentTurnStreamEnvelope, AgentTurnStreamEvent};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Hard frame payload budget for each downlink JSON envelope (`64 KiB` wire cap minus `16 KiB` margin).
pub const MAX_EVENT_FRAME_BUDGET: usize = 48 * 1024;
/// Maximum UTF-8 bytes per `text_delta` / `thought_delta` event (also coalescing ceiling).
pub const MAX_DELTA_CHUNK_BYTES: usize = 32 * 1024;
/// Maximum UTF-8 bytes per `tool_call` `input_summary` / `output_summary` / `diff` field.
pub const MAX_TOOL_FIELD_BYTES: usize = 12 * 1024;
/// Maximum UTF-8 bytes for `turn_completed.final_text` transmitted on framed stream.
pub const MAX_FINAL_TEXT_FRAME_BYTES: usize = 32 * 1024;
/// Default maximum number of discrete entries per `TurnEventLog`.
pub const DEFAULT_MAX_LOG_ENTRIES: usize = 2048;

/// Splits a UTF-8 string into chunks each `<= max_bytes`, never splitting inside a multi-byte char.
pub fn split_utf8_chunks(input: &str, max_bytes: usize) -> Vec<String> {
    if input.is_empty() || max_bytes == 0 {
        return vec![input.to_string()];
    }
    if input.len() <= max_bytes {
        return vec![input.to_string()];
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < input.len() {
        let mut end = (start + max_bytes).min(input.len());
        while end > start && !input.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            // Single char larger than max_bytes (defensive fallback)
            end = input[start..]
                .char_indices()
                .nth(1)
                .map(|(i, _)| start + i)
                .unwrap_or(input.len());
        }
        chunks.push(input[start..end].to_string());
        start = end;
    }
    chunks
}

/// Truncates a UTF-8 string to `<= max_bytes` on a char boundary.
/// Returns `(truncated_str, was_truncated, original_byte_len)`.
pub fn truncate_utf8(input: &str, max_bytes: usize) -> (String, bool, usize) {
    let orig = input.len();
    if orig <= max_bytes {
        return (input.to_string(), false, orig);
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    (input[..end].to_string(), true, orig)
}

/// Enforces the `48 KiB` downlink safety budget on an `AgentTurnStreamEvent`:
/// - `TextDelta` / `ThoughtDelta` > 32 KiB are split into consecutive UTF-8 chunks (zero text loss)
/// - `ToolCall` `input_summary` / `output_summary` / `diff` > 12 KiB are truncated with `truncated = true`
/// - `TurnCompleted.final_text` > 32 KiB is truncated with `final_text_truncated = true`
pub fn prepare_events_for_stream(event: AgentTurnStreamEvent) -> Vec<AgentTurnStreamEvent> {
    match event {
        // 32 KiB is a multiple of four, so each base64 slice decodes independently.
        AgentTurnStreamEvent::TerminalOutputChunk {
            terminal_id,
            data,
            replace,
        } if data.len() > MAX_DELTA_CHUNK_BYTES => split_utf8_chunks(&data, MAX_DELTA_CHUNK_BYTES)
            .into_iter()
            .enumerate()
            .map(|(i, data)| AgentTurnStreamEvent::TerminalOutputChunk {
                terminal_id: terminal_id.clone(),
                data,
                replace: replace && i == 0,
            })
            .collect(),
        AgentTurnStreamEvent::ToolCallContentChunk {
            tool_call_id,
            text,
            diff,
        } if text.len() > MAX_DELTA_CHUNK_BYTES => split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
            .into_iter()
            .map(|text| AgentTurnStreamEvent::ToolCallContentChunk {
                tool_call_id: tool_call_id.clone(),
                text,
                diff,
            })
            .collect(),
        AgentTurnStreamEvent::CompactionSummaryChunk {
            compaction_id,
            text,
        } if text.len() > MAX_DELTA_CHUNK_BYTES => split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
            .into_iter()
            .map(|text| AgentTurnStreamEvent::CompactionSummaryChunk {
                compaction_id: compaction_id.clone(),
                text,
            })
            .collect(),
        AgentTurnStreamEvent::CompactionUpdate {
            compaction_id,
            status,
            summary: Some(summary),
            error,
        } if summary.len() > MAX_DELTA_CHUNK_BYTES => {
            let mut events = vec![AgentTurnStreamEvent::CompactionUpdate {
                compaction_id: compaction_id.clone(),
                status,
                summary: Some(String::new()),
                error,
            }];
            events.extend(prepare_events_for_stream(
                AgentTurnStreamEvent::CompactionSummaryChunk {
                    compaction_id,
                    text: summary,
                },
            ));
            events
        }
        AgentTurnStreamEvent::TextReplaced { text } if text.len() > MAX_DELTA_CHUNK_BYTES => {
            let mut events = vec![AgentTurnStreamEvent::TextReplaced {
                text: String::new(),
            }];
            events.extend(prepare_events_for_stream(AgentTurnStreamEvent::TextDelta {
                text,
            }));
            events
        }
        AgentTurnStreamEvent::ThoughtReplaced { text } if text.len() > MAX_DELTA_CHUNK_BYTES => {
            let mut events = vec![AgentTurnStreamEvent::ThoughtReplaced {
                text: String::new(),
            }];
            events.extend(prepare_events_for_stream(
                AgentTurnStreamEvent::ThoughtDelta { text },
            ));
            events
        }
        AgentTurnStreamEvent::TextDelta { text } if text.len() > MAX_DELTA_CHUNK_BYTES => {
            split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .map(|chunk| AgentTurnStreamEvent::TextDelta { text: chunk })
                .collect()
        }
        AgentTurnStreamEvent::ThoughtDelta { text } if text.len() > MAX_DELTA_CHUNK_BYTES => {
            split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .map(|chunk| AgentTurnStreamEvent::ThoughtDelta { text: chunk })
                .collect()
        }
        AgentTurnStreamEvent::SessionMessageChunk { message_id, text }
            if text.len() > MAX_DELTA_CHUNK_BYTES =>
        {
            split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .map(|chunk| AgentTurnStreamEvent::SessionMessageChunk {
                    message_id: message_id.clone(),
                    text: chunk,
                })
                .collect()
        }
        AgentTurnStreamEvent::SessionMessage {
            message_id,
            sender_session_id,
            recipient_session_id,
            sender_message_id,
            recipient_message_id,
            text: Some(text),
        } if text.len() > MAX_DELTA_CHUNK_BYTES => {
            let mut events = vec![AgentTurnStreamEvent::SessionMessage {
                message_id: message_id.clone(),
                sender_session_id,
                recipient_session_id,
                sender_message_id,
                recipient_message_id,
                text: Some(String::new()),
            }];
            events.extend(prepare_events_for_stream(
                AgentTurnStreamEvent::SessionMessageChunk { message_id, text },
            ));
            events
        }
        AgentTurnStreamEvent::UserMessageChunk { message_id, text }
            if text.len() > MAX_DELTA_CHUNK_BYTES =>
        {
            split_utf8_chunks(&text, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .map(|chunk| AgentTurnStreamEvent::UserMessageChunk {
                    message_id: message_id.clone(),
                    text: chunk,
                })
                .collect()
        }
        AgentTurnStreamEvent::UserMessage { message_id, text }
            if text.len() > MAX_DELTA_CHUNK_BYTES =>
        {
            let mut events = vec![AgentTurnStreamEvent::UserMessage {
                message_id: message_id.clone(),
                text: String::new(),
            }];
            events.extend(prepare_events_for_stream(
                AgentTurnStreamEvent::UserMessageChunk { message_id, text },
            ));
            events
        }
        AgentTurnStreamEvent::SubagentUpdated {
            session_id,
            parent_session_id,
            title,
            description,
            can_cancel,
            state,
            stop_reason,
            error_message,
            background,
            cwd,
            additional_directories,
            meta,
        } if description
            .as_deref()
            .is_some_and(|d| d.len() > MAX_TOOL_FIELD_BYTES)
            || error_message
                .as_deref()
                .is_some_and(|e| e.len() > MAX_TOOL_FIELD_BYTES) =>
        {
            let description = description.map(|d| truncate_utf8(&d, MAX_TOOL_FIELD_BYTES).0);
            let error_message = error_message.map(|e| truncate_utf8(&e, MAX_TOOL_FIELD_BYTES).0);
            vec![AgentTurnStreamEvent::SubagentUpdated {
                session_id,
                parent_session_id,
                title,
                description,
                can_cancel,
                state,
                stop_reason,
                error_message,
                background,
                cwd,
                additional_directories,
                meta,
            }]
        }
        AgentTurnStreamEvent::ToolCall {
            tool_call_id,
            kind,
            title,
            status,
            locations,
            input_summary,
            output_summary,
            diff,
            mut truncated,
            mut original_bytes,
            session_refs,
        } => {
            let mut max_orig = original_bytes.unwrap_or(0);
            let input_summary = input_summary.map(|s| {
                let (t, was, orig) = truncate_utf8(&s, MAX_TOOL_FIELD_BYTES);
                if was {
                    truncated = true;
                    max_orig = max_orig.max(orig as u64);
                }
                t
            });
            let output_summary = output_summary.map(|s| {
                let (t, was, orig) = truncate_utf8(&s, MAX_TOOL_FIELD_BYTES);
                if was {
                    truncated = true;
                    max_orig = max_orig.max(orig as u64);
                }
                t
            });
            let diff = diff.map(|s| {
                let (t, was, orig) = truncate_utf8(&s, MAX_TOOL_FIELD_BYTES);
                if was {
                    truncated = true;
                    max_orig = max_orig.max(orig as u64);
                }
                t
            });
            if truncated && original_bytes.is_none() && max_orig > 0 {
                original_bytes = Some(max_orig);
            }
            vec![AgentTurnStreamEvent::ToolCall {
                tool_call_id,
                kind,
                title,
                status,
                locations,
                input_summary,
                output_summary,
                diff,
                truncated,
                original_bytes,
                session_refs,
            }]
        }
        AgentTurnStreamEvent::TurnCompleted {
            native_session_id,
            stop_reason,
            final_text,
            mut final_text_truncated,
            usage,
            duration_ms,
            refused_actions,
        } => {
            let (ft, was, _) = truncate_utf8(&final_text, MAX_FINAL_TEXT_FRAME_BYTES);
            if was {
                final_text_truncated = true;
            }
            vec![AgentTurnStreamEvent::TurnCompleted {
                native_session_id,
                stop_reason,
                final_text: ft,
                final_text_truncated,
                usage,
                duration_ms,
                refused_actions,
            }]
        }
        other => vec![other],
    }
}

fn is_critical_event(ev: &AgentTurnStreamEvent) -> bool {
    matches!(
        ev,
        AgentTurnStreamEvent::SessionBound { .. }
            | AgentTurnStreamEvent::SubagentLinked { .. }
            | AgentTurnStreamEvent::SubagentUpdated { .. }
            | AgentTurnStreamEvent::PermissionRequested { .. }
            | AgentTurnStreamEvent::PermissionResolved { .. }
            | AgentTurnStreamEvent::TurnCompleted { .. }
    )
}

fn estimate_event_bytes(ev: &AgentTurnStreamEvent) -> usize {
    serde_json::to_vec(ev).map(|v| v.len()).unwrap_or(128) + 64
}

#[derive(Debug, Clone)]
struct LogEntry {
    envelope: AgentTurnStreamEnvelope,
    approx_bytes: usize,
}

#[derive(Debug)]
struct LogState {
    next_seq: u64,
    earliest_seq: u64,
    entries: VecDeque<LogEntry>,
    used_bytes: usize,
    max_bytes: usize,
    max_entries: usize,
    finished: bool,
    cleared: bool,
}

/// Callback invoked when `TurnEventLog` byte size changes (for global Worker budget tracking).
pub type BudgetDeltaCallback = Arc<dyn Fn(isize) + Send + Sync>;

/// Bounded per-turn event log supporting `after_seq` replay, delta coalescing, and non-blocking emits.
pub struct TurnEventLog {
    state: Mutex<LogState>,
    notify: Notify,
    on_bytes_delta: Option<BudgetDeltaCallback>,
    immutable: bool,
}

impl TurnEventLog {
    pub fn new(
        max_bytes: usize,
        max_entries: usize,
        on_bytes_delta: Option<BudgetDeltaCallback>,
    ) -> Arc<Self> {
        Self::build(max_bytes, max_entries, on_bytes_delta, false)
    }

    // v1 cursors must always identify the same output. Critical facts live in the receipt store.
    pub(crate) fn managed(max_bytes: usize, budget: BudgetDeltaCallback) -> Arc<Self> {
        Self::build(max_bytes, DEFAULT_MAX_LOG_ENTRIES, Some(budget), true)
    }

    fn build(
        max_bytes: usize,
        max_entries: usize,
        on_bytes_delta: Option<BudgetDeltaCallback>,
        immutable: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            immutable,
            state: Mutex::new(LogState {
                next_seq: 1,
                earliest_seq: 1,
                entries: VecDeque::with_capacity(64),
                used_bytes: 0,
                max_bytes: max_bytes.max(64 * 1024),
                max_entries: max_entries.max(32),
                finished: false,
                cleared: false,
            }),
            notify: Notify::new(),
            on_bytes_delta,
        })
    }

    pub fn used_bytes(&self) -> usize {
        self.state.lock().unwrap().used_bytes
    }

    pub fn latest_seq(&self) -> u64 {
        self.state.lock().unwrap().next_seq.saturating_sub(1)
    }

    /// Returns `(last_seq, earliest_buffered_seq)` where `earliest_buffered_seq` is `None`
    /// when the ring buffer currently holds no events (empty or evicted).
    pub fn bounds(&self) -> (u64, Option<u64>) {
        let st = self.state.lock().unwrap();
        let last_seq = st.next_seq.saturating_sub(1);
        let earliest = st.entries.front().map(|e| e.envelope.seq);
        (last_seq, earliest)
    }

    /// Returns true if the ring buffer has been explicitly evicted (`clear()`) or all previously
    /// emitted events have been dropped.
    pub fn is_evicted(&self) -> bool {
        let st = self.state.lock().unwrap();
        st.cleared || (st.next_seq > 1 && st.entries.is_empty())
    }

    pub fn is_finished(&self) -> bool {
        self.state.lock().unwrap().finished
    }

    /// Appends an event (applying `48 KiB` budget slicing/truncation, coalescing, and bounded eviction).
    /// Pure in-memory, never blocks on network I/O.
    pub fn push(&self, event: AgentTurnStreamEvent) {
        self.push_scoped(EventScope::default(), event);
    }

    /// Appends an event optionally attributed to an embedded subagent `EventScope`.
    pub fn push_scoped(&self, scope: EventScope, event: AgentTurnStreamEvent) {
        let prepared = prepare_events_for_stream(event);
        let scope_bytes = scope.tool_call_id.as_ref().map_or(0, |s| s.len() + 24)
            + scope.session_id.as_ref().map_or(0, |s| s.len() + 24);
        let total_delta: isize = {
            let mut st = self.state.lock().unwrap();
            if self.immutable && st.finished {
                return;
            }
            let before_bytes = st.used_bytes;

            for ev in prepared {
                let ts = now_unix_ms();
                let approx = estimate_event_bytes(&ev).saturating_add(scope_bytes);

                // Under buffer pressure (> 75% bytes or > 75% entries), coalesce adjacent text/thought deltas at tail.
                let under_pressure = st.used_bytes.saturating_add(approx) > (st.max_bytes * 3) / 4
                    || st.entries.len() + 1 > (st.max_entries * 3) / 4;

                if under_pressure && !self.immutable {
                    if let Some(last) = st.entries.back_mut() {
                        // Never coalesce across parent/subagent scopes (tool call or child session).
                        if last.envelope.scope_tool_call_id == scope.tool_call_id
                            && last.envelope.scope_session_id == scope.session_id
                        {
                            match (&mut last.envelope.event, &ev) {
                                (
                                    AgentTurnStreamEvent::TextDelta { text: prev },
                                    AgentTurnStreamEvent::TextDelta { text: next },
                                ) if prev.len() + next.len() <= MAX_DELTA_CHUNK_BYTES => {
                                    prev.push_str(next);
                                    last.envelope.timestamp_ms = ts;
                                    let added = next.len();
                                    last.approx_bytes = last.approx_bytes.saturating_add(added);
                                    st.used_bytes = st.used_bytes.saturating_add(added);
                                    continue;
                                }
                                (
                                    AgentTurnStreamEvent::ThoughtDelta { text: prev },
                                    AgentTurnStreamEvent::ThoughtDelta { text: next },
                                ) if prev.len() + next.len() <= MAX_DELTA_CHUNK_BYTES => {
                                    prev.push_str(next);
                                    last.envelope.timestamp_ms = ts;
                                    let added = next.len();
                                    last.approx_bytes = last.approx_bytes.saturating_add(added);
                                    st.used_bytes = st.used_bytes.saturating_add(added);
                                    continue;
                                }
                                _ => {}
                            }
                        }
                    }
                }

                let seq = st.next_seq;
                st.next_seq = st.next_seq.saturating_add(1);
                if self.immutable && approx > MAX_EVENT_FRAME_BUDGET {
                    // Escaping or backend metadata can exceed the frame budget even after slicing.
                    st.entries.clear();
                    st.used_bytes = 0;
                    st.earliest_seq = st.next_seq;
                    continue;
                }
                st.used_bytes = st.used_bytes.saturating_add(approx);
                st.entries.push_back(LogEntry {
                    envelope: AgentTurnStreamEnvelope {
                        seq,
                        timestamp_ms: ts,
                        scope_tool_call_id: scope.tool_call_id.clone(),
                        scope_session_id: scope.session_id.clone(),
                        event: ev,
                    },
                    approx_bytes: approx,
                });

                // Evict oldest non-critical events when exceeding byte or entry cap.
                while st.used_bytes > st.max_bytes || st.entries.len() > st.max_entries {
                    let evict_idx = st
                        .entries
                        .iter()
                        .position(|e| self.immutable || !is_critical_event(&e.envelope.event));
                    let Some(idx) = evict_idx else {
                        break;
                    };
                    if let Some(removed) = st.entries.remove(idx) {
                        st.used_bytes = st.used_bytes.saturating_sub(removed.approx_bytes);
                        if removed.envelope.seq >= st.earliest_seq {
                            st.earliest_seq = removed.envelope.seq.saturating_add(1);
                        }
                    } else {
                        break;
                    }
                }
            }

            st.used_bytes as isize - before_bytes as isize
        };

        if total_delta != 0 {
            if let Some(ref cb) = self.on_bytes_delta {
                cb(total_delta);
            }
        }
        self.notify.notify_waiters();
    }

    /// Marks the log as finished (no more events will be appended) and wakes all readers.
    pub fn mark_finished(&self) {
        self.state.lock().unwrap().finished = true;
        self.notify.notify_waiters();
    }

    /// Clears all buffered entries (used when global budget evicts a retained completed turn).
    pub fn clear(&self) -> usize {
        let freed = {
            let mut st = self.state.lock().unwrap();
            let freed = st.used_bytes;
            st.entries.clear();
            st.used_bytes = 0;
            st.earliest_seq = st.next_seq;
            st.cleared = true;
            freed
        };
        if freed > 0 {
            if let Some(ref cb) = self.on_bytes_delta {
                cb(-(freed as isize));
            }
        }
        freed
    }

    /// Reads all buffered events with `seq > after_seq`.
    /// Returns `(truncated_before_seq, events, finished)`.
    /// `truncated_before_seq` is `Some(earliest_seq)` if `after_seq + 1 < earliest_seq` (i.e. gap).
    pub fn read_after(&self, after_seq: u64) -> (Option<u64>, Vec<AgentTurnStreamEnvelope>, bool) {
        let st = self.state.lock().unwrap();
        let truncated = if st.earliest_seq > 1 && after_seq.saturating_add(1) < st.earliest_seq {
            Some(st.earliest_seq)
        } else {
            None
        };
        let events = st
            .entries
            .iter()
            .filter(|e| e.envelope.seq > after_seq)
            .map(|e| e.envelope.clone())
            .collect();
        (truncated, events, st.finished)
    }

    /// A managed log retains a contiguous suffix. Clone only one frame per reader;
    /// an overtaken subscriber must reattach rather than silently skipping output.
    pub(crate) async fn next_output(
        &self,
        after: u64,
    ) -> Result<Option<AgentTurnStreamEnvelope>, ()> {
        self.wait_for_update(after).await;
        let st = self.state.lock().unwrap();
        let offset = after
            .saturating_add(1)
            .checked_sub(st.earliest_seq)
            .ok_or(())?;
        Ok(st.entries.get(offset as usize).map(|e| e.envelope.clone()))
    }

    /// Waits until a new event arrives or the log is marked finished.
    pub async fn wait_for_update(&self, last_seen_seq: u64) {
        loop {
            let notified = self.notify.notified();
            {
                let st = self.state.lock().unwrap();
                if st.finished || st.next_seq.saturating_sub(1) > last_seen_seq {
                    return;
                }
            }
            notified.await;
        }
    }
}

impl Drop for TurnEventLog {
    fn drop(&mut self) {
        let used = self.state.get_mut().map(|s| s.used_bytes).unwrap_or(0);
        if used > 0 {
            if let Some(ref cb) = self.on_bytes_delta {
                cb(-(used as isize));
            }
        }
    }
}

/// Callback invoked when a backend binds a `native_session_id`.
pub type SessionBoundCallback = Arc<dyn Fn(&str) + Send + Sync>;

/// `TurnEventSink` adapter writing directly into a `TurnEventLog` plus an optional
/// `on_session_bound` hook for Cloud metadata write-back.
pub struct TurnEventLogSink {
    log: Arc<TurnEventLog>,
    on_bound: Option<SessionBoundCallback>,
}

impl TurnEventLogSink {
    pub fn new(log: Arc<TurnEventLog>, on_bound: Option<SessionBoundCallback>) -> Arc<Self> {
        Arc::new(Self { log, on_bound })
    }
}

#[async_trait]
impl TurnEventSink for TurnEventLogSink {
    async fn emit(&self, event: AgentTurnStreamEvent) {
        self.log.push(event);
    }

    async fn emit_scoped(&self, scope: EventScope, event: AgentTurnStreamEvent) {
        self.log.push_scoped(scope, event);
    }

    fn on_session_bound(&self, native_session_id: &str) {
        if let Some(ref cb) = self.on_bound {
            cb(native_session_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_proto::methods::AgentHarnessCapabilities;

    #[test]
    fn utf8_chunk_splitting_and_truncation_preserve_char_boundaries() {
        // 3-byte CJK chars
        let s = "中".repeat(15_000); // 45,000 bytes > 32 KiB
        let chunks = split_utf8_chunks(&s, MAX_DELTA_CHUNK_BYTES);
        assert!(chunks.len() >= 2);
        for c in &chunks {
            assert!(c.len() <= MAX_DELTA_CHUNK_BYTES);
        }
        assert_eq!(chunks.concat(), s);

        let (trunc, was, orig) = truncate_utf8(&s, MAX_TOOL_FIELD_BYTES);
        assert!(was);
        assert_eq!(orig, 45_000);
        assert!(trunc.len() <= MAX_TOOL_FIELD_BYTES);
        assert!(s.starts_with(&trunc));
    }

    #[test]
    fn terminal_snapshots_split_into_independently_decodable_chunks() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let bytes = vec![0xff; 83000];
        let chunks = prepare_events_for_stream(AgentTurnStreamEvent::TerminalOutputChunk {
            terminal_id: "term".into(),
            data: STANDARD.encode(&bytes),
            replace: true,
        });
        let mut output = Vec::new();
        for (i, chunk) in chunks.iter().enumerate() {
            assert!(estimate_event_bytes(chunk) < MAX_EVENT_FRAME_BUDGET);
            let AgentTurnStreamEvent::TerminalOutputChunk { data, replace, .. } = chunk else {
                panic!()
            };
            assert_eq!(*replace, i == 0);
            output.extend(STANDARD.decode(data).unwrap());
        }
        assert_eq!(output, bytes);
    }

    #[tokio::test]
    async fn managed_output_is_immutable_and_eviction_never_hides_a_gap() {
        let log = TurnEventLog::managed(64 * 1024, Arc::new(|_| {}));
        for _ in 0..52 {
            log.push(AgentTurnStreamEvent::TextDelta {
                text: "a".repeat(1024),
            });
        }
        let last = log.latest_seq();
        let before = log.next_output(last - 1).await.unwrap().unwrap();
        log.push(AgentTurnStreamEvent::TextDelta { text: "b".into() });
        assert_eq!(log.next_output(last - 1).await.unwrap(), Some(before));
        assert_eq!(log.latest_seq(), last + 1);
        for _ in 0..64 {
            log.push(AgentTurnStreamEvent::Warning {
                message: "x".repeat(2048),
            });
        }
        let done = log.latest_seq();
        log.mark_finished();
        log.push(AgentTurnStreamEvent::Warning {
            message: "late".into(),
        });
        let (last, first) = log.bounds();
        assert_eq!(last, done);
        let first = first.unwrap();
        assert!(first > 1);
        assert!(log.next_output(first - 2).await.is_err());
        assert_eq!(
            log.next_output(first - 1).await.unwrap().unwrap().seq,
            first
        );
        assert!(log.next_output(last).await.unwrap().is_none());
        log.clear();
        assert!(log.next_output(last - 1).await.is_err());
    }

    #[test]
    fn event_log_coalesces_deltas_and_preserves_critical_events_on_overflow() {
        let log = TurnEventLog::new(64 * 1024, 64, None);
        log.push(AgentTurnStreamEvent::SessionBound {
            native_session_id: "ns-1".into(),
            capabilities: AgentHarnessCapabilities::default(),
            models: None,
            modes: None,
            config_options: vec![],
            available_commands: vec![],
        });

        // Push many large warnings to trigger eviction past max_bytes/max_entries
        for i in 0..80 {
            log.push(AgentTurnStreamEvent::Warning {
                message: format!("warn-{i}-{}", "x".repeat(2000)),
            });
        }

        let (truncated, events, _) = log.read_after(0);
        assert!(
            truncated.is_some(),
            "overflow must report dropped_before_seq"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e.event, AgentTurnStreamEvent::SessionBound { .. })),
            "SessionBound must never be evicted"
        );
    }

    #[test]
    fn prepare_events_truncates_oversized_tool_call_and_final_text() {
        let huge = "a".repeat(20_000);
        let prepared = prepare_events_for_stream(AgentTurnStreamEvent::ToolCall {
            tool_call_id: "tc1".into(),
            kind: Some("execute".into()),
            title: "run".into(),
            status: "completed".into(),
            locations: vec![],
            input_summary: Some(huge.clone()),
            output_summary: Some(huge.clone()),
            diff: Some(huge),
            truncated: false,
            original_bytes: None,
            session_refs: vec![],
        });
        assert_eq!(prepared.len(), 1);
        match &prepared[0] {
            AgentTurnStreamEvent::ToolCall {
                input_summary,
                output_summary,
                diff,
                truncated,
                original_bytes,
                ..
            } => {
                assert!(*truncated);
                assert_eq!(*original_bytes, Some(20_000));
                assert!(input_summary.as_ref().unwrap().len() <= MAX_TOOL_FIELD_BYTES);
                assert!(output_summary.as_ref().unwrap().len() <= MAX_TOOL_FIELD_BYTES);
                assert!(diff.as_ref().unwrap().len() <= MAX_TOOL_FIELD_BYTES);
            }
            _ => panic!("expected ToolCall"),
        }

        let huge_final = "b".repeat(40_000);
        let completed = prepare_events_for_stream(AgentTurnStreamEvent::TurnCompleted {
            native_session_id: Some("s1".into()),
            stop_reason: "end_turn".into(),
            final_text: huge_final,
            final_text_truncated: false,
            usage: None,
            duration_ms: 10,
            refused_actions: vec![],
        });
        match &completed[0] {
            AgentTurnStreamEvent::TurnCompleted {
                final_text,
                final_text_truncated,
                ..
            } => {
                assert!(*final_text_truncated);
                assert!(final_text.len() <= MAX_FINAL_TEXT_FRAME_BYTES);
            }
            _ => panic!("expected TurnCompleted"),
        }
    }

    #[test]
    fn event_log_bounds_and_eviction_tracking() {
        let log = TurnEventLog::new(64 * 1024, 64, None);
        assert_eq!(log.bounds(), (0, None));
        assert!(!log.is_evicted());

        log.push(AgentTurnStreamEvent::TextDelta {
            text: "hello".into(),
        });
        log.push(AgentTurnStreamEvent::TextDelta {
            text: " world".into(),
        });
        assert_eq!(log.bounds(), (2, Some(1)));
        assert!(!log.is_evicted());

        let freed = log.clear();
        assert!(freed > 0);
        assert_eq!(log.bounds(), (2, None));
        assert!(log.is_evicted());
    }

    #[test]
    fn event_log_never_coalesces_deltas_across_different_scopes() {
        let log = TurnEventLog::new(64 * 1024, 32, None);
        // Fill past 75% of max_entries (24+) to enter pressure/coalescing mode
        for i in 0..25 {
            log.push(AgentTurnStreamEvent::Warning {
                message: format!("fill-{i}"),
            });
        }
        log.push_scoped(
            EventScope::default(),
            AgentTurnStreamEvent::TextDelta {
                text: "parent-".into(),
            },
        );
        log.push_scoped(
            EventScope {
                tool_call_id: Some("tc_a".into()),
                session_id: None,
            },
            AgentTurnStreamEvent::TextDelta { text: "a1-".into() },
        );
        log.push_scoped(
            EventScope {
                tool_call_id: Some("tc_a".into()),
                session_id: None,
            },
            AgentTurnStreamEvent::TextDelta { text: "a2".into() },
        );
        log.push_scoped(
            EventScope {
                tool_call_id: Some("tc_b".into()),
                session_id: None,
            },
            AgentTurnStreamEvent::TextDelta { text: "b1".into() },
        );
        log.push_scoped(
            EventScope {
                tool_call_id: None,
                session_id: Some("child_1".into()),
            },
            AgentTurnStreamEvent::TextDelta { text: "c1-".into() },
        );
        log.push_scoped(
            EventScope {
                tool_call_id: None,
                session_id: Some("child_2".into()),
            },
            AgentTurnStreamEvent::TextDelta { text: "c2".into() },
        );

        let (_, events, _) = log.read_after(25);
        assert_eq!(events.len(), 5);
        assert_eq!(events[0].scope_tool_call_id, None);
        assert_eq!(events[0].scope_session_id, None);
        assert_eq!(
            events[0].event,
            AgentTurnStreamEvent::TextDelta {
                text: "parent-".into()
            }
        );
        assert_eq!(events[1].scope_tool_call_id.as_deref(), Some("tc_a"));
        assert_eq!(
            events[1].event,
            AgentTurnStreamEvent::TextDelta {
                text: "a1-a2".into()
            }
        );
        assert_eq!(events[2].scope_tool_call_id.as_deref(), Some("tc_b"));
        assert_eq!(
            events[2].event,
            AgentTurnStreamEvent::TextDelta { text: "b1".into() }
        );
        assert_eq!(events[3].scope_session_id.as_deref(), Some("child_1"));
        assert_eq!(events[4].scope_session_id.as_deref(), Some("child_2"));
    }

    #[test]
    fn subagent_updated_is_preserved_and_large_session_messages_are_split() {
        let log = TurnEventLog::new(64 * 1024, 64, None);
        log.push(AgentTurnStreamEvent::SubagentUpdated {
            session_id: "child_1".into(),
            parent_session_id: "root_1".into(),
            title: Some("Explorer".into()),
            description: Some("d".repeat(20_000)),
            can_cancel: true,
            state: Some("running".into()),
            stop_reason: None,
            error_message: None,
            background: None,
            cwd: Some("/repo".into()),
            additional_directories: None,
            meta: None,
        });
        for i in 0..80 {
            log.push(AgentTurnStreamEvent::Warning {
                message: format!("noise-{i}-{}", "x".repeat(2000)),
            });
        }
        let (_, events, _) = log.read_after(0);
        let kept = events
            .iter()
            .find_map(|e| match &e.event {
                AgentTurnStreamEvent::SubagentUpdated { description, .. } => description.as_ref(),
                _ => None,
            })
            .expect("SubagentUpdated must survive eviction");
        assert!(kept.len() <= MAX_TOOL_FIELD_BYTES);

        let huge_msg = "m".repeat(70_000);
        let split = prepare_events_for_stream(AgentTurnStreamEvent::SessionMessage {
            message_id: "msg_1".into(),
            sender_session_id: Some("root_1".into()),
            recipient_session_id: Some("child_1".into()),
            sender_message_id: None,
            recipient_message_id: None,
            text: Some(huge_msg.clone()),
        });
        assert!(split.len() >= 3);
        assert!(matches!(
            &split[0],
            AgentTurnStreamEvent::SessionMessage { text: Some(t), .. } if t.is_empty()
        ));
        let reassembled: String = split[1..]
            .iter()
            .filter_map(|e| match e {
                AgentTurnStreamEvent::SessionMessageChunk { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(reassembled, huge_msg);
        for ev in &split {
            assert!(estimate_event_bytes(ev) < MAX_EVENT_FRAME_BUDGET);
        }
    }
}
