//! Framed readers never own execution. Only the durable domain cursor orders control facts;
//! notifications coalesce and are just a prompt to read another committed batch.
use super::*;
use crate::harness::event_log::TurnEventLog;
use crate::local_sessions::exec::{lease_ended, Worker};
use crate::local_sessions::LocalSessionStore;
use crate::session::SessionHandle;
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind, MAX_STREAM_FRAME_LEN};
use sheepcote_proto::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

pub(super) const HISTORY: u64 = 4096;
const BATCH: usize = 32;
type StreamResult = Result<(), (ErrorKind, &'static str)>;
const GAP: (ErrorKind, &str) = (ErrorKind::Conflict, "cursor_gap");
const STORAGE: (ErrorKind, &str) = (ErrorKind::Unavailable, "storage_unavailable");

struct Stream {
    session: SessionHandle,
    channel: u32,
    stall: Duration,
}

impl Stream {
    fn open<F>(worker: &Worker<'_>, lease: &Lease, pump: impl FnOnce(Self) -> F) -> Result<u32>
    where
        F: std::future::Future<Output = StreamResult> + Send + 'static,
    {
        let session = worker
            .session
            .ok_or_else(|| fail(Reason::Unsupported))?
            .clone();
        let channel = session.alloc_channel();
        let mut inbound = session.register_channel(channel, 1);
        let expiry = lease.expiry.subscribe();
        let reader = pump(Self {
            session: session.clone(),
            channel,
            stall: Duration::from_secs(worker.config.agent_attach_stall_timeout_s.max(1)),
        });
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = lease_ended(expiry) => Err((ErrorKind::Conflict, "stale_control")),
                frame = inbound.recv() => match frame {
                    Some(f) if f.kind != FrameKind::Close => Err((ErrorKind::Forbidden, "access_denied")),
                    _ => Ok(()),
                },
                result = reader => result,
            };
            session.unregister_channel(channel);
            // Successful sends already passed the credit gate; discard any revoked frame.
            session.scheduler().remove_channel(channel);
            let payload = result.err().map(|(kind, reason)| ClosePayload {
                code: Some(kind.rpc_code()),
                reason: Some(reason.into()),
                ..Default::default()
            });
            session.send_close(channel, payload.as_ref());
        });
        Ok(channel)
    }

    async fn send(&self, event: &impl Serialize) -> StreamResult {
        let bytes = serde_json::to_vec(event).map_err(|_| STORAGE)?;
        if bytes.len() > MAX_STREAM_FRAME_LEN {
            return Err(GAP);
        }
        let send = self
            .session
            .scheduler()
            .enqueue_and_wait(Frame::data(self.channel, bytes));
        if !matches!(tokio::time::timeout(self.stall, send).await, Ok(true)) {
            return Err((ErrorKind::QuotaExceeded, "slow_consumer"));
        }
        Ok(())
    }
}

fn counter(value: &ExecCounter) -> Result<u64> {
    value.as_str().parse().map_err(|_| fail(Reason::CursorGap))
}

// Read the high watermark and payloads from the same snapshot. Never hold a transaction
// across credit waits, or silently jump a hole if retention overtakes a slow subscriber.
pub(super) fn batch(
    tx: redb::ReadTransaction,
    key: Domain,
    after: u64,
    profiles: Option<&[String]>,
) -> Result<Option<Vec<ExecControlPayload>>> {
    let last = tx.open_table(CURSORS)?.get(key)?.map_or(0, |v| v.value());
    if after > last || last - after > HISTORY {
        return Ok(None);
    }
    let events = tx.open_table(EVENTS)?;
    let records = profiles.map(|_| tx.open_table(OPERATIONS)).transpose()?;
    let mut result = Vec::new();
    for cursor in (after..last).take(BATCH) {
        let Some(bytes) = events.get((key.0, key.1, cursor + 1))? else {
            return Ok(None);
        };
        let payload = serde_json::from_slice(bytes.value())?;
        if let Some(records) = &records {
            // A domain cursor must stay contiguous: never silently skip a forbidden event.
            let start = match &payload {
                ExecControlPayload::PermissionChanged(p) => &p.start_id,
                ExecControlPayload::ExecutionChanged(s)
                | ExecControlPayload::ExecutionReleased(s)
                | ExecControlPayload::TurnFinished(s) => &s.start_id,
            };
            let Some(record) = records.get((key.0, key.1, start.as_str()))? else {
                return Ok(None);
            };
            Record::decode(record.value())?
                .visibility
                .authorize(profiles)?;
        }
        result.push(payload);
    }
    Ok(Some(result))
}

pub(in crate::local_sessions::exec) fn watch(
    store: &LocalSessionStore,
    db: &Database,
    worker: &Worker<'_>,
    lease: &Lease,
    query: ExecWatchParams,
) -> Result<Value> {
    let mut cursor = counter(&query.after_cursor)?;
    let domain_id = query.scope.domain_id;
    let worker_store_id = query.scope.worker_store_id;
    let owner = lease.owner.clone();
    let mut changes = lease.changes.subscribe();
    let profiles = crate::local_sessions::exec::profile_filter(worker.ctx).map(<[_]>::to_vec);
    let mut events = batch(
        db.begin_read()?,
        (&owner, domain_id.as_str()),
        cursor,
        profiles.as_deref(),
    )?
    .ok_or_else(|| fail(Reason::CursorGap))?;
    let store = store.downgrade();
    let channel = Stream::open(worker, lease, move |stream| async move {
        loop {
            let full = events.len() == BATCH;
            for event in events {
                cursor += 1;
                stream
                    .send(&ExecControlEvent {
                        worker_store_id: worker_store_id.clone(),
                        domain_id: domain_id.clone(),
                        cursor: cursor.into(),
                        event,
                    })
                    .await?;
            }
            if !full {
                changes
                    .changed()
                    .await
                    .map_err(|_| (ErrorKind::Conflict, "stale_control"))?;
            }
            let store = store.clone();
            let key = (owner.clone(), domain_id.clone());
            let allowed = profiles.clone();
            events = tokio::task::spawn_blocking(move || -> Result<_> {
                let store = store
                    .upgrade()
                    .ok_or_else(|| fail(Reason::StorageUnavailable))?;
                let tx = store
                    .inner
                    .lock()
                    .unwrap()
                    .db
                    .as_ref()
                    .ok_or_else(|| fail(Reason::StorageUnavailable))?
                    .begin_read()?;
                batch(tx, (&key.0, key.1.as_str()), cursor, allowed.as_deref())
            })
            .await
            .map_err(|_| STORAGE)?
            .map_err(|e| {
                if e.downcast_ref::<sheepcote_proto::RpcError>()
                    .is_some_and(|err| err.kind() == ErrorKind::Forbidden)
                {
                    (ErrorKind::Forbidden, "access_denied")
                } else {
                    STORAGE
                }
            })?
            .ok_or(GAP)?;
        }
    })?;
    Ok(json!(ExecWatchResult { channel }))
}

impl Worker<'_> {
    fn output(&self, state: &ExecExecution) -> Result<Option<Arc<TurnEventLog>>> {
        let Some(manager) = self.harness else {
            return Ok(None);
        };
        manager
            .execution_output(state.turn_id.as_str(), &self.ctx.principal)
            .map_err(fail)
    }

    pub(in crate::local_sessions::exec) fn refresh_output_seq(
        &self,
        state: &mut ExecExecution,
    ) -> Result<()> {
        if let Some(log) = self.output(state)? {
            state.last_seq = log.latest_seq().into();
        }
        Ok(())
    }
}

impl Record {
    pub(super) fn output_state(&self) -> Result<(&ExecExecution, bool)> {
        let Receipt::Accepted {
            execution: Some(state),
            ..
        } = &self.receipt
        else {
            return Err(fail(Reason::NotFound));
        };
        // A crash can lose output beyond the last durable control fact, even at an equal cursor.
        let tail_unknown = match state.stop_reason {
            None => state.phase == ExecPhase::Unknown,
            Some(ExecStopReason::Interrupted) => {
                !self.before_spawn && !self.interrupted_with_final_seq
            }
            _ => false,
        };
        Ok((state, tail_unknown))
    }
}

pub(in crate::local_sessions::exec) fn output_attach(
    db: &Database,
    worker: &Worker<'_>,
    lease: &Lease,
    query: ExecOutputAttachParams,
) -> Result<Value> {
    let key = (lease.owner.as_str(), query.scope.domain_id.as_str());
    let record =
        load(&db.begin_write()?, key, &query.start_id)?.ok_or_else(|| fail(Reason::NotFound))?;
    record
        .visibility
        .authorize(crate::local_sessions::exec::profile_filter(worker.ctx))?;
    let (state, tail_unknown) = record.output_state()?;
    let log = worker.output(state)?;
    let (last, first) = match &log {
        Some(log) => log.bounds(),
        None => (counter(&state.last_seq)?, None),
    };
    let after = counter(&query.after_seq)?;
    if after > last {
        return Err(fail(Reason::CursorGap));
    }
    let earliest = first.unwrap_or_else(|| last.saturating_add(1));
    let truncated = after.saturating_add(1) < earliest || (log.is_none() && tail_unknown);
    let channel = Stream::open(worker, lease, move |stream| async move {
        let Some(log) = log else { return Ok(()) };
        let mut cursor = after.max(earliest - 1);
        while let Some(envelope) = log.next_output(cursor).await.map_err(|_| GAP)? {
            cursor = envelope.seq;
            stream
                .send(&ExecOutputFrame {
                    seq: cursor.into(),
                    timestamp_ms: envelope.timestamp_ms,
                    scope_session_id: envelope.scope_session_id,
                    scope_tool_call_id: envelope.scope_tool_call_id,
                    event: envelope.event,
                })
                .await?;
        }
        Ok(())
    })?;
    Ok(json!(ExecOutputAttachResult {
        channel,
        earliest_seq: earliest.into(),
        last_seq: last.into(),
        truncated,
    }))
}
