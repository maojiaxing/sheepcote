//! Runtime handles are keyed like the durable receipts, never by a caller-supplied ID alone.
use super::*;
use crate::harness::acp::codec::AcpConn;
use crate::harness::event_log::TurnEventLog;
use crate::harness::manager::{HarnessManager, Reservation};
use crate::harness::now_unix_ms;
use crate::local_sessions::{exec::Control, LocalSessionStore};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PidSpace {
    boot: ExecId,
    namespace: u64,
}

impl PidSpace {
    #[cfg(target_os = "linux")]
    pub(super) fn current() -> Option<Self> {
        use std::{fs, os::unix::fs::MetadataExt};
        let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
        Some(Self {
            boot: ExecId::try_from(boot.trim().to_owned()).ok()?,
            namespace: fs::metadata("/proc/self/ns/pid").ok()?.ino(),
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn current() -> Option<Self> {
        None
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct ProcessGroup {
    space: PidSpace,
    id: i32,
}

type Key = (String, String, ExecId);
pub(in crate::local_sessions::exec) type Runs = HashMap<Key, Active>;

pub(in crate::local_sessions::exec) struct Active {
    _reservation: Reservation,
    cancel: CancellationToken,
    connection: Weak<AcpConn>,
    recovered_space: Option<PidSpace>,
    pub(in crate::local_sessions::exec) output: Weak<TurnEventLog>,
    waiting: HashMap<ExecId, (Instant, oneshot::Sender<bool>)>,
}

impl Active {
    pub(in crate::local_sessions::exec) fn new(
        reservation: Reservation,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            _reservation: reservation,
            cancel,
            connection: Weak::new(),
            recovered_space: None,
            output: Weak::new(),
            waiting: HashMap::new(),
        }
    }

    pub(super) fn orphan_exited(&self, groups: &[Option<ProcessGroup>]) -> bool {
        self.recovered_space
            .as_ref()
            .is_some_and(|space| space.groups_exited(groups))
    }

    pub(super) fn last_seq(&self) -> Option<ExecCounter> {
        self.output.upgrade().map(|log| log.latest_seq().into())
    }
}

impl PidSpace {
    // No signals: a recycled ID, missing registration or EPERM keeps the claim held.
    pub(super) fn groups_exited(&self, groups: &[Option<ProcessGroup>]) -> bool {
        #[cfg(target_os = "linux")]
        {
            use nix::{errno::Errno, sys::signal::killpg, unistd::Pid};
            !groups.is_empty()
                && groups.iter().all(|group| {
                    group.as_ref().is_some_and(|g| {
                        g.id > 1
                            && self == &g.space
                            && killpg(Pid::from_raw(g.id), None) == Err(Errno::ESRCH)
                    })
                })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = groups;
            false
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Tool {
    call: String,
    params: String,
    permission_id: ExecId,
    #[serde(default)]
    received_seq: u64,
    revision: u64,
    allowed: bool,
    entered: bool,
}

#[derive(Clone)]
pub(crate) struct Execution {
    store: LocalSessionStore,
    pub(in crate::local_sessions::exec) key: Key,
    domain: ExecId,
    generation: ExecCounter,
    turn: ExecId,
    pub(crate) cancel: CancellationToken,
}

impl LocalSessionStore {
    pub(crate) async fn pending_exec_approvals(&self) -> u32 {
        // The store lock also spans durable commits; never wait for it on a Tokio worker.
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let inner = store.inner.lock().unwrap();
            inner
                .control
                .active
                .values()
                .flat_map(|run| run.waiting.values())
                .filter(|(_, reply)| !reply.is_closed())
                .count() as u32
        })
        .await
        .expect("execution status task failed")
    }

    pub(crate) fn restore_reservations(&self, harness: &HarnessManager) -> Result<()> {
        let space = PidSpace::current();
        let mut inner = self.inner.lock().unwrap();
        let Some(db) = &inner.db else {
            return Ok(());
        };
        let tx = db.begin_write()?;
        let mut active = Runs::new();
        for entry in tx.open_table(CLAIMS)?.iter()? {
            let (claimed_session, claim) = entry?;
            let (owner, domain, id) = claim.value();
            let id = ExecId::try_from(id.to_owned()).map_err(anyhow::Error::msg)?;
            let key = (owner, domain);
            let record = load(&tx, key, &id)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
            let Receipt::Accepted { value, .. } = record.receipt else {
                return Err(fail(Reason::ExecutionUnknown));
            };
            if value.start_id != id || value.binding.session_id.as_str() != claimed_session.value()
            {
                return Err(fail(Reason::BindingConflict));
            }
            let session = Session::find(&tx, key, &value.binding)?
                .ok_or_else(|| fail(Reason::BindingConflict))?;
            let scope = (value.effective_access != AgentAccessLevel::ReadOnly)
                .then(|| session.write_scope.unwrap_or_else(WriteScope::all));
            let permit = harness.reserve_execution(scope, true).map_err(fail)?;
            let mut restored = Active::new(permit, CancellationToken::new());
            restored.recovered_space = space.clone();
            active.insert((owner.to_owned(), domain.to_owned(), id), restored);
        }
        drop(tx);
        if !active.is_empty() {
            tracing::warn!(
                exec_recovered_unknown = active.len(),
                "retained unproven execution reservations"
            );
        }
        inner.control.active = active;
        Ok(())
    }

    pub(crate) fn stop_executions(&self, force: bool) {
        let mut inner = self.inner.lock().unwrap();
        inner.control.session_mcp.clear();
        for active in inner.control.active.values() {
            active.cancel.cancel();
            if force {
                if let Some(conn) = active.connection.upgrade() {
                    conn.force_kill_process_group_sync();
                }
            }
        }
    }
}

impl Execution {
    pub(in crate::local_sessions::exec) fn new(
        store: LocalSessionStore,
        owner: &str,
        p: &ExecStartParams,
        turn: ExecId,
    ) -> Self {
        let domain = p.scope.domain_id.clone();
        Self {
            store,
            key: (owner.into(), domain.as_str().into(), p.operation_id.clone()),
            domain,
            generation: p.scope.control_generation.clone(),
            turn,
            cancel: CancellationToken::new(),
        }
    }

    fn scope(&self) -> Domain<'_> {
        (&self.key.0, &self.key.1)
    }

    fn authorized(&self, control: &Control) -> bool {
        !self.cancel.is_cancelled()
            && control.active.contains_key(&self.key)
            && control.leases.get(&self.domain).is_some_and(|l| {
                l.owner == self.key.0
                    && l.expires > Instant::now()
                    && l.generation == self.generation
            })
    }

    async fn transaction<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Self, &WriteTransaction, &mut Control) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let run = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut inner = run.store.inner.lock().unwrap();
            let crate::local_sessions::LocalSessionStoreInner { db, control, .. } = &mut *inner;
            let tx = db
                .as_ref()
                .ok_or_else(|| fail(Reason::StorageUnavailable))?
                .begin_write()?;
            let value = f(&run, &tx, control)?;
            tx.commit()?;
            if let Some(lease) = control.leases.get(&run.domain) {
                lease.changes.send_replace(());
            }
            Ok(value)
        })
        .await?
    }

    fn change(
        &self,
        tx: &WriteTransaction,
        control: &Control,
        update: impl FnOnce(&mut ExecExecution),
    ) -> Result<bool> {
        let lease = control
            .leases
            .get(&self.domain)
            .map(|l| (l, Instant::now()));
        transition(
            tx,
            self.scope(),
            &self.key.2,
            lease,
            control.active.get(&self.key),
            update,
        )
    }

    pub(crate) async fn begin_spawn(&self) -> bool {
        self.transaction(|run, tx, control| {
            if !run.authorized(control) {
                return Ok(false);
            }
            let mut record =
                load(tx, run.scope(), &run.key.2)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
            let Receipt::Accepted {
                execution: Some(state),
                ..
            } = &record.receipt
            else {
                return Ok(false);
            };
            if state.turn_id != run.turn
                || state.phase != ExecPhase::Preparing
                || state.cancel_requested
                || state.released
            {
                return Ok(false);
            }
            // Record every attempt (including protocol fallback) before crossing the spawn boundary.
            record.before_spawn = false;
            record.groups.push(None);
            save(tx, run.scope(), &run.key.2, &record)?;
            Ok(true)
        })
        .await
        .unwrap_or(false)
    }

    pub(crate) fn track(&self, conn: &Arc<AcpConn>) -> Result<()> {
        let pid = conn.child_pid().and_then(|pid| i32::try_from(pid).ok());
        let group = PidSpace::current()
            .zip(pid)
            .map(|(space, id)| ProcessGroup { space, id });
        let mut inner = self.store.inner.lock().unwrap();
        let active = inner
            .control
            .active
            .get_mut(&self.key)
            .ok_or_else(|| fail(Reason::ExecutionUnknown))?;
        active.connection = Arc::downgrade(conn);
        let tx = inner
            .db
            .as_ref()
            .ok_or_else(|| fail(Reason::StorageUnavailable))?
            .begin_write()?;
        let mut record =
            load(&tx, self.scope(), &self.key.2)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
        let slot = record
            .groups
            .last_mut()
            .filter(|s| s.is_none())
            .ok_or_else(|| fail(Reason::ExecutionUnknown))?;
        *slot = group;
        save(&tx, self.scope(), &self.key.2, &record)?;
        tx.commit()?;
        Ok(())
    }

    /// Each external action enters through the same lock as cancel, handoff and approval.
    pub(crate) async fn enter(&self, method: &str, params: &Value) -> bool {
        let prompt = method == "session/prompt";
        let mcp = params["mcpServers"]
            .as_array()
            .is_some_and(|s| !s.is_empty());
        self.transaction(move |run, tx, control| {
            if !run.authorized(control) {
                return Ok(false);
            }
            if prompt {
                return run.change(tx, control, |s| {
                    s.phase = ExecPhase::Invoking;
                    s.effects = ExecEffects::Unknown;
                });
            }
            let record =
                load(tx, run.scope(), &run.key.2)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
            let allowed = matches!(record.receipt, Receipt::Accepted { execution: Some(s), .. }
                if !s.cancel_requested && !s.released
                    && !matches!(s.phase, ExecPhase::Finished | ExecPhase::Unknown));
            if allowed && mcp {
                // A server may start before the ACP session is bound, even without a prompt.
                run.change(tx, control, |s| s.effects = ExecEffects::Unknown)?;
            }
            Ok(allowed)
        })
        .await
        .unwrap_or(false)
    }

    pub(crate) async fn register_tool(
        &self,
        prompt: &crate::harness::PermissionPrompt,
    ) -> Option<Tool> {
        let id = prompt.tool_call_id.as_deref().filter(|s| !s.is_empty())?;
        let call = digest(
            "tool",
            &(&prompt.scope_session_id, &prompt.scope_tool_call_id, id),
        )
        .ok()?;
        let params = prompt.params_digest.clone();
        let received_seq = prompt.received_seq;
        self.transaction(move |run, tx, control| {
            if !run.authorized(control) {return Ok(None);}
            let key = run.scope();
            let mut record = load(tx,key,&run.key.2)?.ok_or_else(||fail(Reason::ExecutionUnknown))?;
            if !matches!(&record.receipt,Receipt::Accepted {execution:Some(s),..} if s.turn_id == run.turn && !s.cancel_requested && matches!(s.phase,ExecPhase::Invoking | ExecPhase::Running | ExecPhase::WaitingPermission)) {return Ok(None);}
            let mut revision = 1;
            if let Some(old) = record.tools.get(&call) {
                // The transaction lock orders handlers, not the ACP requests they carry.
                if old.entered || received_seq <= old.received_seq {return Ok(None);}
                revision = old.revision.checked_add(1).ok_or_else(||fail(Reason::PermissionStale))?;
                let old_id = old.permission_id.clone();
                let live = control.active.get_mut(&run.key).unwrap();
                resolve(tx,key,&mut record,&old_id,ExecPermissionState::Revoked,Some(live))?;
                live.waiting.remove(&old_id);
            }
            let tool = Tool {call:call.clone(),params,permission_id:new_exec_id(),received_seq,revision,allowed:false,entered:false};
            record.tools.insert(call,tool.clone());
            save(tx,key,&run.key.2,&record)?;
            Ok(Some(tool))
        }).await.ok().flatten()
    }

    pub(crate) async fn allow_tool(&self, tool: Tool, auto: bool) -> bool {
        self.transaction(move |run, tx, control| {
            if !run.authorized(control) {
                return Ok(false);
            }
            let mut record =
                load(tx, run.scope(), &run.key.2)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
            let Some(current) = record.tools.get_mut(&tool.call) else {
                return Ok(false);
            };
            if current.permission_id != tool.permission_id
                || current.params != tool.params
                || current.entered
                || !(auto || current.allowed)
            {
                return Ok(false);
            }
            let Receipt::Accepted {
                execution: Some(s), ..
            } = &mut record.receipt
            else {
                return Ok(false);
            };
            if s.turn_id != run.turn
                || s.cancel_requested
                || !matches!(
                    s.phase,
                    ExecPhase::Invoking | ExecPhase::Running | ExecPhase::WaitingPermission
                )
            {
                return Ok(false);
            }
            current.entered = true;
            s.effects = ExecEffects::Unknown;
            save(tx, run.scope(), &run.key.2, &record)?;
            Ok(true)
        })
        .await
        .unwrap_or(false)
    }

    pub(crate) async fn bind(&self, native: String) -> Result<()> {
        self.transaction(move |run, tx, _| {
            let record =
                load(tx, run.scope(), &run.key.2)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
            let Receipt::Accepted {
                value,
                execution: Some(state),
                ..
            } = record.receipt
            else {
                return Err(fail(Reason::ExecutionUnknown));
            };
            if state.phase != ExecPhase::Preparing || state.turn_id != run.turn {
                return Err(fail(Reason::BindingConflict));
            }
            let mut session = Session::find(tx, run.scope(), &value.binding)?
                .ok_or_else(|| fail(Reason::BindingConflict))?;
            session.bind_native(tx, native)
        })
        .await
    }

    pub(crate) async fn running(&self, acknowledged: bool) -> Result<()> {
        self.transaction(move |run, tx, control| {
            run.change(tx, control, |s| {
                if s.phase == ExecPhase::Invoking {
                    s.phase = ExecPhase::Running;
                }
                if acknowledged {
                    s.input_ack = Some(true);
                }
            })?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn request_stop(&self, reason: ExecCancelReason) {
        let _ = self
            .transaction(move |run, tx, control| {
                run.change(tx, control, |s| {
                    if !s.cancel_requested {
                        s.cancel_requested = true;
                        s.cancel_reason = Some(reason);
                    }
                })
            })
            .await;
        self.cancel.cancel();
    }

    pub(crate) async fn finish(
        &self,
        reason: ExecStopReason,
        usage: Option<ExecUsage>,
        seq: u64,
        confirmed: bool,
    ) -> Result<bool> {
        self.transaction(move |run, tx, control| {
            let tool_entered = load(tx, run.scope(), &run.key.2)?
                .is_some_and(|r| r.tools.values().any(|t| t.entered));
            run.change(tx, control, |s| {
                s.phase = ExecPhase::Finished;
                s.stop_reason = Some(
                    if reason == ExecStopReason::Cancelled
                        && s.cancel_reason == Some(ExecCancelReason::Superseded)
                    {
                        ExecStopReason::Superseded
                    } else {
                        reason
                    },
                );
                s.usage = usage;
                s.last_seq = seq.into();
                // A cancelled tool may have written before it stopped. Never acknowledge its effects as settled.
                if confirmed && (reason == ExecStopReason::Completed || !tool_entered) {
                    s.effects = ExecEffects::Confirmed;
                }
            })
        })
        .await
    }

    pub(crate) async fn settle(&self, exited: bool) -> Result<()> {
        let run = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut inner = run.store.inner.lock().unwrap();
            let tx = inner
                .db
                .as_ref()
                .ok_or_else(|| fail(Reason::StorageUnavailable))?
                .begin_write()?;
            let changed = run.change(&tx, &inner.control, |s| {
                if exited {
                    s.released = true;
                } else {
                    s.phase = ExecPhase::Unknown;
                }
            })?;
            tx.commit()?;
            // No reader can observe release before the in-memory permits drop.
            if changed && exited {
                inner.control.active.remove(&run.key);
            } else if changed {
                tracing::warn!(
                    exec_unknown = 1,
                    "execution release not proven; retaining reservation"
                );
            }
            if let Some(lease) = inner.control.leases.get(&run.domain) {
                lease.changes.send_replace(());
            }
            Ok(())
        })
        .await?
    }

    pub(crate) async fn ask(&self, tool: &Tool, summary: String, timeout: Duration) -> bool {
        let tool = tool.clone();
        let id = tool.permission_id.clone();
        let permission_id = id.clone();
        let deadline = Instant::now() + timeout;
        let Ok((rx, lease)) = self
            .transaction(move |run, tx, control| {
                if !run.authorized(control) || Instant::now() >= deadline {
                    return Err(fail(Reason::PermissionStale));
                }
                let mut record = load(tx, run.scope(), &run.key.2)?
                    .ok_or_else(|| fail(Reason::ExecutionUnknown))?;
                let Receipt::Accepted {
                    execution: Some(state),
                    ..
                } = &mut record.receipt
                else {
                    return Err(fail(Reason::ExecutionUnknown));
                };
                if !record.tools.get(&tool.call).is_some_and(|v| {
                    v.permission_id == permission_id && v.params == tool.params && !v.entered
                }) || state.cancel_requested
                    || !matches!(
                        state.phase,
                        ExecPhase::Invoking | ExecPhase::Running | ExecPhase::WaitingPermission
                    )
                {
                    return Err(fail(Reason::PermissionStale));
                }
                let permission = ExecPermission {
                    start_id: run.key.2.clone(),
                    turn_id: run.turn.clone(),
                    permission_id: permission_id.clone(),
                    permission_revision: tool.revision.into(),
                    state: ExecPermissionState::Pending,
                    expires_at_ms: now_unix_ms().saturating_add(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .as_millis() as u64,
                    ),
                    tool_summary: summary,
                };
                record.pending.push(permission.clone());
                publish_event(
                    tx,
                    run.scope(),
                    ExecControlPayload::PermissionChanged(permission),
                )?;
                if state.phase != ExecPhase::WaitingPermission {
                    state.phase = ExecPhase::WaitingPermission;
                    publish(tx, run.scope(), state, control.active.get(&run.key))?;
                }
                save(tx, run.scope(), &run.key.2, &record)?;
                let (tx, rx) = oneshot::channel();
                control
                    .active
                    .get_mut(&run.key)
                    .unwrap()
                    .waiting
                    .insert(permission_id, (deadline, tx));
                Ok((rx, control.leases[&run.domain].expiry.subscribe()))
            })
            .await
        else {
            return false;
        };
        let resolution = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => ExecPermissionState::Revoked,
            answer = rx => return answer.unwrap_or(false),
            _ = crate::local_sessions::exec::lease_ended(lease) => ExecPermissionState::Revoked,
            _ = tokio::time::sleep_until(deadline.into()) => ExecPermissionState::Expired,
        };
        let _ = self
            .transaction(move |run, tx, control| {
                let live = control.active.get_mut(&run.key);
                if let Some(mut record) = load_record(tx, run.scope(), &run.key.2)? {
                    resolve(
                        tx,
                        run.scope(),
                        &mut record,
                        &id,
                        resolution,
                        live.as_deref(),
                    )?;
                }
                if let Some(active) = live {
                    active.waiting.remove(&id);
                }
                Ok(())
            })
            .await;
        false
    }
}

fn resolve(
    tx: &WriteTransaction,
    key: Domain,
    record: &mut Record,
    id: &ExecId,
    resolution: ExecPermissionState,
    live: Option<&Active>,
) -> Result<()> {
    let Some(i) = record.pending.iter().position(|p| p.permission_id == *id) else {
        return Ok(());
    };
    let mut permission = record.pending.remove(i);
    permission.state = resolution;
    let start = permission.start_id.clone();
    publish_event(tx, key, ExecControlPayload::PermissionChanged(permission))?;
    if let Receipt::Accepted {
        execution: Some(state),
        ..
    } = &mut record.receipt
    {
        if record.pending.is_empty() && state.phase == ExecPhase::WaitingPermission {
            state.phase = ExecPhase::Running;
            publish(tx, key, state, live)?;
        }
    }
    save(tx, key, &start, record)
}

pub(super) fn revoke(
    tx: &WriteTransaction,
    key: Domain,
    pending: &mut Vec<ExecPermission>,
) -> Result<()> {
    for mut permission in pending.drain(..) {
        permission.state = ExecPermissionState::Revoked;
        publish_event(tx, key, ExecControlPayload::PermissionChanged(permission))?;
    }
    Ok(())
}

pub(super) fn reply(
    tx: &WriteTransaction,
    key: Domain,
    active: &Runs,
    p: ExecPermissionReplyParams,
) -> Result<Decision> {
    let Some(mut record) = load_record(tx, key, &p.start_id)? else {
        return Ok(Err(Reason::PermissionStale));
    };
    let live = active.get(&(key.0.into(), key.1.into(), p.start_id.clone()));
    let Some(tool) = record
        .tools
        .values_mut()
        .find(|t| t.permission_id == p.permission_id && !t.entered)
    else {
        return Ok(Err(Reason::PermissionStale));
    };
    let valid = live.is_some_and(|a| {
        !a.cancel.is_cancelled()
            && a.waiting
                .get(&p.permission_id)
                .is_some_and(|(deadline, tx)| Instant::now() < *deadline && !tx.is_closed())
    }) && record.start_generation.as_ref() == Some(&p.scope.control_generation)
        && record.pending.iter().any(|item| {
            item.permission_id == p.permission_id
                && item.permission_revision == p.permission_revision
                && item.turn_id == p.turn_id
                && item.expires_at_ms > now_unix_ms()
        });
    if !valid {
        return Ok(Err(Reason::PermissionStale));
    }
    let (state, disposition) = match p.decision {
        ExecPermissionDecision::Allow => (
            ExecPermissionState::Allowed,
            ExecPermissionDisposition::Allowed,
        ),
        ExecPermissionDecision::Deny => (
            ExecPermissionState::Denied,
            ExecPermissionDisposition::Denied,
        ),
    };
    tool.allowed = state == ExecPermissionState::Allowed;
    resolve(tx, key, &mut record, &p.permission_id, state, live)?;
    Ok(Ok(Receipt::Committed {
        operation_id: p.operation_id,
        value: ExecCommittedValue::PermissionReply(ExecPermissionReplyValue {
            permission_id: p.permission_id,
            disposition,
        }),
    }))
}

pub(super) fn notify(active: &mut Runs, key: Domain, receipt: &Receipt, params: &Value) {
    let Receipt::Committed { value, .. } = receipt else {
        return;
    };
    match value {
        ExecCommittedValue::Cancel(c) if c.disposition == ExecCancelDisposition::Requested => {
            if let Some(run) = active.get(&(key.0.into(), key.1.into(), c.target_start_id.clone()))
            {
                run.cancel.cancel();
            }
        }
        ExecCommittedValue::PermissionReply(reply) => {
            let Ok(start) = parse(&params["start_id"]) else {
                return;
            };
            if let Some((_, tx)) = active
                .get_mut(&(key.0.into(), key.1.into(), start))
                .and_then(|a| a.waiting.remove(&reply.permission_id))
            {
                let _ = tx.send(reply.disposition == ExecPermissionDisposition::Allowed);
            }
        }
        _ => {}
    }
}
