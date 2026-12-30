//! One redb write transaction per decision, including any target mutation and control event.
mod execution;
mod session;
pub(in crate::local_sessions::exec) mod streams;
pub(super) use self::session::inspect;
pub(super) use self::session::Session;
use super::{fail, new_exec_id, parse, Lease, Reason};
use crate::harness::workspace::WriteScope;
use anyhow::Result;
pub(crate) use execution::Execution;
pub(super) use execution::{Active, Runs};
use redb::{Database, ReadableTable, TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sheepcote_proto::methods::{ExecGetOperationResult as Receipt, *};
use sheepcote_proto::{ExecErrorDetails, ExecOutcome};
use std::collections::HashMap;
use std::time::Instant;

type Domain<'a> = (&'a str, &'a str);
const OPERATIONS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("exec_operations");
// Compact IDs remain reserved for the lifetime of the domain.
const RETIRED: TableDefinition<(&str, &str, &str), (&str, &str, &str)> =
    TableDefinition::new("exec_retired");
const CLAIMS: TableDefinition<&str, (&str, &str, &str)> =
    TableDefinition::new("exec_session_claims");
const CURSORS: TableDefinition<(&str, &str), u64> = TableDefinition::new("exec_cursors");
const EVENTS: TableDefinition<(&str, &str, u64), &[u8]> = TableDefinition::new("exec_events");

// Missing evidence in a legacy receipt is not proof that the operation was domain-wide.
#[derive(Clone, Default, Serialize, Deserialize)]
enum Visibility {
    #[default]
    Legacy,
    Domain,
    Profile(String),
}

impl Visibility {
    fn authorize(&self, profiles: Option<&[String]>) -> Result<()> {
        match (self, profiles) {
            (_, None) | (Self::Domain, _) => Ok(()),
            (Self::Profile(id), Some(ids)) if crate::security::pattern_list_matches(ids, id) => {
                Ok(())
            }
            _ => Err(fail(Reason::AccessDenied)),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Record {
    window: ExecId,
    digest: String,
    acknowledged: bool,
    #[serde(default)]
    visibility: Visibility,
    receipt: Receipt,
    #[serde(skip_serializing_if = "Option::is_none")]
    prevention_reason: Option<ExecCancelReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_generation: Option<ExecCounter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<ExecPermission>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    tools: HashMap<String, execution::Tool>,
    // Only new starts can prove that no spawn boundary was crossed.
    #[serde(default)]
    before_spawn: bool,
    // A live finish records the final output cursor; orphan reconciliation cannot.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    interrupted_with_final_seq: bool,
    // None is an unproven launch. Old records have no evidence, not an empty process tree.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<Option<execution::ProcessGroup>>,
}

impl Record {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut record: Self = serde_json::from_slice(bytes)?;
        if let Receipt::Prevented { value, .. } = &mut record.receipt {
            value.reason = value.reason.or(record.prevention_reason.take());
        }
        if let Receipt::Committed {
            value: ExecCommittedValue::SessionOpen(open),
            ..
        } = &record.receipt
        {
            record.visibility = Visibility::Profile(open.effective_profile_id.clone());
        }
        Ok(record)
    }
}

// The fingerprint includes the typed scope, window and operation ID, never transport metadata.
// Only this digest, not the prompt or MCP configuration, is retained.
fn digest(method: &str, params: &impl Serialize) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&(
        method, params,
    ))?)))
}

fn load(tx: &WriteTransaction, key: Domain, id: &ExecId) -> Result<Option<Record>> {
    if tx
        .open_table(RETIRED)?
        .get((key.0, key.1, id.as_str()))?
        .is_some()
    {
        return Err(fail(Reason::ReceiptRetired));
    }
    load_record(tx, key, id)
}

fn load_record(tx: &WriteTransaction, key: Domain, id: &ExecId) -> Result<Option<Record>> {
    let records = tx.open_table(OPERATIONS)?;
    let Some(bytes) = records.get((key.0, key.1, id.as_str()))? else {
        return Ok(None);
    };
    Ok(Some(Record::decode(bytes.value())?))
}

fn save(tx: &WriteTransaction, key: Domain, id: &ExecId, record: &Record) -> Result<()> {
    tx.open_table(OPERATIONS)?.insert(
        (key.0, key.1, id.as_str()),
        serde_json::to_vec(record)?.as_slice(),
    )?;
    Ok(())
}

pub(super) fn get(
    db: &Database,
    key: Domain,
    id: &ExecId,
    lease: &Lease,
    now: Instant,
    profiles: Option<&[String]>,
) -> Result<Receipt> {
    let tx = db.begin_write()?;
    let record = load(&tx, key, id)?.ok_or_else(|| fail(Reason::NotFound))?;
    record.visibility.authorize(profiles)?;
    if retire(&tx, (key.0, key.1, id.as_str()), &record, Some(lease), now)? {
        tx.commit()?;
        return Err(fail(Reason::ReceiptRetired));
    }
    Ok(record.receipt)
}

fn retire(
    tx: &WriteTransaction,
    key: (&str, &str, &str),
    record: &Record,
    lease: Option<&Lease>,
    now: Instant,
) -> Result<bool> {
    if !record.acknowledged || lease.is_some_and(|l| l.live_window(&record.window, now)) {
        return Ok(false);
    }
    let status = match record.receipt {
        Receipt::Accepted { .. } => "accepted",
        Receipt::Committed { .. } => "committed",
        Receipt::Rejected { .. } => "rejected",
        Receipt::Prevented { .. } => return Ok(false),
    };
    tx.open_table(RETIRED)?.insert(
        key,
        (record.window.as_str(), record.digest.as_str(), status),
    )?;
    tx.open_table(OPERATIONS)?.remove(key)?;
    Ok(true)
}

// Bound each pass even when a domain has a large unsettled backlog. Restart simply rescans.
pub(super) fn sweep(db: &Database, control: &mut super::Control, now: Instant) -> Result<()> {
    const BATCH: usize = 64;
    let tx = db.begin_read()?;
    let records = tx.open_table(OPERATIONS)?;
    let lower = control
        .sweep_after
        .as_ref()
        .map_or(std::ops::Bound::Unbounded, |(a, b, c)| {
            std::ops::Bound::Excluded((a.as_str(), b.as_str(), c.as_str()))
        });
    let mut next = None;
    let mut write = None;
    for (i, entry) in records
        .range((lower, std::ops::Bound::Unbounded))?
        .take(BATCH)
        .enumerate()
    {
        let (k, v) = entry?;
        let (owner, domain, id) = k.value();
        let record = Record::decode(v.value())?;
        if record.acknowledged && !matches!(record.receipt, Receipt::Prevented { .. }) {
            let domain_id = ExecId::try_from(domain.to_owned()).map_err(anyhow::Error::msg)?;
            if write.is_none() {
                write = Some(db.begin_write()?);
            }
            retire(
                write.as_ref().unwrap(),
                (owner, domain, id),
                &record,
                control.leases.get(&domain_id),
                now,
            )?;
        }
        if i + 1 == BATCH {
            next = Some((owner.into(), domain.into(), id.into()));
        }
    }
    if let Some(tx) = write {
        tx.commit()?;
    }
    control.sweep_after = next;
    Ok(())
}

// One fixed read view per lease. A new scan or handoff invalidates the old token.
pub(super) struct Snapshot {
    tx: redb::ReadTransaction,
    token: ExecId,
    next_id: String,
    sequences: HashMap<ExecId, ExecCounter>,
    pub(super) expires: Instant,
}

pub(super) fn list(
    db: &Database,
    key: Domain,
    lease: &mut Lease,
    active: &Runs,
    token: Option<String>,
    profiles: Option<&[String]>,
) -> Result<Value> {
    const PAGE_SIZE: usize = 64;
    let (tx, next_id, expires, sequences) = if let Some(token) = token {
        if !lease
            .snapshot
            .as_ref()
            .is_some_and(|s| s.token.as_str() == token)
        {
            return Err(fail(Reason::CursorGap));
        }
        let s = lease.snapshot.take().unwrap();
        (s.tx, s.next_id, s.expires, s.sequences)
    } else {
        lease.snapshot = None;
        // Freeze live counters once, not when each page happens to be read.
        let sequences = active
            .iter()
            .filter(|((owner, domain, _), _)| (owner.as_str(), domain.as_str()) == key)
            .filter_map(|((_, _, id), run)| Some((id.clone(), run.last_seq()?)))
            .collect();
        (db.begin_read()?, String::new(), lease.expires, sequences)
    };
    let cursor = tx.open_table(CURSORS)?.get(key)?.map_or(0, |v| v.value());
    let records = tx.open_table(OPERATIONS)?;
    let mut items = Vec::new();
    let mut next_page_token = None;
    for entry in records.range((key.0, key.1, next_id.as_str())..)? {
        let (k, v) = entry?;
        let (owner, domain, id) = k.value();
        if (owner, domain) != key {
            break;
        }
        let mut record = Record::decode(v.value())?;
        if record.acknowledged {
            continue;
        }
        record.visibility.authorize(profiles)?;
        if items.len() == PAGE_SIZE {
            let token = new_exec_id();
            next_page_token = Some(token.as_str().to_owned());
            lease.snapshot = Some(Snapshot {
                tx,
                token,
                next_id: id.to_owned(),
                sequences,
                expires,
            });
            break;
        }
        if let Receipt::Accepted {
            execution: Some(state),
            ..
        } = &mut record.receipt
        {
            if let Some(seq) = sequences.get(&state.start_id) {
                state.last_seq = seq.clone();
            }
        }
        items.push(record.receipt);
    }
    Ok(json!(ExecListUnsettledResult {
        items,
        snapshot_cursor: cursor.into(),
        next_page_token
    }))
}

fn replay(receipt: &Receipt) -> Result<Value> {
    match receipt {
        Receipt::Rejected { value, .. } => {
            Err(value.clone().into_rpc_error("operation rejected").into())
        }
        Receipt::Prevented { .. } => Err(fail(Reason::StartPrevented)),
        Receipt::Accepted {
            operation_id,
            value,
            ..
        } => Ok(json!(ExecStartResult::Accepted {
            operation_id: operation_id.clone(),
            value: value.clone()
        })),
        Receipt::Committed { .. } => Ok(json!(receipt)),
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Action {
    Start(ExecStartParams),
    Cancel(ExecCancelParams),
    Ack(ExecAckParams),
    Open {
        #[serde(flatten)]
        params: ExecSessionOpenParams,
        #[serde(skip)]
        prepared: Option<Box<Result<Session, Reason>>>,
    },
    Close(ExecSessionCloseParams),
    Permission(ExecPermissionReplyParams),
}

impl Action {
    fn visibility(
        &self,
        tx: &WriteTransaction,
        key: Domain,
        profiles: Option<&[String]>,
    ) -> Result<Visibility> {
        let binding = match self {
            Self::Open { params, .. } => return Ok(Visibility::Profile(params.profile_id.clone())),
            Self::Start(p) => Some(&p.binding),
            Self::Close(p) => Some(&p.binding),
            Self::Cancel(p) => p.binding.as_ref(),
            _ => None,
        };
        let mut visibility = Visibility::Domain;
        if let Some(binding) = binding {
            if let Some(s) = Session::find(tx, key, binding)? {
                visibility = Visibility::Profile(s.info.effective_profile_id);
            }
        }
        let target = match self {
            Self::Cancel(p) => Some(&p.target_start_id),
            Self::Permission(p) => Some(&p.start_id),
            Self::Ack(p) => Some(&p.target_operation_id),
            _ => None,
        };
        if let Some(id) = target {
            if let Some(record) = load_record(tx, key, id)? {
                visibility.authorize(profiles)?;
                return Ok(record.visibility);
            }
        }
        Ok(visibility)
    }

    pub(super) fn parse(method: &str, params: &Value) -> Option<Self> {
        match method {
            "agent.exec.start" => ExecStartParams::deserialize(params).map(Self::Start),
            "agent.exec.cancel" => ExecCancelParams::deserialize(params).map(Self::Cancel),
            "agent.exec.ack" => ExecAckParams::deserialize(params).map(Self::Ack),
            "agent.exec.session_open" => {
                ExecSessionOpenParams::deserialize(params).map(|params| Self::Open {
                    prepared: None,
                    params,
                })
            }
            "agent.exec.session_close" => {
                ExecSessionCloseParams::deserialize(params).map(Self::Close)
            }
            "agent.exec.permission_reply" => {
                ExecPermissionReplyParams::deserialize(params).map(Self::Permission)
            }
            _ => return None,
        }
        .ok()
    }
}

pub(super) fn start_context(
    db: &Database,
    key: Domain,
    p: &ExecStartParams,
) -> Result<Option<Session>> {
    let tx = db.begin_write()?;
    if load(&tx, key, &p.operation_id)?.is_some()
        || tx
            .open_table(CLAIMS)?
            .get(p.binding.session_id.as_str())?
            .is_some()
    {
        return Ok(None);
    }
    Session::find(&tx, key, &p.binding)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn write(
    db: &Database,
    key: Domain,
    method: &str,
    params: &Value,
    action: Option<Action>,
    window: ExecId,
    profiles: Option<&[String]>,
    control: &mut super::Control,
    admit: impl FnOnce(&ExecStartParams, &ExecId, Option<String>) -> Result<Option<WriteScope>, Reason>,
) -> Result<Value> {
    let id: ExecId = parse(&params["operation_id"])?;
    // Even malformed business fields consume a valid, authorized operation ID.
    let hash = match &action {
        Some(action) => digest(method, action)?,
        None => digest(method, params)?,
    };
    let tx = db.begin_write()?;
    if let Some(record) = load(&tx, key, &id)? {
        record.visibility.authorize(profiles)?;
        if matches!(record.receipt, Receipt::Prevented { .. }) && method == "agent.exec.start" {
            // An unbound Cancel can precede a Start for a restricted binding.
            if let Some(action) = &action {
                action.visibility(&tx, key, profiles)?.authorize(profiles)?;
            }
            return Err(ExecErrorDetails {
                reason: Reason::StartPrevented,
                outcome: ExecOutcome::NotStarted,
                operation_id: Some(id),
                target_start_id: None,
            }
            .into_rpc_error("start prevented")
            .into());
        }
        if record.digest != hash || record.window != window {
            return Err(fail(Reason::OperationConflict));
        }
        return replay(&record.receipt);
    }
    let visibility = match &action {
        Some(a) => a.visibility(&tx, key, profiles)?,
        None => Visibility::Domain,
    };
    visibility.authorize(profiles)?;
    let operation_id = id.clone();
    let start_generation = match &action {
        Some(Action::Start(p)) => Some(p.scope.control_generation.clone()),
        _ => None,
    };
    let mut mcp_change = None;
    let mut released = None;
    let active = &mut control.active;
    let decision = match action {
        Some(Action::Start(p)) => start(&tx, key, p, admit)?,
        Some(Action::Cancel(p)) => cancel(&tx, key, active, p, &mut released, visibility.clone())?,
        Some(Action::Ack(p)) => ack(&tx, key, p)?,
        Some(Action::Open { prepared, params }) => {
            match *prepared.ok_or_else(|| fail(Reason::InvalidSpec))? {
                Ok(session) => {
                    if session.requires_mcp {
                        mcp_change =
                            Some((session.info.binding.session_id.clone(), params.mcp_servers));
                    }
                    session.open(&tx, id.clone())?
                }
                Err(reason) => Err(reason),
            }
        }
        Some(Action::Close(p)) => {
            mcp_change = Some((p.binding.session_id.clone(), Vec::new()));
            session::close(&tx, key, p)?
        }
        Some(Action::Permission(p)) => execution::reply(&tx, key, active, p)?,
        None => Err(Reason::InvalidSpec),
    };
    let receipt = decision.unwrap_or_else(|reason| Receipt::Rejected {
        operation_id: operation_id.clone(),
        value: ExecErrorDetails {
            reason,
            outcome: if matches!(
                reason,
                Reason::NotFound | Reason::ExecutionUnknown | Reason::OperationConflict
            ) {
                ExecOutcome::Unknown
            } else {
                ExecOutcome::NotStarted
            },
            operation_id: Some(operation_id),
            target_start_id: parse(&params["target_start_id"]).ok(),
        },
    });
    let record = Record {
        window,
        digest: hash,
        visibility,
        acknowledged: method == "agent.exec.ack",
        before_spawn: matches!(receipt, Receipt::Accepted { .. }),
        interrupted_with_final_seq: false,
        receipt,
        prevention_reason: None,
        start_generation,
        tools: HashMap::new(),
        pending: vec![],
        groups: vec![],
    };
    save(&tx, key, &id, &record)?;
    #[cfg(test)]
    if ABORT_BEFORE_COMMIT.take() {
        return Err(fail(Reason::StorageUnavailable));
    }
    tx.commit()?;
    if let Some(target) = released {
        active.remove(&(key.0.into(), key.1.into(), target));
    }
    if let (Some((session, servers)), Receipt::Committed { .. }) = (mcp_change, &record.receipt) {
        if servers.is_empty() {
            control.session_mcp.remove(&session);
        } else {
            control.session_mcp.insert(session, servers);
        }
    }
    execution::notify(active, key, &record.receipt, params);
    replay(&record.receipt)
}

#[cfg(test)]
thread_local! { static ABORT_BEFORE_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

// Business rejections commit a receipt. Database failures abort the entire decision.
type Decision = Result<Receipt, Reason>;

fn start(
    tx: &WriteTransaction,
    key: Domain,
    p: ExecStartParams,
    admit: impl FnOnce(&ExecStartParams, &ExecId, Option<String>) -> Result<Option<WriteScope>, Reason>,
) -> Result<Decision> {
    let Some(binding) = Session::find(tx, key, &p.binding)? else {
        return Ok(Err(Reason::BindingConflict));
    };
    if p.access > binding.info.effective_access {
        return Ok(Err(Reason::AccessDenied));
    }
    let session = p.binding.session_id.as_str();
    if tx.open_table(CLAIMS)?.get(session)?.is_some() {
        return Ok(Err(Reason::SessionBusy));
    }
    let turn_id = new_exec_id();
    let scope = match admit(&p, &turn_id, binding.native_session_id.clone()) {
        Ok(scope) => scope,
        Err(reason) => return Ok(Err(reason)),
    };
    let value = ExecStartValue {
        start_id: p.operation_id.clone(),
        binding: p.binding.clone(),
        turn_id,
        effective_access: p.access,
    };
    let mut state = ExecExecution {
        start_id: p.operation_id.clone(),
        binding: p.binding.clone(),
        turn_id: value.turn_id.clone(),
        phase: ExecPhase::Preparing,
        cancel_requested: false,
        released: false,
        effects: ExecEffects::None,
        last_seq: 0.into(),
        cancel_reason: None,
        stop_reason: None,
        input_ack: None,
        usage: None,
    };
    binding.bind_start(tx, p.operation_id.clone(), scope)?;
    tx.open_table(CLAIMS)?
        .insert(session, (key.0, key.1, p.operation_id.as_str()))?;
    publish(tx, key, &mut state, None)?;
    Ok(Ok(Receipt::Accepted {
        operation_id: p.operation_id,
        value,
        execution: Some(Box::new(state)),
    }))
}

fn release_orphan(tx: &WriteTransaction, key: Domain, state: &mut ExecExecution) -> Result<()> {
    state.phase = ExecPhase::Finished;
    if state.stop_reason.is_none() {
        state.stop_reason = Some(ExecStopReason::Interrupted);
        publish(tx, key, state, None)?;
    }
    state.released = true;
    publish(tx, key, state, None)
}

fn cancel(
    tx: &WriteTransaction,
    key: Domain,
    active: &Runs,
    p: ExecCancelParams,
    released: &mut Option<ExecId>,
    visibility: Visibility,
) -> Result<Decision> {
    use ExecCancelDisposition as Disposition;
    let target = &p.target_start_id;
    if target == &p.operation_id {
        return Ok(Err(Reason::OperationConflict));
    }
    let disposition = if let Some(mut record) = load(tx, key, target)? {
        match &mut record.receipt {
            Receipt::Prevented { .. } => Disposition::Prevented,
            Receipt::Rejected { .. } if record.start_generation.is_some() => {
                Disposition::AlreadyFinished
            }
            Receipt::Rejected { .. } => return Ok(Err(Reason::OperationConflict)),
            Receipt::Accepted {
                operation_id,
                value,
                execution: Some(state),
            } => {
                if operation_id != target
                    || state.start_id != *target
                    || value.start_id != *target
                    || value.binding != state.binding
                    || value.turn_id != state.turn_id
                    || p.binding.as_ref().is_some_and(|b| b != &state.binding)
                {
                    return Ok(Err(Reason::BindingConflict));
                }
                let live = active.get(&(key.0.into(), key.1.into(), target.clone()));
                let finished = state.stop_reason.is_some() || state.phase == ExecPhase::Finished;
                let request = !finished && !state.cancel_requested;
                if request {
                    state.cancel_requested = true;
                    state.cancel_reason = Some(p.reason);
                    execution::revoke(tx, key, &mut record.pending)?;
                }
                // A fresh targeted Cancel rechecks a restored claim. No signal, no prompt replay.
                if state.phase == ExecPhase::Unknown
                    && !state.released
                    && live.is_some_and(|run| run.orphan_exited(&record.groups))
                {
                    release_orphan(tx, key, state)?;
                    *released = Some(target.clone());
                } else if request {
                    publish(tx, key, state, live)?;
                }
                if request || released.is_some() {
                    save(tx, key, target, &record)?;
                }
                if finished {
                    Disposition::AlreadyFinished
                } else {
                    Disposition::Requested
                }
            }
            Receipt::Accepted { .. } => return Ok(Err(Reason::ExecutionUnknown)),
            Receipt::Committed { .. } => return Ok(Err(Reason::OperationConflict)),
        }
    } else {
        if let Some(binding) = &p.binding {
            if Session::find(tx, key, binding)?.is_none() {
                return Ok(Err(Reason::BindingConflict));
            }
        }
        let marker = Record {
            window: p.window_id,
            digest: String::new(),
            visibility,
            acknowledged: false,
            receipt: Receipt::Prevented {
                operation_id: target.clone(),
                value: ExecPreventedValue {
                    start_id: target.clone(),
                    reason: Some(p.reason),
                },
            },
            before_spawn: false,
            interrupted_with_final_seq: false,
            prevention_reason: None,
            start_generation: None,
            tools: HashMap::new(),
            pending: vec![],
            groups: vec![],
        };
        save(tx, key, target, &marker)?;
        Disposition::Prevented
    };
    Ok(Ok(Receipt::Committed {
        operation_id: p.operation_id,
        value: ExecCommittedValue::Cancel(ExecCancelValue {
            target_start_id: p.target_start_id,
            disposition,
            reason: Some(p.reason),
        }),
    }))
}

fn ack(tx: &WriteTransaction, key: Domain, p: ExecAckParams) -> Result<Decision> {
    let Some(mut record) = load(tx, key, &p.target_operation_id)? else {
        return Ok(Err(Reason::NotFound));
    };
    if let Receipt::Accepted { execution, .. } = &record.receipt {
        if !execution.as_ref().is_some_and(|s| {
            s.phase == ExecPhase::Finished && s.released && s.effects != ExecEffects::Unknown
        }) {
            return Ok(Err(Reason::ExecutionUnknown));
        }
    }
    record.acknowledged = true;
    save(tx, key, &p.target_operation_id, &record)?;
    Ok(Ok(Receipt::Committed {
        operation_id: p.operation_id,
        value: ExecCommittedValue::Ack(ExecAckValue { acknowledged: true }),
    }))
}

fn publish(
    tx: &WriteTransaction,
    key: Domain,
    state: &mut ExecExecution,
    live: Option<&Active>,
) -> Result<()> {
    // Persist the watermark with the control fact, never rewrite it during replay.
    if let Some(seq) = live.and_then(Active::last_seq) {
        state.last_seq = seq;
    }
    let payload = if state.released {
        let mut claims = tx.open_table(CLAIMS)?;
        let session = state.binding.session_id.as_str();
        if !claims
            .get(session)?
            .is_some_and(|v| v.value() == (key.0, key.1, state.start_id.as_str()))
        {
            return Err(fail(Reason::BindingConflict));
        }
        claims.remove(session)?;
        ExecControlPayload::ExecutionReleased(state.clone())
    } else if state.phase == ExecPhase::Finished {
        ExecControlPayload::TurnFinished(state.clone())
    } else {
        ExecControlPayload::ExecutionChanged(state.clone())
    };
    publish_event(tx, key, payload)
}

fn publish_event(tx: &WriteTransaction, key: Domain, payload: ExecControlPayload) -> Result<()> {
    let mut cursors = tx.open_table(CURSORS)?;
    let last = cursors.get(key)?.map_or(0, |entry| entry.value());
    let cursor = last
        .checked_add(1)
        .ok_or_else(|| fail(Reason::StorageUnavailable))?;
    cursors.insert(key, cursor)?;
    let mut events = tx.open_table(EVENTS)?;
    events.insert(
        (key.0, key.1, cursor),
        serde_json::to_vec(&payload)?.as_slice(),
    )?;
    if cursor > streams::HISTORY {
        events.remove((key.0, key.1, cursor - streams::HISTORY))?;
    }
    Ok(())
}

/// Serialize external-call entry with cancellation and lease replacement. A terminal
/// record still owns its claim until a separate, matching release is committed.
fn transition(
    tx: &WriteTransaction,
    key: Domain,
    id: &ExecId,
    controller: Option<(&Lease, Instant)>,
    live: Option<&Active>,
    update: impl FnOnce(&mut ExecExecution),
) -> Result<bool> {
    let mut record = load(tx, key, id)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
    let Receipt::Accepted {
        execution: Some(state),
        ..
    } = &mut record.receipt
    else {
        return Err(fail(Reason::ExecutionUnknown));
    };
    if state.released {
        return Ok(false);
    }
    let before = state.clone();
    update(state);
    if state == &before {
        return Ok(false);
    }
    if state.start_id != *id || state.turn_id != before.turn_id || state.binding != before.binding {
        return Err(fail(Reason::BindingConflict));
    }
    if state.phase == ExecPhase::Invoking && before.phase != ExecPhase::Invoking {
        if before.phase != ExecPhase::Preparing || before.cancel_requested {
            return Ok(false);
        }
        if !controller.is_some_and(|(lease, now)| {
            lease.expires > now && Some(&lease.generation) == record.start_generation.as_ref()
        }) {
            return Err(fail(Reason::StaleControl));
        }
    }
    if before.stop_reason.is_none() && state.stop_reason == Some(ExecStopReason::Interrupted) {
        record.interrupted_with_final_seq = true;
    }
    if state.released {
        if before.phase != ExecPhase::Finished {
            return Err(fail(Reason::ExecutionUnknown));
        }
        let mut expected = before;
        expected.released = true;
        if state != &expected {
            return Err(fail(Reason::ExecutionUnknown));
        }
    } else if before.phase == ExecPhase::Unknown
        || (before.phase == ExecPhase::Finished && state.phase != ExecPhase::Unknown)
    {
        return Ok(false);
    }
    if state.cancel_requested || matches!(state.phase, ExecPhase::Finished | ExecPhase::Unknown) {
        execution::revoke(tx, key, &mut record.pending)?;
    }
    publish(tx, key, state, live)?;
    save(tx, key, id, &record)?;
    Ok(true)
}

/// Restart invalidates all leases. Preserve claims until the process owner proves release.
pub(crate) fn recover(tx: &WriteTransaction) -> Result<()> {
    session::initialize(tx)?;
    tx.open_table(OPERATIONS)?;
    tx.open_table(CURSORS)?;
    tx.open_table(EVENTS)?;
    // Release removes the claim; don't hold the table open while publishing it.
    let mut claims = Vec::new();
    for entry in tx.open_table(CLAIMS)?.iter()? {
        let (_, claim) = entry?;
        let (owner, domain, id) = claim.value();
        claims.push((
            owner.to_owned(),
            domain.to_owned(),
            ExecId::try_from(id.to_owned()).map_err(anyhow::Error::msg)?,
        ));
    }
    let space = execution::PidSpace::current();
    for (owner, domain, id) in claims {
        let key = (owner.as_str(), domain.as_str());
        let mut record = load(tx, key, &id)?.ok_or_else(|| fail(Reason::ExecutionUnknown))?;
        let Receipt::Accepted {
            execution: Some(state),
            ..
        } = &mut record.receipt
        else {
            return Err(fail(Reason::ExecutionUnknown));
        };
        if state.start_id != id || state.released {
            return Err(fail(Reason::BindingConflict));
        }
        let backfill = matches!(record.visibility, Visibility::Legacy);
        if backfill {
            if let Some(s) = Session::find(tx, key, &state.binding)? {
                record.visibility = Visibility::Profile(s.info.effective_profile_id);
            }
        }
        let unspawned = record.before_spawn
            && record.groups.is_empty()
            && record.pending.is_empty()
            && state.phase == ExecPhase::Preparing
            && state.effects == ExecEffects::None
            && state.stop_reason.is_none();
        if unspawned
            || space
                .as_ref()
                .is_some_and(|s| s.groups_exited(&record.groups))
        {
            execution::revoke(tx, key, &mut record.pending)?;
            // Process exit proves release, not whether an in-flight external call took effect.
            if matches!(
                state.phase,
                ExecPhase::Invoking | ExecPhase::Running | ExecPhase::WaitingPermission
            ) {
                state.effects = ExecEffects::Unknown;
            }
            release_orphan(tx, key, state)?;
            save(tx, key, &id, &record)?;
            continue;
        }
        if backfill {
            save(tx, key, &id, &record)?;
        }
        transition(tx, key, &id, None, None, |state| {
            if !matches!(
                state.phase,
                ExecPhase::Preparing | ExecPhase::Finished | ExecPhase::Unknown
            ) {
                state.effects = ExecEffects::Unknown;
            }
            state.phase = ExecPhase::Unknown;
        })?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
