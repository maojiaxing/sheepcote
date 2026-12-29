//! Worker-local control. Only the generation and spent handshake IDs survive restart.
//! The same store lock serializes lease validation, handoff and operation commits.
pub(super) mod receipts;
use crate::harness::manager::{HarnessManager, Prepared};
#[cfg(all(test, feature = "cloud", unix))]
pub(crate) use receipts::tests::projection;
pub(crate) use receipts::Execution;

use super::{new_exec_id, LocalSessionStore, LocalSessionStoreInner};
use crate::security::WorkerLocalSandbox;
use anyhow::Result;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sheepcote_core::{config::WorkerConfig, ports::CallContext};
use sheepcote_proto::methods::*;
use sheepcote_proto::rpc::{
    strip_meta, ExecErrorDetails, ExecErrorReason as Reason, ExecOutcome, RpcError, RpcRequest,
};
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub(crate) const LEASE_MS: u64 = 30_000;
const GENERATIONS: TableDefinition<(&str, &str, &str), u64> =
    TableDefinition::new("exec_generations");
const HANDSHAKES: TableDefinition<(&str, &str, &str, &str), &str> =
    TableDefinition::new("exec_handshakes");

#[derive(Default)]
pub(super) struct Control {
    leases: HashMap<ExecId, Lease>,
    active: receipts::Runs,
    // Credentials are scoped to a live Worker, never serialized into a Session or receipt.
    session_mcp: HashMap<ExecId, Vec<McpServerSpec>>,
    boot: Option<ExecId>,
    sweep_after: Option<(String, String, String)>,
}

pub(crate) struct Worker<'a> {
    pub ctx: &'a CallContext,
    pub machine: &'a str,
    pub config: &'a WorkerConfig,
    pub sandbox: &'a WorkerLocalSandbox,
    pub draining: bool,
    pub harness: Option<&'a HarnessManager>,
    pub session: Option<&'a crate::session::SessionHandle>,
}

struct Lease {
    owner: String,
    principal: String,
    connection: u64,
    acquisition: ExecId,
    runtime: ExecId,
    generation: ExecCounter,
    expires: Instant,
    expiry: tokio::sync::watch::Sender<Instant>,
    changes: tokio::sync::watch::Sender<()>,
    windows: HashMap<ExecId, Window>,
    snapshot: Option<receipts::Snapshot>,
}

struct Window {
    id: ExecId,
    expires: Instant,
}

impl Lease {
    fn valid(&self, ctx: &CallContext, scope: &ExecScope, now: Instant) -> bool {
        self.expires > now
            && self.principal == ctx.principal.id
            && self.connection == ctx.conn_id
            && self.runtime == scope.runtime_id
            && self.generation == scope.control_generation
    }

    fn live_window(&self, id: &ExecId, now: Instant) -> bool {
        self.windows
            .values()
            .any(|w| w.id == *id && w.expires > now)
    }
}

async fn lease_ended(mut expiry: tokio::sync::watch::Receiver<Instant>) {
    loop {
        let deadline = *expiry.borrow_and_update();
        if deadline <= Instant::now()
            || !matches!(
                tokio::time::timeout_at(deadline.into(), expiry.changed()).await,
                Ok(Ok(()))
            )
        {
            return;
        }
    }
}

fn fail(reason: Reason) -> anyhow::Error {
    ExecErrorDetails {
        reason,
        outcome: ExecOutcome::Unknown,
        operation_id: None,
        target_start_id: None,
    }
    .into_rpc_error("execution request refused")
    .into()
}

fn parse<T: DeserializeOwned>(params: &Value) -> Result<T> {
    T::deserialize(params).map_err(|_| fail(Reason::InvalidSpec))
}

/// The router has authenticated either a local caller or the bound upstream tunnel.
pub(crate) fn control_channel(ctx: &CallContext) -> bool {
    ctx.is_framed && ctx.conn_id != 0
}

pub(crate) fn owner<'a>(ctx: &'a CallContext, config: &'a WorkerConfig) -> Option<&'a str> {
    let principal = &ctx.principal;
    if let Some(owner) = config.exec_local_owner_user_id.as_deref() {
        if ctx.transport_kind == sheepcote_core::ports::TransportKind::Local
            && principal.is_admin()
            && principal.id == "local-admin"
        {
            return (ctx.peer_uid.is_some() || ctx.peer_pid.is_some_and(|pid| pid > 0))
                .then_some(owner);
        }
    }
    principal.owner_user_id.as_deref()
}

pub(crate) fn authorized(ctx: &CallContext, method: &str) -> bool {
    let p = &ctx.principal;
    p.is_admin()
        || (p.roles.iter().any(|role| role == "member")
            && crate::security::pattern_list_matches(&p.allowed_methods, method))
}

fn profile_filter(ctx: &CallContext) -> Option<&[String]> {
    ctx.principal
        .allowed_agent_profiles
        .as_deref()
        .filter(|ids| !ctx.principal.is_admin() && !ids.iter().any(|id| id == "*"))
}

pub(crate) fn control_allowed(ctx: &CallContext) -> bool {
    control_channel(ctx)
        && [
            "agent.exec.control_acquire",
            "agent.exec.control_renew",
            "agent.exec.control_release",
        ]
        .iter()
        .all(|m| authorized(ctx, m))
}

pub(crate) fn managed_allowed(ctx: &CallContext) -> bool {
    [
        "agent.exec.start",
        "agent.exec.cancel",
        "agent.exec.session_open",
        "agent.exec.session_close",
        "agent.exec.inspect_session",
        "agent.exec.get_operation",
        "agent.exec.ack",
        "agent.exec.list_unsettled",
    ]
    .iter()
    .all(|m| authorized(ctx, m))
}

pub(crate) fn replay_allowed(ctx: &CallContext, framed: bool) -> bool {
    framed && authorized(ctx, "agent.exec.watch") && authorized(ctx, "agent.exec.output_attach")
}

impl LocalSessionStore {
    pub(crate) fn revoke_changed_domains(&self, old: &WorkerConfig, new: &WorkerConfig) {
        self.inner
            .lock()
            .unwrap()
            .control
            .leases
            .retain(|id, lease| {
                old.exec_domain_owners.get(id.as_str()) == new.exec_domain_owners.get(id.as_str())
                    && (lease.principal != "local-admin"
                        || old.exec_local_owner_user_id == new.exec_local_owner_user_id)
            });
    }

    #[cfg(all(test, unix, feature = "cloud"))]
    pub(crate) fn elapse_exec_time(&self, elapsed: Duration) {
        // Age only existing grants; brand-new renewals still receive the full interval.
        let mut inner = self.inner.lock().unwrap();
        for lease in inner.control.leases.values_mut() {
            lease.expires -= elapsed;
            lease.expiry.send_replace(lease.expires);
            for window in lease.windows.values_mut() {
                window.expires -= elapsed;
            }
            if let Some(snapshot) = lease.snapshot.as_mut() {
                snapshot.expires -= elapsed;
            }
        }
    }

    pub(crate) fn sweep_exec_leases(&self, now: Instant) {
        if let Ok(mut inner) = self.inner.try_lock() {
            inner.control.expire(now);
            let LocalSessionStoreInner {
                db: Some(db),
                control,
                ..
            } = &mut *inner
            else {
                return;
            };
            tracing::debug!(
                exec_active_leases = control.leases.len(),
                exec_unreleased = control.active.len(),
                "execution store snapshot"
            );
            if let Err(error) = receipts::sweep(db, control, now) {
                tracing::warn!(exec_sweep_failures = 1, %error,"could not compact acknowledged execution receipts");
            }
        }
    }

    pub(crate) fn exec(&self, worker: &Worker<'_>, req: &RpcRequest) -> Result<Value, RpcError> {
        self.dispatch(worker, req, Instant::now, |_| Err(Reason::Unsupported))
    }

    // Admission must be a non-blocking reservation. No process or network I/O under this lock.
    fn dispatch(
        &self,
        worker: &Worker<'_>,
        req: &RpcRequest,
        clock: impl Fn() -> Instant,
        admit: impl FnOnce(&ExecStartParams) -> Result<(), Reason>,
    ) -> Result<Value, RpcError> {
        let params = strip_meta(&req.params);
        let run = || -> Result<Value> {
            let ctx = worker.ctx;
            let machine = worker.machine;
            let owners = &worker.config.exec_domain_owners;
            let method = req.method.as_str();
            if !authorized(ctx, method)
                || crate::security::check_machine_allowed(&ctx.principal, machine).is_err()
            {
                return Err(fail(Reason::AccessDenied));
            }
            let acquire = method == "agent.exec.control_acquire";
            let target = if acquire { &params } else { &params["scope"] };
            let domain: ExecId = parse(&target["domain_id"])?;
            let owner = owner(ctx, worker.config)
                .filter(|id| owners.get(domain.as_str()).map(String::as_str) == Some(*id))
                .ok_or_else(|| fail(Reason::AccessDenied))?;
            if target["machine_id"] != machine {
                return Err(fail(Reason::AccessDenied));
            }
            let store_id: ExecId = parse(&target["worker_store_id"])?;
            let mut action = receipts::Action::parse(method, &params);
            let mut prepared = None;
            loop {
                let mut inner = self.inner.lock().unwrap();
                let LocalSessionStoreInner {
                    db,
                    worker_store_id,
                    control,
                    ..
                } = &mut *inner;
                let db = db
                    .as_ref()
                    .ok_or_else(|| fail(Reason::StorageUnavailable))?;
                if worker_store_id.as_ref() != Some(&store_id) {
                    return Err(fail(Reason::StoreMismatch));
                }
                let now = clock();
                let key = (owner, domain.as_str());
                control.expire(now);
                if acquire
                    || matches!(
                        method,
                        "agent.exec.control_renew" | "agent.exec.control_release"
                    )
                {
                    return control.handshake(db, ctx, owner, method, &params, now);
                }
                let scope: ExecScope = parse(target)?;
                let lease = control
                    .leases
                    .get_mut(&domain)
                    .filter(|l| l.valid(ctx, &scope, now))
                    .ok_or_else(|| fail(Reason::StaleControl))?;
                if method == "agent.exec.watch" {
                    return receipts::streams::watch(self, db, worker, lease, parse(&params)?);
                }
                if method == "agent.exec.output_attach" {
                    return receipts::streams::output_attach(db, worker, lease, parse(&params)?);
                }
                if method == "agent.exec.inspect_session" {
                    let query: ExecInspectSessionParams = parse(&params)?;
                    let (session, mut result) = receipts::inspect(db, key, &query.binding)?;
                    result.healthy &= !session.requires_mcp
                        || control.session_mcp.contains_key(&query.binding.session_id);
                    drop(inner);
                    session.authorize(ctx)?;
                    result.healthy &= session.healthy(worker);
                    if let Some(state) = &mut result.execution {
                        worker.refresh_output_seq(state)?;
                    }
                    return Ok(json!(result));
                }
                if method == "agent.exec.list_unsettled" {
                    let query: ExecListUnsettledParams = parse(&params)?;
                    return receipts::list(
                        db,
                        key,
                        lease,
                        &control.active,
                        query.page_token,
                        profile_filter(ctx),
                    );
                }
                if method == "agent.exec.get_operation" {
                    let query: ExecGetOperationParams = parse(&params)?;
                    let mut receipt = receipts::get(
                        db,
                        key,
                        &query.operation_id,
                        lease,
                        now,
                        profile_filter(ctx),
                    )?;
                    if let ExecGetOperationResult::Accepted {
                        execution: Some(state),
                        ..
                    } = &mut receipt
                    {
                        worker.refresh_output_seq(state)?;
                    }
                    return Ok(json!(receipt));
                }
                if !matches!(
                    method,
                    "agent.exec.start"
                        | "agent.exec.cancel"
                        | "agent.exec.ack"
                        | "agent.exec.permission_reply"
                        | "agent.exec.session_open"
                        | "agent.exec.session_close"
                ) {
                    return Err(fail(Reason::Unsupported));
                }
                let window = parse(&params["window_id"])?;
                if !lease.live_window(&window, now) {
                    return Err(fail(Reason::WindowExpired));
                }
                if let Some(receipts::Action::Open { params, prepared }) = &mut action {
                    if prepared.is_none() {
                        // Directory resolution can block. Check authority on both sides of it.
                        drop(inner);
                        *prepared = Some(Box::new(receipts::Session::prepare(worker, params)));
                        continue;
                    }
                }
                if let (Some(receipts::Action::Start(p)), Some(harness)) = (&action, worker.harness)
                {
                    if prepared.is_none() {
                        if let Some(session) = receipts::start_context(db, key, p)? {
                            // Never resolve directories, Git pointers or attachments in a transaction.
                            let servers = control.session_mcp.get(&p.binding.session_id).cloned();
                            drop(inner);
                            prepared = Some(
                                if !control_allowed(ctx)
                                    || !managed_allowed(ctx)
                                    || !replay_allowed(ctx, worker.session.is_some())
                                    || (p.approval_mode != ApprovalMode::Policy
                                        && !authorized(ctx, "agent.exec.permission_reply"))
                                    || session.authorize(ctx).is_err()
                                    || !session.healthy(worker)
                                {
                                    Err(Reason::AccessDenied)
                                } else if session.requires_mcp && servers.is_none() {
                                    Err(Reason::BindingConflict)
                                } else {
                                    harness.prepare_execution(
                                        worker,
                                        &session.info,
                                        &session.extra_dirs,
                                        servers.as_deref().unwrap_or_default(),
                                        p,
                                    )
                                },
                            );
                            continue;
                        }
                    }
                }
                let mut launch = None;
                let result = receipts::write(
                    db,
                    key,
                    method,
                    &params,
                    action,
                    window,
                    profile_filter(ctx),
                    control,
                    |p, turn, native_session_id| {
                        let Some(harness) = worker.harness else {
                            return admit(p).map(|_| None);
                        };
                        let mut job: Prepared = prepared.ok_or(Reason::BindingConflict)??;
                        job.request.turn_id = turn.as_str().to_owned();
                        job.request.native_session_id = native_session_id;
                        let scope = job.scope.clone();
                        let reservation = harness.reserve_execution(scope.clone(), false)?;
                        let run = Execution::new(self.clone(), owner, p, turn.clone());
                        launch = Some((harness, job, run, reservation));
                        Ok(scope)
                    },
                )?;
                // The store lock spans commit and registration, not process startup or cleanup.
                control.leases[&domain].changes.send_replace(());
                if let Some((harness, job, run, reservation)) = launch {
                    let key = run.key.clone();
                    let mut active = receipts::Active::new(reservation, run.cancel.clone());
                    active.output = harness.launch_execution(job, run);
                    control.active.insert(key, active);
                }
                return Ok(result);
            }
        };
        run().map_err(|e| {
            let mut err = e.downcast::<RpcError>().unwrap_or_else(|_| {
                ExecErrorDetails {
                    reason: Reason::StorageUnavailable,
                    outcome: ExecOutcome::Unknown,
                    operation_id: None,
                    target_start_id: None,
                }
                .into_rpc_error("execution store unavailable")
            });
            if let Some(details) = err.data.as_mut().and_then(|d| d.details.as_mut()) {
                for field in ["operation_id", "target_start_id"] {
                    if let Ok(id) = ExecId::deserialize(&params[field]) {
                        details[field] = json!(id);
                    }
                }
            }
            err
        })
    }
}

impl Control {
    fn expire(&mut self, now: Instant) {
        self.leases.retain(|_, lease| {
            // An abandoned read transaction must not pin old redb pages across renewals.
            if lease.snapshot.as_ref().is_some_and(|s| s.expires <= now) {
                lease.snapshot = None;
            }
            lease.expires > now
        });
    }

    fn handshake(
        &mut self,
        db: &Database,
        ctx: &CallContext,
        owner: &str,
        method: &str,
        params: &Value,
        now: Instant,
    ) -> Result<Value> {
        let acquire = method == "agent.exec.control_acquire";
        let release = method == "agent.exec.control_release";
        let (domain, machine, runtime, request, scope) = if acquire {
            let p: ExecControlAcquireParams = parse(params)?;
            (p.domain_id, p.machine_id, p.runtime_id, p.request_id, None)
        } else {
            let p: ExecControlRenewParams = parse(params)?;
            (
                p.scope.domain_id.clone(),
                p.scope.machine_id.clone(),
                p.scope.runtime_id.clone(),
                p.request_id,
                Some(p.scope),
            )
        };
        let key = (owner, domain.as_str(), machine.as_str());
        let request_key = (key.0, key.1, key.2, request.as_str());
        // A restarted process may recycle connection IDs. Never revive its predecessor's handshake.
        let boot = self.boot.get_or_insert_with(new_exec_id);
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
            boot,
            &ctx.principal.id,
            ctx.conn_id,
            method,
            &runtime,
            &scope,
        ))?));
        let tx = db.begin_write()?;
        let mut used = tx.open_table(HANDSHAKES)?;
        let previous = used.get(request_key)?.map(|v| v.value().to_owned());
        let active = self.leases.get(&domain).filter(|l| l.expires > now);
        if let Some(previous) = previous {
            if previous != fingerprint {
                return Err(fail(Reason::StaleControl));
            }
            if release {
                return Ok(json!(ExecControlReleaseResult { released: true }));
            }
            let lease = active
                .filter(|l| match &scope {
                    Some(scope) => l.valid(ctx, scope, now),
                    None => l.acquisition == request,
                })
                .ok_or_else(|| fail(Reason::StaleControl))?;
            let window = lease
                .windows
                .get(&request)
                .filter(|w| w.expires > now)
                .ok_or_else(|| fail(Reason::WindowExpired))?;
            return Ok(grant(lease, window, acquire, now));
        }
        if let Some(scope) = &scope {
            if !active.is_some_and(|l| l.valid(ctx, scope, now)) {
                return Err(fail(Reason::StaleControl));
            }
        } else if active.is_some() {
            return Err(fail(Reason::ControlConflict));
        }
        used.insert(request_key, fingerprint.as_str())?;
        drop(used);
        let expires = now + Duration::from_millis(LEASE_MS);
        let next = if acquire {
            let mut generations = tx.open_table(GENERATIONS)?;
            let last = generations.get(key)?.map_or(0, |v| v.value());
            let generation = last
                .checked_add(1)
                .ok_or_else(|| fail(Reason::StorageUnavailable))?;
            generations.insert(key, generation)?;
            Some(Lease {
                owner: owner.to_owned(),
                principal: ctx.principal.id.clone(),
                connection: ctx.conn_id,
                acquisition: request.clone(),
                runtime,
                generation: generation.into(),
                expires,
                expiry: tokio::sync::watch::channel(expires).0,
                changes: tokio::sync::watch::channel(()).0,
                windows: HashMap::new(),
                snapshot: None,
            })
        } else {
            None
        };
        tx.commit()?;
        if release {
            self.leases.remove(&domain);
            return Ok(json!(ExecControlReleaseResult { released: true }));
        }
        if let Some(lease) = next {
            self.leases.insert(domain.clone(), lease);
        }
        let lease = self
            .leases
            .get_mut(&domain)
            .expect("acquired or validated lease");
        lease.expires = expires;
        lease.expiry.send_replace(expires);
        lease.windows.retain(|_, w| w.expires > now);
        let window = Window {
            id: new_exec_id(),
            expires,
        };
        let result = grant(lease, &window, acquire, now);
        lease.windows.insert(request, window);
        Ok(result)
    }
}

fn grant(lease: &Lease, window: &Window, acquire: bool, now: Instant) -> Value {
    let mut result = json!(ExecControlRenewResult {
        lease_ms: (lease.expires - now).as_millis() as u64,
        window_id: window.id.clone(),
        window_ms: (window.expires - now).as_millis() as u64,
    });
    if acquire {
        result["control_generation"] = json!(lease.generation);
    }
    result
}
