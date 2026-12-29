//! Managed bindings never enter the legacy session or Harness queues.
use super::*;
use crate::local_sessions::exec::Worker;
use crate::security::{check_agent_profile_allowed, WorkerLocalSandbox};
use sheepcote_core::ports::CallContext;
use sheepcote_proto::ErrorKind;

const SESSIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("exec_sessions");
const NATIVE: TableDefinition<&str, &str> = TableDefinition::new("exec_native_owners");

#[derive(Serialize, Deserialize)]
pub(in crate::local_sessions::exec) struct Session {
    owner: String,
    domain: ExecId,
    pub(in crate::local_sessions::exec) info: ExecSessionOpenValue,
    pub(in crate::local_sessions::exec) extra_dirs: Vec<String>,
    #[serde(default)]
    pub(in crate::local_sessions::exec) native_session_id: Option<String>,
    #[serde(default)]
    pub(super) write_scope: Option<WriteScope>,
    #[serde(default)]
    pub(in crate::local_sessions::exec) requires_mcp: bool,
    profile_digest: String,
    last_start_id: Option<ExecId>,
}

fn directory(sandbox: &WorkerLocalSandbox, raw: &str) -> Result<String, Reason> {
    let path = sandbox
        .validate_path(raw, false)
        .map_err(|err| match err.kind() {
            ErrorKind::Forbidden => Reason::AccessDenied,
            _ => Reason::InvalidSpec,
        })?;
    if !path.is_dir() {
        return Err(Reason::InvalidSpec);
    }
    path.into_os_string()
        .into_string()
        .map_err(|_| Reason::InvalidSpec)
}

impl Session {
    pub(in crate::local_sessions::exec) fn prepare(
        worker: &Worker<'_>,
        p: &ExecSessionOpenParams,
    ) -> Result<Self, Reason> {
        if worker.draining {
            return Err(Reason::Capacity);
        }
        let principal = &worker.ctx.principal;
        check_agent_profile_allowed(principal, &p.profile_id).map_err(|_| Reason::AccessDenied)?;
        let profile = worker
            .config
            .agent_profiles
            .get(&p.profile_id)
            .ok_or(Reason::NotFound)?;
        if p.access > profile.max_access {
            return Err(Reason::AccessDenied);
        }
        // A staged binding must not imply an unimplemented backend configuration was applied.
        if profile.kind != "acp" || p.model.is_some() {
            return Err(Reason::Unsupported);
        }
        if !p.mcp_servers.is_empty() {
            if !profile.managed_execution || !super::super::control_channel(worker.ctx) {
                return Err(Reason::AccessDenied);
            }
            crate::harness::manager::validate_session_mcp_specs(
                profile,
                worker.sandbox,
                &p.mcp_servers,
            )
            .map_err(|err| match err.kind() {
                ErrorKind::Forbidden => Reason::AccessDenied,
                _ => Reason::InvalidSpec,
            })?;
        }
        Ok(Self {
            owner: crate::local_sessions::exec::owner(worker.ctx, worker.config)
                .ok_or(Reason::AccessDenied)?
                .to_owned(),
            domain: p.scope.domain_id.clone(),
            info: ExecSessionOpenValue {
                binding: ExecBinding {
                    session_id: new_exec_id(),
                    binding_generation: 1.into(),
                },
                effective_profile_id: p.profile_id.clone(),
                effective_cwd: directory(worker.sandbox, &p.cwd)?,
                effective_access: p.access,
                healthy: true,
            },
            extra_dirs: p
                .extra_dirs
                .iter()
                .map(|d| directory(worker.sandbox, d))
                .collect::<Result<_, _>>()?,
            requires_mcp: !p.mcp_servers.is_empty(),
            profile_digest: digest("profile", profile).map_err(|_| Reason::InvalidSpec)?,
            last_start_id: None,
            native_session_id: None,
            write_scope: None,
        })
    }

    pub(in crate::local_sessions::exec) fn authorize(&self, ctx: &CallContext) -> Result<()> {
        check_agent_profile_allowed(&ctx.principal, &self.info.effective_profile_id)
            .map_err(|_| fail(Reason::AccessDenied))
    }

    pub(in crate::local_sessions::exec) fn healthy(&self, worker: &Worker<'_>) -> bool {
        worker
            .config
            .agent_profiles
            .get(&self.info.effective_profile_id)
            .is_some_and(|p| digest("profile", p).is_ok_and(|d| d == self.profile_digest))
            && std::iter::once(&self.info.effective_cwd)
                .chain(&self.extra_dirs)
                .all(|path| directory(worker.sandbox, path).is_ok_and(|d| d == *path))
    }

    pub(super) fn save(&self, tx: &WriteTransaction) -> Result<()> {
        tx.open_table(SESSIONS)?.insert(
            self.info.binding.session_id.as_str(),
            serde_json::to_vec(self)?.as_slice(),
        )?;
        Ok(())
    }

    pub(super) fn open(self, tx: &WriteTransaction, operation_id: ExecId) -> Result<Decision> {
        self.save(tx)?;
        Ok(Ok(Receipt::Committed {
            operation_id,
            value: ExecCommittedValue::SessionOpen(self.info),
        }))
    }

    pub(super) fn find(
        tx: &WriteTransaction,
        key: Domain,
        binding: &ExecBinding,
    ) -> Result<Option<Self>> {
        let table = tx.open_table(SESSIONS)?;
        let Some(bytes) = table.get(binding.session_id.as_str())? else {
            return Ok(None);
        };
        let s: Self = serde_json::from_slice(bytes.value())?;
        Ok(
            ((s.owner.as_str(), s.domain.as_str()) == key && &s.info.binding == binding)
                .then_some(s),
        )
    }

    pub(super) fn bind_native(&mut self, tx: &WriteTransaction, native: String) -> Result<()> {
        let id = self.info.binding.session_id.as_str();
        let mut table = tx.open_table(NATIVE)?;
        if self
            .native_session_id
            .as_ref()
            .is_some_and(|sid| *sid != native)
            || table
                .get(native.as_str())?
                .is_some_and(|owner| owner.value() != id)
        {
            return Err(fail(Reason::BindingConflict));
        }
        table.insert(native.as_str(), id)?;
        self.native_session_id = Some(native);
        self.save(tx)
    }

    pub(super) fn bind_start(
        mut self,
        tx: &WriteTransaction,
        start_id: ExecId,
        scope: Option<WriteScope>,
    ) -> Result<()> {
        self.last_start_id = Some(start_id);
        self.write_scope = scope;
        self.save(tx)
    }
}

pub(super) fn close(
    tx: &WriteTransaction,
    key: Domain,
    p: ExecSessionCloseParams,
) -> Result<Decision> {
    let Some(session) = Session::find(tx, key, &p.binding)? else {
        return Ok(Err(Reason::BindingConflict));
    };
    let id = p.binding.session_id.as_str();
    if tx.open_table(CLAIMS)?.get(id)?.is_some() {
        return Ok(Err(Reason::SessionBusy));
    }
    if let Some(native) = session.native_session_id {
        tx.open_table(NATIVE)?.remove(native.as_str())?;
    }
    tx.open_table(SESSIONS)?.remove(id)?;
    Ok(Ok(Receipt::Committed {
        operation_id: p.operation_id,
        value: ExecCommittedValue::SessionClose(ExecSessionCloseValue { closed: true }),
    }))
}

pub(in crate::local_sessions::exec) fn inspect(
    db: &Database,
    key: Domain,
    binding: &ExecBinding,
) -> Result<(Session, ExecInspectSessionResult)> {
    let tx = db.begin_write()?;
    let session = Session::find(&tx, key, binding)?.ok_or_else(|| fail(Reason::BindingConflict))?;
    let mut pending_permissions = Vec::new();
    let execution = match &session.last_start_id {
        Some(id) => match load_record(&tx, key, id)?.map(|r| {
            pending_permissions = r.pending;
            r.receipt
        }) {
            Some(Receipt::Accepted { execution, .. }) => execution.map(|s| *s),
            _ => None,
        },
        None => None,
    };
    let active_start_id = execution
        .as_ref()
        .filter(|s| !s.released)
        .map(|s| s.start_id.clone());
    let result = ExecInspectSessionResult {
        binding: binding.clone(),
        healthy: !execution
            .as_ref()
            .is_some_and(|s| s.phase == ExecPhase::Unknown),
        effective_profile_id: session.info.effective_profile_id.clone(),
        effective_cwd: session.info.effective_cwd.clone(),
        effective_access: session.info.effective_access,
        active_start_id,
        execution,
        pending_permissions,
        cursor: tx
            .open_table(CURSORS)?
            .get(key)?
            .map_or(0, |c| c.value())
            .into(),
    };
    Ok((session, result))
}

impl crate::local_sessions::LocalSessionStore {
    pub(crate) fn managed_native(&self, id: &str) -> Result<bool> {
        let inner = self.inner.lock().unwrap();
        let Some(db) = &inner.db else {
            return Ok(false);
        };
        Ok(db.begin_read()?.open_table(NATIVE)?.get(id)?.is_some())
    }

    pub(crate) fn managed_session(&self, id: &str) -> Result<bool> {
        if id.len() != 36 || ExecId::try_from(id.to_owned()).is_err() {
            return Ok(false);
        }
        let inner = self.inner.lock().unwrap();
        let Some(db) = &inner.db else {
            return Ok(false);
        };
        Ok(db.begin_read()?.open_table(SESSIONS)?.get(id)?.is_some())
    }
}

pub(super) fn initialize(tx: &WriteTransaction) -> Result<()> {
    tx.open_table(SESSIONS)?;
    tx.open_table(NATIVE)?;
    Ok(())
}
