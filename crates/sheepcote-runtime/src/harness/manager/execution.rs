//! Admission never queues. Keep permits in the store until the matching release commits.
use super::*;
use crate::harness::acp::codec::MANAGED_TREE_SUPPORTED;
use crate::harness::acp::presets::{resolve_acp_command, resolve_binary_in_path};
use crate::harness::permission::ScopedPermissions;
use crate::harness::workspace::{WorkspaceClaim, WriteScope};
use crate::local_sessions::exec::{Execution, Worker};
use sheepcote_proto::methods::{ExecSessionOpenValue, ExecStartParams};
use sheepcote_proto::ExecErrorReason as Reason;
use tokio::sync::watch;

// Replacing a semaphore on config reload would lose outstanding (including quarantined) permits.
pub(super) struct Capacity(watch::Sender<(usize, usize)>);
pub(super) struct Permit(watch::Sender<(usize, usize)>);

impl Capacity {
    pub(super) fn new(limit: usize) -> Self {
        Self(watch::channel((0, limit.max(1))).0)
    }

    pub(super) fn resize(&self, limit: usize) {
        self.0.send_modify(|(_, max)| *max = limit.max(1));
    }

    pub(super) fn reserve(&self, recovering: bool) -> Option<Permit> {
        self.0
            .send_if_modified(|(used, limit)| {
                if !recovering && *used >= *limit {
                    return false;
                }
                *used += 1;
                true
            })
            .then(|| Permit(self.0.clone()))
    }

    // Only the legacy InboxBridge waits for capacity.
    pub(super) async fn acquire(&self) -> Permit {
        let mut changes = self.0.subscribe();
        loop {
            if let Some(permit) = self.reserve(false) {
                return permit;
            }
            changes.changed().await.expect("capacity still owned");
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.send_modify(|(used, _)| *used -= 1);
    }
}

pub(crate) struct Reservation {
    _capacity: Permit,
    _workspace: Option<WorkspaceClaim>,
}

pub(crate) struct Prepared {
    pub request: TurnRequest,
    pub scope: Option<WriteScope>,
    harness: AcpHarness,
    launcher: PathBuf,
    limits: RuntimeLimits,
    sandbox: Arc<RwLock<WorkerLocalSandbox>>,
    approval: ApprovalMode,
    permission_timeout: Duration,
}

impl HarnessManager {
    pub(crate) fn managed_access(profile: &AgentProfileConfig, access: AgentAccessLevel) -> bool {
        if !MANAGED_TREE_SUPPORTED
            || profile.kind != "acp"
            || !profile.managed_execution
            || access > profile.max_access
        {
            return false;
        }
        let flags = match access {
            AgentAccessLevel::ReadOnly => &profile.access_args.read_only,
            AgentAccessLevel::Workspace if profile.exclusive_workspace => {
                &profile.access_args.workspace
            }
            AgentAccessLevel::Workspace => return false,
            AgentAccessLevel::Full => return false,
        };
        flags.iter().any(|flag| !flag.trim().is_empty())
            && (profile.max_access == AgentAccessLevel::ReadOnly
                || profile.access_args.read_only != profile.access_args.workspace)
    }

    pub(crate) fn managed_launcher(
        profile: &AgentProfileConfig,
        env: &BTreeMap<String, String>,
    ) -> Option<PathBuf> {
        let command = resolve_acp_command(profile, None, &[], AgentAccessLevel::ReadOnly);
        resolve_binary_in_path(&command.program, env.get("PATH").map(String::as_str))
            .filter(|p| p.is_absolute())
    }

    pub(super) fn stop_executions(&self, force: bool) {
        if let Some(store) = self
            .inner
            .local_sessions
            .read()
            .unwrap()
            .as_ref()
            .and_then(WeakLocalSessionStore::upgrade)
        {
            store.stop_executions(force);
        }
    }

    pub(super) fn reject_managed_native(&self, native: Option<&str>) -> Result<(), RpcError> {
        if let Some((store, id)) = self
            .inner
            .local_sessions
            .read()
            .unwrap()
            .as_ref()
            .and_then(WeakLocalSessionStore::upgrade)
            .zip(native)
        {
            if store.managed_native(id).unwrap_or(true) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "managed session requires agent.exec control",
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn legacy_harness(
        &self,
        harness: &AcpHarness,
        session_id: &str,
        context: &ResolvedTurnContext,
        model: Option<&str>,
        fork: Option<&WorkerSessionForkParams>,
    ) -> Result<AcpHarness, RpcError> {
        let (cwd, dirs, _, access, env, servers) = context;
        let (command, key) = harness.launch(model, cwd, dirs, *access, env, servers);
        // Even a legacy "read_only" request may use a launcher with no hard sandbox.
        let scope = if *access == AgentAccessLevel::Full {
            WriteScope::all()
        } else {
            WriteScope::resolve(cwd, dirs).unwrap_or_else(|_| WriteScope::all())
        };
        let claim = harness
            .pool()
            .legacy_workspace(
                &self.inner.workspaces,
                scope.legacy(),
                session_id,
                &key,
                fork,
            )
            .await?;
        Ok(harness.with_legacy_claim(claim, command, key))
    }

    pub(crate) fn reserve_execution(
        &self,
        scope: Option<WriteScope>,
        recovering: bool,
    ) -> Result<Reservation, Reason> {
        let workspace = scope
            .map(|s| {
                self.inner
                    .workspaces
                    .try_claim(s)
                    .ok_or(Reason::WorkspaceBusy)
            })
            .transpose()?;
        Ok(Reservation {
            _capacity: self
                .inner
                .capacity
                .reserve(recovering)
                .ok_or(Reason::Capacity)?,
            _workspace: workspace,
        })
    }

    pub(crate) fn prepare_execution(
        &self,
        worker: &Worker<'_>,
        session: &ExecSessionOpenValue,
        dirs: &[String],
        session_mcp: &[McpServerSpec],
        p: &ExecStartParams,
    ) -> Result<Prepared, Reason> {
        if worker.draining {
            return Err(Reason::Capacity);
        }
        if p.prompt.is_empty() || p.permission_timeout_ms == Some(0) {
            return Err(Reason::InvalidSpec);
        }
        let id = &session.effective_profile_id;
        let profile = worker
            .config
            .agent_profiles
            .get(id)
            .ok_or(Reason::AccessDenied)?;
        if p.access > profile.max_access || p.access > session.effective_access {
            return Err(Reason::AccessDenied);
        }
        if !Self::managed_access(profile, p.access) || p.model.is_some() || p.effort.is_some() {
            return Err(Reason::Unsupported);
        }
        let (cwd, extra_dirs, prompt, access, env, mcp_servers) =
            Self::validate_and_resolve_context(
                worker.sandbox,
                profile,
                Some(&session.effective_cwd),
                dirs,
                &p.prompt,
                p.access,
                &[],
                session_mcp,
            )
            .map_err(|e| {
                if e.kind() == ErrorKind::Forbidden {
                    Reason::AccessDenied
                } else {
                    Reason::InvalidSpec
                }
            })?;
        let launcher = Self::managed_launcher(profile, &env).ok_or(Reason::Unsupported)?;
        let scope = (access == AgentAccessLevel::Workspace)
            .then(|| WriteScope::resolve(&cwd, &extra_dirs))
            .transpose()
            .map_err(|_| Reason::Unsupported)?;
        let limits = self.inner.limits.read().unwrap().clone();
        let permission_timeout = Duration::from_millis(
            p.permission_timeout_ms
                .unwrap_or(DEFAULT_PERMISSION_TIMEOUT_MS),
        )
        .min(Duration::from_secs(limits.agent_max_turn_duration_s));
        Ok(Prepared {
            request: TurnRequest {
                turn_id: String::new(),
                session_id: p.binding.session_id.as_str().to_owned(),
                native_session_id: None,
                prompt,
                cwd,
                extra_dirs,
                access,
                env,
                mcp_servers,
                model: profile.default_model.clone(),
                effort: None,
                mode: None,
                config_overrides: BTreeMap::new(),
                resume_replay: AgentResumeReplayMode::None,
            },
            scope,
            launcher,
            harness: AcpHarness::new(
                id.clone(),
                profile.clone(),
                limits.agent_idle_timeout_s,
                limits.agent_cancel_grace_s,
                limits.agent_max_image_bytes,
            ),
            limits,
            sandbox: self.inner.sandbox.clone(),
            approval: p.approval_mode,
            permission_timeout,
        })
    }
}

pub(super) struct ManagedOutput {
    profile: String,
    pub(super) log: Arc<TurnEventLog>,
    pub(super) completed_at: Option<Instant>,
}

impl HarnessManager {
    // Called under the receipt lock after commit, so even the first attach can find the log.
    pub(crate) fn launch_execution(
        &self,
        job: Prepared,
        execution: Execution,
    ) -> std::sync::Weak<TurnEventLog> {
        let turn = job.request.turn_id.clone();
        let weak = Arc::downgrade(&self.inner);
        let log = TurnEventLog::managed(
            job.limits.agent_turn_event_buffer_bytes,
            Arc::new(move |delta| {
                if let Some(inner) = weak.upgrade() {
                    HarnessManager { inner }.adjust_global_budget(delta);
                }
            }),
        );
        self.inner.exec_outputs.lock().unwrap().insert(
            turn.clone(),
            ManagedOutput {
                profile: job.harness.profile_id().to_owned(),
                log: log.clone(),
                completed_at: None,
            },
        );
        let output = Arc::downgrade(&log);
        let manager = self.clone();
        tokio::spawn(async move {
            job.run(execution, log).await;
            if let Some(output) = manager.inner.exec_outputs.lock().unwrap().get_mut(&turn) {
                output.completed_at = Some(Instant::now());
            }
            manager.enforce_global_buffer_budget();
        });
        output
    }

    pub(crate) fn active_turn_count(&self) -> u32 {
        let legacy = self.active_turn_ids().len();
        let managed = self
            .inner
            .exec_outputs
            .lock()
            .unwrap()
            .values()
            .filter(|output| output.completed_at.is_none())
            .count();
        (legacy + managed) as u32
    }

    pub(crate) fn execution_output(
        &self,
        turn: &str,
        principal: &sheepcote_core::ports::PrincipalRecord,
    ) -> Result<Option<Arc<TurnEventLog>>, Reason> {
        let outputs = self.inner.exec_outputs.lock().unwrap();
        let Some(output) = outputs.get(turn) else {
            return Ok(None);
        };
        crate::security::check_agent_profile_allowed(principal, &output.profile)
            .map_err(|_| Reason::AccessDenied)?;
        Ok(Some(output.log.clone()))
    }
}

impl Prepared {
    async fn run(self, execution: Execution, log: Arc<TurnEventLog>) {
        let permissions = ScopedPermissions::new(
            execution.clone(),
            self.sandbox,
            &self.request,
            self.approval,
            self.permission_timeout,
        );
        self.harness
            .run_managed(
                self.launcher,
                self.request,
                execution,
                log,
                permissions,
                Duration::from_secs(self.limits.agent_max_turn_duration_s),
            )
            .await;
    }
}
