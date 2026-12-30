//! One cold, owned process tree per managed turn. Never reuse a legacy listener or idle pool.
use super::*;
use crate::harness::event_log::{TurnEventLog, TurnEventLogSink};
use crate::harness::workspace::WorkspaceClaim;
use crate::local_sessions::exec::Execution;
use sheepcote_proto::methods::{ExecCancelReason, ExecStopReason, ExecUsage};
use std::sync::OnceLock;
use tokio::time::timeout;

pub(super) struct Managed {
    pub(super) execution: Execution,
    native: OnceLock<String>,
    launcher: PathBuf,
    // Retain even failed protocol negotiations until each process has exit evidence.
    processes: Arc<tokio::sync::Mutex<Vec<Arc<AcpConn>>>>,
}

impl Managed {
    pub(super) async fn spawn(
        &self,
        command: &ResolvedAcpCommand,
        cwd: &Path,
        env: &BTreeMap<String, String>,
        secrets: Vec<String>,
        sink: Option<&Arc<dyn TurnEventSink>>,
    ) -> Result<Arc<AcpConn>, HarnessError> {
        let mut processes = self.processes.clone().lock_owned().await;
        if !self.execution.begin_spawn().await {
            return Err(HarnessError::Cancelled("start no longer authorized".into()));
        }
        // before_spawn must prove an empty log. A protocol fallback is still the same turn.
        if let Some(sink) = sink.filter(|_| processes.is_empty()) {
            sink.emit(AgentTurnStreamEvent::PhaseChanged {
                phase: AgentTurnPhase::Spawning,
                detail: Some(command.program.clone()),
            })
            .await;
        }
        let (program, args, cwd, env) = (
            self.launcher.clone(),
            command.args.clone(),
            cwd.to_owned(),
            env.clone(),
        );
        let execution = self.execution.clone();
        // Keep ownership in the blocking task even if the supervisor's grace period expires.
        tokio::task::spawn_blocking(move || {
            if execution.cancel.is_cancelled() {
                return Err(HarnessError::Cancelled("cancelled before spawn".into()));
            }
            let program = program
                .to_str()
                .ok_or_else(|| HarnessError::InvalidParams("invalid launcher path".into()))?;
            let conn = AcpConn::spawn(program, &args, &cwd, &env, secrets)?;
            processes.push(conn.clone());
            let _ = conn.execution.set(execution.clone());
            execution.track(&conn).map_err(|_| {
                HarnessError::Internal("could not register managed process group".into())
            })?;
            if execution.cancel.is_cancelled() {
                conn.force_kill_process_group_sync();
            }
            Ok(conn)
        })
        .await
        .map_err(|_| HarnessError::Internal("ACP launcher failed".into()))?
    }

    pub(super) async fn bind(&self, native: &str) -> Result<(), HarnessError> {
        self.execution
            .bind(native.to_owned())
            .await
            .map_err(|_| HarnessError::Protocol("managed session binding refused".into()))?;
        let _ = self.native.set(native.to_owned());
        Ok(())
    }

    async fn cancel(&self) {
        if let Some(native) = self.native.get() {
            let conn = self.processes.lock().await.last().cloned();
            if let Some(conn) = conn {
                let _ = conn
                    .notify("session/cancel", json!({ "sessionId": native }))
                    .await;
            }
        }
    }

    async fn reap(&self) -> bool {
        let Ok(mut processes) = timeout(Duration::from_secs(2), self.processes.lock()).await else {
            return false;
        };
        let mut exited = true;
        for conn in processes.drain(..) {
            exited &= conn.terminate_and_wait().await;
        }
        exited
    }
}

impl AcpHarness {
    pub(in crate::harness) fn with_legacy_claim(
        &self,
        claim: WorkspaceClaim,
        command: ResolvedAcpCommand,
        key: String,
    ) -> Self {
        Self {
            legacy: Some(LegacyLaunch {
                claim,
                command,
                key,
            }),
            ..self.clone()
        }
    }

    pub(crate) async fn run_managed(
        mut self,
        launcher: PathBuf,
        req: TurnRequest,
        execution: Execution,
        log: Arc<TurnEventLog>,
        permissions: Arc<dyn PermissionBroker>,
        deadline: Duration,
    ) {
        let managed = Arc::new(Managed {
            execution: execution.clone(),
            native: OnceLock::new(),
            launcher,
            processes: Default::default(),
        });
        self.managed = Some(managed.clone());
        self.profile.fallback_to_new_on_missing_session = false;
        let sink = TurnEventLogSink::new(log.clone(), None);
        let result = {
            let turn = self.run_turn(
                req,
                execution.cancel.clone(),
                sink,
                permissions,
                HostBridges::default(),
            );
            tokio::pin!(turn);
            let response = tokio::select! {
                biased;
                res = &mut turn => Some(res),
                _ = execution.cancel.cancelled() => {
                    execution.request_stop(ExecCancelReason::Shutdown).await;
                    None
                }
                _ = tokio::time::sleep(deadline) => {
                    execution.request_stop(ExecCancelReason::Timeout).await;
                    None
                }
            };
            match response {
                Some(res) => res,
                None => timeout(self.cancel_grace, async {
                    managed.cancel().await;
                    turn.await
                })
                .await
                .unwrap_or_else(|_| Err(HarnessError::Cancelled("cancel grace exceeded".into()))),
            }
        };
        log.mark_finished();
        let seq = log.latest_seq();
        let recorded = if let Ok(outcome) = &result {
            let reason = match outcome.stop_reason.as_str() {
                "cancelled" | "canceled" => ExecStopReason::Cancelled,
                "end_turn" | "completed" | "stop_sequence" | "max_tokens" => {
                    ExecStopReason::Completed
                }
                _ => ExecStopReason::Failed,
            };
            let usage = outcome.usage.as_ref().and_then(|u| {
                Some(ExecUsage {
                    input_tokens: u.input_tokens?.into(),
                    output_tokens: u.output_tokens?.into(),
                    context_tokens: u.context_used.map(Into::into),
                    context_limit: u.context_size.map(Into::into),
                })
            });
            execution
                .finish(reason, usage, seq, true)
                .await
                .unwrap_or(false)
        } else {
            false
        };
        let exited = managed.reap().await;
        // EOF/timeouts alone prove neither an outcome nor release. Only settle after reaping.
        let finished = recorded
            || (exited && result.is_err() && {
                let reason = if execution.cancel.is_cancelled() {
                    ExecStopReason::Cancelled
                } else if matches!(result, Err(HarnessError::Cancelled(_))) {
                    ExecStopReason::Interrupted
                } else {
                    ExecStopReason::Failed
                };
                execution
                    .finish(reason, None, seq, false)
                    .await
                    .unwrap_or(false)
            });
        if execution.settle(exited && finished).await.is_err() {
            tracing::warn!("managed execution settlement failed; retaining reservation");
        }
    }
}
