//! `machine` namespace service:
//! - Hub side: `add` (`--via` admin-only), `list`, `remove`, `register_tunnel`
//! - Worker side: `exec` (512 KiB capture cap + `WorkerLocalSandbox`) and
//!   `exec_stream` (byte-transparent framed stdio + negotiated `Stderr` frame + exit code `Close`)

use crate::hub_relay::{ConnectedMachine, HubRelay};
use crate::security::{HubPolicyEngine, WorkerLocalSandbox};
use crate::services::agent::AgentService;
use crate::services::events::EventBus;
use crate::session::{SessionHandle, SessionHandler, SessionRegistry};
use base64::Engine;
use sheepcote_core::ports::{CallContext, PrincipalRecord, TransportDialer};
use sheepcote_proto::frame::{ClosePayload, Frame, FrameKind};
use sheepcote_proto::methods::{
    EventPayload, FeatureFlag, MachineAddParams, MachineExecParams, MachineExecResult,
    MachineExecStreamParams, MachineExecStreamResult, MachineListResult, MachineRecord,
    MachineRegisterTunnelParams, MachineRegisterTunnelResult, MachineRemoveParams,
    MachineRemoveResult, WorkerEvent, MAX_EXEC_CAPTURE_BYTES,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use sheepcote_storage::{
    CommandResult, IdempotencyCommit, StorageCommand, StorageHandle, StoredMachineRecord,
};
use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

// ---- Hub-side Machine Management ----

#[allow(clippy::too_many_arguments)]
pub async fn hub_machine_add(
    storage: &StorageHandle,
    relay: &HubRelay,
    dialer: Option<&Arc<dyn TransportDialer>>,
    handler: Arc<dyn SessionHandler>,
    registry: SessionRegistry,
    events: EventBus,
    agents: AgentService,
    params: MachineAddParams,
    idempotency: Option<IdempotencyCommit>,
) -> Result<MachineRecord, RpcError> {
    if params.machine_id.trim().is_empty() || params.via_command.trim().is_empty() {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            "machine_id and via_command must be non-empty",
        ));
    }

    let stored = StoredMachineRecord {
        machine_id: params.machine_id.clone(),
        via_command: params.via_command.clone(),
        via_args: params.via_args.clone(),
        labels: params.labels.unwrap_or_default(),
    };
    let public = MachineRecord {
        machine_id: stored.machine_id.clone(),
        via_command: Some(stored.via_command.clone()),
        via_args: stored.via_args.clone(),
        labels: stored.labels.clone(),
        online: false,
        os: None,
        capabilities: Vec::new(),
    };

    let res = storage
        .execute_with_idempotency(
            StorageCommand::PutMachine {
                record: stored.clone(),
            },
            idempotency,
            serde_json::to_value(&public).ok(),
        )
        .await?;

    if let CommandResult::IdempotentReplay(v) = res {
        return serde_json::from_value(v)
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("replay decode: {e}")));
    }

    if let Some(d) = dialer {
        spawn_via_machine_supervisor(
            stored,
            storage.clone(),
            relay.clone(),
            Arc::clone(d),
            handler,
            registry,
            events,
            agents,
        );
    }

    Ok(public)
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_via_machine_supervisor(
    stored: StoredMachineRecord,
    storage: StorageHandle,
    relay: HubRelay,
    dialer: Arc<dyn TransportDialer>,
    handler: Arc<dyn SessionHandler>,
    registry: SessionRegistry,
    events: EventBus,
    agents: AgentService,
) {
    let on_connected: Arc<dyn Fn(String, SessionHandle) + Send + Sync> =
        Arc::new(move |mid: String, sess: SessionHandle| {
            let st = storage.clone();
            let ev = events.clone();
            let ag = agents.clone();
            tokio::spawn(async move {
                // Reconcile active terminals on the remote --via node
                if let Ok(resp) = sess.call_rpc("terminal.list", serde_json::json!({})).await {
                    if let Some(items) = resp
                        .result
                        .and_then(|v| v.get("items").cloned())
                        .and_then(|v| v.as_array().cloned())
                    {
                        let tids: Vec<String> = items
                            .iter()
                            .filter_map(|it| {
                                it.get("terminal_id")
                                    .and_then(|s| s.as_str())
                                    .map(ToString::to_string)
                            })
                            .collect();
                        let _ = st
                            .execute(StorageCommand::ReconcileMachineTerminals {
                                machine_id: mid.clone(),
                                active_terminal_ids: tids,
                            })
                            .await;
                    }
                }
                // Reconcile active agent turns on the remote --via node (R4)
                if let Ok(resp) = sess
                    .call_rpc("agent._worker_active_turns", serde_json::json!({}))
                    .await
                {
                    if let Some(live_ids) = resp
                        .result
                        .and_then(|v| v.get("active_turn_ids").cloned())
                        .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
                    {
                        ag.reconcile_machine_active_turns(&mid, &live_ids);
                    }
                }
                ev.publish(
                    EventPayload::MachineConnectionChanged {
                        machine_id: mid.clone(),
                        online: true,
                    },
                    None,
                );
                // Subscribe to remote terminal + agent events and route through unified `apply_worker_event` (R4)
                if let Ok(sub) = sess
                    .call_rpc(
                        "events.subscribe",
                        serde_json::json!({ "scopes": ["terminal", "agent"] }),
                    )
                    .await
                {
                    if let Some(ch) = sub
                        .result
                        .and_then(|v| v.get("channel").and_then(|c| c.as_u64()))
                    {
                        let mut rx = sess.register_channel(ch as u32, 64);
                        while let Some(frame) = rx.recv().await {
                            if frame.kind == FrameKind::Data {
                                if let Ok(env) = serde_json::from_slice::<
                                    sheepcote_proto::methods::EventEnvelope,
                                >(&frame.payload)
                                {
                                    if let Some(worker_ev) = payload_to_worker_event(env.payload) {
                                        ev.apply_worker_event(
                                            &ag,
                                            mid.clone(),
                                            worker_ev,
                                            env.trace_id,
                                        )
                                        .await;
                                    }
                                }
                                sess.send_credit(ch as u32, frame.payload.len() as u32);
                            } else if frame.kind == FrameKind::Close {
                                break;
                            }
                        }
                    }
                }
            });
        });

    relay.start_via_supervisor(
        stored.machine_id,
        stored.via_command,
        stored.via_args,
        dialer,
        handler,
        registry,
        Some(on_connected),
    );
}

pub async fn hub_machine_remove(
    storage: &StorageHandle,
    relay: &HubRelay,
    events: &EventBus,
    params: MachineRemoveParams,
    trace_id: Option<String>,
) -> Result<MachineRemoveResult, RpcError> {
    relay.stop_via_supervisor(&params.machine_id);
    let existed = match storage
        .execute(StorageCommand::DeleteMachine {
            machine_id: params.machine_id.clone(),
        })
        .await?
    {
        CommandResult::Bool(b) => b,
        _ => false,
    };
    if !existed {
        return Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("machine `{}` not found", params.machine_id),
        ));
    }
    events.publish(
        EventPayload::MachineConnectionChanged {
            machine_id: params.machine_id,
            online: false,
        },
        trace_id,
    );
    Ok(MachineRemoveResult { removed: true })
}

pub fn hub_machine_list(
    storage: &StorageHandle,
    relay: &HubRelay,
    policy: &HubPolicyEngine,
    principal: &PrincipalRecord,
) -> Result<MachineListResult, RpcError> {
    let mut by_id: BTreeMap<String, MachineRecord> = BTreeMap::new();

    for m in storage.list_machines()? {
        if policy
            .check_machine_allowed(principal, &m.machine_id)
            .is_err()
        {
            continue;
        }
        by_id.insert(
            m.machine_id.clone(),
            MachineRecord {
                machine_id: m.machine_id,
                via_command: Some(m.via_command),
                via_args: m.via_args,
                labels: m.labels,
                online: false,
                os: None,
                capabilities: Vec::new(),
            },
        );
    }

    for live in relay.list_connected_machines() {
        if policy
            .check_machine_allowed(principal, &live.machine_id)
            .is_err()
        {
            continue;
        }
        let entry = by_id
            .entry(live.machine_id.clone())
            .or_insert_with(|| MachineRecord {
                machine_id: live.machine_id.clone(),
                via_command: None,
                via_args: Vec::new(),
                labels: BTreeMap::new(),
                online: true,
                os: Some(live.os.clone()),
                capabilities: live.capabilities.clone(),
            });
        entry.online = true;
        entry.os = Some(live.os);
        entry.capabilities = live.capabilities;
    }

    Ok(MachineListResult {
        items: by_id.into_values().collect(),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn hub_register_tunnel(
    session: &SessionHandle,
    storage: &StorageHandle,
    relay: &HubRelay,
    policy: &HubPolicyEngine,
    events: &EventBus,
    agents: &AgentService,
    params: MachineRegisterTunnelParams,
    trace_id: Option<String>,
) -> Result<MachineRegisterTunnelResult, RpcError> {
    if params.machine_id.trim().is_empty() {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            "machine_id must not be empty",
        ));
    }
    policy.check_machine_allowed(session.principal(), &params.machine_id)?;

    relay.register_machine(ConnectedMachine {
        machine_id: params.machine_id.clone(),
        conn_id: session.conn_id(),
        session: session.clone(),
        capabilities: params.capabilities,
        os: params.os,
        is_via: false,
    });

    let pruned = match storage
        .execute(StorageCommand::ReconcileMachineTerminals {
            machine_id: params.machine_id.clone(),
            active_terminal_ids: params.active_terminal_ids,
        })
        .await?
    {
        CommandResult::Strings(v) => v,
        _ => Vec::new(),
    };

    // Reconcile active agent turns on tunnel reconnect / worker restart (R4)
    agents.reconcile_machine_active_turns(&params.machine_id, &params.active_turn_ids);

    events.publish(
        EventPayload::MachineConnectionChanged {
            machine_id: params.machine_id,
            online: true,
        },
        trace_id,
    );

    Ok(MachineRegisterTunnelResult {
        registered: true,
        pruned_terminal_ids: pruned,
    })
}

fn payload_to_worker_event(payload: EventPayload) -> Option<WorkerEvent> {
    match payload {
        EventPayload::TerminalStatusChanged {
            terminal_id,
            status,
            turn,
            ..
        } => Some(WorkerEvent::TerminalStatusChanged {
            terminal_id,
            status,
            turn,
        }),
        EventPayload::TerminalForegroundChanged {
            terminal_id,
            foreground,
            ..
        } => Some(WorkerEvent::TerminalForegroundChanged {
            terminal_id,
            foreground,
        }),
        EventPayload::TerminalExited {
            terminal_id,
            exit_code,
            signal,
            ..
        } => Some(WorkerEvent::TerminalExited {
            terminal_id,
            exit_code,
            signal,
        }),
        EventPayload::AgentSessionChanged {
            session_id,
            native_session_id,
            resolved_cwd,
            ..
        } => native_session_id.map(|nsid| WorkerEvent::AgentSessionUpdated {
            session_id,
            native_session_id: nsid,
            resolved_cwd,
        }),
        EventPayload::AgentTurnStateChanged {
            session_id,
            turn_id,
            state,
            stop_reason,
            ..
        } => Some(WorkerEvent::AgentTurnStateChanged {
            session_id,
            turn_id,
            state,
            stop_reason,
        }),
        _ => None,
    }
}

// ---- Worker-side Execution (`machine.exec` / `machine.exec_stream`) ----

pub async fn worker_machine_exec(
    sandbox: &Arc<RwLock<WorkerLocalSandbox>>,
    ctx: &CallContext,
    params: MachineExecParams,
) -> Result<MachineExecResult, RpcError> {
    let (child_env, resolved_cwd) = {
        let sb = sandbox.read().unwrap();
        sb.validate_exec(&params.argv)?;
        let cwd = match params.cwd.as_deref() {
            Some(c) => Some(sb.validate_path(c, false)?),
            None => None,
        };
        (sb.build_child_env(params.env.as_ref()), cwd)
    };

    let mut cmd = Command::new(&params.argv[0]);
    cmd.args(&params.argv[1..])
        .env_clear()
        .envs(child_env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = resolved_cwd {
        cmd.current_dir(dir);
    }

    let mut child = cmd.spawn().map_err(|e| {
        RpcError::from_kind(
            ErrorKind::Unavailable,
            format!("failed spawning `{}`: {e}", params.argv[0]),
        )
    })?;

    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();

    let out_task =
        tokio::spawn(async move { read_capped(&mut stdout, MAX_EXEC_CAPTURE_BYTES).await });
    let err_task =
        tokio::spawn(async move { read_capped(&mut stderr, MAX_EXEC_CAPTURE_BYTES).await });

    let mut timeout_ms = params.timeout_ms.unwrap_or(60_000);
    if let Some(cap) = ctx.max_blocking_timeout {
        timeout_ms = timeout_ms.min(cap.as_millis() as u64);
    }

    let status = match tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()).await {
        Ok(Ok(st)) => st,
        Ok(Err(e)) => {
            return Err(RpcError::from_kind(
                ErrorKind::Internal,
                format!("wait failed: {e}"),
            ));
        }
        Err(_) => {
            let _ = child.kill().await;
            return Err(RpcError::from_kind(
                ErrorKind::Unavailable,
                format!("machine.exec timed out after {timeout_ms}ms"),
            ));
        }
    };

    let (out_bytes, out_trunc) = out_task.await.unwrap_or((Vec::new(), false));
    let (err_bytes, err_trunc) = err_task.await.unwrap_or((Vec::new(), false));

    Ok(MachineExecResult {
        exit_code: status.code().unwrap_or(-1),
        stdout_b64: base64::engine::general_purpose::STANDARD.encode(&out_bytes),
        stderr_b64: base64::engine::general_purpose::STANDARD.encode(&err_bytes),
        truncated: out_trunc || err_trunc,
    })
}

async fn read_capped<R: AsyncReadExt + Unpin>(reader: &mut R, limit: usize) -> (Vec<u8>, bool) {
    let mut collected = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if collected.len() < limit {
                    let take = (limit - collected.len()).min(n);
                    collected.extend_from_slice(&buf[..take]);
                    if take < n {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
        }
    }
    (collected, truncated)
}

pub async fn worker_machine_exec_stream(
    sandbox: &Arc<RwLock<WorkerLocalSandbox>>,
    session: &SessionHandle,
    params: MachineExecStreamParams,
) -> Result<MachineExecStreamResult, RpcError> {
    let (child_env, resolved_cwd) = {
        let sb = sandbox.read().unwrap();
        sb.validate_exec(&params.argv)?;
        let cwd = match params.cwd.as_deref() {
            Some(c) => Some(sb.validate_path(c, false)?),
            None => None,
        };
        (sb.build_child_env(params.env.as_ref()), cwd)
    };

    let mut cmd = Command::new(&params.argv[0]);
    cmd.args(&params.argv[1..])
        .env_clear()
        .envs(child_env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = resolved_cwd {
        cmd.current_dir(dir);
    }

    let mut child = cmd.spawn().map_err(|e| {
        RpcError::from_kind(
            ErrorKind::Unavailable,
            format!("failed spawning `{}`: {e}", params.argv[0]),
        )
    })?;

    let ch = session.alloc_channel();
    let mut rx = session.register_channel(ch, 64);
    let merge_stderr = params.merge_stderr.unwrap_or(false);
    let use_stderr_frame = !merge_stderr && session.has_feature(&FeatureFlag::ExecStderrFrame);
    let stderr_kind = if use_stderr_frame {
        FrameKind::Stderr
    } else {
        FrameKind::Data
    };

    let mut child_stdin = child.stdin.take();
    let mut child_stdout = child.stdout.take().unwrap();
    let mut child_stderr = child.stderr.take().unwrap();

    // Pump client Data -> child stdin; Close -> drop child stdin (EOF)
    let sess_in = session.clone();
    tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            match frame.kind {
                FrameKind::Data => {
                    let n = frame.payload.len() as u32;
                    if let Some(ref mut sin) = child_stdin {
                        if sin.write_all(&frame.payload).await.is_err() {
                            child_stdin = None;
                        }
                    }
                    sess_in.send_credit(ch, n);
                }
                FrameKind::Close => {
                    drop(child_stdin.take());
                    break;
                }
                _ => {}
            }
        }
    });

    // Pump child stdout & stderr -> framed Ch >= 1, then send Close { exit_code, signal }
    let sess_out = session.clone();
    let sess_err = session.clone();
    let sess_wait = session.clone();

    let out_handle = tokio::spawn(async move {
        let mut buf = vec![0u8; sheepcote_proto::frame::DEFAULT_STREAM_CHUNK_LEN];
        loop {
            match child_stdout.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if !sess_out
                        .send_frame_paced(Frame::data(ch, bytes::Bytes::copy_from_slice(&buf[..n])))
                        .await
                    {
                        break;
                    }
                }
            }
        }
    });

    let err_handle = tokio::spawn(async move {
        let mut buf = vec![0u8; sheepcote_proto::frame::DEFAULT_STREAM_CHUNK_LEN];
        loop {
            match child_stderr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if !sess_err
                        .send_frame_paced(Frame::new(
                            ch,
                            stderr_kind,
                            bytes::Bytes::copy_from_slice(&buf[..n]),
                        ))
                        .await
                    {
                        break;
                    }
                }
            }
        }
    });

    tokio::spawn(async move {
        let status = child.wait().await.ok();
        let _ = tokio::join!(out_handle, err_handle);
        let (exit_code, signal) = match status {
            Some(st) => {
                #[cfg(unix)]
                let sig = {
                    use std::os::unix::process::ExitStatusExt;
                    st.signal().map(|s| format!("SIG{s}"))
                };
                #[cfg(not(unix))]
                let sig: Option<String> = None;
                (st.code(), sig)
            }
            None => (None, None),
        };
        sess_wait.send_close(
            ch,
            Some(&ClosePayload {
                code: Some(0),
                reason: Some("exited".into()),
                exit_code,
                signal,
                sha256: None,
            }),
        );
        sess_wait.unregister_channel(ch);
    });

    Ok(MachineExecStreamResult { channel: ch })
}
