//! Redb-backed persistence for `WorkerRuntime` local agent sessions.
//!
//! Stored in `<worker.state_dir>/worker_sessions.redb` (separate from Cloud's `state.redb`
//! so standalone/local modes never contend on the same database lock).

use anyhow::{Context, Result};
use redb::{Database, DatabaseError, ReadableTable, TableDefinition};
use sheepcote_proto::methods::{AgentSessionRecord, AgentTurnState};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

const WORKER_AGENT_SESSIONS: TableDefinition<&str, &[u8]> =
    TableDefinition::new("worker_agent_sessions");

struct LocalSessionStoreInner {
    db: Option<Database>,
    sessions: HashMap<String, AgentSessionRecord>,
}

#[derive(Clone)]
pub(crate) struct LocalSessionStore {
    inner: Arc<Mutex<LocalSessionStoreInner>>,
}

/// Non-owning handle so long-lived background tasks never keep `worker_sessions.redb` locked.
#[derive(Clone)]
pub(crate) struct WeakLocalSessionStore {
    inner: std::sync::Weak<Mutex<LocalSessionStoreInner>>,
}

impl WeakLocalSessionStore {
    pub(crate) fn upgrade(&self) -> Option<LocalSessionStore> {
        self.inner
            .upgrade()
            .map(|inner| LocalSessionStore { inner })
    }
}

impl LocalSessionStore {
    pub(crate) fn downgrade(&self) -> WeakLocalSessionStore {
        WeakLocalSessionStore {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Opens `worker_sessions.redb`. When `strict_lock` is true (managed Worker, §7.2),
    /// database lock conflicts fail readiness instead of falling back to ephemeral memory.
    pub(crate) fn open_with_lock_policy(state_dir: &Path, strict_lock: bool) -> Result<Self> {
        let db_path = state_dir.join("worker_sessions.redb");
        let db = match Database::create(&db_path) {
            Ok(db) => db,
            Err(DatabaseError::DatabaseAlreadyOpen) if !strict_lock => {
                // Unmanaged/test secondary WorkerRuntime sharing state_dir: ephemeral fallback.
                tracing::warn!(
                    path = %db_path.display(),
                    "worker_sessions.redb already open; using ephemeral in-memory session store"
                );
                return Ok(Self {
                    inner: Arc::new(Mutex::new(LocalSessionStoreInner {
                        db: None,
                        sessions: HashMap::new(),
                    })),
                });
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "failed to open worker sessions redb at {}",
                        db_path.display()
                    )
                });
            }
        };

        let mut sessions = HashMap::new();
        let mut stale_ids = Vec::new();
        {
            let write_txn = db.begin_write()?;
            {
                let table = write_txn.open_table(WORKER_AGENT_SESSIONS)?;
                for entry in table.iter()? {
                    let (k, v) = entry?;
                    match serde_json::from_slice::<AgentSessionRecord>(v.value()) {
                        Ok(mut rec) => {
                            // Clear stale in-flight turn state from before worker restart and mark
                            // the interrupted turn so reconnecting clients know side effects are unknown.
                            if rec.active_turn_id.is_some() || rec.active_turn_state.is_some() {
                                if let Some(tid) = rec.active_turn_id.take() {
                                    rec.last_turn_id = Some(tid);
                                    rec.last_turn_state = Some(AgentTurnState::Failed);
                                    rec.last_turn_interrupted = true;
                                }
                                rec.active_turn_state = None;
                                stale_ids.push(rec.session_id.clone());
                            }
                            sessions.insert(rec.session_id.clone(), rec);
                        }
                        Err(e) => {
                            tracing::warn!(
                                session_id = k.value(),
                                error = %e,
                                "skipping corrupt worker agent session record in redb"
                            );
                        }
                    }
                }
            }
            if !stale_ids.is_empty() {
                let mut table = write_txn.open_table(WORKER_AGENT_SESSIONS)?;
                for sid in stale_ids {
                    if let Some(rec) = sessions.get(&sid) {
                        let bytes = serde_json::to_vec(rec)?;
                        table.insert(sid.as_str(), bytes.as_slice())?;
                    }
                }
            }
            write_txn.commit()?;
        }

        Ok(Self {
            inner: Arc::new(Mutex::new(LocalSessionStoreInner {
                db: Some(db),
                sessions,
            })),
        })
    }

    pub(crate) fn upsert(&self, record: AgentSessionRecord) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(ref db) = inner.db {
            persist_record(db, &record)?;
        }
        inner.sessions.insert(record.session_id.clone(), record);
        Ok(())
    }

    pub(crate) fn update<R>(
        &self,
        session_id: &str,
        f: impl FnOnce(&mut AgentSessionRecord) -> R,
    ) -> Option<R> {
        let mut inner = self.inner.lock().unwrap();
        let updated = {
            let rec = inner.sessions.get_mut(session_id)?;
            let out = f(rec);
            (rec.clone(), out)
        };
        if let Some(ref db) = inner.db {
            if let Err(e) = persist_record(db, &updated.0) {
                tracing::warn!(
                    session_id,
                    error = %e,
                    "failed persisting updated worker agent session to redb"
                );
            }
        }
        Some(updated.1)
    }

    pub(crate) fn get(&self, session_id: &str) -> Option<AgentSessionRecord> {
        self.inner.lock().unwrap().sessions.get(session_id).cloned()
    }

    pub(crate) fn list(&self) -> Vec<AgentSessionRecord> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .values()
            .cloned()
            .collect()
    }
}

fn persist_record(db: &Database, record: &AgentSessionRecord) -> Result<()> {
    let bytes = serde_json::to_vec(record)?;
    let write_txn = db.begin_write()?;
    {
        let mut table = write_txn.open_table(WORKER_AGENT_SESSIONS)?;
        table.insert(record.session_id.as_str(), bytes.as_slice())?;
    }
    write_txn.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_proto::methods::{AgentAccessLevel, AgentSessionState};
    use std::collections::BTreeMap;

    #[test]
    fn reopen_marks_stale_active_turn_as_interrupted_and_persists() {
        let dir = tempfile::tempdir().unwrap();

        {
            let store = LocalSessionStore::open_with_lock_policy(dir.path(), true).unwrap();
            let rec = AgentSessionRecord {
                session_id: "as_crash_1".into(),
                owner_principal_id: "local-admin".into(),
                owner_user_id: Some("default".into()),
                machine_id: "local".into(),
                profile_id: "pi".into(),
                bound_agent_id: None,
                forked_from_session_id: None,
                parent_session_id: None,
                parent_turn_id: None,
                parent_tool_call_id: None,
                role_label: None,
                native_session_id: Some("nat_1".into()),
                cwd: Some("/tmp".into()),
                extra_dirs: vec![],
                model: None,
                access: AgentAccessLevel::Workspace,
                state: AgentSessionState::Active,
                labels: BTreeMap::new(),
                created_at_ms: 1000,
                updated_at_ms: 1000,
                active_turn_id: Some("at_inflight".into()),
                active_turn_state: Some(AgentTurnState::Running),
                last_turn_id: None,
                last_turn_state: None,
                last_turn_seq: Some(5),
                last_turn_interrupted: false,
            };
            store.upsert(rec).unwrap();
        }

        // Simulate Worker restart: reopening redb must transition active_turn -> interrupted last_turn.
        {
            let reopened = LocalSessionStore::open_with_lock_policy(dir.path(), true).unwrap();
            let rec = reopened.get("as_crash_1").unwrap();
            assert_eq!(rec.active_turn_id, None);
            assert_eq!(rec.active_turn_state, None);
            assert_eq!(rec.last_turn_id.as_deref(), Some("at_inflight"));
            assert_eq!(rec.last_turn_state, Some(AgentTurnState::Failed));
            assert_eq!(rec.last_turn_seq, Some(5));
            assert!(rec.last_turn_interrupted);
        }

        // Reopening again must keep the persisted interrupted state intact.
        let reopened2 = LocalSessionStore::open_with_lock_policy(dir.path(), true).unwrap();
        let rec2 = reopened2.get("as_crash_1").unwrap();
        assert_eq!(rec2.last_turn_id.as_deref(), Some("at_inflight"));
        assert_eq!(rec2.last_turn_state, Some(AgentTurnState::Failed));
        assert!(rec2.last_turn_interrupted);
    }
}
