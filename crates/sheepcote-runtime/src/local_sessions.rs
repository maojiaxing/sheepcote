//! Redb-backed persistence for `WorkerRuntime` local agent sessions.
//!
//! Stored in `<worker.state_dir>/worker_sessions.redb` (separate from Cloud's `state.redb`
//! so standalone/local modes never contend on the same database lock).

use anyhow::{Context, Result};
use redb::{Database, DatabaseError, ReadableTable, TableDefinition};
use sheepcote_proto::methods::AgentSessionRecord;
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

impl LocalSessionStore {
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
                            // Clear stale in-flight turn state from before worker restart.
                            if rec.active_turn_id.is_some() || rec.active_turn_state.is_some() {
                                rec.active_turn_id = None;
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
