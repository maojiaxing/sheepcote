//! Pure-metadata adaptive Group Commit single-writer Actor and `StorageHandle`.

use crate::migrations::validate_and_migrate_default;
use crate::schema::*;
use anyhow::{Context, Result};
use redb::{Database, ReadableTable, ReadableTableMetadata, Table};
use serde::{Deserialize, Serialize};
use sheepcote_proto::methods::{
    AgentSessionRecord, AgentSessionState, AgentTurnState, InboxMessage, InboxState,
    PrincipalRecord, StoreRef,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use tokio::sync::oneshot;

/// Monotonic wall-clock anchored to Unix Epoch ms at boot to resist NTP jumps.
#[derive(Debug, Clone)]
pub struct MonotonicClock {
    boot_unix_ms: u64,
    boot_instant: Instant,
}

impl Default for MonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock {
    pub fn new() -> Self {
        let boot_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            boot_unix_ms,
            boot_instant: Instant::now(),
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.boot_unix_ms
            .saturating_add(self.boot_instant.elapsed().as_millis() as u64)
    }
}

/// Optional atomic idempotency record attached to a Cloud authoritative write command.
#[derive(Debug, Clone)]
pub struct IdempotencyCommit {
    pub principal_id: String,
    pub method: String,
    pub key: String,
    pub params_hash: String,
    pub expires_at_ms: u64,
}

/// In-memory hot indexes synchronized on every write commit.
#[derive(Debug, Default)]
pub struct HotIndexes {
    pub principals: BTreeMap<String, PrincipalRecord>,
    pub pubkey_to_principal: HashMap<String, String>,
    pub cert_to_principal: HashMap<String, String>,
    pub agents: BTreeMap<String, StoredAgentRecord>,
}

impl HotIndexes {
    pub fn rebuild_principal_lookups(&mut self) {
        self.pubkey_to_principal.clear();
        self.cert_to_principal.clear();
        for (id, p) in &self.principals {
            for fp in &p.pubkey_fingerprints {
                self.pubkey_to_principal.insert(fp.clone(), id.clone());
            }
            for cert in &p.cert_sha256_fingerprints {
                self.cert_to_principal
                    .insert(cert.to_ascii_lowercase(), id.clone());
            }
        }
    }

    pub fn find_by_token_hash(&self, candidate_hash_hex: &str) -> Option<PrincipalRecord> {
        let cand_bytes = candidate_hash_hex.as_bytes();
        let mut matched: Option<PrincipalRecord> = None;
        for p in self.principals.values() {
            for stored in &p.token_hashes {
                let stored_bytes = stored.as_bytes();
                if stored_bytes.len() == cand_bytes.len()
                    && bool::from(stored_bytes.ct_eq(cand_bytes))
                {
                    matched = Some(p.clone());
                }
            }
        }
        matched
    }
}

/// Strongly-typed metadata write commands executed exclusively by the Group Commit Actor.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum StorageCommand {
    BootstrapPrincipals {
        records: Vec<PrincipalRecord>,
    },
    UpsertPrincipal {
        record: PrincipalRecord,
    },
    DeletePrincipal {
        principal_id: String,
    },
    CreateEnrollmentToken {
        record: EnrollmentTokenRecord,
    },
    ConsumeEnrollmentToken {
        token_hash: String,
        machine_id: String,
        ssh_pubkey_fp: String,
        new_principal_id: String,
        new_bearer_hash: String,
        now_ms: u64,
    },
    PutMachine {
        record: StoredMachineRecord,
    },
    DeleteMachine {
        machine_id: String,
    },
    UpsertTerminalActive {
        machine_id: String,
        terminal_id: String,
        ownership: ActiveTerminalOwnership,
    },
    UpdateTerminalLabels {
        machine_id: String,
        terminal_id: String,
        labels: BTreeMap<String, String>,
    },
    RemoveTerminalActive {
        machine_id: String,
        terminal_id: String,
    },
    ReconcileMachineTerminals {
        machine_id: String,
        active_terminal_ids: Vec<String>,
    },
    UpsertAgent {
        record: StoredAgentRecord,
        caller_principal_id: String,
        caller_is_admin: bool,
    },
    DeleteAgent {
        agent_id: String,
        caller_principal_id: String,
        caller_is_admin: bool,
        force: bool,
        now_ms: u64,
    },
    UpsertAgentSession {
        record: AgentSessionRecord,
        caller_principal_id: String,
        caller_is_admin: bool,
    },
    UpdateAgentSessionMeta {
        session_id: String,
        machine_id: String,
        native_session_id: Option<String>,
        resolved_cwd: Option<String>,
        updated_at_ms: u64,
    },
    UpdateAgentSessionLastTurn {
        session_id: String,
        machine_id: String,
        last_turn_id: String,
        last_turn_state: AgentTurnState,
        last_turn_seq: Option<u64>,
        last_turn_interrupted: bool,
        updated_at_ms: u64,
    },
    CloseAgentSession {
        session_id: String,
        caller_principal_id: String,
        caller_is_admin: bool,
        updated_at_ms: u64,
    },
    InboxSend {
        messages: Vec<InboxMessage>,
        /// `(StoreRef, caller_has_read_permission)` verified atomically in Tx.
        attachments_to_verify: Vec<(StoreRef, bool)>,
        now_ms: u64,
    },
    InboxPollClaim {
        agent_id: String,
        now_ms: u64,
        lease_duration_ms: u64,
        lease_id: String,
    },
    InboxAck {
        msg_id: String,
        lease_id: String,
        now_ms: u64,
        ack_lease_ms: u64,
    },
    InboxHold {
        msg_id: String,
        lease_id: String,
        extend_ms: u64,
        max_extend_ms: u64,
        max_total_ms: u64,
        now_ms: u64,
    },
    InboxRelease {
        msg_id: String,
        lease_id: String,
        reason: Option<String>,
        now_ms: u64,
        max_releases: u32,
        base_backoff_ms: u64,
        max_backoff_ms: u64,
    },
    InboxReply {
        msg_id: String,
        lease_id: String,
        payload: serde_json::Value,
        attachments: Vec<StoreRef>,
        attachments_readable: Vec<bool>,
        now_ms: u64,
    },
    InboxFail {
        msg_id: String,
        lease_id: String,
        reason: String,
        now_ms: u64,
    },
    InboxCancel {
        msg_id: String,
        caller_principal_id: String,
        caller_is_admin: bool,
        now_ms: u64,
    },
    SweepExpiredLeases {
        msg_ids: Vec<String>,
        now_ms: u64,
        max_retries: u32,
    },
    StorePutInline {
        namespace: String,
        key: String,
        bytes: Vec<u8>,
        sha256: String,
        expected_version: Option<u64>,
        ttl_seconds: Option<u64>,
        content_encoding: Option<String>,
        now_ms: u64,
    },
    StorePutDiskBlob {
        namespace: String,
        key: String,
        size_bytes: u64,
        sha256: String,
        expected_version: Option<u64>,
        ttl_seconds: Option<u64>,
        content_encoding: Option<String>,
        now_ms: u64,
    },
    StoreDelete {
        namespace: String,
        key: String,
        expected_version: Option<u64>,
        tombstone_ttl_ms: u64,
        now_ms: u64,
    },
    CreateUploadSession {
        session: UploadSession,
    },
    PinUploadBlob {
        upload_id: String,
        sha256: String,
    },
    FinalizeUploadStore {
        upload_id: String,
        sha256: String,
        size_bytes: u64,
        inline_bytes: Option<Vec<u8>>,
        now_ms: u64,
    },
    DeleteUploadSession {
        upload_id: String,
    },
    MarkGcCandidates {
        sha256s: Vec<String>,
        now_ms: u64,
    },
    ConfirmGcDelete {
        sha256: String,
        grace_cutoff_ms: u64,
    },
    PurgeExpiredBatch {
        enrollment_tokens: Vec<String>,
        archive_msg_ids: Vec<String>,
        idempotency_keys: Vec<(String, String, String)>,
        store_keys: Vec<(String, String)>,
        inline_blobs: Vec<String>,
        upload_ids: Vec<String>,
        closed_agent_session_ids: Vec<String>,
    },
    RecordIdempotencyOnly,
}

/// Typed result variants returned by `StorageCommand` execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CommandResult {
    Unit,
    Bool(bool),
    Strings(Vec<String>),
    Principal(PrincipalRecord),
    Agent(StoredAgentRecord),
    AgentSession(AgentSessionRecord),
    Machine(StoredMachineRecord),
    InboxMessage(InboxMessage),
    OptionalInboxMessage(Option<InboxMessage>),
    InboxMessages(Vec<InboxMessage>),
    InboxCancelOutcome {
        message: InboxMessage,
        notify_cancel_requested: bool,
    },
    StoreMeta(StoredStoreMeta),
    UploadSession(UploadSession),
    IdempotentReplay(serde_json::Value),
}

struct ActorEnvelope {
    cmd: StorageCommand,
    idempotency: Option<IdempotencyCommit>,
    /// Optional explicit JSON value stored in `idempotency_keys` on success.
    idempotency_response: Option<serde_json::Value>,
    reply: oneshot::Sender<Result<CommandResult, RpcError>>,
}

/// Summary statistics for `system.inspect`.
#[derive(Debug, Clone, Default)]
pub struct StorageInspectStats {
    pub held_leases_count: u32,
    pub oldest_held_lease_age_s: u64,
    pub gc_pending_count: u32,
}

struct StorageInner {
    db: ManuallyDrop<Arc<Database>>,
    state_dir: PathBuf,
    tx: ManuallyDrop<std::sync::mpsc::Sender<ActorEnvelope>>,
    hot: Arc<RwLock<HotIndexes>>,
    clock: MonotonicClock,
    last_batch_size: Arc<std::sync::atomic::AtomicUsize>,
    actor_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for StorageInner {
    fn drop(&mut self) {
        // Drop sender first to signal `sheepcote-redb-actor` to drain & exit,
        // then drop our Database reference and join the actor thread so the
        // redb file lock is guaranteed released before `drop()` returns.
        unsafe {
            ManuallyDrop::drop(&mut self.tx);
            ManuallyDrop::drop(&mut self.db);
        }
        if let Some(handle) = self.actor_thread.get_mut().ok().and_then(Option::take) {
            let _ = handle.join();
        }
    }
}

/// Concrete storage handle combining Group Commit write Actor, concurrent short ReadTransactions,
/// and synchronized in-memory hot indexes.
#[derive(Clone)]
pub struct StorageHandle {
    inner: Arc<StorageInner>,
}

pub type ActiveTerminalEntry = ((String, String), ActiveTerminalOwnership);
type BatchReplyEntry = (
    oneshot::Sender<Result<CommandResult, RpcError>>,
    Result<CommandResult, RpcError>,
);

impl StorageHandle {
    /// Opens (or creates) `<state_dir>/state.redb`, runs schema validation/migrations,
    /// loads hot indexes, and spawns the dedicated Group Commit Actor OS thread.
    pub fn open(state_dir: &Path, max_batch: usize) -> Result<Self> {
        std::fs::create_dir_all(state_dir)
            .with_context(|| format!("failed to create state_dir {}", state_dir.display()))?;
        std::fs::create_dir_all(state_dir.join("blobs"))?;
        std::fs::create_dir_all(state_dir.join("staging"))?;

        let db_path = state_dir.join("state.redb");
        let db = Database::create(&db_path)
            .with_context(|| format!("failed to open redb at {}", db_path.display()))?;
        let (db, _version) = validate_and_migrate_default(db, &db_path)?;

        let db = Arc::new(db);
        let hot = Arc::new(RwLock::new(load_hot_indexes(&db)?));
        let last_batch_size = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (tx, rx) = std::sync::mpsc::channel::<ActorEnvelope>();

        let actor_db = Arc::clone(&db);
        let actor_hot = Arc::clone(&hot);
        let actor_batch = Arc::clone(&last_batch_size);
        let max_batch = max_batch.max(1);

        let handle = std::thread::Builder::new()
            .name("sheepcote-redb-actor".to_string())
            .spawn(move || {
                run_actor_loop(actor_db, actor_hot, actor_batch, rx, max_batch);
            })
            .context("failed to spawn sheepcote-redb-actor thread")?;

        Ok(Self {
            inner: Arc::new(StorageInner {
                db: ManuallyDrop::new(db),
                state_dir: state_dir.to_path_buf(),
                tx: ManuallyDrop::new(tx),
                hot,
                clock: MonotonicClock::new(),
                last_batch_size,
                actor_thread: Mutex::new(Some(handle)),
            }),
        })
    }

    pub fn state_dir(&self) -> &Path {
        &self.inner.state_dir
    }

    pub fn clock(&self) -> &MonotonicClock {
        &self.inner.clock
    }

    pub fn now_ms(&self) -> u64 {
        self.inner.clock.now_ms()
    }

    pub fn last_batch_size(&self) -> usize {
        self.inner
            .last_batch_size
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn hot_indexes(&self) -> &Arc<RwLock<HotIndexes>> {
        &self.inner.hot
    }

    /// Executes a write command via the Group Commit Actor.
    pub async fn execute(&self, cmd: StorageCommand) -> Result<CommandResult, RpcError> {
        self.execute_with_idempotency(cmd, None, None).await
    }

    /// Executes a write command with an optional atomic `idempotency_keys` check & commit.
    pub async fn execute_with_idempotency(
        &self,
        cmd: StorageCommand,
        idempotency: Option<IdempotencyCommit>,
        idempotency_response: Option<serde_json::Value>,
    ) -> Result<CommandResult, RpcError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner
            .tx
            .send(ActorEnvelope {
                cmd,
                idempotency,
                idempotency_response,
                reply: reply_tx,
            })
            .map_err(|_| RpcError::from_kind(ErrorKind::Internal, "storage actor stopped"))?;
        reply_rx
            .await
            .map_err(|_| RpcError::from_kind(ErrorKind::Internal, "storage actor dropped reply"))?
    }

    // ---- Concurrent Short ReadTransaction Queries ----

    pub fn get_idempotency(
        &self,
        principal_id: &str,
        method: &str,
        key: &str,
        now_ms: u64,
    ) -> Result<Option<TerminalIdempotencyRecord>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(IDEMPOTENCY_KEYS).map_err(map_redb)?;
        let Some(val) = table.get((principal_id, method, key)).map_err(map_redb)? else {
            return Ok(None);
        };
        let rec: TerminalIdempotencyRecord =
            serde_json::from_slice(val.value()).map_err(map_json)?;
        if now_ms >= rec.expires_at_ms {
            return Ok(None);
        }
        Ok(Some(rec))
    }

    pub fn get_principal(&self, principal_id: &str) -> Option<PrincipalRecord> {
        self.inner
            .hot
            .read()
            .ok()
            .and_then(|g| g.principals.get(principal_id).cloned())
    }

    pub fn list_principals(&self) -> Vec<PrincipalRecord> {
        self.inner
            .hot
            .read()
            .map(|g| g.principals.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn verify_ssh_pubkey(&self, fp: &str) -> Option<PrincipalRecord> {
        let g = self.inner.hot.read().ok()?;
        let id = g.pubkey_to_principal.get(fp)?;
        g.principals.get(id).cloned()
    }

    pub fn verify_mtls_cert(&self, der_sha256: &str) -> Option<PrincipalRecord> {
        let g = self.inner.hot.read().ok()?;
        let id = g.cert_to_principal.get(&der_sha256.to_ascii_lowercase())?;
        g.principals.get(id).cloned()
    }

    pub fn verify_token_hash(&self, token_hash_hex: &str) -> Option<PrincipalRecord> {
        self.inner
            .hot
            .read()
            .ok()
            .and_then(|g| g.find_by_token_hash(token_hash_hex))
    }

    pub fn list_machines(&self) -> Result<Vec<StoredMachineRecord>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(MACHINES).map_err(map_redb)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(map_redb)? {
            let (_, v) = entry.map_err(map_redb)?;
            out.push(serde_json::from_slice(v.value()).map_err(map_json)?);
        }
        Ok(out)
    }

    pub fn get_machine(&self, machine_id: &str) -> Result<Option<StoredMachineRecord>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(MACHINES).map_err(map_redb)?;
        let Some(v) = table.get(machine_id).map_err(map_redb)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?))
    }

    pub fn get_terminal_owner(
        &self,
        machine_id: &str,
        terminal_id: &str,
    ) -> Result<Option<ActiveTerminalOwnership>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
        let Some(v) = table.get((machine_id, terminal_id)).map_err(map_redb)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?))
    }

    pub fn list_terminals_active(&self) -> Result<Vec<ActiveTerminalEntry>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(map_redb)? {
            let (k, v) = entry.map_err(map_redb)?;
            let (mid, tid) = k.value();
            let own: ActiveTerminalOwnership =
                serde_json::from_slice(v.value()).map_err(map_json)?;
            out.push(((mid.to_string(), tid.to_string()), own));
        }
        Ok(out)
    }

    pub fn get_agent(&self, agent_id: &str) -> Option<StoredAgentRecord> {
        self.inner
            .hot
            .read()
            .ok()
            .and_then(|g| g.agents.get(agent_id).cloned())
    }

    pub fn list_agents(&self) -> Vec<StoredAgentRecord> {
        self.inner
            .hot
            .read()
            .map(|g| g.agents.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn get_agent_session(
        &self,
        session_id: &str,
    ) -> Result<Option<AgentSessionRecord>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
        let Some(v) = table.get(session_id).map_err(map_redb)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?))
    }

    pub fn list_agent_sessions(&self) -> Result<Vec<AgentSessionRecord>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(map_redb)? {
            let (_, v) = entry.map_err(map_redb)?;
            out.push(serde_json::from_slice(v.value()).map_err(map_json)?);
        }
        Ok(out)
    }

    /// Reads an inbox message from `inbox_active`, automatically falling back to `inbox_archive`.
    pub fn get_inbox_message(&self, msg_id: &str) -> Result<Option<InboxMessage>, RpcError> {
        let tx = self.begin_read()?;
        let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        if let Some(v) = active.get(msg_id).map_err(map_redb)? {
            return Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?));
        }
        let archive = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
        if let Some(v) = archive.get(msg_id).map_err(map_redb)? {
            return Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?));
        }
        Ok(None)
    }

    pub fn list_inbox_messages(
        &self,
        include_archived: bool,
    ) -> Result<Vec<InboxMessage>, RpcError> {
        let tx = self.begin_read()?;
        let mut out: Vec<InboxMessage> = Vec::new();
        let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        for entry in active.iter().map_err(map_redb)? {
            let (_, v) = entry.map_err(map_redb)?;
            out.push(serde_json::from_slice(v.value()).map_err(map_json)?);
        }
        if include_archived {
            let archive = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
            for entry in archive.iter().map_err(map_redb)? {
                let (_, v) = entry.map_err(map_redb)?;
                out.push(serde_json::from_slice(v.value()).map_err(map_json)?);
            }
        }
        out.sort_by(|a, b| a.msg_id.cmp(&b.msg_id));
        Ok(out)
    }

    pub fn get_store_meta(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<Option<StoredStoreMeta>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(STORE_META).map_err(map_redb)?;
        let Some(v) = table.get((namespace, key)).map_err(map_redb)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?))
    }

    pub fn list_store_meta(
        &self,
        namespace: &str,
        prefix: Option<&str>,
        now_ms: u64,
    ) -> Result<Vec<StoredStoreMeta>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(STORE_META).map_err(map_redb)?;
        let mut out = Vec::new();
        for entry in table.range((namespace, "")..).map_err(map_redb)? {
            let (k, v) = entry.map_err(map_redb)?;
            let (ns, key) = k.value();
            if ns != namespace {
                break;
            }
            if let Some(p) = prefix {
                if !key.starts_with(p) {
                    continue;
                }
            }
            let meta: StoredStoreMeta = serde_json::from_slice(v.value()).map_err(map_json)?;
            if meta.is_live(now_ms) {
                out.push(meta);
            }
        }
        Ok(out)
    }

    pub fn get_inline_blob(&self, sha256: &str) -> Result<Option<Vec<u8>>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(INLINE_BLOBS).map_err(map_redb)?;
        Ok(table
            .get(sha256)
            .map_err(map_redb)?
            .map(|v| v.value().to_vec()))
    }

    pub fn get_active_upload(&self, upload_id: &str) -> Result<Option<UploadSession>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
        let Some(v) = table.get(upload_id).map_err(map_redb)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(v.value()).map_err(map_json)?))
    }

    pub fn list_gc_candidates(&self) -> Result<Vec<(String, u64)>, RpcError> {
        let tx = self.begin_read()?;
        let table = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(map_redb)? {
            let (k, v) = entry.map_err(map_redb)?;
            out.push((k.value().to_string(), v.value()));
        }
        Ok(out)
    }

    /// Short read transaction checking which SHA-256 digests in a chunk are unreferenced.
    pub fn find_unreferenced_blobs(&self, sha256s: &[String]) -> Result<Vec<String>, RpcError> {
        let tx = self.begin_read()?;
        let store_by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
        let inbox_by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
        let active_uploads = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;

        let mut pinned_uploads = HashSet::new();
        for entry in active_uploads.iter().map_err(map_redb)? {
            let (_, v) = entry.map_err(map_redb)?;
            if let Ok(sess) = serde_json::from_slice::<UploadSession>(v.value()) {
                if let Some(sha) = sess.finalized_sha256 {
                    pinned_uploads.insert(sha);
                }
            }
        }

        let mut unreferenced = Vec::new();
        for sha in sha256s {
            if pinned_uploads.contains(sha) {
                continue;
            }
            if has_store_blob_ref(&store_by_blob, sha)? {
                continue;
            }
            if has_inbox_blob_ref(&inbox_by_blob, sha)? {
                continue;
            }
            unreferenced.push(sha.clone());
        }
        Ok(unreferenced)
    }

    pub fn inspect_stats(&self, now_ms: u64) -> Result<StorageInspectStats, RpcError> {
        let tx = self.begin_read()?;
        let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        let mut held_leases_count = 0u32;
        let mut oldest_held_age_ms = 0u64;
        for entry in active.iter().map_err(map_redb)? {
            let (_, v) = entry.map_err(map_redb)?;
            if let Ok(msg) = serde_json::from_slice::<InboxMessage>(v.value()) {
                if msg.state == InboxState::Held {
                    held_leases_count += 1;
                    let age = now_ms.saturating_sub(msg.created_at_ms);
                    if age > oldest_held_age_ms {
                        oldest_held_age_ms = age;
                    }
                }
            }
        }
        let gc = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
        let gc_pending_count = gc.len().map_err(map_redb)? as u32;
        Ok(StorageInspectStats {
            held_leases_count,
            oldest_held_lease_age_s: oldest_held_age_ms / 1000,
            gc_pending_count,
        })
    }

    /// 1s cadence: scans expired leases in a short `ReadTransaction` and commits bounded batches.
    pub async fn sweep_expired_leases(
        &self,
        now_ms: u64,
        max_retries: u32,
    ) -> Result<Vec<InboxMessage>, RpcError> {
        let expired_ids: Vec<String> = {
            let tx = self.begin_read()?;
            let lease_idx = tx.open_table(INBOX_BY_LEASE).map_err(map_redb)?;
            let mut ids = Vec::new();
            for entry in lease_idx
                .range(..=(now_ms, "\u{10ffff}"))
                .map_err(map_redb)?
            {
                let (k, _) = entry.map_err(map_redb)?;
                ids.push(k.value().1.to_string());
                if ids.len() >= 256 {
                    break;
                }
            }
            ids
        };

        if expired_ids.is_empty() {
            return Ok(Vec::new());
        }

        match self
            .execute(StorageCommand::SweepExpiredLeases {
                msg_ids: expired_ids,
                now_ms,
                max_retries,
            })
            .await?
        {
            CommandResult::InboxMessages(msgs) => Ok(msgs),
            _ => Ok(Vec::new()),
        }
    }

    /// 60s cadence: scans expired records in a short `ReadTransaction` and submits bounded deletes.
    pub async fn sweep_periodic_maintenance(
        &self,
        now_ms: u64,
        archive_retention_ms: u64,
    ) -> Result<Vec<String>, RpcError> {
        self.sweep_periodic_maintenance_with_agent_retention(
            now_ms,
            archive_retention_ms,
            archive_retention_ms,
        )
        .await
    }

    /// 60s cadence with explicit retention window for `Closed` managed agent sessions.
    pub async fn sweep_periodic_maintenance_with_agent_retention(
        &self,
        now_ms: u64,
        archive_retention_ms: u64,
        closed_agent_session_retention_ms: u64,
    ) -> Result<Vec<String>, RpcError> {
        let (
            enrollment_tokens,
            archive_msg_ids,
            idempotency_keys,
            store_keys,
            inline_blobs,
            upload_ids,
            closed_agent_session_ids,
            stale_tmp_paths,
        ) = {
            let tx = self.begin_read()?;
            let mut tokens = Vec::new();
            for entry in tx
                .open_table(ENROLLMENT_TOKENS)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(rec) = serde_json::from_slice::<EnrollmentTokenRecord>(v.value()) {
                    if now_ms >= rec.expires_at_ms || rec.consumed_at_ms.is_some() {
                        tokens.push(k.value().to_string());
                        if tokens.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            let mut archives = Vec::new();
            for entry in tx
                .open_table(INBOX_ARCHIVE)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(msg) = serde_json::from_slice::<InboxMessage>(v.value()) {
                    if now_ms.saturating_sub(msg.updated_at_ms) >= archive_retention_ms {
                        archives.push(k.value().to_string());
                        if archives.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            let mut idems = Vec::new();
            for entry in tx
                .open_table(IDEMPOTENCY_KEYS)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(rec) = serde_json::from_slice::<TerminalIdempotencyRecord>(v.value()) {
                    if now_ms >= rec.expires_at_ms {
                        let (p, m, key) = k.value();
                        idems.push((p.to_string(), m.to_string(), key.to_string()));
                        if idems.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            let mut expired_store = Vec::new();
            for entry in tx
                .open_table(STORE_META)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(meta) = serde_json::from_slice::<StoredStoreMeta>(v.value()) {
                    let expired_ttl = meta.ttl_expires_at_ms.is_some_and(|e| now_ms >= e);
                    let expired_tomb =
                        meta.tombstone && meta.tombstone_expires_at_ms.is_some_and(|e| now_ms >= e);
                    if expired_ttl || expired_tomb {
                        let (ns, key) = k.value();
                        expired_store.push((ns.to_string(), key.to_string()));
                        if expired_store.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            let store_by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
            let inbox_by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
            let mut dead_inline = Vec::new();
            for entry in tx
                .open_table(INLINE_BLOBS)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, _) = entry.map_err(map_redb)?;
                let sha = k.value();
                if !has_store_blob_ref(&store_by_blob, sha)?
                    && !has_inbox_blob_ref(&inbox_by_blob, sha)?
                {
                    dead_inline.push(sha.to_string());
                    if dead_inline.len() >= 128 {
                        break;
                    }
                }
            }

            let mut expired_uploads = Vec::new();
            let mut tmp_paths = Vec::new();
            for entry in tx
                .open_table(ACTIVE_UPLOADS)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(sess) = serde_json::from_slice::<UploadSession>(v.value()) {
                    if now_ms >= sess.expires_at_ms {
                        expired_uploads.push(k.value().to_string());
                        tmp_paths.push(sess.tmp_path);
                        if expired_uploads.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            let mut expired_closed_sessions = Vec::new();
            for entry in tx
                .open_table(AGENT_SESSIONS)
                .map_err(map_redb)?
                .iter()
                .map_err(map_redb)?
            {
                let (k, v) = entry.map_err(map_redb)?;
                if let Ok(sess) = serde_json::from_slice::<AgentSessionRecord>(v.value()) {
                    if sess.state == AgentSessionState::Closed
                        && now_ms.saturating_sub(sess.updated_at_ms)
                            >= closed_agent_session_retention_ms
                    {
                        expired_closed_sessions.push(k.value().to_string());
                        if expired_closed_sessions.len() >= 128 {
                            break;
                        }
                    }
                }
            }

            (
                tokens,
                archives,
                idems,
                expired_store,
                dead_inline,
                expired_uploads,
                expired_closed_sessions,
                tmp_paths,
            )
        };

        if !enrollment_tokens.is_empty()
            || !archive_msg_ids.is_empty()
            || !idempotency_keys.is_empty()
            || !store_keys.is_empty()
            || !inline_blobs.is_empty()
            || !upload_ids.is_empty()
            || !closed_agent_session_ids.is_empty()
        {
            self.execute(StorageCommand::PurgeExpiredBatch {
                enrollment_tokens,
                archive_msg_ids,
                idempotency_keys,
                store_keys,
                inline_blobs,
                upload_ids,
                closed_agent_session_ids,
            })
            .await?;
        }

        Ok(stale_tmp_paths)
    }

    fn begin_read(&self) -> Result<redb::ReadTransaction, RpcError> {
        self.inner
            .db
            .begin_read()
            .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("redb read tx: {e}")))
    }
}

// ---- Actor Main Loop (Adaptive Group Commit) ----

fn run_actor_loop(
    db: Arc<Database>,
    hot: Arc<RwLock<HotIndexes>>,
    last_batch_size: Arc<std::sync::atomic::AtomicUsize>,
    rx: std::sync::mpsc::Receiver<ActorEnvelope>,
    max_batch: usize,
) {
    let mut batch: Vec<ActorEnvelope> = Vec::with_capacity(max_batch);

    while let Ok(first) = rx.recv() {
        batch.clear();
        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(env) => batch.push(env),
                Err(_) => break,
            }
        }

        last_batch_size.store(batch.len(), std::sync::atomic::Ordering::Relaxed);
        let commit_res = execute_batch(&db, &hot, &mut batch);
        if let Err(err) = commit_res {
            for env in batch.drain(..) {
                let _ = env.reply.send(Err(err.clone()));
            }
        }
    }
}

enum HotDelta {
    SetPrincipal(PrincipalRecord),
    RemovePrincipal(String),
    SetAgent(StoredAgentRecord),
    RemoveAgent(String),
}

fn execute_batch(
    db: &Database,
    hot: &Arc<RwLock<HotIndexes>>,
    batch: &mut Vec<ActorEnvelope>,
) -> Result<(), RpcError> {
    let tx = db
        .begin_write()
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("redb begin_write: {e}")))?;

    let mut replies: Vec<BatchReplyEntry> = Vec::with_capacity(batch.len());
    let mut hot_deltas: Vec<HotDelta> = Vec::new();

    for env in batch.drain(..) {
        let outcome = execute_single_in_tx(
            &tx,
            env.cmd,
            env.idempotency,
            env.idempotency_response,
            &mut hot_deltas,
        );
        replies.push((env.reply, outcome));
    }

    tx.commit()
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("redb commit: {e}")))?;

    if !hot_deltas.is_empty() {
        if let Ok(mut g) = hot.write() {
            let mut principal_dirty = false;
            for d in hot_deltas {
                match d {
                    HotDelta::SetPrincipal(p) => {
                        g.principals.insert(p.id.clone(), p);
                        principal_dirty = true;
                    }
                    HotDelta::RemovePrincipal(id) => {
                        g.principals.remove(&id);
                        principal_dirty = true;
                    }
                    HotDelta::SetAgent(a) => {
                        g.agents.insert(a.agent_id.clone(), a);
                    }
                    HotDelta::RemoveAgent(id) => {
                        g.agents.remove(&id);
                    }
                }
            }
            if principal_dirty {
                g.rebuild_principal_lookups();
            }
        }
    }

    for (sender, res) in replies {
        let _ = sender.send(res);
    }

    Ok(())
}

/// Strictly executes Phase 1 (read-only precondition validation) before Phase 2 (infallible writes).
fn execute_single_in_tx(
    tx: &redb::WriteTransaction,
    cmd: StorageCommand,
    idempotency: Option<IdempotencyCommit>,
    idempotency_response: Option<serde_json::Value>,
    hot_deltas: &mut Vec<HotDelta>,
) -> Result<CommandResult, RpcError> {
    // Phase 0: Check idempotency key if attached
    if let Some(ref idem) = idempotency {
        let existing_bytes: Option<Vec<u8>> = {
            let idem_table = tx.open_table(IDEMPOTENCY_KEYS).map_err(map_redb)?;
            let v = idem_table
                .get((
                    idem.principal_id.as_str(),
                    idem.method.as_str(),
                    idem.key.as_str(),
                ))
                .map_err(map_redb)?
                .map(|g| g.value().to_vec());
            v
        };
        if let Some(existing) = existing_bytes {
            let rec: TerminalIdempotencyRecord =
                serde_json::from_slice(&existing).map_err(map_json)?;
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            if now_ms < rec.expires_at_ms {
                if rec.params_hash != idem.params_hash {
                    return Err(RpcError::from_kind(
                        ErrorKind::Conflict,
                        "idempotency_key reused with different parameters",
                    ));
                }
                return Ok(CommandResult::IdempotentReplay(rec.response_json));
            }
        }
    }

    let result = match cmd {
        StorageCommand::BootstrapPrincipals { records } => {
            let mut table = tx.open_table(PRINCIPALS).map_err(map_redb)?;
            if table.is_empty().map_err(map_redb)? {
                for rec in records {
                    let bytes = serde_json::to_vec(&rec).map_err(map_json)?;
                    table
                        .insert(rec.id.as_str(), bytes.as_slice())
                        .map_err(map_redb)?;
                    hot_deltas.push(HotDelta::SetPrincipal(rec));
                }
            }
            CommandResult::Unit
        }

        StorageCommand::UpsertPrincipal { record } => {
            let bytes = serde_json::to_vec(&record).map_err(map_json)?;
            let mut table = tx.open_table(PRINCIPALS).map_err(map_redb)?;
            table
                .insert(record.id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            hot_deltas.push(HotDelta::SetPrincipal(record.clone()));
            CommandResult::Principal(record)
        }

        StorageCommand::DeletePrincipal { principal_id } => {
            let mut table = tx.open_table(PRINCIPALS).map_err(map_redb)?;
            let existed = table
                .remove(principal_id.as_str())
                .map_err(map_redb)?
                .is_some();
            if existed {
                hot_deltas.push(HotDelta::RemovePrincipal(principal_id));
            }
            CommandResult::Bool(existed)
        }

        StorageCommand::CreateEnrollmentToken { record } => {
            let bytes = serde_json::to_vec(&record).map_err(map_json)?;
            let mut table = tx.open_table(ENROLLMENT_TOKENS).map_err(map_redb)?;
            table
                .insert(record.token_hash.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::Unit
        }

        StorageCommand::ConsumeEnrollmentToken {
            token_hash,
            machine_id,
            ssh_pubkey_fp,
            new_principal_id,
            new_bearer_hash,
            now_ms,
        } => {
            // Phase 1: Validate token exists, unconsumed, unexpired, and machine allowed
            let mut rec: EnrollmentTokenRecord = {
                let table = tx.open_table(ENROLLMENT_TOKENS).map_err(map_redb)?;
                let Some(v) = table.get(token_hash.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::Unauthorized,
                        "invalid enrollment token",
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            if rec.consumed_at_ms.is_some() {
                return Err(RpcError::from_kind(
                    ErrorKind::Unauthorized,
                    "enrollment token already consumed",
                ));
            }
            if now_ms >= rec.expires_at_ms {
                return Err(RpcError::from_kind(
                    ErrorKind::Unauthorized,
                    "enrollment token expired",
                ));
            }
            let machine_ok = rec
                .allowed_machines
                .iter()
                .any(|m| m == "*" || m == &machine_id);
            if !machine_ok {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("enrollment token does not authorize machine `{machine_id}`"),
                ));
            }

            // Phase 2: Consume token & persist new node principal
            rec.consumed_at_ms = Some(now_ms);
            let token_bytes = serde_json::to_vec(&rec).map_err(map_json)?;
            let principal = PrincipalRecord {
                id: new_principal_id,
                owner_user_id: rec.owner_user_id.clone(),
                roles: vec![rec.role],
                pubkey_fingerprints: if ssh_pubkey_fp.is_empty() {
                    Vec::new()
                } else {
                    vec![ssh_pubkey_fp]
                },
                cert_sha256_fingerprints: Vec::new(),
                token_hashes: vec![new_bearer_hash],
                allowed_methods: vec!["*".to_string()],
                allowed_namespaces: BTreeMap::new(),
                allowed_machines: vec![machine_id],
                allowed_agent_profiles: None,
            };
            let p_bytes = serde_json::to_vec(&principal).map_err(map_json)?;

            {
                let mut t_table = tx.open_table(ENROLLMENT_TOKENS).map_err(map_redb)?;
                t_table
                    .insert(token_hash.as_str(), token_bytes.as_slice())
                    .map_err(map_redb)?;
            }
            {
                let mut p_table = tx.open_table(PRINCIPALS).map_err(map_redb)?;
                p_table
                    .insert(principal.id.as_str(), p_bytes.as_slice())
                    .map_err(map_redb)?;
            }
            hot_deltas.push(HotDelta::SetPrincipal(principal.clone()));
            CommandResult::Principal(principal)
        }

        StorageCommand::PutMachine { record } => {
            let bytes = serde_json::to_vec(&record).map_err(map_json)?;
            let mut table = tx.open_table(MACHINES).map_err(map_redb)?;
            table
                .insert(record.machine_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::Machine(record)
        }

        StorageCommand::DeleteMachine { machine_id } => {
            let mut table = tx.open_table(MACHINES).map_err(map_redb)?;
            let existed = table
                .remove(machine_id.as_str())
                .map_err(map_redb)?
                .is_some();
            CommandResult::Bool(existed)
        }

        StorageCommand::UpsertTerminalActive {
            machine_id,
            terminal_id,
            ownership,
        } => {
            let bytes = serde_json::to_vec(&ownership).map_err(map_json)?;
            let mut table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
            table
                .insert(
                    (machine_id.as_str(), terminal_id.as_str()),
                    bytes.as_slice(),
                )
                .map_err(map_redb)?;
            CommandResult::Unit
        }

        StorageCommand::UpdateTerminalLabels {
            machine_id,
            terminal_id,
            labels,
        } => {
            let mut table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
            let existing = table
                .get((machine_id.as_str(), terminal_id.as_str()))
                .map_err(map_redb)?
                .map(|v| serde_json::from_slice::<ActiveTerminalOwnership>(v.value()))
                .transpose()
                .map_err(map_json)?;
            if let Some(mut own) = existing {
                own.labels = labels;
                let bytes = serde_json::to_vec(&own).map_err(map_json)?;
                table
                    .insert(
                        (machine_id.as_str(), terminal_id.as_str()),
                        bytes.as_slice(),
                    )
                    .map_err(map_redb)?;
            }
            CommandResult::Unit
        }

        StorageCommand::RemoveTerminalActive {
            machine_id,
            terminal_id,
        } => {
            let mut table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
            let _ = table
                .remove((machine_id.as_str(), terminal_id.as_str()))
                .map_err(map_redb)?;
            CommandResult::Unit
        }

        StorageCommand::ReconcileMachineTerminals {
            machine_id,
            active_terminal_ids,
        } => {
            let active_set: HashSet<&str> =
                active_terminal_ids.iter().map(String::as_str).collect();
            let mut table = tx.open_table(TERMINALS_ACTIVE).map_err(map_redb)?;
            let mut to_prune = Vec::new();
            for entry in table.range((machine_id.as_str(), "")..).map_err(map_redb)? {
                let (k, _) = entry.map_err(map_redb)?;
                let (mid, tid) = k.value();
                if mid != machine_id {
                    break;
                }
                if !active_set.contains(tid) {
                    to_prune.push(tid.to_string());
                }
            }
            for tid in &to_prune {
                let _ = table
                    .remove((machine_id.as_str(), tid.as_str()))
                    .map_err(map_redb)?;
            }
            CommandResult::Strings(to_prune)
        }

        StorageCommand::UpsertAgent {
            record,
            caller_principal_id,
            caller_is_admin,
        } => {
            // Phase 1: ownership check
            {
                let table = tx.open_table(AGENTS).map_err(map_redb)?;
                let existing_bytes = table
                    .get(record.agent_id.as_str())
                    .map_err(map_redb)?
                    .map(|v| v.value().to_vec());
                if let Some(v) = existing_bytes {
                    let existing: StoredAgentRecord =
                        serde_json::from_slice(&v).map_err(map_json)?;
                    if !caller_is_admin && existing.owner_principal_id != caller_principal_id {
                        return Err(RpcError::from_kind(
                            ErrorKind::Forbidden,
                            format!("agent `{}` is owned by another principal", record.agent_id),
                        ));
                    }
                }
            }
            // Phase 2: write
            let bytes = serde_json::to_vec(&record).map_err(map_json)?;
            let mut table = tx.open_table(AGENTS).map_err(map_redb)?;
            table
                .insert(record.agent_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            hot_deltas.push(HotDelta::SetAgent(record.clone()));
            CommandResult::Agent(record)
        }

        StorageCommand::DeleteAgent {
            agent_id,
            caller_principal_id,
            caller_is_admin,
            force,
            now_ms,
        } => {
            // Phase 1: check existence, ownership, and pending inbox messages
            {
                let agents_tbl = tx.open_table(AGENTS).map_err(map_redb)?;
                let Some(v) = agents_tbl.get(agent_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent `{agent_id}` not found"),
                    ));
                };
                let existing: StoredAgentRecord =
                    serde_json::from_slice(v.value()).map_err(map_json)?;
                if !caller_is_admin && existing.owner_principal_id != caller_principal_id {
                    return Err(RpcError::from_kind(
                        ErrorKind::Forbidden,
                        "only owner or admin may unregister agent",
                    ));
                }
            }

            let pending_ids = collect_agent_active_msg_ids(tx, &agent_id)?;
            if !pending_ids.is_empty() && !force {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!(
                        "agent `{agent_id}` has {} unfinished inbox message(s); pass force=true to fail them",
                        pending_ids.len()
                    ),
                ));
            }

            // Phase 2: move any pending messages to failed(agent_unregistered) & delete agent
            for mid in pending_ids {
                fail_and_archive_active_msg(tx, &mid, "agent_unregistered", now_ms)?;
            }
            {
                let mut agents_tbl = tx.open_table(AGENTS).map_err(map_redb)?;
                let _ = agents_tbl.remove(agent_id.as_str()).map_err(map_redb)?;
            }
            hot_deltas.push(HotDelta::RemoveAgent(agent_id));
            CommandResult::Bool(true)
        }

        StorageCommand::UpsertAgentSession {
            mut record,
            caller_principal_id,
            caller_is_admin,
        } => {
            // Never persist transient in-memory turn overlay fields into redb on initial upsert.
            record.active_turn_id = None;
            record.active_turn_state = None;
            record.last_turn_id = None;
            record.last_turn_state = None;
            record.last_turn_seq = None;
            record.last_turn_interrupted = false;
            // Phase 1: ownership check if session already exists
            {
                let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                let existing_bytes = table
                    .get(record.session_id.as_str())
                    .map_err(map_redb)?
                    .map(|v| v.value().to_vec());
                if let Some(v) = existing_bytes {
                    let existing: AgentSessionRecord =
                        serde_json::from_slice(&v).map_err(map_json)?;
                    if !caller_is_admin && existing.owner_principal_id != caller_principal_id {
                        return Err(RpcError::from_kind(
                            ErrorKind::Forbidden,
                            format!(
                                "agent session `{}` is owned by another principal",
                                record.session_id
                            ),
                        ));
                    }
                }
            }
            // Phase 2: persist
            let bytes = serde_json::to_vec(&record).map_err(map_json)?;
            let mut table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
            table
                .insert(record.session_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::AgentSession(record)
        }

        StorageCommand::UpdateAgentSessionMeta {
            session_id,
            machine_id,
            native_session_id,
            resolved_cwd,
            updated_at_ms,
        } => {
            let mut rec: AgentSessionRecord = {
                let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                let Some(v) = table.get(session_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{session_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            if rec.machine_id != machine_id {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!(
                        "machine `{machine_id}` cannot update session `{session_id}` belonging to `{}`",
                        rec.machine_id
                    ),
                ));
            }
            if rec.state != AgentSessionState::Active {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("agent session `{session_id}` is closed"),
                ));
            }
            if let Some(nsid) = native_session_id {
                if !nsid.is_empty() {
                    rec.native_session_id = Some(nsid);
                }
            }
            if let Some(cwd) = resolved_cwd {
                if !cwd.is_empty() && rec.cwd.is_none() {
                    rec.cwd = Some(cwd);
                }
            }
            rec.updated_at_ms = updated_at_ms;
            rec.active_turn_id = None;
            rec.active_turn_state = None;

            let bytes = serde_json::to_vec(&rec).map_err(map_json)?;
            let mut table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
            table
                .insert(session_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::AgentSession(rec)
        }

        StorageCommand::UpdateAgentSessionLastTurn {
            session_id,
            machine_id,
            last_turn_id,
            last_turn_state,
            last_turn_seq,
            last_turn_interrupted,
            updated_at_ms,
        } => {
            let mut rec: AgentSessionRecord = {
                let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                let Some(v) = table.get(session_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{session_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            if rec.machine_id != machine_id {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!(
                        "machine `{machine_id}` cannot update session `{session_id}` belonging to `{}`",
                        rec.machine_id
                    ),
                ));
            }
            rec.active_turn_id = None;
            rec.active_turn_state = None;
            rec.last_turn_id = Some(last_turn_id);
            rec.last_turn_state = Some(last_turn_state);
            if last_turn_seq.is_some() {
                rec.last_turn_seq = last_turn_seq;
            }
            rec.last_turn_interrupted = last_turn_interrupted;
            rec.updated_at_ms = updated_at_ms;

            let bytes = serde_json::to_vec(&rec).map_err(map_json)?;
            let mut table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
            table
                .insert(session_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::AgentSession(rec)
        }

        StorageCommand::CloseAgentSession {
            session_id,
            caller_principal_id,
            caller_is_admin,
            updated_at_ms,
        } => {
            let mut rec: AgentSessionRecord = {
                let table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                let Some(v) = table.get(session_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("agent session `{session_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            if !caller_is_admin && rec.owner_principal_id != caller_principal_id {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "only owner or admin may close agent session",
                ));
            }
            if rec.state != AgentSessionState::Closed {
                rec.state = AgentSessionState::Closed;
                rec.updated_at_ms = updated_at_ms;
                rec.active_turn_id = None;
                rec.active_turn_state = None;
                let bytes = serde_json::to_vec(&rec).map_err(map_json)?;
                let mut table = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                table
                    .insert(session_id.as_str(), bytes.as_slice())
                    .map_err(map_redb)?;
            }
            CommandResult::AgentSession(rec)
        }

        StorageCommand::InboxSend {
            messages,
            attachments_to_verify,
            now_ms,
        } => {
            // Phase 1: Atomically verify all StoreRef attachments exist, match sha256/size, and caller has read permission.
            verify_attachments_in_tx(tx, &attachments_to_verify, now_ms)?;

            // Phase 2: Write all delivered messages and index rows
            let mut active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
            let mut by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
            let mut by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;

            for msg in &messages {
                let bytes = serde_json::to_vec(msg).map_err(map_json)?;
                active
                    .insert(msg.msg_id.as_str(), bytes.as_slice())
                    .map_err(map_redb)?;
                by_agent
                    .insert(
                        (
                            msg.to_agent_id.as_str(),
                            msg.state.as_u8(),
                            msg.visible_after_ms,
                            msg.msg_id.as_str(),
                        ),
                        (),
                    )
                    .map_err(map_redb)?;
                for att in &msg.attachments {
                    by_blob
                        .insert((att.sha256.as_str(), msg.msg_id.as_str()), ())
                        .map_err(map_redb)?;
                }
            }
            CommandResult::InboxMessages(messages)
        }

        StorageCommand::InboxPollClaim {
            agent_id,
            now_ms,
            lease_duration_ms,
            lease_id,
        } => {
            let candidate_id: Option<(u64, String)> = {
                let by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
                let start = (agent_id.as_str(), InboxState::Queued.as_u8(), 0u64, "");
                let end = (
                    agent_id.as_str(),
                    InboxState::Queued.as_u8(),
                    now_ms,
                    "\u{10ffff}",
                );
                let mut found = None;
                if let Some(entry) = by_agent.range(start..=end).map_err(map_redb)?.next() {
                    let (k, _) = entry.map_err(map_redb)?;
                    let (_, _, vis, mid) = k.value();
                    found = Some((vis, mid.to_string()));
                }
                found
            };

            let Some((old_vis, msg_id)) = candidate_id else {
                return Ok(CommandResult::OptionalInboxMessage(None));
            };

            let mut msg: InboxMessage = {
                let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
                let Some(v) = active.get(msg_id.as_str()).map_err(map_redb)? else {
                    return Ok(CommandResult::OptionalInboxMessage(None));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };

            let new_exp = now_ms.saturating_add(lease_duration_ms);
            msg.state = InboxState::Delivered;
            msg.lease_id = Some(lease_id);
            msg.lease_expires_at_ms = Some(new_exp);
            msg.updated_at_ms = now_ms;

            let bytes = serde_json::to_vec(&msg).map_err(map_json)?;
            {
                let mut active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
                active
                    .insert(msg.msg_id.as_str(), bytes.as_slice())
                    .map_err(map_redb)?;
            }
            {
                let mut by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
                let _ = by_agent
                    .remove((
                        msg.to_agent_id.as_str(),
                        InboxState::Queued.as_u8(),
                        old_vis,
                        msg.msg_id.as_str(),
                    ))
                    .map_err(map_redb)?;
                by_agent
                    .insert(
                        (
                            msg.to_agent_id.as_str(),
                            InboxState::Delivered.as_u8(),
                            msg.visible_after_ms,
                            msg.msg_id.as_str(),
                        ),
                        (),
                    )
                    .map_err(map_redb)?;
            }
            {
                let mut by_lease = tx.open_table(INBOX_BY_LEASE).map_err(map_redb)?;
                by_lease
                    .insert((new_exp, msg.msg_id.as_str()), ())
                    .map_err(map_redb)?;
            }

            CommandResult::OptionalInboxMessage(Some(msg))
        }

        StorageCommand::InboxAck {
            msg_id,
            lease_id,
            now_ms,
            ack_lease_ms,
        } => {
            let mut msg = load_active_msg_checked(tx, &msg_id, &lease_id)?;
            if msg.state != InboxState::Delivered {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("cannot ack message in state {:?}", msg.state),
                ));
            }
            let old_state = msg.state;
            let old_exp = msg.lease_expires_at_ms;
            let new_exp = now_ms.saturating_add(ack_lease_ms);

            msg.state = InboxState::Acked;
            msg.lease_expires_at_ms = Some(new_exp);
            msg.updated_at_ms = now_ms;

            update_active_msg_indexes(tx, &msg, old_state, msg.visible_after_ms, old_exp)?;
            CommandResult::InboxMessage(msg)
        }

        StorageCommand::InboxHold {
            msg_id,
            lease_id,
            extend_ms,
            max_extend_ms,
            max_total_ms,
            now_ms,
        } => {
            let mut msg = load_active_msg_checked(tx, &msg_id, &lease_id)?;
            if !matches!(msg.state, InboxState::Acked | InboxState::Held) {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("cannot hold message in state {:?}", msg.state),
                ));
            }
            let clamped = extend_ms.min(max_extend_ms);
            let new_exp = now_ms.saturating_add(clamped);
            let max_deadline = msg.created_at_ms.saturating_add(max_total_ms);
            if new_exp > max_deadline {
                return Err(RpcError::from_kind(
                    ErrorKind::QuotaExceeded,
                    "hold duration exceeds 24h maximum total lease time",
                ));
            }

            let old_state = msg.state;
            let old_exp = msg.lease_expires_at_ms;
            msg.state = InboxState::Held;
            msg.lease_expires_at_ms = Some(new_exp);
            msg.updated_at_ms = now_ms;

            update_active_msg_indexes(tx, &msg, old_state, msg.visible_after_ms, old_exp)?;
            CommandResult::InboxMessage(msg)
        }

        StorageCommand::InboxRelease {
            msg_id,
            lease_id,
            reason,
            now_ms,
            max_releases,
            base_backoff_ms,
            max_backoff_ms,
        } => {
            let mut msg = load_active_msg_checked(tx, &msg_id, &lease_id)?;
            if !msg.state.is_leased() {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("cannot release message in state {:?}", msg.state),
                ));
            }
            let old_state = msg.state;
            let old_vis = msg.visible_after_ms;
            let old_exp = msg.lease_expires_at_ms;

            msg.release_count = msg.release_count.saturating_add(1);
            if msg.release_count > max_releases {
                let archived = fail_and_archive_active_msg(tx, &msg_id, "max_releases", now_ms)?;
                return Ok(CommandResult::InboxMessage(archived));
            }

            let shift = (msg.release_count.saturating_sub(1)).min(16);
            let backoff = base_backoff_ms
                .saturating_mul(1u64 << shift)
                .min(max_backoff_ms);
            msg.state = InboxState::Queued;
            msg.lease_id = None;
            msg.lease_expires_at_ms = None;
            msg.visible_after_ms = now_ms.saturating_add(backoff);
            msg.reason = reason;
            msg.updated_at_ms = now_ms;

            update_active_msg_indexes(tx, &msg, old_state, old_vis, old_exp)?;
            CommandResult::InboxMessage(msg)
        }

        StorageCommand::InboxReply {
            msg_id,
            lease_id,
            payload,
            attachments,
            attachments_readable,
            now_ms,
        } => {
            // Phase 1: check lease + verify reply attachments
            let mut msg = load_active_msg_checked(tx, &msg_id, &lease_id)?;
            if !msg.state.is_leased() {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("cannot reply to message in state {:?}", msg.state),
                ));
            }
            let pairs: Vec<(StoreRef, bool)> = attachments
                .iter()
                .cloned()
                .zip(attachments_readable)
                .collect();
            verify_attachments_in_tx(tx, &pairs, now_ms)?;

            // Phase 2: transition to Done, pin reply attachments, move to inbox_archive
            let old_state = msg.state;
            let old_vis = msg.visible_after_ms;
            let old_exp = msg.lease_expires_at_ms;

            msg.state = InboxState::Done;
            msg.lease_id = None;
            msg.lease_expires_at_ms = None;
            msg.reply_payload = Some(payload);
            msg.reply_attachments = if attachments.is_empty() {
                None
            } else {
                Some(attachments.clone())
            };
            msg.updated_at_ms = now_ms;

            archive_msg_in_tx(tx, &msg, old_state, old_vis, old_exp)?;
            if !attachments.is_empty() {
                let mut by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
                for att in &attachments {
                    by_blob
                        .insert((att.sha256.as_str(), msg.msg_id.as_str()), ())
                        .map_err(map_redb)?;
                }
            }
            CommandResult::InboxMessage(msg)
        }

        StorageCommand::InboxFail {
            msg_id,
            lease_id,
            reason,
            now_ms,
        } => {
            let msg = load_active_msg_checked(tx, &msg_id, &lease_id)?;
            if !msg.state.is_leased() {
                return Err(RpcError::from_kind(
                    ErrorKind::Conflict,
                    format!("cannot fail message in state {:?}", msg.state),
                ));
            }
            let archived = fail_and_archive_active_msg(tx, &msg_id, &reason, now_ms)?;
            CommandResult::InboxMessage(archived)
        }

        StorageCommand::InboxCancel {
            msg_id,
            caller_principal_id,
            caller_is_admin,
            now_ms,
        } => {
            // Check archive first (idempotent for terminal messages)
            {
                let archive = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
                let arch_bytes = archive
                    .get(msg_id.as_str())
                    .map_err(map_redb)?
                    .map(|v| v.value().to_vec());
                if let Some(v) = arch_bytes {
                    let msg: InboxMessage = serde_json::from_slice(&v).map_err(map_json)?;
                    if !caller_is_admin && msg.from_principal_id != caller_principal_id {
                        return Err(RpcError::from_kind(
                            ErrorKind::Forbidden,
                            "only sender or admin may cancel inbox message",
                        ));
                    }
                    return Ok(CommandResult::InboxCancelOutcome {
                        message: msg,
                        notify_cancel_requested: false,
                    });
                }
            }

            let mut msg: InboxMessage = {
                let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
                let Some(v) = active.get(msg_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("inbox message `{msg_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };

            if !caller_is_admin && msg.from_principal_id != caller_principal_id {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "only sender or admin may cancel inbox message",
                ));
            }

            if msg.state == InboxState::Queued {
                let archived = fail_and_archive_active_msg(tx, &msg_id, "cancelled", now_ms)?;
                CommandResult::InboxCancelOutcome {
                    message: archived,
                    notify_cancel_requested: false,
                }
            } else {
                msg.cancel_requested = true;
                msg.updated_at_ms = now_ms;
                let bytes = serde_json::to_vec(&msg).map_err(map_json)?;
                let mut active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
                active
                    .insert(msg.msg_id.as_str(), bytes.as_slice())
                    .map_err(map_redb)?;
                CommandResult::InboxCancelOutcome {
                    message: msg,
                    notify_cancel_requested: true,
                }
            }
        }

        StorageCommand::SweepExpiredLeases {
            msg_ids,
            now_ms,
            max_retries,
        } => {
            let mut transitioned = Vec::new();
            for mid in msg_ids {
                let maybe_msg: Option<InboxMessage> = {
                    let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
                    let v = active
                        .get(mid.as_str())
                        .map_err(map_redb)?
                        .map(|v| serde_json::from_slice(v.value()))
                        .transpose()
                        .map_err(map_json)?;
                    v
                };
                let Some(mut msg) = maybe_msg else {
                    continue;
                };
                let Some(exp) = msg.lease_expires_at_ms else {
                    continue;
                };
                if exp > now_ms {
                    continue;
                }

                if msg.cancel_requested {
                    let archived = fail_and_archive_active_msg(tx, &mid, "cancelled", now_ms)?;
                    transitioned.push(archived);
                    continue;
                }

                let old_state = msg.state;
                let old_vis = msg.visible_after_ms;
                msg.retry_count = msg.retry_count.saturating_add(1);
                if msg.retry_count > max_retries {
                    let reason = if old_state == InboxState::Delivered {
                        "max_retries"
                    } else {
                        "lease_expired"
                    };
                    let archived = fail_and_archive_active_msg(tx, &mid, reason, now_ms)?;
                    transitioned.push(archived);
                } else {
                    msg.state = InboxState::Queued;
                    msg.lease_id = None;
                    msg.lease_expires_at_ms = None;
                    msg.visible_after_ms = now_ms;
                    msg.updated_at_ms = now_ms;
                    update_active_msg_indexes(tx, &msg, old_state, old_vis, Some(exp))?;
                    transitioned.push(msg);
                }
            }
            CommandResult::InboxMessages(transitioned)
        }

        StorageCommand::StorePutInline {
            namespace,
            key,
            bytes,
            sha256,
            expected_version,
            ttl_seconds,
            content_encoding,
            now_ms,
        } => {
            let meta = upsert_store_meta_in_tx(
                tx,
                &namespace,
                &key,
                bytes.len() as u64,
                &sha256,
                StorageKind::Inline,
                Some(&bytes),
                expected_version,
                ttl_seconds,
                content_encoding,
                now_ms,
            )?;
            CommandResult::StoreMeta(meta)
        }

        StorageCommand::StorePutDiskBlob {
            namespace,
            key,
            size_bytes,
            sha256,
            expected_version,
            ttl_seconds,
            content_encoding,
            now_ms,
        } => {
            let meta = upsert_store_meta_in_tx(
                tx,
                &namespace,
                &key,
                size_bytes,
                &sha256,
                StorageKind::DiskBlob,
                None,
                expected_version,
                ttl_seconds,
                content_encoding,
                now_ms,
            )?;
            CommandResult::StoreMeta(meta)
        }

        StorageCommand::StoreDelete {
            namespace,
            key,
            expected_version,
            tombstone_ttl_ms,
            now_ms,
        } => {
            // Phase 1: check existence & expected_version
            let existing: StoredStoreMeta = {
                let tbl = tx.open_table(STORE_META).map_err(map_redb)?;
                let Some(v) = tbl
                    .get((namespace.as_str(), key.as_str()))
                    .map_err(map_redb)?
                else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("store key `{namespace}/{key}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            if existing.tombstone {
                return Err(RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("store key `{namespace}/{key}` already deleted"),
                ));
            }
            if let Some(exp_v) = expected_version {
                if existing.version != exp_v {
                    return Err(RpcError::from_kind(
                        ErrorKind::Conflict,
                        format!(
                            "version conflict: expected {exp_v}, actual {}",
                            existing.version
                        ),
                    )
                    .with_details(serde_json::json!({
                        "expected_version": exp_v,
                        "current_version": existing.version,
                    })));
                }
            }

            // Phase 2: write tombstone & drop store_by_blob link
            let old_sha = existing.sha256.clone();
            let mut updated = existing;
            updated.version = updated.version.saturating_add(1);
            updated.tombstone = true;
            updated.tombstone_expires_at_ms = Some(now_ms.saturating_add(tombstone_ttl_ms));
            updated.updated_at_ms = now_ms;

            let bytes = serde_json::to_vec(&updated).map_err(map_json)?;
            {
                let mut tbl = tx.open_table(STORE_META).map_err(map_redb)?;
                tbl.insert((namespace.as_str(), key.as_str()), bytes.as_slice())
                    .map_err(map_redb)?;
            }
            {
                let mut by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
                let _ = by_blob
                    .remove((old_sha.as_str(), namespace.as_str(), key.as_str()))
                    .map_err(map_redb)?;
            }
            CommandResult::StoreMeta(updated)
        }

        StorageCommand::CreateUploadSession { session } => {
            let bytes = serde_json::to_vec(&session).map_err(map_json)?;
            let mut tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
            tbl.insert(session.upload_id.as_str(), bytes.as_slice())
                .map_err(map_redb)?;
            CommandResult::UploadSession(session)
        }

        StorageCommand::PinUploadBlob { upload_id, sha256 } => {
            // Phase 1: load active upload
            let mut sess: UploadSession = {
                let tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                let Some(v) = tbl.get(upload_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("upload session `{upload_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };
            // Phase 2: cancel any pending GC candidate & pin finalized_sha256
            sess.finalized_sha256 = Some(sha256.clone());
            let bytes = serde_json::to_vec(&sess).map_err(map_json)?;
            {
                let mut gc = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
                let _ = gc.remove(sha256.as_str()).map_err(map_redb)?;
            }
            {
                let mut tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                tbl.insert(upload_id.as_str(), bytes.as_slice())
                    .map_err(map_redb)?;
            }
            CommandResult::UploadSession(sess)
        }

        StorageCommand::FinalizeUploadStore {
            upload_id,
            sha256,
            size_bytes,
            inline_bytes,
            now_ms,
        } => {
            let sess: UploadSession = {
                let tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                let Some(v) = tbl.get(upload_id.as_str()).map_err(map_redb)? else {
                    return Err(RpcError::from_kind(
                        ErrorKind::NotFound,
                        format!("upload session `{upload_id}` not found"),
                    ));
                };
                serde_json::from_slice(v.value()).map_err(map_json)?
            };

            let kind = if inline_bytes.is_some() {
                StorageKind::Inline
            } else {
                StorageKind::DiskBlob
            };

            // Always remove active_uploads pin even when expected_version triggers Conflict!
            let res = upsert_store_meta_in_tx(
                tx,
                &sess.target.namespace,
                &sess.target.key,
                size_bytes,
                &sha256,
                kind,
                inline_bytes.as_deref(),
                sess.target.expected_version,
                sess.target.ttl_seconds,
                sess.target.content_encoding.clone(),
                now_ms,
            );
            {
                let mut tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                let _ = tbl.remove(upload_id.as_str()).map_err(map_redb)?;
            }
            let meta = res?;
            CommandResult::StoreMeta(meta)
        }

        StorageCommand::DeleteUploadSession { upload_id } => {
            let mut tbl = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
            let existed = tbl.remove(upload_id.as_str()).map_err(map_redb)?.is_some();
            CommandResult::Bool(existed)
        }

        StorageCommand::MarkGcCandidates { sha256s, now_ms } => {
            let store_by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
            let inbox_by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
            let active_uploads = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
            let mut pinned = HashSet::new();
            for entry in active_uploads.iter().map_err(map_redb)? {
                let (_, v) = entry.map_err(map_redb)?;
                if let Ok(sess) = serde_json::from_slice::<UploadSession>(v.value()) {
                    if let Some(s) = sess.finalized_sha256 {
                        pinned.insert(s);
                    }
                }
            }
            let mut gc = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
            for sha in sha256s {
                if pinned.contains(&sha)
                    || has_store_blob_ref(&store_by_blob, &sha)?
                    || has_inbox_blob_ref(&inbox_by_blob, &sha)?
                {
                    continue;
                }
                if gc.get(sha.as_str()).map_err(map_redb)?.is_none() {
                    gc.insert(sha.as_str(), now_ms).map_err(map_redb)?;
                }
            }
            CommandResult::Unit
        }

        StorageCommand::ConfirmGcDelete {
            sha256,
            grace_cutoff_ms,
        } => {
            let marked_at: Option<u64> = {
                let gc = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
                let v = gc
                    .get(sha256.as_str())
                    .map_err(map_redb)?
                    .map(|v| v.value());
                v
            };
            let Some(marked) = marked_at else {
                return Ok(CommandResult::Bool(false));
            };
            if marked > grace_cutoff_ms {
                return Ok(CommandResult::Bool(false));
            }

            let still_referenced = {
                let store_by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
                let inbox_by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
                let active_uploads = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                let mut in_uploads = false;
                for entry in active_uploads.iter().map_err(map_redb)? {
                    let (_, v) = entry.map_err(map_redb)?;
                    if let Ok(sess) = serde_json::from_slice::<UploadSession>(v.value()) {
                        if sess.finalized_sha256.as_deref() == Some(sha256.as_str()) {
                            in_uploads = true;
                            break;
                        }
                    }
                }
                in_uploads
                    || has_store_blob_ref(&store_by_blob, &sha256)?
                    || has_inbox_blob_ref(&inbox_by_blob, &sha256)?
            };

            // Always remove from gc_candidates; only return true (delete disk file) if zero refs.
            {
                let mut gc = tx.open_table(GC_CANDIDATES).map_err(map_redb)?;
                let _ = gc.remove(sha256.as_str()).map_err(map_redb)?;
            }
            CommandResult::Bool(!still_referenced)
        }

        StorageCommand::PurgeExpiredBatch {
            enrollment_tokens,
            archive_msg_ids,
            idempotency_keys,
            store_keys,
            inline_blobs,
            upload_ids,
            closed_agent_session_ids,
        } => {
            if !enrollment_tokens.is_empty() {
                let mut t = tx.open_table(ENROLLMENT_TOKENS).map_err(map_redb)?;
                for k in enrollment_tokens {
                    let _ = t.remove(k.as_str()).map_err(map_redb)?;
                }
            }
            if !archive_msg_ids.is_empty() {
                let mut arch = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
                let mut by_thread = tx.open_table(INBOX_ARCHIVE_BY_THREAD).map_err(map_redb)?;
                let mut by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
                for mid in archive_msg_ids {
                    if let Some(v) = arch.remove(mid.as_str()).map_err(map_redb)? {
                        if let Ok(msg) = serde_json::from_slice::<InboxMessage>(v.value()) {
                            let _ = by_thread
                                .remove((msg.thread_id.as_str(), msg.msg_id.as_str()))
                                .map_err(map_redb)?;
                            for att in &msg.attachments {
                                let _ = by_blob
                                    .remove((att.sha256.as_str(), msg.msg_id.as_str()))
                                    .map_err(map_redb)?;
                            }
                            if let Some(ref ratts) = msg.reply_attachments {
                                for att in ratts {
                                    let _ = by_blob
                                        .remove((att.sha256.as_str(), msg.msg_id.as_str()))
                                        .map_err(map_redb)?;
                                }
                            }
                        }
                    }
                }
            }
            if !idempotency_keys.is_empty() {
                let mut t = tx.open_table(IDEMPOTENCY_KEYS).map_err(map_redb)?;
                for (p, m, k) in idempotency_keys {
                    let _ = t
                        .remove((p.as_str(), m.as_str(), k.as_str()))
                        .map_err(map_redb)?;
                }
            }
            if !store_keys.is_empty() {
                let mut sm = tx.open_table(STORE_META).map_err(map_redb)?;
                let mut sb = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
                for (ns, k) in store_keys {
                    if let Some(v) = sm.remove((ns.as_str(), k.as_str())).map_err(map_redb)? {
                        if let Ok(meta) = serde_json::from_slice::<StoredStoreMeta>(v.value()) {
                            let _ = sb
                                .remove((meta.sha256.as_str(), ns.as_str(), k.as_str()))
                                .map_err(map_redb)?;
                        }
                    }
                }
            }
            if !inline_blobs.is_empty() {
                let store_by_blob = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
                let inbox_by_blob = tx.open_table(INBOX_BY_BLOB).map_err(map_redb)?;
                let mut ib = tx.open_table(INLINE_BLOBS).map_err(map_redb)?;
                for sha in inline_blobs {
                    if !has_store_blob_ref(&store_by_blob, &sha)?
                        && !has_inbox_blob_ref(&inbox_by_blob, &sha)?
                    {
                        let _ = ib.remove(sha.as_str()).map_err(map_redb)?;
                    }
                }
            }
            if !upload_ids.is_empty() {
                let mut u = tx.open_table(ACTIVE_UPLOADS).map_err(map_redb)?;
                for uid in upload_ids {
                    let _ = u.remove(uid.as_str()).map_err(map_redb)?;
                }
            }
            if !closed_agent_session_ids.is_empty() {
                let mut s = tx.open_table(AGENT_SESSIONS).map_err(map_redb)?;
                for sid in closed_agent_session_ids {
                    let _ = s.remove(sid.as_str()).map_err(map_redb)?;
                }
            }
            CommandResult::Unit
        }

        StorageCommand::RecordIdempotencyOnly => CommandResult::Unit,
    };

    // Atomically persist idempotency terminal result in the same WriteTransaction.
    if let Some(idem) = idempotency {
        let response_json = idempotency_response
            .unwrap_or_else(|| serde_json::to_value(&result).unwrap_or(serde_json::Value::Null));
        let rec = TerminalIdempotencyRecord {
            params_hash: idem.params_hash,
            completed_ok: true,
            response_json,
            expires_at_ms: idem.expires_at_ms,
        };
        let bytes = serde_json::to_vec(&rec).map_err(map_json)?;
        let mut idem_table = tx.open_table(IDEMPOTENCY_KEYS).map_err(map_redb)?;
        idem_table
            .insert(
                (
                    idem.principal_id.as_str(),
                    idem.method.as_str(),
                    idem.key.as_str(),
                ),
                bytes.as_slice(),
            )
            .map_err(map_redb)?;
    }

    Ok(result)
}

// ---- Helper functions inside WriteTransaction / ReadTransaction ----

fn load_hot_indexes(db: &Database) -> Result<HotIndexes> {
    let mut hot = HotIndexes::default();
    let tx = db.begin_read()?;
    {
        let p_tbl = tx.open_table(PRINCIPALS)?;
        for entry in p_tbl.iter()? {
            let (_, v) = entry?;
            let rec: PrincipalRecord = serde_json::from_slice(v.value())?;
            hot.principals.insert(rec.id.clone(), rec);
        }
        hot.rebuild_principal_lookups();
    }
    {
        let a_tbl = tx.open_table(AGENTS)?;
        for entry in a_tbl.iter()? {
            let (_, v) = entry?;
            let rec: StoredAgentRecord = serde_json::from_slice(v.value())?;
            hot.agents.insert(rec.agent_id.clone(), rec);
        }
    }
    Ok(hot)
}

fn has_store_blob_ref<T: ReadableTable<(&'static str, &'static str, &'static str), ()>>(
    table: &T,
    sha256: &str,
) -> Result<bool, RpcError> {
    let mut iter = table.range((sha256, "", "")..).map_err(map_redb)?;
    if let Some(entry) = iter.next() {
        let (k, _) = entry.map_err(map_redb)?;
        return Ok(k.value().0 == sha256);
    }
    Ok(false)
}

fn has_inbox_blob_ref<T: ReadableTable<(&'static str, &'static str), ()>>(
    table: &T,
    sha256: &str,
) -> Result<bool, RpcError> {
    let mut iter = table.range((sha256, "")..).map_err(map_redb)?;
    if let Some(entry) = iter.next() {
        let (k, _) = entry.map_err(map_redb)?;
        return Ok(k.value().0 == sha256);
    }
    Ok(false)
}

fn verify_attachments_in_tx(
    tx: &redb::WriteTransaction,
    attachments: &[(StoreRef, bool)],
    now_ms: u64,
) -> Result<(), RpcError> {
    if attachments.is_empty() {
        return Ok(());
    }
    let store_tbl = tx.open_table(STORE_META).map_err(map_redb)?;
    for (att, caller_can_read) in attachments {
        if !*caller_can_read {
            return Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "caller lacks read access to attachment namespace `{}`",
                    att.namespace
                ),
            ));
        }
        let Some(v) = store_tbl
            .get((att.namespace.as_str(), att.key.as_str()))
            .map_err(map_redb)?
        else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("attachment `{}/{}` not found", att.namespace, att.key),
            ));
        };
        let meta: StoredStoreMeta = serde_json::from_slice(v.value()).map_err(map_json)?;
        if !meta.is_live(now_ms) {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!(
                    "attachment `{}/{}` is deleted or expired",
                    att.namespace, att.key
                ),
            ));
        }
        if meta.sha256 != att.sha256 || meta.size_bytes != att.size_bytes {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!(
                    "attachment `{}/{}` sha256/size_bytes mismatch",
                    att.namespace, att.key
                ),
            ));
        }
    }
    Ok(())
}

fn load_active_msg_checked(
    tx: &redb::WriteTransaction,
    msg_id: &str,
    lease_id: &str,
) -> Result<InboxMessage, RpcError> {
    let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
    let Some(v) = active.get(msg_id).map_err(map_redb)? else {
        // Check if already archived so stale worker gets Conflict instead of NotFound when appropriate
        let archive = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
        if archive.get(msg_id).map_err(map_redb)?.is_some() {
            return Err(RpcError::from_kind(
                ErrorKind::Conflict,
                format!("inbox message `{msg_id}` already finalized; stale lease_id"),
            ));
        }
        return Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("inbox message `{msg_id}` not found"),
        ));
    };
    let msg: InboxMessage = serde_json::from_slice(v.value()).map_err(map_json)?;
    if msg.lease_id.as_deref() != Some(lease_id) {
        return Err(RpcError::from_kind(
            ErrorKind::Conflict,
            "lease_id mismatch or expired",
        ));
    }
    Ok(msg)
}

fn update_active_msg_indexes(
    tx: &redb::WriteTransaction,
    msg: &InboxMessage,
    old_state: InboxState,
    old_vis: u64,
    old_exp: Option<u64>,
) -> Result<(), RpcError> {
    let bytes = serde_json::to_vec(msg).map_err(map_json)?;
    {
        let mut active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        active
            .insert(msg.msg_id.as_str(), bytes.as_slice())
            .map_err(map_redb)?;
    }
    {
        let mut by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
        let _ = by_agent
            .remove((
                msg.to_agent_id.as_str(),
                old_state.as_u8(),
                old_vis,
                msg.msg_id.as_str(),
            ))
            .map_err(map_redb)?;
        by_agent
            .insert(
                (
                    msg.to_agent_id.as_str(),
                    msg.state.as_u8(),
                    msg.visible_after_ms,
                    msg.msg_id.as_str(),
                ),
                (),
            )
            .map_err(map_redb)?;
    }
    {
        let mut by_lease = tx.open_table(INBOX_BY_LEASE).map_err(map_redb)?;
        if let Some(oe) = old_exp {
            let _ = by_lease
                .remove((oe, msg.msg_id.as_str()))
                .map_err(map_redb)?;
        }
        if let Some(ne) = msg.lease_expires_at_ms {
            by_lease
                .insert((ne, msg.msg_id.as_str()), ())
                .map_err(map_redb)?;
        }
    }
    Ok(())
}

fn archive_msg_in_tx(
    tx: &redb::WriteTransaction,
    msg: &InboxMessage,
    old_state: InboxState,
    old_vis: u64,
    old_exp: Option<u64>,
) -> Result<(), RpcError> {
    let bytes = serde_json::to_vec(msg).map_err(map_json)?;
    {
        let mut active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        let _ = active.remove(msg.msg_id.as_str()).map_err(map_redb)?;
    }
    {
        let mut by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
        let _ = by_agent
            .remove((
                msg.to_agent_id.as_str(),
                old_state.as_u8(),
                old_vis,
                msg.msg_id.as_str(),
            ))
            .map_err(map_redb)?;
    }
    if let Some(oe) = old_exp {
        let mut by_lease = tx.open_table(INBOX_BY_LEASE).map_err(map_redb)?;
        let _ = by_lease
            .remove((oe, msg.msg_id.as_str()))
            .map_err(map_redb)?;
    }
    {
        let mut archive = tx.open_table(INBOX_ARCHIVE).map_err(map_redb)?;
        archive
            .insert(msg.msg_id.as_str(), bytes.as_slice())
            .map_err(map_redb)?;
    }
    {
        let mut by_thread = tx.open_table(INBOX_ARCHIVE_BY_THREAD).map_err(map_redb)?;
        by_thread
            .insert((msg.thread_id.as_str(), msg.msg_id.as_str()), ())
            .map_err(map_redb)?;
    }
    Ok(())
}

fn fail_and_archive_active_msg(
    tx: &redb::WriteTransaction,
    msg_id: &str,
    reason: &str,
    now_ms: u64,
) -> Result<InboxMessage, RpcError> {
    let mut msg: InboxMessage = {
        let active = tx.open_table(INBOX_ACTIVE).map_err(map_redb)?;
        let Some(v) = active.get(msg_id).map_err(map_redb)? else {
            return Err(RpcError::from_kind(
                ErrorKind::NotFound,
                format!("inbox message `{msg_id}` not found"),
            ));
        };
        serde_json::from_slice(v.value()).map_err(map_json)?
    };
    let old_state = msg.state;
    let old_vis = msg.visible_after_ms;
    let old_exp = msg.lease_expires_at_ms;
    msg.state = InboxState::Failed;
    msg.lease_id = None;
    msg.lease_expires_at_ms = None;
    msg.reason = Some(reason.to_string());
    msg.updated_at_ms = now_ms;
    archive_msg_in_tx(tx, &msg, old_state, old_vis, old_exp)?;
    Ok(msg)
}

fn collect_agent_active_msg_ids(
    tx: &redb::WriteTransaction,
    agent_id: &str,
) -> Result<Vec<String>, RpcError> {
    let by_agent = tx.open_table(INBOX_BY_AGENT_STATE).map_err(map_redb)?;
    let mut ids = Vec::new();
    for entry in by_agent
        .range((agent_id, 0u8, 0u64, "")..)
        .map_err(map_redb)?
    {
        let (k, _) = entry.map_err(map_redb)?;
        let (aid, _, _, mid) = k.value();
        if aid != agent_id {
            break;
        }
        ids.push(mid.to_string());
    }
    Ok(ids)
}

#[allow(clippy::too_many_arguments)]
fn upsert_store_meta_in_tx(
    tx: &redb::WriteTransaction,
    namespace: &str,
    key: &str,
    size_bytes: u64,
    sha256: &str,
    storage_kind: StorageKind,
    inline_bytes: Option<&[u8]>,
    expected_version: Option<u64>,
    ttl_seconds: Option<u64>,
    content_encoding: Option<String>,
    now_ms: u64,
) -> Result<StoredStoreMeta, RpcError> {
    // Phase 1: check existing metadata & expected_version
    let existing: Option<StoredStoreMeta> = {
        let tbl = tx.open_table(STORE_META).map_err(map_redb)?;
        let val = tbl
            .get((namespace, key))
            .map_err(map_redb)?
            .map(|v| serde_json::from_slice(v.value()))
            .transpose()
            .map_err(map_json)?;
        val
    };

    let (current_version, old_sha) = match &existing {
        Some(m) if !m.tombstone && !m.is_expired(now_ms) => (m.version, Some(m.sha256.clone())),
        Some(m) => (m.version, Some(m.sha256.clone())),
        None => (0, None),
    };

    if let Some(exp_v) = expected_version {
        let effective = match &existing {
            Some(m) if m.is_live(now_ms) => m.version,
            _ => 0,
        };
        if effective != exp_v {
            return Err(RpcError::from_kind(
                ErrorKind::Conflict,
                format!("version conflict: expected {exp_v}, actual {effective}"),
            )
            .with_details(serde_json::json!({
                "expected_version": exp_v,
                "current_version": effective,
            })));
        }
    }

    // Phase 2: write inline blob (if applicable), update store_meta & store_by_blob
    let new_meta = StoredStoreMeta {
        namespace: namespace.to_string(),
        key: key.to_string(),
        version: current_version.saturating_add(1),
        size_bytes,
        sha256: sha256.to_string(),
        storage_kind,
        updated_at_ms: now_ms,
        ttl_expires_at_ms: ttl_seconds.map(|s| now_ms.saturating_add(s.saturating_mul(1000))),
        tombstone: false,
        tombstone_expires_at_ms: None,
        content_encoding,
    };
    let meta_bytes = serde_json::to_vec(&new_meta).map_err(map_json)?;

    if let Some(raw) = inline_bytes {
        let mut ib: Table<&str, &[u8]> = tx.open_table(INLINE_BLOBS).map_err(map_redb)?;
        ib.insert(sha256, raw).map_err(map_redb)?;
    }
    {
        let mut sb = tx.open_table(STORE_BY_BLOB).map_err(map_redb)?;
        if let Some(old) = old_sha {
            if old != sha256 {
                let _ = sb
                    .remove((old.as_str(), namespace, key))
                    .map_err(map_redb)?;
            }
        }
        sb.insert((sha256, namespace, key), ()).map_err(map_redb)?;
    }
    {
        let mut sm = tx.open_table(STORE_META).map_err(map_redb)?;
        sm.insert((namespace, key), meta_bytes.as_slice())
            .map_err(map_redb)?;
    }

    Ok(new_meta)
}

fn map_redb<E: std::fmt::Display>(e: E) -> RpcError {
    RpcError::from_kind(ErrorKind::Internal, format!("redb error: {e}"))
}

fn map_json<E: std::fmt::Display>(e: E) -> RpcError {
    RpcError::from_kind(ErrorKind::Internal, format!("json codec error: {e}"))
}
