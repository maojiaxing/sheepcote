//! All 18 physical `redb::TableDefinition` declarations (13 logical entity/index groups)
//! and persisted JSON value structures.

use redb::TableDefinition;
use serde::{Deserialize, Serialize};
use sheepcote_proto::methods::{StoreObjectMeta, StoreRef};
use std::collections::BTreeMap;

/// Current persisted schema version.
pub const CURRENT_SCHEMA_VERSION: u32 = 2;
/// Key inside `meta_schema` storing the schema version.
pub const SCHEMA_VERSION_KEY: &str = "schema_version";
/// Payloads `<= 64 KiB` are stored in content-addressed `inline_blobs(sha256 -> bytes)`.
pub const INLINE_BLOB_THRESHOLD: usize = 64 * 1024;

// ---- 18 Physical redb TableDefinitions ----

/// #1 Schema metadata (`"schema_version" -> u32`).
pub const META_SCHEMA: TableDefinition<&str, u32> = TableDefinition::new("meta_schema");

/// #2 Authoritative principals (`principal_id -> PrincipalRecord JSON`).
pub const PRINCIPALS: TableDefinition<&str, &[u8]> = TableDefinition::new("principals");

/// #3 One-time short-lived enrollment tokens (`token_hash -> EnrollmentTokenRecord JSON`).
pub const ENROLLMENT_TOKENS: TableDefinition<&str, &[u8]> =
    TableDefinition::new("enrollment_tokens");

/// #4 `--via` external pipe machine registry (`machine_id -> StoredMachineRecord JSON`).
pub const MACHINES: TableDefinition<&str, &[u8]> = TableDefinition::new("machines");

/// #5 Active terminal ownership & labels (`(machine_id, terminal_id) -> ActiveTerminalOwnership JSON`).
pub const TERMINALS_ACTIVE: TableDefinition<(&str, &str), &[u8]> =
    TableDefinition::new("terminals_active");

/// #6 Static agent metadata (`agent_id -> StoredAgentRecord JSON`).
pub const AGENTS: TableDefinition<&str, &[u8]> = TableDefinition::new("agents");

/// #7 Active inbox messages (`msg_id -> InboxMessage JSON`).
pub const INBOX_ACTIVE: TableDefinition<&str, &[u8]> = TableDefinition::new("inbox_active");

/// #8 Hot lease expiry index (`(lease_expires_at_ms, msg_id) -> ()`).
pub const INBOX_BY_LEASE: TableDefinition<(u64, &str), ()> = TableDefinition::new("inbox_by_lease");

/// #9 Hot agent/state/visibility index (`(agent_id, state_u8, visible_after_ms, msg_id) -> ()`).
pub const INBOX_BY_AGENT_STATE: TableDefinition<(&str, u8, u64, &str), ()> =
    TableDefinition::new("inbox_by_agent_state");

/// #10 Reverse reference index pinning active & archived inbox attachment blobs (`(sha256, msg_id) -> ()`).
pub const INBOX_BY_BLOB: TableDefinition<(&str, &str), ()> = TableDefinition::new("inbox_by_blob");

/// #11 Archived terminal-state inbox messages (`msg_id -> InboxMessage JSON`, 30d retention).
pub const INBOX_ARCHIVE: TableDefinition<&str, &[u8]> = TableDefinition::new("inbox_archive");

/// #12 Archived messages indexed by thread (`(thread_id, msg_id) -> ()`).
pub const INBOX_ARCHIVE_BY_THREAD: TableDefinition<(&str, &str), ()> =
    TableDefinition::new("inbox_archive_by_thread");

/// #13 Terminal idempotency records (`(principal_id, method, key) -> TerminalIdempotencyRecord JSON`).
pub const IDEMPOTENCY_KEYS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("idempotency_keys");

/// #14 Store object metadata (`(namespace, key) -> StoredStoreMeta JSON`).
pub const STORE_META: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("store_meta");

/// #15 Store reverse blob reference index (`(sha256, namespace, key) -> ()`).
pub const STORE_BY_BLOB: TableDefinition<(&str, &str, &str), ()> =
    TableDefinition::new("store_by_blob");

/// #16 Content-addressed inline blobs `<= 64 KiB` (`sha256 -> raw bytes`).
pub const INLINE_BLOBS: TableDefinition<&str, &[u8]> = TableDefinition::new("inline_blobs");

/// #17 Active streaming upload sessions (`upload_id -> UploadSession JSON`).
pub const ACTIVE_UPLOADS: TableDefinition<&str, &[u8]> = TableDefinition::new("active_uploads");

/// #18 Two-phase disk blob GC candidates (`sha256 -> marked_at_ms`).
pub const GC_CANDIDATES: TableDefinition<&str, u64> = TableDefinition::new("gc_candidates");

/// #19 Managed agent conversation sessions (`session_id -> AgentSessionRecord JSON`).
pub const AGENT_SESSIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("agent_sessions");

// ---- Persisted Value Structs ----

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrollmentTokenRecord {
    pub token_id: String,
    pub token_hash: String,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_user_id: Option<String>,
    pub allowed_machines: Vec<String>,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredMachineRecord {
    pub machine_id: String,
    pub via_command: String,
    #[serde(default)]
    pub via_args: Vec<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveTerminalOwnership {
    pub owner_principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_user_id: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredAgentRecord {
    pub agent_id: String,
    pub owner_principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_pollers: Vec<String>,
    #[serde(default)]
    pub allow_from: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TerminalIdempotencyRecord {
    pub params_hash: String,
    pub completed_ok: bool,
    pub response_json: serde_json::Value,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    Inline,
    DiskBlob,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredStoreMeta {
    pub namespace: String,
    pub key: String,
    pub version: u64,
    pub size_bytes: u64,
    pub sha256: String,
    pub storage_kind: StorageKind,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_expires_at_ms: Option<u64>,
    pub tombstone: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tombstone_expires_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_encoding: Option<String>,
}

impl StoredStoreMeta {
    pub fn to_public(&self) -> StoreObjectMeta {
        StoreObjectMeta {
            namespace: self.namespace.clone(),
            key: self.key.clone(),
            version: self.version,
            size_bytes: self.size_bytes,
            sha256: self.sha256.clone(),
            updated_at_ms: self.updated_at_ms,
            ttl_expires_at_ms: self.ttl_expires_at_ms,
            content_encoding: self.content_encoding.clone(),
        }
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.ttl_expires_at_ms.is_some_and(|exp| now_ms >= exp)
    }

    pub fn is_live(&self, now_ms: u64) -> bool {
        !self.tombstone && !self.is_expired(now_ms)
    }

    pub fn matches_ref(&self, r: &StoreRef) -> bool {
        self.namespace == r.namespace
            && self.key == r.key
            && self.version == r.version
            && self.size_bytes == r.size_bytes
            && self.sha256 == r.sha256
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadTargetStore {
    pub namespace: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_encoding: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadSession {
    pub upload_id: String,
    pub tmp_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalized_sha256: Option<String>,
    pub target: UploadTargetStore,
    pub expires_at_ms: u64,
}

/// Ensures all 19 physical `redb` tables exist inside a write transaction.
pub fn ensure_all_tables(tx: &redb::WriteTransaction) -> Result<(), redb::TableError> {
    let _ = tx.open_table(META_SCHEMA)?;
    let _ = tx.open_table(PRINCIPALS)?;
    let _ = tx.open_table(ENROLLMENT_TOKENS)?;
    let _ = tx.open_table(MACHINES)?;
    let _ = tx.open_table(TERMINALS_ACTIVE)?;
    let _ = tx.open_table(AGENTS)?;
    let _ = tx.open_table(INBOX_ACTIVE)?;
    let _ = tx.open_table(INBOX_BY_LEASE)?;
    let _ = tx.open_table(INBOX_BY_AGENT_STATE)?;
    let _ = tx.open_table(INBOX_BY_BLOB)?;
    let _ = tx.open_table(INBOX_ARCHIVE)?;
    let _ = tx.open_table(INBOX_ARCHIVE_BY_THREAD)?;
    let _ = tx.open_table(IDEMPOTENCY_KEYS)?;
    let _ = tx.open_table(STORE_META)?;
    let _ = tx.open_table(STORE_BY_BLOB)?;
    let _ = tx.open_table(INLINE_BLOBS)?;
    let _ = tx.open_table(ACTIVE_UPLOADS)?;
    let _ = tx.open_table(GC_CANDIDATES)?;
    let _ = tx.open_table(AGENT_SESSIONS)?;
    Ok(())
}
