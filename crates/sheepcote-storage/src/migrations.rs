//! Schema version guard, automatic pre-migration `.bak` backup, and forward migrations.

use crate::schema::{ensure_all_tables, CURRENT_SCHEMA_VERSION, META_SCHEMA, SCHEMA_VERSION_KEY};
use redb::Database;
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MigrationError {
    #[error(
        "incompatible database schema version {db_version} > supported max {binary_max}; \
         refusing to start — restore the pre-upgrade `.bak` snapshot or upgrade the binary"
    )]
    IncompatibleDowngrade { db_version: u32, binary_max: u32 },
    #[error("failed to create pre-migration backup `{backup}`: {source}")]
    BackupFailed {
        backup: String,
        #[source]
        source: std::io::Error,
    },
    #[error("redb error: {0}")]
    Redb(#[source] Box<redb::Error>),
    #[error("redb transaction error: {0}")]
    Transaction(#[source] Box<redb::TransactionError>),
    #[error("redb table error: {0}")]
    Table(#[source] Box<redb::TableError>),
    #[error("redb storage error: {0}")]
    Storage(#[source] Box<redb::StorageError>),
    #[error("redb commit error: {0}")]
    Commit(#[source] Box<redb::CommitError>),
}

impl From<redb::Error> for MigrationError {
    fn from(e: redb::Error) -> Self {
        Self::Redb(Box::new(e))
    }
}
impl From<redb::TransactionError> for MigrationError {
    fn from(e: redb::TransactionError) -> Self {
        Self::Transaction(Box::new(e))
    }
}
impl From<redb::TableError> for MigrationError {
    fn from(e: redb::TableError) -> Self {
        Self::Table(Box::new(e))
    }
}
impl From<redb::StorageError> for MigrationError {
    fn from(e: redb::StorageError) -> Self {
        Self::Storage(Box::new(e))
    }
}
impl From<redb::CommitError> for MigrationError {
    fn from(e: redb::CommitError) -> Self {
        Self::Commit(Box::new(e))
    }
}

/// Validates and migrates `db` at `db_path` up to `target_version` (normally `CURRENT_SCHEMA_VERSION`).
///
/// - Fresh DB: initializes all 19 tables and writes `target_version`.
/// - `db_version > target_version`: refuses startup with `IncompatibleDowngrade`.
/// - `db_version < target_version`: closes `db`, copies `db_path` to `<db_path>.pre-v{N+1}.bak`,
///   and reopens `db` before migrating (releasing Windows mandatory file locks and quiescing state).
pub fn validate_and_migrate(
    mut db: Database,
    db_path: &Path,
    target_version: u32,
) -> Result<(Database, u32), MigrationError> {
    let existing_version = read_schema_version(&db)?;

    match existing_version {
        None => {
            let tx = db.begin_write()?;
            ensure_all_tables(&tx)?;
            {
                let mut meta = tx.open_table(META_SCHEMA)?;
                meta.insert(SCHEMA_VERSION_KEY, target_version)?;
            }
            tx.commit()?;
            Ok((db, target_version))
        }
        Some(v) if v == target_version => {
            let tx = db.begin_write()?;
            ensure_all_tables(&tx)?;
            tx.commit()?;
            Ok((db, v))
        }
        Some(v) if v > target_version => Err(MigrationError::IncompatibleDowngrade {
            db_version: v,
            binary_max: target_version,
        }),
        Some(mut current) => {
            while current < target_version {
                let next = current + 1;
                let backup_name = format!(
                    "{}.pre-v{next}.bak",
                    db_path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("state.redb")
                );
                let backup_path = db_path
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(&backup_name);
                // Close the redb handle before copying so the file is quiesced and
                // Windows mandatory file locks (ERROR_LOCK_VIOLATION / os error 33) are released.
                drop(db);
                std::fs::copy(db_path, &backup_path).map_err(|source| {
                    MigrationError::BackupFailed {
                        backup: backup_path.display().to_string(),
                        source,
                    }
                })?;
                db = Database::open(db_path)
                    .map_err(|e| MigrationError::Redb(Box::new(redb::Error::from(e))))?;

                let tx = db.begin_write()?;
                ensure_all_tables(&tx)?;
                apply_step(&tx, current, next)?;
                {
                    let mut meta = tx.open_table(META_SCHEMA)?;
                    meta.insert(SCHEMA_VERSION_KEY, next)?;
                }
                tx.commit()?;
                current = next;
            }
            Ok((db, current))
        }
    }
}

pub fn validate_and_migrate_default(
    db: Database,
    db_path: &Path,
) -> Result<(Database, u32), MigrationError> {
    validate_and_migrate(db, db_path, CURRENT_SCHEMA_VERSION)
}

fn read_schema_version(db: &Database) -> Result<Option<u32>, MigrationError> {
    let tx = db.begin_read()?;
    match tx.open_table(META_SCHEMA) {
        Ok(table) => Ok(table.get(SCHEMA_VERSION_KEY)?.map(|g| g.value())),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(MigrationError::Table(Box::new(e))),
    }
}

fn apply_step(tx: &redb::WriteTransaction, from: u32, to: u32) -> Result<(), MigrationError> {
    if from == 1 && to == 2 {
        // v1 -> v2 introduces table #19 `agent_sessions` (idempotently created by `ensure_all_tables`).
        let _ = tx.open_table(crate::schema::AGENT_SESSIONS)?;
    }
    Ok(())
}
