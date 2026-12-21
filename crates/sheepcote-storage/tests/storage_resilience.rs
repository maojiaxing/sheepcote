use serde_json::json;
use sheepcote_proto::methods::{InboxMessage, InboxState, PrincipalRecord, StoreRef};
use sheepcote_proto::rpc::ErrorKind;
use sheepcote_storage::migrations::{validate_and_migrate, MigrationError};
use sheepcote_storage::{
    compact_database, open_readonly_dump, sha256_hex, BlobManager, CommandResult,
    IdempotencyCommit, StorageCommand, StorageHandle, UploadSession, UploadTargetStore,
    CURRENT_SCHEMA_VERSION,
};
use std::collections::BTreeMap;
use std::time::Instant;
use tempfile::TempDir;

#[tokio::test]
async fn single_writer_lock_rejects_second_open() {
    let dir = TempDir::new().unwrap();
    let _first = StorageHandle::open(dir.path(), 64).unwrap();
    let second = StorageHandle::open(dir.path(), 64);
    assert!(second.is_err(), "second writer on same redb must fail");
}

#[tokio::test]
async fn mixed_group_commit_batch_isolation_and_idempotency() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 64).unwrap();
    let now = storage.now_ms();

    // Seed initial key at version 1
    let r = storage
        .execute(StorageCommand::StorePutInline {
            namespace: "ns".into(),
            key: "k1".into(),
            bytes: b"v1".to_vec(),
            sha256: sha256_hex(b"v1"),
            expected_version: Some(0),
            ttl_seconds: None,
            content_encoding: None,
            now_ms: now,
        })
        .await
        .unwrap();
    assert!(matches!(r, CommandResult::StoreMeta(m) if m.version == 1));

    // Fire concurrent mixed valid & invalid commands so they coalesce in Group Commit
    let s1 = storage.clone();
    let s2 = storage.clone();
    let s3 = storage.clone();

    let (r1, r2, r3) = tokio::join!(
        // Valid write with idempotency
        s1.execute_with_idempotency(
            StorageCommand::StorePutInline {
                namespace: "ns".into(),
                key: "k2".into(),
                bytes: b"good".to_vec(),
                sha256: sha256_hex(b"good"),
                expected_version: None,
                ttl_seconds: None,
                content_encoding: None,
                now_ms: now,
            },
            Some(IdempotencyCommit {
                principal_id: "u1".into(),
                method: "store.put".into(),
                key: "idem-k2".into(),
                params_hash: "hash-a".into(),
                expires_at_ms: now + 86_400_000,
            }),
            Some(json!({"saved": "k2"})),
        ),
        // Invalid version conflict on k1 (must NOT pollute k1 or roll back k2)
        s2.execute(StorageCommand::StorePutInline {
            namespace: "ns".into(),
            key: "k1".into(),
            bytes: b"bad".to_vec(),
            sha256: sha256_hex(b"bad"),
            expected_version: Some(99),
            ttl_seconds: None,
            content_encoding: None,
            now_ms: now,
        }),
        // Valid write to k3
        s3.execute(StorageCommand::StorePutInline {
            namespace: "ns".into(),
            key: "k3".into(),
            bytes: b"also-good".to_vec(),
            sha256: sha256_hex(b"also-good"),
            expected_version: None,
            ttl_seconds: None,
            content_encoding: None,
            now_ms: now,
        }),
    );

    assert!(r1.is_ok());
    assert_eq!(r2.unwrap_err().kind(), ErrorKind::Conflict);
    assert!(r3.is_ok());

    // Verify k1 untouched, k2 & k3 persisted
    assert_eq!(
        storage.get_store_meta("ns", "k1").unwrap().unwrap().version,
        1
    );
    assert!(storage.get_store_meta("ns", "k2").unwrap().is_some());
    assert!(storage.get_store_meta("ns", "k3").unwrap().is_some());

    // Idempotency replay with same hash succeeds; different hash returns Conflict
    let replay = storage
        .execute_with_idempotency(
            StorageCommand::RecordIdempotencyOnly,
            Some(IdempotencyCommit {
                principal_id: "u1".into(),
                method: "store.put".into(),
                key: "idem-k2".into(),
                params_hash: "hash-a".into(),
                expires_at_ms: now + 86_400_000,
            }),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(replay, CommandResult::IdempotentReplay(v) if v == json!({"saved": "k2"})));

    let mismatch = storage
        .execute_with_idempotency(
            StorageCommand::RecordIdempotencyOnly,
            Some(IdempotencyCommit {
                principal_id: "u1".into(),
                method: "store.put".into(),
                key: "idem-k2".into(),
                params_hash: "hash-DIFFERENT".into(),
                expires_at_ms: now + 86_400_000,
            }),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(mismatch.kind(), ErrorKind::Conflict);
}

#[tokio::test]
async fn inline_blob_survives_store_overwrite_ttl_and_delete_when_pinned_by_inbox() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 64).unwrap();
    let blobs = BlobManager::new(storage.clone());
    let now = storage.now_ms();

    let payload = b"small attachment <= 64 KiB".to_vec();
    let sha = sha256_hex(&payload);
    let meta = blobs
        .put_bytes(
            "inbox:t1".into(),
            "doc.txt".into(),
            payload.clone(),
            None,
            Some(1), // 1 second TTL
            None,
            now,
        )
        .await
        .unwrap();

    let att_ref = StoreRef {
        namespace: "inbox:t1".into(),
        key: "doc.txt".into(),
        version: meta.version,
        size_bytes: meta.size_bytes,
        sha256: sha.clone(),
    };

    // Pin attachment in an inbox message
    let msg = InboxMessage {
        msg_id: "msg-1".into(),
        thread_id: "t1".into(),
        parent_msg_id: None,
        from_principal_id: "u1".into(),
        sender_agent_id: None,
        to_agent_id: "a1".into(),
        hop_count: 0,
        state: InboxState::Queued,
        lease_id: None,
        lease_expires_at_ms: None,
        visible_after_ms: now,
        retry_count: 0,
        release_count: 0,
        cancel_requested: false,
        payload: json!({"task": "read"}),
        attachments: vec![att_ref.clone()],
        reply_payload: None,
        reply_attachments: None,
        reason: None,
        trace_id: None,
        created_at_ms: now,
        updated_at_ms: now,
    };
    storage
        .execute(StorageCommand::InboxSend {
            messages: vec![msg],
            attachments_to_verify: vec![(att_ref.clone(), true)],
            now_ms: now,
        })
        .await
        .unwrap();

    // Overwrite store_meta with new bytes, then delete store_meta, then run periodic maintenance past TTL/tombstone
    blobs
        .put_bytes(
            "inbox:t1".into(),
            "doc.txt".into(),
            b"overwritten".to_vec(),
            None,
            None,
            None,
            now + 10,
        )
        .await
        .unwrap();
    storage
        .execute(StorageCommand::StoreDelete {
            namespace: "inbox:t1".into(),
            key: "doc.txt".into(),
            expected_version: None,
            tombstone_ttl_ms: 100,
            now_ms: now + 20,
        })
        .await
        .unwrap();

    // Sweep expired store_meta & unreferenced inline_blobs (far in future, but within 30d archive)
    storage
        .sweep_periodic_maintenance(now + 10_000, 30 * 86_400_000)
        .await
        .unwrap();

    // Original inline blob MUST still be readable because inbox_by_blob pins it!
    let read_back = blobs
        .read_blob_bytes(&sha, payload.len() as u64)
        .await
        .unwrap();
    assert_eq!(read_back, payload);
}

#[tokio::test]
async fn two_phase_blob_gc_reuse_race_and_tx2_conflict_cleanup() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 64).unwrap();
    let blobs = BlobManager::new(storage.clone());
    let now = storage.now_ms();

    // Create a > 64 KiB disk blob
    let big = vec![0xABu8; 128 * 1024];
    let sha = sha256_hex(&big);
    let m1 = blobs
        .put_bytes(
            "ns".into(),
            "big".into(),
            big.clone(),
            None,
            None,
            None,
            now,
        )
        .await
        .unwrap();
    assert_eq!(m1.version, 1);
    assert!(blobs.blob_path(&sha).exists());

    // Delete key -> blob becomes unreferenced -> GC Phase 1 marks gc_candidates
    storage
        .execute(StorageCommand::StoreDelete {
            namespace: "ns".into(),
            key: "big".into(),
            expected_version: Some(1),
            tombstone_ttl_ms: 1000,
            now_ms: now + 10,
        })
        .await
        .unwrap();

    let marked = blobs.gc_scan_disk_blobs(now + 20).await.unwrap();
    assert_eq!(marked, 1);
    assert_eq!(storage.list_gc_candidates().unwrap().len(), 1);

    // Now simulate re-uploading the SAME sha256 via staged upload BEFORE GC Phase 2 deletes it!
    let upload_id = "up-reuse".to_string();
    let tmp = blobs.staging_path(&upload_id);
    std::fs::write(&tmp, &big).unwrap();
    storage
        .execute(StorageCommand::CreateUploadSession {
            session: UploadSession {
                upload_id: upload_id.clone(),
                tmp_path: tmp.to_string_lossy().to_string(),
                finalized_sha256: None,
                target: UploadTargetStore {
                    namespace: "ns".into(),
                    key: "big-reused".into(),
                    expected_version: None,
                    ttl_seconds: None,
                    content_encoding: None,
                },
                expires_at_ms: now + 900_000,
            },
        })
        .await
        .unwrap();

    let m2 = blobs
        .commit_staged_upload(&upload_id, &sha, now + 30)
        .await
        .unwrap();
    assert_eq!(m2.sha256, sha);
    // GC candidate was cancelled in Tx #1!
    assert!(storage.list_gc_candidates().unwrap().is_empty());

    // Running GC Phase 2 past grace period MUST NOT delete the re-referenced blob
    let deleted = blobs
        .gc_reclaim_expired(now + 10_000_000, 3_600_000)
        .await
        .unwrap();
    assert_eq!(deleted, 0);
    assert!(blobs.blob_path(&sha).exists());

    // Test Tx #2 Conflict still cleans active_uploads pin!
    let conflict_id = "up-conflict".to_string();
    let tmp2 = blobs.staging_path(&conflict_id);
    let big2 = vec![0xCDu8; 96 * 1024];
    let sha2 = sha256_hex(&big2);
    std::fs::write(&tmp2, &big2).unwrap();
    storage
        .execute(StorageCommand::CreateUploadSession {
            session: UploadSession {
                upload_id: conflict_id.clone(),
                tmp_path: tmp2.to_string_lossy().to_string(),
                finalized_sha256: None,
                target: UploadTargetStore {
                    namespace: "ns".into(),
                    key: "big-reused".into(),
                    expected_version: Some(999), // Guaranteed Conflict
                    ttl_seconds: None,
                    content_encoding: None,
                },
                expires_at_ms: now + 900_000,
            },
        })
        .await
        .unwrap();

    let err = blobs
        .commit_staged_upload(&conflict_id, &sha2, now + 40)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Conflict);
    // active_uploads row MUST be cleaned even on Conflict!
    assert!(storage.get_active_upload(&conflict_id).unwrap().is_none());
    assert!(!tmp2.exists());

    // Now big2 is unreferenced -> GC Phase 1 marks it -> GC Phase 2 after grace deletes it
    assert_eq!(blobs.gc_scan_disk_blobs(now + 50).await.unwrap(), 1);
    assert_eq!(
        blobs
            .gc_reclaim_expired(now + 4_000_000, 3_600_000)
            .await
            .unwrap(),
        1
    );
    assert!(!blobs.blob_path(&sha2).exists());
}

#[tokio::test]
async fn off_actor_large_blob_io_does_not_block_metadata_writes() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 64).unwrap();
    let blobs = BlobManager::new(storage.clone());
    let now = storage.now_ms();

    let big = vec![0x55u8; 8 * 1024 * 1024]; // 8 MiB
    let blobs_clone = blobs.clone();
    let big_task = tokio::spawn(async move {
        blobs_clone
            .put_bytes("ns".into(), "8m".into(), big, None, None, None, now)
            .await
            .unwrap()
    });

    // Concurrently execute metadata writes while 8 MiB file is being hashed/written off-actor
    let start = Instant::now();
    for i in 0..20 {
        storage
            .execute(StorageCommand::StorePutInline {
                namespace: "meta".into(),
                key: format!("k{i}"),
                bytes: b"tiny".to_vec(),
                sha256: sha256_hex(b"tiny"),
                expected_version: None,
                ttl_seconds: None,
                content_encoding: None,
                now_ms: now,
            })
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    let _ = big_task.await.unwrap();
    assert!(
        elapsed.as_secs() < 15,
        "metadata writes took unexpectedly long: {elapsed:?}"
    );
}

#[tokio::test]
async fn migration_backup_downgrade_refusal_compact_and_redacted_readonly_dump() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.redb");

    // Seed DB with a principal holding secret token_hashes
    {
        let storage = StorageHandle::open(dir.path(), 64).unwrap();
        let mut ns = BTreeMap::new();
        ns.insert(
            "*".into(),
            sheepcote_proto::methods::NamespaceAccess::ReadWrite,
        );
        storage
            .execute(StorageCommand::UpsertPrincipal {
                record: PrincipalRecord {
                    id: "admin-1".into(),
                    owner_user_id: None,
                    roles: vec!["admin".into()],
                    pubkey_fingerprints: vec!["SHA256:testfp".into()],
                    cert_sha256_fingerprints: vec![],
                    token_hashes: vec!["deadbeef_secret_hash".into()],
                    allowed_methods: vec!["*".into()],
                    allowed_namespaces: ns,
                    allowed_machines: vec!["*".into()],
                    allowed_agent_profiles: None,
                },
            })
            .await
            .unwrap();
    } // drop StorageHandle so redb writer lock is released

    // Offline read-only dump must succeed and redact token_hashes
    let dump = open_readonly_dump(&db_path).unwrap();
    assert_eq!(dump["schema_version"], CURRENT_SCHEMA_VERSION);
    let dumped_hashes = dump["principals"][0]["token_hashes"].as_array().unwrap();
    assert_eq!(dumped_hashes[0], "[REDACTED]");
    assert!(!dump.to_string().contains("deadbeef_secret_hash"));

    // Offline compaction loop runs cleanly
    let _rounds = compact_database(&db_path).unwrap();

    // Forward migration creates `state.redb.pre-v{N+1}.bak`
    {
        let db = redb::Database::open(&db_path).unwrap();
        let (_db, new_v) = validate_and_migrate(db, &db_path, CURRENT_SCHEMA_VERSION + 1).unwrap();
        assert_eq!(new_v, CURRENT_SCHEMA_VERSION + 1);
    }
    let bak = dir.path().join(format!(
        "state.redb.pre-v{}.bak",
        CURRENT_SCHEMA_VERSION + 1
    ));
    assert!(bak.exists(), "pre-migration backup must be created");

    // Offline dump works directly on the `.bak` cold snapshot too
    let bak_dump = open_readonly_dump(&bak).unwrap();
    assert_eq!(bak_dump["schema_version"], CURRENT_SCHEMA_VERSION);

    // Downgrade attempt (opening v{N+1} DB with binary max v{N}) MUST refuse startup
    let err = StorageHandle::open(dir.path(), 64)
        .err()
        .expect("downgrade must fail");
    let has_incompatible = err.chain().any(|c| {
        matches!(
            c.downcast_ref::<MigrationError>(),
            Some(MigrationError::IncompatibleDowngrade { .. })
        )
    });
    assert!(
        has_incompatible
            || err
                .to_string()
                .contains("incompatible database schema version"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn agent_sessions_v1_to_v2_migration_crud_guards_and_retention_purge() {
    use sheepcote_proto::methods::{
        AgentAccessLevel, AgentSessionRecord, AgentSessionState, AgentTurnState,
    };

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("state.redb");

    // Simulate an existing v1 database before upgrading to v2.
    {
        let db = redb::Database::create(&db_path).unwrap();
        let (_db, v) = validate_and_migrate(db, &db_path, 1).unwrap();
        assert_eq!(v, 1);
    }

    // Opening with StorageHandle runs v1 -> v2 migration and creates `.pre-v2.bak`.
    let storage = StorageHandle::open(dir.path(), 64).unwrap();
    assert!(dir.path().join("state.redb.pre-v2.bak").exists());

    let now = storage.now_ms();
    let sess = AgentSessionRecord {
        session_id: "ags_01".into(),
        owner_principal_id: "alice".into(),
        owner_user_id: None,
        machine_id: "node-a".into(),
        profile_id: "pi".into(),
        bound_agent_id: None,
        forked_from_session_id: None,
        parent_session_id: None,
        parent_turn_id: None,
        parent_tool_call_id: None,
        role_label: None,
        native_session_id: None,
        cwd: None,
        extra_dirs: vec![],
        model: None,
        access: AgentAccessLevel::Workspace,
        state: AgentSessionState::Active,
        labels: Default::default(),
        created_at_ms: now,
        updated_at_ms: now,
        active_turn_id: Some("agt_transient".into()),
        active_turn_state: Some(AgentTurnState::Running),
        last_turn_id: Some("agt_prev".into()),
        last_turn_state: Some(AgentTurnState::Completed),
        last_turn_seq: Some(42),
        last_turn_interrupted: true,
    };

    // Upsert strips transient turn overlay fields before persisting
    let res = storage
        .execute_with_idempotency(
            StorageCommand::UpsertAgentSession {
                record: sess.clone(),
                caller_principal_id: "alice".into(),
                caller_is_admin: false,
            },
            Some(IdempotencyCommit {
                principal_id: "alice".into(),
                method: "agent.session_open".into(),
                key: "open-k1".into(),
                params_hash: "h1".into(),
                expires_at_ms: now + 60_000,
            }),
            None,
        )
        .await
        .unwrap();
    let CommandResult::AgentSession(saved) = res else {
        panic!("expected AgentSession");
    };
    assert!(saved.active_turn_id.is_none());
    assert!(saved.active_turn_state.is_none());
    assert!(saved.last_turn_id.is_none());

    // Pre-check idempotency lookup works
    let idem = storage
        .get_idempotency("alice", "agent.session_open", "open-k1", now)
        .unwrap()
        .expect("idempotency record must exist");
    assert_eq!(idem.params_hash, "h1");
    assert!(storage
        .get_idempotency("alice", "agent.session_open", "open-k1", now + 60_001)
        .unwrap()
        .is_none());

    // Cross-machine UpdateAgentSessionMeta MUST fail with Forbidden
    let err = storage
        .execute(StorageCommand::UpdateAgentSessionMeta {
            session_id: "ags_01".into(),
            machine_id: "evil-node".into(),
            native_session_id: Some("native-1".into()),
            resolved_cwd: Some("/tmp".into()),
            updated_at_ms: now + 10,
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Forbidden);

    // Legitimate UpdateAgentSessionMeta writes native_session_id and fills missing cwd
    let CommandResult::AgentSession(updated) = storage
        .execute(StorageCommand::UpdateAgentSessionMeta {
            session_id: "ags_01".into(),
            machine_id: "node-a".into(),
            native_session_id: Some("native-1".into()),
            resolved_cwd: Some("/work".into()),
            updated_at_ms: now + 20,
        })
        .await
        .unwrap()
    else {
        panic!("expected AgentSession");
    };
    assert_eq!(updated.native_session_id.as_deref(), Some("native-1"));
    assert_eq!(updated.cwd.as_deref(), Some("/work"));

    // Non-owner cannot close
    let err = storage
        .execute(StorageCommand::CloseAgentSession {
            session_id: "ags_01".into(),
            caller_principal_id: "bob".into(),
            caller_is_admin: false,
            updated_at_ms: now + 30,
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Forbidden);

    // Owner closes session
    let CommandResult::AgentSession(closed) = storage
        .execute(StorageCommand::CloseAgentSession {
            session_id: "ags_01".into(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
            updated_at_ms: now + 40,
        })
        .await
        .unwrap()
    else {
        panic!("expected AgentSession");
    };
    assert_eq!(closed.state, AgentSessionState::Closed);

    // Updating a Closed session MUST fail with Conflict (never resurrect)
    let err = storage
        .execute(StorageCommand::UpdateAgentSessionMeta {
            session_id: "ags_01".into(),
            machine_id: "node-a".into(),
            native_session_id: Some("native-2".into()),
            resolved_cwd: None,
            updated_at_ms: now + 50,
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Conflict);

    // Retention purge removes closed session past cutoff while keeping active sessions
    let mut active_sess = sess;
    active_sess.session_id = "ags_02".into();
    storage
        .execute(StorageCommand::UpsertAgentSession {
            record: active_sess,
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
        })
        .await
        .unwrap();

    storage
        .sweep_periodic_maintenance_with_agent_retention(now + 10_000, 30 * 86_400_000, 1_000)
        .await
        .unwrap();

    assert!(storage.get_agent_session("ags_01").unwrap().is_none());
    assert!(storage.get_agent_session("ags_02").unwrap().is_some());
}
