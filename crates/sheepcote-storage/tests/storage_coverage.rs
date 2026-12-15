use serde_json::json;
use sheepcote_proto::methods::{
    InboxMessage, InboxState, NamespaceAccess, PrincipalRecord, StoreRef,
};
use sheepcote_proto::rpc::ErrorKind;
use sheepcote_storage::{
    compact_database, open_readonly_dump, sha256_hex, ActiveTerminalOwnership, BlobManager,
    CommandResult, EnrollmentTokenRecord, IdempotencyCommit, StorageCommand, StorageHandle,
    StoredAgentRecord, StoredMachineRecord, UploadSession, UploadTargetStore,
    INLINE_BLOB_THRESHOLD,
};
use std::collections::BTreeMap;
use tempfile::TempDir;

#[tokio::test]
async fn full_storage_commands_indexes_gc_and_dump_coverage() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 32).unwrap();
    let blobs = BlobManager::new(storage.clone());
    let now = storage.now_ms();
    assert!(storage.last_batch_size() <= 32);

    // 1. Principals, Bootstrap, Pubkey/Cert/Token lookups, Delete
    let mut ns = BTreeMap::new();
    ns.insert("*".into(), NamespaceAccess::ReadWrite);
    let admin = PrincipalRecord {
        id: "admin".into(),
        owner_user_id: None,
        roles: vec!["admin".into()],
        pubkey_fingerprints: vec!["SHA256:adm".into()],
        cert_sha256_fingerprints: vec!["AABBCCDD".into()],
        token_hashes: vec![sha256_hex(b"adm-tok")],
        allowed_methods: vec!["*".into()],
        allowed_namespaces: ns.clone(),
        allowed_machines: vec!["*".into()],
        allowed_agent_profiles: None,
    };
    storage
        .execute(StorageCommand::BootstrapPrincipals {
            records: vec![admin.clone()],
        })
        .await
        .unwrap();
    // Bootstrap again when non-empty is a no-op returning 0
    let bs2 = storage
        .execute(StorageCommand::BootstrapPrincipals {
            records: vec![PrincipalRecord::local_admin()],
        })
        .await
        .unwrap();
    assert!(matches!(bs2, CommandResult::Unit));
    assert_eq!(storage.list_principals().len(), 1);

    assert_eq!(storage.get_principal("admin").unwrap().id, "admin");
    assert_eq!(storage.list_principals().len(), 1);
    assert_eq!(storage.verify_ssh_pubkey("SHA256:adm").unwrap().id, "admin");
    assert_eq!(storage.verify_mtls_cert("aabbccdd").unwrap().id, "admin");
    assert_eq!(
        storage
            .verify_token_hash(&sha256_hex(b"adm-tok"))
            .unwrap()
            .id,
        "admin"
    );

    // 2. EnrollmentToken create + consume + error paths + expiry
    let tok_hash = sha256_hex(b"enroll-secret");
    storage
        .execute(StorageCommand::CreateEnrollmentToken {
            record: EnrollmentTokenRecord {
                token_id: "tok1".into(),
                token_hash: tok_hash.clone(),
                role: "node".into(),
                owner_user_id: None,
                allowed_machines: vec!["m1".into()],
                created_at_ms: now,
                expires_at_ms: now + 60_000,
                consumed_at_ms: None,
            },
        })
        .await
        .unwrap();
    // Wrong machine_id fails
    let bad_m = storage
        .execute(StorageCommand::ConsumeEnrollmentToken {
            token_hash: tok_hash.clone(),
            machine_id: "m-wrong".into(),
            ssh_pubkey_fp: "SHA256:node1".into(),
            new_principal_id: "node:m1".into(),
            new_bearer_hash: sha256_hex(b"nb1"),
            now_ms: now + 10,
        })
        .await
        .unwrap_err();
    assert_eq!(bad_m.kind(), ErrorKind::Forbidden);
    // Valid consume
    storage
        .execute(StorageCommand::ConsumeEnrollmentToken {
            token_hash: tok_hash.clone(),
            machine_id: "m1".into(),
            ssh_pubkey_fp: "SHA256:node1".into(),
            new_principal_id: "node:m1".into(),
            new_bearer_hash: sha256_hex(b"nb1"),
            now_ms: now + 20,
        })
        .await
        .unwrap();
    // Reuse fails with Unauthorized
    let reuse = storage
        .execute(StorageCommand::ConsumeEnrollmentToken {
            token_hash: tok_hash.clone(),
            machine_id: "m1".into(),
            ssh_pubkey_fp: "SHA256:node1".into(),
            new_principal_id: "node:m1".into(),
            new_bearer_hash: sha256_hex(b"nb2"),
            now_ms: now + 30,
        })
        .await
        .unwrap_err();
    assert_eq!(reuse.kind(), ErrorKind::Unauthorized);

    storage
        .execute(StorageCommand::DeletePrincipal {
            principal_id: "node:m1".into(),
        })
        .await
        .unwrap();

    // 3. Machines & Terminals Active & Labels & Reconcile
    storage
        .execute(StorageCommand::PutMachine {
            record: StoredMachineRecord {
                machine_id: "m1".into(),
                via_command: "ssh".into(),
                via_args: vec!["h".into()],
                labels: BTreeMap::from([("env".into(), "ci".into())]),
            },
        })
        .await
        .unwrap();
    assert_eq!(storage.list_machines().unwrap().len(), 1);
    assert_eq!(storage.get_machine("m1").unwrap().unwrap().machine_id, "m1");

    storage
        .execute(StorageCommand::UpsertTerminalActive {
            machine_id: "m1".into(),
            terminal_id: "t1".into(),
            ownership: ActiveTerminalOwnership {
                owner_principal_id: "admin".into(),
                owner_user_id: None,
                labels: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::UpsertTerminalActive {
            machine_id: "m1".into(),
            terminal_id: "t2".into(),
            ownership: ActiveTerminalOwnership {
                owner_principal_id: "admin".into(),
                owner_user_id: None,
                labels: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::UpdateTerminalLabels {
            machine_id: "m1".into(),
            terminal_id: "t1".into(),
            labels: BTreeMap::from([("k".into(), "v".into())]),
        })
        .await
        .unwrap();
    assert_eq!(storage.list_terminals_active().unwrap().len(), 2);
    assert_eq!(
        storage
            .get_terminal_owner("m1", "t1")
            .unwrap()
            .unwrap()
            .labels["k"],
        "v"
    );
    // Reconcile drops t2 when only ["t1"] reported active
    storage
        .execute(StorageCommand::ReconcileMachineTerminals {
            machine_id: "m1".into(),
            active_terminal_ids: vec!["t1".into()],
        })
        .await
        .unwrap();
    assert_eq!(storage.list_terminals_active().unwrap().len(), 1);
    storage
        .execute(StorageCommand::RemoveTerminalActive {
            machine_id: "m1".into(),
            terminal_id: "t1".into(),
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::DeleteMachine {
            machine_id: "m1".into(),
        })
        .await
        .unwrap();

    // 4. Agents register, hijack prevention, delete protection & force delete
    let agent = StoredAgentRecord {
        agent_id: "ag1".into(),
        owner_principal_id: "alice".into(),
        machine_id: Some("m1".into()),
        labels: BTreeMap::from([("role".into(), "coder".into())]),
        allowed_pollers: vec!["bob".into()],
        allow_from: vec!["*".into()],
    };
    storage
        .execute(StorageCommand::UpsertAgent {
            record: agent.clone(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
        })
        .await
        .unwrap();
    assert_eq!(storage.get_agent("ag1").unwrap().agent_id, "ag1");
    assert_eq!(storage.list_agents().len(), 1);
    let hijack = storage
        .execute(StorageCommand::UpsertAgent {
            record: agent.clone(),
            caller_principal_id: "eve".into(),
            caller_is_admin: false,
        })
        .await
        .unwrap_err();
    assert_eq!(hijack.kind(), ErrorKind::Forbidden);

    // 5. Store + BlobManager put_bytes + streaming upload (inline & disk) + delete + quota + GC
    let disk_data = vec![0x77u8; INLINE_BLOB_THRESHOLD + 4096];
    let disk_sha = sha256_hex(&disk_data);
    let dmeta = blobs
        .put_bytes(
            "ns1".into(),
            "disk.bin".into(),
            disk_data.clone(),
            None,
            Some(3600),
            Some("raw".into()),
            now,
        )
        .await
        .unwrap();
    assert!(dmeta.to_public().size_bytes == disk_data.len() as u64);
    assert_eq!(
        blobs
            .read_blob_bytes(&disk_sha, dmeta.size_bytes)
            .await
            .unwrap(),
        disk_data
    );
    assert!(blobs.total_disk_blobs_bytes().await >= disk_data.len() as u64);
    assert_eq!(
        storage
            .list_store_meta("ns1", Some("disk"), now)
            .unwrap()
            .len(),
        1
    );

    // Inline staged upload + hash mismatch branch
    let up_bad = "up-bad";
    let tmp_bad = blobs.staging_path(up_bad);
    std::fs::write(&tmp_bad, b"hello").unwrap();
    storage
        .execute(StorageCommand::CreateUploadSession {
            session: UploadSession {
                upload_id: up_bad.into(),
                tmp_path: tmp_bad.to_string_lossy().to_string(),
                finalized_sha256: None,
                target: UploadTargetStore {
                    namespace: "ns1".into(),
                    key: "small.txt".into(),
                    expected_version: None,
                    ttl_seconds: None,
                    content_encoding: None,
                },
                expires_at_ms: now + 60_000,
            },
        })
        .await
        .unwrap();
    assert!(blobs
        .commit_staged_upload(up_bad, &sha256_hex(b"wrong"), now)
        .await
        .is_err());

    let up_small = "up-small";
    let tmp_small = blobs.staging_path(up_small);
    std::fs::write(&tmp_small, b"inline staged").unwrap();
    storage
        .execute(StorageCommand::CreateUploadSession {
            session: UploadSession {
                upload_id: up_small.into(),
                tmp_path: tmp_small.to_string_lossy().to_string(),
                finalized_sha256: None,
                target: UploadTargetStore {
                    namespace: "ns1".into(),
                    key: "small.txt".into(),
                    expected_version: None,
                    ttl_seconds: Some(10),
                    content_encoding: None,
                },
                expires_at_ms: now + 60_000,
            },
        })
        .await
        .unwrap();
    let smeta = blobs
        .commit_staged_upload(up_small, &sha256_hex(b"inline staged"), now)
        .await
        .unwrap();
    assert_eq!(
        blobs
            .read_blob_bytes(&smeta.sha256, smeta.size_bytes)
            .await
            .unwrap(),
        b"inline staged"
    );

    // 6. Full Inbox Lifecycle: send (pinned attachment), poll, ack, hold, release, re-poll, fail, cancel, sweep
    let att_ref = StoreRef {
        namespace: "ns1".into(),
        key: "disk.bin".into(),
        version: dmeta.version,
        size_bytes: dmeta.size_bytes,
        sha256: dmeta.sha256.clone(),
    };
    let make_msg = |id: &str| InboxMessage {
        msg_id: id.into(),
        thread_id: "thr1".into(),
        parent_msg_id: None,
        from_principal_id: "alice".into(),
        sender_agent_id: None,
        to_agent_id: "ag1".into(),
        hop_count: 0,
        state: InboxState::Queued,
        lease_id: None,
        lease_expires_at_ms: None,
        visible_after_ms: now,
        retry_count: 0,
        release_count: 0,
        cancel_requested: false,
        payload: json!({"task": id}),
        attachments: vec![att_ref.clone()],
        reply_payload: None,
        reply_attachments: None,
        reason: None,
        trace_id: Some("tr1".into()),
        created_at_ms: now,
        updated_at_ms: now,
    };

    // Send m_1_fail and m_2_cancel; cancel m_2_cancel immediately while queued, then test Poll->Ack->Hold->Release->Poll->Fail on m_1_fail
    storage
        .execute_with_idempotency(
            StorageCommand::InboxSend {
                messages: vec![make_msg("m_1_fail"), make_msg("m_2_cancel")],
                attachments_to_verify: vec![(att_ref.clone(), true)],
                now_ms: now,
            },
            Some(IdempotencyCommit {
                principal_id: "alice".into(),
                method: "inbox.send".into(),
                key: "k-idem-1".into(),
                params_hash: "ph1".into(),
                expires_at_ms: now + 5000,
            }),
            Some(json!({"ok": true})),
        )
        .await
        .unwrap();
    assert!(storage
        .get_idempotency("alice", "inbox.send", "k-idem-1", now + 10)
        .unwrap()
        .is_some());
    assert!(storage
        .get_idempotency("alice", "inbox.send", "k-idem-1", now + 6000)
        .unwrap()
        .is_none());

    // Cancel queued m_2_cancel -> moves directly to archive
    storage
        .execute(StorageCommand::InboxCancel {
            msg_id: "m_2_cancel".into(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
            now_ms: now + 5,
        })
        .await
        .unwrap();

    // Delete agent with queued messages without force -> Conflict
    let del_busy = storage
        .execute(StorageCommand::DeleteAgent {
            agent_id: "ag1".into(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
            force: false,
            now_ms: now,
        })
        .await
        .unwrap_err();
    assert_eq!(del_busy.kind(), ErrorKind::Conflict);

    // Poll m_1_fail
    let CommandResult::OptionalInboxMessage(Some(polled)) = storage
        .execute(StorageCommand::InboxPollClaim {
            agent_id: "ag1".into(),
            now_ms: now + 10,
            lease_duration_ms: 1000,
            lease_id: "ls1".into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected message");
    };
    assert_eq!(polled.msg_id, "m_1_fail");
    // Cancel leased message marks cancel_requested=true
    let CommandResult::InboxCancelOutcome {
        message: c_leased,
        notify_cancel_requested: _,
    } = storage
        .execute(StorageCommand::InboxCancel {
            msg_id: "m_1_fail".into(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
            now_ms: now + 15,
        })
        .await
        .unwrap()
    else {
        panic!("expected cancel");
    };
    assert!(c_leased.cancel_requested);

    // Ack + Hold -> Release (backoff)
    storage
        .execute(StorageCommand::InboxAck {
            msg_id: "m_1_fail".into(),
            lease_id: "ls1".into(),
            now_ms: now + 20,
            ack_lease_ms: 2000,
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::InboxHold {
            msg_id: "m_1_fail".into(),
            lease_id: "ls1".into(),
            extend_ms: 5000,
            max_extend_ms: 60_000,
            max_total_ms: 120_000,
            now_ms: now + 25,
        })
        .await
        .unwrap();
    assert_eq!(
        storage.inspect_stats(now + 1000).unwrap().held_leases_count,
        1
    );
    storage
        .execute(StorageCommand::InboxRelease {
            msg_id: "m_1_fail".into(),
            lease_id: "ls1".into(),
            reason: Some("later".into()),
            now_ms: now + 30,
            max_releases: 3,
            base_backoff_ms: 10,
            max_backoff_ms: 100,
        })
        .await
        .unwrap();

    // Poll released message & InboxFail
    let CommandResult::OptionalInboxMessage(Some(polled2)) = storage
        .execute(StorageCommand::InboxPollClaim {
            agent_id: "ag1".into(),
            now_ms: now + 50,
            lease_duration_ms: 1000,
            lease_id: "ls2".into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected released msg");
    };
    assert_eq!(polled2.msg_id, "m_1_fail");
    storage
        .execute(StorageCommand::InboxFail {
            msg_id: "m_1_fail".into(),
            lease_id: "ls2".into(),
            reason: "boom".into(),
            now_ms: now + 60,
        })
        .await
        .unwrap();

    // Send m_3_exp, poll it, and let lease expire via sweep_expired_leases (until retries exhausted)
    storage
        .execute(StorageCommand::InboxSend {
            messages: vec![make_msg("m_3_exp")],
            attachments_to_verify: vec![(att_ref.clone(), true)],
            now_ms: now + 70,
        })
        .await
        .unwrap();
    let _ = storage
        .execute(StorageCommand::InboxPollClaim {
            agent_id: "ag1".into(),
            now_ms: now + 80,
            lease_duration_ms: 100,
            lease_id: "ls_exp".into(),
        })
        .await
        .unwrap();
    let expired = storage.sweep_expired_leases(now + 500, 0).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].state, InboxState::Failed);

    assert_eq!(storage.list_inbox_messages(false).unwrap().len(), 0);
    assert_eq!(storage.list_inbox_messages(true).unwrap().len(), 3);
    assert!(storage.get_inbox_message("m_1_fail").unwrap().is_some());

    // Store delete + periodic maintenance sweep
    storage
        .execute(StorageCommand::StoreDelete {
            namespace: "ns1".into(),
            key: "small.txt".into(),
            expected_version: None,
            tombstone_ttl_ms: 10,
            now_ms: now + 100,
        })
        .await
        .unwrap();
    let _ = storage
        .sweep_periodic_maintenance(now + 100_000, 100)
        .await
        .unwrap();

    // Put another machine & terminal right before drop to exercise full open_readonly_dump
    storage
        .execute(StorageCommand::PutMachine {
            record: StoredMachineRecord {
                machine_id: "dump-m".into(),
                via_command: "cat".into(),
                via_args: vec![],
                labels: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::UpsertTerminalActive {
            machine_id: "dump-m".into(),
            terminal_id: "dump-t".into(),
            ownership: ActiveTerminalOwnership {
                owner_principal_id: "admin".into(),
                owner_user_id: None,
                labels: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    storage
        .execute(StorageCommand::CreateEnrollmentToken {
            record: EnrollmentTokenRecord {
                token_id: "dump-tok".into(),
                token_hash: "supersecret".into(),
                role: "node".into(),
                owner_user_id: None,
                allowed_machines: vec!["*".into()],
                created_at_ms: now,
                expires_at_ms: now + 999_999,
                consumed_at_ms: None,
            },
        })
        .await
        .unwrap();
    let stale_tmp = blobs.staging_path("expired-up");
    std::fs::write(&stale_tmp, b"tmp").unwrap();
    storage
        .execute(StorageCommand::CreateUploadSession {
            session: UploadSession {
                upload_id: "expired-up".into(),
                tmp_path: stale_tmp.to_string_lossy().to_string(),
                finalized_sha256: None,
                target: UploadTargetStore {
                    namespace: "ns1".into(),
                    key: "tmp".into(),
                    expected_version: None,
                    ttl_seconds: None,
                    content_encoding: None,
                },
                expires_at_ms: now + 999_999,
            },
        })
        .await
        .unwrap();

    drop(blobs);
    drop(storage);

    let db_path = dir.path().join("state.redb");
    let dump = open_readonly_dump(&db_path).unwrap();
    assert!(!dump.to_string().contains("supersecret"));
    assert_eq!(dump["machines"].as_array().unwrap().len(), 1);
    assert_eq!(dump["terminals_active"].as_array().unwrap().len(), 1);
    assert_eq!(dump["agents"].as_array().unwrap().len(), 1);
    assert!(compact_database(&db_path).is_ok());
}

#[tokio::test]
async fn storage_error_and_edge_branches_coverage() {
    let dir = TempDir::new().unwrap();
    let storage = StorageHandle::open(dir.path(), 16).unwrap();
    let blobs = BlobManager::new(storage.clone());
    let now = storage.now_ms();

    // Missing inline / missing disk blob read
    assert_eq!(
        blobs
            .read_blob_bytes("00deadbeef", 1024)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        blobs
            .read_blob_bytes("00deadbeef", (INLINE_BLOB_THRESHOLD + 10) as u64)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    // Store version conflicts & StoreDelete NotFound
    let m = blobs
        .put_bytes(
            "ns".into(),
            "k".into(),
            b"v1".to_vec(),
            Some(0),
            None,
            None,
            now,
        )
        .await
        .unwrap();
    assert_eq!(m.version, 1);
    let conf = blobs
        .put_bytes(
            "ns".into(),
            "k".into(),
            b"v2".to_vec(),
            Some(0),
            None,
            None,
            now,
        )
        .await
        .unwrap_err();
    assert_eq!(conf.kind(), ErrorKind::Conflict);
    let del_missing = storage
        .execute(StorageCommand::StoreDelete {
            namespace: "ns".into(),
            key: "nope".into(),
            expected_version: None,
            tombstone_ttl_ms: 1000,
            now_ms: now,
        })
        .await
        .unwrap_err();
    assert_eq!(del_missing.kind(), ErrorKind::NotFound);
    let del_conf = storage
        .execute(StorageCommand::StoreDelete {
            namespace: "ns".into(),
            key: "k".into(),
            expected_version: Some(99),
            tombstone_ttl_ms: 1000,
            now_ms: now,
        })
        .await
        .unwrap_err();
    assert_eq!(del_conf.kind(), ErrorKind::Conflict);

    // Disk blob GC Phase 1 + Phase 2 end-to-end delete when unreferenced
    let big = vec![0x99u8; INLINE_BLOB_THRESHOLD + 2048];
    let bmeta = blobs
        .put_bytes("ns".into(), "bigdel".into(), big, None, None, None, now)
        .await
        .unwrap();
    storage
        .execute(StorageCommand::StoreDelete {
            namespace: "ns".into(),
            key: "bigdel".into(),
            expected_version: None,
            tombstone_ttl_ms: 10,
            now_ms: now + 100,
        })
        .await
        .unwrap();
    let _ = storage
        .sweep_periodic_maintenance(now + 200, 100)
        .await
        .unwrap();
    assert_eq!(blobs.gc_scan_disk_blobs(now + 300).await.unwrap(), 1);
    assert_eq!(blobs.gc_reclaim_expired(now + 5000, 1000).await.unwrap(), 1);
    assert!(!blobs.blob_path(&bmeta.sha256).exists());

    // PinUploadBlob missing session
    assert_eq!(
        storage
            .execute(StorageCommand::PinUploadBlob {
                upload_id: "missing-up".into(),
                sha256: "abc".into(),
            })
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    // Agent & Inbox edge cases: attachment NotFound / Forbidden, Hold exceeded, Release >= max -> Failed, Reply, Force DeleteAgent
    storage
        .execute(StorageCommand::UpsertAgent {
            record: StoredAgentRecord {
                agent_id: "a1".into(),
                owner_principal_id: "alice".into(),
                machine_id: None,
                labels: BTreeMap::new(),
                allowed_pollers: vec![],
                allow_from: vec!["*".into()],
            },
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
        })
        .await
        .unwrap();

    let att_ok = StoreRef {
        namespace: "ns".into(),
        key: "k".into(),
        version: m.version,
        size_bytes: m.size_bytes,
        sha256: m.sha256.clone(),
    };
    let mk = |id: &str| InboxMessage {
        msg_id: id.into(),
        thread_id: "t1".into(),
        parent_msg_id: None,
        from_principal_id: "alice".into(),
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
        payload: json!({}),
        attachments: vec![],
        reply_payload: None,
        reply_attachments: None,
        reason: None,
        trace_id: None,
        created_at_ms: now,
        updated_at_ms: now,
    };

    // Unreadable attachment -> Forbidden; missing attachment -> NotFound
    let bad_perm = storage
        .execute(StorageCommand::InboxSend {
            messages: vec![mk("m_att_f")],
            attachments_to_verify: vec![(att_ok.clone(), false)],
            now_ms: now,
        })
        .await
        .unwrap_err();
    assert_eq!(bad_perm.kind(), ErrorKind::Forbidden);
    let mut bad_ref = att_ok.clone();
    bad_ref.key = "missing".into();
    let bad_miss = storage
        .execute(StorageCommand::InboxSend {
            messages: vec![mk("m_att_m")],
            attachments_to_verify: vec![(bad_ref, true)],
            now_ms: now,
        })
        .await
        .unwrap_err();
    assert_eq!(bad_miss.kind(), ErrorKind::NotFound);

    // Send m_r (reply with attachment) and m_maxrel (release exceeds max_releases=0 -> immediate Failed)
    storage
        .execute(StorageCommand::InboxSend {
            messages: vec![mk("m_a_rep"), mk("m_b_rel")],
            attachments_to_verify: vec![],
            now_ms: now,
        })
        .await
        .unwrap();
    let CommandResult::OptionalInboxMessage(Some(_)) = storage
        .execute(StorageCommand::InboxPollClaim {
            agent_id: "a1".into(),
            now_ms: now + 1,
            lease_duration_ms: 1000,
            lease_id: "lr1".into(),
        })
        .await
        .unwrap()
    else {
        panic!("poll");
    };
    // Hold before Ack fails with Conflict
    let hold_err = storage
        .execute(StorageCommand::InboxHold {
            msg_id: "m_a_rep".into(),
            lease_id: "lr1".into(),
            extend_ms: 10_000,
            max_extend_ms: 5_000,
            max_total_ms: 60_000,
            now_ms: now + 2,
        })
        .await
        .unwrap_err();
    assert_eq!(hold_err.kind(), ErrorKind::Conflict);
    storage
        .execute(StorageCommand::InboxAck {
            msg_id: "m_a_rep".into(),
            lease_id: "lr1".into(),
            now_ms: now + 2,
            ack_lease_ms: 1000,
        })
        .await
        .unwrap();
    // Hold exceeding max_total_ms fails with QuotaExceeded
    let hold_quota = storage
        .execute(StorageCommand::InboxHold {
            msg_id: "m_a_rep".into(),
            lease_id: "lr1".into(),
            extend_ms: 5_000,
            max_extend_ms: 5_000,
            max_total_ms: 1,
            now_ms: now + 2,
        })
        .await
        .unwrap_err();
    assert_eq!(hold_quota.kind(), ErrorKind::QuotaExceeded);
    storage
        .execute(StorageCommand::InboxReply {
            msg_id: "m_a_rep".into(),
            lease_id: "lr1".into(),
            payload: json!({"ans": 42}),
            attachments: vec![att_ok],
            attachments_readable: vec![true],
            now_ms: now + 3,
        })
        .await
        .unwrap();

    // Poll m_b_rel and release with max_releases=0 -> auto Failed
    storage
        .execute(StorageCommand::InboxPollClaim {
            agent_id: "a1".into(),
            now_ms: now + 4,
            lease_duration_ms: 1000,
            lease_id: "lr2".into(),
        })
        .await
        .unwrap();
    let CommandResult::InboxMessage(failed_rel) = storage
        .execute(StorageCommand::InboxRelease {
            msg_id: "m_b_rel".into(),
            lease_id: "lr2".into(),
            reason: None,
            now_ms: now + 5,
            max_releases: 0,
            base_backoff_ms: 0,
            max_backoff_ms: 0,
        })
        .await
        .unwrap()
    else {
        panic!("expected InboxMessage");
    };
    assert_eq!(failed_rel.state, InboxState::Failed);

    // Send m_force & test DeleteAgent(force=true) moves queued message to Failed archive
    storage
        .execute(StorageCommand::InboxSend {
            messages: vec![mk("m_force")],
            attachments_to_verify: vec![],
            now_ms: now + 6,
        })
        .await
        .unwrap();
    let _ = storage
        .execute(StorageCommand::DeleteAgent {
            agent_id: "a1".into(),
            caller_principal_id: "alice".into(),
            caller_is_admin: false,
            force: true,
            now_ms: now + 7,
        })
        .await
        .unwrap();
    assert_eq!(
        storage.get_inbox_message("m_force").unwrap().unwrap().state,
        InboxState::Failed
    );
}
