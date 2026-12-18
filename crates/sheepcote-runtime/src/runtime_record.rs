//! Re-exports generic cross-role exclusive service locks, atomic runtime records,
//! atomic durable file replacement, and OS process identity inspection from `sheepcote-supervisor`.

pub use sheepcote_supervisor::process::runtime_record::{
    atomic_write_bytes, current_process_start_ticks, current_process_uid, ensure_private_dir,
    inspect_os_process, is_lock_path_held, is_service_lock_held, now_unix_ms, process_is_alive,
    sync_dir, verify_record_matches_os, OsProcessInfo, RuntimeRecordGuard, ServiceLockGuard,
    ServiceRuntimeRecord,
};
