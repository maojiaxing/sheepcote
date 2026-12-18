//! Core `sheepcote-runtime` crate:
//! - Single-machine Supervisor (`supervisor` feature) and local `SupervisorClient` (`worker` / `supervisor`)
//! - Reconnectable PTY Holder (`holder` feature) and `HolderClient` (`worker`)
//! - `CloudPolicyEngine`, `WorkerLocalSandbox`, async daily JSONL `AuditLogger`
//! - 2-tier inbound concurrency & 2-tier outbound priority scheduler
//! - Full-duplex framed `SessionHandle` & `CloudRelay` multi-hop channel remapper
//! - `libghostty-vt` VT screen engine (Single VT Actor Thread + `OSC 7501`)
//! - All 8 kernel OpenRPC services (`CloudRuntime` & `WorkerRuntime`)

#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod audit;
#[cfg(feature = "cloud")]
pub mod cloud_relay;
#[cfg(feature = "worker")]
pub mod foreground;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod harness;
#[cfg(any(feature = "worker", feature = "holder"))]
pub mod holder;
#[cfg(feature = "worker")]
mod local_sessions;
pub mod runtime_record;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod scheduler;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod security;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod services;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub mod session;
#[cfg(any(feature = "worker", feature = "supervisor"))]
pub mod supervisor;
#[cfg(feature = "worker")]
pub mod vt;
#[cfg(feature = "worker")]
pub mod worker_daemon;

#[cfg(any(feature = "cloud", feature = "worker"))]
pub use audit::AuditLogger;
#[cfg(feature = "cloud")]
pub use cloud_relay::{
    is_cloud_local_stream_method, is_cross_machine_stream_method, CloudRelay, ConnectedMachine,
    RELAY_RESERVATION_PER_CHANNEL,
};
#[cfg(feature = "worker")]
pub use harness::manager::HarnessManager;
#[cfg(feature = "worker")]
pub use holder::{
    register_sheepcote_holder_on_embedded, EmbeddedHolderEnsurer, HolderClient, HolderClientEvent,
    HolderEnsurer,
};
#[cfg(feature = "holder")]
pub use holder::{
    run_holder_daemon, run_holder_daemon_with_options, HolderDaemonOptions,
    DEFAULT_HOLDER_IDLE_TIMEOUT,
};
pub use runtime_record::{
    atomic_write_bytes, is_service_lock_held, verify_record_matches_os, RuntimeRecordGuard,
    ServiceLockGuard, ServiceRuntimeRecord,
};
#[cfg(any(feature = "cloud", feature = "worker"))]
pub use scheduler::{classify_method, ConcurrencyTier, InboundConcurrency, OutboundScheduler};
#[cfg(feature = "cloud")]
pub use security::CloudPolicyEngine;
#[cfg(feature = "worker")]
pub use security::WorkerLocalSandbox;
#[cfg(feature = "cloud")]
pub use services::events::EventBus;
#[cfg(feature = "cloud")]
pub use services::router::CloudRuntime;
#[cfg(feature = "worker")]
pub use services::router::WorkerRuntime;
#[cfg(any(feature = "cloud", feature = "worker"))]
pub use session::{
    await_stream_barrier, next_conn_id, spawn_framed_session, ChannelAllocator, SessionConfig,
    SessionHandle, SessionHandler, SessionRegistry, KEEPALIVE_DEAD_TIMEOUT, KEEPALIVE_INTERVAL,
    STREAM_BARRIER_TIMEOUT,
};
#[cfg(any(feature = "worker", feature = "supervisor"))]
pub use supervisor::{
    InstallMode, ManagedService, ServiceState, ShutdownIntent, StandardPaths, SupervisorClient,
    UpdatePhase, VersionState,
};
#[cfg(feature = "worker")]
pub use vt::{AdvanceOutcome, PtyWriteEvent, SnapshotMode, SnapshotOutput, VtActorHandle, VtError};
#[cfg(feature = "worker")]
pub use worker_daemon::{
    run_worker_daemon, run_worker_daemon_with_options, OnWorkerReadyHook, WorkerDaemonOptions,
};
