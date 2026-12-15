//! Core `sheepcote-runtime` crate:
//! - `CloudPolicyEngine`, `WorkerLocalSandbox`, async daily JSONL `AuditLogger`
//! - 2-tier inbound concurrency & 2-tier outbound priority scheduler
//! - Full-duplex framed `SessionHandle` & `CloudRelay` multi-hop channel remapper
//! - `libghostty-vt` VT screen engine (Single VT Actor Thread + `OSC 7501`), `holder` IPC client
//! - All 8 kernel OpenRPC services (`CloudRuntime` & `WorkerRuntime`)

pub mod audit;
#[cfg(feature = "cloud")]
pub mod cloud_relay;
#[cfg(feature = "worker")]
pub mod foreground;
pub mod harness;
#[cfg(feature = "worker")]
pub mod holder_client;
#[cfg(feature = "worker")]
mod local_sessions;
pub mod scheduler;
pub mod security;
pub mod services;
pub mod session;
#[cfg(feature = "worker")]
pub mod vt;

pub use audit::AuditLogger;
#[cfg(feature = "cloud")]
pub use cloud_relay::{
    is_cloud_local_stream_method, is_cross_machine_stream_method, CloudRelay, ConnectedMachine,
    RELAY_RESERVATION_PER_CHANNEL,
};
#[cfg(feature = "worker")]
pub use harness::manager::HarnessManager;
#[cfg(feature = "worker")]
pub use holder_client::{HolderClient, HolderClientEvent, HolderSpawner};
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
pub use session::{
    await_stream_barrier, next_conn_id, spawn_framed_session, ChannelAllocator, SessionConfig,
    SessionHandle, SessionHandler, SessionRegistry, KEEPALIVE_DEAD_TIMEOUT, KEEPALIVE_INTERVAL,
    STREAM_BARRIER_TIMEOUT,
};
#[cfg(feature = "worker")]
pub use vt::{AdvanceOutcome, PtyWriteEvent, SnapshotMode, SnapshotOutput, VtActorHandle, VtError};
