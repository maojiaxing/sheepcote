//! Core `sheepcote-runtime` crate:
//! - `HubPolicyEngine`, `WorkerLocalSandbox`, async daily JSONL `AuditLogger`
//! - 2-tier inbound concurrency & 2-tier outbound priority scheduler
//! - Full-duplex framed `SessionHandle` & `HubRelay` multi-hop channel remapper
//! - `libghostty-vt` VT screen engine (Single VT Actor Thread + `OSC 7501`), `holder` IPC client
//! - All 8 kernel OpenRPC services (`HubRuntime` & `WorkerRuntime`)

pub mod audit;
#[cfg(feature = "worker")]
pub mod foreground;
pub mod harness;
#[cfg(feature = "worker")]
pub mod holder_client;
#[cfg(feature = "cloud")]
pub mod hub_relay;
pub mod scheduler;
pub mod security;
pub mod services;
pub mod session;
#[cfg(feature = "worker")]
pub mod vt;

pub use audit::AuditLogger;
#[cfg(feature = "worker")]
pub use harness::manager::HarnessManager;
#[cfg(feature = "worker")]
pub use holder_client::{HolderClient, HolderClientEvent, HolderSpawner};
#[cfg(feature = "cloud")]
pub use hub_relay::{
    is_cross_machine_stream_method, is_hub_local_stream_method, ConnectedMachine,
    HubRelay as CloudRelay, HubRelay, RELAY_RESERVATION_PER_CHANNEL,
};
pub use scheduler::{classify_method, ConcurrencyTier, InboundConcurrency, OutboundScheduler};
#[cfg(feature = "cloud")]
pub use security::{HubPolicyEngine as CloudPolicyEngine, HubPolicyEngine};
#[cfg(feature = "worker")]
pub use security::WorkerLocalSandbox;
#[cfg(feature = "cloud")]
pub use services::events::EventBus;
#[cfg(feature = "cloud")]
pub use services::router::{HubRuntime as CloudRuntime, HubRuntime};
#[cfg(feature = "worker")]
pub use services::router::WorkerRuntime;
pub use session::{
    await_stream_barrier, next_conn_id, spawn_framed_session, ChannelAllocator, SessionConfig,
    SessionHandle, SessionHandler, SessionRegistry, KEEPALIVE_DEAD_TIMEOUT, KEEPALIVE_INTERVAL,
    STREAM_BARRIER_TIMEOUT,
};
#[cfg(feature = "worker")]
pub use vt::{AdvanceOutcome, PtyWriteEvent, SnapshotMode, SnapshotOutput, VtActorHandle, VtError};
