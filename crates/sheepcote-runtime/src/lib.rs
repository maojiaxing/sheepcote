//! Core `sheepcote-runtime` crate:
//! - `HubPolicyEngine`, `WorkerLocalSandbox`, async daily JSONL `AuditLogger`
//! - 2-tier inbound concurrency & 2-tier outbound priority scheduler
//! - Full-duplex framed `SessionHandle` & `HubRelay` multi-hop channel remapper
//! - `libghostty-vt` VT screen engine (Single VT Actor Thread + `OSC 7501`), `holder` IPC client
//! - All 8 kernel OpenRPC services (`HubRuntime` & `WorkerRuntime`)

pub mod audit;
pub mod foreground;
pub mod harness;
pub mod holder_client;
pub mod hub_relay;
pub mod scheduler;
pub mod security;
pub mod services;
pub mod session;
pub mod vt;

pub use audit::AuditLogger;
pub use harness::manager::HarnessManager;
pub use holder_client::{HolderClient, HolderClientEvent, HolderSpawner};
pub use hub_relay::{
    is_cross_machine_stream_method, is_hub_local_stream_method, ConnectedMachine, HubRelay,
    RELAY_RESERVATION_PER_CHANNEL,
};
pub use scheduler::{classify_method, ConcurrencyTier, InboundConcurrency, OutboundScheduler};
pub use security::{HubPolicyEngine, WorkerLocalSandbox};
pub use services::events::EventBus;
pub use services::router::{HubRuntime, WorkerRuntime};
pub use session::{
    await_stream_barrier, next_conn_id, spawn_framed_session, ChannelAllocator, SessionConfig,
    SessionHandle, SessionHandler, SessionRegistry, KEEPALIVE_DEAD_TIMEOUT, KEEPALIVE_INTERVAL,
    STREAM_BARRIER_TIMEOUT,
};
pub use vt::{AdvanceOutcome, PtyWriteEvent, SnapshotMode, SnapshotOutput, VtActorHandle, VtError};
