//! Cross-layer port traits, shared config, `HolderIpcProto`, and zero-network `local_ipc`.
//!
//! Deliberately avoids HTTP, SSH, TLS, or heavy path crates so `sheepcote-holder`
//! stays minimal and network-free.

pub mod config;
pub mod holder_ipc;
pub mod local_ipc;
pub mod ports;

pub use config::{parse_byte_size, CloudConfig, HubConfig, HubRole, SheepcoteConfig, WorkerConfig};
pub use holder_ipc::{
    HolderActiveTerminal, HolderErrorPayload, HolderFrame, HolderIpcCodec, HolderIpcError,
    HOLDER_MAX_FRAME_LEN, HOLDER_PROTOCOL_VERSION,
};
pub use local_ipc::{
    resolve_runtime_dir, session_id_for_state_dir, LocalEndpointKind, LocalIpcListener,
    LocalIpcStream,
};
pub use ports::{
    Authenticator, CallContext, ConfigReloader, EnrollmentResult, EventReceiver, EventStreamSource,
    FrameReader, FrameWriter, HealthMetricsSource, HealthSnapshot, InMemoryTransport,
    NamespaceAccess, PrincipalRecord, RpcDispatcher, SessionAcceptor, SessionTransport,
    TransportDialer, TransportKind,
};
