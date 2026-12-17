//! Cross-layer port traits, shared config, and local transport.
//!
//! Deliberately avoids HTTP, SSH, TLS, or heavy path crates so `sheepcote-holder`
//! stays minimal and network-free.

pub mod config;
pub mod local_transport;
pub mod ports;

// Compatibility for Ewe versions that import the original local transport API.
#[doc(hidden)]
pub mod local_ipc {
    pub use crate::local_transport::{
        LocalListener as LocalIpcListener, LocalStream as LocalIpcStream, *,
    };
}

pub use config::{parse_byte_size, CloudConfig, CloudRole, SheepcoteConfig, WorkerConfig};
pub use local_transport::{
    resolve_runtime_dir, session_id_for_state_dir, LocalEndpointKind, LocalListener, LocalStream,
};
pub use ports::{
    Authenticator, CallContext, ConfigReloader, EnrollmentResult, EventReceiver, EventStreamSource,
    FrameReader, FrameWriter, HealthMetricsSource, HealthSnapshot, InMemoryTransport,
    NamespaceAccess, PrincipalRecord, RpcDispatcher, SessionAcceptor, SessionTransport,
    TransportDialer, TransportKind,
};
