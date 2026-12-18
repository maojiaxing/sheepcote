//! Reconnectable PTY holder protocol, Worker client, and standalone PTY daemon.

#[cfg(feature = "worker")]
pub mod client;
#[cfg(feature = "holder")]
pub mod daemon;
#[cfg(any(feature = "worker", feature = "holder"))]
pub mod protocol;
#[cfg(feature = "holder")]
pub mod pty;
#[cfg(feature = "holder")]
pub mod ring;

#[cfg(feature = "worker")]
pub use client::{
    register_sheepcote_holder_on_embedded, EmbeddedHolderEnsurer, HolderClient, HolderClientEvent,
    HolderEnsurer,
};
#[cfg(feature = "holder")]
pub use daemon::{
    run_holder_daemon, run_holder_daemon_with_options, HolderDaemonOptions,
    DEFAULT_HOLDER_IDLE_TIMEOUT,
};
