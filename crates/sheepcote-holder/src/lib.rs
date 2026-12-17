//! Reconnectable PTY holder protocol, Worker client and standalone supervisor.

#[cfg(feature = "client")]
pub mod client;
pub mod protocol;
#[cfg(feature = "server")]
pub mod pty;
#[cfg(feature = "server")]
pub mod ring;
#[cfg(feature = "server")]
pub mod supervisor;

#[cfg(feature = "client")]
pub use client::{HolderClient, HolderClientEvent, HolderSpawner};
#[cfg(feature = "server")]
pub use supervisor::{run_holder_daemon, HolderLockGuard};
