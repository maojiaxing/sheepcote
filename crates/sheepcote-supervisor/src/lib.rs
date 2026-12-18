//! `sheepcote-supervisor`: generic embeddable single-machine process supervisor,
//! signed multi-track updater, hot-reloader, and blue-green handover library.
//!
//! Strictly zero business dependencies and zero third-party crates outside workspace `Cargo.lock`.

pub mod layout;

#[cfg(feature = "launcher")]
pub mod launcher;

#[cfg(feature = "ipc")]
pub mod ipc;

#[cfg(feature = "process")]
pub mod process;

#[cfg(feature = "update")]
pub mod update;

#[cfg(feature = "reload")]
pub mod reload;

#[cfg(feature = "blue-green")]
pub mod blue_green;

#[cfg(feature = "process")]
pub mod service;

#[cfg(any(feature = "daemon", feature = "embedded", feature = "blue-green"))]
pub mod driver;

#[cfg(all(feature = "ipc", feature = "process", feature = "update"))]
pub mod client;

#[cfg(feature = "daemon")]
pub mod daemon;

#[cfg(feature = "embedded")]
pub mod embedded;

pub use layout::{
    atomic_write_bytes_io, sync_dir_io, validate_id_segment, validate_version_segment, AppIdentity,
    AppLayout, InstallMode, LayoutMode, VersionState,
};
