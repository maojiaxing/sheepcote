//! Hot-reload subsystems (OQ-4, ID-7):
//! - `config`: cross-platform SHA-256 content-polling `ConfigReloader<T>` with two-phase
//!   Validate -> Apply, atomic rejection of immutable field changes, failed-digest suppression,
//!   and reverse-order hook rollback.
//! - `bundle`: immutable Ed25519-signed `.tar.gz` resource/WASM-plugin `BundleManager` with
//!   `std::sync::RwLock<Arc<ActiveBundle>>` atomic swap, activation hooks + rollback, and
//!   reference-counted safe GC (`VersionPin`).

pub mod bundle;
pub mod config;

pub use bundle::{ActiveBundle, BundleActivationHook, BundleManager, NoopBundleHook};
pub use config::{
    ConfigReloadHook, ConfigReloader, ConfigReloaderOptions, ConfigValidation, ConfigValidator,
    ReloadOutcome,
};
