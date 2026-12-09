//! Independent `herdr-core` Generation 1 compatibility protocol contract.
//!
//! Gated behind the default-enabled `herdr` Cargo feature so pure native consumers
//! of `sheepcote-proto` can opt out via `default-features = false`.
//! Evolves independently from `schema/current.openrpc.json` via `schema/herdr.openrpc.json`
//! and `schema/herdr.released.openrpc.json`.

pub mod methods;
pub mod openrpc;
pub mod types;

/// `herdr-core` wire protocol generation advertised in `hello`.
pub const HERDR_PROTOCOL_GENERATION: u32 = 1;

/// Independent semantic version of the `herdr-core` OpenRPC contract (`schema/herdr.openrpc.json`).
pub const HERDR_SCHEMA_VERSION: &str = "1.0.0";

/// Feature flags advertised in `herdr-core` Generation 1 `hello` responses.
pub const HERDR_FEATURES: &[&str] = &[
    "framed",
    "attach",
    "events",
    "status",
    "shell",
    "resize_notifications",
    "automatic_input",
    "put_chunks",
];

pub use methods::*;
pub use openrpc::{
    generate_herdr_openrpc_document, herdr_method_descriptors, herdr_public_method_names,
    HerdrMethodDescriptor,
};
pub use types::{
    HerdrCoreInfo, HerdrDocEventData, HerdrEmptyObject, HerdrErrorData, HerdrErrorKind,
    HerdrErrorObject, HerdrEvent, HerdrEventNotification, HerdrFinishedEventData,
    HerdrLabelsEventData, HerdrMissedEventData, HerdrStatusEventData, HerdrTerminal,
    HerdrTerminalForeground, HerdrTerminalStatus,
};
