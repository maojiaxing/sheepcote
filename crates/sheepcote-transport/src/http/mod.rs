//! Cloud `axum` 0.8 HTTPS/WSS/SSE server, outbound HTTPS/WSS/SSE client, and WebSocket adapter.

#[cfg(feature = "websocket-client")]
pub mod client;
#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "server")]
pub mod sse;
#[cfg(any(feature = "websocket-client", feature = "server"))]
pub mod websocket_adapter;

use sha2::{Digest, Sha256};

/// Computes the lowercase hex SHA-256 digest of a DER-encoded X.509 certificate.
pub fn cert_der_sha256_hex(der: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(der);
    hex::encode(h.finalize())
}
