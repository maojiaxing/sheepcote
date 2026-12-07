//! Hub `axum` 0.8 HTTPS/WSS/SSE server, outbound HTTPS/WSS/SSE client, and WebSocket adapter.

pub mod client;
pub mod server;
pub mod sse;
pub mod ws_adapter;

use sha2::{Digest, Sha256};

/// Computes the lowercase hex SHA-256 digest of a DER-encoded X.509 certificate.
pub fn cert_der_sha256_hex(der: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(der);
    hex::encode(h.finalize())
}
