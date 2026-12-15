//! Embedded `russh` server (Cloud), outbound `russh` client, and `--via` external pipe transport.

#[cfg(feature = "ssh-client")]
pub mod client;
#[cfg(feature = "server")]
pub mod server;
pub mod via;

pub const SUBSYSTEM_CONNECT: &str = "sheepcote-connect";
pub const SUBSYSTEM_TUNNEL: &str = "sheepcote-tunnel";
pub const SUBSYSTEM_ENROLL: &str = "sheepcote-enroll";

/// Formats an `ssh_key::PublicKey` fingerprint as `SHA256:<base64-no-pad>`.
pub fn openssh_sha256_fingerprint(key: &ssh_key::PublicKey) -> String {
    key.fingerprint(ssh_key::HashAlg::Sha256).to_string()
}
