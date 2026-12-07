#![allow(dead_code)]

pub mod shaper;
pub mod stub_services;

use rcgen::generate_simple_self_signed;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use sheepcote_transport::http::cert_der_sha256_hex;
use ssh_key::{Algorithm, PrivateKey};

pub struct TestTlsBundle {
    pub cert_der: CertificateDer<'static>,
    pub key_der: PrivateKeyDer<'static>,
    pub cert_pem: String,
    pub key_pem: String,
    pub fingerprint_sha256: String,
}

/// Generates an ephemeral self-signed TLS certificate for `localhost` / `127.0.0.1`.
pub fn generate_test_tls() -> TestTlsBundle {
    let ck = generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string()])
        .expect("rcgen self-signed cert");
    let cert_der = CertificateDer::from(ck.cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(ck.key_pair.serialize_der()));
    let fp = cert_der_sha256_hex(cert_der.as_ref());
    TestTlsBundle {
        cert_der,
        key_der,
        cert_pem: ck.cert.pem(),
        key_pem: ck.key_pair.serialize_pem(),
        fingerprint_sha256: fp,
    }
}

/// Generates an ephemeral Ed25519 SSH keypair and returns `(PrivateKey, "SHA256:...")`.
pub fn generate_test_ssh_key() -> (PrivateKey, String) {
    let key =
        PrivateKey::random(&mut rand::rngs::OsRng, Algorithm::Ed25519).expect("generate ed25519");
    let fp = sheepcote_transport::ssh::openssh_sha256_fingerprint(key.public_key());
    (key, fp)
}

/// Computes SHA-256 lowercase hex of a byte slice.
pub fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}
