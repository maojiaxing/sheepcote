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

/// Resolves or builds the `sheepcote-runtime` binary for integration tests (§8.1).
pub fn runtime_bin() -> std::path::PathBuf {
    let exe_suffix = std::env::consts::EXE_SUFFIX;
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("target"));
    let candidate = target_dir
        .join("debug")
        .join(format!("sheepcote-runtime{exe_suffix}"));
    if candidate.exists() {
        return candidate;
    }
    let status = std::process::Command::new(env!("CARGO"))
        .args(["build", "--offline", "--bin", "sheepcote-runtime"])
        .status()
        .expect("build sheepcote-runtime binary");
    assert!(status.success(), "failed building sheepcote-runtime binary");
    candidate
}

/// Resolves or builds the `sheepcote` Launcher binary for installation/launcher tests (§8.1).
pub fn launcher_bin() -> std::path::PathBuf {
    let exe_suffix = std::env::consts::EXE_SUFFIX;
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("target"));
    let candidate = target_dir
        .join("debug")
        .join(format!("sheepcote{exe_suffix}"));
    if candidate.exists() {
        return candidate;
    }
    let status = std::process::Command::new(env!("CARGO"))
        .args(["build", "--offline", "--bin", "sheepcote"])
        .status()
        .expect("build sheepcote launcher binary");
    assert!(
        status.success(),
        "failed building sheepcote launcher binary"
    );
    candidate
}

/// Resolves the platform-standard User-mode `runtime_root` that the real `sheepcote`
/// Launcher expects for a given fake `HOME` and `XDG_DATA_HOME` (Linux uses
/// `$XDG_DATA_HOME/sheepcote`, macOS uses `$HOME/Library/Application Support/Sheepcote`).
#[cfg(unix)]
pub fn user_launcher_runtime_root(
    home: &std::path::Path,
    xdg_data_home: &std::path::Path,
) -> std::path::PathBuf {
    #[cfg(target_os = "macos")]
    {
        let _ = xdg_data_home;
        home.join("Library/Application Support/Sheepcote")
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = home;
        xdg_data_home.join("sheepcote")
    }
}

/// Connects a `WorkerRuntime` to a `CloudRuntime` as `machine_id = "local"` over a local
/// framed `InMemoryTransport` using the §4.2 `machine.register_tunnel` handshake (replacing
/// the removed `CloudRuntime::attach_local_worker`).
pub async fn connect_standalone_worker(
    cloud: &std::sync::Arc<sheepcote_runtime::CloudRuntime>,
    worker: &std::sync::Arc<sheepcote_runtime::WorkerRuntime>,
) -> sheepcote_runtime::SessionHandle {
    use sheepcote_core::ports::{
        InMemoryTransport, PrincipalRecord, SessionAcceptor, TransportKind,
    };
    let (cloud_side, worker_side) =
        InMemoryTransport::pair(TransportKind::Local, TransportKind::Local, 256);
    cloud
        .accept_session(PrincipalRecord::local_admin(), cloud_side)
        .await;
    worker
        .register_over_framed_transport(worker_side, Some("local"))
        .await
        .expect("standalone local worker register_tunnel failed")
}

/// Spawns a real detached `sheepcote-runtime _run-holder` process for `state_dir`'s runtime dir
/// and waits until its `holder.sock` / Named Pipe endpoint is ready.
pub async fn spawn_test_holder_for_state_dir(state_dir: &std::path::Path) -> std::process::Child {
    let rdir = sheepcote_core::local_transport::resolve_runtime_dir(state_dir);
    std::fs::create_dir_all(&rdir).unwrap();
    let bin = runtime_bin();
    let mut cmd = std::process::Command::new(&bin);
    cmd.arg("_run-holder")
        .arg("--runtime-dir")
        .arg(&rdir)
        .arg("--generation")
        .arg(format!("test-h-{}", ulid::Ulid::new()))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                let _ = nix::libc::setsid();
                Ok(())
            });
        }
    }
    let mut child = cmd.spawn().expect("spawn test holder");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if sheepcote_runtime::is_service_lock_held(&rdir, "holder") {
            #[cfg(unix)]
            let ready = rdir
                .join(sheepcote_core::local_transport::LocalEndpointKind::Holder.unix_filename())
                .exists();
            #[cfg(not(unix))]
            let ready = true;
            if ready {
                return child;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!(
        "timed out waiting for test holder readiness in {}",
        rdir.display()
    );
}
