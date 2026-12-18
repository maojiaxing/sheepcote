//! Phase 4 integration tests:
//! - `ConfigReloader` background SHA-256 polling with atomic file rename, immutable field batch
//!   rejection, failed-digest suppression, and valid hot-reload convergence
//! - `BundleManager` concurrent multi-reader stress test across rapid version hot-swaps + GC
//!   verifying ZERO `ENOENT` errors + activation hook rollback

use ed25519_dalek::{Signer, SigningKey};
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::Deserialize;
use sheepcote_supervisor::layout::{AppIdentity, AppLayout, InstallMode};
use sheepcote_supervisor::reload::{
    ActiveBundle, BundleActivationHook, BundleManager, ConfigReloader, ConfigReloaderOptions,
    ConfigValidation, ConfigValidator, ReloadOutcome,
};
use sheepcote_supervisor::update::{
    sha256_file_hex, ArtifactKind, ReleaseArtifact, ReleaseManifest, TrackId, TrustedReleaseKeys,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct DemoConfig {
    bind_addr: String,
    feature_flag: bool,
    rate_limit: u32,
}

struct DemoValidator;
impl ConfigValidator<DemoConfig> for DemoValidator {
    fn validate(&self, old: &DemoConfig, new: &DemoConfig) -> ConfigValidation {
        if old.bind_addr != new.bind_addr {
            return ConfigValidation::RestartRequired {
                immutable_fields: vec!["bind_addr".into()],
            };
        }
        if new.rate_limit == 0 {
            return ConfigValidation::Invalid {
                reason: "rate_limit must be > 0".into(),
            };
        }
        ConfigValidation::Valid
    }
}

#[tokio::test]
async fn config_reloader_poller_handles_atomic_rename_and_rejects_immutable_atomically() {
    let dir = TempDir::new().unwrap();
    let cfg_path = dir.path().join("demo.toml");
    std::fs::write(
        &cfg_path,
        "bind_addr = \"127.0.0.1:8080\"\nfeature_flag = false\nrate_limit = 100\n",
    )
    .unwrap();

    let reloader = ConfigReloader::load_initial(
        cfg_path.clone(),
        Arc::new(DemoValidator),
        ConfigReloaderOptions {
            poll_interval: Duration::from_millis(30),
            debounce: Duration::from_millis(20),
        },
    )
    .unwrap();

    let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let poller = reloader.spawn_poller(sd_rx);
    let mut sub = reloader.subscribe();

    // Atomic rename (like vim/sed -i) with valid hot-reloadable change
    let tmp = dir.path().join(".demo.toml.tmp");
    std::fs::write(
        &tmp,
        "bind_addr = \"127.0.0.1:8080\"\nfeature_flag = true\nrate_limit = 250\n",
    )
    .unwrap();
    std::fs::rename(&tmp, &cfg_path).unwrap();

    tokio::time::timeout(Duration::from_secs(2), sub.changed())
        .await
        .expect("poller must detect atomic rename")
        .unwrap();
    assert!(sub.borrow().feature_flag);
    assert_eq!(sub.borrow().rate_limit, 250);

    // Mixed immutable + mutable edit -> must NOT apply partial mutable change
    std::fs::write(
        &cfg_path,
        "bind_addr = \"127.0.0.1:9999\"\nfeature_flag = false\nrate_limit = 500\n",
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(reloader.current().rate_limit, 250);
    assert!(reloader.current().feature_flag);
    // Repeated trigger_reload is suppressed for the same failed digest
    assert!(matches!(
        reloader.trigger_reload().await,
        ReloadOutcome::SuppressedFailed { .. }
    ));

    let _ = sd_tx.send(true);
    let _ = poller.await;
}

fn build_signed_bundle(
    dir: &Path,
    signing: &SigningKey,
    track: &str,
    ver: &str,
    body: &str,
) -> (PathBuf, PathBuf, PathBuf) {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = tar::Builder::new(&mut gz);
        let data = body.as_bytes();
        let mut hdr = tar::Header::new_gnu();
        hdr.set_mode(0o644);
        hdr.set_entry_type(tar::EntryType::Regular);
        hdr.set_size(data.len() as u64);
        builder
            .append_data(&mut hdr, "assets/app.js", data)
            .unwrap();
        builder.finish().unwrap();
    }
    let archive = dir.join(format!("{track}-{ver}.tar.gz"));
    std::fs::write(&archive, gz.finish().unwrap()).unwrap();
    let sha = sha256_file_hex(&archive).unwrap();

    let manifest = ReleaseManifest {
        version: ver.into(),
        key_id: "bundle-k1".into(),
        track_id: Some(track.into()),
        kind: ArtifactKind::Bundle,
        artifacts: vec![ReleaseArtifact {
            target: "noarch".into(),
            file: format!("{track}-{ver}.tar.gz"),
            size: 0,
            sha256: sha,
            runtime_sha256: String::new(),
        }],
        extra: BTreeMap::new(),
    };
    let raw = serde_json::to_vec_pretty(&manifest).unwrap();
    let sig = signing.sign(&raw).to_bytes();
    let mp = dir.join(format!("{ver}.manifest.json"));
    let sp = dir.join(format!("{ver}.manifest.sig"));
    std::fs::write(&mp, &raw).unwrap();
    std::fs::write(&sp, sig).unwrap();
    (archive, mp, sp)
}

struct AssetVerifyHook;
impl BundleActivationHook for AssetVerifyHook {
    fn on_activated(
        &self,
        _old: Option<&Arc<ActiveBundle>>,
        new: &Arc<ActiveBundle>,
    ) -> anyhow::Result<()> {
        let p = new.resolve_asset("assets/app.js")?;
        let text = std::fs::read_to_string(&p)?;
        if text.contains("BROKEN") {
            anyhow::bail!("smoke verification rejected BROKEN bundle");
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_bundle_readers_experience_zero_enoent_during_rapid_swaps_and_gc() {
    let dir = TempDir::new().unwrap();
    let layout = AppLayout::for_custom_root(
        AppIdentity::new("ewe", "Ewe"),
        dir.path(),
        InstallMode::User,
    );
    let signing = SigningKey::from_bytes(&[33u8; 32]);
    let mut keys = TrustedReleaseKeys::empty();
    keys.insert_key("bundle-k1", signing.verifying_key().to_bytes());

    let mgr = Arc::new(
        BundleManager::new(layout, TrackId::new("ewe-ui").unwrap(), keys)
            .unwrap()
            .with_activation_hook(Arc::new(AssetVerifyHook))
            .with_gc_cooldown(Duration::from_millis(0)),
    );

    // Activate initial v1.0.0
    let (a0, m0, s0) = build_signed_bundle(
        dir.path(),
        &signing,
        "ewe-ui",
        "1.0.0",
        "console.log('1.0.0')",
    );
    mgr.activate_signed_archive(&a0, &m0, &s0).unwrap();

    // Spawn 8 concurrent reader tasks reading assets continuously with simulated in-flight latency
    let stop = Arc::new(AtomicBool::new(false));
    let reads_ok = Arc::new(AtomicUsize::new(0));
    let enoent_errors = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..8 {
        let m = Arc::clone(&mgr);
        let st = Arc::clone(&stop);
        let ok_cnt = Arc::clone(&reads_ok);
        let err_cnt = Arc::clone(&enoent_errors);
        readers.push(tokio::spawn(async move {
            while !st.load(Ordering::Acquire) {
                if let Some(bundle) = m.current() {
                    // Hold pin briefly across an await point while writer swaps + runs GC
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    let asset = bundle.resolve_asset("assets/app.js").unwrap();
                    match std::fs::read_to_string(&asset) {
                        Ok(txt) if txt.contains(&bundle.version) => {
                            ok_cnt.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {
                            err_cnt.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }));
    }

    // Rapidly swap through 12 versions while invoking collect_garbage() after every swap!
    let start = Instant::now();
    for i in 1..=12 {
        let ver = format!("1.0.{i}");
        let (a, m, s) = build_signed_bundle(
            dir.path(),
            &signing,
            "ewe-ui",
            &ver,
            &format!("console.log('{ver}')"),
        );
        mgr.activate_signed_archive(&a, &m, &s).unwrap();
        let _ = mgr.collect_garbage().unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Attempt activating a BROKEN bundle -> hook rejects and retains v1.0.12
    let (ab, mb, sb) = build_signed_bundle(dir.path(), &signing, "ewe-ui", "1.0.99", "BROKEN");
    assert!(mgr.activate_signed_archive(&ab, &mb, &sb).is_err());
    assert_eq!(mgr.current().unwrap().version, "1.0.12");

    stop.store(true, Ordering::Release);
    for r in readers {
        r.await.unwrap();
    }

    assert!(
        reads_ok.load(Ordering::Relaxed) > 0,
        "readers should complete reads within {:?}",
        start.elapsed()
    );
    assert_eq!(
        enoent_errors.load(Ordering::Relaxed),
        0,
        "concurrent readers MUST observe zero ENOENT errors during hot-swap + GC"
    );
}
