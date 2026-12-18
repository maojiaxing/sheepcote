//! Signed immutable resource/WASM-plugin bundle hot-swap (`BundleManager`, §5.2, OQ-4):
//! - Ed25519 raw-byte manifest verification + safe `.tar.gz` extraction (`0500` read-only dirs on Unix)
//! - Zero-restart atomic swap via `std::sync::RwLock<Option<Arc<ActiveBundle>>>` (no `arc-swap` dep)
//! - Reference-counted `VersionPin` + cooldown GC guaranteeing zero `ENOENT` for in-flight readers
//! - `BundleActivationHook::on_activated` with automatic atomic rollback on hook failure

use crate::layout::{AppLayout, VersionState};
use crate::update::{
    remove_dir_all_force, sha256_file_hex, ArtifactKind, NoopUpdateHook, PreflightDecision,
    PreflightInput, TrackId, TrustedReleaseKeys, UpdateHook, VersionStore,
};
use anyhow::{anyhow, Context, Result};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

/// Internal GC pin held by every cloned `Arc<ActiveBundle>`.
/// As long as any reader holds an `Arc<ActiveBundle>`, its `Weak<VersionPin>` remains alive
/// and GC refuses to delete that version directory.
#[derive(Debug)]
struct VersionPin {
    #[allow(dead_code)]
    version: String,
}

/// Immutable handle to an active signed bundle version on disk.
#[derive(Debug)]
pub struct ActiveBundle {
    pub track_id: TrackId,
    pub version: String,
    pub root_dir: PathBuf,
    pub digest: String,
    _pin: Arc<VersionPin>,
}

impl ActiveBundle {
    /// Safely resolves a relative path inside `root_dir`, rejecting traversal outside the bundle.
    pub fn resolve_asset(&self, rel: &str) -> Result<PathBuf> {
        let trimmed = rel.trim_start_matches('/');
        let p = Path::new(trimmed);
        for c in p.components() {
            if matches!(
                c,
                std::path::Component::ParentDir
                    | std::path::Component::RootDir
                    | std::path::Component::Prefix(_)
            ) {
                return Err(anyhow!("asset path `{rel}` escapes bundle root"));
            }
        }
        Ok(self.root_dir.join(p))
    }
}

/// Host hook invoked whenever a bundle track switches versions (e.g. verify `index.html`,
/// precompile host WASM plugin module, broadcast UI reload event).
///
/// Returning `Err(_)` causes `BundleManager` to immediately roll back to `old` and restore `state.json`.
pub trait BundleActivationHook: Send + Sync {
    fn on_activated(&self, old: Option<&Arc<ActiveBundle>>, new: &Arc<ActiveBundle>) -> Result<()>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NoopBundleHook;

impl BundleActivationHook for NoopBundleHook {
    fn on_activated(
        &self,
        _old: Option<&Arc<ActiveBundle>>,
        _new: &Arc<ActiveBundle>,
    ) -> Result<()> {
        Ok(())
    }
}

struct RetiredVersion {
    version: String,
    root_dir: PathBuf,
    pin: Weak<VersionPin>,
    retired_at: Instant,
}

/// Zero-restart atomic manager for a single signed bundle/plugin track (`tracks/<track_id>/`).
pub struct BundleManager {
    track_id: TrackId,
    store: VersionStore,
    keys: TrustedReleaseKeys,
    update_hook: Arc<dyn UpdateHook>,
    activation_hook: Arc<dyn BundleActivationHook>,
    active: RwLock<Option<Arc<ActiveBundle>>>,
    retired: Mutex<Vec<RetiredVersion>>,
    gc_cooldown: Duration,
    activate_lock: Mutex<()>,
}

impl BundleManager {
    pub fn new(layout: AppLayout, track_id: TrackId, keys: TrustedReleaseKeys) -> Result<Self> {
        let store = VersionStore::new(layout);
        let initial = match store.read_track_state(track_id.as_str())? {
            Some(vs) => {
                let dir = store
                    .layout()
                    .track_version_dir(track_id.as_str(), &vs.current)
                    .map_err(|e| anyhow!(e))?;
                if dir.is_dir() {
                    Some(Arc::new(ActiveBundle {
                        track_id: track_id.clone(),
                        version: vs.current.clone(),
                        root_dir: dir,
                        digest: String::new(),
                        _pin: Arc::new(VersionPin {
                            version: vs.current,
                        }),
                    }))
                } else {
                    None
                }
            }
            None => None,
        };

        Ok(Self {
            track_id,
            store,
            keys,
            update_hook: Arc::new(NoopUpdateHook),
            activation_hook: Arc::new(NoopBundleHook),
            active: RwLock::new(initial),
            retired: Mutex::new(Vec::new()),
            gc_cooldown: Duration::from_secs(30),
            activate_lock: Mutex::new(()),
        })
    }

    pub fn with_update_hook(mut self, hook: Arc<dyn UpdateHook>) -> Self {
        self.update_hook = hook;
        self
    }

    pub fn with_activation_hook(mut self, hook: Arc<dyn BundleActivationHook>) -> Self {
        self.activation_hook = hook;
        self
    }

    pub fn with_gc_cooldown(mut self, cooldown: Duration) -> Self {
        self.gc_cooldown = cooldown;
        self
    }

    pub fn track_id(&self) -> &TrackId {
        &self.track_id
    }

    /// Returns a pinned handle to the currently active bundle (nanosecond `RwLock` read + `Arc::clone`, OQ-4).
    pub fn current(&self) -> Option<Arc<ActiveBundle>> {
        self.active.read().unwrap().clone()
    }

    /// Verifies Ed25519 signature, extracts `.tar.gz` into immutable read-only version dir,
    /// invokes `BundleActivationHook`, and atomically swaps the active pointer (rolling back on hook failure).
    pub fn activate_signed_archive(
        &self,
        archive_path: &Path,
        manifest_path: &Path,
        signature_path: &Path,
    ) -> Result<Arc<ActiveBundle>> {
        let _guard = self.activate_lock.lock().unwrap();

        let manifest_raw = std::fs::read(manifest_path)
            .with_context(|| format!("failed reading {}", manifest_path.display()))?;
        let sig_raw = std::fs::read(signature_path)
            .with_context(|| format!("failed reading {}", signature_path.display()))?;
        let manifest = self.keys.verify_manifest_raw(&manifest_raw, &sig_raw)?;

        if manifest.kind != ArtifactKind::Bundle {
            return Err(anyhow!(
                "manifest kind is {:?}, expected `bundle` for BundleManager track `{}`",
                manifest.kind,
                self.track_id
            ));
        }
        if let Some(ref mtid) = manifest.track_id {
            if mtid != self.track_id.as_str() {
                return Err(anyhow!(
                    "manifest track_id `{mtid}` does not match bundle track `{}`",
                    self.track_id
                ));
            }
        }

        let archive_sha = sha256_file_hex(archive_path)?;
        if let Some(art) = manifest.artifacts.first() {
            if !art.sha256.is_empty() && !art.sha256.eq_ignore_ascii_case(&archive_sha) {
                return Err(anyhow!(
                    "bundle archive SHA-256 mismatch: expected {}, got {archive_sha}",
                    art.sha256
                ));
            }
        }

        let committed_cur = self
            .store
            .read_track_state(self.track_id.as_str())?
            .map(|s| s.current)
            .unwrap_or_default();

        match self.update_hook.preflight(&PreflightInput {
            track_id: self.track_id.as_str(),
            manifest: &manifest,
            staged_dir: archive_path.parent().unwrap_or(archive_path),
            running_supervisor_version: env!("CARGO_PKG_VERSION"),
            committed_current_version: &committed_cur,
            target_triple: "bundle",
        }) {
            PreflightDecision::Allow { .. } => {}
            PreflightDecision::Defer { reason } => {
                return Err(anyhow!("bundle update deferred: {reason}"));
            }
            PreflightDecision::Reject { reason } => {
                return Err(anyhow!("bundle update rejected: {reason}"));
            }
        }

        let root_dir = self.store.promote_staged_bundle(
            self.track_id.as_str(),
            &manifest.version,
            archive_path,
        )?;

        self.swap_to_version(manifest.version, root_dir, archive_sha)
    }

    /// Atomically rolls back the bundle track to `state.json.previous`.
    pub fn rollback(&self) -> Result<Arc<ActiveBundle>> {
        let _guard = self.activate_lock.lock().unwrap();
        let vs = self
            .store
            .read_track_state(self.track_id.as_str())?
            .ok_or_else(|| anyhow!("no committed state for bundle track `{}`", self.track_id))?;
        let prev = vs.previous.ok_or_else(|| {
            anyhow!(
                "no previous version to roll back to on track `{}`",
                self.track_id
            )
        })?;
        let root_dir = self
            .store
            .layout()
            .track_version_dir(self.track_id.as_str(), &prev)
            .map_err(|e| anyhow!(e))?;
        if !root_dir.is_dir() {
            return Err(anyhow!(
                "previous bundle directory missing at {}",
                root_dir.display()
            ));
        }
        self.swap_to_version(prev, root_dir, String::new())
    }

    fn swap_to_version(
        &self,
        new_version: String,
        root_dir: PathBuf,
        digest: String,
    ) -> Result<Arc<ActiveBundle>> {
        let old_state = self.store.read_track_state(self.track_id.as_str())?;
        let old_bundle = self.active.read().unwrap().clone();

        let pin = Arc::new(VersionPin {
            version: new_version.clone(),
        });
        let candidate = Arc::new(ActiveBundle {
            track_id: self.track_id.clone(),
            version: new_version.clone(),
            root_dir,
            digest,
            _pin: pin,
        });

        let new_state = VersionState {
            current: new_version.clone(),
            previous: old_state
                .as_ref()
                .map(|s| s.current.clone())
                .filter(|c| c != &new_version),
        };
        self.store
            .write_track_state(self.track_id.as_str(), &new_state)?;

        // Run activation hook; on failure immediately restore state.json and keep old ActiveBundle!
        if let Err(hook_err) = self
            .activation_hook
            .on_activated(old_bundle.as_ref(), &candidate)
        {
            if let Some(ref prev_state) = old_state {
                let _ = self
                    .store
                    .write_track_state(self.track_id.as_str(), prev_state);
            }
            return Err(anyhow!(
                "bundle activation hook failed for `{}`@{new_version} (rolled back): {hook_err}",
                self.track_id
            ));
        }

        // Atomic pointer swap
        {
            let mut w = self.active.write().unwrap();
            *w = Some(Arc::clone(&candidate));
        }

        // Track retired old bundle for ref-count + cooldown safe GC
        if let Some(old) = old_bundle {
            if old.version != new_version {
                self.retired.lock().unwrap().push(RetiredVersion {
                    version: old.version.clone(),
                    root_dir: old.root_dir.clone(),
                    pin: Arc::downgrade(&old._pin),
                    retired_at: Instant::now(),
                });
            }
        }

        Ok(candidate)
    }

    /// Garbage-collects retired version directories ONLY when:
    /// 1. Not referenced by `state.current` or `state.previous`
    /// 2. Zero active in-flight `ActiveBundle` pins remain (`Weak::strong_count() == 0`)
    /// 3. Cooldown duration (`gc_cooldown`, default 30s) has elapsed since retirement
    pub fn collect_garbage(&self) -> Result<Vec<String>> {
        let mut keep = BTreeSet::new();
        if let Some(vs) = self.store.read_track_state(self.track_id.as_str())? {
            keep.insert(vs.current);
            if let Some(prev) = vs.previous {
                keep.insert(prev);
            }
        }
        if let Some(cur) = self.current() {
            keep.insert(cur.version.clone());
        }

        let mut retired = self.retired.lock().unwrap();
        let mut pinned_versions = BTreeSet::new();
        let mut deleted = Vec::new();
        let now = Instant::now();

        retired.retain(|entry| {
            let in_use = entry.pin.strong_count() > 0;
            let cooling = now.duration_since(entry.retired_at) < self.gc_cooldown;
            if in_use || cooling || keep.contains(&entry.version) {
                pinned_versions.insert(entry.version.clone());
                true
            } else {
                if entry.root_dir.is_dir() && remove_dir_all_force(&entry.root_dir).is_ok() {
                    deleted.push(entry.version.clone());
                }
                false
            }
        });

        // Also prune any orphaned directories on disk not in keep or pinned_versions
        if let Some(vs) = self.store.read_track_state(self.track_id.as_str())? {
            keep.extend(pinned_versions);
            let extra =
                self.store
                    .prune_unreferenced_versions(self.track_id.as_str(), &vs, &keep)?;
            deleted.extend(extra);
        }

        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{AppIdentity, InstallMode};
    use crate::update::{ReleaseArtifact, ReleaseManifest};
    use ed25519_dalek::{Signer, SigningKey};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tempfile::TempDir;

    fn make_bundle(
        dir: &Path,
        signing: &SigningKey,
        track_id: &str,
        version: &str,
        content: &[u8],
    ) -> (PathBuf, PathBuf, PathBuf) {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        {
            let mut builder = tar::Builder::new(&mut gz);
            let mut hdr = tar::Header::new_gnu();
            hdr.set_mode(0o644);
            hdr.set_entry_type(tar::EntryType::Regular);
            hdr.set_size(content.len() as u64);
            builder
                .append_data(&mut hdr, "index.html", content)
                .unwrap();
            builder.finish().unwrap();
        }
        let tgz_path = dir.join(format!("{track_id}-{version}.tar.gz"));
        std::fs::write(&tgz_path, gz.finish().unwrap()).unwrap();
        let sha = sha256_file_hex(&tgz_path).unwrap();

        let manifest = ReleaseManifest {
            version: version.into(),
            key_id: "ui-k1".into(),
            track_id: Some(track_id.into()),
            kind: ArtifactKind::Bundle,
            artifacts: vec![ReleaseArtifact {
                target: "noarch".into(),
                file: format!("{track_id}-{version}.tar.gz"),
                size: 0,
                sha256: sha,
                runtime_sha256: String::new(),
            }],
            extra: BTreeMap::new(),
        };
        let raw = serde_json::to_vec_pretty(&manifest).unwrap();
        let sig = signing.sign(&raw).to_bytes();
        let mpath = dir.join(format!("{version}.manifest.json"));
        let spath = dir.join(format!("{version}.manifest.sig"));
        std::fs::write(&mpath, &raw).unwrap();
        std::fs::write(&spath, sig).unwrap();
        (tgz_path, mpath, spath)
    }

    struct ToggleFailHook(AtomicBool);
    impl BundleActivationHook for ToggleFailHook {
        fn on_activated(
            &self,
            _old: Option<&Arc<ActiveBundle>>,
            new: &Arc<ActiveBundle>,
        ) -> Result<()> {
            if self.0.load(Ordering::Acquire) {
                anyhow::bail!("simulated wasm compile failure");
            }
            // Verify index.html exists
            let idx = new.resolve_asset("index.html")?;
            if !idx.is_file() {
                anyhow::bail!("missing index.html");
            }
            Ok(())
        }
    }

    #[test]
    fn bundle_hot_swap_pin_safe_gc_and_hook_failure_rollback() {
        let dir = TempDir::new().unwrap();
        let layout = AppLayout::for_custom_root(
            AppIdentity::new("ewe", "Ewe"),
            dir.path(),
            InstallMode::User,
        );
        let signing = SigningKey::from_bytes(&[88u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("ui-k1", signing.verifying_key().to_bytes());

        let hook = Arc::new(ToggleFailHook(AtomicBool::new(false)));
        let mgr = BundleManager::new(layout.clone(), TrackId::new("ewe-ui").unwrap(), keys)
            .unwrap()
            .with_activation_hook(hook.clone())
            .with_gc_cooldown(Duration::from_millis(0));

        // 1. Activate v1.0.0 and hold an in-flight reader pin!
        let (a1, m1, s1) = make_bundle(dir.path(), &signing, "ewe-ui", "1.0.0", b"<h1>v1</h1>");
        let b1 = mgr.activate_signed_archive(&a1, &m1, &s1).unwrap();
        assert_eq!(b1.version, "1.0.0");

        // 2. Activate v1.1.0 and v1.2.0 while b1 is STILL pinned by a concurrent reader
        let (a2, m2, s2) = make_bundle(dir.path(), &signing, "ewe-ui", "1.1.0", b"<h1>v2</h1>");
        let _b2 = mgr.activate_signed_archive(&a2, &m2, &s2).unwrap();
        let (a3, m3, s3) = make_bundle(dir.path(), &signing, "ewe-ui", "1.2.0", b"<h1>v3</h1>");
        let b3 = mgr.activate_signed_archive(&a3, &m3, &s3).unwrap();
        assert_eq!(b3.version, "1.2.0");

        // GC MUST NOT delete v1.0.0 while b1 is still held! Zero ENOENT!
        let pruned_while_pinned = mgr.collect_garbage().unwrap();
        assert!(!pruned_while_pinned.contains(&"1.0.0".to_string()));
        assert_eq!(
            std::fs::read_to_string(b1.resolve_asset("index.html").unwrap()).unwrap(),
            "<h1>v1</h1>"
        );

        // Drop in-flight reader b1 -> now GC cleanly removes v1.0.0 (keeps current=1.2.0 and previous=1.1.0)
        drop(b1);
        let pruned_after_drop = mgr.collect_garbage().unwrap();
        assert!(pruned_after_drop.contains(&"1.0.0".to_string()));

        // 3. Activation hook failure on v1.3.0 -> immediately rolls back to 1.2.0 and restores state.json!
        hook.0.store(true, Ordering::Release);
        let (a4, m4, s4) = make_bundle(dir.path(), &signing, "ewe-ui", "1.3.0", b"<h1>v4</h1>");
        assert!(mgr.activate_signed_archive(&a4, &m4, &s4).is_err());
        assert_eq!(mgr.current().unwrap().version, "1.2.0");
        let vs = VersionState::read_file(&layout.track_state_json_path("ewe-ui").unwrap()).unwrap();
        assert_eq!(vs.current, "1.2.0");
        assert_eq!(vs.previous.as_deref(), Some("1.1.0"));
    }
}
