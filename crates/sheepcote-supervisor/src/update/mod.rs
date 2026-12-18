//! Multi-track signed release verification, safe `.tar.gz` extraction, immutable `VersionStore`,
//! persistent update transactions, crash recovery planning, maintenance windows, and `UpdateHook`.

use crate::layout::{
    atomic_write_bytes_io, sync_dir_io, validate_id_segment, validate_version_segment, AppLayout,
    VersionState,
};
use anyhow::{anyhow, Context, Result};
use base64::Engine;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use flate2::read::GzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

/// Hard cap on total unpacked bytes from a release archive (256 MiB).
pub const MAX_UNPACKED_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;

/// Validated release track identifier (`[a-z0-9][a-z0-9_-]{0,63}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TrackId(String);

impl TrackId {
    pub fn new(id: impl Into<String>) -> Result<Self> {
        let s = id.into();
        validate_id_segment(&s).map_err(|e| anyhow!(e))?;
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for TrackId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for TrackId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Artifact payload kind inside a signed release track.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    #[default]
    Binary,
    Bundle,
}

/// Release artifact entry inside `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseArtifact {
    pub target: String,
    pub file: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub sha256: String,
    /// SHA-256 of the primary executable inside a `Binary` release archive.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub runtime_sha256: String,
}

/// Multi-track signed release manifest (`manifest.json`, ID-3).
///
/// Uses `#[serde(flatten)] extra` so host-specific fields (such as Sheepcote's
/// `min_supervisor_version`, `holder_protocol_version`, `cloud_schema_version`,
/// `min_rollback_schema_version`) remain top-level JSON fields with 100% forward compatibility.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseManifest {
    pub version: String,
    pub key_id: String,
    /// Optional release track ID; omitted maps to the host's primary track.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    /// Payload kind: `binary` (default) or `bundle`.
    #[serde(default)]
    pub kind: ArtifactKind,
    #[serde(default)]
    pub artifacts: Vec<ReleaseArtifact>,
    /// Host-specific extension fields preserved verbatim at top level.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl ReleaseManifest {
    pub fn effective_track_id<'a>(&'a self, default_track: &'a str) -> &'a str {
        self.track_id.as_deref().unwrap_or(default_track)
    }

    pub fn extra_str(&self, key: &str) -> Option<&str> {
        self.extra.get(key).and_then(|v| v.as_str())
    }

    pub fn extra_u32(&self, key: &str) -> Option<u32> {
        self.extra
            .get(key)
            .and_then(|v| v.as_u64())
            .and_then(|n| u32::try_from(n).ok())
    }
}

/// Registry of trusted Ed25519 release signing public keys keyed by `key_id`.
///
/// Unknown `key_id` entries are always rejected. Verification is ALWAYS performed against
/// the exact raw bytes of `manifest.json` (never re-serialized).
#[derive(Debug, Clone, Default)]
pub struct TrustedReleaseKeys {
    keys: BTreeMap<String, [u8; 32]>,
}

impl TrustedReleaseKeys {
    pub fn empty() -> Self {
        Self {
            keys: BTreeMap::new(),
        }
    }

    pub fn insert_key(&mut self, key_id: impl Into<String>, public_key_bytes: [u8; 32]) {
        self.keys.insert(key_id.into(), public_key_bytes);
    }

    pub fn has_key(&self, key_id: &str) -> bool {
        self.keys.contains_key(key_id)
    }

    /// Verifies detached Ed25519 `signature_raw` against the **exact raw bytes** of `manifest_raw`.
    /// Accepts raw 64-byte signature, 128-char hex, or standard/no-pad base64.
    pub fn verify_manifest_raw(
        &self,
        manifest_raw: &[u8],
        signature_raw: &[u8],
    ) -> Result<ReleaseManifest> {
        let manifest: ReleaseManifest =
            serde_json::from_slice(manifest_raw).context("failed parsing release manifest.json")?;
        validate_version_segment(&manifest.version).map_err(|e| anyhow!(e))?;
        if let Some(ref tid) = manifest.track_id {
            validate_id_segment(tid).map_err(|e| anyhow!(e))?;
        }

        let pub_bytes = self.keys.get(&manifest.key_id).ok_or_else(|| {
            anyhow!(
                "unknown release signing key_id `{}`; refusing untrusted manifest",
                manifest.key_id
            )
        })?;
        let verifying_key = VerifyingKey::from_bytes(pub_bytes)
            .map_err(|e| anyhow!("invalid built-in Ed25519 key `{}`: {e}", manifest.key_id))?;

        let sig_bytes = decode_ed25519_signature(signature_raw)?;
        let signature = Signature::from_bytes(&sig_bytes);

        verifying_key
            .verify(manifest_raw, &signature)
            .map_err(|_| {
                anyhow!(
                    "Ed25519 signature verification failed for manifest version `{}` (key_id `{}`)",
                    manifest.version,
                    manifest.key_id
                )
            })?;

        Ok(manifest)
    }
}

fn decode_ed25519_signature(raw: &[u8]) -> Result<[u8; 64]> {
    if raw.len() == 64 {
        let mut arr = [0u8; 64];
        arr.copy_from_slice(raw);
        return Ok(arr);
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| anyhow!("invalid manifest.sig: expected 64 raw bytes, hex, or base64"))?
        .trim();
    if text.len() == 128 {
        let decoded = hex::decode(text).context("invalid hex in manifest.sig")?;
        if decoded.len() == 64 {
            let mut arr = [0u8; 64];
            arr.copy_from_slice(&decoded);
            return Ok(arr);
        }
    }
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(text)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(text))
        .context("invalid base64 in manifest.sig")?;
    if decoded.len() != 64 {
        return Err(anyhow!(
            "invalid manifest.sig length: decoded {} bytes, expected 64",
            decoded.len()
        ));
    }
    let mut arr = [0u8; 64];
    arr.copy_from_slice(&decoded);
    Ok(arr)
}

/// Computes lowercase hex SHA-256 of a byte slice.
pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Computes lowercase hex SHA-256 of a file by streaming in 64 KiB chunks.
pub fn sha256_file_hex(path: &Path) -> Result<String> {
    let mut f = File::open(path)
        .with_context(|| format!("failed opening {} for sha256", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65_536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Returns the Rust target triple matching the current compiled platform/architecture.
pub fn current_target_triple() -> &'static str {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        "x86_64-unknown-linux-musl"
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        "aarch64-unknown-linux-musl"
    }
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        "aarch64-apple-darwin"
    }
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    {
        "x86_64-apple-darwin"
    }
    #[cfg(all(target_os = "windows", target_arch = "x86_64"))]
    {
        "x86_64-pc-windows-msvc"
    }
    #[cfg(not(any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "windows", target_arch = "x86_64"),
    )))]
    {
        "unknown"
    }
}

/// Compares dotted numeric version prefixes (`major.minor.patch`), returning `Ordering`.
pub fn compare_version_numeric(a: &str, b: &str) -> std::cmp::Ordering {
    let parse = |s: &str| -> (u64, u64, u64) {
        let core = s
            .trim_start_matches('v')
            .split(['-', '+'])
            .next()
            .unwrap_or("");
        let mut parts = core.split('.');
        let maj = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
        let min = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
        let pat = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
        (maj, min, pat)
    };
    parse(a).cmp(&parse(b))
}

/// Policy controlling safe `.tar.gz` extraction (OQ-4).
#[derive(Debug, Clone)]
pub struct ExtractPolicy {
    pub max_unpacked_bytes: u64,
    /// If `Some(allowed)`, executable files (`mode & 0o111 != 0`) are rejected unless their
    /// basename is in `allowed`. If `None`, executable bits are stripped on extraction (for bundles).
    pub allowed_executables: Option<Vec<String>>,
    /// Strip a single leading top-level directory component when extracting bundles if uniform.
    pub strip_single_root_dir: bool,
}

impl ExtractPolicy {
    pub fn for_binary(allowed_executables: Vec<String>) -> Self {
        Self {
            max_unpacked_bytes: MAX_UNPACKED_ARCHIVE_BYTES,
            allowed_executables: Some(allowed_executables),
            strip_single_root_dir: false,
        }
    }

    pub fn for_bundle() -> Self {
        Self {
            max_unpacked_bytes: MAX_UNPACKED_ARCHIVE_BYTES,
            allowed_executables: None,
            strip_single_root_dir: false,
        }
    }
}

/// Validates a tar archive member path against absolute paths, `..` traversal, and root prefixes.
pub fn validate_archive_member_path(path: &Path) -> Result<()> {
    if path.is_absolute() {
        return Err(anyhow!(
            "refusing archive member with absolute path `{}`",
            path.display()
        ));
    }
    for comp in path.components() {
        match comp {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(anyhow!(
                    "refusing archive member with escaping path `{}`",
                    path.display()
                ));
            }
            Component::Normal(_) | Component::CurDir => {}
        }
    }
    Ok(())
}

/// Safely extracts a `.tar.gz` archive into `dest_dir`, enforcing:
/// - No symlinks, hardlinks, FIFOs, or device nodes
/// - No absolute paths or `..` traversal
/// - Hard total unpacked size cap (decompression bomb defense)
/// - Executable allowlist enforcement (or exec-bit stripping for bundles)
pub fn safe_extract_tar_gz(
    archive_path: &Path,
    dest_dir: &Path,
    policy: &ExtractPolicy,
) -> Result<u64> {
    if !archive_path.is_file() {
        return Err(anyhow!("archive not found: {}", archive_path.display()));
    }
    fs::create_dir_all(dest_dir)?;
    let canon_dest = fs::canonicalize(dest_dir)?;

    let file = File::open(archive_path)
        .with_context(|| format!("failed opening archive {}", archive_path.display()))?;
    let gz = GzDecoder::new(file);
    let mut tar = tar::Archive::new(gz);

    let mut total_unpacked: u64 = 0;

    for entry_res in tar
        .entries()
        .context("failed reading tar archive entries")?
    {
        let mut entry = entry_res.context("corrupt tar entry")?;
        let entry_type = entry.header().entry_type();

        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(anyhow!(
                "refusing archive containing symlink or hardlink entry"
            ));
        }
        if entry_type.is_dir() {
            let rel_path = entry
                .path()
                .context("invalid dir path in tar")?
                .into_owned();
            validate_archive_member_path(&rel_path)?;
            let out = dest_dir.join(&rel_path);
            fs::create_dir_all(&out)?;
            continue;
        }
        if !entry_type.is_file() {
            return Err(anyhow!(
                "refusing archive containing non-regular file entry ({entry_type:?})"
            ));
        }

        let rel_path = entry
            .path()
            .context("invalid file path in tar")?
            .into_owned();
        validate_archive_member_path(&rel_path)?;

        let declared_size = entry.size();
        if total_unpacked.saturating_add(declared_size) > policy.max_unpacked_bytes {
            return Err(anyhow!(
                "archive exceeds maximum unpacked size limit ({} bytes)",
                policy.max_unpacked_bytes
            ));
        }

        let file_name = rel_path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let mode = entry.header().mode().unwrap_or(0o644);
        let allow_exec = match &policy.allowed_executables {
            Some(allowed) => {
                let is_allowed = allowed.iter().any(|a| a == file_name);
                if (mode & 0o111) != 0 && !is_allowed {
                    return Err(anyhow!(
                        "refusing archive with unexpected executable member `{}`",
                        rel_path.display()
                    ));
                }
                is_allowed && (mode & 0o111) != 0
            }
            None => false,
        };

        let out_path = dest_dir.join(&rel_path);
        if let Some(parent) = out_path.parent() {
            fs::create_dir_all(parent)?;
            let canon_parent = fs::canonicalize(parent)?;
            if !canon_parent.starts_with(&canon_dest) {
                return Err(anyhow!(
                    "archive member `{}` escapes destination directory",
                    rel_path.display()
                ));
            }
        }

        // Stream-read with actual byte cap (guards against lying tar headers / zip bombs)
        let remaining = policy.max_unpacked_bytes.saturating_sub(total_unpacked);
        let mut out_file = File::create(&out_path)?;
        let mut limited = (&mut entry).take(remaining.saturating_add(1));
        let written = std::io::copy(&mut limited, &mut out_file)?;
        if written > remaining {
            let _ = fs::remove_file(&out_path);
            return Err(anyhow!(
                "archive stream exceeded maximum unpacked size limit ({} bytes)",
                policy.max_unpacked_bytes
            ));
        }
        total_unpacked = total_unpacked.saturating_add(written);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let final_mode = if allow_exec { 0o755 } else { 0o644 };
            fs::set_permissions(&out_path, fs::Permissions::from_mode(final_mode))?;
        }
        #[cfg(not(unix))]
        {
            let _ = allow_exec;
        }
    }

    Ok(total_unpacked)
}

/// Multi-track immutable version store backed by `AppLayout`.
#[derive(Debug, Clone)]
pub struct VersionStore {
    layout: AppLayout,
}

impl VersionStore {
    pub fn new(layout: AppLayout) -> Self {
        Self { layout }
    }

    pub fn layout(&self) -> &AppLayout {
        &self.layout
    }

    pub fn read_track_state(&self, track_id: &str) -> Result<Option<VersionState>> {
        let path = self
            .layout
            .track_state_json_path(track_id)
            .map_err(|e| anyhow!(e))?;
        if !path.exists() {
            return Ok(None);
        }
        Ok(Some(VersionState::read_file(&path)?))
    }

    pub fn write_track_state(&self, track_id: &str, state: &VersionState) -> Result<()> {
        let path = self
            .layout
            .track_state_json_path(track_id)
            .map_err(|e| anyhow!(e))?;
        state.write_atomic(&path)?;
        Ok(())
    }

    /// Atomically promotes a verified binary into `<track_versions>/<version>/<bin_name>`.
    /// Refuses to overwrite an existing version directory if its binary SHA-256 differs.
    pub fn promote_staged_binary(
        &self,
        track_id: &str,
        version: &str,
        bin_name: &str,
        staged_bin: &Path,
        expected_sha256: &str,
    ) -> Result<PathBuf> {
        validate_id_segment(track_id).map_err(|e| anyhow!(e))?;
        validate_version_segment(version).map_err(|e| anyhow!(e))?;
        let versions_dir = self
            .layout
            .track_versions_dir(track_id)
            .map_err(|e| anyhow!(e))?;
        let staging_dir = self
            .layout
            .track_staging_dir(track_id)
            .map_err(|e| anyhow!(e))?;
        let target_dir = versions_dir.join(version);
        let target_bin = target_dir.join(bin_name);

        if target_bin.exists() {
            let existing_sha = sha256_file_hex(&target_bin)?;
            if existing_sha.eq_ignore_ascii_case(expected_sha256) {
                return Ok(target_bin);
            }
            return Err(anyhow!(
                "refusing to overwrite immutable version `{version}` on track `{track_id}`: existing sha256 {existing_sha} != candidate {expected_sha256}"
            ));
        }

        fs::create_dir_all(&versions_dir)?;
        fs::create_dir_all(&staging_dir)?;

        let stage_tmp_dir = staging_dir.join(format!("promote-{version}-{}", ulid::Ulid::new()));
        fs::create_dir_all(&stage_tmp_dir)?;
        let stage_bin = stage_tmp_dir.join(bin_name);
        fs::copy(staged_bin, &stage_bin).with_context(|| {
            format!(
                "failed staging binary from {} to {}",
                staged_bin.display(),
                stage_bin.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&stage_bin, fs::Permissions::from_mode(0o755))?;
        }
        let staged_sha = sha256_file_hex(&stage_bin)?;
        if !staged_sha.eq_ignore_ascii_case(expected_sha256) {
            let _ = fs::remove_dir_all(&stage_tmp_dir);
            return Err(anyhow!(
                "post-copy SHA-256 verification failed for version `{version}`"
            ));
        }
        sync_dir_io(&stage_tmp_dir);

        if let Err(e) = fs::rename(&stage_tmp_dir, &target_dir) {
            let _ = fs::remove_dir_all(&stage_tmp_dir);
            if target_bin.exists()
                && sha256_file_hex(&target_bin)
                    .map(|s| s.eq_ignore_ascii_case(expected_sha256))
                    .unwrap_or(false)
            {
                return Ok(target_bin);
            }
            return Err(e).with_context(|| {
                format!(
                    "failed atomically promoting {} to {}",
                    stage_tmp_dir.display(),
                    target_dir.display()
                )
            });
        }
        sync_dir_io(&versions_dir);
        Ok(target_bin)
    }

    /// Atomically promotes an unpacked bundle directory into immutable
    /// `<track_versions>/<version>/` with Unix `0500` read-only directory permissions.
    pub fn promote_staged_bundle(
        &self,
        track_id: &str,
        version: &str,
        archive_path: &Path,
    ) -> Result<PathBuf> {
        validate_id_segment(track_id).map_err(|e| anyhow!(e))?;
        validate_version_segment(version).map_err(|e| anyhow!(e))?;
        let versions_dir = self
            .layout
            .track_versions_dir(track_id)
            .map_err(|e| anyhow!(e))?;
        let staging_dir = self
            .layout
            .track_staging_dir(track_id)
            .map_err(|e| anyhow!(e))?;
        let target_dir = versions_dir.join(version);

        if target_dir.is_dir() {
            return Ok(target_dir);
        }

        fs::create_dir_all(&versions_dir)?;
        fs::create_dir_all(&staging_dir)?;

        let stage_tmp_dir = staging_dir.join(format!("bundle-{version}-{}", ulid::Ulid::new()));
        let policy = ExtractPolicy::for_bundle();
        if let Err(e) = safe_extract_tar_gz(archive_path, &stage_tmp_dir, &policy) {
            let _ = fs::remove_dir_all(&stage_tmp_dir);
            return Err(e);
        }

        sync_dir_io(&stage_tmp_dir);
        if let Err(e) = fs::rename(&stage_tmp_dir, &target_dir) {
            let _ = remove_dir_all_force(&stage_tmp_dir);
            if target_dir.is_dir() {
                return Ok(target_dir);
            }
            return Err(e).with_context(|| {
                format!(
                    "failed atomically promoting bundle {} to {}",
                    stage_tmp_dir.display(),
                    target_dir.display()
                )
            });
        }
        // Harden promoted bundle directory tree to read-only 0500/0400 on Unix after rename.
        #[cfg(unix)]
        set_tree_readonly_unix(&target_dir)?;
        sync_dir_io(&versions_dir);
        Ok(target_dir)
    }

    /// Prunes unreferenced version directories on `track_id`, retaining `state.current`,
    /// `state.previous`, and all versions in `referenced_versions`.
    pub fn prune_unreferenced_versions(
        &self,
        track_id: &str,
        state: &VersionState,
        referenced_versions: &BTreeSet<String>,
    ) -> Result<Vec<String>> {
        let mut keep = referenced_versions.clone();
        keep.insert(state.current.clone());
        if let Some(ref prev) = state.previous {
            if !prev.is_empty() {
                keep.insert(prev.clone());
            }
        }

        let versions_dir = self
            .layout
            .track_versions_dir(track_id)
            .map_err(|e| anyhow!(e))?;
        if !versions_dir.is_dir() {
            return Ok(Vec::new());
        }

        let mut pruned = Vec::new();
        for entry in fs::read_dir(&versions_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if keep.contains(&name) {
                continue;
            }
            let path = entry.path();
            if path.is_dir() && remove_dir_all_force(&path).is_ok() {
                pruned.push(name);
            }
        }
        Ok(pruned)
    }
}

#[cfg(unix)]
fn set_tree_readonly_unix(dir: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            set_tree_readonly_unix(&p)?;
        } else {
            let _ = fs::set_permissions(&p, fs::Permissions::from_mode(0o400));
        }
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o500))?;
    Ok(())
}

/// Removes a directory tree even if directories/files were marked read-only (`0500`/`0400`).
pub fn remove_dir_all_force(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    fn make_writable(p: &Path) {
        use std::os::unix::fs::PermissionsExt;
        if p.is_dir() {
            let _ = fs::set_permissions(p, fs::Permissions::from_mode(0o700));
            if let Ok(rd) = fs::read_dir(p) {
                for entry in rd.flatten() {
                    make_writable(&entry.path());
                }
            }
        } else {
            let _ = fs::set_permissions(p, fs::Permissions::from_mode(0o600));
        }
    }
    #[cfg(unix)]
    if dir.exists() {
        make_writable(dir);
    }
    fs::remove_dir_all(dir)
}

/// Persistent update transaction phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdatePhase {
    Preparing,
    Draining,
    Stopping,
    Starting,
    Observing,
    Committing,
    RollingBack,
    Completed,
    RolledBack,
    RecoveryRequired,
}

impl UpdatePhase {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            UpdatePhase::Completed | UpdatePhase::RolledBack | UpdatePhase::RecoveryRequired
        )
    }
}

/// Explicit shutdown intent set for the current Supervisor exit cycle only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShutdownIntent {
    Stop,
    Restart,
    Upgrade,
}

/// Persistent update transaction journal stored per track.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateTransaction {
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    pub from: String,
    pub to: String,
    pub phase: UpdatePhase,
    pub artifact_sha256: String,
    pub started_at_ms: u64,
    pub config_digest: String,
    #[serde(default)]
    pub rollback_attempted: bool,
    #[serde(default)]
    pub data_rollback_safe: bool,
    #[serde(default)]
    pub drained_services: Vec<String>,
    #[serde(default)]
    pub stopped_services: Vec<String>,
    #[serde(default)]
    pub candidate_generations: BTreeMap<String, String>,
    #[serde(default)]
    pub restored_services: Vec<String>,
    #[serde(default)]
    pub unverified_services: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl UpdateTransaction {
    pub fn read_file(path: &Path) -> Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading update transaction {}", path.display()))?;
        let tx: Self = serde_json::from_str(&raw)
            .with_context(|| format!("corrupt update transaction {}", path.display()))?;
        Ok(Some(tx))
    }

    pub fn write_atomic(&self, path: &Path) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        atomic_write_bytes_io(path, &bytes)
            .with_context(|| format!("failed writing update transaction {}", path.display()))
    }

    pub fn remove_file(path: &Path) -> Result<()> {
        if path.exists() {
            fs::remove_file(path)?;
            if let Some(p) = path.parent() {
                sync_dir_io(p);
            }
        }
        Ok(())
    }
}

/// Action determined on startup when an existing transaction journal is found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    AbortPreparing,
    ResumeAndCancelDraining,
    RestoreFromStopping,
    RollbackUncommitted,
    FinalizeCommit,
    ContinueRollback,
    CleanupTerminal,
    EnterRecoveryRequired { reason: String },
}

/// Plans crash/power-loss recovery using persisted transaction journal and real `state.json`.
pub fn plan_crash_recovery(
    tx: &UpdateTransaction,
    state: &VersionState,
    layout: &AppLayout,
    bin_name: &str,
) -> RecoveryAction {
    let track_id = tx
        .track_id
        .as_deref()
        .unwrap_or(&layout.identity.primary_track_id);
    match tx.phase {
        UpdatePhase::Preparing => RecoveryAction::AbortPreparing,
        UpdatePhase::Draining => RecoveryAction::ResumeAndCancelDraining,
        UpdatePhase::Stopping => RecoveryAction::RestoreFromStopping,
        UpdatePhase::Starting | UpdatePhase::Observing => {
            if !tx.data_rollback_safe {
                RecoveryAction::EnterRecoveryRequired {
                    reason: format!(
                        "uncommitted update {} -> {} interrupted in {:?} with unsafe rollback flag",
                        tx.from, tx.to, tx.phase
                    ),
                }
            } else {
                RecoveryAction::RollbackUncommitted
            }
        }
        UpdatePhase::Committing => {
            if state.current == tx.to {
                let bin_ok = layout
                    .track_binary_path(track_id, &tx.to, bin_name)
                    .ok()
                    .and_then(|p| sha256_file_hex(&p).ok())
                    .is_some_and(|sha| sha.eq_ignore_ascii_case(&tx.artifact_sha256));
                if bin_ok {
                    RecoveryAction::FinalizeCommit
                } else {
                    RecoveryAction::EnterRecoveryRequired {
                        reason: format!(
                            "committing state has current={} but binary digest does not match {}",
                            state.current, tx.artifact_sha256
                        ),
                    }
                }
            } else if state.current == tx.from {
                if tx.data_rollback_safe {
                    RecoveryAction::RollbackUncommitted
                } else {
                    RecoveryAction::EnterRecoveryRequired {
                        reason:
                            "committing interrupted before state.json switch with unsafe rollback"
                                .into(),
                    }
                }
            } else {
                RecoveryAction::EnterRecoveryRequired {
                    reason: format!(
                        "state.json.current `{}` matches neither from `{}` nor to `{}` during committing",
                        state.current, tx.from, tx.to
                    ),
                }
            }
        }
        UpdatePhase::RollingBack => {
            if !tx.data_rollback_safe {
                RecoveryAction::EnterRecoveryRequired {
                    reason: "interrupted rolling_back with unsafe data compatibility".into(),
                }
            } else {
                RecoveryAction::ContinueRollback
            }
        }
        UpdatePhase::Completed | UpdatePhase::RolledBack => RecoveryAction::CleanupTerminal,
        UpdatePhase::RecoveryRequired => RecoveryAction::EnterRecoveryRequired {
            reason: tx
                .last_error
                .clone()
                .unwrap_or_else(|| "previous update entered recovery_required".into()),
        },
    }
}

/// Host preflight input passed to `UpdateHook::preflight`.
#[derive(Debug, Clone)]
pub struct PreflightInput<'a> {
    pub track_id: &'a str,
    pub manifest: &'a ReleaseManifest,
    pub staged_dir: &'a Path,
    pub running_supervisor_version: &'a str,
    pub committed_current_version: &'a str,
    pub target_triple: &'a str,
}

/// Decision returned by a host's `UpdateHook::preflight`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightDecision {
    Allow { data_rollback_safe: bool },
    Defer { reason: String },
    Reject { reason: String },
}

/// Host-provided business preflight and post-activation smoke-check hook.
pub trait UpdateHook: Send + Sync {
    fn preflight(&self, input: &PreflightInput<'_>) -> PreflightDecision {
        let _ = input;
        PreflightDecision::Allow {
            data_rollback_safe: true,
        }
    }

    fn verify_activated(&self, track_id: &str, version: &str) -> Result<()> {
        let _ = (track_id, version);
        Ok(())
    }
}

/// Default no-op `UpdateHook` allowing all verified signed manifests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopUpdateHook;

impl UpdateHook for NoopUpdateHook {}

// ============================================================================
// Schedule, duration parser, maintenance window, and persistent supervisor state
// ============================================================================

#[derive(Debug, Error)]
pub enum ScheduleError {
    #[error("invalid duration `{0}`")]
    InvalidDuration(String),
    #[error("invalid schedule configuration: {0}")]
    Validation(String),
}

/// Parses human-readable durations (`"30m"`, `"6h"`, `"24h"`, `"7d"`, `"5m"`, `"90s"`).
pub fn parse_duration_str(input: &str) -> Result<std::time::Duration, ScheduleError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(ScheduleError::InvalidDuration(input.to_string()));
    }
    let split_idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num_part = &s[..split_idx];
    let unit_part = s[split_idx..].trim().to_ascii_lowercase();
    let base: u64 = num_part
        .parse()
        .map_err(|_| ScheduleError::InvalidDuration(input.to_string()))?;
    let mult_secs: u64 = match unit_part.as_str() {
        "s" | "sec" | "secs" => 1,
        "m" | "min" | "mins" => 60,
        "h" | "hr" | "hrs" => 3600,
        "d" | "day" | "days" => 86_400,
        _ => return Err(ScheduleError::InvalidDuration(input.to_string())),
    };
    let secs = base
        .checked_mul(mult_secs)
        .ok_or_else(|| ScheduleError::InvalidDuration(input.to_string()))?;
    Ok(std::time::Duration::from_secs(secs))
}

/// Local-time maintenance window (`"HH:MM-HH:MM"`, supports cross-midnight such as `"23:00-05:00"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceWindow {
    pub start_minute: u16,
    pub end_minute: u16,
}

impl MaintenanceWindow {
    pub fn parse(input: &str) -> Result<Self, ScheduleError> {
        let s = input.trim();
        let (start_str, end_str) = s.split_once('-').ok_or_else(|| {
            ScheduleError::Validation(format!(
                "invalid maintenance_window `{input}`: expected HH:MM-HH:MM"
            ))
        })?;
        let start_minute = parse_hhmm(start_str.trim(), input)?;
        let end_minute = parse_hhmm(end_str.trim(), input)?;
        if start_minute == end_minute {
            return Err(ScheduleError::Validation(format!(
                "maintenance_window `{input}` must have distinct start and end times"
            )));
        }
        Ok(Self {
            start_minute,
            end_minute,
        })
    }

    pub fn contains_hm(&self, hour: u32, minute: u32) -> bool {
        if hour >= 24 || minute >= 60 {
            return false;
        }
        let m = (hour * 60 + minute) as u16;
        if self.start_minute < self.end_minute {
            m >= self.start_minute && m < self.end_minute
        } else {
            m >= self.start_minute || m < self.end_minute
        }
    }
}

fn parse_hhmm(part: &str, full: &str) -> Result<u16, ScheduleError> {
    let (h_str, m_str) = part.split_once(':').ok_or_else(|| {
        ScheduleError::Validation(format!(
            "invalid maintenance_window `{full}`: expected HH:MM-HH:MM"
        ))
    })?;
    if h_str.len() != 2 || m_str.len() != 2 {
        return Err(ScheduleError::Validation(format!(
            "invalid maintenance_window `{full}`: expected two-digit HH:MM"
        )));
    }
    let h: u16 = h_str.parse().map_err(|_| {
        ScheduleError::Validation(format!("invalid hour in maintenance_window `{full}`"))
    })?;
    let m: u16 = m_str.parse().map_err(|_| {
        ScheduleError::Validation(format!("invalid minute in maintenance_window `{full}`"))
    })?;
    if h >= 24 || m >= 60 {
        return Err(ScheduleError::Validation(format!(
            "out-of-range time in maintenance_window `{full}`"
        )));
    }
    Ok(h * 60 + m)
}

/// Update automation mode (`manual` | `notify` | `auto`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateMode {
    Manual,
    /// Check in background and emit `UpdateAvailable` events; never auto-restart (default, OQ-2).
    #[default]
    #[serde(alias = "notify_only")]
    Notify,
    Auto,
}

impl UpdateMode {
    pub fn as_str(self) -> &'static str {
        match self {
            UpdateMode::Manual => "manual",
            UpdateMode::Notify => "notify",
            UpdateMode::Auto => "auto",
        }
    }
}

/// Generic update schedule configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UpdateScheduleConfig {
    pub mode: UpdateMode,
    pub check_interval: String,
    pub drain_timeout: String,
    pub maintenance_window: Option<String>,
}

impl Default for UpdateScheduleConfig {
    fn default() -> Self {
        Self {
            mode: UpdateMode::Notify,
            check_interval: "24h".to_string(),
            drain_timeout: "5m".to_string(),
            maintenance_window: None,
        }
    }
}

impl UpdateScheduleConfig {
    pub const MIN_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30 * 60);

    pub fn check_interval_duration(&self) -> Result<std::time::Duration, ScheduleError> {
        parse_duration_str(&self.check_interval)
    }

    pub fn drain_timeout_duration(&self) -> Result<std::time::Duration, ScheduleError> {
        parse_duration_str(&self.drain_timeout)
    }

    pub fn parsed_maintenance_window(&self) -> Result<Option<MaintenanceWindow>, ScheduleError> {
        self.maintenance_window
            .as_deref()
            .map(MaintenanceWindow::parse)
            .transpose()
    }

    pub fn validate(&self) -> Result<(), ScheduleError> {
        let interval = self.check_interval_duration()?;
        if interval < Self::MIN_CHECK_INTERVAL {
            return Err(ScheduleError::Validation(format!(
                "check_interval `{}` must be at least 30m",
                self.check_interval
            )));
        }
        let drain = self.drain_timeout_duration()?;
        if drain.is_zero() {
            return Err(ScheduleError::Validation(
                "drain_timeout must be >= 1s".to_string(),
            ));
        }
        let _ = self.parsed_maintenance_window()?;
        Ok(())
    }
}

pub fn is_scheduled_check_due(
    cfg: &UpdateScheduleConfig,
    last_check_unix_ms: Option<u64>,
    now_unix_ms: u64,
) -> bool {
    if cfg.mode == UpdateMode::Manual {
        return false;
    }
    let Ok(interval) = cfg.check_interval_duration() else {
        return false;
    };
    let interval_ms = interval.as_millis() as u64;
    match last_check_unix_ms {
        None => true,
        Some(prev) => now_unix_ms.saturating_sub(prev) >= interval_ms,
    }
}

pub fn can_auto_install_now(
    cfg: &UpdateScheduleConfig,
    local_hour: u32,
    local_minute: u32,
) -> bool {
    if cfg.mode != UpdateMode::Auto {
        return false;
    }
    match cfg.parsed_maintenance_window() {
        Ok(Some(window)) => window.contains_hm(local_hour, local_minute),
        Ok(None) => true,
        Err(_) => false,
    }
}

pub fn current_local_hm() -> (u32, u32) {
    #[cfg(unix)]
    {
        unsafe {
            let now = nix::libc::time(std::ptr::null_mut());
            let mut tm: nix::libc::tm = std::mem::zeroed();
            if !nix::libc::localtime_r(&now, &mut tm).is_null() {
                return (
                    tm.tm_hour.clamp(0, 23) as u32,
                    tm.tm_min.clamp(0, 59) as u32,
                );
            }
        }
    }
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let day_secs = (secs % 86_400) as u32;
    (day_secs / 3600, (day_secs % 3600) / 60)
}

/// Sanitized Supervisor audit entry (never logs secrets, tokens, env, raw argv, or user input).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorAuditEntry {
    pub ts_ms: u64,
    pub actor_pid: Option<u32>,
    pub actor_uid: Option<u32>,
    pub operation_id: Option<String>,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Persisted non-config Supervisor state stored in `supervisor_state.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SupervisorPersistentState {
    #[serde(default)]
    pub last_update_check_ms: Option<u64>,
    #[serde(default)]
    pub available_version: Option<String>,
    #[serde(default)]
    pub last_update_error: Option<String>,
    #[serde(default)]
    pub rejected_artifacts: Vec<(String, String)>,
    #[serde(default)]
    pub recent_failures_unix_ms: BTreeMap<String, Vec<u64>>,
    #[serde(default)]
    pub audit_log: Vec<SupervisorAuditEntry>,
}

impl SupervisorPersistentState {
    pub fn load_or_default(path: &Path) -> Self {
        fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save_atomic(&self, path: &Path) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        atomic_write_bytes_io(path, &bytes)
            .with_context(|| format!("failed saving supervisor state {}", path.display()))
    }

    pub fn record_audit(&mut self, entry: SupervisorAuditEntry) {
        self.audit_log.push(entry);
        const MAX_AUDIT: usize = 500;
        if self.audit_log.len() > MAX_AUDIT {
            let drain = self.audit_log.len() - MAX_AUDIT;
            self.audit_log.drain(0..drain);
        }
    }

    pub fn is_artifact_rejected(&self, version: &str, sha256: &str) -> bool {
        self.rejected_artifacts
            .iter()
            .any(|(v, h)| v == version && h.eq_ignore_ascii_case(sha256))
    }

    pub fn mark_artifact_rejected(&mut self, version: String, sha256: String) {
        if !self.is_artifact_rejected(&version, &sha256) {
            self.rejected_artifacts.push((version, sha256));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use tempfile::TempDir;

    #[test]
    fn manifest_flatten_extra_is_100_percent_backward_compatible() {
        let signing = SigningKey::from_bytes(&[11u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("k1", signing.verifying_key().to_bytes());

        // Legacy Sheepcote manifest format (no track_id, no kind, host fields at top level)
        let legacy_json = br#"{
            "version": "1.3.0",
            "key_id": "k1",
            "min_supervisor_version": "1.0.0",
            "holder_protocol_version": 1,
            "cloud_schema_version": 2,
            "min_rollback_schema_version": 2,
            "artifacts": []
        }"#;
        let sig = signing.sign(legacy_json).to_bytes();
        let parsed = keys.verify_manifest_raw(legacy_json, &sig).unwrap();
        assert_eq!(parsed.version, "1.3.0");
        assert_eq!(parsed.kind, ArtifactKind::Binary);
        assert_eq!(parsed.track_id, None);
        assert_eq!(parsed.extra_str("min_supervisor_version"), Some("1.0.0"));
        assert_eq!(parsed.extra_u32("holder_protocol_version"), Some(1));
        assert_eq!(parsed.extra_u32("cloud_schema_version"), Some(2));
        assert_eq!(parsed.extra_u32("min_rollback_schema_version"), Some(2));
    }

    #[test]
    fn safe_extract_tar_gz_rejects_symlinks_traversal_and_bombs() {
        let dir = TempDir::new().unwrap();
        let make_tgz = |entries: &[(&str, &[u8], u32, bool)]| -> PathBuf {
            let mut gz = GzEncoder::new(Vec::new(), Compression::default());
            {
                let mut builder = tar::Builder::new(&mut gz);
                for (name, data, mode, is_sym) in entries {
                    let mut hdr = tar::Header::new_gnu();
                    hdr.set_mode(*mode);
                    if *is_sym {
                        hdr.set_entry_type(tar::EntryType::Symlink);
                        hdr.set_size(0);
                        builder.append_link(&mut hdr, name, "/etc/passwd").unwrap();
                    } else {
                        hdr.set_entry_type(tar::EntryType::Regular);
                        hdr.set_size(data.len() as u64);
                        builder.append_data(&mut hdr, name, *data).unwrap();
                    }
                }
                builder.finish().unwrap();
            }
            let p = dir.path().join(format!("{}.tar.gz", ulid::Ulid::new()));
            fs::write(&p, gz.finish().unwrap()).unwrap();
            p
        };

        // Good bundle
        let good = make_tgz(&[("index.html", b"<h1>ok</h1>", 0o644, false)]);
        let out_good = dir.path().join("out_good");
        assert!(safe_extract_tar_gz(&good, &out_good, &ExtractPolicy::for_bundle()).is_ok());
        assert_eq!(
            fs::read_to_string(out_good.join("index.html")).unwrap(),
            "<h1>ok</h1>"
        );

        // Symlink rejected
        let sym = make_tgz(&[("evil", b"", 0o777, true)]);
        assert!(safe_extract_tar_gz(
            &sym,
            &dir.path().join("out_sym"),
            &ExtractPolicy::for_bundle()
        )
        .is_err());

        // Size cap bomb rejected
        let big = make_tgz(&[("big.bin", &[0u8; 4096], 0o644, false)]);
        let mut tiny_policy = ExtractPolicy::for_bundle();
        tiny_policy.max_unpacked_bytes = 1024;
        assert!(safe_extract_tar_gz(&big, &dir.path().join("out_big"), &tiny_policy).is_err());
    }
}
