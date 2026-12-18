//! Release manifest Ed25519 verification, staging-to-versions atomic promotion,
//! `update.json` transaction persistence, crash recovery planning, version pruning,
//! and maintenance window scheduling (§6, §7).

use crate::runtime_record::{atomic_write_bytes, sync_dir};
use crate::supervisor::{
    validate_version_segment, StandardPaths, UpdatePhase, VersionState, RUNTIME_BIN_NAME,
};
use anyhow::{anyhow, Context, Result};
use base64::Engine;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sheepcote_core::config::{UpdateConfig, UpdateMode};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};

/// Current supported Holder wire protocol version (`HolderProtocol v1`).
pub const SUPPORTED_HOLDER_PROTOCOL_VERSION: u32 = 1;

/// Current Cloud redb schema version known by this Runtime binary.
pub const CURRENT_CLOUD_SCHEMA_VERSION: u32 = 2;

/// Sheepcote-specific `sheepcote_supervisor::update::UpdateHook` adapter validating
/// `min_supervisor_version`, `holder_protocol_version`, `cloud_schema_version`, and
/// `min_rollback_schema_version` from `ReleaseManifest::extra` (ID-3).
#[derive(Debug, Clone)]
pub struct SheepcoteUpdateHook {
    pub running_holder_protocol: Option<u32>,
    pub existing_cloud_schema_version: Option<u32>,
    pub current_binary_max_schema: u32,
}

impl Default for SheepcoteUpdateHook {
    fn default() -> Self {
        Self {
            running_holder_protocol: None,
            existing_cloud_schema_version: None,
            current_binary_max_schema: CURRENT_CLOUD_SCHEMA_VERSION,
        }
    }
}

impl sheepcote_supervisor::update::UpdateHook for SheepcoteUpdateHook {
    fn preflight(
        &self,
        input: &sheepcote_supervisor::update::PreflightInput<'_>,
    ) -> sheepcote_supervisor::update::PreflightDecision {
        use sheepcote_supervisor::update::PreflightDecision;

        if let Some(min_sup) = input.manifest.extra_str("min_supervisor_version") {
            if compare_version_numeric(input.running_supervisor_version, min_sup)
                == std::cmp::Ordering::Less
            {
                return PreflightDecision::Reject {
                    reason: format!(
                        "running Supervisor ({}) is older than min_supervisor_version ({min_sup})",
                        input.running_supervisor_version
                    ),
                };
            }
        }

        if let (Some(running_holder), Some(req_holder)) = (
            self.running_holder_protocol,
            input.manifest.extra_u32("holder_protocol_version"),
        ) {
            if running_holder != req_holder {
                return PreflightDecision::Defer {
                    reason: format!(
                        "running Holder uses protocol v{running_holder}, candidate requires v{req_holder}"
                    ),
                };
            }
        }

        let candidate_schema = input
            .manifest
            .extra_u32("cloud_schema_version")
            .unwrap_or(self.current_binary_max_schema);
        let min_rollback_schema = input
            .manifest
            .extra_u32("min_rollback_schema_version")
            .unwrap_or(candidate_schema);
        if let Some(existing_schema) = self.existing_cloud_schema_version {
            if candidate_schema > existing_schema
                && min_rollback_schema > self.current_binary_max_schema
            {
                return PreflightDecision::Reject {
                    reason: format!(
                        "candidate requires irreversible Cloud schema upgrade (v{existing_schema} -> v{candidate_schema}, rollback requires >= v{min_rollback_schema} > current binary v{})",
                        self.current_binary_max_schema
                    ),
                };
            }
        }

        PreflightDecision::Allow {
            data_rollback_safe: min_rollback_schema <= self.current_binary_max_schema,
        }
    }
}

/// Release artifact entry inside `manifest.json` (§6.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseArtifact {
    pub target: String,
    pub file: String,
    pub size: u64,
    pub sha256: String,
    pub runtime_sha256: String,
}

/// Signed release manifest (`manifest.json`, §6.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseManifest {
    pub version: String,
    pub key_id: String,
    pub min_supervisor_version: String,
    pub holder_protocol_version: u32,
    /// Optional schema version introduced/required by this release's Cloud.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_schema_version: Option<u32>,
    /// Optional minimum Cloud binary schema version that can safely read writes from this release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rollback_schema_version: Option<u32>,
    pub artifacts: Vec<ReleaseArtifact>,
}

/// Registry of trusted Ed25519 release signing public keys keyed by `key_id` (§6.2.1).
///
/// Key rotation ships a trusted release containing the new `key_id` before switching signing keys.
/// Unknown `key_id` entries are always rejected.
#[derive(Debug, Clone)]
pub struct TrustedReleaseKeys {
    keys: BTreeMap<String, [u8; 32]>,
}

impl Default for TrustedReleaseKeys {
    fn default() -> Self {
        Self::builtin()
    }
}

impl TrustedReleaseKeys {
    /// Returns the built-in trusted release verification keys compiled into the binary.
    pub fn builtin() -> Self {
        let mut keys = BTreeMap::new();
        // Placeholder official release key slot `release-01` (replace with production Ed25519 pubkey
        // bytes before cutting signed public releases; private key NEVER enters the repository).
        // Encoded hex/bytes for deterministic built-in presence:
        keys.insert(
            "release-01".to_string(),
            [
                0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64,
                0x07, 0x3a, 0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68,
                0xf7, 0x07, 0x51, 0x1a,
            ],
        );
        Self { keys }
    }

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

    /// Verifies the detached Ed25519 `signature_bytes` against the **exact raw bytes** of
    /// `manifest_raw` (§6.2.1: never re-serializes before verifying).
    ///
    /// Accepts either raw 64-byte binary signature or ASCII hex / base64 encoded 64-byte signature.
    pub fn verify_manifest_raw(
        &self,
        manifest_raw: &[u8],
        signature_raw: &[u8],
    ) -> Result<ReleaseManifest> {
        let manifest: ReleaseManifest =
            serde_json::from_slice(manifest_raw).context("failed parsing release manifest.json")?;
        validate_version_segment(&manifest.version)?;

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
    let mut f = std::fs::File::open(path)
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

/// Outcome of Supervisor's independent candidate verification (§6.2.3 - §6.2.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CandidatePreflight {
    /// Verified and safe to proceed with drain/switch.
    Ready {
        version: String,
        runtime_sha256: String,
        data_rollback_safe: bool,
    },
    /// Temporarily deferred (e.g., running Holder protocol version has no intersection with candidate).
    Deferred { reason: String },
    /// Permanently rejected (invalid signature, unknown key, wrong platform, digest mismatch,
    /// supervisor too old, incompatible irreversible storage migration).
    Rejected { reason: String },
}

/// Context passed into Supervisor's independent candidate preflight verification.
#[derive(Debug, Clone)]
pub struct PreflightContext<'a> {
    pub running_supervisor_version: &'a str,
    pub committed_current_version: &'a str,
    pub running_holder_protocol: Option<u32>,
    pub target_triple: &'a str,
    pub existing_cloud_schema_version: Option<u32>,
    pub current_binary_max_schema: u32,
}

/// Independently verifies `manifest.json` + `manifest.sig` + staged Runtime binary SHA-256
/// and checks Supervisor, Holder, and storage compatibility (§6.2.3 - §6.2.5, §7.2).
pub fn verify_staged_candidate(
    keys: &TrustedReleaseKeys,
    manifest_raw: &[u8],
    signature_raw: &[u8],
    staged_runtime_bin: &Path,
    ctx: &PreflightContext<'_>,
) -> CandidatePreflight {
    let manifest = match keys.verify_manifest_raw(manifest_raw, signature_raw) {
        Ok(m) => m,
        Err(e) => {
            return CandidatePreflight::Rejected {
                reason: format!("manifest verification failed: {e}"),
            };
        }
    };

    // 1. Check min_supervisor_version against running Supervisor (§6.2.5)
    if compare_version_numeric(
        ctx.running_supervisor_version,
        &manifest.min_supervisor_version,
    ) == std::cmp::Ordering::Less
    {
        if compare_version_numeric(
            ctx.committed_current_version,
            &manifest.min_supervisor_version,
        ) != std::cmp::Ordering::Less
        {
            return CandidatePreflight::Rejected {
                reason: format!(
                    "running Supervisor ({}) is older than min_supervisor_version ({}), \
                     but committed current ({}) satisfies it; run `sheepcote supervisor restart` first",
                    ctx.running_supervisor_version,
                    manifest.min_supervisor_version,
                    ctx.committed_current_version
                ),
            };
        }
        return CandidatePreflight::Rejected {
            reason: format!(
                "running Supervisor ({}) is older than min_supervisor_version ({}); \
                 upgrade through a supported intermediate version or installer",
                ctx.running_supervisor_version, manifest.min_supervisor_version
            ),
        };
    }

    // 2. Check compatibility with any currently running Holder (§6.2.5, §6.1)
    if let Some(running_holder_proto) = ctx.running_holder_protocol {
        if running_holder_proto != manifest.holder_protocol_version {
            return CandidatePreflight::Deferred {
                reason: format!(
                    "running Holder uses protocol v{running_holder_proto}, candidate requires v{}; \
                     deferring update until running Holder exits naturally",
                    manifest.holder_protocol_version
                ),
            };
        }
    }

    // 3. Locate artifact matching current platform/arch (also allow linux-gnu/musl match if exact target present)
    let artifact = match manifest
        .artifacts
        .iter()
        .find(|a| a.target == ctx.target_triple)
    {
        Some(a) => a,
        None => {
            return CandidatePreflight::Rejected {
                reason: format!(
                    "manifest does not contain an artifact for platform target `{}`",
                    ctx.target_triple
                ),
            };
        }
    };

    // 4. Verify staged runtime binary exists, is a regular file, and matches manifest runtime_sha256
    let meta = match std::fs::symlink_metadata(staged_runtime_bin) {
        Ok(m) => m,
        Err(e) => {
            return CandidatePreflight::Rejected {
                reason: format!(
                    "staged runtime binary missing at {}: {e}",
                    staged_runtime_bin.display()
                ),
            };
        }
    };
    if !meta.file_type().is_file() {
        return CandidatePreflight::Rejected {
            reason: format!(
                "staged runtime path {} is not a regular file",
                staged_runtime_bin.display()
            ),
        };
    }
    let actual_sha = match sha256_file_hex(staged_runtime_bin) {
        Ok(s) => s,
        Err(e) => {
            return CandidatePreflight::Rejected {
                reason: format!("failed hashing staged runtime binary: {e}"),
            };
        }
    };
    if !actual_sha.eq_ignore_ascii_case(&artifact.runtime_sha256) {
        return CandidatePreflight::Rejected {
            reason: format!(
                "staged runtime SHA-256 mismatch: expected {}, got {actual_sha}",
                artifact.runtime_sha256
            ),
        };
    }

    // 5. Read-only storage schema & rollback compatibility check (§7.2)
    let candidate_schema = manifest
        .cloud_schema_version
        .unwrap_or(ctx.current_binary_max_schema);
    let min_rollback_schema = manifest
        .min_rollback_schema_version
        .unwrap_or(candidate_schema);
    if let Some(existing_schema) = ctx.existing_cloud_schema_version {
        if candidate_schema > existing_schema && min_rollback_schema > ctx.current_binary_max_schema
        {
            return CandidatePreflight::Rejected {
                reason: format!(
                    "candidate requires irreversible Cloud schema upgrade (v{existing_schema} -> v{candidate_schema}, \
                     rollback requires >= v{min_rollback_schema} > current binary v{}); \
                     perform explicit maintenance backup and manual upgrade",
                    ctx.current_binary_max_schema
                ),
            };
        }
    }
    let data_rollback_safe = min_rollback_schema <= ctx.current_binary_max_schema;

    CandidatePreflight::Ready {
        version: manifest.version,
        runtime_sha256: actual_sha,
        data_rollback_safe,
    }
}

/// Atomically promotes a verified staged Runtime binary from `staging/` into immutable
/// `<runtime_root>/versions/<version>/sheepcote-runtime` (§6.2.4).
///
/// Refuses to overwrite an existing version directory if its binary SHA-256 differs!
pub fn promote_staged_to_versions(
    paths: &StandardPaths,
    version: &str,
    staged_runtime_bin: &Path,
    expected_sha256: &str,
) -> Result<PathBuf> {
    validate_version_segment(version)?;
    let target_dir = paths.versions_dir().join(version);
    let target_bin = target_dir.join(RUNTIME_BIN_NAME);

    if target_bin.exists() {
        let existing_sha = sha256_file_hex(&target_bin)?;
        if existing_sha.eq_ignore_ascii_case(expected_sha256) {
            return Ok(target_bin);
        }
        return Err(anyhow!(
            "refusing to overwrite immutable version `{version}`: existing sha256 {existing_sha} != candidate {expected_sha256}"
        ));
    }

    std::fs::create_dir_all(paths.versions_dir())?;
    std::fs::create_dir_all(paths.staging_dir())?;

    // Prepare sibling directory in staging/ on the same filesystem, copy & verify, then atomic rename
    let stage_tmp_dir = paths
        .staging_dir()
        .join(format!("promote-{version}-{}", ulid::Ulid::new()));
    std::fs::create_dir_all(&stage_tmp_dir)?;
    let stage_bin = stage_tmp_dir.join(RUNTIME_BIN_NAME);
    std::fs::copy(staged_runtime_bin, &stage_bin).with_context(|| {
        format!(
            "failed staging runtime binary from {} to {}",
            staged_runtime_bin.display(),
            stage_bin.display()
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&stage_bin, std::fs::Permissions::from_mode(0o755))?;
    }
    let staged_sha = sha256_file_hex(&stage_bin)?;
    if !staged_sha.eq_ignore_ascii_case(expected_sha256) {
        let _ = std::fs::remove_dir_all(&stage_tmp_dir);
        return Err(anyhow!(
            "post-copy SHA-256 verification failed for version `{version}`"
        ));
    }
    sync_dir(&stage_tmp_dir);

    if let Err(e) = std::fs::rename(&stage_tmp_dir, &target_dir) {
        let _ = std::fs::remove_dir_all(&stage_tmp_dir);
        // Check if another concurrent path already materialized the exact same digest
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
    sync_dir(&paths.versions_dir());
    Ok(target_bin)
}

/// Persistent update transaction journal stored at `<supervisor_state_dir>/update.json` (§7.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateTransaction {
    pub operation_id: String,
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
    /// Services that were running when drain began.
    #[serde(default)]
    pub drained_services: Vec<String>,
    /// Services already stopped during the `stopping` phase.
    #[serde(default)]
    pub stopped_services: Vec<String>,
    /// Candidate generations launched during `starting` / `observing`.
    #[serde(default)]
    pub candidate_generations: BTreeMap<String, String>,
    /// Rollback generations already restored during `rolling_back`.
    #[serde(default)]
    pub restored_services: Vec<String>,
    /// Services disabled during this update and therefore not runtime-verified.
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
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed reading update transaction {}", path.display()))?;
        let tx: Self = serde_json::from_str(&raw)
            .with_context(|| format!("corrupt update transaction {}", path.display()))?;
        Ok(Some(tx))
    }

    pub fn write_atomic(&self, path: &Path) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        atomic_write_bytes(path, &bytes)
    }

    pub fn remove_file(path: &Path) -> Result<()> {
        if path.exists() {
            std::fs::remove_file(path)?;
            if let Some(p) = path.parent() {
                sync_dir(p);
            }
        }
        Ok(())
    }
}

/// Action determined by Supervisor on startup when an existing `update.json` is found (§7.3 table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    /// Clean incomplete staging and clear transaction without touching `current`.
    AbortPreparing,
    /// Resume any drained old services and clear transaction without switching.
    ResumeAndCancelDraining,
    /// Inventory stopped/alive processes and safely restore `from` version.
    RestoreFromStopping,
    /// Uncommitted candidate in `starting`/`observing`: safely roll back to `from` (or enter `recovery_required` if data unsafe).
    RollbackUncommitted,
    /// `committing`: `state.json.current == to` and binary digest verified -> finish commit cleanup.
    FinalizeCommit,
    /// Continue an in-progress single rollback without repeating already-restored services.
    ContinueRollback,
    /// Terminal `completed`/`rolled_back`: record result and remove active transaction file.
    CleanupTerminal,
    /// Manual recovery required; block automatic DB opening or version changes.
    EnterRecoveryRequired { reason: String },
}

/// Plans crash/power-loss recovery according to §7.3 recovery table using persisted `update.json`
/// and real `state.json` (never trusting stale records blindly).
pub fn plan_crash_recovery(
    tx: &UpdateTransaction,
    state: &VersionState,
    paths: &StandardPaths,
) -> RecoveryAction {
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
                // Verify target binary digest matches recorded artifact_sha256 before finalizing!
                let bin_ok = paths
                    .version_binary_path(&tx.to)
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

/// Prunes unreferenced old Runtime version directories under `<runtime_root>/versions/` (§7.1.7).
///
/// Always retains:
/// - `state.current`
/// - `state.previous`
/// - every version in `referenced_versions` (running Supervisor, Holder, Cloud, Worker, active tx).
///
/// Never touches business data.
pub fn prune_unreferenced_versions(
    paths: &StandardPaths,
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

    let versions_dir = paths.versions_dir();
    if !versions_dir.is_dir() {
        return Ok(Vec::new());
    }

    let mut pruned = Vec::new();
    for entry in std::fs::read_dir(&versions_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if keep.contains(&name) {
            continue;
        }
        let path = entry.path();
        if path.is_dir() && std::fs::remove_dir_all(&path).is_ok() {
            pruned.push(name);
        }
    }
    Ok(pruned)
}

/// Evaluates whether a scheduled background update check is due (§6.1).
pub fn is_scheduled_check_due(
    cfg: &UpdateConfig,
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

/// Evaluates whether automatic installation is permitted at local `(hour, minute)` (§6.1).
pub fn can_auto_install_now(cfg: &UpdateConfig, local_hour: u32, local_minute: u32) -> bool {
    if cfg.mode != UpdateMode::Auto {
        return false;
    }
    match cfg.parsed_maintenance_window() {
        Ok(Some(window)) => window.contains_hm(local_hour, local_minute),
        Ok(None) => true,
        Err(_) => false,
    }
}

/// Returns current local `(hour, minute)` for maintenance window evaluation.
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
    // UTC fallback on non-Unix or if localtime_r fails
    let secs = crate::runtime_record::now_unix_ms() / 1000;
    let day_secs = (secs % 86_400) as u32;
    (day_secs / 3600, (day_secs % 3600) / 60)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use tempfile::TempDir;

    fn make_signed_manifest(
        signing_key: &SigningKey,
        manifest: &ReleaseManifest,
    ) -> (Vec<u8>, Vec<u8>) {
        let raw = serde_json::to_vec_pretty(manifest).unwrap();
        let sig = signing_key.sign(&raw);
        (raw, sig.to_bytes().to_vec())
    }

    #[test]
    fn ed25519_raw_bytes_verification_rejects_tampering_and_unknown_key() {
        let signing = SigningKey::from_bytes(&[7u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("test-01", signing.verifying_key().to_bytes());

        let manifest = ReleaseManifest {
            version: "1.3.0".into(),
            key_id: "test-01".into(),
            min_supervisor_version: "1.0.0".into(),
            holder_protocol_version: 1,
            cloud_schema_version: Some(2),
            min_rollback_schema_version: Some(2),
            artifacts: vec![],
        };
        let (raw, sig) = make_signed_manifest(&signing, &manifest);

        // Valid raw bytes pass
        let parsed = keys.verify_manifest_raw(&raw, &sig).unwrap();
        assert_eq!(parsed.version, "1.3.0");

        // Hex-encoded signature also passes
        let sig_hex = hex::encode(&sig);
        assert!(keys.verify_manifest_raw(&raw, sig_hex.as_bytes()).is_ok());

        // Single-byte tamper in whitespace or field MUST fail (raw-byte signing)
        let mut tampered = raw.clone();
        tampered.push(b' ');
        assert!(keys.verify_manifest_raw(&tampered, &sig).is_err());

        // Unknown key_id MUST fail
        let mut bad_key_manifest = manifest.clone();
        bad_key_manifest.key_id = "unknown-99".into();
        let (bad_raw, bad_sig) = make_signed_manifest(&signing, &bad_key_manifest);
        assert!(keys.verify_manifest_raw(&bad_raw, &bad_sig).is_err());
    }

    #[test]
    fn preflight_checks_supervisor_version_holder_protocol_sha256_and_schema() {
        let dir = TempDir::new().unwrap();
        let bin = dir.path().join(RUNTIME_BIN_NAME);
        std::fs::write(&bin, b"fake-runtime-binary").unwrap();
        let bin_sha = sha256_file_hex(&bin).unwrap();

        let signing = SigningKey::from_bytes(&[11u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("k1", signing.verifying_key().to_bytes());

        let mut manifest = ReleaseManifest {
            version: "1.3.0".into(),
            key_id: "k1".into(),
            min_supervisor_version: "1.2.0".into(),
            holder_protocol_version: 1,
            cloud_schema_version: Some(2),
            min_rollback_schema_version: Some(2),
            artifacts: vec![ReleaseArtifact {
                target: "x86_64-unknown-linux-musl".into(),
                file: "sheepcote.tar.gz".into(),
                size: 100,
                sha256: "00".repeat(32),
                runtime_sha256: bin_sha.clone(),
            }],
        };
        let (raw, sig) = make_signed_manifest(&signing, &manifest);

        let base_ctx = PreflightContext {
            running_supervisor_version: "1.2.0",
            committed_current_version: "1.2.0",
            running_holder_protocol: Some(1),
            target_triple: "x86_64-unknown-linux-musl",
            existing_cloud_schema_version: Some(2),
            current_binary_max_schema: 2,
        };
        assert_eq!(
            verify_staged_candidate(&keys, &raw, &sig, &bin, &base_ctx),
            CandidatePreflight::Ready {
                version: "1.3.0".into(),
                runtime_sha256: bin_sha.clone(),
                data_rollback_safe: true
            }
        );

        // Old running supervisor when committed current already meets requirement -> hint supervisor restart
        let old_sup_ctx = PreflightContext {
            running_supervisor_version: "1.0.0",
            committed_current_version: "1.2.0",
            ..base_ctx
        };
        match verify_staged_candidate(&keys, &raw, &sig, &bin, &old_sup_ctx) {
            CandidatePreflight::Rejected { reason } => {
                assert!(reason.contains("sheepcote supervisor restart"));
            }
            other => panic!("expected rejected with restart hint, got {other:?}"),
        }

        // Incompatible running holder -> Deferred (not Rejected)
        let holder_ctx = PreflightContext {
            running_holder_protocol: Some(2),
            ..base_ctx
        };
        assert!(matches!(
            verify_staged_candidate(&keys, &raw, &sig, &bin, &holder_ctx),
            CandidatePreflight::Deferred { .. }
        ));

        // Wrong platform -> Rejected
        let wrong_target = PreflightContext {
            target_triple: "aarch64-apple-darwin",
            ..base_ctx
        };
        assert!(matches!(
            verify_staged_candidate(&keys, &raw, &sig, &bin, &wrong_target),
            CandidatePreflight::Rejected { .. }
        ));

        // Irreversible schema upgrade -> Rejected
        manifest.cloud_schema_version = Some(3);
        manifest.min_rollback_schema_version = Some(3);
        let (raw3, sig3) = make_signed_manifest(&signing, &manifest);
        assert!(matches!(
            verify_staged_candidate(&keys, &raw3, &sig3, &bin, &base_ctx),
            CandidatePreflight::Rejected { .. }
        ));
    }

    #[test]
    fn promote_immutable_and_prune_keeps_referenced_versions() {
        let dir = TempDir::new().unwrap();
        let paths =
            StandardPaths::for_custom_root(dir.path(), crate::supervisor::InstallMode::User);
        let staged1 = dir.path().join("staged1");
        std::fs::write(&staged1, b"v1.3.0-bin").unwrap();
        let sha1 = sha256_file_hex(&staged1).unwrap();

        let promoted = promote_staged_to_versions(&paths, "1.3.0", &staged1, &sha1).unwrap();
        assert!(promoted.exists());

        // Same version with different digest MUST be refused
        let staged_bad = dir.path().join("staged_bad");
        std::fs::write(&staged_bad, b"v1.3.0-tampered").unwrap();
        let sha_bad = sha256_file_hex(&staged_bad).unwrap();
        assert!(promote_staged_to_versions(&paths, "1.3.0", &staged_bad, &sha_bad).is_err());

        // Create older versions 1.0.0 (unreferenced), 1.1.0 (referenced by old Holder), 1.2.0 (previous)
        for v in ["1.0.0", "1.1.0", "1.2.0"] {
            let d = paths.versions_dir().join(v);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join(RUNTIME_BIN_NAME), b"old").unwrap();
        }
        let state = VersionState {
            current: "1.3.0".into(),
            previous: Some("1.2.0".into()),
        };
        let mut refs = BTreeSet::new();
        refs.insert("1.1.0".into());
        let pruned = prune_unreferenced_versions(&paths, &state, &refs).unwrap();
        assert_eq!(pruned, vec!["1.0.0".to_string()]);
        assert!(paths.versions_dir().join("1.1.0").exists());
        assert!(paths.versions_dir().join("1.2.0").exists());
        assert!(paths.versions_dir().join("1.3.0").exists());
    }

    #[test]
    fn crash_recovery_covers_all_transaction_phases() {
        let dir = TempDir::new().unwrap();
        let paths =
            StandardPaths::for_custom_root(dir.path(), crate::supervisor::InstallMode::User);
        let to_dir = paths.versions_dir().join("1.3.0");
        std::fs::create_dir_all(&to_dir).unwrap();
        let to_bin = to_dir.join(RUNTIME_BIN_NAME);
        std::fs::write(&to_bin, b"candidate-1.3.0").unwrap();
        let to_sha = sha256_file_hex(&to_bin).unwrap();

        let state_from = VersionState {
            current: "1.2.0".into(),
            previous: None,
        };
        let state_to = VersionState {
            current: "1.3.0".into(),
            previous: Some("1.2.0".into()),
        };

        let make_tx = |phase: UpdatePhase, safe: bool| UpdateTransaction {
            operation_id: "op-1".into(),
            from: "1.2.0".into(),
            to: "1.3.0".into(),
            phase,
            artifact_sha256: to_sha.clone(),
            started_at_ms: 1000,
            config_digest: "abc".into(),
            rollback_attempted: false,
            data_rollback_safe: safe,
            drained_services: vec![],
            stopped_services: vec![],
            candidate_generations: BTreeMap::new(),
            restored_services: vec![],
            unverified_services: vec![],
            last_error: None,
        };

        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Preparing, true), &state_from, &paths),
            RecoveryAction::AbortPreparing
        );
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Draining, true), &state_from, &paths),
            RecoveryAction::ResumeAndCancelDraining
        );
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Stopping, true), &state_from, &paths),
            RecoveryAction::RestoreFromStopping
        );
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Observing, true), &state_from, &paths),
            RecoveryAction::RollbackUncommitted
        );
        assert!(matches!(
            plan_crash_recovery(&make_tx(UpdatePhase::Observing, false), &state_from, &paths),
            RecoveryAction::EnterRecoveryRequired { .. }
        ));
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Committing, true), &state_to, &paths),
            RecoveryAction::FinalizeCommit
        );
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Committing, true), &state_from, &paths),
            RecoveryAction::RollbackUncommitted
        );
        assert_eq!(
            plan_crash_recovery(
                &make_tx(UpdatePhase::RollingBack, true),
                &state_from,
                &paths
            ),
            RecoveryAction::ContinueRollback
        );
        assert_eq!(
            plan_crash_recovery(&make_tx(UpdatePhase::Completed, true), &state_to, &paths),
            RecoveryAction::CleanupTerminal
        );
        assert!(matches!(
            plan_crash_recovery(
                &make_tx(UpdatePhase::RecoveryRequired, true),
                &state_from,
                &paths
            ),
            RecoveryAction::EnterRecoveryRequired { .. }
        ));
    }

    #[test]
    fn scheduled_check_and_cross_midnight_window() {
        let mut cfg = UpdateConfig::default();
        assert_eq!(cfg.mode, UpdateMode::Notify);
        assert!(is_scheduled_check_due(&cfg, None, 100_000));
        assert!(!is_scheduled_check_due(
            &cfg,
            Some(100_000),
            100_000 + 3_600_000
        ));
        assert!(is_scheduled_check_due(
            &cfg,
            Some(100_000),
            100_000 + 24 * 3_600_000
        ));
        assert!(!can_auto_install_now(&cfg, 3, 0));

        cfg.mode = UpdateMode::Manual;
        assert!(!is_scheduled_check_due(&cfg, None, 100_000));

        cfg.mode = UpdateMode::Auto;
        cfg.maintenance_window = Some("23:00-05:00".into());
        assert!(can_auto_install_now(&cfg, 23, 30));
        assert!(can_auto_install_now(&cfg, 2, 15));
        assert!(!can_auto_install_now(&cfg, 12, 0));
    }
}
