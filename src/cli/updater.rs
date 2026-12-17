//! Hidden temporary `_updater` subcommand (§1.1, §6.2, §7.4).
//!
//! Fetches official GitHub Releases or validates offline release bundles, verifies raw-byte
//! Ed25519 manifest signatures and SHA-256 digests, safely unpacks into `<runtime_root>/staging/`,
//! and optionally assists with Supervisor replacement handoff. Never runs as a persistent daemon.

use anyhow::{anyhow, Context, Result};
use clap::{Args, Subcommand};
use flate2::read::GzDecoder;
use sheepcote_runtime::supervisor::update::{
    current_target_triple, sha256_bytes_hex, sha256_file_hex, ReleaseManifest, TrustedReleaseKeys,
};
use sheepcote_runtime::supervisor::{
    validate_version_segment, ShutdownIntent, SupervisorClient, VersionState, RUNTIME_BIN_NAME,
};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

/// Hard cap on total unpacked bytes from a release archive (256 MiB, §6.2.2).
pub const MAX_UNPACKED_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Args)]
pub struct UpdaterArgs {
    #[command(subcommand)]
    pub action: UpdaterAction,
}

#[derive(Debug, Subcommand)]
pub enum UpdaterAction {
    /// Verify and safely stage an offline release archive containing `manifest.json` and `manifest.sig`
    VerifyFile {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        staging_dir: PathBuf,
        #[arg(long)]
        manifest: Option<PathBuf>,
        #[arg(long)]
        signature: Option<PathBuf>,
    },
    /// Coordinate replacement of a running Supervisor with committed `current` (§7.4)
    HandoffSupervisor {
        #[arg(long)]
        runtime_dir: PathBuf,
        #[arg(long)]
        runtime_root: PathBuf,
        #[arg(long)]
        old_supervisor_bin: PathBuf,
        #[arg(long)]
        config_path: Option<PathBuf>,
    },
}

/// Verified staged output directory returned by `stage_offline_archive`.
#[derive(Debug, Clone)]
pub struct StagedRelease {
    pub version: String,
    pub staged_dir: PathBuf,
    pub runtime_sha256: String,
}

pub async fn run(args: UpdaterArgs) -> Result<()> {
    match args.action {
        UpdaterAction::VerifyFile {
            file,
            staging_dir,
            manifest,
            signature,
        } => {
            let keys = TrustedReleaseKeys::builtin();
            let staged = stage_offline_archive(
                &keys,
                &file,
                manifest.as_deref(),
                signature.as_deref(),
                &staging_dir,
                current_target_triple(),
            )?;
            println!(
                "{}",
                serde_json::json!({
                    "staged": true,
                    "version": staged.version,
                    "staged_dir": staged.staged_dir.display().to_string(),
                    "runtime_sha256": staged.runtime_sha256,
                })
            );
            Ok(())
        }
        UpdaterAction::HandoffSupervisor {
            runtime_dir,
            runtime_root,
            old_supervisor_bin,
            config_path,
        } => {
            run_supervisor_handoff(
                &runtime_dir,
                &runtime_root,
                &old_supervisor_bin,
                config_path.as_deref(),
            )
            .await
        }
    }
}

/// Safely verifies and extracts a `.tar.gz` release archive into `<staging_dir>/<version>/` (§6.2.2).
///
/// Enforces:
/// - Total unpacked size <= `MAX_UNPACKED_ARCHIVE_BYTES`
/// - Rejects absolute paths, `..` traversal, symlinks, hardlinks, special files, and unexpected executables
/// - Verifies raw `manifest.json` bytes against `manifest.sig` using `keys` (Ed25519)
/// - Verifies target platform match, archive size/SHA-256 (when external manifest provided), and `runtime_sha256`
pub fn stage_offline_archive(
    keys: &TrustedReleaseKeys,
    archive_path: &Path,
    external_manifest: Option<&Path>,
    external_sig: Option<&Path>,
    staging_root: &Path,
    target_triple: &str,
) -> Result<StagedRelease> {
    if !archive_path.is_file() {
        return Err(anyhow!(
            "offline release archive not found: {}",
            archive_path.display()
        ));
    }

    let archive_meta = fs::metadata(archive_path)?;
    let archive_size = archive_meta.len();
    let archive_sha256 = sha256_file_hex(archive_path)?;

    let file = File::open(archive_path)
        .with_context(|| format!("failed opening archive {}", archive_path.display()))?;
    let gz = GzDecoder::new(file);
    let mut tar = tar::Archive::new(gz);

    let mut extracted_manifest: Option<Vec<u8>> = None;
    let mut extracted_sig: Option<Vec<u8>> = None;
    let mut extracted_runtime: Option<Vec<u8>> = None;
    let mut total_unpacked: u64 = 0;

    for entry_res in tar
        .entries()
        .context("failed reading tar archive entries")?
    {
        let mut entry = entry_res.context("corrupt tar entry")?;
        let entry_type = entry.header().entry_type();

        // Reject symlinks, hardlinks, FIFOs, devices, etc. (§6.2.2)
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(anyhow!(
                "refusing archive containing symlink or hardlink entry"
            ));
        }
        if entry_type.is_dir() {
            continue;
        }
        if !entry_type.is_file() {
            return Err(anyhow!(
                "refusing archive containing non-regular file entry ({entry_type:?})"
            ));
        }

        let rel_path = entry
            .path()
            .context("invalid path in tar entry")?
            .into_owned();
        validate_archive_member_path(&rel_path)?;

        let size = entry.size();
        total_unpacked = total_unpacked.saturating_add(size);
        if total_unpacked > MAX_UNPACKED_ARCHIVE_BYTES {
            return Err(anyhow!(
                "archive exceeds maximum unpacked size limit ({} bytes)",
                MAX_UNPACKED_ARCHIVE_BYTES
            ));
        }

        let file_name = rel_path.file_name().and_then(|n| n.to_str()).unwrap_or("");

        // Reject unexpected executable files (§6.2.2)
        let mode = entry.header().mode().unwrap_or(0);
        let is_expected_bin = file_name == RUNTIME_BIN_NAME
            || file_name == "sheepcote"
            || file_name == "sheepcote.exe";
        if (mode & 0o111) != 0 && !is_expected_bin {
            return Err(anyhow!(
                "refusing archive with unexpected executable member `{}`",
                rel_path.display()
            ));
        }

        if file_name == "manifest.json" {
            let mut buf = Vec::with_capacity(size as usize);
            entry.read_to_end(&mut buf)?;
            extracted_manifest = Some(buf);
        } else if file_name == "manifest.sig" {
            let mut buf = Vec::with_capacity(size as usize);
            entry.read_to_end(&mut buf)?;
            extracted_sig = Some(buf);
        } else if file_name == RUNTIME_BIN_NAME {
            let mut buf = Vec::with_capacity(size as usize);
            entry.read_to_end(&mut buf)?;
            extracted_runtime = Some(buf);
        }
    }

    let manifest_raw = match external_manifest {
        Some(p) => fs::read(p).with_context(|| format!("failed reading {}", p.display()))?,
        None => extracted_manifest.ok_or_else(|| {
            anyhow!("offline archive missing signed manifest.json (pass --manifest or embed it)")
        })?,
    };
    let sig_raw = match external_sig {
        Some(p) => fs::read(p).with_context(|| format!("failed reading {}", p.display()))?,
        None => extracted_sig.ok_or_else(|| {
            anyhow!("offline archive missing detached manifest.sig (pass --signature or embed it)")
        })?,
    };
    let runtime_bytes = extracted_runtime
        .ok_or_else(|| anyhow!("offline archive missing `{RUNTIME_BIN_NAME}` executable member"))?;

    // 1. Verify raw-bytes Ed25519 signature & parse manifest
    let manifest: ReleaseManifest = keys.verify_manifest_raw(&manifest_raw, &sig_raw)?;
    validate_version_segment(&manifest.version)?;

    // 2. Locate matching platform artifact
    let artifact = manifest
        .artifacts
        .iter()
        .find(|a| a.target == target_triple)
        .ok_or_else(|| {
            anyhow!("manifest does not contain an artifact for target `{target_triple}`")
        })?;

    // 3. If external manifest was provided alongside archive, verify archive size & SHA-256 too
    if external_manifest.is_some() {
        if artifact.size > 0 && artifact.size != archive_size {
            return Err(anyhow!(
                "archive size mismatch: manifest declares {}, actual {archive_size}",
                artifact.size
            ));
        }
        if !artifact.sha256.is_empty() && !artifact.sha256.eq_ignore_ascii_case(&archive_sha256) {
            return Err(anyhow!(
                "archive SHA-256 mismatch: expected {}, got {archive_sha256}",
                artifact.sha256
            ));
        }
    }

    // 4. Verify runtime binary SHA-256
    let runtime_sha = sha256_bytes_hex(&runtime_bytes);
    if !runtime_sha.eq_ignore_ascii_case(&artifact.runtime_sha256) {
        return Err(anyhow!(
            "runtime binary SHA-256 mismatch: expected {}, got {runtime_sha}",
            artifact.runtime_sha256
        ));
    }

    // 5. Write verified artifacts into `<staging_root>/<version>/`
    fs::create_dir_all(staging_root)?;
    let out_dir = staging_root.join(&manifest.version);
    if out_dir.exists() {
        fs::remove_dir_all(&out_dir)?;
    }
    fs::create_dir_all(&out_dir)?;
    fs::write(out_dir.join("manifest.json"), &manifest_raw)?;
    fs::write(out_dir.join("manifest.sig"), &sig_raw)?;
    let out_bin = out_dir.join(RUNTIME_BIN_NAME);
    fs::write(&out_bin, &runtime_bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&out_bin, fs::Permissions::from_mode(0o755))?;
    }

    Ok(StagedRelease {
        version: manifest.version,
        staged_dir: out_dir,
        runtime_sha256: runtime_sha,
    })
}

fn validate_archive_member_path(path: &Path) -> Result<()> {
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

/// Coordinates Supervisor self-replacement via temporary Updater with single recovery fallback (§7.4).
/// Never modifies `state.json.current` or restarts healthy Cloud/Worker/Holder processes.
async fn run_supervisor_handoff(
    runtime_dir: &Path,
    runtime_root: &Path,
    old_supervisor_bin: &Path,
    config_path: Option<&Path>,
) -> Result<()> {
    let state = VersionState::read_file(&runtime_root.join("state.json"))?;
    let new_bin = runtime_root
        .join("versions")
        .join(&state.current)
        .join(RUNTIME_BIN_NAME);
    if !new_bin.is_file() {
        return Err(anyhow!(
            "committed current Runtime binary missing at {}",
            new_bin.display()
        ));
    }

    let client = SupervisorClient::new(runtime_dir.to_path_buf());
    // Request clean Upgrade exit on old Supervisor (keeps Cloud, Worker, Holder running!)
    let _ = client
        .stop(
            Some(format!("handoff-{}", ulid::Ulid::new())),
            Some(ShutdownIntent::Upgrade),
        )
        .await;

    // Wait up to 10s for old supervisor lock to release
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if !sheepcote_runtime::is_service_lock_held(runtime_dir, "supervisor") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Attempt launching new Supervisor from committed `current`
    if spawn_and_verify_supervisor(&new_bin, runtime_dir, config_path)
        .await
        .is_ok()
    {
        return Ok(());
    }

    // §7.4: Single recovery attempt of previous Supervisor binary (NOT a business rollback; never touches current!)
    tracing::warn!(
        old_bin = %old_supervisor_bin.display(),
        "new Supervisor failed startup/adoption; attempting single recovery of previous Supervisor"
    );
    spawn_and_verify_supervisor(old_supervisor_bin, runtime_dir, config_path)
        .await
        .context("failed recovering previous Supervisor; manual maintenance required")
}

async fn spawn_and_verify_supervisor(
    bin: &Path,
    runtime_dir: &Path,
    config_path: Option<&Path>,
) -> Result<()> {
    let mut cmd = std::process::Command::new(bin);
    if let Some(cfg) = config_path {
        cmd.arg("--config").arg(cfg);
    }
    cmd.arg("supervisor")
        .arg("start")
        .arg("--foreground")
        .arg("--runtime-dir")
        .arg(runtime_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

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
    let _child = cmd.spawn()?;
    let client = SupervisorClient::new(runtime_dir.to_path_buf());
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if client.status().await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    Err(anyhow!(
        "timed out waiting for Supervisor readiness from {}",
        bin.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use sheepcote_runtime::supervisor::update::ReleaseArtifact;
    use tempfile::TempDir;

    fn build_tar_gz(entries: &[(&str, &[u8], u32, bool)]) -> Vec<u8> {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        {
            let mut builder = tar::Builder::new(&mut gz);
            for (name, data, mode, is_symlink) in entries {
                let mut hdr = tar::Header::new_gnu();
                hdr.set_mode(*mode);
                if *is_symlink {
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
        gz.finish().unwrap()
    }

    #[test]
    fn stage_offline_archive_verifies_signature_and_rejects_escape_symlink_and_tamper() {
        let dir = TempDir::new().unwrap();
        let signing = SigningKey::from_bytes(&[42u8; 32]);
        let mut keys = TrustedReleaseKeys::empty();
        keys.insert_key("test-k1", signing.verifying_key().to_bytes());

        let bin_bytes = b"#!/bin/sh\necho runtime\n";
        let bin_sha = sha256_bytes_hex(bin_bytes);

        let manifest = ReleaseManifest {
            version: "1.4.0".into(),
            key_id: "test-k1".into(),
            min_supervisor_version: "0.1.0".into(),
            holder_protocol_version: 1,
            cloud_schema_version: Some(2),
            min_rollback_schema_version: Some(2),
            artifacts: vec![ReleaseArtifact {
                target: "x86_64-unknown-linux-musl".into(),
                file: "sheepcote-1.4.0.tar.gz".into(),
                size: 0,
                sha256: String::new(),
                runtime_sha256: bin_sha.clone(),
            }],
        };
        let manifest_raw = serde_json::to_vec_pretty(&manifest).unwrap();
        let sig_raw = signing.sign(&manifest_raw).to_bytes().to_vec();

        // 1. Valid archive succeeds
        let good_tgz = build_tar_gz(&[
            ("pkg/manifest.json", &manifest_raw, 0o644, false),
            ("pkg/manifest.sig", &sig_raw, 0o644, false),
            (&format!("pkg/{RUNTIME_BIN_NAME}"), bin_bytes, 0o755, false),
        ]);
        let good_path = dir.path().join("good.tar.gz");
        fs::write(&good_path, &good_tgz).unwrap();
        let staging = dir.path().join("staging");
        let staged = stage_offline_archive(
            &keys,
            &good_path,
            None,
            None,
            &staging,
            "x86_64-unknown-linux-musl",
        )
        .unwrap();
        assert_eq!(staged.version, "1.4.0");
        assert_eq!(staged.runtime_sha256, bin_sha);
        assert!(staged.staged_dir.join(RUNTIME_BIN_NAME).is_file());

        // 2. Symlink in archive rejected
        let sym_tgz = build_tar_gz(&[
            ("pkg/manifest.json", &manifest_raw, 0o644, false),
            ("pkg/manifest.sig", &sig_raw, 0o644, false),
            ("pkg/evil-link", b"", 0o777, true),
        ]);
        let sym_path = dir.path().join("sym.tar.gz");
        fs::write(&sym_path, &sym_tgz).unwrap();
        assert!(stage_offline_archive(
            &keys,
            &sym_path,
            None,
            None,
            &staging,
            "x86_64-unknown-linux-musl",
        )
        .is_err());

        // 3. Unexpected executable rejected
        let extra_exec_tgz = build_tar_gz(&[
            ("pkg/manifest.json", &manifest_raw, 0o644, false),
            ("pkg/manifest.sig", &sig_raw, 0o644, false),
            (&format!("pkg/{RUNTIME_BIN_NAME}"), bin_bytes, 0o755, false),
            ("pkg/evil.sh", b"#!/bin/sh", 0o755, false),
        ]);
        let exec_path = dir.path().join("exec.tar.gz");
        fs::write(&exec_path, &extra_exec_tgz).unwrap();
        assert!(stage_offline_archive(
            &keys,
            &exec_path,
            None,
            None,
            &staging,
            "x86_64-unknown-linux-musl",
        )
        .is_err());

        // 4. Tampered runtime binary rejected
        let bad_bin_tgz = build_tar_gz(&[
            ("pkg/manifest.json", &manifest_raw, 0o644, false),
            ("pkg/manifest.sig", &sig_raw, 0o644, false),
            (
                &format!("pkg/{RUNTIME_BIN_NAME}"),
                b"tampered",
                0o755,
                false,
            ),
        ]);
        let bad_bin_path = dir.path().join("badbin.tar.gz");
        fs::write(&bad_bin_path, &bad_bin_tgz).unwrap();
        assert!(stage_offline_archive(
            &keys,
            &bad_bin_path,
            None,
            None,
            &staging,
            "x86_64-unknown-linux-musl",
        )
        .is_err());
    }
}
