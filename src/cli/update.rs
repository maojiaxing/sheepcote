//! `sheepcote update [--check | --version <ver> | --file <path> | status | rollback]` CLI (§3.1, §6–§7).

use crate::cli::config::active_standard_paths;
use crate::cli::updater::stage_offline_archive;
use anyhow::{anyhow, Result};
use clap::{Args, Subcommand};
use sheepcote_runtime::supervisor::update::{current_target_triple, TrustedReleaseKeys};
use sheepcote_runtime::supervisor::{SupervisorClient, UpdateStartParams};
use std::path::{Path, PathBuf};

#[derive(Debug, Args)]
pub struct UpdateArgs {
    /// Check for available updates without installing
    #[arg(long)]
    pub check: bool,
    /// Specific release version to install (must be staged or fetched)
    #[arg(long)]
    pub version: Option<String>,
    /// Offline release archive containing signed `manifest.json` + `manifest.sig`
    #[arg(long)]
    pub file: Option<PathBuf>,
    /// Optional external `manifest.json` paired with `--file`
    #[arg(long)]
    pub manifest: Option<PathBuf>,
    /// Optional external `manifest.sig` paired with `--file`
    #[arg(long)]
    pub signature: Option<PathBuf>,
    #[arg(long, hide = true)]
    pub runtime_dir: Option<PathBuf>,
    #[command(subcommand)]
    pub subcommand: Option<UpdateSubcommand>,
}

#[derive(Debug, Subcommand)]
pub enum UpdateSubcommand {
    /// Query current update transaction and available version status
    Status,
    /// Roll back committed `current` to `previous` using the full drain/observe/commit transaction
    Rollback,
}

pub async fn run(_config_path: Option<&Path>, args: UpdateArgs) -> Result<()> {
    let mut paths = active_standard_paths()?;
    if let Some(rdir) = args.runtime_dir {
        paths.runtime_dir = rdir;
    }
    let client = SupervisorClient::new(paths.runtime_dir.clone());

    if let Some(sub) = args.subcommand {
        match sub {
            UpdateSubcommand::Status => {
                let st = client.update_status().await?;
                println!("{}", serde_json::to_string_pretty(&st)?);
                return Ok(());
            }
            UpdateSubcommand::Rollback => {
                let op_id = format!("op-{}", ulid::Ulid::new());
                let res = client.update_rollback(Some(op_id)).await?;
                println!("{}", serde_json::to_string_pretty(&res)?);
                return Ok(());
            }
        }
    }

    if args.check {
        let op_id = format!("op-{}", ulid::Ulid::new());
        let res = client.update_check(Some(op_id)).await?;
        println!("{}", serde_json::to_string_pretty(&res)?);
        return Ok(());
    }

    if let Some(ref archive_path) = args.file {
        let keys = TrustedReleaseKeys::builtin();
        let staged = stage_offline_archive(
            &keys,
            archive_path,
            args.manifest.as_deref(),
            args.signature.as_deref(),
            &paths.staging_dir(),
            current_target_triple(),
        )?;
        let op_id = format!("op-{}", ulid::Ulid::new());
        let res = client
            .update_start(&UpdateStartParams {
                operation_id: Some(op_id),
                version: Some(staged.version),
                staged_dir: Some(staged.staged_dir.display().to_string()),
                manifest_path: None,
                signature_path: None,
            })
            .await?;
        println!("{}", serde_json::to_string_pretty(&res)?);
        return Ok(());
    }

    if let Some(ver) = args.version {
        let op_id = format!("op-{}", ulid::Ulid::new());
        let res = client
            .update_start(&UpdateStartParams {
                operation_id: Some(op_id),
                version: Some(ver),
                staged_dir: None,
                manifest_path: None,
                signature_path: None,
            })
            .await?;
        println!("{}", serde_json::to_string_pretty(&res)?);
        return Ok(());
    }

    Err(anyhow!(
        "specify `--check`, `--file <archive>`, `--version <ver>`, `status`, or `rollback`"
    ))
}
