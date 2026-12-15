//! `sheepcote principal add/rotate/revoke/list` and `sheepcote token create`.
//!
//! Defaults to online calls over `LocalIpc` (`system.principal_*` / `system.token_create`).
//! Direct offline `redb` writes require explicit `--offline --db-path <file>`.

use crate::cli::config::load_config;
use crate::cli::connect::call_local_ipc_once;
use anyhow::{anyhow, Result};
use clap::{Args, Subcommand};
use serde_json::json;
use sheepcote_proto::methods::{NamespaceAccess, PrincipalRecord, TokenMode};
use sheepcote_storage::{sha256_hex, StorageCommand, StorageHandle};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Args)]
pub struct PrincipalArgs {
    /// Override Cloud state directory for online LocalIpc calls
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    /// Explicitly operate offline on a stopped Cloud database (requires `--db-path`)
    #[arg(long)]
    pub offline: bool,
    /// Path to `state.redb` when `--offline` is specified
    #[arg(long)]
    pub db_path: Option<PathBuf>,

    #[command(subcommand)]
    pub action: PrincipalAction,
}

#[derive(Debug, Subcommand)]
pub enum PrincipalAction {
    /// Add or update a principal
    Add {
        #[arg(long)]
        id: String,
        #[arg(long, default_value = "member")]
        role: String,
        #[arg(long = "pubkey")]
        pubkeys: Vec<String>,
        #[arg(long = "method", default_value = "*")]
        methods: Vec<String>,
        #[arg(long = "machine", default_value = "*")]
        machines: Vec<String>,
        #[arg(long = "namespace")]
        namespaces: Vec<String>,
        /// Mint a new bearer token (`keep`, `append`, `replace`)
        #[arg(long, default_value = "append")]
        token_mode: String,
    },
    /// Rotate bearer token (default `token_mode = append` for zero-downtime overlap)
    Rotate {
        #[arg(long)]
        id: String,
        #[arg(long, default_value = "append")]
        token_mode: String,
    },
    /// Revoke a principal and immediately evict active sessions
    Revoke {
        #[arg(long)]
        id: String,
    },
    /// List principals (redacted token_hashes)
    List,
}

#[derive(Debug, Args)]
pub struct TokenArgs {
    /// Override Cloud state directory for online LocalIpc calls
    #[arg(long)]
    pub state_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub action: TokenAction,
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    /// Create a short-lived one-time enrollment token
    Create {
        #[arg(long, default_value = "node")]
        role: String,
        #[arg(long = "machine", default_value = "*")]
        allowed_machines: Vec<String>,
        /// Token TTL (e.g. `15m`, `900s`, `1h`)
        #[arg(long, default_value = "15m")]
        ttl: String,
    },
}

pub async fn run_principal(config_path: Option<&Path>, args: PrincipalArgs) -> Result<()> {
    let cfg = load_config(config_path)?;
    let state_dir = args
        .state_dir
        .unwrap_or_else(|| cfg.cloud.state_dir.clone());

    if args.offline {
        let db_path = args
            .db_path
            .ok_or_else(|| anyhow!("--offline requires --db-path <state.redb>"))?;
        let parent = db_path
            .parent()
            .ok_or_else(|| anyhow!("invalid --db-path"))?;
        let storage = StorageHandle::open(parent, 16)?;
        return run_principal_offline(&storage, args.action).await;
    }

    let resp = match args.action {
        PrincipalAction::Add {
            id,
            role,
            pubkeys,
            methods,
            machines,
            namespaces,
            token_mode,
        } => {
            let ns_map = parse_namespaces(&namespaces);
            let record = PrincipalRecord {
                id,
                owner_user_id: None,
                roles: vec![role],
                pubkey_fingerprints: pubkeys,
                cert_sha256_fingerprints: Vec::new(),
                token_hashes: Vec::new(),
                allowed_methods: methods,
                allowed_namespaces: ns_map,
                allowed_machines: machines,
                allowed_agent_profiles: None,
            };
            call_local_ipc_once(
                &state_dir,
                "system.principal_upsert",
                json!({ "record": record, "token_mode": parse_token_mode(&token_mode)? }),
            )
            .await?
        }
        PrincipalAction::Rotate { id, token_mode } => {
            // Fetch existing principal via list, then upsert with requested token_mode
            let list_resp =
                call_local_ipc_once(&state_dir, "system.principal_list", json!({ "limit": 200 }))
                    .await?;
            let items: Vec<PrincipalRecord> = list_resp
                .result
                .and_then(|v| v.get("items").cloned())
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let mut rec = items
                .into_iter()
                .find(|p| p.id == id)
                .ok_or_else(|| anyhow!("principal `{id}` not found"))?;
            rec.token_hashes.clear();
            call_local_ipc_once(
                &state_dir,
                "system.principal_upsert",
                json!({ "record": rec, "token_mode": parse_token_mode(&token_mode)? }),
            )
            .await?
        }
        PrincipalAction::Revoke { id } => {
            call_local_ipc_once(
                &state_dir,
                "system.principal_revoke",
                json!({ "principal_id": id }),
            )
            .await?
        }
        PrincipalAction::List => {
            call_local_ipc_once(&state_dir, "system.principal_list", json!({})).await?
        }
    };

    println!("{}", serde_json::to_string_pretty(&resp)?);
    if resp.error.is_some() {
        std::process::exit(1);
    }
    Ok(())
}

async fn run_principal_offline(storage: &StorageHandle, action: PrincipalAction) -> Result<()> {
    match action {
        PrincipalAction::Add {
            id,
            role,
            pubkeys,
            methods,
            machines,
            namespaces,
            token_mode,
        } => {
            let mode = parse_token_mode(&token_mode)?;
            let mut record = PrincipalRecord {
                id: id.clone(),
                owner_user_id: None,
                roles: vec![role],
                pubkey_fingerprints: pubkeys,
                cert_sha256_fingerprints: Vec::new(),
                token_hashes: Vec::new(),
                allowed_methods: methods,
                allowed_namespaces: parse_namespaces(&namespaces),
                allowed_machines: machines,
                allowed_agent_profiles: None,
            };
            let raw_token = if !matches!(mode, TokenMode::Keep) {
                let mut raw = [0u8; 32];
                rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut raw);
                let tok = hex::encode(raw);
                record.token_hashes.push(sha256_hex(tok.as_bytes()));
                Some(tok)
            } else {
                None
            };
            storage
                .execute(StorageCommand::UpsertPrincipal { record })
                .await
                .map_err(|e| anyhow!("{e}"))?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({ "principal_id": id, "raw_token": raw_token })
                )?
            );
        }
        PrincipalAction::Rotate { id, token_mode } => {
            let mode = parse_token_mode(&token_mode)?;
            let mut rec = storage
                .get_principal(&id)
                .ok_or_else(|| anyhow!("principal `{id}` not found"))?;
            let mut raw = [0u8; 32];
            rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut raw);
            let tok = hex::encode(raw);
            let hash = sha256_hex(tok.as_bytes());
            if matches!(mode, TokenMode::Replace) {
                rec.token_hashes = vec![hash];
            } else {
                rec.token_hashes.push(hash);
            }
            storage
                .execute(StorageCommand::UpsertPrincipal { record: rec })
                .await
                .map_err(|e| anyhow!("{e}"))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "principal_id": id, "raw_token": tok }))?
            );
        }
        PrincipalAction::Revoke { id } => {
            storage
                .execute(StorageCommand::DeletePrincipal {
                    principal_id: id.clone(),
                })
                .await
                .map_err(|e| anyhow!("{e}"))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "revoked": id }))?
            );
        }
        PrincipalAction::List => {
            let items: Vec<_> = storage
                .list_principals()
                .into_iter()
                .map(|p| p.redacted())
                .collect();
            println!("{}", serde_json::to_string_pretty(&items)?);
        }
    }
    Ok(())
}

pub async fn run_token(config_path: Option<&Path>, args: TokenArgs) -> Result<()> {
    let cfg = load_config(config_path)?;
    let state_dir = args
        .state_dir
        .unwrap_or_else(|| cfg.cloud.state_dir.clone());

    match args.action {
        TokenAction::Create {
            role,
            allowed_machines,
            ttl,
        } => {
            let ttl_seconds = parse_duration_seconds(&ttl)?;
            let resp = call_local_ipc_once(
                &state_dir,
                "system.token_create",
                json!({
                    "role": role,
                    "allowed_machines": allowed_machines,
                    "ttl_seconds": ttl_seconds
                }),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            if resp.error.is_some() {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}

fn parse_token_mode(s: &str) -> Result<TokenMode> {
    match s.to_ascii_lowercase().as_str() {
        "keep" => Ok(TokenMode::Keep),
        "append" => Ok(TokenMode::Append),
        "replace" => Ok(TokenMode::Replace),
        other => Err(anyhow!(
            "invalid token_mode `{other}` (expected keep|append|replace)"
        )),
    }
}

fn parse_namespaces(specs: &[String]) -> BTreeMap<String, NamespaceAccess> {
    let mut map = BTreeMap::new();
    for s in specs {
        if let Some((ns, mode)) = s.rsplit_once('=') {
            let access = match mode.to_ascii_lowercase().as_str() {
                "read" | "r" => NamespaceAccess::Read,
                "write" | "w" => NamespaceAccess::Write,
                _ => NamespaceAccess::ReadWrite,
            };
            map.insert(ns.to_string(), access);
        } else {
            map.insert(s.clone(), NamespaceAccess::ReadWrite);
        }
    }
    map
}

fn parse_duration_seconds(s: &str) -> Result<u64> {
    let trimmed = s.trim();
    if let Some(m) = trimmed.strip_suffix('m') {
        Ok(m.parse::<u64>()? * 60)
    } else if let Some(h) = trimmed.strip_suffix('h') {
        Ok(h.parse::<u64>()? * 3600)
    } else if let Some(sec) = trimmed.strip_suffix('s') {
        Ok(sec.parse::<u64>()?)
    } else {
        Ok(trimmed.parse::<u64>()?)
    }
}
