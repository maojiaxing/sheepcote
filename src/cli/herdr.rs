//! `sheepcote herdr-connect` and `sheepcote herdr-schema` CLI subcommands.

use crate::cli::config::load_config;
use anyhow::Result;
use clap::Args;
use sheepcote_transport::herdr::{
    herdr_openrpc_document, query_herdr_schema, resolve_socket_path, run_stdio_bridge,
};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Args)]
pub struct HerdrConnectArgs {
    /// Override target herdr-core compat socket path
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Override session name (defaults to config `[herdr].session` or "default")
    #[arg(long)]
    pub session: Option<String>,
}

#[derive(Debug, Args)]
pub struct HerdrSchemaArgs {
    /// Override target herdr-core compat socket path
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Override session name (defaults to config `[herdr].session` or "default")
    #[arg(long)]
    pub session: Option<String>,
    /// Print the built-in herdr-core OpenRPC schema without connecting to a running hub
    #[arg(long)]
    pub offline: bool,
}

fn resolve_cli_socket(
    config_path: Option<&Path>,
    explicit_socket: Option<&Path>,
    explicit_session: Option<&str>,
) -> PathBuf {
    let cfg = load_config(config_path).ok();
    let cfg_socket = cfg.as_ref().and_then(|c| c.herdr.socket_path.as_deref());
    let cfg_session = cfg
        .as_ref()
        .map(|c| c.herdr.session.as_str())
        .unwrap_or("default");

    let socket = explicit_socket.or(cfg_socket);
    let session = explicit_session.unwrap_or(cfg_session);
    resolve_socket_path(socket, session)
}

pub async fn run_connect(config_path: Option<&Path>, args: HerdrConnectArgs) -> Result<()> {
    let path = resolve_cli_socket(
        config_path,
        args.socket.as_deref(),
        args.session.as_deref(),
    );
    run_stdio_bridge(&path).await
}

pub async fn run_schema(config_path: Option<&Path>, args: HerdrSchemaArgs) -> Result<()> {
    let doc = if args.offline {
        herdr_openrpc_document()
    } else {
        let path = resolve_cli_socket(
            config_path,
            args.socket.as_deref(),
            args.session.as_deref(),
        );
        match query_herdr_schema(&path).await {
            Ok(live) => live,
            Err(err) => {
                if args.socket.is_some() {
                    return Err(err);
                }
                herdr_openrpc_document()
            }
        }
    };

    let json = serde_json::to_string_pretty(&doc)?;
    let mut out = std::io::stdout().lock();
    if let Err(e) = writeln!(out, "{json}") {
        if e.kind() != std::io::ErrorKind::BrokenPipe {
            return Err(e.into());
        }
    }
    Ok(())
}
