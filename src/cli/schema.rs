//! `sheepcote schema` subcommand exporting the generated OpenRPC 1.x specification.

use anyhow::{bail, Result};
use clap::Args;
use std::io::Write;

#[derive(Debug, Args)]
pub struct SchemaArgs {
    /// Export only a single kernel namespace (e.g. `agent`, `filesystem`, `system`)
    #[arg(long)]
    pub namespace: Option<String>,
}

pub fn run(args: SchemaArgs) -> Result<()> {
    let doc = match args.namespace.as_deref() {
        Some(ns) => match sheepcote_proto::generate_namespace_openrpc_document(ns) {
            Some(d) => d,
            None => bail!(
                "unknown namespace `{ns}`; expected one of: {}",
                sheepcote_proto::OPENRPC_NAMESPACES.join(", ")
            ),
        },
        None => sheepcote_proto::generate_openrpc_document(),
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
