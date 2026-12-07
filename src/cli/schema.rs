//! `sheepcote schema` subcommand exporting the generated OpenRPC 1.x specification.

use anyhow::Result;
use clap::Args;
use std::io::Write;

#[derive(Debug, Args)]
pub struct SchemaArgs {}

pub fn run(_args: SchemaArgs) -> Result<()> {
    let doc = sheepcote_proto::generate_openrpc_document();
    let json = serde_json::to_string_pretty(&doc)?;
    let mut out = std::io::stdout().lock();
    if let Err(e) = writeln!(out, "{json}") {
        if e.kind() != std::io::ErrorKind::BrokenPipe {
            return Err(e.into());
        }
    }
    Ok(())
}
