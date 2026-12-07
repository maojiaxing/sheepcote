//! Offline database diagnostic tools (`debug db-dump`, `debug compact`).

use anyhow::Result;
use clap::{Args, Subcommand};
use std::io::Write;
use std::path::PathBuf;

#[derive(Debug, Args)]
pub struct DebugArgs {
    #[command(subcommand)]
    pub action: DebugAction,
}

#[derive(Debug, Subcommand)]
pub enum DebugAction {
    /// Pure offline read-only dump of a stopped `state.redb` or `.bak` snapshot (redacts token_hashes)
    DbDump {
        #[arg(long)]
        db_path: PathBuf,
    },
    /// Offline maintenance compaction loop (`while db.compact()? {}`)
    Compact {
        #[arg(long)]
        db_path: PathBuf,
    },
}

pub async fn run(args: DebugArgs) -> Result<()> {
    let val = match args.action {
        DebugAction::DbDump { db_path } => sheepcote_storage::open_readonly_dump(&db_path)?,
        DebugAction::Compact { db_path } => {
            let rounds = sheepcote_storage::compact_database(&db_path)?;
            serde_json::json!({
                "compacted": true,
                "db_path": db_path.display().to_string(),
                "rounds": rounds
            })
        }
    };
    let json = serde_json::to_string_pretty(&val)?;
    let mut out = std::io::stdout().lock();
    if let Err(e) = writeln!(out, "{json}") {
        if e.kind() != std::io::ErrorKind::BrokenPipe {
            return Err(e.into());
        }
    }
    Ok(())
}
