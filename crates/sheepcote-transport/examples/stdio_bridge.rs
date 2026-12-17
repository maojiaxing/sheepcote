//! Stage 2 lightweight transparent `stdin/stdout <-> LocalTransport` bridge for `ViaPipe` tests.
//!
//! Usage: `stdio_bridge --state-dir <path>`

use anyhow::{anyhow, Result};
use sheepcote_core::local_transport::{LocalEndpointKind, LocalStream};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut state_dir: Option<PathBuf> = None;
    while let Some(arg) = args.next() {
        if arg == "--state-dir" {
            state_dir = args.next().map(PathBuf::from);
        }
    }
    let dir = state_dir.ok_or_else(|| anyhow!("usage: stdio_bridge --state-dir <path>"))?;
    let mut local = LocalStream::connect(&dir, LocalEndpointKind::Rpc).await?;
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let (mut local_r, mut local_w) = tokio::io::split(&mut local);
    let c2s = tokio::io::copy(&mut stdin, &mut local_w);
    let s2c = tokio::io::copy(&mut local_r, &mut stdout);

    tokio::select! {
        res = c2s => { res?; }
        res = s2c => { res?; }
    }
    Ok(())
}
