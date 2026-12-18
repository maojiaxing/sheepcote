//! `sheepcote` fixed-entry Launcher binary.
//!
//! Thin ~30-line wrapper delegating strictly to `sheepcote-supervisor::launcher`
//! (`launcher` feature only — zero tokio, zero business logic, supports optional `boot_guard.json`).

use sheepcote_supervisor::launcher::{run_launcher_main, LauncherConfig};
use sheepcote_supervisor::AppIdentity;
use std::process::ExitCode;

fn sheepcote_launcher_config() -> LauncherConfig {
    LauncherConfig::standard(AppIdentity::sheepcote())
}

fn main() -> ExitCode {
    let config = sheepcote_launcher_config();
    run_launcher_main(&config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheepcote_supervisor::launcher::{resolve_mode_and_runtime_root, resolve_runtime_binary};
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn sheepcote_launcher_rejects_unrecognized_path_and_invalid_state() {
        let cfg = sheepcote_launcher_config();
        let dir = TempDir::new().unwrap();
        let random_bin = dir.path().join("sheepcote");
        fs::write(&random_bin, b"bin").unwrap();
        assert!(resolve_mode_and_runtime_root(&cfg.identity, &random_bin).is_err());
        assert!(resolve_runtime_binary(&cfg.identity, dir.path(), &random_bin).is_err());
    }
}
