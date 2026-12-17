mod cli;

use anyhow::Result;
use clap::Parser;
use sheepcote_transport::install_ring_crypto_provider;

#[tokio::main]
async fn main() -> Result<()> {
    install_ring_crypto_provider();

    let cli_args = cli::Cli::parse();
    // Avoid polluting stdout when running transparent `--stdio` bridge or JSON-output CLI commands
    let quiet_stdout = matches!(
        &cli_args.command,
        cli::Command::Connect(c) if c.stdio
    ) || matches!(
        &cli_args.command,
        cli::Command::Schema(_)
            | cli::Command::Debug(_)
            | cli::Command::Rpc(_)
            | cli::Command::HerdrConnect(_)
            | cli::Command::HerdrSchema(_)
            | cli::Command::Supervisor(_)
            | cli::Command::Cloud(_)
            | cli::Command::Worker(_)
            | cli::Command::Update(_)
    );

    if !quiet_stdout {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
            .with_writer(std::io::stderr)
            .try_init();
    }

    cli::run(cli_args).await
}
