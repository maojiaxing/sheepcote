pub mod config;
pub mod connect;
pub mod debug;
pub mod herdr;
pub mod internal;
pub mod principal;
pub mod schema;
pub mod service;
pub mod supervisor;
pub mod update;
pub mod updater;

use anyhow::Result;
use clap::{Parser, Subcommand};
use sheepcote_runtime::ManagedService;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "sheepcote",
    version,
    about = "Cross-platform Rust OpenRPC dual-stack (SSH + WebSocket) multi-agent runtime"
)]
pub struct Cli {
    /// Path to sheepcote.toml configuration file
    #[arg(long, global = true, env = "SHEEPCOTE_CONFIG")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Manage the single-machine Supervisor (`start`, `status`, `restart`, `stop`, `enable`, `disable`)
    Supervisor(supervisor::SupervisorArgs),
    /// Manage the supervised Cloud service (`status`, `start`, `stop`, `restart`, `enable`, `disable`)
    #[command(alias = "hub")]
    Cloud(service::ServiceArgs),
    /// Manage the supervised Worker service (`status`, `start`, `stop`, `restart`, `enable`, `disable`)
    Worker(service::ServiceArgs),
    /// Manage Runtime updates (`--check`, `--version`, `--file`, `status`, `rollback`)
    Update(update::UpdateArgs),
    /// Enroll a worker with a one-time short token (`connect <cloud_url> --token ...`) or run `--stdio` bridge
    Connect(connect::ConnectArgs),
    /// Invoke a single OpenRPC method directly against LocalTransport
    Rpc(connect::RpcArgs),
    /// Manage authoritative principals (`add`, `rotate`, `revoke`, `list`)
    Principal(principal::PrincipalArgs),
    /// Issue short-lived one-time node enrollment tokens (`token create`)
    Token(principal::TokenArgs),
    /// Offline database diagnostics (`db-dump`, `compact`)
    Debug(debug::DebugArgs),
    /// Print the generated OpenRPC 1.x JSON specification
    Schema(schema::SchemaArgs),
    /// Bridge stdin/stdout to the local herdr-core compat socket (for `ssh <host> hc connect`)
    HerdrConnect(herdr::HerdrConnectArgs),
    /// Query and print the herdr-core compatible OpenRPC schema (for `hc schema`)
    HerdrSchema(herdr::HerdrSchemaArgs),

    /// Hidden internal service runner invoked directly by Supervisor
    #[command(name = "_run-cloud", hide = true)]
    RunCloud(internal::RunCloudArgs),
    /// Hidden internal service runner invoked directly by Supervisor
    #[command(name = "_run-worker", hide = true)]
    RunWorker(internal::RunWorkerArgs),
    /// Hidden internal PTY holder runner invoked directly by Supervisor
    #[command(name = "_run-holder", hide = true)]
    RunHolder(internal::RunHolderArgs),
    /// Hidden temporary Updater invoked for release verification and Supervisor handoff
    #[command(name = "_updater", hide = true)]
    Updater(updater::UpdaterArgs),
}

pub async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Supervisor(args) => supervisor::run(cli.config.as_deref(), args).await,
        Command::Cloud(args) => {
            service::run(ManagedService::Cloud, cli.config.as_deref(), args).await
        }
        Command::Worker(args) => {
            service::run(ManagedService::Worker, cli.config.as_deref(), args).await
        }
        Command::Update(args) => update::run(cli.config.as_deref(), args).await,
        Command::Connect(args) => connect::run(cli.config.as_deref(), args).await,
        Command::Rpc(args) => connect::run_rpc(cli.config.as_deref(), args).await,
        Command::Principal(args) => principal::run_principal(cli.config.as_deref(), args).await,
        Command::Token(args) => principal::run_token(cli.config.as_deref(), args).await,
        Command::Debug(args) => debug::run(args).await,
        Command::Schema(args) => schema::run(args),
        Command::HerdrConnect(args) => herdr::run_connect(cli.config.as_deref(), args).await,
        Command::HerdrSchema(args) => herdr::run_schema(cli.config.as_deref(), args).await,
        Command::RunCloud(args) => internal::run_cloud(cli.config.as_deref(), args).await,
        Command::RunWorker(args) => internal::run_worker(cli.config.as_deref(), args).await,
        Command::RunHolder(args) => internal::run_holder(args).await,
        Command::Updater(args) => updater::run(args).await,
    }
}
