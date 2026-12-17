pub mod cloud;
pub mod config;
pub mod connect;
pub mod core;
pub mod debug;
pub mod herdr;
pub mod holder;
pub mod principal;
pub mod schema;

use anyhow::Result;
use clap::{Parser, Subcommand};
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
    /// Start the authoritative sheepcote Cloud server (embedded russh + axum HTTPS/WebSocket + LocalTransport)
    #[command(alias = "hub")]
    Cloud(cloud::CloudArgs),
    /// Start the Worker `core` daemon (zero inbound network ports; outbound reverse tunnel + LocalTransport)
    Core(core::CoreArgs),
    /// Hidden: per-node network-free PTY holder daemon (auto-spawned by `core`)
    #[command(hide = true)]
    Holder(holder::HolderArgs),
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
}

pub async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Cloud(args) => cloud::run(cli.config.as_deref(), args).await,
        Command::Core(args) => core::run(cli.config.as_deref(), args).await,
        Command::Holder(args) => holder::run(args).await,
        Command::Connect(args) => connect::run(cli.config.as_deref(), args).await,
        Command::Rpc(args) => connect::run_rpc(cli.config.as_deref(), args).await,
        Command::Principal(args) => principal::run_principal(cli.config.as_deref(), args).await,
        Command::Token(args) => principal::run_token(cli.config.as_deref(), args).await,
        Command::Debug(args) => debug::run(args).await,
        Command::Schema(args) => schema::run(args),
        Command::HerdrConnect(args) => herdr::run_connect(cli.config.as_deref(), args).await,
        Command::HerdrSchema(args) => herdr::run_schema(cli.config.as_deref(), args).await,
    }
}
