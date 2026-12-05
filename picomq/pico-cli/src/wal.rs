use clap::{Args, Subcommand};
use picomq_runtime::RuntimeError;

use crate::identity::Identity;

#[derive(Debug, Subcommand)]
pub enum WalCommand {
    /// Write a new header to a block WAL device that has none. A node formats
    /// its own device unless it still holds open logs. Format by hand only
    /// when their unrecovered records are known to be lost
    Format(FormatArgs),
}

#[derive(Debug, Args)]
pub struct FormatArgs {
    #[command(flatten)]
    identity: Identity,

    /// The block WAL location the node is started with
    #[arg(long, env = "PICO_WAL", allow_hyphen_values = true)]
    wal: String,
}

pub async fn run(command: WalCommand) -> Result<i32, RuntimeError> {
    let WalCommand::Format(FormatArgs { identity, wal }) = command;
    picomq_runtime::format_wal(&identity.cluster_id, &wal, identity.node_id).await?;
    println!("formatted {wal} for node {}", identity.node_id);

    Ok(0)
}
