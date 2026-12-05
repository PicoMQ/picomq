use clap::{Args, Subcommand};
use picomq_runtime::RuntimeError;

#[derive(Debug, Subcommand)]
pub enum WalCommand {
    /// Write a new header to a block WAL device that has none. A node formats
    /// its own device unless it still holds open logs. Format by hand only
    /// when their unsaved records are known to be lost
    Format(FormatArgs),
}

#[derive(Debug, Args)]
pub struct FormatArgs {
    /// The block WAL location the node is started with
    #[arg(long, env = "PICO_WAL", allow_hyphen_values = true)]
    wal: String,

    #[arg(long, env = "PICO_NODE_ID", default_value_t = 1)]
    node_id: i32,

    #[arg(long, env = "PICO_CLUSTER_ID", default_value = "picomq")]
    cluster_id: String,
}

pub async fn run(command: WalCommand) -> Result<i32, RuntimeError> {
    let WalCommand::Format(args) = command;
    picomq_runtime::format_wal(&args.cluster_id, &args.wal, args.node_id).await?;
    println!("formatted {} for node {}", args.wal, args.node_id);

    Ok(0)
}
