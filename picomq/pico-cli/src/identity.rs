use clap::Args;

#[derive(Debug, Args)]
pub struct Identity {
    #[arg(long, env = "PICO_NODE_ID", default_value_t = 1)]
    pub node_id: i32,

    #[arg(long, env = "PICO_CLUSTER_ID", default_value = "picomq")]
    pub cluster_id: String,
}
