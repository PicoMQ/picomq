use async_trait::async_trait;

use crate::command::{MetadataCommand, MetadataResult};
use crate::error::MetadataError;

#[derive(Debug, Clone, PartialEq)]
pub struct Proposed {
    pub version: u64,
    pub result: MetadataResult,
}

/// `propose` returns once the command is committed and this node's local
/// state includes it. `Err(Redundant)` means it was already applied.
#[async_trait]
pub trait CommandSink: Send + Sync {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError>;
}
