//! Metadata-plane errors.
//!
//! Numeric codes are kept stable so logs, dashboards, and the RPC error
//! mapping stay recognizable. The engine-facing mapping is
//! [`MetadataError::to_stream_error`].
//!
//! Every failure is a value returned from [`crate::apply::apply`]. Variants
//! carry structured fields (ids, epochs) instead of only formatted strings.

use s3stream::Error as StreamError;

use crate::store::StoreError;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetadataError {
    #[error("shard {shard_id} fenced: {message}")]
    ShardFenced {
        shard_id: u64,
        epoch: u64,
        message: String,
    },
    #[error("node {node_id} epoch mismatch: {message}")]
    NodeEpochMismatch { node_id: i32, message: String },

    #[error("redundant operation: {message}")]
    Redundant { message: String },

    #[error("no live node: {message}")]
    NoLiveNode { message: String },

    /// The metadata store could not be reached. The command may or may not
    /// have landed.
    #[error("metadata store unavailable: {message}")]
    Unavailable { message: String },

    #[error("metadata store data is invalid: {message}")]
    Corrupt { message: String },

    #[error("metadata sink is shut down")]
    ShutDown,

    #[error("unexpected: {message}")]
    Unexpected { message: String },
}

impl MetadataError {
    pub fn code(&self) -> u8 {
        match self {
            MetadataError::ShardFenced { .. } => 3,
            MetadataError::NodeEpochMismatch { .. } => 5,
            MetadataError::Redundant { .. } => 6,
            MetadataError::NoLiveNode { .. } => 7,
            MetadataError::Unavailable { .. } => 8,
            MetadataError::Corrupt { .. } => 9,
            MetadataError::ShutDown => 10,
            MetadataError::Unexpected { .. } => 99,
        }
    }

    pub fn is_redundant(&self) -> bool {
        matches!(self, MetadataError::Redundant { .. })
    }

    pub fn to_stream_error(&self) -> StreamError {
        match self {
            MetadataError::ShardFenced {
                shard_id, epoch, ..
            } => StreamError::ShardFenced {
                shard_id: *shard_id,
                epoch: *epoch,
            },
            other => StreamError::Unexpected(other.to_string()),
        }
    }
}

impl From<StoreError> for MetadataError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Unavailable(source) => MetadataError::Unavailable {
                message: source.to_string(),
            },
            StoreError::Corrupt(source) => MetadataError::Corrupt {
                message: source.to_string(),
            },
        }
    }
}
