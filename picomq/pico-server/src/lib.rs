//! Topics over logs on the s3stream engine (no HTTP, no metadata backend choice).

pub mod auth;
mod balance;
pub mod error;
pub mod failover;
mod memory;
mod requests;
pub use memory::DEFAULT_LOG_MEMORY_BYTES;
pub use requests::{DEFAULT_REQUEST_MEMORY_BYTES, RequestMemory, Reservation};
pub mod group;
mod leadership;
mod locks;
pub mod log;
pub mod node;
pub mod overview;
pub mod ownership;
pub mod page;
pub mod partition;
pub mod probe;
pub mod producers;
pub mod retention;
pub mod service;
pub mod shards;
pub mod task;
mod timestamps;
pub mod topics;
pub mod types;
mod utilization;
pub mod waiter;
pub mod wal;

pub use auth::{CatalogTokenStore, TokenService};
pub use error::{ErrorKind, ServiceError};
pub use group::{
    CommittedOffset, DEFAULT_MAX_GROUPS, GroupCoordinator, GroupDescription, GroupError,
    GroupState, JoinInput, JoinMember, JoinOutcome, JoinProtocol, JoinRole, Joined, ListedGroup,
    MemberDescription, MemberFence, MemberRole, OffsetCommit, StreamName, SyncInput, SyncOutcome,
};
pub use log::Log;
pub use node::{NodeConfig, NodeMemory, NodeState, PicoNode, WritePathMode};
pub use ownership::{MetadataOwnershipService, OwnershipService};
pub use page::Page;
pub use partition::Partition;
pub use service::S3StreamService;
pub use shards::Shards;
pub use task::Task;
pub use topics::{Topics, partition_log};
pub use types::{
    AppendBatchResult, AppendCommand, AppendResult, BatchReadResult, CloseResult, CreateCommand,
    CreateResult, Location, LogOffsets, LogRead, LogStream, NodeMeta, OffsetToken, Owner,
    Placement, ReadResult, StreamBatch, StreamWatermarks, SubmittedBatchAppend, TopicMeta,
    UpdateTopicCommand,
};
pub use waiter::StreamWaiterRegistry;
