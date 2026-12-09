//! Topics over logs on the s3stream engine (no HTTP, no metadata backend choice).

pub mod auth;
mod codec;
pub mod error;
pub mod failover;
pub mod group;
mod leadership;
pub mod log;
pub mod node;
pub mod overview;
pub mod ownership;
pub mod page;
pub mod partition;
pub mod producers;
pub mod service;
pub mod streams;
mod timestamps;
pub mod topics;
pub mod transfer;
pub mod types;
pub mod waiter;
pub mod wal;

pub use auth::{KvTokenStore, TOKEN_KEY_PREFIX, TokenService};
pub use error::{ErrorKind, ServiceError};
pub use group::{
    CommittedOffset, DEFAULT_MAX_GROUPS, GroupCoordinator, GroupDescription, GroupError,
    GroupState, JoinInput, JoinMember, JoinOutcome, JoinProtocol, Joined, ListedGroup,
    MemberDescription, MemberFence, MemberRole, Membership, OffsetCommit, StreamName, SyncInput,
    SyncOutcome,
};
pub use log::Log;
pub use node::{NodeConfig, PicoNode};
pub use ownership::{MetadataOwnershipService, OwnershipService};
pub use page::Page;
pub use partition::Partition;
pub use service::S3StreamService;
pub use streams::Streams;
pub use topics::{Topics, partition_log};
pub use transfer::TransferWatcher;
pub use types::{
    AppendBatchResult, AppendCommand, AppendResult, BatchReadResult, CloseResult, CreateCommand,
    CreateResult, LogOffsets, LogRead, NodeMeta, OffsetToken, Owner, ReadResult, StreamBatch,
    StreamWatermarks, SubmittedBatchAppend, TopicMeta, UpdateTopicCommand,
};
pub use waiter::StreamWaiterRegistry;
