//! The command set: the *only* way metadata changes.
//!
//! Every command except `RegisterNode` names its [`Proposer`].
//!
//! Why a closed command enum (and not methods mutating state): every mutation is
//! a value applied in one transaction, so the state machine is deterministic,
//! duplicate delivery is handled by idempotency rules in `apply` (not by
//! callers), and adding a command is an explicit change. Commands carry their own timestamps (`now_ms`).
//! Must not read the clock.

use s3stream::ShardChange;

use crate::error::MetadataError;

use crate::catalog::{CatalogKey, CatalogRow, Expected};
use crate::state::ProducersRow;

/// The registered node that proposes a command. Apply rejects a proposer
/// that is unregistered, fenced, or not at its node's current epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Proposer {
    pub node_id: i32,
    pub node_epoch: u64,
}

impl Proposer {
    pub fn new(node_id: i32, node_epoch: u64) -> Self {
        Self {
            node_id,
            node_epoch,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardAssignment {
    pub shard_id: u64,
    pub node_id: Option<i32>,
    pub expected_epoch: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetadataCommand {
    /// Registers a node and assigns its epoch: the requested epoch, or one
    /// past the last epoch any node was given when that is not higher. The
    /// new epoch fences every earlier incarnation. An empty `http_address`,
    /// `protocol_addresses` or `wal` keeps the stored value. A node that
    /// registers as `joining` is given no shard until it joins. A node that
    /// registers without an id is given one no node had before.
    RegisterNode {
        node_id: Option<i32>,
        node_epoch: u64,
        http_address: String,
        slots: u32,
        protocol_addresses: std::collections::BTreeMap<String, String>,
        wal: String,
        joining: bool,
    },

    JoinNode {
        proposer: Proposer,
    },

    /// Removes the row of `node_id`, fenced at `node_epoch`. The proposer
    /// has seen, in one view, the node fenced and no shard naming it.
    RemoveNode {
        proposer: Proposer,
        node_id: i32,
        node_epoch: u64,
    },

    /// Sets a registered node's placement weight.
    SetNodeSlots {
        proposer: Proposer,
        node_id: i32,
        slots: u32,
    },

    Heartbeat {
        proposer: Proposer,
    },

    /// Fences `node_id` at `node_epoch` when its heartbeat count is still
    /// `heartbeats`, the count the proposer observed. A node that heartbeated
    /// since, or moved to a new epoch, is not fenced.
    FenceNode {
        proposer: Proposer,
        node_id: i32,
        node_epoch: u64,
        heartbeats: u64,
    },

    SetShards {
        proposer: Proposer,
        count: u64,
    },

    AssignShards {
        proposer: Proposer,
        assignments: Vec<ShardAssignment>,
    },

    PrepareObjects {
        proposer: Proposer,
        count: u64,
        ttl_ms: u64,
        now_ms: i64,
    },

    CommitShards {
        proposer: Proposer,
        changes: Vec<ShardChange>,
        now_ms: i64,
    },

    DeleteObjects {
        proposer: Proposer,
        object_ids: Vec<u64>,
    },
    PutCatalog {
        proposer: Proposer,
        row: CatalogRow,
        expected: Expected,
    },

    DeleteCatalog {
        proposer: Proposer,
        key: CatalogKey,
        expected: Option<CatalogRow>,
    },

    PutProducers {
        proposer: Proposer,
        shard_id: u64,
        epoch: u64,
        stream_id: u64,
        row: ProducersRow,
    },

    CreateLog {
        proposer: Proposer,
        row: CatalogRow,
    },

    /// Leases `count` consecutive numeric producer ids and returns the
    /// first. Ids are never reclaimed, so an id stays unique for the
    /// cluster's lifetime.
    AllocateProducerIds {
        proposer: Proposer,
        count: u32,
    },
}

impl MetadataCommand {
    /// The node proposing this command. `None` only for `RegisterNode`, which
    /// is how a node gets an identity.
    pub fn proposer(&self) -> Option<Proposer> {
        match self {
            MetadataCommand::RegisterNode { .. } => None,
            MetadataCommand::SetNodeSlots { proposer, .. }
            | MetadataCommand::Heartbeat { proposer }
            | MetadataCommand::JoinNode { proposer }
            | MetadataCommand::RemoveNode { proposer, .. }
            | MetadataCommand::FenceNode { proposer, .. }
            | MetadataCommand::SetShards { proposer, .. }
            | MetadataCommand::AssignShards { proposer, .. }
            | MetadataCommand::PrepareObjects { proposer, .. }
            | MetadataCommand::CommitShards { proposer, .. }
            | MetadataCommand::DeleteObjects { proposer, .. }
            | MetadataCommand::PutCatalog { proposer, .. }
            | MetadataCommand::DeleteCatalog { proposer, .. }
            | MetadataCommand::PutProducers { proposer, .. }
            | MetadataCommand::CreateLog { proposer, .. }
            | MetadataCommand::AllocateProducerIds { proposer, .. } => Some(*proposer),
        }
    }
}

/// The result of applying one command.
///
#[derive(Debug, Clone, PartialEq)]
pub enum MetadataResult {
    Unit,
    Node { node_id: i32, epoch: u64 },
    Epoch(u64),
    Id(u64),
    Count(u64),
    Row(Option<Box<CatalogRow>>),
    Shards(Vec<Result<(), MetadataError>>),
    Epochs(Vec<Result<u64, MetadataError>>),
}
