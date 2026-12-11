//! The state transition function: `apply(state, command) -> result`.
//!
//! Every command but `RegisterNode` is checked against its proposer first: a
//! node that is unregistered, fenced, or behind its current epoch changes
//! nothing. Fencing and idempotency rules all live in this one pure function.
//! It is deterministic and synchronous. No clock (`now_ms` rides in the
//! command), no I/O, no locks. So the same state and command always produce
//! the same next state and result.

use picomq_core::topic::{Topic, TopicState, first_stream};
use s3stream::{Change, Object, ShardChange};

use crate::catalog::{CatalogKey, CatalogRow, Expected, GroupRow};
use crate::command::{MetadataCommand, MetadataResult, Proposer, ShardAssignment};
use crate::error::MetadataError;
use crate::keys::streams;
use crate::state::{
    Destroyed, FIRST_ASSIGNED_NODE_ID, MAX_NODE_EPOCH, Membership, MetadataState, NodeRow,
    ObjectRow, ProducersRow, ShardRow,
};

const MAX_ALLOCATE_PRODUCER_IDS: u32 = 4096;

/// Apply one command. On `Ok` the state advanced, on `Err` it is untouched.
pub fn apply(
    state: &mut MetadataState,
    command: &MetadataCommand,
) -> Result<MetadataResult, MetadataError> {
    let mut next = state.clone();
    let result = apply_inner(&mut next, command)?;
    *state = next;
    Ok(result)
}

fn apply_inner(
    state: &mut MetadataState,
    command: &MetadataCommand,
) -> Result<MetadataResult, MetadataError> {
    if let Some(proposer) = command.proposer() {
        check_proposer(state, proposer)?;
    }

    match command {
        MetadataCommand::RegisterNode {
            node_id,
            node_epoch,
            http_address,
            slots,
            protocol_addresses,
            wal,
            joining,
        } => register_node(
            state,
            *node_id,
            *node_epoch,
            http_address,
            *slots,
            protocol_addresses,
            wal,
            *joining,
        ),
        MetadataCommand::SetNodeSlots { node_id, slots, .. } => {
            set_node_slots(state, *node_id, *slots)
        }
        MetadataCommand::Heartbeat { proposer } => heartbeat(state, proposer.node_id),
        MetadataCommand::JoinNode { proposer } => join_node(state, proposer.node_id),
        MetadataCommand::RemoveNode {
            node_id,
            node_epoch,
            ..
        } => remove_node(state, *node_id, *node_epoch),
        MetadataCommand::FenceNode {
            proposer,
            node_id,
            node_epoch,
            heartbeats,
        } => fence_node(state, *proposer, *node_id, *node_epoch, *heartbeats),
        MetadataCommand::SetShards { count, .. } => set_shards(state, *count),
        MetadataCommand::AssignShards {
            proposer,
            assignments,
        } => Ok(assign_shards(state, *proposer, assignments)),
        MetadataCommand::PrepareObjects {
            count,
            ttl_ms,
            now_ms,
            ..
        } => prepare_objects(state, *count, *ttl_ms, *now_ms),
        MetadataCommand::CommitShards {
            proposer,
            changes,
            now_ms,
        } => Ok(commit_shards(state, *proposer, changes, *now_ms)),
        MetadataCommand::DeleteObjects { object_ids, .. } => delete_objects(state, object_ids),
        MetadataCommand::PutCatalog {
            proposer,
            row,
            expected,
        } => put_catalog(state, *proposer, row, expected),
        MetadataCommand::DeleteCatalog {
            proposer,
            key,
            expected,
        } => delete_catalog(state, *proposer, key, expected.as_ref()),
        MetadataCommand::PutProducers {
            proposer,
            shard_id,
            epoch,
            stream_id,
            row,
        } => put_producers(state, *proposer, *shard_id, *epoch, *stream_id, row),
        MetadataCommand::CreateLog { row, .. } => create_log(state, row),
        MetadataCommand::AllocateProducerIds { count, .. } => allocate_producer_ids(state, *count),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Refused;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MembershipEvent {
    Register { joining: bool },
    Join,
    Fence,
    Remove,
}

/// A node's membership after an event, `None` for no row.
///
/// | membership | `Register`            | `Join`   | `Fence`  | `Remove` |
/// |------------|-----------------------|----------|----------|----------|
/// | no row     | `Joining` or `Active` | refused  | refused  | refused  |
/// | `Joining`  | `Joining` or `Active` | `Active` | `Fenced` | refused  |
/// | `Active`   | `Joining` or `Active` | `Active` | `Fenced` | refused  |
/// | `Fenced`   | `Joining` or `Active` | refused  | refused  | no row   |
///
/// A registration always starts a new epoch, whatever came before it.
fn next_membership(
    membership: Option<Membership>,
    event: MembershipEvent,
) -> Result<Option<Membership>, Refused> {
    use Membership::{Active, Fenced, Joining};

    match (membership, event) {
        (_, MembershipEvent::Register { joining: true }) => Ok(Some(Joining)),
        (_, MembershipEvent::Register { joining: false }) => Ok(Some(Active)),
        (Some(Joining | Active), MembershipEvent::Join) => Ok(Some(Active)),
        (Some(Joining | Active), MembershipEvent::Fence) => Ok(Some(Fenced)),
        (Some(Fenced), MembershipEvent::Remove) => Ok(None),
        (None | Some(Fenced), MembershipEvent::Join | MembershipEvent::Fence)
        | (None | Some(Joining | Active), MembershipEvent::Remove) => Err(Refused),
    }
}

#[allow(clippy::too_many_arguments)]
fn register_node(
    state: &mut MetadataState,
    node_id: Option<i32>,
    node_epoch: u64,
    http_address: &str,
    slots: u32,
    protocol_addresses: &std::collections::BTreeMap<String, String>,
    wal: &str,
    joining: bool,
) -> Result<MetadataResult, MetadataError> {
    let node_id = match node_id {
        Some(node_id) if node_id >= FIRST_ASSIGNED_NODE_ID => {
            return Err(MetadataError::Unexpected {
                message: format!(
                    "node id {node_id} is in the range the cluster assigns, from {FIRST_ASSIGNED_NODE_ID}"
                ),
            });
        }
        Some(node_id) => node_id,
        None => {
            let node_id = state.counters.next_node_id.max(FIRST_ASSIGNED_NODE_ID);
            let Some(next) = node_id.checked_add(1) else {
                return Err(MetadataError::Unexpected {
                    message: "the cluster has no node id left to assign".into(),
                });
            };
            state.counters.next_node_id = next;
            node_id
        }
    };
    if node_epoch > MAX_NODE_EPOCH {
        return Err(MetadataError::Unexpected {
            message: format!("node epoch {node_epoch} is above the highest, {MAX_NODE_EPOCH}"),
        });
    }

    let stored = state.nodes.get(&node_id).cloned();
    let epoch = node_epoch.max(state.counters.last_node_epoch + 1);
    state.counters.last_node_epoch = epoch;

    let membership = stored.as_ref().map(|node| node.membership);
    let membership = next_membership(membership, MembershipEvent::Register { joining })
        .ok()
        .flatten()
        .expect("a registration is never refused");

    let stored = stored.as_ref();
    state.nodes.insert(
        node_id,
        NodeRow {
            node_id,
            epoch,
            http_address: or_stored(
                http_address.to_owned(),
                http_address.is_empty(),
                stored.map(|node| &node.http_address),
            ),
            slots,
            protocol_addresses: or_stored(
                protocol_addresses.clone(),
                protocol_addresses.is_empty(),
                stored.map(|node| &node.protocol_addresses),
            ),
            wal: or_stored(wal.to_owned(), wal.is_empty(), stored.map(|node| &node.wal)),
            heartbeats: stored.map_or(0, |node| node.heartbeats),
            membership,
        },
    );
    Ok(MetadataResult::Node { node_id, epoch })
}

fn join_node(state: &mut MetadataState, node_id: i32) -> Result<MetadataResult, MetadataError> {
    let membership = state.nodes.get(&node_id).map(|node| node.membership);
    let Ok(Some(next)) = next_membership(membership, MembershipEvent::Join) else {
        return Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} cannot join as {membership:?}"),
        });
    };

    if let Some(node) = state.nodes.get_mut(&node_id) {
        node.membership = next;
    }
    Ok(MetadataResult::Unit)
}

// A fenced node takes no shard. So when the proposer saw no shard naming
// the node in the view that showed it fenced, none names it now, and the
// shards need not be read here.
fn remove_node(
    state: &mut MetadataState,
    node_id: i32,
    node_epoch: u64,
) -> Result<MetadataResult, MetadataError> {
    let stored = state.nodes.get(&node_id);
    let at_epoch = stored.filter(|node| node.epoch == node_epoch);
    let membership = at_epoch.map(|node| node.membership);
    if next_membership(membership, MembershipEvent::Remove) != Ok(None) {
        return Err(MetadataError::Redundant {
            message: format!("node {node_id} is no longer fenced at epoch {node_epoch}"),
        });
    }

    state.nodes.remove(&node_id);
    Ok(MetadataResult::Unit)
}

fn set_node_slots(
    state: &mut MetadataState,
    node_id: i32,
    slots: u32,
) -> Result<MetadataResult, MetadataError> {
    let node = state
        .nodes
        .get_mut(&node_id)
        .ok_or_else(|| MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} is not registered"),
        })?;
    node.slots = slots;
    Ok(MetadataResult::Unit)
}

fn heartbeat(state: &mut MetadataState, node_id: i32) -> Result<MetadataResult, MetadataError> {
    if let Some(node) = state.nodes.get_mut(&node_id) {
        node.heartbeats += 1;
    }

    Ok(MetadataResult::Unit)
}

/// A node fencing itself is leaving, never a stale observer of its own
/// heartbeats.
fn fence_node(
    state: &mut MetadataState,
    proposer: Proposer,
    node_id: i32,
    node_epoch: u64,
    heartbeats: u64,
) -> Result<MetadataResult, MetadataError> {
    let leaving = proposer == Proposer::new(node_id, node_epoch);
    match state.nodes.get_mut(&node_id) {
        None => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} is not registered"),
        }),
        Some(node) => {
            let seen = node.epoch == node_epoch && (leaving || node.heartbeats == heartbeats);
            match next_membership(Some(node.membership), MembershipEvent::Fence) {
                Ok(Some(next)) if seen => {
                    node.membership = next;
                    Ok(MetadataResult::Unit)
                }
                _ => Err(MetadataError::Redundant {
                    message: format!(
                        "node {node_id} is no longer at epoch {node_epoch} with {heartbeats} heartbeats"
                    ),
                }),
            }
        }
    }
}

fn or_stored<T: Clone>(given: T, unset: bool, stored: Option<&T>) -> T {
    match stored {
        Some(stored) if unset => stored.clone(),
        _ => given,
    }
}

fn check_proposer(state: &MetadataState, proposer: Proposer) -> Result<(), MetadataError> {
    let Proposer {
        node_id,
        node_epoch,
    } = proposer;
    match state.nodes.get(&node_id) {
        None => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} is not registered"),
        }),
        Some(node) if node.epoch != node_epoch => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!(
                "node {node_id} epoch mismatch current={} request={node_epoch}",
                node.epoch
            ),
        }),
        Some(node) if node.fenced() => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} epoch {node_epoch} is fenced"),
        }),
        Some(_) => Ok(()),
    }
}

fn create_log(
    state: &mut MetadataState,
    row: &CatalogRow,
) -> Result<MetadataResult, MetadataError> {
    if let Some(stored) = state.catalog(&row.key()) {
        return Ok(MetadataResult::Row(Some(Box::new(stored))));
    }

    let first = first_stream(state.counters.next_log).ok_or_else(|| MetadataError::Unexpected {
        message: "stream ids ran out".into(),
    })?;
    let created = match row {
        CatalogRow::Topic(topic) => CatalogRow::Topic(Topic {
            first_stream: first,
            ..topic.clone()
        }),
        CatalogRow::Group(group) => CatalogRow::Group(GroupRow {
            stream_id: first,
            ..group.clone()
        }),
        other => {
            return Err(MetadataError::Unexpected {
                message: format!("{:?} is not a log", other.key()),
            });
        }
    };

    state.counters.next_log += 1;
    state.put_catalog(created.clone());
    Ok(MetadataResult::Row(Some(Box::new(created))))
}

fn allocate_producer_ids(
    state: &mut MetadataState,
    count: u32,
) -> Result<MetadataResult, MetadataError> {
    if count == 0 {
        return Err(MetadataError::Unexpected {
            message: "producer id count must be positive".into(),
        });
    }
    if count > MAX_ALLOCATE_PRODUCER_IDS {
        return Err(MetadataError::Unexpected {
            message: format!("producer id count {count} exceeds {MAX_ALLOCATE_PRODUCER_IDS}"),
        });
    }
    let first = state.counters.next_producer_id;
    state.counters.next_producer_id += u64::from(count);
    Ok(MetadataResult::Id(first))
}

fn set_shards(state: &mut MetadataState, count: u64) -> Result<MetadataResult, MetadataError> {
    if count == 0 {
        return Err(MetadataError::Unexpected {
            message: "a cluster has at least one shard".into(),
        });
    }
    if state.counters.shards == 0 {
        state.counters.shards = count;
    }
    Ok(MetadataResult::Count(state.counters.shards))
}

fn node_fenced(state: &MetadataState, node_id: i32) -> bool {
    state.nodes.get(&node_id).is_none_or(NodeRow::fenced)
}

fn active(state: &MetadataState, node_id: i32) -> bool {
    state.nodes.get(&node_id).is_some_and(NodeRow::active)
}

fn assign_shards(
    state: &mut MetadataState,
    proposer: Proposer,
    assignments: &[ShardAssignment],
) -> MetadataResult {
    let epochs = assignments.iter().map(|assignment| {
        assign_shard(
            state,
            proposer,
            assignment.shard_id,
            assignment.node_id,
            assignment.expected_epoch,
        )
    });
    MetadataResult::Epochs(epochs.collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holder {
    Free,
    Proposer,
    Other(i32),
    Fenced(i32),
}

impl Holder {
    fn of(state: &MetadataState, holder: Option<i32>, proposer: Proposer) -> Self {
        match holder {
            None => Holder::Free,
            Some(holder) if holder == proposer.node_id => Holder::Proposer,
            Some(holder) if node_fenced(state, holder) => Holder::Fenced(holder),
            Some(holder) => Holder::Other(holder),
        }
    }
}

/// What a node asks to do with a shard. Each one raises the shard's epoch.
///
/// | holder     | `Take`              | `Fence` | `Free`  | `Transfer`        |
/// |------------|---------------------|---------|---------|-------------------|
/// | `Free`     | proposer, if active | refused | refused | refused           |
/// | `Proposer` | refused             | kept    | free    | to an active node |
/// | `Other`    | fenced              | fenced  | fenced  | fenced            |
/// | `Fenced`   | refused             | kept    | free    | refused           |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Assign {
    Take,
    Fence,
    Free,
    Transfer(i32),
}

impl Assign {
    fn of(holder: Option<i32>, next: Option<i32>, proposer: Proposer) -> Self {
        match next {
            next if next == holder && holder.is_some() => Assign::Fence,
            None => Assign::Free,
            Some(next) if next == proposer.node_id => Assign::Take,
            Some(next) => Assign::Transfer(next),
        }
    }
}

/// Changes who holds a shard, which raises its epoch.
///
/// The holder is the node whose WAL has the shard's records that no object
/// has yet. Who may do what is in the table on `Assign`. A fenced holder's
/// shard stays in its name while its WAL is replayed: the node replaying it
/// raises the epoch to write to the shard, then frees it.
fn assign_shard(
    state: &mut MetadataState,
    proposer: Proposer,
    shard_id: u64,
    node_id: Option<i32>,
    expected_epoch: u64,
) -> Result<u64, MetadataError> {
    let stored = state.shards.get(&shard_id).copied().unwrap_or(ShardRow {
        shard_id,
        node_id: None,
        epoch: 0,
    });
    let fenced = |message: String| MetadataError::ShardFenced {
        shard_id,
        epoch: stored.epoch,
        message,
    };
    let refused = |message: String| MetadataError::Unexpected { message };

    if stored.epoch != expected_epoch {
        return Err(fenced(format!(
            "shard {shard_id} is at epoch {}, not {expected_epoch}",
            stored.epoch
        )));
    }
    let holder = Holder::of(state, stored.node_id, proposer);
    let assign = Assign::of(stored.node_id, node_id, proposer);
    match (holder, assign) {
        (Holder::Free, Assign::Take) if active(state, proposer.node_id) => {}
        (Holder::Free, Assign::Take) => {
            return Err(refused(format!(
                "shard {shard_id} cannot go to node {}, which has not joined",
                proposer.node_id
            )));
        }
        (Holder::Free, Assign::Fence | Assign::Free | Assign::Transfer(_)) => {
            return Err(refused(format!(
                "free shard {shard_id} is taken by a node for itself"
            )));
        }

        (Holder::Proposer, Assign::Fence | Assign::Free) => {}
        (Holder::Proposer, Assign::Transfer(next)) if active(state, next) => {}
        (Holder::Proposer, Assign::Transfer(next)) => {
            return Err(refused(format!(
                "shard {shard_id} cannot go to node {next}, which is not an active node"
            )));
        }

        (Holder::Other(holder), _) => {
            return Err(fenced(format!("shard {shard_id} is held by node {holder}")));
        }

        (Holder::Fenced(_), Assign::Fence | Assign::Free) => {}
        (Holder::Fenced(holder), Assign::Take | Assign::Transfer(_)) => {
            return Err(refused(format!(
                "shard {shard_id} stays with fenced node {holder} until its WAL is replayed"
            )));
        }

        (Holder::Proposer, Assign::Take) => {
            return Err(refused(format!("shard {shard_id} is already this node's")));
        }
    }

    let epoch = stored.epoch + 1;
    state.shards.insert(
        shard_id,
        ShardRow {
            shard_id,
            node_id,
            epoch,
        },
    );
    Ok(epoch)
}

fn prepare_objects(
    state: &mut MetadataState,
    count: u64,
    ttl_ms: u64,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    if count == 0 {
        return Err(MetadataError::Unexpected {
            message: "prepare count must be positive".into(),
        });
    }
    let first = state.counters.next_object_id;
    state.counters.next_object_id += count;
    let deadline = now_ms.saturating_add(i64::try_from(ttl_ms).unwrap_or(i64::MAX));
    for object_id in first..first + count {
        state.put_prepared(object_id, deadline);
    }
    Ok(MetadataResult::Id(first))
}

fn commit_shards(
    state: &mut MetadataState,
    proposer: Proposer,
    changes: &[ShardChange],
    now_ms: i64,
) -> MetadataResult {
    let mut answers = Vec::with_capacity(changes.len());
    for shard in changes {
        let before = state.clone();
        let applied = commit_shard(
            state,
            proposer,
            shard.shard_id,
            shard.epoch,
            &shard.change,
            now_ms,
        );
        if applied.is_err() {
            *state = before;
        }
        answers.push(applied.map(|_| ()));
    }
    MetadataResult::Shards(answers)
}

/// Whether the proposer writes the shard at `epoch`: the epoch is the
/// shard's current one, and the proposer is the shard's holder, or another
/// node while the holder is fenced, which is the node replaying the
/// holder's WAL.
fn check_shard(
    state: &MetadataState,
    proposer: Proposer,
    shard_id: u64,
    epoch: u64,
) -> Result<(), MetadataError> {
    let stored = state.shards.get(&shard_id).copied();
    let writes = stored.is_some_and(|row| {
        let holder = row.node_id;
        row.epoch == epoch
            && epoch != 0
            && holder.is_some_and(|holder| holder == proposer.node_id || node_fenced(state, holder))
    });
    if writes {
        return Ok(());
    }

    Err(MetadataError::ShardFenced {
        shard_id,
        epoch,
        message: format!(
            "node {} writes shard {shard_id} at epoch {epoch}, and it is {stored:?}",
            proposer.node_id
        ),
    })
}

fn commit_shard(
    state: &mut MetadataState,
    proposer: Proposer,
    shard_id: u64,
    epoch: u64,
    change: &Change,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    check_shard(state, proposer, shard_id, epoch)?;

    let present = |object_id: &u64| state.objects.contains_key(&(shard_id, *object_id));
    let landed = |object: &Object| {
        let row = ObjectRow::new(shard_id, object);
        state.objects.get(&(shard_id, object.object_id)) == Some(&row)
    };
    // A change is a repeat only when its earlier attempt can be seen: every
    // object it adds is there as given, and every object it removes is gone
    // and waits to be deleted.
    let removed =
        |object_id: &u64| !present(object_id) && state.destroyed_by_id.contains_key(object_id);
    let swaps = !change.added.is_empty() || !change.removed.is_empty();
    let repeated = swaps && change.added.iter().all(landed) && change.removed.iter().all(removed);

    if !repeated {
        for object_id in &change.removed {
            if state.objects.remove(&(shard_id, *object_id)).is_none() {
                return Err(MetadataError::Unexpected {
                    message: format!("shard {shard_id} has no object {object_id}"),
                });
            }
            let seq = state.counters.next_destroyed_seq;
            state.counters.next_destroyed_seq += 1;
            state.put_destroyed(
                seq,
                Destroyed {
                    object_id: *object_id,
                    at_ms: now_ms,
                },
            );
        }
        for object in &change.added {
            // An id whose deadline passed is swept, and its file with it.
            // The commit is what decides: an object is added only while its
            // id is prepared and in time, so a commit can never land on a
            // file the sweep has deleted or is about to.
            let in_time = state
                .prepared
                .get(&object.object_id)
                .is_some_and(|deadline_ms| now_ms < *deadline_ms);
            if !in_time {
                return Err(MetadataError::Unexpected {
                    message: format!("object {} is not prepared", object.object_id),
                });
            }
            let row = ObjectRow::new(shard_id, object);
            if state
                .objects
                .insert((shard_id, object.object_id), row)
                .is_some()
            {
                return Err(MetadataError::Unexpected {
                    message: format!("shard {shard_id} already has object {}", object.object_id),
                });
            }
            state.remove_prepared(object.object_id);
        }
    }

    for trim in &change.trimmed {
        let key = (shard_id, trim.stream_id);
        let offset = state
            .trims
            .get(&key)
            .map_or(trim.offset, |current| (*current).max(trim.offset));
        state.trims.insert(key, offset);
    }
    for trim in &change.finished_trims {
        let key = (shard_id, trim.stream_id);
        if state.trims.get(&key) == Some(&trim.offset) {
            state.trims.remove(&key);
        }
    }
    Ok(MetadataResult::Unit)
}

fn put_producers(
    state: &mut MetadataState,
    proposer: Proposer,
    shard_id: u64,
    epoch: u64,
    stream_id: u64,
    row: &ProducersRow,
) -> Result<MetadataResult, MetadataError> {
    check_shard(state, proposer, shard_id, epoch)?;

    state.producers.insert(stream_id, row.clone());
    Ok(MetadataResult::Unit)
}

fn delete_objects(
    state: &mut MetadataState,
    object_ids: &[u64],
) -> Result<MetadataResult, MetadataError> {
    for object_id in object_ids {
        state.remove_destroyed(*object_id);
        state.remove_prepared(*object_id);
    }
    Ok(MetadataResult::Unit)
}

fn check_topic(
    state: &MetadataState,
    proposer: Proposer,
    current: &Topic,
    next: Option<&Topic>,
) -> Result<(), MetadataError> {
    let refused = |message: String| MetadataError::Unexpected { message };
    let creator = match current.state {
        TopicState::Creating { node_id } => Some(node_id),
        TopicState::Ready => None,
    };

    let Some(next) = next else {
        return match creator {
            Some(node_id) if node_id != proposer.node_id && !node_fenced(state, node_id) => {
                Err(MetadataError::Redundant {
                    message: format!("topic {} is being created by node {node_id}", current.name),
                })
            }
            _ => Ok(()),
        };
    };

    if next.id != current.id {
        return Err(refused(format!(
            "topic {} is replaced only by deleting it",
            current.name
        )));
    }
    if next.first_stream != current.first_stream {
        return Err(refused(format!(
            "topic {} cannot change its streams",
            current.name
        )));
    }
    if next.partitions < current.partitions {
        return Err(refused(format!(
            "topic {} cannot lose partitions",
            current.name
        )));
    }
    let moved = (0..current.partitions)
        .find(|partition| next.shards.get(partition) != current.shards.get(partition));
    if let Some(partition) = moved {
        return Err(refused(format!(
            "partition {partition} of topic {} cannot change its shard",
            current.name
        )));
    }
    match (creator, next.state) {
        (None, TopicState::Ready) => Ok(()),
        (Some(node_id), TopicState::Ready) if node_id == proposer.node_id => Ok(()),
        (Some(node_id), _) => Err(refused(format!(
            "topic {} is being created by node {node_id}",
            current.name
        ))),
        (None, TopicState::Creating { .. }) => Err(refused(format!(
            "topic {} is already created",
            current.name
        ))),
    }
}

fn put_catalog(
    state: &mut MetadataState,
    proposer: Proposer,
    row: &CatalogRow,
    expected: &Expected,
) -> Result<MetadataResult, MetadataError> {
    let key = row.key();
    let stored = state.catalog(&key);

    match (expected, stored) {
        (Expected::Absent, Some(stored)) => return Ok(MetadataResult::Row(Some(Box::new(stored)))),
        (Expected::Row(expected), stored) if stored.as_ref() != Some(expected.as_ref()) => {
            return Err(MetadataError::Redundant {
                message: format!("catalog row {key:?} missing or changed"),
            });
        }
        (_, Some(CatalogRow::Topic(current))) => {
            if let CatalogRow::Topic(next) = row {
                check_topic(state, proposer, &current, Some(next))?;
            }
        }
        _ => {}
    }

    state.put_catalog(row.clone());
    Ok(MetadataResult::Row(Some(Box::new(row.clone()))))
}

fn delete_catalog(
    state: &mut MetadataState,
    proposer: Proposer,
    key: &CatalogKey,
    expected: Option<&CatalogRow>,
) -> Result<MetadataResult, MetadataError> {
    let stored = state.catalog(key);
    if let Some(expected) = expected
        && stored.as_ref() != Some(expected)
    {
        return Err(MetadataError::Redundant {
            message: format!("catalog row {key:?} missing or changed"),
        });
    }
    if let Some(CatalogRow::Topic(current)) = &stored {
        check_topic(state, proposer, current, None)?;

        let (first, end) = streams(current);
        let kept: Vec<u64> = state
            .producers
            .range(first..end)
            .map(|(id, _)| *id)
            .collect();
        for stream_id in kept {
            state.producers.remove(&stream_id);
        }
    }

    Ok(MetadataResult::Row(state.remove_catalog(key).map(Box::new)))
}

#[cfg(test)]
mod tests {
    use s3stream::{ObjectAttributes, Trim};

    use super::*;
    use picomq_core::topic::{Retention, TopicId, TopicName, TopicState};

    use crate::catalog::{GroupRow, TokenRow};

    const NODE_1: i32 = 1;
    const NODE_2: i32 = 2;
    const EPOCH_1: u64 = 10;
    const EPOCH_2: u64 = 20;
    const EPOCH_3: u64 = 30;

    fn setup() -> MetadataState {
        let mut state = MetadataState::new();
        register(&mut state, NODE_1, EPOCH_1);
        register(&mut state, NODE_2, EPOCH_2);
        state
    }

    fn register(state: &mut MetadataState, node_id: i32, node_epoch: u64) {
        register_with_slots(state, node_id, node_epoch, 1);
    }

    fn register_with_slots(state: &mut MetadataState, node_id: i32, node_epoch: u64, slots: u32) {
        apply(
            state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(node_id),
                node_epoch,
                http_address: String::new(),
                slots,
                protocol_addresses: Default::default(),
                joining: false,
            },
        )
        .unwrap();
    }

    /// Any registered, unfenced node, for commands whose proposer the test
    /// is not about.
    fn unfenced(state: &MetadataState) -> Proposer {
        let node = state
            .nodes
            .values()
            .find(|node| !node.fenced())
            .expect("a node that is not fenced");
        Proposer::new(node.node_id, node.epoch)
    }

    #[test]
    fn writes_require_registered_node_epoch() {
        let mut state = setup();
        let err = apply(
            &mut state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(3, 1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
        let err = apply(
            &mut state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
    }

    #[test]
    fn stale_node_epoch_fenced_after_re_registration() {
        let mut state = setup();
        register(&mut state, NODE_1, EPOCH_3);
        let err = apply(
            &mut state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(NODE_1, EPOCH_1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);

        let reregistered = apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(NODE_1),
                node_epoch: EPOCH_1,
                http_address: String::new(),
                slots: 1,
                protocol_addresses: Default::default(),
                joining: false,
            },
        )
        .unwrap();
        assert_eq!(
            reregistered,
            MetadataResult::Node {
                node_id: NODE_1,
                epoch: EPOCH_3 + 1
            },
            "an older requested epoch gets one past the last epoch any node was given"
        );
        let err = apply(
            &mut state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(NODE_1, EPOCH_3),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
    }

    #[test]
    fn register_node_keeps_protocol_addresses_unless_replaced() {
        let addrs = |pairs: &[(&str, &str)]| -> std::collections::BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let mut state = MetadataState::new();
        apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(NODE_1),
                node_epoch: EPOCH_1,
                http_address: "http://n1:9090".into(),
                slots: 1,
                protocol_addresses: addrs(&[("kafka", "n1:9092")]),
                joining: false,
            },
        )
        .unwrap();
        assert_eq!(
            state
                .nodes
                .get(&NODE_1)
                .unwrap()
                .protocol_addresses
                .get("kafka")
                .map(String::as_str),
            Some("n1:9092")
        );

        // An empty map keeps the stored addresses across a re-register.
        apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(NODE_1),
                node_epoch: EPOCH_1 + 1,
                http_address: String::new(),
                slots: 2,
                protocol_addresses: Default::default(),
                joining: false,
            },
        )
        .unwrap();
        let node = state.nodes.get(&NODE_1).unwrap();
        assert_eq!(
            node.protocol_addresses.get("kafka").map(String::as_str),
            Some("n1:9092")
        );
        assert_eq!(node.http_address, "http://n1:9090");

        // A non-empty map replaces the stored addresses wholesale.
        apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(NODE_1),
                node_epoch: EPOCH_1 + 2,
                http_address: String::new(),
                slots: 2,
                protocol_addresses: addrs(&[("kafka", "n1:19092")]),
                joining: false,
            },
        )
        .unwrap();
        assert_eq!(
            state
                .nodes
                .get(&NODE_1)
                .unwrap()
                .protocol_addresses
                .get("kafka")
                .map(String::as_str),
            Some("n1:19092")
        );
    }

    #[test]
    fn allocate_producer_ids_advances_and_validates() {
        let mut state = setup();
        let allocate = |state: &mut MetadataState, count| {
            apply(
                state,
                &MetadataCommand::AllocateProducerIds {
                    proposer: Proposer::new(NODE_1, EPOCH_1),

                    count,
                },
            )
        };
        assert_eq!(allocate(&mut state, 3).unwrap(), MetadataResult::Id(0));
        assert_eq!(allocate(&mut state, 1).unwrap(), MetadataResult::Id(3));
        assert_eq!(state.counters.next_producer_id, 4);

        assert_eq!(allocate(&mut state, 0).unwrap_err().code(), 99);
        assert_eq!(
            allocate(&mut state, MAX_ALLOCATE_PRODUCER_IDS + 1)
                .unwrap_err()
                .code(),
            99
        );
        let err = apply(
            &mut state,
            &MetadataCommand::AllocateProducerIds {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 1),

                count: 1,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
        assert_eq!(state.counters.next_producer_id, 4);
    }

    fn group(name: &str, stream_id: u64) -> CatalogRow {
        CatalogRow::Group(GroupRow {
            name: name.into(),
            stream_id,
            shard_id: 0,
        })
    }

    fn topic(name: &str) -> CatalogRow {
        CatalogRow::Topic(Topic {
            id: TopicId([7; 16]),
            name: TopicName::parse(name).unwrap(),
            partitions: 3,
            content_type: "text/plain".into(),
            ttl_seconds: None,
            expires_at_ms: None,
            deadline_ms: None,
            closed: false,
            closed_by: None,
            retention: Retention::default(),
            state: TopicState::Ready,
            first_stream: 0,
            shards: Default::default(),
        })
    }

    fn create(state: &mut MetadataState, row: CatalogRow) -> Result<CatalogRow, MetadataError> {
        let created = apply(
            state,
            &MetadataCommand::CreateLog {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                row,
            },
        )?;
        match created {
            MetadataResult::Row(Some(row)) => Ok(*row),
            other => panic!("unexpected {other:?}"),
        }
    }

    fn put(state: &mut MetadataState, row: CatalogRow, expected: Expected) -> MetadataResult {
        apply(
            state,
            &MetadataCommand::PutCatalog {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                row,
                expected,
            },
        )
        .unwrap()
    }

    fn delete(
        state: &mut MetadataState,
        key: CatalogKey,
        expected: Option<CatalogRow>,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::DeleteCatalog {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key,
                expected,
            },
        )
    }

    fn creating(state: &mut MetadataState, name: &str) -> Topic {
        let CatalogRow::Topic(row) = topic(name) else {
            unreachable!()
        };
        let row = Topic {
            state: TopicState::Creating { node_id: NODE_2 },
            ..row
        };
        let created = apply(
            state,
            &MetadataCommand::CreateLog {
                proposer: Proposer::new(NODE_2, EPOCH_2),
                row: CatalogRow::Topic(row),
            },
        )
        .unwrap();
        match created {
            MetadataResult::Row(Some(row)) => match *row {
                CatalogRow::Topic(topic) => topic,
                other => panic!("unexpected {other:?}"),
            },
            other => panic!("unexpected {other:?}"),
        }
    }

    fn put_as(
        state: &mut MetadataState,
        proposer: Proposer,
        topic: &Topic,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::PutCatalog {
                proposer,
                row: CatalogRow::Topic(topic.clone()),
                expected: Expected::Any,
            },
        )
    }

    #[test]
    fn a_topic_row_changes_only_as_its_table_allows() {
        let mut state = setup();
        let creating = creating(&mut state, "/staged");
        let key = CatalogKey::Topic(creating.name.canonical().to_owned());
        let other = Proposer::new(NODE_1, EPOCH_1);
        let creator = Proposer::new(NODE_2, EPOCH_2);
        let ready = Topic {
            state: TopicState::Ready,
            ..creating.clone()
        };

        assert!(put_as(&mut state, other, &ready).is_err());
        assert!(matches!(
            delete(&mut state, key.clone(), None),
            Err(MetadataError::Redundant { .. })
        ));
        put_as(&mut state, creator, &ready).unwrap();

        let again = Topic {
            state: TopicState::Creating { node_id: NODE_1 },
            ..ready.clone()
        };
        assert!(put_as(&mut state, other, &again).is_err());
        let fewer = Topic {
            partitions: ready.partitions - 1,
            ..ready.clone()
        };
        assert!(put_as(&mut state, other, &fewer).is_err());
        let mut moved = ready.clone();
        moved.shards.insert(0, 9);
        assert!(put_as(&mut state, other, &moved).is_err());
        let mut renumbered = ready.clone();
        renumbered.first_stream += 1;
        assert!(put_as(&mut state, other, &renumbered).is_err());

        let mut grown = ready.clone();
        grown.partitions += 2;
        grown.shards.insert(ready.partitions, 9);
        put_as(&mut state, other, &grown).unwrap();
        let mut regrown = grown.clone();
        regrown.shards.insert(ready.partitions, 4);
        assert!(put_as(&mut state, other, &regrown).is_err());

        delete(&mut state, key, None).unwrap();
    }

    #[test]
    fn a_topic_whose_creator_is_gone_is_removed_by_any_node() {
        let mut state = setup();
        let creating = creating(&mut state, "/abandoned");
        let key = CatalogKey::Topic(creating.name.canonical().to_owned());
        assert!(delete(&mut state, key.clone(), None).is_err());

        fence(&mut state, NODE_2, EPOCH_2).unwrap();

        delete(&mut state, key, None).unwrap();
        assert!(state.topic(creating.name.canonical()).is_none());
    }

    #[test]
    fn catalog_put_keeps_an_existing_row_when_absent_is_expected() {
        let mut state = setup();

        let stored = put(&mut state, group("g", 1), Expected::Any);
        let kept = put(&mut state, group("g", 2), Expected::Absent);
        let added = put(&mut state, group("h", 2), Expected::Absent);

        assert_eq!(stored, MetadataResult::Row(Some(Box::new(group("g", 1)))));
        assert_eq!(kept, MetadataResult::Row(Some(Box::new(group("g", 1)))));
        assert_eq!(added, MetadataResult::Row(Some(Box::new(group("h", 2)))));
        assert_eq!(state.group("g").map(|row| row.stream_id), Some(1));
        assert_eq!(
            state.group_by_stream(2).map(|row| row.name.as_str()),
            Some("h")
        );
    }

    #[test]
    fn catalog_delete_returns_the_row_and_clears_its_index() {
        let mut state = setup();
        put(&mut state, group("g", 1), Expected::Any);

        let removed = delete(&mut state, CatalogKey::Group("g".into()), None).unwrap();
        let missing = delete(&mut state, CatalogKey::Group("g".into()), None).unwrap();

        assert_eq!(removed, MetadataResult::Row(Some(Box::new(group("g", 1)))));
        assert_eq!(missing, MetadataResult::Row(None));
        assert!(state.group_by_stream(1).is_none());
    }

    #[test]
    fn catalog_writes_with_an_expected_row_skip_a_changed_one() {
        let mut state = setup();
        put(&mut state, group("g", 1), Expected::Any);

        let stale_delete = delete(
            &mut state,
            CatalogKey::Group("g".into()),
            Some(group("g", 9)),
        );
        let stale_put = apply(
            &mut state,
            &MetadataCommand::PutCatalog {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                row: group("g", 3),
                expected: Expected::Row(Box::new(group("g", 9))),
            },
        );
        let swapped = put(
            &mut state,
            group("g", 3),
            Expected::Row(Box::new(group("g", 1))),
        );

        assert!(stale_delete.unwrap_err().is_redundant());
        assert!(stale_put.unwrap_err().is_redundant());
        assert_eq!(swapped, MetadataResult::Row(Some(Box::new(group("g", 3)))));
        assert_eq!(state.group("g").map(|row| row.stream_id), Some(3));
        assert!(state.group_by_stream(1).is_none());
    }

    fn heartbeat(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: u64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(node_id, node_epoch),
            },
        )
    }

    fn fence(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: u64,
    ) -> Result<MetadataResult, MetadataError> {
        let heartbeats = state.nodes.get(&node_id).map_or(0, |node| node.heartbeats);
        let proposer = unfenced(state);
        apply(
            state,
            &MetadataCommand::FenceNode {
                proposer,
                node_id,
                node_epoch,
                heartbeats,
            },
        )
    }

    const NODE_3: i32 = 3;

    fn register_joining(state: &mut MetadataState, node_id: i32, node_epoch: u64) {
        apply(
            state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(node_id),
                node_epoch,
                http_address: String::new(),
                slots: 1,
                protocol_addresses: Default::default(),
                joining: true,
            },
        )
        .unwrap();
    }

    #[test]
    fn a_node_moves_through_its_membership_by_the_table() {
        use Membership::{Active, Fenced, Joining};
        use MembershipEvent::{Fence, Join, Remove};

        let register = |joining| MembershipEvent::Register { joining };
        let table = [
            (None, register(true), Ok(Some(Joining))),
            (None, register(false), Ok(Some(Active))),
            (None, Join, Err(Refused)),
            (None, Fence, Err(Refused)),
            (None, Remove, Err(Refused)),
            (Some(Joining), register(true), Ok(Some(Joining))),
            (Some(Joining), register(false), Ok(Some(Active))),
            (Some(Joining), Join, Ok(Some(Active))),
            (Some(Joining), Fence, Ok(Some(Fenced))),
            (Some(Joining), Remove, Err(Refused)),
            (Some(Active), register(true), Ok(Some(Joining))),
            (Some(Active), register(false), Ok(Some(Active))),
            (Some(Active), Join, Ok(Some(Active))),
            (Some(Active), Fence, Ok(Some(Fenced))),
            (Some(Active), Remove, Err(Refused)),
            (Some(Fenced), register(true), Ok(Some(Joining))),
            (Some(Fenced), register(false), Ok(Some(Active))),
            (Some(Fenced), Join, Err(Refused)),
            (Some(Fenced), Fence, Err(Refused)),
            (Some(Fenced), Remove, Ok(None)),
        ];
        for (membership, event, next) in table {
            assert_eq!(
                next_membership(membership, event),
                next,
                "{membership:?} on {event:?}"
            );
        }
    }

    #[test]
    fn a_joining_node_is_given_no_shard_until_it_joins() {
        let mut state = setup();
        register_joining(&mut state, NODE_3, EPOCH_3);

        let taken = assign(&mut state, NODE_3, EPOCH_3, Some(NODE_3), 0);
        assert!(matches!(taken, Err(MetadataError::Unexpected { .. })));
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        let transferred = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_3), 1);
        assert!(matches!(transferred, Err(MetadataError::Unexpected { .. })));

        let join = MetadataCommand::JoinNode {
            proposer: Proposer::new(NODE_3, EPOCH_3),
        };
        apply(&mut state, &join).unwrap();

        assert_eq!(state.nodes[&NODE_3].membership, Membership::Active);
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_3), 1).unwrap();
        assert_eq!(state.shards()[&SHARD].node_id, Some(NODE_3));
    }

    #[test]
    fn a_node_that_registers_again_as_joining_keeps_the_shards_that_name_it() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();

        register_joining(&mut state, NODE_1, EPOCH_3);

        assert_eq!(state.nodes[&NODE_1].membership, Membership::Joining);
        let kept = assign(&mut state, NODE_1, EPOCH_3, Some(NODE_1), 1).unwrap();
        assert_eq!(kept, MetadataResult::Epoch(2));
        assert_eq!(state.shards()[&SHARD].node_id, Some(NODE_1));
    }

    #[test]
    fn a_registration_gets_an_epoch_no_node_had_before() {
        let mut state = MetadataState::new();
        let mut epoch_of = |node_id| {
            register(&mut state, node_id, 5);
            state.nodes[&node_id].epoch
        };

        assert_eq!(epoch_of(NODE_1), 5);
        assert_eq!(epoch_of(NODE_2), 6);
        assert_eq!(epoch_of(NODE_1), 7);
    }

    fn register_without_an_id(state: &mut MetadataState) -> Result<i32, MetadataError> {
        let registered = apply(
            state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: None,
                node_epoch: 1,
                http_address: String::new(),
                slots: 1,
                protocol_addresses: Default::default(),
                joining: false,
            },
        )?;
        match registered {
            MetadataResult::Node { node_id, .. } => Ok(node_id),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn an_epoch_that_leaves_no_room_for_later_registrations_is_refused() {
        let mut state = setup();
        let register = |state: &mut MetadataState, node_epoch| {
            apply(
                state,
                &MetadataCommand::RegisterNode {
                    wal: String::new(),
                    node_id: Some(NODE_1),
                    node_epoch,
                    http_address: String::new(),
                    slots: 1,
                    protocol_addresses: Default::default(),
                    joining: false,
                },
            )
        };

        assert!(register(&mut state, MAX_NODE_EPOCH + 1).is_err());
        assert!(register(&mut state, u64::MAX).is_err());
        assert_eq!(state.nodes[&NODE_1].epoch, EPOCH_1);

        register(&mut state, MAX_NODE_EPOCH).unwrap();
        register(&mut state, 1).unwrap();
        assert_eq!(state.nodes[&NODE_1].epoch, MAX_NODE_EPOCH + 1);
    }

    #[test]
    fn a_node_without_an_id_is_given_one_no_node_had_before() {
        let mut state = setup();

        let first = register_without_an_id(&mut state).unwrap();
        let second = register_without_an_id(&mut state).unwrap();
        assert_eq!(
            (first, second),
            (FIRST_ASSIGNED_NODE_ID, FIRST_ASSIGNED_NODE_ID + 1)
        );

        let epoch = state.nodes[&first].epoch;
        fence(&mut state, first, epoch).unwrap();
        let remove = MetadataCommand::RemoveNode {
            proposer: Proposer::new(NODE_1, EPOCH_1),
            node_id: first,
            node_epoch: epoch,
        };
        apply(&mut state, &remove).unwrap();

        let third = register_without_an_id(&mut state).unwrap();
        assert_eq!(third, FIRST_ASSIGNED_NODE_ID + 2);
    }

    #[test]
    fn a_node_cannot_bring_an_id_from_the_range_the_cluster_assigns() {
        let mut state = setup();
        let brought = apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(FIRST_ASSIGNED_NODE_ID),
                node_epoch: 1,
                http_address: String::new(),
                slots: 1,
                protocol_addresses: Default::default(),
                joining: false,
            },
        );

        assert!(matches!(brought, Err(MetadataError::Unexpected { .. })));
        assert!(!state.nodes.contains_key(&FIRST_ASSIGNED_NODE_ID));
    }

    #[test]
    fn a_fenced_node_is_removed_and_comes_back_at_a_later_epoch() {
        let mut state = setup();
        let remove = |state: &mut MetadataState, node_epoch| {
            apply(
                state,
                &MetadataCommand::RemoveNode {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    node_id: NODE_2,
                    node_epoch,
                },
            )
        };

        let live = remove(&mut state, EPOCH_2);
        assert!(matches!(live, Err(MetadataError::Redundant { .. })));
        fence(&mut state, NODE_2, EPOCH_2).unwrap();
        let earlier = remove(&mut state, EPOCH_1);
        assert!(matches!(earlier, Err(MetadataError::Redundant { .. })));

        remove(&mut state, EPOCH_2).unwrap();
        assert!(!state.nodes.contains_key(&NODE_2));

        register(&mut state, NODE_2, 1);
        assert_eq!(state.nodes[&NODE_2].epoch, EPOCH_2 + 1);
    }

    #[test]
    fn heartbeats_count_per_node() {
        let mut state = setup();
        let before = state.nodes[&NODE_2].heartbeats;

        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();
        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();

        assert_eq!(state.nodes[&NODE_2].heartbeats, before + 2);
        assert!(heartbeat(&mut state, NODE_2, EPOCH_2 - 1).is_err());
    }

    #[test]
    fn fenced_nodes_cannot_write_until_they_register_anew() {
        let mut state = setup();
        fence(&mut state, NODE_2, EPOCH_2).unwrap();

        assert!(heartbeat(&mut state, NODE_2, EPOCH_2).is_err());
        assert!(
            apply(
                &mut state,
                &MetadataCommand::Heartbeat {
                    proposer: Proposer::new(NODE_2, EPOCH_2),
                },
            )
            .is_err()
        );

        let reregistered = apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                wal: String::new(),
                node_id: Some(NODE_2),
                node_epoch: EPOCH_2,
                http_address: String::new(),
                slots: 1,
                protocol_addresses: Default::default(),
                joining: false,
            },
        )
        .unwrap();
        let registered = MetadataResult::Node {
            node_id: NODE_2,
            epoch: EPOCH_2 + 1,
        };
        assert_eq!(reregistered, registered);
        assert!(!state.nodes[&NODE_2].fenced());
        heartbeat(&mut state, NODE_2, EPOCH_2 + 1).unwrap();

        assert!(matches!(
            fence(&mut state, NODE_2, EPOCH_2),
            Err(MetadataError::Redundant { .. })
        ));
    }

    #[test]
    fn registration_keeps_the_wal_unless_replaced() {
        let mut state = MetadataState::new();
        let register_wal = |state: &mut MetadataState, epoch: u64, wal: &str| {
            apply(
                state,
                &MetadataCommand::RegisterNode {
                    wal: wal.to_owned(),
                    node_id: Some(NODE_1),
                    node_epoch: epoch,
                    http_address: String::new(),
                    slots: 1,
                    protocol_addresses: Default::default(),
                    joining: false,
                },
            )
            .unwrap();
        };

        register_wal(&mut state, EPOCH_1, "2@s3://wal/one");
        register_wal(&mut state, EPOCH_1, "");
        assert_eq!(state.nodes[&NODE_1].wal, "2@s3://wal/one");

        register_wal(&mut state, EPOCH_1 + 1, "2@s3://wal/two");
        assert_eq!(state.nodes[&NODE_1].wal, "2@s3://wal/two");
    }

    #[test]
    fn registration_does_not_count_as_a_heartbeat() {
        let mut state = setup();
        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();

        register_with_slots(&mut state, NODE_2, EPOCH_2, 3);

        assert_eq!(state.nodes[&NODE_2].heartbeats, 1);
        assert_eq!(state.nodes[&NODE_2].slots, 3);
    }

    #[test]
    fn a_new_log_is_given_the_next_run_of_streams() {
        let mut state = setup();
        let next = state.counters.next_log;

        let CatalogRow::Topic(orders) = create(&mut state, topic("/orders")).unwrap() else {
            panic!("a topic was created");
        };
        let CatalogRow::Group(workers) = create(&mut state, group("workers", 0)).unwrap() else {
            panic!("a group was created");
        };

        assert_eq!(Some(orders.first_stream), first_stream(next));
        assert_eq!(Some(workers.stream_id), first_stream(next + 1));
        assert_eq!(state.counters.next_log, next + 2);
        assert_eq!(state.topic_by_stream(orders.first_stream), Some(&orders));
        assert_eq!(state.group_by_stream(workers.stream_id), Some(&workers));
        assert_eq!(orders.stream(2), Some(orders.first_stream + 2));
    }

    #[test]
    fn a_name_that_is_taken_keeps_its_log() {
        let mut state = setup();
        let first = create(&mut state, topic("/orders")).unwrap();
        let next = state.counters.next_log;

        let CatalogRow::Topic(mut other) = topic("/orders") else {
            unreachable!();
        };
        other.id = TopicId([9; 16]);
        other.partitions = 12;
        let kept = create(&mut state, CatalogRow::Topic(other)).unwrap();

        assert_eq!(kept, first);
        assert_eq!(state.counters.next_log, next);
    }

    #[test]
    fn only_a_node_that_is_not_fenced_creates_a_topic_or_a_group() {
        let mut state = setup();
        let before = state.clone();

        let token = CatalogRow::Token(TokenRow {
            token_id: "t".into(),
            verifier: Vec::new(),
            scope: serde_json::Value::Null,
            created_at_ms: 0,
            issued_by: None,
            expires_at_ms: None,
        });
        assert_eq!(create(&mut state, token).unwrap_err().code(), 99);

        let stale = apply(
            &mut state,
            &MetadataCommand::CreateLog {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 1),
                row: topic("/orders"),
            },
        );
        assert_eq!(stale.unwrap_err().code(), 5);
        assert_eq!(state, before);
    }

    #[test]
    fn a_topic_keeps_the_streams_it_was_given() {
        let mut state = setup();
        let CatalogRow::Topic(created) = create(&mut state, topic("/orders")).unwrap() else {
            unreachable!();
        };

        let grown = Topic {
            partitions: 5,
            ..created.clone()
        };
        put(&mut state, CatalogRow::Topic(grown), Expected::Any);
        let moved = Topic {
            first_stream: created.first_stream + 1,
            ..created.clone()
        };
        let refused = apply(
            &mut state,
            &MetadataCommand::PutCatalog {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                row: CatalogRow::Topic(moved),
                expected: Expected::Any,
            },
        );

        assert_eq!(refused.unwrap_err().code(), 99);
        assert_eq!(state.topic("orders").map(|topic| topic.partitions), Some(5));
    }

    #[test]
    fn a_fenced_node_cannot_fence_or_write() {
        let mut state = setup();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        let before = state.clone();

        let fenced = Proposer::new(NODE_1, EPOCH_1);
        for command in [
            MetadataCommand::FenceNode {
                proposer: fenced,
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: state.nodes[&NODE_2].heartbeats,
            },
            MetadataCommand::PutCatalog {
                proposer: fenced,
                row: group("g", 1),
                expected: Expected::Any,
            },
            MetadataCommand::SetNodeSlots {
                proposer: fenced,
                node_id: NODE_2,
                slots: 5,
            },
        ] {
            let err = apply(&mut state, &command).unwrap_err();
            assert_eq!(err.code(), 5, "{command:?}");
        }
        assert_eq!(state, before);
    }

    #[test]
    fn a_fence_only_lands_on_the_node_the_proposer_saw() {
        let mut state = setup();
        let seen = state.nodes[&NODE_2].heartbeats;
        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();

        let stale = apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: seen,
            },
        );
        assert!(matches!(stale, Err(MetadataError::Redundant { .. })));
        assert!(!state.nodes[&NODE_2].fenced());

        fence(&mut state, NODE_2, EPOCH_2).unwrap();
        assert!(state.nodes[&NODE_2].fenced());
    }

    #[test]
    fn a_node_leaving_fences_itself_whatever_heartbeats_landed() {
        let mut state = setup();
        let seen = state.nodes[&NODE_2].heartbeats;
        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();

        apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: Proposer::new(NODE_2, EPOCH_2),
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: seen,
            },
        )
        .unwrap();

        assert!(state.nodes[&NODE_2].fenced());
    }

    #[test]
    fn slots_change_without_touching_the_registration() {
        let mut state = setup();
        apply(
            &mut state,
            &MetadataCommand::SetNodeSlots {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                node_id: NODE_2,
                slots: 4,
            },
        )
        .unwrap();

        let node = &state.nodes[&NODE_2];
        assert_eq!((node.slots, node.epoch), (4, EPOCH_2));
        let unknown = apply(
            &mut state,
            &MetadataCommand::SetNodeSlots {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                node_id: 99,
                slots: 1,
            },
        );
        assert!(unknown.is_err());
    }

    const SHARD: u64 = 5;

    fn assign(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: u64,
        target: Option<i32>,
        expected_epoch: u64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::AssignShards {
                proposer: Proposer::new(node_id, node_epoch),
                assignments: vec![ShardAssignment {
                    shard_id: SHARD,
                    node_id: target,
                    expected_epoch,
                }],
            },
        )
        .and_then(|result| match result {
            MetadataResult::Epochs(mut epochs) => epochs.remove(0).map(MetadataResult::Epoch),
            other => panic!("unexpected {other:?}"),
        })
    }

    fn object(object_id: u64, sequence: u64) -> Object {
        Object {
            object_id,
            size: 100,
            attributes: ObjectAttributes::default(),
            first: sequence,
            last: sequence,
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: 0,
            highest_stream: 1 << 40,
        }
    }

    fn commit(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: u64,
        epoch: u64,
        change: Change,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::CommitShards {
                proposer: Proposer::new(node_id, node_epoch),
                changes: vec![ShardChange {
                    shard_id: SHARD,
                    epoch,
                    change,
                }],
                now_ms: 1_000,
            },
        )
        .and_then(|result| match result {
            MetadataResult::Shards(mut answers) => answers.remove(0).map(|()| MetadataResult::Unit),
            other => panic!("unexpected {other:?}"),
        })
    }

    #[test]
    fn one_assignment_answers_for_each_shard() {
        let mut state = setup();
        let other = SHARD + 1;
        let take = |node_id, node_epoch, shards: &[u64]| MetadataCommand::AssignShards {
            proposer: Proposer::new(node_id, node_epoch),
            assignments: shards
                .iter()
                .map(|shard_id| ShardAssignment {
                    shard_id: *shard_id,
                    node_id: Some(node_id),
                    expected_epoch: 0,
                })
                .collect(),
        };
        apply(&mut state, &take(NODE_2, EPOCH_2, &[other])).unwrap();

        let result = apply(&mut state, &take(NODE_1, EPOCH_1, &[SHARD, other])).unwrap();

        let MetadataResult::Epochs(epochs) = result else {
            panic!("unexpected {result:?}");
        };
        assert_eq!(epochs[0], Ok(1));
        assert!(matches!(epochs[1], Err(MetadataError::ShardFenced { .. })));
        assert_eq!(state.shards[&SHARD].node_id, Some(NODE_1));
        assert_eq!(state.shards[&other].node_id, Some(NODE_2));
    }

    #[test]
    fn one_commit_answers_for_each_shard_and_keeps_what_was_refused_out() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        state.put_prepared(7, i64::MAX);
        state.put_prepared(8, i64::MAX);
        let other = SHARD + 1;
        let adding = |shard_id, epoch, object_id| ShardChange {
            shard_id,
            epoch,
            change: Change {
                added: vec![object(object_id, 0)],
                ..Change::default()
            },
        };

        let result = apply(
            &mut state,
            &MetadataCommand::CommitShards {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                changes: vec![adding(SHARD, 1, 7), adding(other, 1, 8)],
                now_ms: 1_000,
            },
        )
        .unwrap();

        let MetadataResult::Shards(answers) = result else {
            panic!("unexpected {result:?}");
        };
        assert_eq!(answers[0], Ok(()));
        assert!(matches!(answers[1], Err(MetadataError::ShardFenced { .. })));
        assert_eq!(state.objects_of(SHARD).count(), 1);
        assert_eq!(state.objects_of(other).count(), 0);
    }

    #[test]
    fn the_shard_count_is_set_once() {
        let mut state = setup();
        let set = |state: &mut MetadataState, count| {
            apply(
                state,
                &MetadataCommand::SetShards {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    count,
                },
            )
        };

        assert!(set(&mut state, 0).is_err());
        assert_eq!(set(&mut state, 64).unwrap(), MetadataResult::Count(64));
        assert_eq!(set(&mut state, 256).unwrap(), MetadataResult::Count(64));
        assert_eq!(state.counters().shards, 64);
    }

    #[test]
    fn a_node_takes_a_free_shard_and_each_change_raises_its_epoch() {
        let mut state = setup();
        let taken = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        assert_eq!(taken, MetadataResult::Epoch(1));

        let stale = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_2), 0);
        assert!(matches!(
            stale,
            Err(MetadataError::ShardFenced { epoch: 1, .. })
        ));

        let released = assign(&mut state, NODE_1, EPOCH_1, None, 1).unwrap();
        assert_eq!(released, MetadataResult::Epoch(2));
        let retaken = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_2), 2).unwrap();
        assert_eq!(retaken, MetadataResult::Epoch(3));
        assert_eq!(state.shards()[&SHARD].node_id, Some(NODE_2));
    }

    #[test]
    fn a_shard_held_by_a_node_that_is_not_fenced_is_left_to_it() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();

        let taken = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_2), 1);
        assert!(matches!(taken, Err(MetadataError::ShardFenced { .. })));
        let freed = assign(&mut state, NODE_2, EPOCH_2, None, 1);
        assert!(matches!(freed, Err(MetadataError::ShardFenced { .. })));
        assert_eq!(state.shards()[&SHARD].epoch, 1);
    }

    #[test]
    fn a_holder_keeps_its_shard_or_hands_it_to_an_active_node() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();

        let kept = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 1).unwrap();
        assert_eq!(kept, MetadataResult::Epoch(2));
        let unknown = assign(&mut state, NODE_1, EPOCH_1, Some(99), 2);
        assert!(matches!(unknown, Err(MetadataError::Unexpected { .. })));

        let given = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_2), 2).unwrap();
        assert_eq!(given, MetadataResult::Epoch(3));
        assert_eq!(state.shards()[&SHARD].node_id, Some(NODE_2));

        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        let back = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_1), 3);
        assert!(matches!(back, Err(MetadataError::Unexpected { .. })));
    }

    #[test]
    fn a_free_shard_is_only_taken_by_a_node_for_itself() {
        let mut state = setup();

        let given = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_2), 0);
        assert!(matches!(given, Err(MetadataError::Unexpected { .. })));
        let freed = assign(&mut state, NODE_1, EPOCH_1, None, 0);
        assert!(matches!(freed, Err(MetadataError::Unexpected { .. })));
        assert!(state.shards().is_empty());
    }

    #[test]
    fn a_fenced_nodes_shard_stays_its_own_until_it_is_freed() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();

        let taken = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_2), 1);
        assert!(matches!(taken, Err(MetadataError::Unexpected { .. })));

        let raised = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_1), 1).unwrap();
        assert_eq!(raised, MetadataResult::Epoch(2));
        assert_eq!(state.shards()[&SHARD].node_id, Some(NODE_1));

        let freed = assign(&mut state, NODE_2, EPOCH_2, None, 2).unwrap();
        assert_eq!(freed, MetadataResult::Epoch(3));
        assert_eq!(state.shards()[&SHARD].node_id, None);
        assign(&mut state, NODE_2, EPOCH_2, Some(NODE_2), 3).unwrap();
    }

    #[test]
    fn a_node_back_from_a_fence_takes_its_shards_again() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        assign(&mut state, NODE_2, EPOCH_2, Some(NODE_1), 1).unwrap();

        register(&mut state, NODE_1, EPOCH_3);
        let raised = assign(&mut state, NODE_2, EPOCH_2, Some(NODE_1), 2);
        assert!(matches!(raised, Err(MetadataError::ShardFenced { .. })));
        let back = assign(&mut state, NODE_1, EPOCH_3, Some(NODE_1), 2).unwrap();
        assert_eq!(back, MetadataResult::Epoch(3));
    }

    #[test]
    fn leased_ids_are_consecutive_and_wait_until_used() {
        let mut state = setup();
        let prepare = |state: &mut MetadataState, count| {
            apply(
                state,
                &MetadataCommand::PrepareObjects {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    count,
                    ttl_ms: 500,
                    now_ms: 1_000,
                },
            )
        };
        assert_eq!(prepare(&mut state, 3).unwrap(), MetadataResult::Id(0));
        assert_eq!(prepare(&mut state, 2).unwrap(), MetadataResult::Id(3));
        assert!(prepare(&mut state, 0).is_err());
        assert_eq!(state.prepared.len(), 5);
        assert_eq!(state.prepared.get(&4), Some(&1_500));
    }

    #[test]
    fn an_object_whose_id_was_swept_is_not_added() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        let proposer = Proposer::new(NODE_1, EPOCH_1);
        let prepare = MetadataCommand::PrepareObjects {
            proposer,
            count: 1,
            ttl_ms: 1_000,
            now_ms: 0,
        };
        let MetadataResult::Id(object_id) = apply(&mut state, &prepare).unwrap() else {
            panic!("expected an id");
        };
        let added = || Change {
            added: vec![object(object_id, 0)],
            ..Change::default()
        };

        assert_eq!(state.removed(1_000, 10), vec![object_id]);
        let sweep = MetadataCommand::DeleteObjects {
            proposer,
            object_ids: vec![object_id],
        };
        apply(&mut state, &sweep).unwrap();
        let late = commit(&mut state, NODE_1, EPOCH_1, 1, added());

        assert!(matches!(late, Err(MetadataError::Unexpected { .. })));
        assert_eq!(state.objects_of(SHARD).count(), 0);
    }

    #[test]
    fn an_object_whose_id_is_past_its_deadline_is_not_added() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        state.put_prepared(7, 1_000);
        state.put_prepared(8, 1_001);
        let added = |object_id| Change {
            added: vec![object(object_id, 0)],
            ..Change::default()
        };

        let late = commit(&mut state, NODE_1, EPOCH_1, 1, added(7));
        let in_time = commit(&mut state, NODE_1, EPOCH_1, 1, added(8));

        assert!(matches!(late, Err(MetadataError::Unexpected { .. })));
        in_time.unwrap();
        assert_eq!(state.objects_of(SHARD).count(), 1);
    }

    #[test]
    fn a_shard_changes_only_at_its_current_epoch() {
        let mut state = setup();
        state.put_prepared(7, i64::MAX);
        state.put_prepared(8, i64::MAX);
        let added = || Change {
            added: vec![object(7, 0)],
            ..Change::default()
        };
        let untaken = commit(&mut state, NODE_1, EPOCH_1, 0, added());
        assert!(matches!(untaken, Err(MetadataError::ShardFenced { .. })));

        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        let stale = commit(&mut state, NODE_1, EPOCH_1, 0, added());
        assert!(matches!(stale, Err(MetadataError::ShardFenced { .. })));
        assert_eq!(state.objects_of(SHARD).count(), 0);

        let other = commit(&mut state, NODE_2, EPOCH_2, 1, added());
        assert!(matches!(other, Err(MetadataError::ShardFenced { .. })));
        commit(&mut state, NODE_1, EPOCH_1, 1, added()).unwrap();
        assert_eq!(state.objects_of(SHARD).count(), 1);

        let replayed = || Change {
            added: vec![object(8, 1)],
            ..Change::default()
        };
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        assign(&mut state, NODE_2, EPOCH_2, Some(NODE_1), 1).unwrap();
        commit(&mut state, NODE_2, EPOCH_2, 2, replayed()).unwrap();
        assert_eq!(state.objects_of(SHARD).count(), 2);

        register(&mut state, NODE_1, EPOCH_3);
        let zombie = commit(&mut state, NODE_1, EPOCH_3, 1, added());
        assert!(matches!(zombie, Err(MetadataError::ShardFenced { .. })));
        let late = Change {
            added: vec![object(9, 2)],
            ..Change::default()
        };
        let overtaken = commit(&mut state, NODE_2, EPOCH_2, 2, late);
        assert!(matches!(overtaken, Err(MetadataError::ShardFenced { .. })));
    }

    #[test]
    fn a_free_shard_takes_no_change() {
        let mut state = setup();
        let epoch = assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        assert_eq!(epoch, MetadataResult::Epoch(1));
        assign(&mut state, NODE_1, EPOCH_1, None, 1).unwrap();

        let added = Change {
            added: vec![object(7, 0)],
            ..Change::default()
        };
        let free = commit(&mut state, NODE_1, EPOCH_1, 2, added);
        assert!(matches!(free, Err(MetadataError::ShardFenced { .. })));
    }

    #[test]
    fn a_commit_swaps_objects_uses_prepared_ids_and_queues_what_it_drops() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        apply(
            &mut state,
            &MetadataCommand::PrepareObjects {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                count: 3,
                ttl_ms: 5_000,
                now_ms: 0,
            },
        )
        .unwrap();

        let uploads = Change {
            added: vec![object(0, 0), object(1, 1)],
            ..Change::default()
        };
        commit(&mut state, NODE_1, EPOCH_1, 1, uploads).unwrap();
        assert_eq!(state.prepared.len(), 1);

        let mut merged = object(2, 0);
        merged.last = 1;
        let merge = Change {
            added: vec![merged],
            removed: vec![0, 1],
            ..Change::default()
        };
        commit(&mut state, NODE_1, EPOCH_1, 1, merge.clone()).unwrap();
        let objects: Vec<u64> = state.objects_of(SHARD).map(|row| row.object_id).collect();
        assert_eq!(objects, vec![2]);
        assert_eq!(
            state.objects_of(SHARD).next().unwrap().object(),
            merge.added[0]
        );
        let dropped: Vec<Destroyed> = state.mark_destroyed.values().copied().collect();
        assert_eq!(dropped.len(), 2);
        assert!(dropped.iter().all(|destroyed| destroyed.at_ms == 1_000));

        commit(&mut state, NODE_1, EPOCH_1, 1, merge.clone()).unwrap();
        let objects: Vec<u64> = state.objects_of(SHARD).map(|row| row.object_id).collect();
        assert_eq!(
            objects,
            vec![2],
            "a retry of a change that landed does nothing"
        );
        assert_eq!(state.mark_destroyed.len(), 2);

        let mut other = merge.clone();
        other.added[0].size += 1;
        let clash = commit(&mut state, NODE_1, EPOCH_1, 1, other);
        assert!(matches!(clash, Err(MetadataError::Unexpected { .. })));

        let never_there = Change {
            removed: vec![77],
            ..Change::default()
        };
        let bogus = commit(&mut state, NODE_1, EPOCH_1, 1, never_there);
        assert!(matches!(bogus, Err(MetadataError::Unexpected { .. })));
        let half = Change {
            added: vec![object(5, 2)],
            removed: vec![0],
            ..Change::default()
        };
        let missing = commit(&mut state, NODE_1, EPOCH_1, 1, half);
        assert!(matches!(missing, Err(MetadataError::Unexpected { .. })));
        assert_eq!(state.mark_destroyed.len(), 2);

        apply(
            &mut state,
            &MetadataCommand::DeleteObjects {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                object_ids: vec![0, 1],
            },
        )
        .unwrap();
        assert!(state.mark_destroyed.is_empty());
    }

    #[test]
    fn a_commit_records_trims_and_clears_them() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        let trim = |offset| Change {
            trimmed: vec![Trim {
                stream_id: 9,
                offset,
            }],
            ..Change::default()
        };

        commit(&mut state, NODE_1, EPOCH_1, 1, trim(40)).unwrap();
        commit(&mut state, NODE_1, EPOCH_1, 1, trim(60)).unwrap();
        assert_eq!(state.trims_of(SHARD).collect::<Vec<_>>(), vec![(9, 60)]);
        assert_eq!(state.trims_of(SHARD + 1).count(), 0);

        commit(&mut state, NODE_1, EPOCH_1, 1, trim(50)).unwrap();
        assert_eq!(state.trims_of(SHARD).collect::<Vec<_>>(), vec![(9, 60)]);

        let finished_trims = |offset| Change {
            finished_trims: vec![Trim {
                stream_id: 9,
                offset,
            }],
            ..Change::default()
        };
        commit(&mut state, NODE_1, EPOCH_1, 1, finished_trims(40)).unwrap();
        assert_eq!(
            state.trims_of(SHARD).collect::<Vec<_>>(),
            vec![(9, 60)],
            "a trim that moved on since the rewrite was planned stays"
        );
        commit(&mut state, NODE_1, EPOCH_1, 1, finished_trims(60)).unwrap();
        assert_eq!(state.trims_of(SHARD).count(), 0);
    }

    fn put_producers(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: u64,
        epoch: u64,
        stream_id: u64,
        end: u64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::PutProducers {
                proposer: Proposer::new(node_id, node_epoch),
                shard_id: SHARD,
                epoch,
                stream_id,
                row: ProducersRow {
                    end,
                    checkpoint: vec![1],
                },
            },
        )
    }

    #[test]
    fn producer_state_is_kept_only_by_the_node_that_writes_its_shard() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();

        let stale = put_producers(&mut state, NODE_1, EPOCH_1, 0, 9, 40);
        assert!(matches!(stale, Err(MetadataError::ShardFenced { .. })));
        let other = put_producers(&mut state, NODE_2, EPOCH_2, 1, 9, 40);
        assert!(matches!(other, Err(MetadataError::ShardFenced { .. })));
        assert!(state.producers(9).is_none());

        put_producers(&mut state, NODE_1, EPOCH_1, 1, 9, 40).unwrap();
        put_producers(&mut state, NODE_1, EPOCH_1, 1, 9, 60).unwrap();
        assert_eq!(state.producers(9).map(|row| row.end), Some(60));
    }

    #[test]
    fn a_topics_producer_state_goes_with_the_topic() {
        let mut state = setup();
        assign(&mut state, NODE_1, EPOCH_1, Some(NODE_1), 0).unwrap();
        let created = create(&mut state, topic("kept")).unwrap();
        let CatalogRow::Topic(row) = &created else {
            unreachable!()
        };
        let (first, end) = streams(row);
        for stream_id in [first, end - 1, end] {
            put_producers(&mut state, NODE_1, EPOCH_1, 1, stream_id, 40).unwrap();
        }

        delete(&mut state, created.key(), Some(created.clone())).unwrap();

        assert!(state.producers(first).is_none());
        assert!(state.producers(end - 1).is_none());
        assert!(state.producers(end).is_some(), "another log's stream");
    }
}
