//! The state transition function: `apply(state, command) -> result`.
//!
//! Every command but `RegisterNode` is checked against its proposer first: a
//! node that is unregistered, fenced, or behind its current epoch changes
//! nothing. Fencing, idempotency and cascade rules all live in this one pure function.
//! It is deterministic and synchronous. No clock (`now_ms` rides in the
//! command), no I/O, no locks. So the same state and command always produce
//! the same next state and result.

use s3stream::{
    CommitStreamSetObjectRequest, CompactOperations, CompactStreamObjectRequest, NOOP_OBJECT_ID,
    S3ObjectMetadata, S3ObjectType, StreamObject, StreamOffsetRange, StreamState,
};

use crate::command::{MetadataCommand, MetadataResult, Proposer, Registration};
use crate::error::MetadataError;
use crate::state::{
    MetadataState, NodeRow, PendingTransfer, StreamObjectRow, StreamRow, StreamSetObjectRow,
};

/// Apply one command. On `Ok` the state advanced, on `Err` it is untouched.
///
/// (single-command path, batching is a
/// sink-level concern, not a state-machine concern).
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
        MetadataCommand::RegisterNode(registration) => register_node(state, registration),
        MetadataCommand::SetNodeSlots { node_id, slots, .. } => {
            set_node_slots(state, *node_id, *slots)
        }
        MetadataCommand::Heartbeat { proposer } => heartbeat(state, proposer.node_id),
        MetadataCommand::FenceNode {
            proposer,
            node_id,
            node_epoch,
            heartbeats,
        } => fence_node(state, *proposer, *node_id, *node_epoch, *heartbeats),
        MetadataCommand::ReleaseNode {
            node_id,
            node_epoch,
            ..
        } => release_node(state, *node_id, *node_epoch),
        MetadataCommand::PlaceStream {
            stream_id, node_id, ..
        } => place_stream(state, *stream_id, *node_id),
        MetadataCommand::CreateStream { .. } => create_stream(state),
        MetadataCommand::CreateStreams { count, .. } => create_streams(state, *count),
        MetadataCommand::OpenStream {
            proposer,
            stream_id,
            epoch,
        } => open_stream(state, proposer.node_id, *stream_id, *epoch),
        MetadataCommand::TrimStream {
            proposer,
            stream_id,
            epoch,
            new_start_offset,
        } => trim_stream(
            state,
            proposer.node_id,
            *stream_id,
            *epoch,
            *new_start_offset,
        ),
        MetadataCommand::CloseStream {
            proposer,
            stream_id,
            epoch,
        } => close_stream(state, proposer.node_id, *stream_id, *epoch),
        MetadataCommand::DeleteStream {
            proposer,
            stream_id,
            epoch,
        } => delete_stream(state, proposer.node_id, *stream_id, *epoch),
        MetadataCommand::PrepareObject {
            count,
            ttl_ms,
            now_ms,
            ..
        } => prepare_object(state, *count, *ttl_ms, *now_ms),
        MetadataCommand::CommitStreamSetObject {
            proposer,
            request,
            now_ms,
        } => commit_stream_set_object(state, proposer.node_id, request, *now_ms),
        MetadataCommand::CompactStreamObject {
            request, now_ms, ..
        } => compact_stream_object(state, request, *now_ms),
        MetadataCommand::ExpirePreparedObjects { now_ms, .. } => {
            expire_prepared_objects(state, *now_ms)
        }
        MetadataCommand::CleanDestroyedObjects { object_ids, .. } => {
            clean_destroyed_objects(state, object_ids)
        }
        MetadataCommand::PutKv { key, value, .. } => put_kv(state, key, value),
        MetadataCommand::PutKvIfAbsent { key, value, .. } => put_kv_if_absent(state, key, value),
        MetadataCommand::DeleteKv { key, .. } => delete_kv(state, key),
        MetadataCommand::DeleteKvIfMatches { key, expected, .. } => {
            delete_kv_if_matches(state, key, expected)
        }
        MetadataCommand::PutKvIfMatches {
            key,
            expected,
            value,
            ..
        } => put_kv_if_matches(state, key, expected, value),
        MetadataCommand::TransferStream {
            stream_id,
            from_node,
            to_node,
            ..
        } => transfer_stream(state, *stream_id, *from_node, *to_node),
        MetadataCommand::CompleteTransfer {
            stream_id, epoch, ..
        } => complete_transfer(state, *stream_id, *epoch),
        MetadataCommand::AllocateProducerIds { count, .. } => allocate_producer_ids(state, *count),
    }
}

fn register_node(
    state: &mut MetadataState,
    registration: &Registration,
) -> Result<MetadataResult, MetadataError> {
    let Registration {
        node_id,
        node_epoch,
        http_address,
        slots,
        protocol_addresses,
        wal,
        timeout,
    } = registration.clone();
    let stored = state.nodes.get(&node_id).cloned();
    let stored = stored.as_ref();

    let wal = kept(wal, stored.map(|node| &node.wal));

    let epoch = match stored {
        Some(node) => node_epoch.max(node.epoch + 1),
        None => node_epoch,
    };
    state.nodes.insert(
        node_id,
        NodeRow {
            node_id,
            epoch,
            http_address: kept(http_address, stored.map(|node| &node.http_address)),
            slots,
            protocol_addresses: kept(
                protocol_addresses,
                stored.map(|node| &node.protocol_addresses),
            ),
            wal,
            timeout,
            heartbeats: stored.map_or(0, |node| node.heartbeats),
            fenced: false,
        },
    );
    Ok(MetadataResult::Id(epoch as u64))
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
    proposer: Option<Proposer>,
    node_id: i32,
    node_epoch: i64,
    heartbeats: u64,
) -> Result<MetadataResult, MetadataError> {
    let leaving = proposer == Some(Proposer::new(node_id, node_epoch));
    match state.nodes.get_mut(&node_id) {
        None => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} is not registered"),
        }),
        Some(node)
            if node.fenced
                || node.epoch != node_epoch
                || (!leaving && node.heartbeats != heartbeats) =>
        {
            Err(MetadataError::Redundant {
                message: format!(
                    "node {node_id} is no longer at epoch {node_epoch} with {heartbeats} heartbeats"
                ),
            })
        }
        Some(node) => {
            node.fenced = true;
            Ok(MetadataResult::Unit)
        }
    }
}

fn release_node(
    state: &mut MetadataState,
    node_id: i32,
    node_epoch: i64,
) -> Result<MetadataResult, MetadataError> {
    let fenced = state
        .nodes
        .get(&node_id)
        .is_some_and(|node| node.fenced && node.epoch == node_epoch);
    if !fenced {
        return Err(MetadataError::Redundant {
            message: format!("node {node_id} is not fenced at epoch {node_epoch}"),
        });
    }

    let open: Vec<u64> = state
        .opening_by_node
        .range((node_id, 0)..=(node_id, u64::MAX))
        .map(|((_, stream_id), ())| *stream_id)
        .collect();
    for stream_id in &open {
        let stream = require_stream(state, *stream_id)?;

        state.put_stream(StreamRow {
            state: StreamState::Closed,
            ..stream
        });
    }

    Ok(MetadataResult::Count(open.len() as u64))
}

fn kept<T: Clone + Default + PartialEq>(given: T, stored: Option<&T>) -> T {
    match stored {
        Some(stored) if given == T::default() => stored.clone(),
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
        Some(node) if node.fenced => Err(MetadataError::NodeEpochMismatch {
            node_id,
            message: format!("node {node_id} epoch {node_epoch} is fenced"),
        }),
        Some(_) => Ok(()),
    }
}

/// Only a stream's owner changes its lifecycle, unless that owner is fenced,
/// which is how failover recovers a dead node's streams.
fn check_owner(
    state: &MetadataState,
    stream: &StreamRow,
    node_id: i32,
) -> Result<(), MetadataError> {
    let owner_live = state
        .nodes
        .get(&stream.node_id)
        .is_some_and(|node| !node.fenced);
    if stream.node_id == node_id || !owner_live {
        return Ok(());
    }

    Err(MetadataError::StreamFenced {
        stream_id: stream.stream_id,
        epoch: stream.epoch,
        message: format!(
            "stream {} is owned by node {}, not node {node_id}",
            stream.stream_id, stream.node_id
        ),
    })
}

fn create_stream(state: &mut MetadataState) -> Result<MetadataResult, MetadataError> {
    let stream_id = state.next_stream_id;
    state.next_stream_id += 1;
    state.put_stream(StreamRow {
        stream_id,
        epoch: -1,
        start_offset: 0,
        end_offset: 0,
        state: StreamState::Closed,
        node_id: -1,
        stored_bytes: 0,
    });
    Ok(MetadataResult::Id(stream_id))
}

/// Bounds one log row.
const MAX_CREATE_STREAMS: u32 = 4096;

/// Batched create. Ids are consecutive starting at the returned first id.
fn create_streams(state: &mut MetadataState, count: u32) -> Result<MetadataResult, MetadataError> {
    if count == 0 {
        return Err(MetadataError::Unexpected {
            message: "create count must be positive".into(),
        });
    }
    if count > MAX_CREATE_STREAMS {
        return Err(MetadataError::Unexpected {
            message: format!("create count {count} exceeds {MAX_CREATE_STREAMS}"),
        });
    }
    let first = state.next_stream_id;
    for stream_id in first..first + count as u64 {
        state.put_stream(StreamRow {
            stream_id,
            epoch: -1,
            start_offset: 0,
            end_offset: 0,
            state: StreamState::Closed,
            node_id: -1,
            stored_bytes: 0,
        });
    }
    state.next_stream_id = first + count as u64;
    Ok(MetadataResult::Id(first))
}

/// A stream that is OPENED, or CLOSED on a live node, keeps its node.
/// Otherwise it goes to the requested node, or to the least loaded one.
fn place_stream(
    state: &mut MetadataState,
    stream_id: u64,
    requested: Option<i32>,
) -> Result<MetadataResult, MetadataError> {
    let stream = require_stream(state, stream_id)?;

    let owner_live = state
        .nodes
        .get(&stream.node_id)
        .is_some_and(|node| !node.fenced);
    if stream.state == StreamState::Opened || owner_live {
        return Ok(MetadataResult::Id(stream.node_id as u64));
    }

    let winner = match requested {
        Some(node_id) => state
            .nodes
            .get(&node_id)
            .is_some_and(|node| node.slots >= 1 && !node.fenced)
            .then_some(node_id),
        None => least_loaded(state),
    };
    let Some(winner) = winner else {
        return Err(MetadataError::NoLiveNode {
            message: format!("no live node with slots can take stream {stream_id}"),
        });
    };

    state.put_stream(StreamRow {
        node_id: winner,
        ..stream
    });
    Ok(MetadataResult::Id(winner as u64))
}

/// The live registered node with the lowest `(opening + placed) / slots`
/// score (×1000 for integer arithmetic), tie-breaking on lowest `node_id`.
fn least_loaded(state: &MetadataState) -> Option<i32> {
    let mut winner: Option<(i32, u64)> = None;
    for (node_id, node) in state.nodes.iter() {
        if node.slots < 1 || node.fenced {
            continue;
        }
        let streams = state.streams_by_node.get(node_id).copied().unwrap_or(0);
        let score = streams * 1000 / node.slots as u64;
        match winner {
            None => winner = Some((*node_id, score)),
            Some((best_id, best_score))
                if score < best_score || (score == best_score && *node_id < best_id) =>
            {
                winner = Some((*node_id, score));
            }
            _ => {}
        }
    }
    winner.map(|(node_id, _)| node_id)
}

fn require_stream(state: &MetadataState, stream_id: u64) -> Result<StreamRow, MetadataError> {
    state
        .streams
        .get(&stream_id)
        .copied()
        .ok_or(MetadataError::StreamNotExist { stream_id })
}

fn open_stream(
    state: &mut MetadataState,
    node_id: i32,
    stream_id: u64,
    epoch: i64,
) -> Result<MetadataResult, MetadataError> {
    let stream = require_stream(state, stream_id)?;

    if stream.epoch > epoch {
        return Err(MetadataError::StreamFenced {
            stream_id,
            epoch,
            message: format!(
                "stream {stream_id} epoch {} fences request epoch {epoch}",
                stream.epoch
            ),
        });
    }
    if stream.epoch == epoch {
        if stream.state == StreamState::Opened && stream.node_id == node_id {
            return Ok(MetadataResult::Stream(stream.to_stream_metadata()));
        }
        return Err(MetadataError::StreamFenced {
            stream_id,
            epoch,
            message: format!("stream {stream_id} epoch {epoch} already used"),
        });
    }
    if stream.state == StreamState::Opened {
        return Err(MetadataError::StreamNotClosed { stream_id });
    }

    let opened = StreamRow {
        epoch,
        state: StreamState::Opened,
        node_id,
        ..stream
    };
    state.put_stream(opened);
    state.epochs.insert((stream_id, epoch), stream.end_offset);
    Ok(MetadataResult::Stream(opened.to_stream_metadata()))
}

fn trim_stream(
    state: &mut MetadataState,
    node_id: i32,
    stream_id: u64,
    epoch: i64,
    new_start_offset: u64,
) -> Result<MetadataResult, MetadataError> {
    let stream = require_stream(state, stream_id)?;
    if stream.epoch != epoch {
        return Err(MetadataError::ExpiredEpoch {
            stream_id,
            epoch,
            message: format!(
                "stream {stream_id} epoch {epoch} is not equal to current epoch {}",
                stream.epoch
            ),
        });
    }
    check_owner(state, &stream, node_id)?;
    if new_start_offset < stream.start_offset {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} new start offset {new_start_offset} is less than current start offset {}",
                stream.start_offset
            ),
        });
    }
    if new_start_offset > stream.end_offset {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} new start offset {new_start_offset} is greater than current end offset {}",
                stream.end_offset
            ),
        });
    }
    state.put_stream(StreamRow {
        start_offset: new_start_offset,
        ..stream
    });

    let covered: Vec<i64> = state
        .stream_epochs(stream_id)
        .into_iter()
        .take_while(|(_, start)| *start <= new_start_offset)
        .map(|(epoch, _)| epoch)
        .collect();
    if let Some((_, older)) = covered.split_last() {
        for epoch in older {
            state.epochs.remove(&(stream_id, *epoch));
        }
    }

    let dead: Vec<_> = state
        .stream_objects
        .range((stream_id, 0, 0)..=(stream_id, u64::MAX, u64::MAX))
        .filter(|(_, row)| row.object.offset_ranges[0].end_offset <= new_start_offset)
        .map(|(key, _)| *key)
        .collect();
    for key in dead {
        state.remove_stream_object(key.2);
        mark_destroyed(state, key.2, CompactOperations::Delete);
    }
    Ok(MetadataResult::Unit)
}

/// CLOSED at the same epoch is
/// idempotent success. Otherwise requires OPENED + exact epoch (maintains
/// `opening_by_node`).
fn close_stream(
    state: &mut MetadataState,
    node_id: i32,
    stream_id: u64,
    epoch: i64,
) -> Result<MetadataResult, MetadataError> {
    let stream = require_stream(state, stream_id)?;

    if stream.state == StreamState::Closed && stream.epoch == epoch {
        return Ok(MetadataResult::Unit);
    }
    check_owner(state, &stream, node_id)?;
    if stream.state != StreamState::Opened {
        return Err(MetadataError::Unexpected {
            message: format!("stream {stream_id} is not opened"),
        });
    }
    if stream.epoch != epoch {
        return Err(MetadataError::ExpiredEpoch {
            stream_id,
            epoch,
            message: format!(
                "stream {stream_id} epoch {epoch} is not equal to current epoch {}",
                stream.epoch
            ),
        });
    }

    state.put_stream(StreamRow {
        state: StreamState::Closed,
        ..stream
    });
    Ok(MetadataResult::Unit)
}

/// Record a pending ownership move. The stream must be OPENED on `from_node`
/// and the target must be a live node with capacity. Re-requesting the
/// same move is idempotent.
fn transfer_stream(
    state: &mut MetadataState,
    stream_id: u64,
    from_node: i32,
    to_node: i32,
) -> Result<MetadataResult, MetadataError> {
    let stream = require_stream(state, stream_id)?;

    if let Some(pending) = state.pending_transfers.get(&stream_id) {
        if pending.from_node == from_node && pending.to_node == to_node {
            return Ok(MetadataResult::Unit);
        }
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} already transferring from {} to {}",
                pending.from_node, pending.to_node
            ),
        });
    }
    if from_node == to_node {
        return Err(MetadataError::Unexpected {
            message: format!("stream {stream_id} transfer target equals source {from_node}"),
        });
    }
    match state.nodes.get(&to_node) {
        Some(node) if node.slots >= 1 && !node.fenced => {}
        _ => {
            return Err(MetadataError::NodeEpochMismatch {
                node_id: to_node,
                message: format!("transfer target {to_node} is not a live node with slots"),
            });
        }
    }
    if stream.state != StreamState::Opened || stream.node_id != from_node {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} is not opened on node {from_node}, state {:?} node {}",
                stream.state, stream.node_id
            ),
        });
    }

    state
        .pending_transfers
        .insert(stream_id, PendingTransfer { from_node, to_node });
    Ok(MetadataResult::Unit)
}

/// Finish a pending move once the source closed the stream at `epoch`.
/// Re-points the row at the target so routing lands there before the next
/// open. A missing pending entry is a redundant completion.
fn complete_transfer(
    state: &mut MetadataState,
    stream_id: u64,
    epoch: i64,
) -> Result<MetadataResult, MetadataError> {
    let Some(pending) = state.pending_transfers.get(&stream_id).copied() else {
        return Err(MetadataError::Redundant {
            message: format!("no pending transfer for stream {stream_id}"),
        });
    };
    let stream = require_stream(state, stream_id)?;
    if stream.state != StreamState::Closed {
        return Err(MetadataError::StreamNotClosed { stream_id });
    }
    if stream.epoch != epoch {
        return Err(MetadataError::ExpiredEpoch {
            stream_id,
            epoch,
            message: format!(
                "stream {stream_id} epoch {epoch} is not equal to current epoch {}",
                stream.epoch
            ),
        });
    }

    state.put_stream(StreamRow {
        node_id: pending.to_node,
        ..stream
    });
    state.pending_transfers.remove(&stream_id);
    Ok(MetadataResult::Unit)
}

/// Delete a stream. A missing stream is idempotent success. The stream must
/// be CLOSED at the exact epoch. Every stream object of the stream is dropped
/// from the indexes and marked destroyed (`Delete`), all in the same atomic
/// apply.
fn delete_stream(
    state: &mut MetadataState,
    node_id: i32,
    stream_id: u64,
    epoch: i64,
) -> Result<MetadataResult, MetadataError> {
    let Some(stream) = state.streams.get(&stream_id).copied() else {
        return Ok(MetadataResult::Unit); // idempotent
    };
    check_owner(state, &stream, node_id)?;
    if stream.state != StreamState::Closed {
        return Err(MetadataError::StreamNotClosed { stream_id });
    }
    if stream.epoch != epoch {
        return Err(MetadataError::ExpiredEpoch {
            stream_id,
            epoch,
            message: format!(
                "stream {stream_id} epoch {epoch} is not equal to current epoch {}",
                stream.epoch
            ),
        });
    }

    state.remove_stream(stream_id);
    state.pending_transfers.remove(&stream_id);
    for (epoch, _) in state.stream_epochs(stream_id) {
        state.epochs.remove(&(stream_id, epoch));
    }

    let keys: Vec<_> = state
        .stream_objects
        .range((stream_id, 0, 0)..=(stream_id, u64::MAX, u64::MAX))
        .map(|(key, _)| *key)
        .collect();
    for key in keys {
        state.remove_stream_object(key.2);
        mark_destroyed(state, key.2, CompactOperations::Delete);
    }
    Ok(MetadataResult::Unit)
}

/// Bounds one log row.
const MAX_ALLOCATE_PRODUCER_IDS: u32 = 4096;

/// Lease `count` consecutive producer ids. Ids are consecutive starting at
/// the returned first id and are never reclaimed.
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
    let first = state.next_producer_id;
    state.next_producer_id += count as u64;
    Ok(MetadataResult::Id(first))
}

fn prepare_object(
    state: &mut MetadataState,
    count: u32,
    ttl_ms: i64,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    if count == 0 {
        return Err(MetadataError::Unexpected {
            message: "prepare count must be positive".into(),
        });
    }
    let first = state.next_object_id;
    state.next_object_id += count as u64;
    let deadline = now_ms + ttl_ms.max(0);
    for id in first..first + count as u64 {
        state.put_prepared(id, deadline);
    }
    Ok(MetadataResult::Id(first))
}

fn advance_end_offset(
    state: &mut MetadataState,
    stream_id: u64,
    start_offset: u64,
    end_offset: u64,
    compact: bool,
) -> Result<(), MetadataError> {
    let stream = require_stream(state, stream_id)?;
    if compact {
        if stream.end_offset < end_offset {
            return Err(MetadataError::Unexpected {
                message: format!(
                    "stream {stream_id} end offset {} is lesser than request {end_offset}",
                    stream.end_offset
                ),
            });
        }
        if stream.start_offset > start_offset {
            return Err(MetadataError::Unexpected {
                message: format!(
                    "stream {stream_id} start offset {} is greater than request {start_offset}",
                    stream.start_offset
                ),
            });
        }
        return Ok(());
    }
    if stream.end_offset != start_offset {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} end offset {} is not equal to start offset of request {start_offset}",
                stream.end_offset
            ),
        });
    }
    state.put_stream(StreamRow {
        end_offset,
        ..stream
    });
    Ok(())
}

/// LinkedHashMap
/// semantics: re-marking an existing id updates its operation but keeps its
/// original FIFO position.
fn mark_destroyed(state: &mut MetadataState, object_id: u64, op: CompactOperations) {
    let seq = match state.destroyed_by_id.get(&object_id).copied() {
        Some(seq) => seq,
        None => {
            let seq = state.next_destroyed_seq;
            state.next_destroyed_seq += 1;
            seq
        }
    };
    state.put_destroyed(seq, object_id, op);
}

fn mark_destroy_objects(
    state: &mut MetadataState,
    ids: &[u64],
    ops: &[CompactOperations],
) -> Result<(), MetadataError> {
    if ids.is_empty() {
        return Ok(());
    }
    if ops.is_empty() {
        for &id in ids {
            mark_destroyed(state, id, CompactOperations::Delete);
        }
        return Ok(());
    }
    if ops.len() != ids.len() {
        return Err(MetadataError::Unexpected {
            message: format!(
                "mark destroy ids size {} does not match operations size {}",
                ids.len(),
                ops.len()
            ),
        });
    }
    for (&id, &op) in ids.iter().zip(ops.iter()) {
        mark_destroyed(state, id, op);
    }
    Ok(())
}

/// Whether `object_id` is a committed stream object of `stream_id`.
///
/// O(log n) via
/// `stream_object_ids` instead of scanning the stream's list.
fn stream_object_committed(state: &MetadataState, stream_id: u64, object_id: u64) -> bool {
    matches!(state.stream_object_ids.get(&object_id), Some(key) if key.0 == stream_id)
}

/// Reject a commit that would register `object_id` under two identities.
///
/// A buggy proposer could register one object id under two streams (or as
/// both stream and stream-set object), corrupting cleanup accounting. That is
/// an explicit `Unexpected`. `new_key = Some(..)` allows an identical
/// re-insert (idempotent overwrite of the same row).
fn check_object_id_free(
    state: &MetadataState,
    object_id: u64,
    new_key: Option<crate::state::StreamOffsetKey>,
) -> Result<(), MetadataError> {
    if state.stream_set_objects.contains_key(&object_id) {
        return Err(MetadataError::Unexpected {
            message: format!("object {object_id} is already a committed stream-set object"),
        });
    }
    if let Some(existing) = state.stream_object_ids.get(&object_id)
        && new_key != Some(*existing)
    {
        return Err(MetadataError::Unexpected {
            message: format!(
                "object {object_id} is already committed as stream object {existing:?}"
            ),
        });
    }
    Ok(())
}

fn redundant_commit_check(
    state: &MetadataState,
    request: &CommitStreamSetObjectRequest,
) -> Result<(), MetadataError> {
    if request.object_id != NOOP_OBJECT_ID {
        if state.stream_set_objects.contains_key(&request.object_id) {
            return Err(MetadataError::Redundant {
                message: format!("object {} already committed", request.object_id),
            });
        }
        return Ok(());
    }
    if request.stream_objects.is_empty() {
        return Ok(());
    }
    let all_committed = request
        .stream_objects
        .iter()
        .all(|so| stream_object_committed(state, so.stream_id, so.object_id));
    if all_committed {
        return Err(MetadataError::Redundant {
            message: "all stream objects in commit already committed".into(),
        });
    }
    Ok(())
}

fn commit_stream_set_object(
    state: &mut MetadataState,
    node_id: i32,
    request: &CommitStreamSetObjectRequest,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    redundant_commit_check(state, request)?;

    let compact = !request.compacted_object_ids.is_empty();
    let sources = request
        .compacted_object_ids
        .iter()
        .map(|id| {
            state
                .stream_set_objects
                .get(id)
                .ok_or_else(|| MetadataError::Unexpected {
                    message: format!("compacted stream-set object {id} not found"),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let data_time_ms = sources
        .iter()
        .map(|owned| owned.object.data_timestamp_ms)
        .fold(now_ms, i64::min);
    let last_write_ms = sources
        .iter()
        .map(|owned| owned.last_write_ms)
        .max()
        .unwrap_or(now_ms);
    for &id in &request.compacted_object_ids {
        state.remove_stream_set_object(id);
        mark_destroyed(state, id, CompactOperations::Delete);
    }

    if request.object_id != NOOP_OBJECT_ID {
        check_object_id_free(state, request.object_id, None)?;
        state.remove_prepared(request.object_id);
        for range in &request.stream_ranges {
            advance_end_offset(
                state,
                range.stream_id,
                range.start_offset,
                range.end_offset,
                compact,
            )?;
        }
        let object = S3ObjectMetadata {
            object_id: request.object_id,
            object_type: S3ObjectType::StreamSet,
            offset_ranges: request
                .stream_ranges
                .iter()
                .map(|r| StreamOffsetRange {
                    stream_id: r.stream_id,
                    start_offset: r.start_offset,
                    end_offset: r.end_offset,
                })
                .collect(),
            object_size: request.object_size,
            attributes: s3stream::ObjectAttributes(request.attributes),
            committed_timestamp_ms: now_ms,
            data_timestamp_ms: data_time_ms,
        };
        state.put_stream_set_object(StreamSetObjectRow {
            node_id,
            object,
            range_sizes: request.stream_ranges.iter().map(|r| r.size).collect(),
            last_write_ms,
        });
    }

    for stream_object in &request.stream_objects {
        check_object_id_free(
            state,
            stream_object.object_id,
            Some((
                stream_object.stream_id,
                stream_object.start_offset,
                stream_object.object_id,
            )),
        )?;
        state.remove_prepared(stream_object.object_id);
        advance_end_offset(
            state,
            stream_object.stream_id,
            stream_object.start_offset,
            stream_object.end_offset,
            compact,
        )?;
        insert_stream_object(state, stream_object, data_time_ms, now_ms, last_write_ms);
    }
    Ok(MetadataResult::Unit)
}

fn compact_stream_object(
    state: &mut MetadataState,
    request: &CompactStreamObjectRequest,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    let stream_id = request.stream_id;

    if request.object_id != NOOP_OBJECT_ID
        && stream_object_committed(state, stream_id, request.object_id)
    {
        return Err(MetadataError::Redundant {
            message: format!(
                "compact object {} already committed for stream {stream_id}",
                request.object_id
            ),
        });
    }

    let stream = require_stream(state, stream_id)?;
    if stream.epoch != request.stream_epoch as i64 {
        return Err(MetadataError::ExpiredEpoch {
            stream_id,
            epoch: request.stream_epoch as i64,
            message: format!(
                "stream {stream_id} epoch {} is not equal to request {}",
                stream.epoch, request.stream_epoch
            ),
        });
    }
    if stream.end_offset < request.end_offset {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} end offset {} is lesser than request {}",
                stream.end_offset, request.end_offset
            ),
        });
    }
    if stream.start_offset > request.start_offset {
        return Err(MetadataError::Unexpected {
            message: format!(
                "stream {stream_id} start offset {} is greater than request {}",
                stream.start_offset, request.start_offset
            ),
        });
    }

    if request.object_id != NOOP_OBJECT_ID {
        check_object_id_free(
            state,
            request.object_id,
            Some((stream_id, request.start_offset, request.object_id)),
        )?;
    }
    state.remove_prepared(request.object_id);
    if request.object_id != NOOP_OBJECT_ID {
        let last_write_ms = request
            .source_object_ids
            .iter()
            .filter_map(|id| state.stream_object_ids.get(id))
            .filter_map(|key| state.stream_objects.get(key))
            .map(|row| row.last_write_ms)
            .max()
            .unwrap_or(now_ms);
        let object = StreamObject {
            object_id: request.object_id,
            object_size: request.object_size,
            stream_id,
            start_offset: request.start_offset,
            end_offset: request.end_offset,
            attributes: request.attributes,
        };
        insert_stream_object(state, &object, now_ms, now_ms, last_write_ms);
    }
    for &source_id in &request.source_object_ids {
        if state
            .stream_object_ids
            .get(&source_id)
            .is_some_and(|key| key.0 == stream_id)
        {
            state.remove_stream_object(source_id);
        }
    }
    mark_destroy_objects(state, &request.source_object_ids, &request.operations)?;
    Ok(MetadataResult::Unit)
}

fn insert_stream_object(
    state: &mut MetadataState,
    stream_object: &StreamObject,
    data_time_ms: i64,
    now_ms: i64,
    last_write_ms: i64,
) {
    state.put_stream_object(StreamObjectRow {
        object: S3ObjectMetadata {
            object_id: stream_object.object_id,
            object_type: S3ObjectType::Stream,
            offset_ranges: vec![StreamOffsetRange {
                stream_id: stream_object.stream_id,
                start_offset: stream_object.start_offset,
                end_offset: stream_object.end_offset,
            }],
            object_size: stream_object.object_size,
            attributes: s3stream::ObjectAttributes(stream_object.attributes),
            committed_timestamp_ms: now_ms,
            data_timestamp_ms: data_time_ms,
        },
        last_write_ms,
    });
}

fn expire_prepared_objects(
    state: &mut MetadataState,
    now_ms: i64,
) -> Result<MetadataResult, MetadataError> {
    let expired: Vec<(i64, u64)> = state
        .prepared_by_deadline
        .range(..=(now_ms, u64::MAX))
        .map(|(key, _)| *key)
        .collect();
    for (_, object_id) in &expired {
        state.remove_prepared(*object_id);
    }
    Ok(MetadataResult::Count(expired.len() as u64))
}

fn clean_destroyed_objects(
    state: &mut MetadataState,
    object_ids: &[u64],
) -> Result<MetadataResult, MetadataError> {
    for id in object_ids {
        state.remove_destroyed(*id);
    }
    Ok(MetadataResult::Unit)
}

fn put_kv(
    state: &mut MetadataState,
    key: &str,
    value: &bytes::Bytes,
) -> Result<MetadataResult, MetadataError> {
    state.put_kv(key, value.clone());
    Ok(MetadataResult::Value(Some(value.clone())))
}

fn put_kv_if_absent(
    state: &mut MetadataState,
    key: &str,
    value: &bytes::Bytes,
) -> Result<MetadataResult, MetadataError> {
    if let Some(existing) = state.kv.get(key) {
        return Ok(MetadataResult::Value(Some(existing.clone())));
    }
    state.put_kv(key, value.clone());
    Ok(MetadataResult::Value(Some(value.clone())))
}

fn delete_kv(state: &mut MetadataState, key: &str) -> Result<MetadataResult, MetadataError> {
    Ok(MetadataResult::Value(state.remove_kv(key)))
}

fn put_kv_if_matches(
    state: &mut MetadataState,
    key: &str,
    expected: &bytes::Bytes,
    value: &bytes::Bytes,
) -> Result<MetadataResult, MetadataError> {
    match state.kv.get(key) {
        Some(current) if current == expected => put_kv(state, key, value),
        _ => Err(MetadataError::Redundant {
            message: format!("kv key {key} missing or value mismatch"),
        }),
    }
}

fn delete_kv_if_matches(
    state: &mut MetadataState,
    key: &str,
    expected: &bytes::Bytes,
) -> Result<MetadataResult, MetadataError> {
    match state.kv.get(key) {
        Some(current) if current == expected => Ok(MetadataResult::Value(state.remove_kv(key))),
        _ => Err(MetadataError::Redundant {
            message: format!("kv key {key} missing or value mismatch"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use imbl::OrdMap;
    use s3stream::ObjectStreamRange;

    use crate::state::ObjectSpan;

    const NODE_1: i32 = 1;
    const NODE_2: i32 = 2;
    const EPOCH_1: i64 = 10;
    const EPOCH_2: i64 = 20;

    fn setup() -> MetadataState {
        let mut state = MetadataState::new();
        register(&mut state, NODE_1, EPOCH_1);
        register(&mut state, NODE_2, EPOCH_2);
        state
    }

    fn register(state: &mut MetadataState, node_id: i32, node_epoch: i64) {
        register_with_slots(state, node_id, node_epoch, 1);
    }

    fn register_with_slots(state: &mut MetadataState, node_id: i32, node_epoch: i64, slots: u32) {
        apply(
            state,
            &MetadataCommand::RegisterNode(Registration {
                node_id,
                node_epoch,
                slots,
                ..Default::default()
            }),
        )
        .unwrap();
    }

    /// Any registered, unfenced node, for commands whose proposer the test
    /// is not about.
    fn live(state: &MetadataState) -> Proposer {
        let node = state
            .nodes
            .values()
            .find(|node| !node.fenced)
            .expect("a live node");
        Proposer::new(node.node_id, node.epoch)
    }

    fn place(state: &mut MetadataState, stream_id: u64) -> i32 {
        let proposer = live(state);
        match apply(
            state,
            &MetadataCommand::PlaceStream {
                proposer,
                stream_id,
                node_id: None,
            },
        )
        .unwrap()
        {
            MetadataResult::Id(node_id) => node_id as i32,
            other => panic!("unexpected result {other:?}"),
        }
    }

    fn create(state: &mut MetadataState, node_id: i32, node_epoch: i64) -> u64 {
        match apply(
            state,
            &MetadataCommand::CreateStream {
                proposer: Proposer::new(node_id, node_epoch),
            },
        )
        .unwrap()
        {
            MetadataResult::Id(id) => id,
            other => panic!("unexpected result {other:?}"),
        }
    }

    fn open(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: i64,
        stream_id: u64,
        epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::OpenStream {
                proposer: Proposer::new(node_id, node_epoch),

                stream_id,
                epoch,
            },
        )
    }

    fn close(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: i64,
        stream_id: u64,
        epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::CloseStream {
                proposer: Proposer::new(node_id, node_epoch),

                stream_id,
                epoch,
            },
        )
    }

    fn prepare(state: &mut MetadataState, count: u32, ttl_ms: i64, now_ms: i64) -> u64 {
        match apply(
            state,
            &MetadataCommand::PrepareObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                count,
                ttl_ms,
                now_ms,
            },
        )
        .unwrap()
        {
            MetadataResult::Id(id) => id,
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[test]
    fn writes_require_registered_node_epoch() {
        let mut state = setup();
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStream {
                proposer: Proposer::new(3, 1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStream {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
    }

    #[test]
    fn stale_node_epoch_fenced_after_re_registration() {
        let mut state = setup();
        register(&mut state, NODE_1, EPOCH_1 + 5);
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);

        let reregistered = apply(
            &mut state,
            &MetadataCommand::RegisterNode(Registration {
                node_id: NODE_1,
                node_epoch: EPOCH_1,
                slots: 1,
                ..Default::default()
            }),
        )
        .unwrap();
        assert_eq!(
            reregistered,
            MetadataResult::Id((EPOCH_1 + 6) as u64),
            "an older requested epoch gets one past the stored epoch"
        );
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStream {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 5),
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
            &MetadataCommand::RegisterNode(Registration {
                node_id: NODE_1,
                node_epoch: EPOCH_1,
                http_address: "http://n1:9090".into(),
                slots: 1,
                protocol_addresses: addrs(&[("kafka", "n1:9092")]),
                ..Default::default()
            }),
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
            &MetadataCommand::RegisterNode(Registration {
                node_id: NODE_1,
                node_epoch: EPOCH_1 + 1,
                slots: 2,
                ..Default::default()
            }),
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
            &MetadataCommand::RegisterNode(Registration {
                node_id: NODE_1,
                node_epoch: EPOCH_1 + 2,
                slots: 2,
                protocol_addresses: addrs(&[("kafka", "n1:19092")]),
                ..Default::default()
            }),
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
        assert_eq!(state.next_producer_id, 4);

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
        assert_eq!(state.next_producer_id, 4);
    }

    #[test]
    fn open_stream_lifecycle_and_fencing() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);

        let opened = open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let MetadataResult::Stream(meta) = opened else {
            panic!("expected stream")
        };
        assert_eq!(meta.state, StreamState::Opened);

        // Idempotent re-open at the same (epoch, node).
        let retried = open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let MetadataResult::Stream(meta) = retried else {
            panic!("expected stream")
        };
        assert_eq!(meta.state, StreamState::Opened);

        // Same epoch from another node → fenced.
        assert_eq!(
            open(&mut state, NODE_2, EPOCH_2, stream_id, 1)
                .unwrap_err()
                .code(),
            3
        );
        // Older epoch → fenced.
        assert_eq!(
            open(&mut state, NODE_2, EPOCH_2, stream_id, 0)
                .unwrap_err()
                .code(),
            3
        );
        // Newer epoch but still opened → not closed.
        assert_eq!(
            open(&mut state, NODE_2, EPOCH_2, stream_id, 2)
                .unwrap_err()
                .code(),
            2
        );

        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let reopened = open(&mut state, NODE_2, EPOCH_2, stream_id, 2).unwrap();
        let MetadataResult::Stream(meta) = reopened else {
            panic!("expected stream")
        };
        assert_eq!(meta.node_id, NODE_2);
    }

    #[test]
    fn close_stream_is_idempotent() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        assert_eq!(
            state.streams.get(&stream_id).unwrap().state,
            StreamState::Closed
        );
        assert!(state.opening_by_node.get(&(NODE_1, stream_id)).is_none());
    }

    #[test]
    fn delete_stream_idempotent_and_marks_objects_destroyed() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let object_id = prepare(&mut state, 1, 60_000, 0);
        apply(
            &mut state,
            &MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request: CompactStreamObjectRequest {
                    object_id,
                    object_size: 10,
                    stream_id,
                    stream_epoch: 1,
                    start_offset: 0,
                    end_offset: 0,
                    source_object_ids: vec![],
                    operations: vec![],
                    attributes: 0,
                },
                now_ms: 1,
            },
        )
        .unwrap();
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                stream_id,
                epoch: 1,
            },
        )
        .unwrap();
        // Idempotent second delete.
        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                stream_id,
                epoch: 1,
            },
        )
        .unwrap();
        let destroyed: Vec<_> = state.mark_destroyed.values().cloned().collect();
        assert_eq!(destroyed, vec![(object_id, CompactOperations::Delete)]);
        assert!(state.stream_objects.is_empty());
        assert!(state.stream_object_ids.is_empty());
    }

    fn commit(state: &mut MetadataState, stream_id: u64, epoch: u64, start: u64, end: u64) {
        commit_at(state, stream_id, epoch, start, end, 1);
    }

    fn commit_at(
        state: &mut MetadataState,
        stream_id: u64,
        epoch: u64,
        start: u64,
        end: u64,
        now_ms: i64,
    ) -> u64 {
        let object_id = prepare(state, 1, 60_000, 0);
        apply(
            state,
            &MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request: CommitStreamSetObjectRequest {
                    object_id,
                    object_size: 64,
                    attributes: 0,
                    stream_ranges: vec![ObjectStreamRange {
                        stream_id,
                        epoch,
                        start_offset: start,
                        end_offset: end,
                        size: 64,
                    }],
                    stream_objects: vec![],
                    compacted_object_ids: vec![],
                },
                now_ms,
            },
        )
        .unwrap();
        object_id
    }

    fn commit_split(
        state: &mut MetadataState,
        stream_id: u64,
        ranges: &[(u64, u64)],
        now_ms: i64,
    ) -> Vec<u64> {
        let first = prepare(state, ranges.len() as u32, 60_000, 0);
        let stream_objects: Vec<StreamObject> = ranges
            .iter()
            .zip(first..)
            .map(|(&(start_offset, end_offset), object_id)| StreamObject {
                object_id,
                object_size: 32,
                stream_id,
                start_offset,
                end_offset,
                attributes: 0,
            })
            .collect();
        apply(
            state,
            &MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                request: CommitStreamSetObjectRequest {
                    object_id: NOOP_OBJECT_ID,
                    object_size: 0,
                    attributes: 0,
                    stream_ranges: vec![],
                    stream_objects: stream_objects.clone(),
                    compacted_object_ids: vec![],
                },
                now_ms,
            },
        )
        .unwrap();
        stream_objects.iter().map(|o| o.object_id).collect()
    }

    fn trim(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: i64,
        stream_id: u64,
        epoch: i64,
        new_start_offset: u64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::TrimStream {
                proposer: Proposer::new(node_id, node_epoch),
                stream_id,
                epoch,
                new_start_offset,
            },
        )
    }

    #[test]
    fn the_owner_trims_a_closed_stream_at_its_epoch() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        commit(&mut state, stream_id, 1, 0, 8);
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();

        assert!(trim(&mut state, NODE_2, EPOCH_2, stream_id, 1, 4).is_err());
        assert!(trim(&mut state, NODE_1, EPOCH_1, stream_id, 0, 4).is_err());
        trim(&mut state, NODE_1, EPOCH_1, stream_id, 1, 4).unwrap();

        let row = state.streams[&stream_id];
        assert_eq!((row.start_offset, row.state), (4, StreamState::Closed));
    }

    #[test]
    fn a_trim_destroys_stream_objects_wholly_below_the_start() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let objects = commit_split(&mut state, stream_id, &[(0, 4), (4, 8)], 5);

        trim(&mut state, NODE_1, EPOCH_1, stream_id, 1, 6).unwrap();

        let destroyed: Vec<_> = state.mark_destroyed.values().cloned().collect();
        assert_eq!(destroyed, vec![(objects[0], CompactOperations::Delete)]);
        assert_eq!(
            state.stream_object_ids.keys().copied().collect::<Vec<_>>(),
            [objects[1]]
        );
        assert_indexes_consistent(&state);
    }

    #[test]
    fn stored_bytes_follow_every_object_change() {
        let mut state = setup();
        let a = create(&mut state, NODE_1, EPOCH_1);
        let b = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, a, 1).unwrap();
        open(&mut state, NODE_1, EPOCH_1, b, 1).unwrap();
        let stored = |state: &MetadataState| {
            (
                state.streams[&a].stored_bytes,
                state.streams[&b].stored_bytes,
                state.stored_bytes,
            )
        };
        let shared = |object_id, compacted, sizes: (u64, u64), object_size| {
            MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                request: CommitStreamSetObjectRequest {
                    object_id,
                    object_size,
                    attributes: 0,
                    stream_ranges: vec![
                        ObjectStreamRange {
                            stream_id: a,
                            epoch: 1,
                            start_offset: 0,
                            end_offset: 4,
                            size: sizes.0,
                        },
                        ObjectStreamRange {
                            stream_id: b,
                            epoch: 1,
                            start_offset: 0,
                            end_offset: 4,
                            size: sizes.1,
                        },
                    ],
                    stream_objects: vec![],
                    compacted_object_ids: compacted,
                },
                now_ms: 1,
            }
        };

        let first = prepare(&mut state, 1, 60_000, 0);
        apply(&mut state, &shared(first, vec![], (10, 20), 40)).unwrap();
        assert_eq!(stored(&state), (10, 20, 40));

        commit_split(&mut state, a, &[(4, 8)], 1);
        assert_eq!(stored(&state), (42, 20, 72));

        let merged = prepare(&mut state, 1, 60_000, 0);
        apply(&mut state, &shared(merged, vec![first], (9, 18), 30)).unwrap();
        assert_eq!(stored(&state), (41, 18, 62));

        let stale = StreamRow {
            stored_bytes: 0,
            ..state.streams[&a]
        };
        state.put_stream(stale);
        assert_eq!(stored(&state), (41, 18, 62));

        close(&mut state, NODE_1, EPOCH_1, a, 1).unwrap();
        trim(&mut state, NODE_1, EPOCH_1, a, 1, 8).unwrap();
        assert_eq!(stored(&state), (9, 18, 30));

        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id: a,
                epoch: 1,
            },
        )
        .unwrap();
        assert_eq!(
            (state.streams[&b].stored_bytes, state.stored_bytes),
            (18, 30)
        );
        assert_indexes_consistent(&state);
    }

    #[test]
    fn compaction_keeps_the_latest_write_of_its_sources() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let older = commit_at(&mut state, stream_id, 1, 0, 4, 10);
        let newer = commit_at(&mut state, stream_id, 1, 4, 8, 20);

        let merged = prepare(&mut state, 1, 60_000, 0);
        apply(
            &mut state,
            &MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                request: CommitStreamSetObjectRequest {
                    object_id: merged,
                    object_size: 128,
                    attributes: 0,
                    stream_ranges: vec![ObjectStreamRange {
                        stream_id,
                        epoch: 1,
                        start_offset: 0,
                        end_offset: 8,
                        size: 128,
                    }],
                    stream_objects: vec![],
                    compacted_object_ids: vec![older, newer],
                },
                now_ms: 99,
            },
        )
        .unwrap();
        let row = &state.stream_set_objects[&merged];
        assert_eq!(
            (row.last_write_ms, row.range_sizes.clone()),
            (20, vec![128])
        );

        let sources = commit_split(&mut state, stream_id, &[(8, 12), (12, 16)], 30);
        let compacted = prepare(&mut state, 1, 60_000, 0);
        apply(
            &mut state,
            &MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                request: CompactStreamObjectRequest {
                    object_id: compacted,
                    object_size: 64,
                    stream_id,
                    stream_epoch: 1,
                    start_offset: 8,
                    end_offset: 16,
                    source_object_ids: sources,
                    operations: vec![],
                    attributes: 0,
                },
                now_ms: 99,
            },
        )
        .unwrap();
        let key = state.stream_object_ids[&compacted];
        assert_eq!(state.stream_objects[&key].last_write_ms, 30);
    }

    #[test]
    fn object_spans_list_live_objects_in_offset_order() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        commit_at(&mut state, stream_id, 1, 0, 4, 10);
        commit_split(&mut state, stream_id, &[(4, 8)], 20);

        let span = |start_offset, end_offset, bytes, last_write_ms| ObjectSpan {
            start_offset,
            end_offset,
            bytes,
            last_write_ms,
        };
        assert_eq!(
            state.object_spans(stream_id),
            [span(0, 4, 64, 10), span(4, 8, 32, 20)]
        );

        trim(&mut state, NODE_1, EPOCH_1, stream_id, 1, 4).unwrap();
        assert_eq!(state.object_spans(stream_id), [span(4, 8, 32, 20)]);
    }

    #[test]
    fn epochs_record_where_each_open_starts() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);

        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        commit(&mut state, stream_id, 1, 0, 8);
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        open(&mut state, NODE_1, EPOCH_1, stream_id, 3).unwrap();
        commit(&mut state, stream_id, 3, 8, 12);
        assert_eq!(state.stream_epochs(stream_id), [(1, 0), (3, 8)]);

        let trim = |state: &mut MetadataState, offset| {
            apply(
                state,
                &MetadataCommand::TrimStream {
                    proposer: Proposer::new(NODE_1, EPOCH_1),

                    stream_id,
                    epoch: 3,
                    new_start_offset: offset,
                },
            )
            .unwrap();
        };
        trim(&mut state, 7);
        assert_eq!(state.stream_epochs(stream_id), [(1, 0), (3, 8)]);
        trim(&mut state, 8);
        assert_eq!(state.stream_epochs(stream_id), [(3, 8)]);

        close(&mut state, NODE_1, EPOCH_1, stream_id, 3).unwrap();
        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                stream_id,
                epoch: 3,
            },
        )
        .unwrap();
        assert!(state.stream_epochs(stream_id).is_empty());
    }

    #[test]
    fn opening_by_node_index_filters_by_node() {
        let mut state = setup();
        let stream1 = create(&mut state, NODE_1, EPOCH_1);
        let stream2 = create(&mut state, NODE_2, EPOCH_2);
        open(&mut state, NODE_1, EPOCH_1, stream1, 1).unwrap();
        open(&mut state, NODE_2, EPOCH_2, stream2, 1).unwrap();

        let node1: Vec<u64> = state
            .opening_by_node
            .range((NODE_1, 0)..=(NODE_1, u64::MAX))
            .map(|(k, _)| k.1)
            .collect();
        assert_eq!(node1, vec![stream1]);
        let node2: Vec<u64> = state
            .opening_by_node
            .range((NODE_2, 0)..=(NODE_2, u64::MAX))
            .map(|(k, _)| k.1)
            .collect();
        assert_eq!(node2, vec![stream2]);
    }

    #[test]
    fn commit_advances_end_offset_and_is_redundant_on_retry() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let object_id = prepare(&mut state, 1, 60_000, 0);
        let request = CommitStreamSetObjectRequest {
            object_id,
            object_size: 64,
            attributes: 0,
            stream_ranges: vec![ObjectStreamRange {
                stream_id,
                epoch: 1,
                start_offset: 0,
                end_offset: 8,
                size: 64,
            }],
            stream_objects: vec![],
            compacted_object_ids: vec![],
        };
        apply(
            &mut state,
            &MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request: request.clone(),
                now_ms: 1,
            },
        )
        .unwrap();
        assert_eq!(state.streams.get(&stream_id).unwrap().end_offset, 8);
        assert!(state.prepared.is_empty(), "commit consumes the lease");

        let err = apply(
            &mut state,
            &MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request,
                now_ms: 2,
            },
        )
        .unwrap_err();
        assert!(err.is_redundant());
        assert_eq!(state.streams.get(&stream_id).unwrap().end_offset, 8);
        assert_eq!(
            state.stream_set_objects.len() + state.stream_objects.len(),
            1
        );
        assert_eq!(
            state
                .sso_ranges
                .get(&(stream_id, 0, object_id))
                .map(|(end, _)| *end),
            Some(8)
        );
        assert!(state.sso_by_node.contains_key(&(NODE_1, object_id)));
    }

    #[test]
    fn compact_retry_is_redundant() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let object_id = prepare(&mut state, 1, 60_000, 0);
        let request = CompactStreamObjectRequest {
            object_id,
            object_size: 10,
            stream_id,
            stream_epoch: 1,
            start_offset: 0,
            end_offset: 0,
            source_object_ids: vec![],
            operations: vec![],
            attributes: 0,
        };
        apply(
            &mut state,
            &MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request: request.clone(),
                now_ms: 1,
            },
        )
        .unwrap();
        let err = apply(
            &mut state,
            &MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request,
                now_ms: 2,
            },
        )
        .unwrap_err();
        assert!(err.is_redundant());
        assert_eq!(state.stream_objects.len(), 1);
    }

    #[test]
    fn mark_destroy_rejects_mismatched_sizes_atomically() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        let object_id = prepare(&mut state, 1, 60_000, 0);
        let before = state.clone();
        let err = apply(
            &mut state,
            &MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                request: CompactStreamObjectRequest {
                    object_id,
                    object_size: 10,
                    stream_id,
                    stream_epoch: 1,
                    start_offset: 0,
                    end_offset: 0,
                    source_object_ids: vec![1, 2],
                    operations: vec![CompactOperations::Delete],
                    attributes: 0,
                },
                now_ms: 1,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 99);
        assert_eq!(state, before, "failed apply must not mutate state");
    }

    /// FIFO
    /// order and clean via the destroyed indexes (peek query lands in M3).
    #[test]
    fn clean_destroyed_objects_preserves_fifo() {
        let mut state = setup();
        // Reach mark_destroy via a compact with sources (all Delete default).
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        mark_destroy_objects(
            &mut state,
            &[1, 2, 3],
            &[
                CompactOperations::KeepData,
                CompactOperations::Delete,
                CompactOperations::DeepDelete,
            ],
        )
        .unwrap();
        assert_eq!(state.mark_destroyed.len(), 3);
        apply(
            &mut state,
            &MetadataCommand::CleanDestroyedObjects {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                object_ids: vec![1, 2],
            },
        )
        .unwrap();
        let remaining: Vec<_> = state.mark_destroyed.values().cloned().collect();
        assert_eq!(remaining, vec![(3, CompactOperations::DeepDelete)]);
    }

    #[test]
    fn expire_prepared_objects_removes_only_expired() {
        let mut state = setup();
        prepare(&mut state, 2, 100, 0);
        prepare(&mut state, 1, 10_000, 0);
        let result = apply(
            &mut state,
            &MetadataCommand::ExpirePreparedObjects {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                now_ms: 200,
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Count(2));
        assert_eq!(state.prepared.len(), 1);
        assert_eq!(state.prepared_by_deadline.len(), 1);
    }

    #[test]
    fn kv_put_get_delete_and_put_if_absent() {
        let mut state = setup();
        let hello = Bytes::from_static(b"hello");
        let world = Bytes::from_static(b"world");

        let result = apply(
            &mut state,
            &MetadataCommand::PutKv {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                value: hello.clone(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(hello.clone())));
        assert_eq!(state.kv.get("k"), Some(&hello));

        let result = apply(
            &mut state,
            &MetadataCommand::PutKvIfAbsent {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                value: world.clone(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(hello.clone())));
        let result = apply(
            &mut state,
            &MetadataCommand::PutKvIfAbsent {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k2".into(),
                value: world.clone(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(world.clone())));

        let result = apply(
            &mut state,
            &MetadataCommand::DeleteKv {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(hello)));
        assert!(state.kv.get("k").is_none());
        let result = apply(
            &mut state,
            &MetadataCommand::DeleteKv {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "missing".into(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(None));
    }

    #[test]
    fn kv_delete_if_matches_and_rejects_mismatch() {
        let mut state = setup();
        let hello = Bytes::from_static(b"hello");
        let world = Bytes::from_static(b"world");
        apply(
            &mut state,
            &MetadataCommand::PutKv {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                value: hello.clone(),
            },
        )
        .unwrap();

        assert!(
            apply(
                &mut state,
                &MetadataCommand::DeleteKvIfMatches {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    key: "k".into(),
                    expected: world.clone(),
                },
            )
            .unwrap_err()
            .is_redundant()
        );
        assert_eq!(state.kv.get("k"), Some(&hello));

        let result = apply(
            &mut state,
            &MetadataCommand::DeleteKvIfMatches {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                expected: hello.clone(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(hello)));
        assert!(state.kv.get("k").is_none());

        assert!(
            apply(
                &mut state,
                &MetadataCommand::DeleteKvIfMatches {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    key: "k".into(),
                    expected: world,
                },
            )
            .unwrap_err()
            .is_redundant()
        );
    }

    #[test]
    fn put_kv_if_matches_swaps_only_the_expected_value() {
        let mut state = setup();
        let hello = Bytes::from_static(b"hello");
        let world = Bytes::from_static(b"world!");

        assert!(
            apply(
                &mut state,
                &MetadataCommand::PutKvIfMatches {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    key: "k".into(),
                    expected: hello.clone(),
                    value: world.clone(),
                },
            )
            .unwrap_err()
            .is_redundant()
        );
        assert!(state.kv.get("k").is_none());

        apply(
            &mut state,
            &MetadataCommand::PutKv {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                value: hello.clone(),
            },
        )
        .unwrap();

        assert!(
            apply(
                &mut state,
                &MetadataCommand::PutKvIfMatches {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    key: "k".into(),
                    expected: world.clone(),
                    value: world.clone(),
                },
            )
            .unwrap_err()
            .is_redundant()
        );
        assert_eq!(state.kv.get("k"), Some(&hello));

        let result = apply(
            &mut state,
            &MetadataCommand::PutKvIfMatches {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                key: "k".into(),
                expected: hello,
                value: world.clone(),
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Value(Some(world.clone())));
        assert_eq!(state.kv.get("k"), Some(&world));
        assert_eq!(state.kv_bytes, ("k".len() + world.len()) as u64);
    }

    /// Determinism over a scripted random command sequence.
    #[test]
    fn applying_same_operations_produces_identical_state() {
        fn run(seed: u64) -> MetadataState {
            let mut rng = seed;
            let mut next = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };
            let mut state = MetadataState::new();
            register(&mut state, NODE_1, EPOCH_1);
            for i in 0..200 {
                let command = match next() % 4 {
                    0 => MetadataCommand::CreateStream {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                    },
                    1 => MetadataCommand::OpenStream {
                        proposer: Proposer::new(NODE_1, EPOCH_1),

                        stream_id: next() % 20,
                        epoch: (next() % 5) as i64,
                    },
                    2 => MetadataCommand::CloseStream {
                        proposer: Proposer::new(NODE_1, EPOCH_1),

                        stream_id: next() % 20,
                        epoch: (next() % 5) as i64,
                    },
                    _ => MetadataCommand::PrepareObject {
                        proposer: Proposer::new(NODE_1, EPOCH_1),

                        count: 1 + (next() % 3) as u32,
                        ttl_ms: 1000,
                        now_ms: i,
                    },
                };
                let _ = apply(&mut state, &command); // errors ignored on purpose
            }
            state
        }
        assert_eq!(run(424242), run(424242));
    }

    // Property tests: index consistency + atomicity over random command runs.

    /// Every secondary index must be exactly derivable from its primary. The
    /// invariant that lets snapshots skip indexes and rebuild on restore.
    fn assert_indexes_consistent(state: &MetadataState) {
        let derived_opening: Vec<(i32, u64)> = state
            .streams
            .iter()
            .filter(|(_, row)| row.state == StreamState::Opened)
            .map(|(id, row)| (row.node_id, *id))
            .collect();
        let mut indexed_opening: Vec<(i32, u64)> = state.opening_by_node.keys().copied().collect();
        indexed_opening.sort_unstable();
        let mut derived_opening = derived_opening;
        derived_opening.sort_unstable();
        assert_eq!(indexed_opening, derived_opening, "opening_by_node");

        let derived_placed: Vec<(i32, u64)> = state
            .streams
            .iter()
            .filter(|(_, row)| row.state == StreamState::Closed && row.node_id != -1)
            .map(|(id, row)| (row.node_id, *id))
            .collect();
        let mut indexed_placed: Vec<(i32, u64)> = state.placed_by_node.keys().copied().collect();
        indexed_placed.sort_unstable();
        let mut derived_placed = derived_placed;
        derived_placed.sort_unstable();
        assert_eq!(indexed_placed, derived_placed, "placed_by_node");

        let mut derived_counts: OrdMap<i32, u64> = OrdMap::new();
        for (node_id, _) in derived_opening.iter().chain(&derived_placed) {
            *derived_counts.entry(*node_id).or_default() += 1;
        }
        assert_eq!(state.streams_by_node, derived_counts, "streams_by_node");

        for (stream_id, _) in state.epochs.keys() {
            assert!(
                state.streams.contains_key(stream_id),
                "epochs of {stream_id}"
            );
        }

        assert_eq!(
            state.prepared.len(),
            state.prepared_by_deadline.len(),
            "prepared index size"
        );
        for (id, deadline) in state.prepared.iter() {
            assert!(
                state.prepared_by_deadline.contains_key(&(*deadline, *id)),
                "prepared index"
            );
        }

        for (key, _) in state.stream_objects.iter() {
            assert_eq!(
                state.stream_object_ids.get(&key.2),
                Some(key),
                "stream_object_ids"
            );
        }
        assert_eq!(state.stream_objects.len(), state.stream_object_ids.len());

        let mut derived_ranges = 0usize;
        for (object_id, row) in state.stream_set_objects.iter() {
            assert!(
                state.sso_by_node.contains_key(&(row.node_id, *object_id)),
                "sso_by_node"
            );
            assert_eq!(
                row.range_sizes.len(),
                row.object.offset_ranges.len(),
                "range_sizes"
            );
            for (range, size) in row.object.offset_ranges.iter().zip(&row.range_sizes) {
                derived_ranges += 1;
                assert_eq!(
                    state
                        .sso_ranges
                        .get(&(range.stream_id, range.start_offset, *object_id)),
                    Some(&(range.end_offset, *size)),
                    "sso_ranges"
                );
            }
        }
        assert_eq!(state.sso_ranges.len(), derived_ranges);
        assert_eq!(state.sso_by_node.len(), state.stream_set_objects.len());

        assert_eq!(state.mark_destroyed.len(), state.destroyed_by_id.len());
        for (seq, (id, _)) in state.mark_destroyed.iter() {
            assert_eq!(state.destroyed_by_id.get(id), Some(seq), "destroyed_by_id");
        }

        let derived_kv_bytes: u64 = state
            .kv
            .iter()
            .map(|(key, value)| (key.len() + value.len()) as u64)
            .sum();
        assert_eq!(state.kv_bytes, derived_kv_bytes, "kv_bytes");

        let mut derived_stream_bytes: OrdMap<u64, u64> = OrdMap::new();
        for ((stream_id, _, _), (_, size)) in state.sso_ranges.iter() {
            *derived_stream_bytes.entry(*stream_id).or_default() += size;
        }
        for ((stream_id, _, _), row) in state.stream_objects.iter() {
            *derived_stream_bytes.entry(*stream_id).or_default() += row.object.object_size;
        }
        for (stream_id, row) in state.streams.iter() {
            assert_eq!(
                row.stored_bytes,
                derived_stream_bytes.get(stream_id).copied().unwrap_or(0),
                "stored_bytes of stream {stream_id}"
            );
        }

        let derived_stored_bytes: u64 = state
            .stream_set_objects
            .values()
            .map(|row| row.object.object_size)
            .chain(
                state
                    .stream_objects
                    .values()
                    .map(|row| row.object.object_size),
            )
            .sum();
        assert_eq!(state.stored_bytes, derived_stored_bytes, "stored_bytes");

        for (stream_id, _) in state.pending_transfers.iter() {
            assert!(
                state.streams.contains_key(stream_id),
                "pending transfer references a missing stream"
            );
        }
    }

    mod properties {
        use super::*;
        use proptest::prelude::*;

        fn arb_command() -> impl Strategy<Value = MetadataCommand> {
            let node = prop_oneof![Just((NODE_1, EPOCH_1)), Just((NODE_2, EPOCH_2))];
            let stream_id = 0u64..8;
            let epoch = 0i64..4;
            prop_oneof![
                node.clone()
                    .prop_map(|(n, e)| MetadataCommand::CreateStream {
                        proposer: Proposer::new(n, e)
                    }),
                stream_id
                    .clone()
                    .prop_map(|s| MetadataCommand::PlaceStream {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        stream_id: s,
                        node_id: None
                    }),
                (node.clone(), 0i64..2).prop_map(|((n, e), bump)| {
                    MetadataCommand::RegisterNode(Registration {
                        node_id: n,
                        node_epoch: e + bump,
                        slots: 1,
                        ..Default::default()
                    })
                }),
                node.clone().prop_map(|(n, e)| MetadataCommand::Heartbeat {
                    proposer: Proposer::new(n, e),
                }),
                (node.clone(), node.clone(), 0u64..4, any::<bool>()).prop_map(
                    |((p, pe), (n, e), h, operator)| MetadataCommand::FenceNode {
                        proposer: (!operator).then_some(Proposer::new(p, pe)),
                        node_id: n,
                        node_epoch: e,
                        heartbeats: h,
                    }
                ),
                (node.clone(), node.clone(), any::<bool>()).prop_map(
                    |((p, pe), (n, e), operator)| MetadataCommand::ReleaseNode {
                        proposer: (!operator).then_some(Proposer::new(p, pe)),
                        node_id: n,
                        node_epoch: e,
                    }
                ),
                (node.clone(), stream_id.clone(), epoch.clone()).prop_map(|((n, ne), s, e)| {
                    MetadataCommand::OpenStream {
                        proposer: Proposer::new(n, ne),

                        stream_id: s,
                        epoch: e,
                    }
                }),
                (node.clone(), stream_id.clone(), epoch.clone()).prop_map(|((n, ne), s, e)| {
                    MetadataCommand::CloseStream {
                        proposer: Proposer::new(n, ne),

                        stream_id: s,
                        epoch: e,
                    }
                }),
                (node.clone(), stream_id.clone(), epoch.clone()).prop_map(|((n, ne), s, e)| {
                    MetadataCommand::DeleteStream {
                        proposer: Proposer::new(n, ne),

                        stream_id: s,
                        epoch: e,
                    }
                }),
                (stream_id.clone(), 1i32..3, 1i32..3).prop_map(|(s, from, to)| {
                    MetadataCommand::TransferStream {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        stream_id: s,
                        from_node: from,
                        to_node: to,
                    }
                }),
                (stream_id.clone(), epoch.clone()).prop_map(|(s, e)| {
                    MetadataCommand::CompleteTransfer {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        stream_id: s,
                        epoch: e,
                    }
                }),
                (node.clone(), 1u32..4).prop_map(|((n, ne), c)| MetadataCommand::CreateStreams {
                    proposer: Proposer::new(n, ne),

                    count: c,
                }),
                (node.clone(), 1u32..4).prop_map(|((n, ne), c)| {
                    MetadataCommand::AllocateProducerIds {
                        proposer: Proposer::new(n, ne),

                        count: c,
                    }
                }),
                (node.clone(), 1u32..3, 0i64..100).prop_map(|((n, ne), c, now)| {
                    MetadataCommand::PrepareObject {
                        proposer: Proposer::new(n, ne),

                        count: c,
                        ttl_ms: 50,
                        now_ms: now,
                    }
                }),
                (
                    node.clone(),
                    stream_id.clone(),
                    epoch.clone(),
                    (0u64..8, 0u64..16, 1u64..8),
                    (
                        1u64..100,
                        proptest::collection::vec(0u64..16, 0..2),
                        any::<bool>()
                    )
                )
                    .prop_map(
                        |((n, ne), s, e, (obj, start, len), (size, compacted, with_object))| {
                            let end = start + len;
                            MetadataCommand::CommitStreamSetObject {
                                proposer: Proposer::new(n, ne),

                                request: CommitStreamSetObjectRequest {
                                    object_id: obj,
                                    object_size: size + 7,
                                    attributes: 0,
                                    stream_ranges: vec![ObjectStreamRange {
                                        stream_id: s,
                                        epoch: e.max(0) as u64,
                                        start_offset: start,
                                        end_offset: end,
                                        size,
                                    }],
                                    stream_objects: with_object
                                        .then(|| StreamObject {
                                            object_id: obj + 8,
                                            object_size: size * 3,
                                            stream_id: s,
                                            start_offset: end,
                                            end_offset: end + 4,
                                            attributes: 0,
                                        })
                                        .into_iter()
                                        .collect(),
                                    compacted_object_ids: compacted,
                                },
                                now_ms: 1,
                            }
                        }
                    ),
                (
                    node.clone(),
                    stream_id.clone(),
                    epoch.clone(),
                    (0u64..24, 0u64..16, 0u64..8),
                    (1u64..50, proptest::collection::vec(0u64..24, 0..3))
                )
                    .prop_map(
                        |((n, ne), s, e, (obj, start, len), (size, sources))| {
                            MetadataCommand::CompactStreamObject {
                                proposer: Proposer::new(n, ne),

                                request: CompactStreamObjectRequest {
                                    object_id: obj,
                                    object_size: size,
                                    stream_id: s,
                                    stream_epoch: e.max(0) as u64,
                                    start_offset: start,
                                    end_offset: start + len,
                                    source_object_ids: sources,
                                    operations: vec![],
                                    attributes: 0,
                                },
                                now_ms: 1,
                            }
                        }
                    ),
                (node.clone(), stream_id, epoch, 0u64..24).prop_map(|((n, ne), s, e, offset)| {
                    MetadataCommand::TrimStream {
                        proposer: Proposer::new(n, ne),
                        stream_id: s,
                        epoch: e,
                        new_start_offset: offset,
                    }
                }),
                (0i64..200).prop_map(|now| MetadataCommand::ExpirePreparedObjects {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    now_ms: now
                }),
                proptest::collection::vec(0u64..8, 0..3).prop_map(|ids| {
                    MetadataCommand::CleanDestroyedObjects {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        object_ids: ids,
                    }
                }),
                ("[a-c]{1,2}", proptest::collection::vec(any::<u8>(), 0..4)).prop_map(|(k, v)| {
                    MetadataCommand::PutKv {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        key: k,
                        value: Bytes::from(v),
                    }
                }),
                "[a-c]{1,2}".prop_map(|k| MetadataCommand::DeleteKv {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    key: k
                }),
                ("[a-c]{1,2}", proptest::collection::vec(any::<u8>(), 0..4)).prop_map(|(k, v)| {
                    MetadataCommand::DeleteKvIfMatches {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        key: k,
                        expected: Bytes::from(v),
                    }
                }),
                (
                    "[a-c]{1,2}",
                    proptest::collection::vec(any::<u8>(), 0..4),
                    proptest::collection::vec(any::<u8>(), 0..4)
                )
                    .prop_map(|(k, e, v)| MetadataCommand::PutKvIfMatches {
                        proposer: Proposer::new(NODE_1, EPOCH_1),
                        key: k,
                        expected: Bytes::from(e),
                        value: Bytes::from(v),
                    }),
            ]
        }

        proptest! {
            /// After any command sequence: indexes are derivable from primaries,
            /// and a failed apply leaves the state bit-identical.
            #[test]
            fn indexes_consistent_and_apply_atomic(
                commands in proptest::collection::vec(arb_command(), 0..60)
            ) {
                let mut state = setup();
                for command in &commands {
                    let before = state.clone();
                    match apply(&mut state, command) {
                        Ok(_) => {}
                        Err(_) => prop_assert_eq!(&state, &before, "failed apply mutated state"),
                    }
                    assert_indexes_consistent(&state);
                }
                // Determinism: replay produces the identical state.
                let mut replay = setup();
                for command in &commands {
                    let _ = apply(&mut replay, command);
                }
                prop_assert_eq!(&state, &replay);
                // Snapshot round trip is exact identity on any reachable state.
                let restored = crate::snapshot::decode(&crate::snapshot::encode(&state))
                    .expect("snapshot of reachable state must decode");
                prop_assert_eq!(state, restored);
            }
        }
    }

    #[test]
    fn slot_weighted_placement_distributes_by_capacity() {
        let mut state = MetadataState::new();
        register_with_slots(&mut state, 1, EPOCH_1, 4);
        register_with_slots(&mut state, 2, EPOCH_2, 1);
        let mut owners = Vec::new();
        for _ in 0..5 {
            let stream_id = create(&mut state, NODE_1, EPOCH_1);
            owners.push(place(&mut state, stream_id));
        }
        assert_eq!(owners.iter().filter(|&&n| n == 1).count(), 4);
        assert_eq!(owners.iter().filter(|&&n| n == 2).count(), 1);
    }

    #[test]
    fn placement_tie_breaks_on_lowest_node_id() {
        let mut state = MetadataState::new();
        register_with_slots(&mut state, 2, EPOCH_2, 1);
        register_with_slots(&mut state, 1, EPOCH_1, 1);
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        assert_eq!(place(&mut state, stream_id), 1);
    }

    #[test]
    fn placement_is_idempotent_for_already_placed_stream() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        assert_eq!(place(&mut state, stream_id), NODE_1);
        let after_first = state.clone();
        assert_eq!(place(&mut state, stream_id), NODE_1);
        assert_eq!(state, after_first);
    }

    fn heartbeat(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::Heartbeat {
                proposer: Proposer::new(node_id, node_epoch),
            },
        )
    }

    /// A live node fences `node_id` as it currently stands.
    fn fence(
        state: &mut MetadataState,
        node_id: i32,
        node_epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        let heartbeats = state.nodes.get(&node_id).map_or(0, |node| node.heartbeats);
        let proposer = live(state);
        apply(
            state,
            &MetadataCommand::FenceNode {
                proposer: Some(proposer),
                node_id,
                node_epoch,
                heartbeats,
            },
        )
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
                &MetadataCommand::CreateStream {
                    proposer: Proposer::new(NODE_2, EPOCH_2),
                },
            )
            .is_err()
        );

        let reregistered = apply(
            &mut state,
            &MetadataCommand::RegisterNode(Registration {
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                slots: 1,
                ..Default::default()
            }),
        )
        .unwrap();
        assert_eq!(reregistered, MetadataResult::Id((EPOCH_2 + 1) as u64));
        assert!(!state.nodes[&NODE_2].fenced);
        heartbeat(&mut state, NODE_2, EPOCH_2 + 1).unwrap();

        assert!(matches!(
            fence(&mut state, NODE_2, EPOCH_2),
            Err(MetadataError::Redundant { .. })
        ));
    }

    fn registered(state: &mut MetadataState, wal: &str) -> Result<i64, MetadataError> {
        let registration = Registration {
            node_id: NODE_1,
            node_epoch: EPOCH_1,
            slots: 1,
            wal: wal.to_owned(),
            ..Default::default()
        };

        match apply(state, &MetadataCommand::RegisterNode(registration))? {
            MetadataResult::Id(epoch) => Ok(epoch as i64),
            other => panic!("unexpected result {other:?}"),
        }
    }

    const WAL_ONE: &str = "2@s3://wal/one";
    const WAL_TWO: &str = "2@s3://wal/two";

    #[test]
    fn a_registration_that_names_no_wal_keeps_the_stored_one() {
        let mut state = MetadataState::new();
        registered(&mut state, WAL_ONE).unwrap();

        registered(&mut state, "").unwrap();

        assert_eq!(state.nodes[&NODE_1].wal, WAL_ONE);
    }

    #[test]
    fn a_registration_that_names_a_wal_replaces_the_stored_one() {
        let mut state = MetadataState::new();
        registered(&mut state, WAL_ONE).unwrap();

        registered(&mut state, WAL_TWO).unwrap();

        assert_eq!(state.nodes[&NODE_1].wal, WAL_TWO);
    }

    #[test]
    fn a_registration_replaces_the_stored_timeout() {
        let mut state = MetadataState::new();
        let first = Registration {
            node_id: NODE_1,
            node_epoch: EPOCH_1,
            slots: 1,
            timeout: std::time::Duration::from_secs(30),
            ..Default::default()
        };
        let second = Registration {
            timeout: std::time::Duration::from_secs(10),
            ..first.clone()
        };

        apply(&mut state, &MetadataCommand::RegisterNode(first)).unwrap();
        let announced = state.nodes[&NODE_1].timeout;
        apply(&mut state, &MetadataCommand::RegisterNode(second)).unwrap();

        assert_eq!(announced, std::time::Duration::from_secs(30));
        assert_eq!(
            state.nodes[&NODE_1].timeout,
            std::time::Duration::from_secs(10)
        );
    }

    fn release(
        state: &mut MetadataState,
        proposer: Option<Proposer>,
        node_id: i32,
        node_epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        let release = MetadataCommand::ReleaseNode {
            proposer,
            node_id,
            node_epoch,
        };

        apply(state, &release)
    }

    #[test]
    fn a_release_closes_every_open_stream_of_a_fenced_node_and_no_other() {
        let mut state = setup();
        let held = [
            create(&mut state, NODE_1, EPOCH_1),
            create(&mut state, NODE_1, EPOCH_1),
        ];
        let elsewhere = create(&mut state, NODE_2, EPOCH_2);
        for stream_id in held {
            open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        }
        open(&mut state, NODE_2, EPOCH_2, elsewhere, 0).unwrap();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();

        let released = release(
            &mut state,
            Some(Proposer::new(NODE_2, EPOCH_2)),
            NODE_1,
            EPOCH_1,
        );

        assert_eq!(released, Ok(MetadataResult::Count(2)));
        for stream_id in held {
            assert_eq!(state.streams[&stream_id].state, StreamState::Closed);
        }
        assert_eq!(state.streams[&elsewhere].state, StreamState::Opened);
        assert_eq!(state.opening_count(NODE_1), 0);
    }

    #[test]
    fn a_release_is_refused_for_a_live_node_and_for_another_epoch() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        let releaser = Some(Proposer::new(NODE_2, EPOCH_2));

        let live = release(&mut state, releaser, NODE_1, EPOCH_1);
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        let stale = release(&mut state, releaser, NODE_1, EPOCH_1 - 1);

        assert!(matches!(live, Err(MetadataError::Redundant { .. })));
        assert!(matches!(stale, Err(MetadataError::Redundant { .. })));
        assert_eq!(state.streams[&stream_id].state, StreamState::Opened);
    }

    #[test]
    fn the_operator_fences_and_releases_a_silent_node() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        let heartbeats = state.nodes[&NODE_1].heartbeats;

        apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: None,
                node_id: NODE_1,
                node_epoch: EPOCH_1,
                heartbeats,
            },
        )
        .unwrap();
        let released = release(&mut state, None, NODE_1, EPOCH_1);

        assert!(state.nodes[&NODE_1].fenced);
        assert_eq!(released, Ok(MetadataResult::Count(1)));
        assert_eq!(state.streams[&stream_id].state, StreamState::Closed);
    }

    #[test]
    fn the_operator_does_not_fence_a_node_that_heartbeated() {
        let mut state = setup();
        let seen = state.nodes[&NODE_1].heartbeats;
        heartbeat(&mut state, NODE_1, EPOCH_1).unwrap();

        let fenced = apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: None,
                node_id: NODE_1,
                node_epoch: EPOCH_1,
                heartbeats: seen,
            },
        );

        assert!(matches!(fenced, Err(MetadataError::Redundant { .. })));
        assert!(!state.nodes[&NODE_1].fenced);
    }

    #[test]
    fn the_operator_does_not_release_a_live_node() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();

        let released = release(&mut state, None, NODE_1, EPOCH_1);

        assert!(matches!(released, Err(MetadataError::Redundant { .. })));
        assert_eq!(state.streams[&stream_id].state, StreamState::Opened);
    }

    #[test]
    fn a_fenced_node_cannot_propose_a_release() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_2, EPOCH_2);
        open(&mut state, NODE_2, EPOCH_2, stream_id, 0).unwrap();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        fence(&mut state, NODE_2, EPOCH_2).unwrap();

        let itself = release(
            &mut state,
            Some(Proposer::new(NODE_1, EPOCH_1)),
            NODE_1,
            EPOCH_1,
        );
        let other = release(
            &mut state,
            Some(Proposer::new(NODE_1, EPOCH_1)),
            NODE_2,
            EPOCH_2,
        );

        assert!(matches!(
            itself,
            Err(MetadataError::NodeEpochMismatch { .. })
        ));
        assert!(matches!(
            other,
            Err(MetadataError::NodeEpochMismatch { .. })
        ));
        assert_eq!(state.streams[&stream_id].state, StreamState::Opened);
    }

    #[test]
    fn a_second_release_closes_nothing() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        let releaser = Some(Proposer::new(NODE_2, EPOCH_2));
        release(&mut state, releaser, NODE_1, EPOCH_1).unwrap();

        let again = release(&mut state, releaser, NODE_1, EPOCH_1);

        assert_eq!(again, Ok(MetadataResult::Count(0)));
    }

    #[test]
    fn streams_of_fenced_nodes_are_placed_on_live_nodes() {
        let mut state = setup();
        let placed = create(&mut state, NODE_1, EPOCH_1);
        let opened = create(&mut state, NODE_1, EPOCH_1);
        assert_eq!(place(&mut state, placed), NODE_1);
        open(&mut state, NODE_1, EPOCH_1, opened, 0).unwrap();
        close(&mut state, NODE_1, EPOCH_1, opened, 0).unwrap();

        fence(&mut state, NODE_1, EPOCH_1).unwrap();

        assert_eq!(place(&mut state, placed), NODE_2);
        assert_eq!(place(&mut state, opened), NODE_2);
        assert!(!state.placed_by_node.contains_key(&(NODE_1, placed)));
        assert!(state.placed_by_node.contains_key(&(NODE_2, placed)));
        assert!(state.placed_by_node.contains_key(&(NODE_2, opened)));

        let fresh = create(&mut state, NODE_2, EPOCH_2);
        assert_eq!(place(&mut state, fresh), NODE_2);
    }

    #[test]
    fn placement_honours_a_requested_live_node() {
        let mut state = setup();
        let place_on = |state: &mut MetadataState, stream_id, node_id| {
            apply(
                state,
                &MetadataCommand::PlaceStream {
                    proposer: Proposer::new(NODE_1, EPOCH_1),
                    stream_id,
                    node_id: Some(node_id),
                },
            )
        };

        let requested = create(&mut state, NODE_1, EPOCH_1);
        assert_eq!(
            place_on(&mut state, requested, NODE_2).unwrap(),
            MetadataResult::Id(NODE_2 as u64)
        );
        assert_eq!(
            place_on(&mut state, requested, NODE_1).unwrap(),
            MetadataResult::Id(NODE_2 as u64),
            "a stream on a live node keeps it"
        );

        fence(&mut state, NODE_2, EPOCH_2).unwrap();
        let refused = create(&mut state, NODE_1, EPOCH_1);
        for node_id in [NODE_2, 99] {
            let err = place_on(&mut state, refused, node_id).unwrap_err();
            assert!(matches!(err, MetadataError::NoLiveNode { .. }), "{err}");
        }
    }

    #[test]
    fn opened_streams_keep_their_node_when_placed() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();

        fence(&mut state, NODE_1, EPOCH_1).unwrap();

        assert_eq!(place(&mut state, stream_id), NODE_1);
        assert_eq!(state.streams[&stream_id].state, StreamState::Opened);
    }

    #[test]
    fn closed_streams_stay_on_their_live_node() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_2, EPOCH_2, stream_id, 0).unwrap();
        close(&mut state, NODE_2, EPOCH_2, stream_id, 0).unwrap();

        assert_eq!(place(&mut state, stream_id), NODE_2);
        assert!(state.placed_by_node.contains_key(&(NODE_2, stream_id)));
    }

    #[test]
    fn completing_a_transfer_moves_the_placement() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        apply(
            &mut state,
            &MetadataCommand::TransferStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id,
                from_node: NODE_1,
                to_node: NODE_2,
            },
        )
        .unwrap();
        close(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        assert_eq!(place(&mut state, stream_id), NODE_1);

        apply(
            &mut state,
            &MetadataCommand::CompleteTransfer {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id,
                epoch: 0,
            },
        )
        .unwrap();

        assert_eq!(
            state.placed_by_node.keys().copied().collect::<Vec<_>>(),
            vec![(NODE_2, stream_id)]
        );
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
    fn node_loads_follow_their_streams_and_drive_placement() {
        let mut state = setup();
        let streams: Vec<u64> = (0..3)
            .map(|_| create(&mut state, NODE_1, EPOCH_1))
            .collect();

        let placed: Vec<i32> = streams.iter().map(|id| place(&mut state, *id)).collect();
        assert_eq!(placed, [NODE_1, NODE_2, NODE_1]);
        assert_eq!(
            state.streams_by_node,
            OrdMap::from(vec![(NODE_1, 2u64), (NODE_2, 1)])
        );

        open(&mut state, NODE_1, EPOCH_1, streams[0], 0).unwrap();
        close(&mut state, NODE_1, EPOCH_1, streams[0], 0).unwrap();
        assert_eq!(
            state.streams_by_node,
            OrdMap::from(vec![(NODE_1, 2u64), (NODE_2, 1)])
        );

        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id: streams[0],
                epoch: 0,
            },
        )
        .unwrap();
        assert_eq!(
            state.streams_by_node,
            OrdMap::from(vec![(NODE_1, 1u64), (NODE_2, 1)])
        );

        let next = create(&mut state, NODE_1, EPOCH_1);
        assert_eq!(place(&mut state, next), NODE_1);
        assert_indexes_consistent(&state);
    }

    #[test]
    fn place_open_close_delete_keeps_indexes_balanced() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        place(&mut state, stream_id);
        assert_eq!(state.placed_by_node.len(), 1);
        assert_eq!(state.opening_by_node.len(), 0);

        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        assert_eq!(state.placed_by_node.len(), 0);
        assert_eq!(state.opening_by_node.len(), 1);

        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        assert_eq!(state.placed_by_node.len(), 1);
        assert_eq!(state.opening_by_node.len(), 0);

        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                stream_id,
                epoch: 1,
            },
        )
        .unwrap();
        assert_eq!(state.placed_by_node.len(), 0);
        assert_eq!(state.opening_by_node.len(), 0);
    }

    #[test]
    fn place_then_open_by_different_node_moves_indexes() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        place(&mut state, stream_id);
        assert!(state.placed_by_node.contains_key(&(NODE_1, stream_id)));

        open(&mut state, NODE_2, EPOCH_2, stream_id, 1).unwrap();
        assert!(!state.placed_by_node.contains_key(&(NODE_1, stream_id)));
        assert!(state.opening_by_node.contains_key(&(NODE_2, stream_id)));
    }

    #[test]
    fn placing_nonexistent_stream_errors() {
        let mut state = setup();
        let err = apply(
            &mut state,
            &MetadataCommand::PlaceStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id: 999,
                node_id: None,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 1);
    }

    #[test]
    fn placement_without_nodes_with_slots_errors() {
        let mut state = MetadataState::new();
        register_with_slots(&mut state, NODE_1, EPOCH_1, 0);
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        let err = apply(
            &mut state,
            &MetadataCommand::PlaceStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id,
                node_id: None,
            },
        )
        .unwrap_err();
        assert!(matches!(err, MetadataError::NoLiveNode { .. }), "{err}");
    }

    #[test]
    fn snapshot_roundtrip_preserves_placed_by_node() {
        let mut state = MetadataState::new();
        register_with_slots(&mut state, 1, EPOCH_1, 4);
        register_with_slots(&mut state, 2, EPOCH_2, 1);
        for _ in 0..3 {
            let stream_id = create(&mut state, NODE_1, EPOCH_1);
            place(&mut state, stream_id);
        }
        let before = state.placed_by_node.clone();
        let restored = crate::snapshot::decode(&crate::snapshot::encode(&state)).unwrap();
        assert_eq!(restored.placed_by_node, before);
        assert_eq!(restored, state);
    }

    fn transfer(
        state: &mut MetadataState,
        stream_id: u64,
        from_node: i32,
        to_node: i32,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::TransferStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id,
                from_node,
                to_node,
            },
        )
    }

    fn complete(
        state: &mut MetadataState,
        stream_id: u64,
        epoch: i64,
    ) -> Result<MetadataResult, MetadataError> {
        apply(
            state,
            &MetadataCommand::CompleteTransfer {
                proposer: Proposer::new(NODE_1, EPOCH_1),
                stream_id,
                epoch,
            },
        )
    }

    #[test]
    fn transfer_records_pending_and_is_idempotent() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();

        transfer(&mut state, stream_id, NODE_1, NODE_2).unwrap();
        let pending = state.pending_transfers.get(&stream_id).unwrap();
        assert_eq!((pending.from_node, pending.to_node), (NODE_1, NODE_2));

        let after_first = state.clone();
        transfer(&mut state, stream_id, NODE_1, NODE_2).unwrap();
        assert_eq!(state, after_first);

        let err = transfer(&mut state, stream_id, NODE_2, NODE_1).unwrap_err();
        assert_eq!(err.code(), 99);
        assert_eq!(state, after_first);
    }

    #[test]
    fn transfer_requires_opened_on_source_and_registered_target() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);

        // Closed stream cannot transfer.
        assert_eq!(
            transfer(&mut state, stream_id, NODE_1, NODE_2)
                .unwrap_err()
                .code(),
            99
        );
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();

        // Wrong source node.
        assert_eq!(
            transfer(&mut state, stream_id, NODE_2, NODE_1)
                .unwrap_err()
                .code(),
            99
        );
        // Unregistered target.
        assert_eq!(
            transfer(&mut state, stream_id, NODE_1, 9)
                .unwrap_err()
                .code(),
            5
        );
        // Self transfer.
        assert_eq!(
            transfer(&mut state, stream_id, NODE_1, NODE_1)
                .unwrap_err()
                .code(),
            99
        );
        // Missing stream.
        assert_eq!(
            transfer(&mut state, 999, NODE_1, NODE_2)
                .unwrap_err()
                .code(),
            1
        );
        assert!(state.pending_transfers.is_empty());
    }

    #[test]
    fn complete_transfer_repoints_stream_and_clears_pending() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        transfer(&mut state, stream_id, NODE_1, NODE_2).unwrap();

        // Not closed yet.
        assert_eq!(complete(&mut state, stream_id, 1).unwrap_err().code(), 2);

        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        // Wrong epoch.
        assert_eq!(complete(&mut state, stream_id, 0).unwrap_err().code(), 4);

        complete(&mut state, stream_id, 1).unwrap();
        let row = state.streams.get(&stream_id).unwrap();
        assert_eq!(row.node_id, NODE_2);
        assert_eq!(row.state, StreamState::Closed);
        assert!(state.pending_transfers.is_empty());
        assert_eq!(
            state.placed_by_node.keys().copied().collect::<Vec<_>>(),
            vec![(NODE_2, stream_id)]
        );

        // Redundant completion.
        assert!(
            complete(&mut state, stream_id, 1)
                .unwrap_err()
                .is_redundant()
        );

        // The target opens with a bumped epoch.
        open(&mut state, NODE_2, EPOCH_2, stream_id, 2).unwrap();
        assert_eq!(state.streams.get(&stream_id).unwrap().node_id, NODE_2);
        assert!(state.opening_by_node.contains_key(&(NODE_2, stream_id)));
    }

    #[test]
    fn delete_stream_clears_pending_transfer() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        transfer(&mut state, stream_id, NODE_1, NODE_2).unwrap();
        close(&mut state, NODE_1, EPOCH_1, stream_id, 1).unwrap();
        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                stream_id,
                epoch: 1,
            },
        )
        .unwrap();
        assert!(state.pending_transfers.is_empty());
    }

    #[test]
    fn create_streams_assigns_consecutive_ids() {
        let mut state = setup();
        let single = create(&mut state, NODE_1, EPOCH_1);
        let result = apply(
            &mut state,
            &MetadataCommand::CreateStreams {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                count: 3,
            },
        )
        .unwrap();
        assert_eq!(result, MetadataResult::Id(single + 1));
        for id in single + 1..single + 4 {
            let row = state.streams.get(&id).unwrap();
            assert_eq!(row.epoch, -1);
            assert_eq!(row.node_id, -1);
            assert_eq!(row.state, StreamState::Closed);
        }
        assert_eq!(state.next_stream_id, single + 4);
    }

    #[test]
    fn create_streams_validates_count_and_epoch() {
        let mut state = setup();
        let before = state.clone();
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStreams {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                count: 0,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 99);
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStreams {
                proposer: Proposer::new(NODE_1, EPOCH_1),

                count: MAX_CREATE_STREAMS + 1,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 99);
        let err = apply(
            &mut state,
            &MetadataCommand::CreateStreams {
                proposer: Proposer::new(NODE_1, EPOCH_1 + 1),

                count: 1,
            },
        )
        .unwrap_err();
        assert_eq!(err.code(), 5);
        assert_eq!(state, before);
    }

    #[test]
    fn a_fenced_node_cannot_fence_or_write() {
        let mut state = setup();
        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        let before = state.clone();

        let fenced = Proposer::new(NODE_1, EPOCH_1);
        for command in [
            MetadataCommand::FenceNode {
                proposer: Some(fenced),
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: state.nodes[&NODE_2].heartbeats,
            },
            MetadataCommand::PutKv {
                proposer: fenced,
                key: "k".into(),
                value: Bytes::from_static(b"v"),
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
                proposer: Some(Proposer::new(NODE_1, EPOCH_1)),
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: seen,
            },
        );
        assert!(matches!(stale, Err(MetadataError::Redundant { .. })));
        assert!(!state.nodes[&NODE_2].fenced);

        fence(&mut state, NODE_2, EPOCH_2).unwrap();
        assert!(state.nodes[&NODE_2].fenced);
    }

    #[test]
    fn a_node_leaving_fences_itself_whatever_heartbeats_landed() {
        let mut state = setup();
        let seen = state.nodes[&NODE_2].heartbeats;
        heartbeat(&mut state, NODE_2, EPOCH_2).unwrap();

        apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: Some(Proposer::new(NODE_2, EPOCH_2)),
                node_id: NODE_2,
                node_epoch: EPOCH_2,
                heartbeats: seen,
            },
        )
        .unwrap();

        assert!(state.nodes[&NODE_2].fenced);
    }

    #[test]
    fn only_the_owner_closes_trims_or_deletes_until_it_is_fenced() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        let trim = |state: &mut MetadataState, node_id, node_epoch| {
            apply(
                state,
                &MetadataCommand::TrimStream {
                    proposer: Proposer::new(node_id, node_epoch),
                    stream_id,
                    epoch: 0,
                    new_start_offset: 0,
                },
            )
        };

        let err = close(&mut state, NODE_2, EPOCH_2, stream_id, 0).unwrap_err();
        assert!(matches!(err, MetadataError::StreamFenced { .. }), "{err}");
        let err = trim(&mut state, NODE_2, EPOCH_2).unwrap_err();
        assert!(matches!(err, MetadataError::StreamFenced { .. }), "{err}");
        trim(&mut state, NODE_1, EPOCH_1).unwrap();

        fence(&mut state, NODE_1, EPOCH_1).unwrap();
        close(&mut state, NODE_2, EPOCH_2, stream_id, 0).unwrap();
        apply(
            &mut state,
            &MetadataCommand::DeleteStream {
                proposer: Proposer::new(NODE_2, EPOCH_2),
                stream_id,
                epoch: 0,
            },
        )
        .unwrap();
        assert!(!state.streams.contains_key(&stream_id));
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

    #[test]
    fn transfers_never_target_a_fenced_node() {
        let mut state = setup();
        let stream_id = create(&mut state, NODE_1, EPOCH_1);
        open(&mut state, NODE_1, EPOCH_1, stream_id, 0).unwrap();
        fence(&mut state, NODE_2, EPOCH_2).unwrap();

        let err = transfer(&mut state, stream_id, NODE_1, NODE_2).unwrap_err();
        assert!(
            matches!(err, MetadataError::NodeEpochMismatch { .. }),
            "{err}"
        );
        assert!(state.pending_transfers.is_empty());
    }
}
