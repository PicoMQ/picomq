//! Command wire codec: version prefix, type byte, then fields in declaration
//! order. All integers are little-endian. Strings and blobs are
//! u32-length-prefixed.

use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use s3stream::{
    CommitStreamSetObjectRequest, CompactOperations, CompactStreamObjectRequest, ObjectStreamRange,
    StreamMetadata, StreamObject, StreamState,
};

use crate::command::{MetadataCommand, MetadataResult, Proposer, Registration};

/// Current command and result wire version. A layout change bumps it and
/// keeps reading every earlier version, because a metadata log holds the
/// commands of the versions that wrote it.
pub const CODEC_VERSION: u8 = 1;

const TIMEOUT_VERSION: u8 = 1;
const OPERATOR_VERSION: u8 = 1;

/// Decode failures (corrupt entry, unknown version/type).
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("unsupported codec version {0}")]
    UnsupportedVersion(u8),
    #[error("unknown command type {0}")]
    UnknownCommand(u8),
    #[error("unknown result tag {0}")]
    UnknownResult(u8),
    #[error("corrupt encoding: {0}")]
    Corrupt(String),
}

/// Encode one command (version byte + body).
pub fn encode_command(command: &MetadataCommand) -> Bytes {
    let mut buf = BytesMut::new();
    buf.put_u8(CODEC_VERSION);
    put_command_body(&mut buf, command);
    buf.freeze()
}

/// Decode one command. Rejects unknown versions, unknown types, truncation,
/// and trailing bytes.
pub fn decode_command(bytes: &[u8]) -> Result<MetadataCommand, CodecError> {
    let mut buf = bytes;
    let version = get_version(&mut buf)?;
    let command = get_command_body(&mut buf, version)?;
    ensure_drained(buf)?;
    Ok(command)
}

/// Encode a command batch: one replicated-log entry. Deterministic, so
/// replicas replay the batch in order.
pub fn encode_batch(commands: &[MetadataCommand]) -> Bytes {
    let mut buf = BytesMut::new();
    buf.put_u8(CODEC_VERSION);
    buf.put_u32_le(commands.len() as u32);
    for command in commands {
        put_command_body(&mut buf, command);
    }
    buf.freeze()
}

/// Decode a command batch (a full log entry payload).
pub fn decode_batch(bytes: &[u8]) -> Result<Vec<MetadataCommand>, CodecError> {
    let mut buf = bytes;
    let version = get_version(&mut buf)?;
    let count = get_u32(&mut buf)? as usize;
    let mut commands = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        commands.push(get_command_body(&mut buf, version)?);
    }
    ensure_drained(buf)?;
    Ok(commands)
}

/// Encode a result for the leader-forwarding RPC response.
///
/// Type tags: 0 = Unit, 1 = Id, 2 = Count, 3 = Stream, 5 = Value(Some),
/// 6 = Value(None). Tag 4 is reserved. The typed enum must round-trip.
pub fn encode_result(result: &MetadataResult) -> Bytes {
    let mut buf = BytesMut::new();
    buf.put_u8(CODEC_VERSION);
    match result {
        MetadataResult::Unit => buf.put_u8(0),
        MetadataResult::Id(id) => {
            buf.put_u8(1);
            buf.put_u64_le(*id);
        }
        MetadataResult::Count(count) => {
            buf.put_u8(2);
            buf.put_u64_le(*count);
        }
        MetadataResult::Stream(metadata) => {
            buf.put_u8(3);
            buf.put_u64_le(metadata.stream_id);
            buf.put_u64_le(metadata.epoch);
            buf.put_u64_le(metadata.start_offset);
            buf.put_u64_le(metadata.end_offset);
            buf.put_u8(match metadata.state {
                StreamState::Closed => 0,
                StreamState::Opened => 1,
            });
            buf.put_i32_le(metadata.node_id);
        }
        MetadataResult::Value(Some(value)) => {
            buf.put_u8(5);
            buf.put_u32_le(value.len() as u32);
            buf.put_slice(value);
        }
        MetadataResult::Value(None) => buf.put_u8(6),
    }
    buf.freeze()
}

/// Decode a result.
pub fn decode_result(bytes: &[u8]) -> Result<MetadataResult, CodecError> {
    let mut buf = bytes;
    get_version(&mut buf)?;
    let tag = get_u8(&mut buf)?;
    let result = match tag {
        0 => MetadataResult::Unit,
        1 => MetadataResult::Id(get_u64(&mut buf)?),
        2 => MetadataResult::Count(get_u64(&mut buf)?),
        3 => {
            let stream_id = get_u64(&mut buf)?;
            let epoch = get_u64(&mut buf)?;
            let start_offset = get_u64(&mut buf)?;
            let end_offset = get_u64(&mut buf)?;
            let state = match get_u8(&mut buf)? {
                0 => StreamState::Closed,
                1 => StreamState::Opened,
                other => return Err(CodecError::Corrupt(format!("stream state {other}"))),
            };
            let node_id = get_i32(&mut buf)?;
            MetadataResult::Stream(StreamMetadata {
                stream_id,
                epoch,
                start_offset,
                end_offset,
                state,
                node_id,
            })
        }
        5 => {
            let len = get_u32(&mut buf)? as usize;
            if buf.remaining() < len {
                return Err(CodecError::Corrupt("value truncated".into()));
            }
            let value = Bytes::copy_from_slice(&buf[..len]);
            buf.advance(len);
            MetadataResult::Value(Some(value))
        }
        6 => MetadataResult::Value(None),
        other => return Err(CodecError::UnknownResult(other)),
    };
    ensure_drained(buf)?;
    Ok(result)
}

// Command bodies: type byte + fields, no version prefix, shared by the single
// and batch encodings.

fn put_command_body(buf: &mut BytesMut, command: &MetadataCommand) {
    buf.put_u8(command.type_code());

    match command {
        MetadataCommand::RegisterNode(Registration {
            node_id,
            node_epoch,
            http_address,
            slots,
            protocol_addresses,
            wal,
            timeout,
        }) => {
            buf.put_i32_le(*node_id);
            buf.put_i64_le(*node_epoch);
            put_str(buf, http_address);
            buf.put_u32_le(*slots);
            put_str_map(buf, protocol_addresses);
            put_str(buf, wal);
            buf.put_u64_le(picomq_common::millis(*timeout));
        }
        MetadataCommand::SetNodeSlots {
            proposer,
            node_id,
            slots,
        } => {
            put_proposer(buf, *proposer);
            buf.put_i32_le(*node_id);
            buf.put_u32_le(*slots);
        }
        MetadataCommand::Heartbeat { proposer } | MetadataCommand::CreateStream { proposer } => {
            put_proposer(buf, *proposer);
        }
        MetadataCommand::FenceNode {
            proposer,
            node_id,
            node_epoch,
            heartbeats,
        } => {
            put_optional_proposer(buf, *proposer);
            buf.put_i32_le(*node_id);
            buf.put_i64_le(*node_epoch);
            buf.put_u64_le(*heartbeats);
        }
        MetadataCommand::ReleaseNode {
            proposer,
            node_id,
            node_epoch,
        } => {
            put_optional_proposer(buf, *proposer);
            buf.put_i32_le(*node_id);
            buf.put_i64_le(*node_epoch);
        }
        MetadataCommand::OpenStream {
            proposer,
            stream_id,
            epoch,
        }
        | MetadataCommand::CloseStream {
            proposer,
            stream_id,
            epoch,
        }
        | MetadataCommand::DeleteStream {
            proposer,
            stream_id,
            epoch,
        }
        | MetadataCommand::CompleteTransfer {
            proposer,
            stream_id,
            epoch,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u64_le(*stream_id);
            buf.put_i64_le(*epoch);
        }
        MetadataCommand::TrimStream {
            proposer,
            stream_id,
            epoch,
            new_start_offset,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u64_le(*stream_id);
            buf.put_i64_le(*epoch);
            buf.put_u64_le(*new_start_offset);
        }
        MetadataCommand::PrepareObject {
            proposer,
            count,
            ttl_ms,
            now_ms,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u32_le(*count);
            buf.put_i64_le(*ttl_ms);
            buf.put_i64_le(*now_ms);
        }
        MetadataCommand::CommitStreamSetObject {
            proposer,
            request,
            now_ms,
        } => {
            put_proposer(buf, *proposer);
            buf.put_i64_le(*now_ms);
            put_commit_request(buf, request);
        }
        MetadataCommand::CompactStreamObject {
            proposer,
            request,
            now_ms,
        } => {
            put_proposer(buf, *proposer);
            buf.put_i64_le(*now_ms);
            put_compact_request(buf, request);
        }
        MetadataCommand::ExpirePreparedObjects { proposer, now_ms } => {
            put_proposer(buf, *proposer);
            buf.put_i64_le(*now_ms);
        }
        MetadataCommand::CleanDestroyedObjects {
            proposer,
            object_ids,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u32_le(object_ids.len() as u32);
            for id in object_ids {
                buf.put_u64_le(*id);
            }
        }
        MetadataCommand::PutKv {
            proposer,
            key,
            value,
        }
        | MetadataCommand::PutKvIfAbsent {
            proposer,
            key,
            value,
        } => {
            put_proposer(buf, *proposer);
            put_str(buf, key);
            put_blob(buf, value);
        }
        MetadataCommand::DeleteKv { proposer, key } => {
            put_proposer(buf, *proposer);
            put_str(buf, key);
        }
        MetadataCommand::DeleteKvIfMatches {
            proposer,
            key,
            expected,
        } => {
            put_proposer(buf, *proposer);
            put_str(buf, key);
            put_blob(buf, expected);
        }
        MetadataCommand::PutKvIfMatches {
            proposer,
            key,
            expected,
            value,
        } => {
            put_proposer(buf, *proposer);
            put_str(buf, key);
            put_blob(buf, expected);
            put_blob(buf, value);
        }
        MetadataCommand::TransferStream {
            proposer,
            stream_id,
            from_node,
            to_node,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u64_le(*stream_id);
            buf.put_i32_le(*from_node);
            buf.put_i32_le(*to_node);
        }
        MetadataCommand::CreateStreams { proposer, count }
        | MetadataCommand::AllocateProducerIds { proposer, count } => {
            put_proposer(buf, *proposer);
            buf.put_u32_le(*count);
        }
        MetadataCommand::PlaceStream {
            proposer,
            stream_id,
            node_id,
        } => {
            put_proposer(buf, *proposer);
            buf.put_u64_le(*stream_id);
            match node_id {
                Some(node_id) => {
                    buf.put_u8(1);
                    buf.put_i32_le(*node_id);
                }
                None => buf.put_u8(0),
            }
        }
    }
}

fn get_command_body(buf: &mut &[u8], version: u8) -> Result<MetadataCommand, CodecError> {
    let type_code = get_u8(buf)?;
    if type_code == 10 {
        return Ok(MetadataCommand::RegisterNode(Registration {
            node_id: get_i32(buf)?,
            node_epoch: get_i64(buf)?,
            http_address: get_str(buf)?,
            slots: get_u32(buf)?,
            protocol_addresses: get_str_map(buf)?,
            wal: get_str(buf)?,
            timeout: if version >= TIMEOUT_VERSION {
                Duration::from_millis(get_u64(buf)?)
            } else {
                Duration::ZERO
            },
        }));
    }

    Ok(match type_code {
        1 => MetadataCommand::CreateStream {
            proposer: get_proposer(buf)?,
        },
        2 => MetadataCommand::OpenStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            epoch: get_i64(buf)?,
        },
        3 => MetadataCommand::TrimStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            epoch: get_i64(buf)?,
            new_start_offset: get_u64(buf)?,
        },
        4 => MetadataCommand::CloseStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            epoch: get_i64(buf)?,
        },
        5 => MetadataCommand::DeleteStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            epoch: get_i64(buf)?,
        },
        6 => MetadataCommand::PrepareObject {
            proposer: get_proposer(buf)?,
            count: get_u32(buf)?,
            ttl_ms: get_i64(buf)?,
            now_ms: get_i64(buf)?,
        },
        7 => {
            let proposer = get_proposer(buf)?;
            let now_ms = get_i64(buf)?;
            MetadataCommand::CommitStreamSetObject {
                proposer,
                request: get_commit_request(buf)?,
                now_ms,
            }
        }
        8 => {
            let proposer = get_proposer(buf)?;
            let now_ms = get_i64(buf)?;
            MetadataCommand::CompactStreamObject {
                proposer,
                request: get_compact_request(buf)?,
                now_ms,
            }
        }
        9 => MetadataCommand::ExpirePreparedObjects {
            proposer: get_proposer(buf)?,
            now_ms: get_i64(buf)?,
        },
        11 => {
            let proposer = get_proposer(buf)?;
            let count = get_u32(buf)? as usize;
            let mut object_ids = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                object_ids.push(get_u64(buf)?);
            }
            MetadataCommand::CleanDestroyedObjects {
                proposer,
                object_ids,
            }
        }
        12 => MetadataCommand::PutKv {
            proposer: get_proposer(buf)?,
            key: get_str(buf)?,
            value: get_blob(buf)?,
        },
        13 => MetadataCommand::PutKvIfAbsent {
            proposer: get_proposer(buf)?,
            key: get_str(buf)?,
            value: get_blob(buf)?,
        },
        14 => MetadataCommand::DeleteKv {
            proposer: get_proposer(buf)?,
            key: get_str(buf)?,
        },
        15 => MetadataCommand::TransferStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            from_node: get_i32(buf)?,
            to_node: get_i32(buf)?,
        },
        16 => MetadataCommand::CompleteTransfer {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            epoch: get_i64(buf)?,
        },
        17 => MetadataCommand::CreateStreams {
            proposer: get_proposer(buf)?,
            count: get_u32(buf)?,
        },
        18 => MetadataCommand::PlaceStream {
            proposer: get_proposer(buf)?,
            stream_id: get_u64(buf)?,
            node_id: match get_u8(buf)? {
                0 => None,
                1 => Some(get_i32(buf)?),
                other => return Err(CodecError::Corrupt(format!("place stream tag {other}"))),
            },
        },
        19 => MetadataCommand::DeleteKvIfMatches {
            proposer: get_proposer(buf)?,
            key: get_str(buf)?,
            expected: get_blob(buf)?,
        },
        20 => MetadataCommand::AllocateProducerIds {
            proposer: get_proposer(buf)?,
            count: get_u32(buf)?,
        },
        21 => MetadataCommand::PutKvIfMatches {
            proposer: get_proposer(buf)?,
            key: get_str(buf)?,
            expected: get_blob(buf)?,
            value: get_blob(buf)?,
        },
        22 => MetadataCommand::Heartbeat {
            proposer: get_proposer(buf)?,
        },
        23 => MetadataCommand::FenceNode {
            proposer: get_optional_proposer(buf, version)?,
            node_id: get_i32(buf)?,
            node_epoch: get_i64(buf)?,
            heartbeats: get_u64(buf)?,
        },
        24 => MetadataCommand::SetNodeSlots {
            proposer: get_proposer(buf)?,
            node_id: get_i32(buf)?,
            slots: get_u32(buf)?,
        },
        25 => MetadataCommand::ReleaseNode {
            proposer: get_optional_proposer(buf, version)?,
            node_id: get_i32(buf)?,
            node_epoch: get_i64(buf)?,
        },
        other => return Err(CodecError::UnknownCommand(other)),
    })
}

/// Commit request wire layout. There is no `order_id` field.
fn put_commit_request(buf: &mut BytesMut, request: &CommitStreamSetObjectRequest) {
    buf.put_u64_le(request.object_id);
    buf.put_u64_le(request.object_size);
    buf.put_u32_le(request.attributes);
    buf.put_u32_le(request.stream_ranges.len() as u32);
    for range in &request.stream_ranges {
        buf.put_u64_le(range.stream_id);
        buf.put_u64_le(range.epoch);
        buf.put_u64_le(range.start_offset);
        buf.put_u64_le(range.end_offset);
        buf.put_u64_le(range.size);
    }
    buf.put_u32_le(request.stream_objects.len() as u32);
    for object in &request.stream_objects {
        buf.put_u64_le(object.object_id);
        buf.put_u64_le(object.object_size);
        buf.put_u64_le(object.stream_id);
        buf.put_u64_le(object.start_offset);
        buf.put_u64_le(object.end_offset);
        buf.put_u32_le(object.attributes);
    }
    buf.put_u32_le(request.compacted_object_ids.len() as u32);
    for id in &request.compacted_object_ids {
        buf.put_u64_le(*id);
    }
}

fn get_commit_request(buf: &mut &[u8]) -> Result<CommitStreamSetObjectRequest, CodecError> {
    let object_id = get_u64(buf)?;
    let object_size = get_u64(buf)?;
    let attributes = get_u32(buf)?;
    let range_count = get_u32(buf)? as usize;
    let mut stream_ranges = Vec::with_capacity(range_count.min(4096));
    for _ in 0..range_count {
        stream_ranges.push(ObjectStreamRange {
            stream_id: get_u64(buf)?,
            epoch: get_u64(buf)?,
            start_offset: get_u64(buf)?,
            end_offset: get_u64(buf)?,
            size: get_u64(buf)?,
        });
    }
    let object_count = get_u32(buf)? as usize;
    let mut stream_objects = Vec::with_capacity(object_count.min(4096));
    for _ in 0..object_count {
        stream_objects.push(StreamObject {
            object_id: get_u64(buf)?,
            object_size: get_u64(buf)?,
            stream_id: get_u64(buf)?,
            start_offset: get_u64(buf)?,
            end_offset: get_u64(buf)?,
            attributes: get_u32(buf)?,
        });
    }
    let compacted_count = get_u32(buf)? as usize;
    let mut compacted_object_ids = Vec::with_capacity(compacted_count.min(4096));
    for _ in 0..compacted_count {
        compacted_object_ids.push(get_u64(buf)?);
    }
    Ok(CommitStreamSetObjectRequest {
        object_id,
        object_size,
        attributes,
        stream_ranges,
        stream_objects,
        compacted_object_ids,
    })
}

/// `CompactOperations` bytes
/// match the snapshot codec: Delete=0, KeepData=1, DeepDelete=2.
fn put_compact_request(buf: &mut BytesMut, request: &CompactStreamObjectRequest) {
    buf.put_u64_le(request.object_id);
    buf.put_u64_le(request.object_size);
    buf.put_u64_le(request.stream_id);
    buf.put_u64_le(request.stream_epoch);
    buf.put_u64_le(request.start_offset);
    buf.put_u64_le(request.end_offset);
    buf.put_u32_le(request.attributes);
    buf.put_u32_le(request.source_object_ids.len() as u32);
    for id in &request.source_object_ids {
        buf.put_u64_le(*id);
    }
    buf.put_u32_le(request.operations.len() as u32);
    for op in &request.operations {
        buf.put_u8(*op as u8);
    }
}

fn get_compact_request(buf: &mut &[u8]) -> Result<CompactStreamObjectRequest, CodecError> {
    let object_id = get_u64(buf)?;
    let object_size = get_u64(buf)?;
    let stream_id = get_u64(buf)?;
    let stream_epoch = get_u64(buf)?;
    let start_offset = get_u64(buf)?;
    let end_offset = get_u64(buf)?;
    let attributes = get_u32(buf)?;
    let source_count = get_u32(buf)? as usize;
    let mut source_object_ids = Vec::with_capacity(source_count.min(4096));
    for _ in 0..source_count {
        source_object_ids.push(get_u64(buf)?);
    }
    let op_count = get_u32(buf)? as usize;
    let mut operations = Vec::with_capacity(op_count.min(4096));
    for _ in 0..op_count {
        operations.push(match get_u8(buf)? {
            0 => CompactOperations::Delete,
            1 => CompactOperations::KeepData,
            2 => CompactOperations::DeepDelete,
            other => return Err(CodecError::Corrupt(format!("compact operation {other}"))),
        });
    }
    Ok(CompactStreamObjectRequest {
        object_id,
        object_size,
        stream_id,
        stream_epoch,
        start_offset,
        end_offset,
        source_object_ids,
        operations,
        attributes,
    })
}

// Primitive helpers: every read is bounds-checked, truncation is an error.

fn get_version(buf: &mut &[u8]) -> Result<u8, CodecError> {
    let version = get_u8(buf)?;
    if version > CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(version));
    }
    Ok(version)
}

fn ensure_drained(buf: &[u8]) -> Result<(), CodecError> {
    if buf.has_remaining() {
        return Err(CodecError::Corrupt(format!(
            "{} trailing bytes",
            buf.remaining()
        )));
    }
    Ok(())
}

fn put_str(buf: &mut BytesMut, s: &str) {
    buf.put_u32_le(s.len() as u32);
    buf.put_slice(s.as_bytes());
}

fn put_str_map(buf: &mut BytesMut, map: &std::collections::BTreeMap<String, String>) {
    buf.put_u32_le(map.len() as u32);
    for (key, value) in map {
        put_str(buf, key);
        put_str(buf, value);
    }
}

fn get_str_map(buf: &mut &[u8]) -> Result<std::collections::BTreeMap<String, String>, CodecError> {
    let len = get_u32(buf)? as usize;
    let mut map = std::collections::BTreeMap::new();
    for _ in 0..len {
        let key = get_str(buf)?;
        let value = get_str(buf)?;
        map.insert(key, value);
    }
    Ok(map)
}

fn get_str(buf: &mut &[u8]) -> Result<String, CodecError> {
    let len = get_u32(buf)? as usize;
    if buf.remaining() < len {
        return Err(CodecError::Corrupt("string truncated".into()));
    }
    let s = std::str::from_utf8(&buf[..len])
        .map_err(|e| CodecError::Corrupt(format!("invalid utf-8: {e}")))?
        .to_owned();
    buf.advance(len);
    Ok(s)
}

fn put_proposer(buf: &mut BytesMut, proposer: Proposer) {
    buf.put_i32_le(proposer.node_id);
    buf.put_i64_le(proposer.node_epoch);
}

fn get_proposer(buf: &mut &[u8]) -> Result<Proposer, CodecError> {
    Ok(Proposer::new(get_i32(buf)?, get_i64(buf)?))
}

fn put_optional_proposer(buf: &mut BytesMut, proposer: Option<Proposer>) {
    match proposer {
        Some(proposer) => {
            buf.put_u8(1);
            put_proposer(buf, proposer);
        }
        None => buf.put_u8(0),
    }
}

fn get_optional_proposer(buf: &mut &[u8], version: u8) -> Result<Option<Proposer>, CodecError> {
    if version < OPERATOR_VERSION {
        return Ok(Some(get_proposer(buf)?));
    }

    match get_u8(buf)? {
        0 => Ok(None),
        1 => Ok(Some(get_proposer(buf)?)),
        other => Err(CodecError::Corrupt(format!(
            "optional proposer tag {other}"
        ))),
    }
}

fn put_blob(buf: &mut BytesMut, value: &[u8]) {
    buf.put_u32_le(value.len() as u32);
    buf.put_slice(value);
}

fn get_blob(buf: &mut &[u8]) -> Result<Bytes, CodecError> {
    let len = get_u32(buf)? as usize;
    if buf.remaining() < len {
        return Err(CodecError::Corrupt("blob truncated".into()));
    }
    let value = Bytes::copy_from_slice(&buf[..len]);
    buf.advance(len);
    Ok(value)
}

macro_rules! checked_get {
    ($name:ident, $ty:ty, $get:ident, $size:expr_2021) => {
        fn $name(buf: &mut &[u8]) -> Result<$ty, CodecError> {
            if buf.remaining() < $size {
                return Err(CodecError::Corrupt(
                    concat!("truncated reading ", stringify!($ty)).into(),
                ));
            }
            Ok(buf.$get())
        }
    };
}

checked_get!(get_u8, u8, get_u8, 1);
checked_get!(get_u32, u32, get_u32_le, 4);
checked_get!(get_i32, i32, get_i32_le, 4);
checked_get!(get_u64, u64, get_u64_le, 8);
checked_get!(get_i64, i64, get_i64_le, 8);

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn all_commands() -> Vec<MetadataCommand> {
        vec![
            MetadataCommand::CreateStream {
                proposer: Proposer::new(7, 100),
            },
            MetadataCommand::OpenStream {
                proposer: Proposer::new(7, 100),

                stream_id: 3,
                epoch: 9,
            },
            MetadataCommand::TrimStream {
                proposer: Proposer::new(7, 100),

                stream_id: 3,
                epoch: 9,
                new_start_offset: 4,
            },
            MetadataCommand::CloseStream {
                proposer: Proposer::new(7, 100),

                stream_id: 3,
                epoch: 9,
            },
            MetadataCommand::DeleteStream {
                proposer: Proposer::new(7, 100),

                stream_id: 3,
                epoch: 9,
            },
            MetadataCommand::PrepareObject {
                proposer: Proposer::new(7, 100),

                count: 2,
                ttl_ms: 1000,
                now_ms: 50,
            },
            MetadataCommand::CommitStreamSetObject {
                proposer: Proposer::new(7, 100),

                request: CommitStreamSetObjectRequest {
                    object_id: 11,
                    object_size: 128,
                    attributes: 1,
                    stream_ranges: vec![ObjectStreamRange {
                        stream_id: 3,
                        epoch: 1,
                        start_offset: 0,
                        end_offset: 10,
                        size: 128,
                    }],
                    stream_objects: vec![StreamObject {
                        object_id: 12,
                        object_size: 64,
                        stream_id: 3,
                        start_offset: 10,
                        end_offset: 20,
                        attributes: 2,
                    }],
                    compacted_object_ids: vec![1, 2],
                },
                now_ms: 123,
            },
            MetadataCommand::CompactStreamObject {
                proposer: Proposer::new(7, 100),

                request: CompactStreamObjectRequest {
                    object_id: 20,
                    object_size: 64,
                    stream_id: 3,
                    stream_epoch: 9,
                    start_offset: 0,
                    end_offset: 20,
                    source_object_ids: vec![12, 13, 14],
                    operations: vec![
                        CompactOperations::Delete,
                        CompactOperations::KeepData,
                        CompactOperations::DeepDelete,
                    ],
                    attributes: 3,
                },
                now_ms: 456,
            },
            MetadataCommand::ExpirePreparedObjects {
                proposer: Proposer::new(1, 10),
                now_ms: 99,
            },
            MetadataCommand::RegisterNode(Registration {
                wal: "2@s3://wal/node-7".into(),
                node_id: 7,
                node_epoch: 100,
                http_address: "http://127.0.0.1:8080".into(),
                slots: 4,
                protocol_addresses: std::collections::BTreeMap::from([(
                    "kafka".to_owned(),
                    "127.0.0.1:9092".to_owned(),
                )]),
                timeout: Duration::from_secs(30),
            }),
            MetadataCommand::RegisterNode(Registration {
                node_id: 7,
                node_epoch: 100,
                http_address: "".into(),
                slots: 1,
                ..Default::default()
            }),
            MetadataCommand::PlaceStream {
                proposer: Proposer::new(1, 10),
                stream_id: 42,
                node_id: None,
            },
            MetadataCommand::PlaceStream {
                proposer: Proposer::new(1, 10),
                stream_id: 43,
                node_id: Some(2),
            },
            MetadataCommand::Heartbeat {
                proposer: Proposer::new(7, 100),
            },
            MetadataCommand::FenceNode {
                proposer: Some(Proposer::new(1, 10)),
                node_id: 8,
                node_epoch: 200,
                heartbeats: 7,
            },
            MetadataCommand::FenceNode {
                proposer: None,
                node_id: 8,
                node_epoch: 200,
                heartbeats: 7,
            },
            MetadataCommand::ReleaseNode {
                proposer: Some(Proposer::new(1, 10)),
                node_id: 8,
                node_epoch: 200,
            },
            MetadataCommand::ReleaseNode {
                proposer: None,
                node_id: 8,
                node_epoch: 200,
            },
            MetadataCommand::SetNodeSlots {
                proposer: Proposer::new(1, 10),
                node_id: 8,
                slots: 3,
            },
            MetadataCommand::TransferStream {
                proposer: Proposer::new(1, 10),
                stream_id: 3,
                from_node: 7,
                to_node: 8,
            },
            MetadataCommand::CompleteTransfer {
                proposer: Proposer::new(1, 10),
                stream_id: 3,
                epoch: 9,
            },
            MetadataCommand::CreateStreams {
                proposer: Proposer::new(7, 100),

                count: 16,
            },
            MetadataCommand::AllocateProducerIds {
                proposer: Proposer::new(7, 100),

                count: 8,
            },
            MetadataCommand::CleanDestroyedObjects {
                proposer: Proposer::new(1, 10),
                object_ids: vec![1, 2, 3],
            },
            MetadataCommand::PutKv {
                proposer: Proposer::new(1, 10),
                key: "path/a".into(),
                value: Bytes::from_static(&[1, 2, 3]),
            },
            MetadataCommand::PutKvIfAbsent {
                proposer: Proposer::new(1, 10),
                key: "path/b".into(),
                value: Bytes::from_static(&[4, 5]),
            },
            MetadataCommand::DeleteKv {
                proposer: Proposer::new(1, 10),
                key: "path/c".into(),
            },
            MetadataCommand::DeleteKvIfMatches {
                proposer: Proposer::new(1, 10),
                key: "path/d".into(),
                expected: Bytes::from_static(&[6, 7, 8]),
            },
            MetadataCommand::PutKvIfMatches {
                proposer: Proposer::new(1, 10),
                key: "path/e".into(),
                expected: Bytes::from_static(&[9]),
                value: Bytes::from_static(&[10, 11]),
            },
        ]
    }

    fn all_results() -> Vec<MetadataResult> {
        vec![
            MetadataResult::Unit,
            MetadataResult::Id(42),
            MetadataResult::Count(7),
            MetadataResult::Stream(StreamMetadata {
                stream_id: 3,
                epoch: 9,
                start_offset: 0,
                end_offset: 20,
                state: StreamState::Opened,
                node_id: 7,
            }),
            MetadataResult::Value(Some(Bytes::from_static(&[1, 2, 3]))),
            MetadataResult::Value(None),
        ]
    }

    #[test]
    fn every_command_roundtrips() {
        for command in all_commands() {
            let encoded = encode_command(&command);
            let decoded = decode_command(&encoded).unwrap();
            assert_eq!(decoded, command);
            assert_eq!(encode_command(&decoded), encoded);
        }
    }

    #[test]
    fn every_result_roundtrips() {
        for result in all_results() {
            let encoded = encode_result(&result);
            let decoded = decode_result(&encoded).unwrap();
            assert_eq!(decoded, result);
            assert_eq!(encode_result(&decoded), encoded);
        }
    }

    #[test]
    fn batch_roundtrips_in_order() {
        let commands = all_commands();
        let encoded = encode_batch(&commands);
        assert_eq!(decode_batch(&encoded).unwrap(), commands);

        let empty = encode_batch(&[]);
        assert_eq!(decode_batch(&empty).unwrap(), Vec::<MetadataCommand>::new());
    }

    #[test]
    fn a_version_0_batch_decodes_with_no_timeout() {
        let written = hex::decode("00020000000a010000000a000000000000001d000000687474703a2f2f7069636f2d312e7069636f6d712e696e7465726e616c0200000001000000050000006b61666b611a0000006b61666b612e7069636f6d712e696e7465726e616c3a39303932120000002d314073333a2f2f6275636b65742f77616c0a02000000140000000000000000000000010000000000000000000000").unwrap();

        let commands = decode_batch(&written).unwrap();

        assert_eq!(
            commands,
            [
                MetadataCommand::RegisterNode(Registration {
                    node_id: 1,
                    node_epoch: 10,
                    http_address: "http://pico-1.picomq.internal".into(),
                    slots: 2,
                    protocol_addresses: std::collections::BTreeMap::from([(
                        "kafka".to_owned(),
                        "kafka.picomq.internal:9092".to_owned(),
                    )]),
                    wal: "-1@s3://bucket/wal".into(),
                    ..Default::default()
                }),
                MetadataCommand::RegisterNode(Registration {
                    node_id: 2,
                    node_epoch: 20,
                    slots: 1,
                    ..Default::default()
                }),
            ]
        );
    }

    #[test]
    fn a_version_0_fence_decodes_with_its_proposer() {
        let mut written = vec![0u8, 23];
        written.extend(1i32.to_le_bytes());
        written.extend(10i64.to_le_bytes());
        written.extend(8i32.to_le_bytes());
        written.extend(200i64.to_le_bytes());
        written.extend(7u64.to_le_bytes());

        let command = decode_command(&written).unwrap();

        assert_eq!(
            command,
            MetadataCommand::FenceNode {
                proposer: Some(Proposer::new(1, 10)),
                node_id: 8,
                node_epoch: 200,
                heartbeats: 7,
            }
        );
    }

    #[test]
    fn a_command_is_written_at_the_current_version() {
        assert_eq!(encode_command(&all_commands()[0])[0], CODEC_VERSION);
        assert_eq!(encode_batch(&all_commands())[0], CODEC_VERSION);
    }

    #[test]
    fn rejects_unknown_version_type_and_tag() {
        let mut bytes = encode_command(&all_commands()[0]).to_vec();
        bytes[0] = CODEC_VERSION + 1;
        assert!(matches!(
            decode_command(&bytes),
            Err(CodecError::UnsupportedVersion(v)) if v == CODEC_VERSION + 1
        ));

        // Unknown codes must be rejected, never misparsed.
        for type_code in [0u8, 26, 200] {
            let bytes = [CODEC_VERSION, type_code];
            assert!(matches!(
                decode_command(&bytes),
                Err(CodecError::UnknownCommand(t)) if t == type_code
            ));
        }

        let bytes = [CODEC_VERSION, 4u8];
        assert!(matches!(
            decode_result(&bytes),
            Err(CodecError::UnknownResult(4))
        ));

        // Option tags must be 0 or 1, never silently treated as Some.
        for command in [
            MetadataCommand::FenceNode {
                proposer: Some(Proposer::new(1, 10)),
                node_id: 8,
                node_epoch: 200,
                heartbeats: 7,
            },
            MetadataCommand::ReleaseNode {
                proposer: Some(Proposer::new(1, 10)),
                node_id: 8,
                node_epoch: 200,
            },
        ] {
            let mut bytes = encode_command(&command).to_vec();
            bytes[2] = 2;
            assert!(matches!(
                decode_command(&bytes),
                Err(CodecError::Corrupt(_))
            ));
        }

        let mut place = encode_command(&MetadataCommand::PlaceStream {
            proposer: Proposer::new(1, 10),
            stream_id: 43,
            node_id: Some(2),
        })
        .to_vec();
        // version (1) + type_code (1) + proposer (4 + 8) + stream_id (8) = index 22
        place[22] = 2;
        assert!(matches!(
            decode_command(&place),
            Err(CodecError::Corrupt(_))
        ));
    }

    #[test]
    fn rejects_truncation_and_trailing_bytes() {
        for command in all_commands() {
            let bytes = encode_command(&command);
            for len in 0..bytes.len() {
                assert!(
                    decode_command(&bytes[..len]).is_err(),
                    "prefix of {len} bytes must be rejected for {command:?}"
                );
            }
            let mut extended = bytes.to_vec();
            extended.push(0);
            assert!(matches!(
                decode_command(&extended),
                Err(CodecError::Corrupt(_))
            ));
        }
    }

    // Generators mirroring apply.rs's proptest strategy shapes, kept simple:
    // codec correctness must hold for arbitrary field values, not just the
    // fixture set above.
    fn arb_command() -> impl Strategy<Value = MetadataCommand> {
        prop_oneof![
            (any::<i32>(), any::<i64>()).prop_map(|(node_id, node_epoch)| {
                MetadataCommand::CreateStream {
                    proposer: Proposer::new(node_id, node_epoch),
                }
            }),
            (any::<i32>(), any::<i64>(), any::<u64>(), any::<i64>()).prop_map(
                |(node_id, node_epoch, stream_id, epoch)| MetadataCommand::OpenStream {
                    proposer: Proposer::new(node_id, node_epoch),

                    stream_id,
                    epoch
                }
            ),
            (
                any::<i32>(),
                any::<i64>(),
                any::<u64>(),
                any::<i64>(),
                any::<u64>()
            )
                .prop_map(
                    |(node_id, node_epoch, stream_id, epoch, new_start_offset)| {
                        MetadataCommand::TrimStream {
                            proposer: Proposer::new(node_id, node_epoch),

                            stream_id,
                            epoch,
                            new_start_offset,
                        }
                    }
                ),
            (
                any::<i32>(),
                any::<i64>(),
                "[a-z/]{0,32}",
                1u32..8,
                proptest::collection::btree_map("[a-z]{1,8}", "[a-z:]{0,16}", 0..3),
                "[a-z0-9@:/]{0,24}",
                any::<u32>()
            )
                .prop_map(
                    |(
                        node_id,
                        node_epoch,
                        http_address,
                        slots,
                        protocol_addresses,
                        wal,
                        timeout,
                    )| {
                        MetadataCommand::RegisterNode(Registration {
                            wal,
                            node_id,
                            node_epoch,
                            http_address,
                            slots,
                            protocol_addresses,
                            timeout: Duration::from_millis(u64::from(timeout)),
                        })
                    }
                ),
            (any::<u64>(), any::<Option<i32>>()).prop_map(|(stream_id, node_id)| {
                MetadataCommand::PlaceStream {
                    proposer: Proposer::new(1, 10),
                    stream_id,
                    node_id,
                }
            }),
            (any::<i32>(), any::<i64>()).prop_map(|(node_id, node_epoch)| {
                MetadataCommand::Heartbeat {
                    proposer: Proposer::new(node_id, node_epoch),
                }
            }),
            (
                any::<i32>(),
                any::<i64>(),
                any::<i32>(),
                any::<i64>(),
                any::<u64>(),
                any::<bool>()
            )
                .prop_map(
                    |(by, by_epoch, node_id, node_epoch, heartbeats, operator)| {
                        MetadataCommand::FenceNode {
                            proposer: (!operator).then_some(Proposer::new(by, by_epoch)),
                            node_id,
                            node_epoch,
                            heartbeats,
                        }
                    }
                ),
            (
                any::<i32>(),
                any::<i64>(),
                any::<i32>(),
                any::<i64>(),
                any::<bool>()
            )
                .prop_map(|(by, by_epoch, node_id, node_epoch, operator)| {
                    MetadataCommand::ReleaseNode {
                        proposer: (!operator).then_some(Proposer::new(by, by_epoch)),
                        node_id,
                        node_epoch,
                    }
                }),
            (any::<i32>(), any::<i64>(), any::<i32>(), any::<u32>()).prop_map(
                |(by, by_epoch, node_id, slots)| MetadataCommand::SetNodeSlots {
                    proposer: Proposer::new(by, by_epoch),
                    node_id,
                    slots,
                }
            ),
            (any::<u64>(), any::<i32>(), any::<i32>()).prop_map(
                |(stream_id, from_node, to_node)| MetadataCommand::TransferStream {
                    proposer: Proposer::new(1, 10),
                    stream_id,
                    from_node,
                    to_node,
                }
            ),
            (any::<u64>(), any::<i64>()).prop_map(|(stream_id, epoch)| {
                MetadataCommand::CompleteTransfer {
                    proposer: Proposer::new(1, 10),
                    stream_id,
                    epoch,
                }
            }),
            (any::<i32>(), any::<i64>(), any::<u32>()).prop_map(|(node_id, node_epoch, count)| {
                MetadataCommand::CreateStreams {
                    proposer: Proposer::new(node_id, node_epoch),

                    count,
                }
            }),
            (any::<i32>(), any::<i64>(), any::<u32>()).prop_map(|(node_id, node_epoch, count)| {
                MetadataCommand::AllocateProducerIds {
                    proposer: Proposer::new(node_id, node_epoch),

                    count,
                }
            }),
            proptest::collection::vec(any::<u64>(), 0..64).prop_map(|object_ids| {
                MetadataCommand::CleanDestroyedObjects {
                    proposer: Proposer::new(1, 10),
                    object_ids,
                }
            }),
            (
                "[a-z/]{0,32}",
                proptest::collection::vec(any::<u8>(), 0..64)
            )
                .prop_map(|(key, value)| MetadataCommand::PutKv {
                    proposer: Proposer::new(1, 10),
                    key,
                    value: Bytes::from(value)
                }),
            (
                "[a-z/]{0,32}",
                proptest::collection::vec(any::<u8>(), 0..64)
            )
                .prop_map(|(key, expected)| MetadataCommand::DeleteKvIfMatches {
                    proposer: Proposer::new(1, 10),
                    key,
                    expected: Bytes::from(expected)
                }),
            (
                "[a-z/]{0,32}",
                proptest::collection::vec(any::<u8>(), 0..64),
                proptest::collection::vec(any::<u8>(), 0..64)
            )
                .prop_map(|(key, expected, value)| MetadataCommand::PutKvIfMatches {
                    proposer: Proposer::new(1, 10),
                    key,
                    expected: Bytes::from(expected),
                    value: Bytes::from(value)
                }),
        ]
    }

    proptest! {
        #[test]
        fn roundtrip_arbitrary_commands(command in arb_command()) {
            let encoded = encode_command(&command);
            prop_assert_eq!(&decode_command(&encoded).unwrap(), &command);
            prop_assert_eq!(encode_command(&decode_command(&encoded).unwrap()), encoded);
        }

        #[test]
        fn roundtrip_arbitrary_batches(
            commands in proptest::collection::vec(arb_command(), 0..16)
        ) {
            let encoded = encode_batch(&commands);
            prop_assert_eq!(decode_batch(&encoded).unwrap(), commands);
        }

        #[test]
        fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_command(&bytes);
            let _ = decode_batch(&bytes);
            let _ = decode_result(&bytes);
        }
    }
}
