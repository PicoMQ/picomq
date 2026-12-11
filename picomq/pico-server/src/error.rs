//! Service error surface.
//!
//! The HTTP layers map kinds to status codes. Errors carry structured
//! companions (`next_offset`, `closed`, producer epoch and expected/received
//! seq) so handlers never parse messages.

use picomq_core::record::RecordError;
use picomq_core::topic::TopicError;
use picomq_metadata::MetadataError;

use crate::types::OffsetToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    NotFound,
    Conflict,
    /// The stream's shard is held by another node, or is changing hands. HTTP: 503. Kafka:
    /// `NOT_LEADER_OR_FOLLOWER`, so clients refresh metadata and retry.
    Transferring,
    Closed,
    BadRequest,
    /// A read from below the start of the log. HTTP: 410. Kafka:
    /// `OFFSET_OUT_OF_RANGE`.
    OffsetOutOfRange,
    /// A topic name the grammar rejects. HTTP: 400. Kafka:
    /// `INVALID_TOPIC_EXCEPTION`.
    InvalidName,
    /// A record batch that does not parse as Kafka RecordBatch v2 (bad
    /// magic, truncated, CRC mismatch). Kafka: `CORRUPT_MESSAGE`.
    CorruptBatch,
    Fenced,
    SequenceGap,
    MatchFailed,
    Durability,
    Timeout,
    /// This node is stopping, or the metadata store is unreachable. HTTP:
    /// 503. Kafka: `NOT_LEADER_OR_FOLLOWER`, so clients refresh metadata and
    /// retry.
    Unavailable,
    Internal,
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("{kind:?}: {message}")]
pub struct ServiceError {
    pub kind: ErrorKind,
    pub next_offset: Option<OffsetToken>,
    pub closed: bool,
    pub producer_epoch: Option<u64>,
    pub expected_seq: Option<u64>,
    pub received_seq: Option<u64>,
    pub message: String,
}

impl ServiceError {
    pub fn kind(kind: ErrorKind) -> Self {
        Self {
            kind,
            next_offset: None,
            closed: false,
            producer_epoch: None,
            expected_seq: None,
            received_seq: None,
            message: format!("{kind:?}"),
        }
    }

    pub fn at(kind: ErrorKind, next_offset: OffsetToken, closed: bool) -> Self {
        Self {
            next_offset: Some(next_offset),
            closed,
            ..Self::kind(kind)
        }
    }

    pub fn with_message(
        kind: ErrorKind,
        next_offset: Option<OffsetToken>,
        closed: bool,
        message: impl Into<String>,
    ) -> Self {
        Self {
            next_offset,
            closed,
            message: message.into(),
            ..Self::kind(kind)
        }
    }

    pub fn fenced(current_epoch: u64) -> Self {
        Self {
            producer_epoch: Some(current_epoch),
            message: "Stale producer epoch".into(),
            ..Self::kind(ErrorKind::Fenced)
        }
    }

    pub fn sequence_gap(expected: u64, received: u64) -> Self {
        Self {
            expected_seq: Some(expected),
            received_seq: Some(received),
            message: "Producer sequence gap".into(),
            ..Self::kind(ErrorKind::SequenceGap)
        }
    }

    pub fn durability(cause: impl std::fmt::Display) -> Self {
        Self {
            message: format!("append not durable: {cause}"),
            ..Self::kind(ErrorKind::Durability)
        }
    }
}

impl From<RecordError> for ServiceError {
    fn from(error: RecordError) -> Self {
        Self::with_message(ErrorKind::CorruptBatch, None, false, error.to_string())
    }
}

impl From<TopicError> for ServiceError {
    fn from(error: TopicError) -> Self {
        let kind = match error {
            TopicError::EmptyName | TopicError::ReservedName => ErrorKind::InvalidName,
            TopicError::ZeroRetention
            | TopicError::ClosePartitioned
            | TopicError::Shrink(_)
            | TopicError::TooManyPartitions
            | TopicError::PartitionLimit
            | TopicError::Owners
            | TopicError::EmptyBody => ErrorKind::BadRequest,
            TopicError::Closed => ErrorKind::Closed,
            TopicError::Conflict => ErrorKind::Conflict,
            TopicError::MatchFailed { .. } => ErrorKind::MatchFailed,
        };

        Self::with_message(kind, None, false, error.to_string())
    }
}

impl From<MetadataError> for ServiceError {
    fn from(error: MetadataError) -> Self {
        match error {
            MetadataError::Unavailable { .. } | MetadataError::ShutDown => {
                Self::with_message(ErrorKind::Unavailable, None, false, error.to_string())
            }
            other => other.to_stream_error().into(),
        }
    }
}

impl From<s3stream::Error> for ServiceError {
    fn from(e: s3stream::Error) -> Self {
        let kind = match e {
            s3stream::Error::ShardFenced { .. }
            | s3stream::Error::NotServed { .. }
            | s3stream::Error::Closed { .. } => ErrorKind::Transferring,
            s3stream::Error::OffsetOutOfRange { .. } => ErrorKind::BadRequest,
            _ => ErrorKind::Internal,
        };

        Self::with_message(kind, None, false, e.to_string())
    }
}

pub fn at_offset(error: TopicError, next: OffsetToken) -> ServiceError {
    let closed = error == TopicError::Closed;

    ServiceError {
        next_offset: Some(next),
        closed,
        ..error.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_errors_keep_their_status_and_message() {
        let invalid = ServiceError::from(TopicError::ReservedName);
        assert_eq!(invalid.kind, ErrorKind::InvalidName);
        assert_eq!(invalid.message, "the _ namespace is reserved");

        let closed = at_offset(TopicError::Closed, OffsetToken::of_record_offset(7));
        assert_eq!(closed.kind, ErrorKind::Closed);
        assert_eq!(closed.message, "Closed");
        assert!(closed.closed);

        let empty = at_offset(TopicError::EmptyBody, OffsetToken::of_record_offset(7));
        assert_eq!(empty.message, "Empty body");
        assert_eq!(empty.next_offset, Some(OffsetToken::of_record_offset(7)));
        assert!(!empty.closed);
    }
}
