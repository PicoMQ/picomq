//! Service error surface.
//!
//! The HTTP layers map kinds to status codes. Errors carry structured
//! companions (`next_offset`, `closed`, producer epoch and expected/received
//! seq) so handlers never parse messages.

use picomq_metadata::MetadataError;

use crate::record::RecordError;
use crate::types::OffsetToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    NotFound,
    Conflict,
    /// The stream is moving to another node. HTTP: 409. Kafka:
    /// `NOT_LEADER_OR_FOLLOWER`, so clients refresh metadata and retry.
    Transferring,
    Closed,
    BadRequest,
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

impl From<MetadataError> for ServiceError {
    fn from(error: MetadataError) -> Self {
        match error {
            MetadataError::Unavailable { .. } => {
                Self::with_message(ErrorKind::Unavailable, None, false, error.to_string())
            }
            other => other.to_stream_error().into(),
        }
    }
}

impl From<s3stream::Error> for ServiceError {
    fn from(e: s3stream::Error) -> Self {
        let kind = match e {
            s3stream::Error::Fenced { .. } | s3stream::Error::Closed { .. } => {
                ErrorKind::Transferring
            }
            s3stream::Error::Stopped { .. }
            | s3stream::Error::OverCapacity { .. }
            | s3stream::Error::Wal(
                s3stream::WalError::Fenced { .. }
                | s3stream::WalError::Failed(_)
                | s3stream::WalError::Shutdown
                | s3stream::WalError::OverCapacity { .. },
            ) => ErrorKind::Unavailable,
            s3stream::Error::NotExist { .. } => ErrorKind::NotFound,
            s3stream::Error::OffsetOutOfRange { .. } => ErrorKind::BadRequest,
            _ => ErrorKind::Internal,
        };

        Self::with_message(kind, None, false, e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_whose_storage_takes_no_more_writes_is_unavailable() {
        let refusals = [
            s3stream::Error::Stopped {
                reason: "the commit failed".into(),
            },
            s3stream::Error::Wal(s3stream::WalError::Fenced {
                node_id: 2,
                our_epoch: 1,
            }),
            s3stream::Error::Wal(s3stream::WalError::Failed("device gone".into())),
            s3stream::Error::Wal(s3stream::WalError::Shutdown),
        ];

        for refusal in refusals {
            assert_eq!(ServiceError::from(refusal).kind, ErrorKind::Unavailable);
        }
    }
}
