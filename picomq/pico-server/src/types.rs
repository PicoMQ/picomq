//! Service model types.

use bytes::Bytes;
use picomq_core::record::{LogRecord, StreamRecord};
use picomq_core::topic::{MAX_NEW_PARTITIONS, Retention, Topic};

use crate::error::{ErrorKind, ServiceError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OffsetToken {
    record_offset: u64,
}

impl OffsetToken {
    const WIDTH: usize = 20;

    pub fn beginning() -> Self {
        Self::of_record_offset(0)
    }

    pub fn of_record_offset(record_offset: u64) -> Self {
        Self { record_offset }
    }

    /// Whether a position names the beginning of a log and no offset in it:
    /// none given, or a negative one.
    pub fn names_beginning(raw: Option<&str>) -> bool {
        raw.is_none_or(|raw| raw.parse::<i64>().is_ok_and(|offset| offset < 0))
    }

    pub fn parse(raw: Option<&str>) -> Result<Self, ServiceError> {
        let Some(raw) = raw else {
            return Ok(Self::beginning());
        };
        if raw.is_empty() {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "empty offset",
            ));
        }
        match raw.parse::<i64>() {
            Ok(offset) if offset < 0 => Ok(Self::beginning()),
            Ok(offset) => Ok(Self::of_record_offset(offset as u64)),
            Err(_) => Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                format!("invalid offset token: {raw}"),
            )),
        }
    }

    pub fn value(&self) -> String {
        format!("{:0width$}", self.record_offset, width = Self::WIDTH)
    }

    pub fn record_offset(&self) -> u64 {
        self.record_offset
    }
}

impl std::fmt::Display for OffsetToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.value())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Producer {
    pub producer_id: String,
    pub epoch: u64,
    pub seq: u64,
}

impl Producer {
    pub fn new(producer_id: impl Into<String>, epoch: u64, seq: u64) -> Result<Self, ServiceError> {
        let producer_id = producer_id.into();
        if producer_id.is_empty() {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "producerId must not be empty",
            ));
        }
        Ok(Self {
            producer_id,
            epoch,
            seq,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendBatchResult {
    pub base_offset: u64,
    pub duplicate: bool,
    pub log_start_offset: u64,
}

pub struct SubmittedBatchAppend {
    pub(crate) key: String,
    pub(crate) stream_id: u64,
    pub(crate) base_offset: u64,
    pub(crate) log_start_offset: u64,
    pub(crate) notify_offset: u64,
    pub(crate) durability: Durability,
    pub(crate) batches: Vec<StreamBatch>,
}

impl SubmittedBatchAppend {
    pub fn duplicate(&self) -> bool {
        matches!(self.durability, Durability::Duplicate { .. })
    }
}

pub(crate) enum Durability {
    Append {
        pending: s3stream::PendingAppend,
        entry: std::sync::Arc<crate::memory::Entry>,
    },
    /// It repeats a batch the log took in already, and is answered once
    /// the log is durable up to `offset`, which covers that batch.
    Duplicate {
        stream: std::sync::Arc<dyn s3stream::Stream>,
        offset: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamBatch {
    pub base_offset: u64,
    pub last_offset: u64,
    pub count: u32,
    pub payload: Bytes,
}

#[derive(Debug, Clone)]
pub struct BatchReadResult {
    pub batches: Vec<StreamBatch>,
    pub next_offset: u64,
    pub high_watermark: u64,
    pub log_start_offset: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamWatermarks {
    pub log_start_offset: u64,
    pub high_watermark: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone)]
pub struct CreateCommand {
    pub name: String,
    pub content_type: String,
    pub partitions: u32,
    /// Node to place each partition on. Empty lets placement choose.
    pub owners: Vec<i32>,
    pub ttl_seconds: Option<u64>,
    pub expires_at_ms: Option<i64>,
    pub closed: bool,
    pub initial_records: Vec<LogRecord>,
    pub retention: Retention,
}

impl CreateCommand {
    pub fn new(name: impl Into<String>, content_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            content_type: content_type.into(),
            partitions: 1,
            owners: Vec::new(),
            ttl_seconds: None,
            expires_at_ms: None,
            closed: false,
            initial_records: Vec::new(),
            retention: Retention::default(),
        }
    }

    pub fn validate(&self) -> Result<(), ServiceError> {
        self.retention.validate()?;
        if self.ttl_seconds.is_some() && self.expires_at_ms.is_some() {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "ttlSeconds and expiresAt are mutually exclusive",
            ));
        }
        if self.partitions == 0 {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "a topic needs at least one partition",
            ));
        }
        if self.partitions > MAX_NEW_PARTITIONS {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                format!("a topic is created with at most {MAX_NEW_PARTITIONS} partitions"),
            ));
        }
        if !self.owners.is_empty() && self.owners.len() != self.partitions as usize {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "owners must name a node for every partition",
            ));
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct UpdateTopicCommand {
    pub name: String,
    pub retention_ms: Option<Option<u64>>,
    pub retention_bytes: Option<Option<u64>>,
    pub partitions: Option<u32>,
    pub owners: Vec<i32>,
}

impl UpdateTopicCommand {
    pub fn is_empty(&self) -> bool {
        self.retention_ms.is_none() && self.retention_bytes.is_none() && self.partitions.is_none()
    }

    pub fn validate(&self) -> Result<(), ServiceError> {
        Retention {
            ms: self.retention_ms.flatten(),
            bytes: self.retention_bytes.flatten(),
        }
        .validate()?;
        if self.is_empty() {
            return Err(ServiceError::with_message(
                ErrorKind::BadRequest,
                None,
                false,
                "no topic config fields to update",
            ));
        }
        Ok(())
    }

    pub fn apply(&self, mut topic: Topic) -> Topic {
        if let Some(ms) = self.retention_ms {
            topic.retention.ms = ms;
        }
        if let Some(bytes) = self.retention_bytes {
            topic.retention.bytes = bytes;
        }
        if let Some(partitions) = self.partitions {
            topic.partitions = topic.partitions.max(partitions);
        }

        topic
    }
}

#[derive(Debug, Clone)]
pub struct CreateResult {
    pub created: bool,
    pub meta: TopicMeta,
}

#[derive(Debug, Clone, Default)]
pub struct AppendCommand {
    pub records: Vec<LogRecord>,
    pub content_type: Option<String>,
    pub stream_seq: Option<String>,
    pub match_seq: Option<u64>,
    pub producer: Option<Producer>,
    pub close_after: bool,
}

impl AppendCommand {
    pub fn normalized(mut self) -> Self {
        if self.stream_seq.as_deref() == Some("") {
            self.stream_seq = None;
        }
        self
    }

    pub fn payload_len(&self) -> usize {
        self.records.iter().map(LogRecord::size_hint).sum()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendResult {
    pub next_offset: OffsetToken,
    pub applied: bool,
    pub timestamp_ms: Option<i64>,
    pub closed: bool,
    pub producer_epoch: Option<u64>,
    pub producer_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseResult {
    pub next_offset: OffsetToken,
}

#[derive(Debug, Clone)]
pub struct ReadResult {
    pub records: Vec<StreamRecord>,
    pub content_type: String,
    pub next_offset: OffsetToken,
    pub up_to_date: bool,
    pub closed: bool,
}

impl ReadResult {
    pub fn value_bytes(&self) -> usize {
        self.records
            .iter()
            .filter_map(|record| record.record.value.as_deref())
            .map(<[u8]>::len)
            .sum()
    }

    pub fn concatenated_values(&self) -> Bytes {
        let values = self
            .records
            .iter()
            .filter_map(|record| record.record.value.as_deref());
        let mut out = Vec::with_capacity(values.clone().map(<[u8]>::len).sum());
        for value in values {
            out.extend_from_slice(value);
        }
        Bytes::from(out)
    }
}

#[derive(Debug, Clone)]
pub struct LogRead {
    pub records: Vec<StreamRecord>,
    pub next_offset: OffsetToken,
    pub up_to_date: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogOffsets {
    pub stream_id: u64,
    pub start_offset: OffsetToken,
    pub next_offset: OffsetToken,
    pub submitted_offset: OffsetToken,
}

impl LogOffsets {
    pub fn empty(stream_id: u64) -> Self {
        let start = OffsetToken::of_record_offset(0);
        Self {
            stream_id,
            start_offset: start,
            next_offset: start,
            submitted_offset: start,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMeta {
    pub topic: Topic,
    pub offsets: Option<LogOffsets>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeMeta {
    pub node_id: i32,
    pub advertised_address: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogStream {
    pub stream_id: u64,
    pub shard_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placement {
    pub stream_id: u64,
    pub shard_id: u64,
    pub epoch: u64,
    pub node_id: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    pub stream_id: Option<u64>,
    pub epoch: u64,
    pub location: Location,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    Local,
    Remote {
        node_id: i32,
        address: Option<String>,
    },
    Unavailable,
}

impl Owner {
    pub fn local(&self) -> bool {
        self.location == Location::Local
    }

    pub fn node_id(&self) -> Option<i32> {
        match self.location {
            Location::Remote { node_id, .. } => Some(node_id),
            Location::Local | Location::Unavailable => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offset_token_parse_and_format() {
        assert_eq!(OffsetToken::parse(None).unwrap(), OffsetToken::beginning());
        assert_eq!(
            OffsetToken::parse(Some("-1")).unwrap(),
            OffsetToken::beginning()
        );
        assert_eq!(
            OffsetToken::parse(Some("-7")).unwrap(),
            OffsetToken::beginning()
        );
        assert_eq!(OffsetToken::parse(Some("42")).unwrap().record_offset(), 42);
        assert!(OffsetToken::parse(Some("")).is_err());
        assert!(OffsetToken::parse(Some("nope")).is_err());
        assert_eq!(
            OffsetToken::of_record_offset(7).value(),
            "00000000000000000007"
        );
        assert_eq!(OffsetToken::of_record_offset(7).value().len(), 20);
        assert!(
            OffsetToken::of_record_offset(9).value() < OffsetToken::of_record_offset(10).value()
        );
    }

    #[test]
    fn create_command_validation() {
        let cmd = CreateCommand {
            ttl_seconds: Some(5),
            expires_at_ms: Some(10),
            ..CreateCommand::new("/a", "text/plain")
        };
        assert!(cmd.validate().is_err());
    }

    #[test]
    fn producer_rejects_empty_id() {
        assert!(Producer::new("", 0, 0).is_err());
        assert!(Producer::new("p", 0, 0).is_ok());
    }
}
