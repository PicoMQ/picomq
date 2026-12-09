use std::fmt;
use std::ops::Range;

use picomq_common::name::canonical;
use picomq_protocol::mime::mime_equals;

pub const MAX_NEW_PARTITIONS: u32 = 10_000;
const MAX_KAFKA_NAME_LEN: usize = 249;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicError {
    #[error("topic name must not be empty")]
    EmptyName,
    #[error("the _ namespace is reserved")]
    ReservedName,
    #[error("a retention limit must be positive")]
    ZeroRetention,
    #[error("a topic with more than one partition cannot be closed")]
    ClosePartitioned,
    #[error("topic already has {0} partitions, it can only grow")]
    Shrink(u32),
    #[error("at most {MAX_NEW_PARTITIONS} partitions can be added at once")]
    TooManyPartitions,
    #[error("owners must name a node for every added partition")]
    Owners,
    #[error("Closed")]
    Closed,
    #[error("Conflict")]
    Conflict,
    #[error("Empty body")]
    EmptyBody,
    #[error("match failed: expected tail {expected}, actual {actual}")]
    MatchFailed { expected: u64, actual: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicName {
    spelling: String,
    canonical: String,
}

impl TopicName {
    pub fn parse(spelling: &str) -> Result<Self, TopicError> {
        let spelling = if spelling.starts_with('/') {
            spelling.to_owned()
        } else {
            format!("/{spelling}")
        };

        let canonical = canonical(&spelling);
        if canonical.is_empty() {
            return Err(TopicError::EmptyName);
        }
        if canonical.starts_with('_') {
            return Err(TopicError::ReservedName);
        }

        Ok(Self {
            spelling,
            canonical,
        })
    }

    pub fn spelling(&self) -> &str {
        &self.spelling
    }

    pub fn canonical(&self) -> &str {
        &self.canonical
    }

    pub fn kafka(&self) -> Option<&str> {
        is_kafka_name(&self.canonical).then_some(&self.canonical)
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.spelling)
    }
}

pub fn is_kafka_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name.len() <= MAX_KAFKA_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicId(pub [u8; 16]);

impl TopicId {
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn from_hex(hex: &str) -> Option<Self> {
        let bytes: [u8; 16] = hex::decode(hex).ok()?.try_into().ok()?;
        Some(Self(bytes))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedBy {
    pub producer_id: String,
    pub epoch: u64,
    pub seq: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retention {
    pub ms: Option<u64>,
    pub bytes: Option<u64>,
}

impl Retention {
    pub fn is_unlimited(&self) -> bool {
        self.ms.is_none() && self.bytes.is_none()
    }

    pub fn keeps_all(&self, stored_bytes: u64) -> bool {
        self.ms.is_none() && self.bytes.is_some_and(|limit| stored_bytes < limit)
    }

    pub fn validate(&self) -> Result<(), TopicError> {
        if self.ms == Some(0) || self.bytes == Some(0) {
            return Err(TopicError::ZeroRetention);
        }

        Ok(())
    }

    pub fn start_offset(&self, extents: &[Extent], now_ms: i64) -> Option<u64> {
        let mut kept = extents;

        if let Some(ms) = self.ms {
            let cutoff = now_ms.saturating_sub(i64::try_from(ms).unwrap_or(i64::MAX));
            let expired = kept
                .iter()
                .take_while(|extent| extent.last_write_ms < cutoff)
                .count();
            kept = &kept[expired..];
        }

        if let Some(limit) = self.bytes {
            let mut total: u64 = kept.iter().map(|extent| extent.bytes).sum();
            while let Some((oldest, rest)) = kept.split_first() {
                if total.saturating_sub(oldest.bytes) < limit {
                    break;
                }
                total -= oldest.bytes;
                kept = rest;
            }
        }

        let dropped = extents.len() - kept.len();
        dropped.checked_sub(1).map(|last| extents[last].end_offset)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub start_offset: u64,
    pub end_offset: u64,
    pub bytes: u64,
    pub last_write_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topic {
    pub id: TopicId,
    pub name: TopicName,
    pub partitions: u32,
    pub content_type: String,
    pub ttl_seconds: Option<u64>,
    pub expires_at_ms: Option<i64>,
    pub deadline_ms: Option<i64>,
    pub closed: bool,
    pub closed_by: Option<ClosedBy>,
    pub retention: Retention,
}

impl Topic {
    pub fn expired(&self, now_ms: i64) -> bool {
        self.deadline_ms.is_some_and(|deadline| now_ms > deadline)
    }

    pub fn touched(mut self, now_ms: i64) -> Self {
        let Some(ttl) = self.ttl_seconds else {
            return self;
        };
        if self.expires_at_ms.is_some() {
            return self;
        }

        let ttl_ms = ttl_ms(ttl);
        let next = now_ms.saturating_add(ttl_ms);
        let coarsen = (ttl_ms / 10).max(1000);
        if self
            .deadline_ms
            .is_some_and(|deadline| next.saturating_sub(deadline) < coarsen)
        {
            return self;
        }

        self.deadline_ms = Some(next);
        self
    }

    pub fn config_matches(&self, requested: &Topic) -> bool {
        mime_equals(Some(&self.content_type), Some(&requested.content_type))
            && self.partitions == requested.partitions
            && self.ttl_seconds == requested.ttl_seconds
            && self.expires_at_ms == requested.expires_at_ms
            && self.closed == requested.closed
            && self.retention == requested.retention
    }

    pub fn added_partitions(
        &self,
        partitions: u32,
        owners: &[i32],
    ) -> Result<Range<u32>, TopicError> {
        if self.closed {
            return Err(TopicError::Closed);
        }
        if partitions <= self.partitions {
            return Err(TopicError::Shrink(self.partitions));
        }
        if partitions - self.partitions > MAX_NEW_PARTITIONS {
            return Err(TopicError::TooManyPartitions);
        }

        let added = self.partitions..partitions;
        if !owners.is_empty() && owners.len() != added.len() {
            return Err(TopicError::Owners);
        }

        Ok(added)
    }

    pub fn check_close(&self) -> Result<(), TopicError> {
        if self.partitions > 1 {
            return Err(TopicError::ClosePartitioned);
        }

        Ok(())
    }

    pub fn retries_close(&self, closer: Option<&ClosedBy>, close_only: bool) -> bool {
        let same = closer.is_some() && self.closed_by.as_ref() == closer;

        same || (close_only && (closer.is_none() || self.closed_by.is_none()))
    }

    pub fn check_append(
        &self,
        content_type: Option<&str>,
        match_seq: Option<u64>,
        empty: bool,
        close_after: bool,
        next_offset: u64,
    ) -> Result<(), TopicError> {
        if let Some(expected) = match_seq
            && expected != next_offset
        {
            return Err(TopicError::MatchFailed {
                expected,
                actual: next_offset,
            });
        }

        self.check_body(content_type, empty, close_after)
    }

    pub fn check_body(
        &self,
        content_type: Option<&str>,
        empty: bool,
        close_after: bool,
    ) -> Result<(), TopicError> {
        if empty && close_after {
            return Ok(());
        }
        if let Some(content_type) = content_type
            && !mime_equals(Some(&self.content_type), Some(content_type))
        {
            return Err(TopicError::Conflict);
        }
        if empty {
            return Err(TopicError::EmptyBody);
        }

        Ok(())
    }
}

pub fn deadline_of(
    ttl_seconds: Option<u64>,
    expires_at_ms: Option<i64>,
    now_ms: i64,
) -> Option<i64> {
    expires_at_ms.or_else(|| ttl_seconds.map(|ttl| now_ms.saturating_add(ttl_ms(ttl))))
}

fn ttl_ms(ttl_seconds: u64) -> i64 {
    i64::try_from(ttl_seconds)
        .unwrap_or(i64::MAX)
        .saturating_mul(1000)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic() -> Topic {
        Topic {
            id: TopicId(*b"0123456789abcdef"),
            name: TopicName::parse("/acct/orders").unwrap(),
            partitions: 1,
            content_type: "application/json".into(),
            ttl_seconds: None,
            expires_at_ms: None,
            deadline_ms: None,
            closed: false,
            closed_by: None,
            retention: Retention::default(),
        }
    }

    fn closer(seq: u64) -> ClosedBy {
        ClosedBy {
            producer_id: "p1".into(),
            epoch: 2,
            seq,
        }
    }

    #[test]
    fn names_share_a_canonical_form() {
        let slashed = TopicName::parse("/a/b").unwrap();
        let dotted = TopicName::parse("/a.b").unwrap();
        let bare = TopicName::parse("a.b").unwrap();

        assert_eq!(slashed.canonical(), "a.b");
        assert_eq!(dotted.canonical(), "a.b");
        assert_eq!(bare.canonical(), "a.b");
        assert_eq!(slashed.spelling(), "/a/b");
        assert_eq!(bare.spelling(), "/a.b");
    }

    #[test]
    fn kafka_names_follow_kafka_rules() {
        assert_eq!(
            TopicName::parse("/v1/stream/x-1").unwrap().kafka(),
            Some("v1.stream.x-1")
        );
        assert_eq!(TopicName::parse("/tenant:1/orders").unwrap().kafka(), None);
        assert_eq!(TopicName::parse("/a b").unwrap().kafka(), None);
        assert!(
            TopicName::parse(&"/x".repeat(130))
                .unwrap()
                .kafka()
                .is_none()
        );
    }

    #[test]
    fn empty_names_are_rejected() {
        for empty in ["/", ""] {
            assert_eq!(TopicName::parse(empty), Err(TopicError::EmptyName));
        }
    }

    #[test]
    fn the_underscore_namespace_is_reserved() {
        for reserved in ["/_groups/x", "_streams.x", "/_reserved", "/_p/1/0"] {
            assert_eq!(TopicName::parse(reserved), Err(TopicError::ReservedName));
        }
        for allowed in ["/a_b", "/x/_y", "a_b", "/orders/_internal"] {
            assert!(TopicName::parse(allowed).is_ok(), "{allowed}");
        }
    }

    #[test]
    fn touched_coarsens_and_respects_absolute_expiry() {
        let sliding = Topic {
            ttl_seconds: Some(60),
            ..topic()
        };
        let touched = sliding.touched(1_000_000);
        assert_eq!(touched.deadline_ms, Some(1_060_000));
        assert_eq!(touched.clone().touched(1_005_000), touched);
        assert_eq!(
            touched.clone().touched(1_006_000).deadline_ms,
            Some(1_066_000)
        );
        assert_eq!(touched.clone().touched(0), touched);

        let fixed = Topic {
            expires_at_ms: Some(123),
            deadline_ms: Some(123),
            ..topic()
        };
        assert_eq!(fixed.clone().touched(1_000_000), fixed);
    }

    #[test]
    fn a_touched_topic_outlives_its_first_deadline() {
        let created = Topic {
            ttl_seconds: Some(60),
            deadline_ms: deadline_of(Some(60), None, 0),
            ..topic()
        };

        assert!(created.expired(61_000));
        assert!(!created.touched(30_000).expired(61_000));
    }

    #[test]
    fn retention_under_a_bytes_only_limit_keeps_everything() {
        let bytes_only = Retention {
            ms: None,
            bytes: Some(301),
        };

        assert!(bytes_only.keeps_all(300));
        assert!(!bytes_only.keeps_all(301));
        assert!(
            !Retention {
                ms: Some(1),
                ..bytes_only
            }
            .keeps_all(0)
        );
        assert!(!Retention::default().keeps_all(0));
        assert_eq!(
            Retention {
                ms: Some(0),
                bytes: None
            }
            .validate(),
            Err(TopicError::ZeroRetention)
        );
    }

    fn extent(end_offset: u64, bytes: u64, last_write_ms: i64) -> Extent {
        Extent {
            start_offset: end_offset - 10,
            end_offset,
            bytes,
            last_write_ms,
        }
    }

    fn extents() -> Vec<Extent> {
        vec![
            extent(10, 100, 1_000),
            extent(20, 100, 2_000),
            extent(30, 100, 3_000),
        ]
    }

    #[test]
    fn retention_time_drops_extents_written_before_the_cutoff() {
        let retention = Retention {
            ms: Some(1_500),
            bytes: None,
        };

        assert_eq!(retention.start_offset(&extents(), 3_600), Some(20));
        assert_eq!(retention.start_offset(&extents(), 2_600), Some(10));
        assert_eq!(retention.start_offset(&extents(), 2_000), None);
    }

    #[test]
    fn retention_time_stops_at_the_first_extent_that_has_not_expired() {
        let mut extents = extents();
        extents[1].last_write_ms = 9_000;
        let retention = Retention {
            ms: Some(1_000),
            bytes: None,
        };

        assert_eq!(retention.start_offset(&extents, 5_000), Some(10));
    }

    #[test]
    fn retention_bytes_keep_the_newest_data_within_the_limit() {
        let retention = |bytes| Retention {
            ms: None,
            bytes: Some(bytes),
        };

        assert_eq!(retention(200).start_offset(&extents(), 0), Some(10));
        assert_eq!(retention(150).start_offset(&extents(), 0), Some(10));
        assert_eq!(retention(100).start_offset(&extents(), 0), Some(20));
        assert_eq!(retention(300).start_offset(&extents(), 0), None);
        assert_eq!(retention(301).start_offset(&extents(), 0), None);
    }

    #[test]
    fn retention_drops_whatever_either_limit_expires() {
        let retention = Retention {
            ms: Some(1_500),
            bytes: Some(100),
        };

        assert_eq!(retention.start_offset(&extents(), 2_600), Some(20));
        assert_eq!(
            Retention::default().start_offset(&extents(), i64::MAX),
            None
        );
        assert_eq!(retention.start_offset(&[], i64::MAX), None);
    }

    #[test]
    fn config_matches_compares_the_closed_flag() {
        let requested = Topic {
            closed: true,
            ..topic()
        };

        assert!(!topic().config_matches(&requested));
        assert!(requested.config_matches(&requested));
    }

    #[test]
    fn partitions_only_grow_within_the_cap() {
        let topic = topic();

        assert_eq!(topic.added_partitions(1, &[]), Err(TopicError::Shrink(1)));
        assert_eq!(
            topic.added_partitions(MAX_NEW_PARTITIONS + 2, &[]),
            Err(TopicError::TooManyPartitions)
        );
        assert_eq!(topic.added_partitions(3, &[7]), Err(TopicError::Owners));
        assert_eq!(topic.added_partitions(3, &[]), Ok(1..3));
        assert_eq!(
            Topic {
                closed: true,
                ..topic
            }
            .added_partitions(3, &[]),
            Err(TopicError::Closed)
        );
    }

    #[test]
    fn a_retried_close_is_accepted() {
        let anonymous = Topic {
            closed: true,
            ..topic()
        };
        let by_producer = Topic {
            closed_by: Some(closer(4)),
            ..anonymous.clone()
        };

        assert!(anonymous.retries_close(None, true));
        assert!(anonymous.retries_close(Some(&closer(9)), true));
        assert!(!anonymous.retries_close(Some(&closer(9)), false));
        assert!(by_producer.retries_close(Some(&closer(4)), true));
        assert!(by_producer.retries_close(Some(&closer(4)), false));
        assert!(by_producer.retries_close(None, true));
        assert!(!by_producer.retries_close(Some(&closer(5)), true));
        assert!(!by_producer.retries_close(None, false));
    }

    #[test]
    fn appends_check_the_tail_before_the_body() {
        let topic = topic();

        assert_eq!(
            topic.check_append(Some("text/plain"), Some(3), true, false, 5),
            Err(TopicError::MatchFailed {
                expected: 3,
                actual: 5
            })
        );
        assert_eq!(
            topic.check_append(Some("text/plain"), None, false, false, 5),
            Err(TopicError::Conflict)
        );
        assert_eq!(
            topic.check_append(None, None, true, false, 5),
            Err(TopicError::EmptyBody)
        );
        assert_eq!(
            topic.check_append(Some("text/plain"), Some(5), true, true, 5),
            Ok(())
        );
    }

    #[test]
    fn only_single_partition_topics_close() {
        assert_eq!(topic().check_close(), Ok(()));
        assert_eq!(
            Topic {
                partitions: 2,
                ..topic()
            }
            .check_close(),
            Err(TopicError::ClosePartitioned)
        );
    }
}
