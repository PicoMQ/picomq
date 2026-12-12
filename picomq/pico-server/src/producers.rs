use std::collections::BTreeMap;

use bytes::Bytes;
use picomq_core::producer::{
    self, NumericDecision, ProducerDecision, SEQ_SPACE, Span, Window, next_seq, validate_numeric,
};
use picomq_core::record::{self, ControlRecord, NumericProducer};
use picomq_metadata::ProducersRow;
use s3stream::{FetchContext, Stream};
use serde_json::{Value as Json, json};

use crate::error::{ErrorKind, ServiceError};
use crate::types::Producer;

const READ_BYTES: usize = 8 * 1024 * 1024;

/// Checkpoint cadence in offsets. An append that crosses a multiple of it
/// carries a checkpoint, so the state of a log is read from at most this
/// many offsets below its end.
pub const CHECKPOINT_INTERVAL: u64 = 4096;

/// Idle expiry, matching Kafka's `producer.id.expiration.ms` default.
pub const EXPIRY_MS: i64 = 24 * 60 * 60 * 1000;

pub const MAX_TRACKED: usize = 1024;

pub const ID_BLOCK: u32 = 256;

const TRACKED_BYTES: usize = 128;

const SESSION: i16 = 1000;
const STREAM_SEQ: i16 = 1001;
const CHECKPOINT: i16 = 1002;

#[derive(Debug, Default)]
pub struct IdLease {
    next: u64,
    remaining: u32,
}

impl IdLease {
    pub fn take(&mut self) -> Option<i64> {
        if self.remaining == 0 {
            return None;
        }
        let id = i64::try_from(self.next).ok()?;
        self.next += 1;
        self.remaining -= 1;
        Some(id)
    }

    pub fn refill(&mut self, first: u64) {
        self.next = first;
        self.remaining = ID_BLOCK;
    }
}

/// An HTTP producer's current epoch and the numeric id its batches carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Session {
    pub epoch: u64,
    pub id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Kafka {
    pub window: Window,
    pub last_touched_ms: i64,
}

impl Kafka {
    fn record(&mut self, epoch: i16, span: Span, now_ms: i64) {
        self.window.record(epoch, span);
        self.last_touched_ms = now_ms;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Http {
    pub last_seq: Option<u64>,
    pub last_touched_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tracked {
    Kafka(Kafka),
    Http(Http),
}

impl Tracked {
    fn last_touched_ms(&self) -> i64 {
        match self {
            Tracked::Kafka(kafka) => kafka.last_touched_ms,
            Tracked::Http(http) => http.last_touched_ms,
        }
    }
}

pub(crate) enum Admission {
    Accepted(Option<(NumericProducer, i32)>),
    Duplicate { base_offset: u64 },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Control {
    /// Every append of an HTTP producer carries its session and sequence,
    /// so any one of them that is still in the log restores it, as a Kafka
    /// batch does for its producer.
    Session {
        producer: String,
        session: Session,
        seq: u64,
    },
    StreamSeq(String),
    /// The whole state before the batches of its append. Nothing before
    /// it has to be read.
    Checkpoint {
        sessions: BTreeMap<String, Session>,
        tracked: BTreeMap<i64, Tracked>,
        stream_seq: Option<String>,
    },
}

impl Control {
    pub fn record(&self) -> ControlRecord {
        let (record_type, value) = match self {
            Control::Session {
                producer,
                session,
                seq,
            } => (
                SESSION,
                json!({ "producer": producer, "epoch": session.epoch, "id": session.id, "seq": seq }),
            ),
            Control::StreamSeq(seq) => (STREAM_SEQ, json!({ "seq": seq })),
            Control::Checkpoint {
                sessions,
                tracked,
                stream_seq,
            } => (
                CHECKPOINT,
                json!({
                    "sessions": sessions
                        .iter()
                        .map(|(producer, session)| json!([producer, session.epoch, session.id]))
                        .collect::<Vec<_>>(),
                    "producers": tracked_to_json(tracked),
                    "stream_seq": stream_seq,
                }),
            ),
        };

        ControlRecord {
            record_type,
            value: Bytes::from(value.to_string()),
        }
    }

    pub fn parse(record: &ControlRecord) -> Result<Option<Self>, ServiceError> {
        let corrupt = || corrupt("control");
        let value = || serde_json::from_slice::<Json>(&record.value).map_err(|_| corrupt());

        match record.record_type {
            SESSION => {
                let value = value()?;
                Ok(Some(Control::Session {
                    producer: value["producer"].as_str().ok_or_else(corrupt)?.to_owned(),
                    session: Session {
                        epoch: value["epoch"].as_u64().ok_or_else(corrupt)?,
                        id: value["id"].as_i64().ok_or_else(corrupt)?,
                    },
                    seq: value["seq"].as_u64().ok_or_else(corrupt)?,
                }))
            }
            STREAM_SEQ => {
                let value = value()?;
                let seq = value["seq"].as_str().ok_or_else(corrupt)?;
                Ok(Some(Control::StreamSeq(seq.to_owned())))
            }
            CHECKPOINT => {
                let value = value()?;
                let mut sessions = BTreeMap::new();
                for entry in value["sessions"].as_array().ok_or_else(corrupt)? {
                    sessions.insert(
                        entry[0].as_str().ok_or_else(corrupt)?.to_owned(),
                        Session {
                            epoch: entry[1].as_u64().ok_or_else(corrupt)?,
                            id: entry[2].as_i64().ok_or_else(corrupt)?,
                        },
                    );
                }
                Ok(Some(Control::Checkpoint {
                    sessions,
                    tracked: tracked_from_json(&value["producers"])?,
                    stream_seq: value["stream_seq"].as_str().map(str::to_owned),
                }))
            }
            _ => Ok(None),
        }
    }
}

/// Whether the state has taken in what the log held before this node
/// served it at this epoch.
///
/// | state    | `read`   |
/// |----------|----------|
/// | `Unread` | `Read`   |
/// | `Read`   | `Read`   |
///
/// A log is `Unread` from the first request until one needs the state: a
/// request with a producer or a stream sequence, or an append that crosses
/// a checkpoint. Appends without those change nothing in the state, so
/// what was appended in between does not have to be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum History {
    Unread { end: u64 },
    Read,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Producers {
    history: History,
    tracked: BTreeMap<i64, Tracked>,
    sessions: BTreeMap<String, Session>,
    stream_seq: Option<String>,
}

impl Producers {
    pub fn unread(end: u64) -> Self {
        Self {
            history: History::Unread { end },
            tracked: BTreeMap::new(),
            sessions: BTreeMap::new(),
            stream_seq: None,
        }
    }

    pub fn bytes(&self) -> usize {
        let sessions: usize = self
            .sessions
            .keys()
            .map(|producer| producer.len() + 16)
            .sum();
        let stream_seq = self.stream_seq.as_ref().map_or(0, String::len);

        self.tracked.len() * TRACKED_BYTES + sessions + stream_seq
    }

    pub fn unread_end(&self) -> Option<u64> {
        match self.history {
            History::Unread { end } => Some(end),
            History::Read => None,
        }
    }

    /// Takes in what the log held before this node served it, from the
    /// append that crossed the last checkpoint boundary. A log trimmed past
    /// that append has its state in `stored`, which covers the records
    /// below its `end` and counts only while the log starts at or below
    /// that: past it, records the row never saw are gone too. Does nothing
    /// once read.
    pub async fn read(
        &mut self,
        stream: &dyn Stream,
        stored: Option<ProducersRow>,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        let History::Unread { end } = self.history else {
            return Ok(());
        };
        let start = stream.start_offset().await?;
        let mut cursor = crossing(end).max(start);
        if let Some(stored) = stored.filter(|stored| stored.end >= start) {
            let record = ControlRecord {
                record_type: CHECKPOINT,
                value: Bytes::from(stored.checkpoint),
            };
            if let Some(control) = Control::parse(&record)? {
                self.apply(control, now_ms);
            }
            cursor = cursor.max(stored.end);
        }

        while cursor < end {
            let fetch = stream
                .fetch(FetchContext::default(), cursor, end, READ_BYTES)
                .await?;
            if fetch.records.is_empty() {
                break;
            }
            for batch in fetch.records {
                self.fold(&batch.payload, now_ms)?;
                cursor = cursor.max(batch.last_offset);
            }
        }
        self.history = History::Read;
        Ok(())
    }

    fn fold(&mut self, payload: &Bytes, now_ms: i64) -> Result<(), ServiceError> {
        let Ok((controls, batches)) = record::split_controls(payload) else {
            return Ok(());
        };
        for record in &controls {
            if let Some(control) = Control::parse(record)? {
                self.apply(control, now_ms);
            }
        }
        let Ok(headers) = record::batch_headers(&batches) else {
            return Ok(());
        };
        for header in headers {
            let Some(producer) = header.producer else {
                continue;
            };
            if matches!(self.tracked.get(&producer.id), Some(Tracked::Http(_))) {
                continue;
            }

            let last_seq = next_seq(producer.first_seq, header.record_count.saturating_sub(1));
            self.record_numeric(Some((producer, last_seq)), header.base_offset, now_ms);
        }
        Ok(())
    }

    pub fn apply(&mut self, control: Control, now_ms: i64) {
        match control {
            Control::Session {
                producer,
                session,
                seq,
            } => {
                self.establish(producer, session, now_ms);
                self.record_http(session, seq, now_ms);
            }
            Control::StreamSeq(seq) => self.stream_seq = Some(seq),
            Control::Checkpoint {
                sessions,
                tracked,
                stream_seq,
            } => {
                self.sessions = sessions;
                self.tracked = tracked;
                self.stream_seq = stream_seq;
            }
        }
    }

    pub fn checkpoint(&self) -> Option<Control> {
        let empty =
            self.tracked.is_empty() && self.sessions.is_empty() && self.stream_seq.is_none();
        if empty {
            return None;
        }
        Some(Control::Checkpoint {
            sessions: self.sessions.clone(),
            tracked: self.tracked.clone(),
            stream_seq: self.stream_seq.clone(),
        })
    }

    pub fn row(&self, end: u64) -> Option<ProducersRow> {
        self.checkpoint().map(|checkpoint| ProducersRow {
            end,
            checkpoint: checkpoint.record().value.to_vec(),
        })
    }

    pub fn session(&self, producer_id: &str) -> Option<Session> {
        self.sessions.get(producer_id).copied()
    }

    pub fn decide(&self, producer: &Producer) -> ProducerDecision {
        let session = self.session(&producer.producer_id);
        let last_seq = session.and_then(|session| match self.tracked.get(&session.id) {
            Some(Tracked::Http(http)) => http.last_seq,
            _ => None,
        });

        producer::decide(
            session.map(|session| session.epoch),
            last_seq,
            producer.epoch,
            producer.seq,
        )
    }

    fn establish(&mut self, producer_id: String, session: Session, now_ms: i64) {
        if self.sessions.get(&producer_id) == Some(&session) {
            return;
        }

        if let Some(previous) = self.sessions.insert(producer_id, session) {
            self.tracked.remove(&previous.id);
        }
        self.tracked.insert(
            session.id,
            Tracked::Http(Http {
                last_seq: None,
                last_touched_ms: now_ms,
            }),
        );
    }

    pub fn record_http(&mut self, session: Session, seq: u64, now_ms: i64) {
        self.tracked.insert(
            session.id,
            Tracked::Http(Http {
                last_seq: Some(seq),
                last_touched_ms: now_ms,
            }),
        );
    }

    pub(crate) fn admit_numeric(
        &mut self,
        producer: Option<NumericProducer>,
        record_count: u32,
        now_ms: i64,
    ) -> Result<Admission, ServiceError> {
        let Some(producer) = producer else {
            return Ok(Admission::Accepted(None));
        };
        let last_seq = next_seq(producer.first_seq, record_count.saturating_sub(1));
        let known = match self.tracked.get(&producer.id) {
            Some(Tracked::Kafka(kafka)) => Some(kafka),
            _ => None,
        };

        match validate_numeric(
            known.map(|kafka| &kafka.window),
            producer.epoch,
            producer.first_seq,
            last_seq,
        ) {
            NumericDecision::Accepted => Ok(Admission::Accepted(Some((producer, last_seq)))),
            NumericDecision::Duplicate { base_offset } => {
                if let Some(Tracked::Kafka(kafka)) = self.tracked.get_mut(&producer.id) {
                    kafka.last_touched_ms = now_ms;
                }
                Ok(Admission::Duplicate { base_offset })
            }
            NumericDecision::Fenced { current_epoch } => Err(ServiceError::fenced(u64::from(
                current_epoch.cast_unsigned(),
            ))),
            NumericDecision::OutOfOrder { expected, received } => Err(ServiceError::sequence_gap(
                u64::from(expected.cast_unsigned()),
                u64::from(received.cast_unsigned()),
            )),
        }
    }

    pub(crate) fn record_numeric(
        &mut self,
        accepted: Option<(NumericProducer, i32)>,
        base_offset: u64,
        now_ms: i64,
    ) {
        let Some((producer, last_seq)) = accepted else {
            return;
        };
        let span = Span {
            first_seq: producer.first_seq,
            last_seq,
            base_offset,
        };
        if let Tracked::Kafka(kafka) = self
            .tracked
            .entry(producer.id)
            .or_insert_with(|| Tracked::Kafka(Kafka::default()))
        {
            kafka.record(producer.epoch, span, now_ms);
        }
    }

    /// Drops producers idle past [`EXPIRY_MS`], then the stalest beyond
    /// [`MAX_TRACKED`]. The sessions of HTTP producers go with them.
    pub fn expire(&mut self, now_ms: i64) {
        self.tracked
            .retain(|_, tracked| now_ms - tracked.last_touched_ms() <= EXPIRY_MS);
        while self.tracked.len() > MAX_TRACKED {
            let stalest = self
                .tracked
                .iter()
                .min_by_key(|(_, tracked)| tracked.last_touched_ms())
                .map(|(id, _)| *id)
                .expect("map is non-empty");
            self.tracked.remove(&stalest);
        }

        let tracked = &self.tracked;
        self.sessions
            .retain(|_, session| tracked.contains_key(&session.id));
    }

    pub fn stream_seq_regressed(&self, seq: &str) -> bool {
        self.stream_seq.as_deref().is_some_and(|last| seq <= last)
    }
}

/// Whether an append over `[base_offset, next_offset)` crosses a checkpoint
/// boundary. The state has to be read before such an append, so that the
/// checkpoint after it is complete.
pub fn crosses(base_offset: u64, next_offset: u64) -> bool {
    base_offset / CHECKPOINT_INTERVAL != next_offset / CHECKPOINT_INTERVAL
}

/// The offset the state of a log that ends at `end` is read from: the last
/// one below the last checkpoint boundary, which the append that crossed
/// it holds. A trim that leaves this offset in the log leaves the state
/// readable from it.
pub fn crossing(end: u64) -> u64 {
    (end / CHECKPOINT_INTERVAL * CHECKPOINT_INTERVAL).saturating_sub(1)
}

/// The sequence an HTTP session's batch carries in the 31-bit header field.
pub fn header_seq(seq: u64) -> i32 {
    i32::try_from(seq % u64::from(SEQ_SPACE)).unwrap_or(i32::MAX)
}

fn tracked_to_json(tracked: &BTreeMap<i64, Tracked>) -> Json {
    let entries: Vec<Json> = tracked
        .iter()
        .map(|(id, tracked)| match tracked {
            Tracked::Kafka(kafka) => json!({
                "id": id,
                "kafka": {
                    "epoch": kafka.window.epoch,
                    "last_touched_ms": kafka.last_touched_ms,
                    "spans": kafka.window.spans.iter().map(|span| {
                        json!([span.first_seq, span.last_seq, span.base_offset])
                    }).collect::<Vec<_>>(),
                },
            }),
            Tracked::Http(http) => json!({
                "id": id,
                "http": {
                    "last_seq": http.last_seq,
                    "last_touched_ms": http.last_touched_ms,
                },
            }),
        })
        .collect();
    Json::Array(entries)
}

fn tracked_from_json(value: &Json) -> Result<BTreeMap<i64, Tracked>, ServiceError> {
    let corrupt = || corrupt("producers");
    let mut tracked = BTreeMap::new();

    for entry in value.as_array().ok_or_else(corrupt)? {
        let id = entry["id"].as_i64().ok_or_else(corrupt)?;
        let state = if let Some(kafka) = entry.get("kafka") {
            let mut spans = Vec::new();
            for span in kafka["spans"].as_array().ok_or_else(corrupt)? {
                spans.push(Span {
                    first_seq: json_i32(&span[0]).ok_or_else(corrupt)?,
                    last_seq: json_i32(&span[1]).ok_or_else(corrupt)?,
                    base_offset: span[2].as_u64().ok_or_else(corrupt)?,
                });
            }
            Tracked::Kafka(Kafka {
                window: Window {
                    epoch: kafka["epoch"]
                        .as_i64()
                        .and_then(|epoch| i16::try_from(epoch).ok())
                        .ok_or_else(corrupt)?,
                    spans,
                },
                last_touched_ms: kafka["last_touched_ms"].as_i64().ok_or_else(corrupt)?,
            })
        } else {
            let http = entry.get("http").ok_or_else(corrupt)?;
            Tracked::Http(Http {
                last_seq: http["last_seq"].as_u64(),
                last_touched_ms: http["last_touched_ms"].as_i64().ok_or_else(corrupt)?,
            })
        };
        tracked.insert(id, state);
    }

    Ok(tracked)
}

fn json_i32(value: &Json) -> Option<i32> {
    value.as_i64().and_then(|value| i32::try_from(value).ok())
}

fn corrupt(what: &str) -> ServiceError {
    ServiceError::with_message(
        ErrorKind::Internal,
        None,
        false,
        format!("corrupt {what} record"),
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use picomq_core::record::{LogRecord, encode_batch};

    use super::*;

    fn producers() -> Producers {
        Producers::unread(0)
    }

    fn named(epoch: u64, seq: u64) -> Producer {
        Producer {
            producer_id: "p".into(),
            epoch,
            seq,
        }
    }

    fn kafka(epoch: i16, spans: &[(i32, i32, u64)]) -> Kafka {
        let mut state = Kafka::default();
        for &(first_seq, last_seq, base_offset) in spans {
            state.record(
                epoch,
                Span {
                    first_seq,
                    last_seq,
                    base_offset,
                },
                0,
            );
        }
        state
    }

    fn batch(base_offset: u64, producer: NumericProducer, values: &[&str]) -> Bytes {
        let records: Vec<LogRecord> = values
            .iter()
            .map(|value| LogRecord::value(value.to_string()))
            .collect();
        encode_batch(base_offset, 1, 1, Some(producer), &records)
    }

    #[test]
    fn http_decision_table() {
        let mut p = producers();
        let session = Session { epoch: 3, id: 9 };

        assert_eq!(
            p.decide(&named(3, 0)),
            ProducerDecision::Accepted { epoch: 3, seq: 0 }
        );
        assert_eq!(p.decide(&named(3, 1)), ProducerDecision::InvalidEpochSeq);

        p.establish("p".into(), session, 0);
        assert_eq!(
            p.decide(&named(3, 0)),
            ProducerDecision::Accepted { epoch: 3, seq: 0 }
        );
        assert_eq!(
            p.decide(&named(3, 2)),
            ProducerDecision::SequenceGap {
                expected: 0,
                received: 2
            }
        );
        p.record_http(session, 5, 0);
        assert_eq!(
            p.decide(&named(2, 0)),
            ProducerDecision::StaleEpoch { current_epoch: 3 }
        );
        assert_eq!(
            p.decide(&named(4, 0)),
            ProducerDecision::Accepted { epoch: 4, seq: 0 }
        );
        assert_eq!(p.decide(&named(4, 1)), ProducerDecision::InvalidEpochSeq);
        assert_eq!(
            p.decide(&named(3, 5)),
            ProducerDecision::Duplicate { last_seq: 5 }
        );
        assert_eq!(
            p.decide(&named(3, 6)),
            ProducerDecision::Accepted { epoch: 3, seq: 6 }
        );
        assert_eq!(
            p.decide(&named(3, 8)),
            ProducerDecision::SequenceGap {
                expected: 6,
                received: 8
            }
        );
    }

    #[test]
    fn a_new_epoch_forgets_the_old_sessions_id() {
        let mut p = producers();
        p.establish("p".into(), Session { epoch: 1, id: 9 }, 0);
        p.record_http(Session { epoch: 1, id: 9 }, 4, 0);
        p.establish("p".into(), Session { epoch: 2, id: 10 }, 0);

        assert!(!p.tracked.contains_key(&9));
        assert_eq!(
            p.decide(&named(2, 0)),
            ProducerDecision::Accepted { epoch: 2, seq: 0 }
        );
    }

    #[test]
    fn a_session_takes_its_sequence_from_its_control_past_what_a_header_holds() {
        let mut p = producers();
        let session = Session { epoch: 1, id: 9 };
        let past_the_header = u64::from(SEQ_SPACE) + 5;
        let named_batch = NumericProducer {
            id: 9,
            epoch: 0,
            first_seq: header_seq(past_the_header),
        };
        let kafka = NumericProducer {
            id: 42,
            epoch: 0,
            first_seq: 0,
        };

        p.fold(
            &control(&Control::Session {
                producer: "p".into(),
                session,
                seq: past_the_header,
            }),
            0,
        )
        .unwrap();
        p.fold(&batch(0, named_batch, &["a", "b"]), 0).unwrap();
        p.fold(&batch(2, kafka, &["c", "d"]), 0).unwrap();

        assert_eq!(
            p.decide(&named(1, past_the_header)),
            ProducerDecision::Duplicate {
                last_seq: past_the_header
            }
        );
        assert_eq!(
            p.decide(&named(1, past_the_header + 1)),
            ProducerDecision::Accepted {
                epoch: 1,
                seq: past_the_header + 1
            }
        );
        assert_eq!(p.tracked[&42], Tracked::Kafka(self::kafka(0, &[(0, 1, 2)])));
    }

    fn control(control: &Control) -> Bytes {
        record::encode_controls(&[control.record()])
    }

    #[test]
    fn controls_round_trip() {
        let mut p = producers();
        let session = Session { epoch: 3, id: 9 };
        p.establish("p".into(), session, 7);
        p.record_http(session, 2, 8);
        p.record_numeric(
            Some((
                NumericProducer {
                    id: 42,
                    epoch: 1,
                    first_seq: 0,
                },
                4,
            )),
            1,
            7,
        );
        p.apply(Control::StreamSeq("s1".into()), 0);

        let controls = [
            Control::Session {
                producer: "p".into(),
                session,
                seq: 7,
            },
            Control::StreamSeq("s1".into()),
            p.checkpoint().unwrap(),
        ];
        for control in controls {
            assert_eq!(Control::parse(&control.record()).unwrap(), Some(control));
        }
    }

    #[test]
    fn a_log_with_no_state_has_no_checkpoint() {
        assert_eq!(producers().checkpoint(), None);
    }

    #[test]
    fn a_checkpoint_replaces_what_was_folded_before_it() {
        let mut written = producers();
        let session = Session { epoch: 1, id: 9 };
        written.establish("p".into(), session, 0);
        written.record_http(session, 4, 0);
        written.apply(Control::StreamSeq("m".into()), 0);
        let checkpoint = written.checkpoint().unwrap();

        let stale = NumericProducer {
            id: 77,
            epoch: 0,
            first_seq: 0,
        };
        let after = Control::Session {
            producer: "p".into(),
            session,
            seq: 5,
        };
        let mut read = producers();
        read.fold(&batch(0, stale, &["a"]), 0).unwrap();
        read.fold(&control(&checkpoint), 0).unwrap();
        read.fold(&control(&after), 0).unwrap();

        assert!(!read.tracked.contains_key(&77));
        assert_eq!(
            read.decide(&named(1, 5)),
            ProducerDecision::Duplicate { last_seq: 5 }
        );
        assert!(read.stream_seq_regressed("m"));
        assert!(!read.stream_seq_regressed("n"));
    }

    #[test]
    fn a_session_and_a_stream_seq_are_read_from_their_controls() {
        let session = Control::Session {
            producer: "p".into(),
            session: Session { epoch: 2, id: 9 },
            seq: 0,
        };
        let mut read = producers();
        read.fold(&control(&session), 0).unwrap();
        read.fold(&control(&Control::StreamSeq("b".into())), 0)
            .unwrap();

        assert_eq!(
            read.decide(&named(1, 0)),
            ProducerDecision::StaleEpoch { current_epoch: 2 }
        );
        assert!(read.stream_seq_regressed("a"));
        assert!(read.stream_seq_regressed("b"));
        assert!(!read.stream_seq_regressed("c"));
    }

    #[test]
    fn a_control_of_another_type_is_passed_over_and_a_broken_one_is_corrupt() {
        let other = ControlRecord {
            record_type: 1,
            value: Bytes::from_static(b"commit"),
        };
        assert_eq!(Control::parse(&other).unwrap(), None);

        let broken = ControlRecord {
            record_type: CHECKPOINT,
            value: Bytes::from_static(b"{}"),
        };
        assert!(Control::parse(&broken).is_err());
        assert!(tracked_from_json(&json!({"id": 1})).is_err());
        assert!(tracked_from_json(&json!([{"id": 1}])).is_err());
        assert!(tracked_from_json(&json!([{"id": 1, "kafka": {"epoch": 70000}}])).is_err());
    }

    #[test]
    fn an_append_crosses_when_it_reaches_the_next_boundary() {
        assert!(!crosses(0, CHECKPOINT_INTERVAL - 1));
        assert!(crosses(0, CHECKPOINT_INTERVAL));
        assert!(crosses(CHECKPOINT_INTERVAL - 1, CHECKPOINT_INTERVAL + 5));
        assert!(!crosses(CHECKPOINT_INTERVAL, CHECKPOINT_INTERVAL + 5));
        assert_eq!(crossing(CHECKPOINT_INTERVAL + 5), CHECKPOINT_INTERVAL - 1);
        assert_eq!(crossing(CHECKPOINT_INTERVAL - 1), 0);
    }

    #[test]
    fn expiry_drops_sessions_with_their_state() {
        let mut p = producers();
        let over = i64::try_from(MAX_TRACKED).unwrap() + 10;
        for i in 0..over {
            let session = Session { epoch: 0, id: i };
            p.establish(format!("p{i:05}"), session, i);
        }

        p.expire(over);
        assert_eq!(p.tracked.len(), MAX_TRACKED);
        assert_eq!(p.sessions.len(), MAX_TRACKED);
        assert!(!p.sessions.contains_key("p00009"));
        assert!(p.sessions.contains_key("p00010"));

        p.expire(over + EXPIRY_MS + 1);
        assert!(p.tracked.is_empty());
        assert!(p.sessions.is_empty());
    }

    #[test]
    fn ids_come_from_the_lease() {
        let mut lease = IdLease::default();
        assert_eq!(lease.take(), None);
        lease.refill(1000);
        assert_eq!(lease.take(), Some(1000));
        assert_eq!(lease.take(), Some(1001));
    }

    #[test]
    fn header_seq_wraps_at_i32_max() {
        assert_eq!(header_seq(u64::from(SEQ_SPACE) + 7), 7);
    }
}
