use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use picomq_common::now_ms;
use picomq_core::producer::ProducerDecision;
use picomq_core::record::{
    self, BatchHeader, ControlRecord, LogRecord, NumericProducer, RecordError, StreamRecord,
};
use picomq_core::topic::Extent;
use picomq_metadata::{CatalogKey, CatalogRow, GroupRow, Lookup, MetadataNodeHandle, NodeRow};
use s3stream::{AppendContext, Budget, FetchContext, PendingAppend, RecordBatch, Stream};

use crate::error::{ErrorKind, ServiceError};
use crate::locks::{Exclusive, Locks};
use crate::log::Log;
use crate::memory::{self, LogMemory};
use crate::producers::{self, Admission, Control, IdLease, Producers, Session};
use crate::shards::Shards;
use crate::types::{
    AppendBatchResult, BatchReadResult, Durability, LogOffsets, LogRead, LogStream, OffsetToken,
    Placement, Producer, StreamBatch, StreamWatermarks, SubmittedBatchAppend,
};
use crate::waiter::StreamWaiterRegistry;

const LAST_RECORD_BYTES: usize = 4 * 1024 * 1024;

pub struct S3StreamService {
    shards: Arc<Shards>,
    metadata: MetadataNodeHandle,
    lookup: Arc<Lookup>,
    waiters: Arc<StreamWaiterRegistry>,
    locks: Locks<u64>,
    memory: LogMemory,
    producer_ids: tokio::sync::Mutex<IdLease>,
}

pub struct Append<'a> {
    service: &'a S3StreamService,
    key: String,
    entry: Arc<memory::Entry>,
    op: Exclusive<'a, u64>,
    stream: Arc<dyn Stream>,
    held: tokio::sync::OwnedMutexGuard<Producers>,
}

pub struct Committed {
    pub next_offset: OffsetToken,
    pub timestamp_ms: Option<i64>,
}

impl S3StreamService {
    pub fn new(
        shards: Arc<Shards>,
        metadata: MetadataNodeHandle,
        waiters: Arc<StreamWaiterRegistry>,
        log_memory_bytes: usize,
    ) -> Self {
        Self {
            shards,
            lookup: metadata.lookup().clone(),
            metadata,
            waiters,
            locks: Locks::new(),
            memory: LogMemory::new(log_memory_bytes),
            producer_ids: tokio::sync::Mutex::new(IdLease::default()),
        }
    }

    pub fn shards(&self) -> &Arc<Shards> {
        &self.shards
    }

    pub fn log_memory(&self) -> Budget {
        self.memory.budget()
    }

    // Every node has to work out the same shard for a group that does not
    // exist yet, so the hash is one that does not change between builds.
    pub fn group_shard(&self, name: &str) -> u64 {
        u64::from(crc32c::crc32c(name.as_bytes())) % self.shards.count()
    }

    pub async fn create_group(&self, name: &str) -> Result<(), ServiceError> {
        if self.lookup.group(name).await?.is_some() {
            return Ok(());
        }

        let row = CatalogRow::Group(GroupRow {
            name: name.to_owned(),
            stream_id: 0,
            shard_id: self.group_shard(name),
        });
        self.metadata.create_log(row).await?;
        Ok(())
    }

    pub fn shard_for(&self, node: i32, pick: u64) -> Result<u64, ServiceError> {
        let refused = |kind, message| ServiceError::with_message(kind, None, false, message);
        let fenced = self
            .lookup
            .local()
            .nodes()
            .get(&node)
            .is_none_or(NodeRow::fenced);
        if fenced {
            let message = format!("node {node} is fenced or not registered");
            return Err(refused(ErrorKind::BadRequest, message));
        }

        self.shards.choose(node, pick).ok_or_else(|| {
            let message = format!("node {node} owns no shard");
            refused(ErrorKind::Unavailable, message)
        })
    }

    pub async fn destroy_log(&self, log: &Log) -> Result<(), ServiceError> {
        let key = log.key();
        let Some(log_stream) = self.log_stream(log).await? else {
            return Ok(());
        };

        if let Log::Group(name) = log {
            let group = CatalogKey::Group(name.clone());
            self.metadata.delete(group, None).await?;
        }
        self.evict(&key, log_stream.stream_id).await;
        Ok(())
    }

    pub(crate) async fn evict(&self, key: &str, stream_id: u64) {
        let _op = self.locks.exclusive(stream_id).await;

        self.memory.get(stream_id).reset();
        self.memory.remove(stream_id);
        self.waiters.notify_closed(key);
    }

    pub async fn log_stream(&self, log: &Log) -> Result<Option<LogStream>, ServiceError> {
        match log {
            Log::Partition(partition) => {
                let Some(topic) = self.lookup.topic_by_id(partition.topic).await? else {
                    return Ok(None);
                };
                Ok(topic.stream(partition.index).map(|stream_id| LogStream {
                    stream_id,
                    shard_id: topic.shard(partition.index, self.shards.count()),
                }))
            }
            Log::Group(name) => {
                let group = self.lookup.group(name).await?;
                Ok(group.map(|group| LogStream {
                    stream_id: group.stream_id,
                    shard_id: group.shard_id,
                }))
            }
        }
    }

    pub async fn log_streams(&self, logs: &[Log]) -> Result<Vec<Option<LogStream>>, ServiceError> {
        let mut log_streams = Vec::with_capacity(logs.len());
        for log in logs {
            log_streams.push(self.log_stream(log).await?);
        }
        Ok(log_streams)
    }

    pub async fn stream_id(&self, log: &Log) -> Result<Option<u64>, ServiceError> {
        Ok(self
            .log_stream(log)
            .await?
            .map(|log_stream| log_stream.stream_id))
    }

    fn epoch(&self, stream: &dyn Stream) -> Result<u64, ServiceError> {
        let shard_id = stream.shard_id();
        self.shards.epoch(shard_id).ok_or_else(|| {
            ServiceError::with_message(
                ErrorKind::Transferring,
                None,
                false,
                format!("shard {shard_id} is no longer served here"),
            )
        })
    }

    async fn require_log_stream(&self, log: &Log) -> Result<LogStream, ServiceError> {
        self.log_stream(log)
            .await?
            .ok_or_else(|| ServiceError::kind(ErrorKind::NotFound))
    }

    pub async fn begin_append(&self, log: &Log) -> Result<Append<'_>, ServiceError> {
        let key = log.key();
        let log_stream = self.require_log_stream(log).await?;
        let op = self.locks.exclusive(log_stream.stream_id).await;
        let entry = self.memory.get(log_stream.stream_id);

        let stream = self.shards.stream(log_stream).await?;
        let producers = self.producers_at(&stream, &entry)?;
        let held = producers.lock_owned().await;

        Ok(Append {
            service: self,
            key,
            entry,
            op,
            stream,
            held,
        })
    }

    pub async fn append_records(
        &self,
        log: &Log,
        records: Vec<LogRecord>,
    ) -> Result<Committed, ServiceError> {
        self.begin_append(log)
            .await?
            .commit(records, None, None, None)
            .await
    }

    pub async fn submit_batch_append(
        &self,
        log: &Log,
        payload: Bytes,
    ) -> Result<SubmittedBatchAppend, ServiceError> {
        let headers = parse_batches(&payload)?;
        let producer = headers[0].producer;
        let record_count = headers
            .iter()
            .fold(0u32, |acc, h| acc.saturating_add(h.record_count));

        let key = log.key();
        let log_stream = self.require_log_stream(log).await?;
        let stream_id = log_stream.stream_id;
        let _op = self.locks.exclusive(stream_id).await;
        let entry = self.memory.get(stream_id);

        let stream = self.shards.stream(log_stream).await?;
        let shared = self.producers_at(&stream, &entry)?;
        let mut producers = shared.lock().await;
        let log_start_offset = stream.start_offset().await?;
        let now = now_ms();
        let base_offset = stream.next_offset();
        let batch_end = base_offset + u64::from(record_count);

        let crosses = producers::crosses(base_offset, batch_end);
        if producer.is_some() || crosses {
            self.read_producers(&mut producers, stream.as_ref(), now)
                .await?;
        }
        producers.expire(now);
        let accepted = match producers.admit_numeric(producer, record_count, now)? {
            Admission::Accepted(accepted) => accepted,
            Admission::Duplicate { base_offset } => {
                let offset = stream.next_offset();
                return Ok(SubmittedBatchAppend {
                    key,
                    stream_id,
                    base_offset,
                    log_start_offset,
                    notify_offset: 0,
                    durability: Durability::Duplicate {
                        stream: stream.clone(),
                        offset,
                    },
                    batches: Vec::new(),
                });
            }
        };

        let leader_epoch = record::leader_epoch(self.epoch(stream.as_ref())?);
        let (payload, batches) = stamp_batches(&payload, &headers, base_offset, leader_epoch)?;
        let timestamp_ms = headers
            .iter()
            .map(|h| h.max_timestamp_ms)
            .max()
            .unwrap_or(0);
        let payload = match producers.checkpoint().filter(|_| crosses) {
            Some(checkpoint) => framed(&[checkpoint], &batches),
            None => payload,
        };
        producers.record_numeric(accepted, base_offset, now);

        let pending = match Arc::clone(&stream).submit_append(
            AppendContext::default(),
            RecordBatch::new(record_count, timestamp_ms, payload),
        ) {
            Ok(pending) => pending,
            Err(e) => {
                drop(producers);
                self.reset(stream_id);
                return Err(ServiceError::durability(e));
            }
        };
        debug_assert_eq!(pending.base_offset(), base_offset);
        let batches = stored_batches(batches, &pending.payload())?;
        if headers.iter().any(|h| h.log_append_time) {
            entry.record_timestamp(timestamp_ms);
        }

        let notify_offset = stream.next_offset();
        Ok(SubmittedBatchAppend {
            key,
            stream_id,
            base_offset,
            log_start_offset,
            notify_offset,
            durability: Durability::Append {
                pending,
                entry: entry.clone(),
            },
            batches,
        })
    }

    pub async fn finish_batch_append(
        &self,
        submitted: SubmittedBatchAppend,
    ) -> Result<AppendBatchResult, ServiceError> {
        let duplicate = submitted.duplicate();
        match submitted.durability {
            Durability::Append { pending, entry } => {
                if let Err(e) = await_durable(vec![pending]).await {
                    entry.reset();
                    return Err(ServiceError::durability(e));
                }

                entry.record_append(&submitted.batches);
                self.memory.account(submitted.stream_id);
                self.waiters
                    .notify_append(&submitted.key, submitted.notify_offset);
            }
            Durability::Duplicate { stream, offset } => stream
                .durable(offset)
                .await
                .map_err(ServiceError::durability)?,
        }

        Ok(AppendBatchResult {
            base_offset: submitted.base_offset,
            duplicate,
            log_start_offset: submitted.log_start_offset,
        })
    }

    pub async fn read(
        &self,
        log: &Log,
        from: OffsetToken,
        max_bytes: usize,
        max_records: usize,
    ) -> Result<LogRead, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let stream = self.shards.stream(log_stream).await?;

        let start = from.record_offset();
        let end = stream.confirm_offset();
        if start > end {
            return Err(ServiceError::kind(ErrorKind::BadRequest));
        }
        let log_start = stream.start_offset().await?;
        if start < log_start {
            return Err(ServiceError::with_message(
                ErrorKind::OffsetOutOfRange,
                None,
                false,
                format!("offset {start} is below the start of the log, {log_start}"),
            ));
        }
        if start == end {
            return Ok(LogRead {
                records: Vec::new(),
                next_offset: OffsetToken::of_record_offset(end),
                up_to_date: true,
            });
        }

        let max_bytes = if max_bytes > 0 { max_bytes } else { usize::MAX };
        let max_records = if max_records > 0 {
            max_records
        } else {
            usize::MAX
        };

        let batches = self.batches_from(&stream, start, end, max_bytes).await?;
        collect_records(&batches, start, end, max_bytes, max_records)
    }

    pub async fn read_batches(
        &self,
        log: &Log,
        from: u64,
        max_bytes: usize,
    ) -> Result<BatchReadResult, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let stream = self.shards.stream(log_stream).await?;

        let high_watermark = stream.confirm_offset();
        let log_start_offset = stream.start_offset().await?;
        let epoch = self.epoch(stream.as_ref())?;
        if from < log_start_offset || from >= high_watermark {
            return Ok(BatchReadResult {
                batches: Vec::new(),
                next_offset: from,
                high_watermark,
                log_start_offset,
                epoch,
            });
        }

        let max_bytes = if max_bytes > 0 { max_bytes } else { usize::MAX };
        let batches = self
            .batches_from(&stream, from, high_watermark, max_bytes)
            .await?;

        let mut next = from;
        for batch in &batches {
            next = next.max(batch.last_offset);
        }

        Ok(BatchReadResult {
            batches,
            next_offset: next,
            high_watermark,
            log_start_offset,
            epoch,
        })
    }

    pub async fn epoch_at(&self, log: &Log, offset: u64) -> Result<Option<i32>, ServiceError> {
        let read = self.read_batches(log, offset, 1).await?;
        let Some(batch) = read.batches.first() else {
            return Ok(None);
        };
        Ok(Some(record::batch_header(&batch.payload)?.leader_epoch))
    }

    pub async fn watermarks(&self, log: &Log) -> Result<StreamWatermarks, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let stream = self.shards.stream(log_stream).await?;

        Ok(StreamWatermarks {
            log_start_offset: stream.start_offset().await?,
            high_watermark: stream.confirm_offset(),
            epoch: self.epoch(stream.as_ref())?,
        })
    }

    pub async fn extents(&self, log: &Log) -> Result<Vec<Extent>, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let stream = self.shards.stream(log_stream).await?;

        let extents = stream.extents().await?;
        Ok(extents
            .into_iter()
            .map(|extent| Extent {
                start_offset: extent.start_offset,
                end_offset: extent.end_offset,
                bytes: extent.bytes,
                last_write_ms: extent.newest_ms,
            })
            .collect())
    }

    pub async fn live_offsets(&self, log: &Log) -> Result<LogOffsets, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let stream = self.shards.stream(log_stream).await?;

        stream_offsets(stream.as_ref()).await
    }

    pub async fn offsets(&self, logs: &[Log]) -> Result<Vec<LogOffsets>, ServiceError> {
        let mut offsets = Vec::with_capacity(logs.len());
        for log in logs {
            offsets.push(self.live_offsets(log).await?);
        }
        Ok(offsets)
    }

    pub async fn stored_bytes(&self, logs: &[Log]) -> Result<Vec<Option<u64>>, ServiceError> {
        let log_streams = self.log_streams(logs).await?;
        let mut shards: HashMap<u64, Option<HashMap<u64, s3stream::Extent>>> = HashMap::new();
        let mut stored = Vec::with_capacity(logs.len());

        for log_stream in log_streams {
            let Some(LogStream {
                stream_id,
                shard_id,
            }) = log_stream
            else {
                stored.push(None);
                continue;
            };
            let extents = match shards.entry(shard_id) {
                Entry::Occupied(extents) => extents.into_mut(),
                Entry::Vacant(slot) => slot.insert(match self.shards.streams(shard_id).await {
                    Ok(extents) => Some(extents),
                    Err(error) if error.kind == ErrorKind::Transferring => None,
                    Err(error) => return Err(error),
                }),
            };
            let extents = extents.as_ref();
            stored.push(
                extents.map(|extents| extents.get(&stream_id).map_or(0, |extent| extent.bytes)),
            );
        }
        Ok(stored)
    }

    pub async fn placements(&self, logs: &[Log]) -> Result<Vec<Option<Placement>>, ServiceError> {
        let log_streams = self.log_streams(logs).await?;
        let local = self.lookup.local();

        Ok(log_streams
            .into_iter()
            .map(|log_stream| {
                let LogStream {
                    stream_id,
                    shard_id,
                } = log_stream?;
                Some(Placement {
                    stream_id,
                    shard_id,
                    epoch: local.shard(shard_id).epoch,
                    node_id: Shards::owner(&local, shard_id),
                })
            })
            .collect())
    }

    pub async fn wait_appended(
        &self,
        log: &Log,
        from: OffsetToken,
        timeout: Duration,
    ) -> Result<bool, ServiceError> {
        let key = log.key();
        let Some(log_stream) = self.log_stream(log).await? else {
            return Ok(false);
        };

        let stream = self.shards.stream(log_stream).await?;
        if stream.confirm_offset() > from.record_offset() {
            return Ok(true);
        }

        let woken = self.waiters.wait(&key, from, timeout).await;
        if self.waiters.stopped() {
            return Err(ServiceError::with_message(
                ErrorKind::Unavailable,
                None,
                false,
                "this node is stopping",
            ));
        }

        Ok(woken)
    }

    pub async fn trim(&self, log: &Log, new_start_offset: u64) -> Result<u64, ServiceError> {
        let log_stream = self.require_log_stream(log).await?;
        let _op = self.locks.exclusive(log_stream.stream_id).await;
        let entry = self.memory.get(log_stream.stream_id);

        let stream = self.shards.stream(log_stream).await?;
        let end = stream.confirm_offset();
        let start = new_start_offset.min(end);
        if matches!(log, Log::Partition(_)) {
            self.put_producers(&stream, &entry, start, end).await?;
        }
        let start = stream.trim(start).await?;
        entry.clear_tail();
        Ok(start)
    }

    /// Puts a log's producer state in its row before a trim to `start`
    /// removes the records it is read from. The row covers the records
    /// below `end`, which the trim does not go past: an append that
    /// becomes durable meanwhile stays in the log.
    async fn put_producers(
        &self,
        stream: &Arc<dyn Stream>,
        entry: &memory::Entry,
        start: u64,
        end: u64,
    ) -> Result<(), ServiceError> {
        if start <= producers::crossing(end) || start <= stream.start_offset().await? {
            return Ok(());
        }

        let now = now_ms();
        let row = match end == stream.next_offset() {
            true => {
                let shared = self.producers_at(stream, entry)?;
                let mut producers = shared.lock().await;
                self.read_producers(&mut producers, stream.as_ref(), now)
                    .await?;
                producers.row(end)
            }
            false => {
                let mut durable = Producers::unread(end);
                self.read_producers(&mut durable, stream.as_ref(), now)
                    .await?;
                durable.row(end)
            }
        };
        let Some(row) = row else {
            return Ok(());
        };

        let epoch = self.epoch(stream.as_ref())?;
        self.metadata
            .put_producers(stream.shard_id(), epoch, stream.stream_id(), row)
            .await?;
        Ok(())
    }

    pub fn notify_closed(&self, log: &Log) {
        self.waiters.notify_closed(&log.key());
    }

    /// Ends long polls and subscriptions, so in-flight requests finish and
    /// their clients reconnect while the node stops.
    pub fn stop_live_reads(&self) {
        self.waiters.stop();
    }

    pub async fn shutdown(&self) {
        self.stop_live_reads();
        self.shards.release_all().await;
        self.memory.clear();
    }

    async fn read_producers(
        &self,
        producers: &mut Producers,
        stream: &dyn Stream,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        let Some(end) = producers.unread_end() else {
            return Ok(());
        };
        stream.durable(end).await?;

        let stored = match stream.start_offset().await? > producers::crossing(end) {
            true => self.metadata.producers(stream.stream_id()).await?,
            false => None,
        };
        producers.read(stream, stored, now_ms).await
    }

    fn producers_at(
        &self,
        stream: &Arc<dyn Stream>,
        entry: &memory::Entry,
    ) -> Result<Arc<tokio::sync::Mutex<Producers>>, ServiceError> {
        self.epoch(stream.as_ref())?;
        entry.reset_for(stream);
        Ok(entry.producers(stream.next_offset()))
    }

    pub async fn allocate_producer_id(&self) -> Result<i64, ServiceError> {
        let mut lease = self.producer_ids.lock().await;
        if let Some(id) = lease.take() {
            return Ok(id);
        }

        let first = self
            .metadata
            .allocate_producer_ids(producers::ID_BLOCK)
            .await?;
        lease.refill(first);
        lease.take().ok_or_else(|| {
            ServiceError::with_message(ErrorKind::Internal, None, false, "empty producer id lease")
        })
    }

    /// An HTTP producer's session at its current epoch. A new epoch gets a
    /// numeric id.
    async fn session_for(
        &self,
        producers: &Producers,
        producer: &Producer,
    ) -> Result<Session, ServiceError> {
        if let Some(session) = producers.session(&producer.producer_id)
            && session.epoch == producer.epoch
        {
            return Ok(session);
        }

        Ok(Session {
            epoch: producer.epoch,
            id: self.allocate_producer_id().await?,
        })
    }

    fn reset(&self, stream_id: u64) {
        self.memory.get(stream_id).reset();
    }

    async fn batches_from(
        &self,
        stream: &Arc<dyn Stream>,
        start: u64,
        end: u64,
        max_bytes: usize,
    ) -> Result<Vec<StreamBatch>, ServiceError> {
        let entry = self.memory.get(stream.stream_id());
        self.epoch(stream.as_ref())?;
        entry.reset_for(stream);
        let cached = entry.tail_batches(start);
        if let Some(cached) = cached {
            let mut out = Vec::new();
            let mut total = 0usize;
            for batch in cached {
                if batch.base_offset >= end {
                    break;
                }
                if total + batch.payload.len() > max_bytes && !out.is_empty() {
                    break;
                }
                total += batch.payload.len();
                out.push(batch);
            }
            return Ok(out);
        }

        let fetch = stream
            .fetch(FetchContext::default(), start, end, max_bytes)
            .await?;

        let mut batches = Vec::with_capacity(fetch.records.len());
        for batch in fetch.records {
            batches.push(StreamBatch {
                base_offset: batch.base_offset,
                last_offset: batch.last_offset,
                count: batch.count,
                payload: batches_of(&batch.payload)?,
            });
        }
        Ok(batches)
    }

    async fn next_timestamp(
        &self,
        entry: &memory::Entry,
        stream: &dyn Stream,
    ) -> Result<i64, ServiceError> {
        let last = match entry.last_timestamp() {
            Some(last) => last,
            None => {
                let last = read_back_timestamp(stream).await?;
                entry.record_timestamp(last);
                last
            }
        };

        Ok(now_ms().max(last + 1))
    }
}

impl Append<'_> {
    pub fn next_offset(&self) -> OffsetToken {
        OffsetToken::of_record_offset(self.stream.next_offset())
    }

    pub async fn durable(self) -> Result<(), ServiceError> {
        let offset = self.stream.next_offset();
        let stream = self.stream.clone();
        drop(self);

        stream
            .durable(offset)
            .await
            .map_err(ServiceError::durability)
    }

    pub async fn producer_decision(
        &mut self,
        producer: &Producer,
    ) -> Result<ProducerDecision, ServiceError> {
        self.service
            .read_producers(&mut self.held, self.stream.as_ref(), now_ms())
            .await?;
        Ok(self.held.decide(producer))
    }

    pub async fn check_stream_seq(
        &mut self,
        stream_seq: Option<&str>,
        decision: Option<ProducerDecision>,
    ) -> Result<(), ServiceError> {
        let Some(stream_seq) = stream_seq else {
            return Ok(());
        };
        self.service
            .read_producers(&mut self.held, self.stream.as_ref(), now_ms())
            .await?;

        let accepted =
            decision.is_none() || matches!(decision, Some(ProducerDecision::Accepted { .. }));
        if accepted && self.held.stream_seq_regressed(stream_seq) {
            return Err(ServiceError::with_message(
                ErrorKind::Conflict,
                Some(self.next_offset()),
                false,
                "Sequence conflict",
            ));
        }
        Ok(())
    }

    /// An append without records writes nothing, so what it changes of
    /// the producer state is kept in memory only.
    pub async fn commit(
        self,
        records: Vec<LogRecord>,
        stream_seq: Option<String>,
        producer: Option<&Producer>,
        decision: Option<ProducerDecision>,
    ) -> Result<Committed, ServiceError> {
        let Append {
            service,
            key,
            entry,
            op,
            stream,
            mut held,
        } = self;
        let stream_id = stream.stream_id();
        let now = now_ms();
        let accepted =
            producer.filter(|_| matches!(decision, Some(ProducerDecision::Accepted { .. })));
        let base_offset = stream.next_offset();
        let next_offset = base_offset + records.len() as u64;

        let crosses = producers::crosses(base_offset, next_offset);
        if accepted.is_some() || stream_seq.is_some() || crosses {
            service
                .read_producers(&mut held, stream.as_ref(), now)
                .await?;
        }
        let mut controls = Vec::new();
        let session = match accepted {
            Some(producer) => {
                let session = service.session_for(&held, producer).await?;
                controls.push(Control::Session {
                    producer: producer.producer_id.clone(),
                    session,
                    seq: producer.seq,
                });
                Some(session)
            }
            None => None,
        };
        controls.extend(stream_seq.map(Control::StreamSeq));
        for control in &controls {
            held.apply(control.clone(), now);
        }
        if crosses {
            controls = held.checkpoint().into_iter().collect();
        }
        if accepted.is_some() {
            held.expire(now);
        }
        if records.is_empty() {
            return Ok(Committed {
                next_offset: OffsetToken::of_record_offset(base_offset),
                timestamp_ms: None,
            });
        }

        let leader_epoch = record::leader_epoch(service.epoch(stream.as_ref())?);
        let timestamp_ms = service.next_timestamp(&entry, stream.as_ref()).await?;
        let identity = session
            .zip(accepted)
            .map(|(session, producer)| NumericProducer {
                id: session.id,
                epoch: 0,
                first_seq: producers::header_seq(producer.seq),
            });
        let count = records.len() as u32;
        let batches = vec![StreamBatch {
            base_offset,
            last_offset: next_offset,
            count,
            payload: record::encode_batch(
                base_offset,
                leader_epoch,
                timestamp_ms,
                identity,
                &records,
            ),
        }];
        let payload = match controls.is_empty() {
            true => batches[0].payload.clone(),
            false => framed(&controls, &batches),
        };

        let pending = match Arc::clone(&stream).submit_append(
            AppendContext::default(),
            RecordBatch::new(count, timestamp_ms, payload),
        ) {
            Ok(pending) => pending,
            Err(e) => {
                drop(held);
                service.reset(stream_id);
                return Err(ServiceError::durability(e));
            }
        };
        let batches = stored_batches(batches, &pending.payload())?;
        entry.record_timestamp(timestamp_ms);
        let next_offset = OffsetToken::of_record_offset(next_offset);

        drop(held);
        drop(op);

        if let Err(e) = await_durable(vec![pending]).await {
            service.reset(stream_id);
            return Err(ServiceError::durability(e));
        }
        entry.record_append(&batches);
        service.memory.account(stream_id);
        service
            .waiters
            .notify_append(&key, next_offset.record_offset());

        Ok(Committed {
            next_offset,
            timestamp_ms: Some(timestamp_ms),
        })
    }
}

fn framed(controls: &[Control], batches: &[StreamBatch]) -> Bytes {
    let records: Vec<ControlRecord> = controls.iter().map(Control::record).collect();
    let frame = record::encode_controls(&records);
    let mut parts: Vec<&[u8]> = vec![frame.as_ref()];
    parts.extend(batches.iter().map(|batch| batch.payload.as_ref()));
    parts.concat().into()
}

fn stored_batches(
    batches: Vec<StreamBatch>,
    payload: &Bytes,
) -> Result<Vec<StreamBatch>, RecordError> {
    let stored = batches_of(payload)?;
    let mut from = 0;

    let batches = batches.into_iter().map(|batch| {
        let to = from + batch.payload.len();
        let payload = stored.slice(from..to);
        from = to;
        StreamBatch { payload, ..batch }
    });
    Ok(batches.collect())
}

fn batches_of(payload: &Bytes) -> Result<Bytes, RecordError> {
    Ok(record::split_controls(payload)?.1)
}

fn parse_batches(payload: &Bytes) -> Result<Vec<BatchHeader>, ServiceError> {
    let bad =
        |message: String| ServiceError::with_message(ErrorKind::BadRequest, None, false, message);
    if payload.is_empty() {
        return Err(bad("empty batch payload".into()));
    }

    let headers = record::batch_headers(payload)?;
    if headers.is_empty() {
        return Err(bad("empty batch payload".into()));
    }

    let mut pos = 0;
    for header in &headers {
        record::verify_crc(&payload[pos..pos + header.len])?;
        pos += header.len;
    }

    if headers.iter().any(|h| h.transactional || h.control) {
        return Err(bad("transactional produce is not supported".into()));
    }
    if headers.len() > 1 && headers.iter().any(|h| h.producer.is_some()) {
        return Err(bad("idempotent produce must carry exactly one batch".into()));
    }

    Ok(headers)
}

fn stamp_batches(
    payload: &Bytes,
    headers: &[BatchHeader],
    base_offset: u64,
    leader_epoch: i32,
) -> Result<(Bytes, Vec<StreamBatch>), RecordError> {
    let mut stamped = payload.to_vec();
    let mut assigned = base_offset;
    let mut pos = 0usize;
    let mut spans = Vec::with_capacity(headers.len());

    for header in headers {
        record::stamp(&mut stamped, pos, assigned, leader_epoch)?;
        let last = assigned
            .checked_add(u64::from(header.record_count))
            .ok_or(RecordError::OffsetOutOfRange)?;
        spans.push((pos, pos + header.len, assigned, last, header.record_count));
        pos += header.len;
        assigned = last;
    }

    let stamped = Bytes::from(stamped);
    let batches = spans
        .into_iter()
        .map(|(from, to, base, last, count)| StreamBatch {
            base_offset: base,
            last_offset: last,
            count,
            payload: stamped.slice(from..to),
        })
        .collect();

    Ok((stamped, batches))
}

fn collect_records(
    batches: &[StreamBatch],
    start: u64,
    end: u64,
    max_bytes: usize,
    max_records: usize,
) -> Result<LogRead, ServiceError> {
    let mut records: Vec<StreamRecord> = Vec::new();
    let mut total = 0usize;
    let mut next = start;

    'outer: for batch in batches {
        if batch.last_offset <= start {
            continue;
        }
        if batch.base_offset >= end {
            break;
        }

        for stream_record in record::decode_batches(&batch.payload)? {
            let offset = stream_record.offset;
            if offset < start {
                continue;
            }
            if offset >= end {
                break 'outer;
            }

            let len = stream_record.record.size_hint();
            if total + len > max_bytes && total > 0 {
                break 'outer;
            }

            total += len;
            next = offset + 1;
            records.push(stream_record);
            if total >= max_bytes || records.len() >= max_records {
                break 'outer;
            }
        }
    }

    Ok(LogRead {
        records,
        next_offset: OffsetToken::of_record_offset(next),
        up_to_date: next >= end,
    })
}

async fn read_back_timestamp(stream: &dyn Stream) -> Result<i64, ServiceError> {
    let end = stream.confirm_offset();
    if end <= stream.start_offset().await? {
        return Ok(0);
    }

    let fetch = stream
        .fetch(FetchContext::default(), end - 1, end, LAST_RECORD_BYTES)
        .await?;
    let Some(tail) = fetch.records.last() else {
        return Ok(0);
    };

    let headers = record::batch_headers(&batches_of(&tail.payload)?)?;
    Ok(headers
        .iter()
        .filter(|h| h.log_append_time)
        .map(|h| h.max_timestamp_ms)
        .max()
        .unwrap_or(0))
}

async fn await_durable(pendings: Vec<PendingAppend>) -> Result<(), s3stream::Error> {
    for pending in pendings {
        pending.durable().await?;
    }
    Ok(())
}

async fn stream_offsets(stream: &dyn Stream) -> Result<LogOffsets, ServiceError> {
    Ok(LogOffsets {
        stream_id: stream.stream_id(),
        start_offset: OffsetToken::of_record_offset(stream.start_offset().await?),
        next_offset: OffsetToken::of_record_offset(stream.confirm_offset()),
        submitted_offset: OffsetToken::of_record_offset(stream.next_offset()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(base_offset: u64, values: &[&str]) -> StreamBatch {
        let records: Vec<LogRecord> = values
            .iter()
            .map(|v| LogRecord::value(v.to_string()))
            .collect();
        StreamBatch {
            base_offset,
            last_offset: base_offset + values.len() as u64,
            count: values.len() as u32,
            payload: record::encode_batch(base_offset, -1, 1, None, &records),
        }
    }

    #[test]
    fn stored_batches_are_views_into_the_stored_payload() {
        let batches = vec![batch(0, &["aa"]), batch(1, &["bb", "cc"])];
        let controls = [Control::StreamSeq("7".into())];
        let unframed: Bytes = [&batches[0].payload[..], &batches[1].payload[..]]
            .concat()
            .into();

        for payload in [unframed, framed(&controls, &batches)] {
            let buffer = payload.as_ptr_range();

            let stored = stored_batches(batches.clone(), &payload).unwrap();

            for (stored, batch) in stored.iter().zip(&batches) {
                assert!(buffer.contains(&stored.payload.as_ptr()));
                assert_eq!(stored.payload, batch.payload);
                assert_eq!(stored.base_offset, batch.base_offset);
                assert_eq!(stored.last_offset, batch.last_offset);
            }
        }
    }

    #[test]
    fn collect_records_skips_mid_batch_and_honours_limits() {
        let batches = [batch(0, &["aa", "bb", "cc"]), batch(3, &["dd", "ee"])];

        let read = collect_records(&batches, 1, 5, usize::MAX, usize::MAX).unwrap();
        let values: Vec<&[u8]> = read
            .records
            .iter()
            .map(|r| r.record.value.as_deref().unwrap())
            .collect();
        assert_eq!(values, [b"bb", b"cc", b"dd", b"ee"]);
        assert_eq!(read.next_offset.record_offset(), 5);
        assert!(read.up_to_date);

        let read = collect_records(&batches, 0, 5, 3, usize::MAX).unwrap();
        assert_eq!(read.records.len(), 1);
        assert_eq!(read.next_offset.record_offset(), 1);
        assert!(!read.up_to_date);

        let read = collect_records(&batches, 0, 4, usize::MAX, 2).unwrap();
        assert_eq!(read.records.len(), 2);

        let read = collect_records(&batches, 2, 4, usize::MAX, usize::MAX).unwrap();
        assert_eq!(read.records.len(), 2);
        assert_eq!(read.next_offset.record_offset(), 4);
        assert!(read.up_to_date);
    }

    #[test]
    fn produce_payloads_are_stamped_per_batch() {
        let one = batch(0, &["a", "b"]).payload;
        let two = batch(0, &["c"]).payload;
        let payload = Bytes::from([&one[..], &two[..]].concat());

        let headers = parse_batches(&payload).unwrap();
        assert_eq!(headers.len(), 2);

        let (stored, stamped) = stamp_batches(&payload, &headers, 100, 7).unwrap();
        assert_eq!(stored.len(), payload.len());
        assert_eq!(
            stamped
                .iter()
                .map(|b| (b.base_offset, b.last_offset))
                .collect::<Vec<_>>(),
            [(100, 102), (102, 103)]
        );

        assert!(
            record::batch_headers(&stored)
                .unwrap()
                .iter()
                .all(|header| header.leader_epoch == 7)
        );

        let decoded = record::decode_batches(&stamped[1].payload).unwrap();
        assert_eq!(decoded[0].offset, 102);
        assert_eq!(decoded[0].record.value.as_deref(), Some(&b"c"[..]));

        let all = record::decode_batches(&stored).unwrap();
        let offsets: Vec<u64> = all.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, [100, 101, 102]);

        assert!(parse_batches(&Bytes::new()).is_err());
        assert!(parse_batches(&Bytes::from_static(b"not a batch at all, far too short")).is_err());
    }
}
