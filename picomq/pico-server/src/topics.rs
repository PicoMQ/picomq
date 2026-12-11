use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use picomq_common::name::canonical;
use picomq_common::now_ms;
use picomq_core::producer::ProducerDecision;
use picomq_core::record::{LogRecord, StreamRecord};
use picomq_core::topic::{
    ClosedBy, Topic, TopicError, TopicId, TopicName, TopicState, deadline_of, is_kafka_name,
};
use picomq_metadata::{CatalogKey, CatalogRow, Expected, Listing, MetadataNodeHandle};

use crate::error::{ErrorKind, ServiceError, at_offset};
use crate::locks::Locks;
use crate::log::Log;
use crate::page::{self, Page};
use crate::partition::Partition;
use crate::service::S3StreamService;
use crate::types::{
    AppendBatchResult, AppendCommand, AppendResult, BatchReadResult, CloseResult, CreateCommand,
    CreateResult, LogOffsets, OffsetToken, ReadResult, StreamWatermarks, SubmittedBatchAppend,
    TopicMeta, UpdateTopicCommand,
};

const MAX_WRITE_ATTEMPTS: usize = 16;
const PAGE: usize = 256;

const LISTING_PAGE: usize = 10_000;

pub struct Topics {
    service: Arc<S3StreamService>,
    metadata: MetadataNodeHandle,
    locks: Locks<String>,
}

impl Topics {
    pub fn new(service: Arc<S3StreamService>, metadata: MetadataNodeHandle) -> Self {
        Self {
            service,
            metadata,
            locks: Locks::new(),
        }
    }

    pub async fn create(
        self: &Arc<Self>,
        command: CreateCommand,
    ) -> Result<CreateResult, ServiceError> {
        command.validate()?;

        let topics = self.clone();
        tokio::spawn(async move { topics.create_locked(command).await })
            .await
            .map_err(|error| {
                ServiceError::with_message(ErrorKind::Internal, None, false, error.to_string())
            })?
    }

    async fn create_locked(
        self: Arc<Self>,
        command: CreateCommand,
    ) -> Result<CreateResult, ServiceError> {
        let requested = requested(&command)?;
        let name = requested.name.clone();
        let _exclusive = self.locks.exclusive(name.canonical().to_owned()).await;

        if let Some(existing) = self.metadata.lookup().topic(name.canonical()).await? {
            if existing.ready() && !existing.expired(now_ms()) {
                return self.existing(existing, &requested).await;
            }
            if self.being_created(&existing) || !self.remove(&existing).await? {
                return Err(unavailable(&name));
            }
        }

        let creator = self.metadata.node_id();
        let staged = !command.initial_records.is_empty();
        let created = Topic {
            closed: requested.closed && !staged,
            state: match staged {
                true => TopicState::Creating { node_id: creator },
                false => TopicState::Ready,
            },
            shards: self.shards_for(requested.id, 0, &command.owners, staged.then_some(creator))?,
            ..requested.clone()
        };
        let row = CatalogRow::Topic(created.clone());
        let current = match self.metadata.create_log(row).await? {
            CatalogRow::Topic(current) if current.id == created.id => current,
            CatalogRow::Topic(other) if other.ready() => {
                return self.existing(other, &requested).await;
            }
            _ => return Err(unavailable(&name)),
        };
        let current = match staged {
            true => {
                self.finish(current, command.initial_records, requested.closed)
                    .await?
            }
            false => current,
        };

        let mut meta = self.meta(current).await?;
        if meta.offsets.is_none() {
            meta.offsets = meta.topic.stream(0).map(LogOffsets::empty);
        }
        Ok(CreateResult {
            created: true,
            meta,
        })
    }

    pub async fn get(&self, name: &str) -> Result<Option<Topic>, ServiceError> {
        let name = TopicName::parse(name)?;
        let topic = self.metadata.lookup().topic(name.canonical()).await?;
        let Some(topic) = topic.filter(Topic::ready) else {
            return Ok(None);
        };

        if topic.expired(now_ms()) {
            self.expire(&topic).await;
            return Ok(None);
        }

        Ok(Some(topic))
    }

    pub async fn get_kafka(&self, kafka_name: &str) -> Result<Option<Topic>, ServiceError> {
        if !is_kafka_name(kafka_name) {
            return Ok(None);
        }
        self.get(kafka_name).await
    }

    pub async fn by_id(&self, id: &TopicId) -> Result<Option<Topic>, ServiceError> {
        let topic = self.metadata.lookup().topic_by_id(*id).await?;
        let Some(topic) = topic.filter(Topic::ready) else {
            return Ok(None);
        };

        if topic.expired(now_ms()) {
            self.expire(&topic).await;
            return Ok(None);
        }

        Ok(Some(topic))
    }

    pub async fn exists(&self, id: &TopicId) -> Result<bool, ServiceError> {
        Ok(self
            .metadata
            .lookup()
            .topic_by_id(*id)
            .await?
            .is_some_and(|topic| topic.ready() && !topic.expired(now_ms())))
    }

    pub async fn kafka_topics(&self) -> Result<Vec<Topic>, ServiceError> {
        let now = now_ms();
        let mut topics = Vec::new();
        let mut cursor = None;

        loop {
            let page = self.page("", cursor.as_deref(), LISTING_PAGE).await?;
            let exhausted = page.len() < LISTING_PAGE;
            cursor = page.last().map(|topic| topic.name.canonical().to_owned());

            topics.extend(page.into_iter().filter(|topic| {
                topic.ready() && !topic.expired(now) && topic.name.kafka().is_some()
            }));
            if exhausted {
                return Ok(topics);
            }
        }
    }

    async fn page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Topic>, ServiceError> {
        let rows = self
            .metadata
            .lookup()
            .page(Listing::Topics, prefix, after, limit)
            .await?;

        Ok(rows
            .into_iter()
            .filter_map(|row| match row {
                CatalogRow::Topic(topic) => Some(topic),
                _ => None,
            })
            .collect())
    }

    pub async fn live_offsets(
        &self,
        topic: &Topic,
        partition: u32,
    ) -> Result<LogOffsets, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.live_offsets(&log).await
    }

    pub async fn offsets(&self, topic: &Topic, partition: u32) -> Result<LogOffsets, ServiceError> {
        let log = partition_log(topic, partition)?;
        let mut offsets = self.service.offsets(&[log]).await?;
        Ok(offsets.remove(0))
    }

    pub async fn watermarks(
        &self,
        topic: &Topic,
        partition: u32,
    ) -> Result<StreamWatermarks, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.watermarks(&log).await
    }

    pub async fn epoch_at(
        &self,
        topic: &Topic,
        partition: u32,
        offset: u64,
    ) -> Result<Option<i32>, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.epoch_at(&log, offset).await
    }

    pub async fn record_at_or_after(
        &self,
        topic: &Topic,
        partition: u32,
        timestamp_ms: i64,
    ) -> Result<Option<StreamRecord>, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.record_at_or_after(&log, timestamp_ms).await
    }

    pub async fn record_with_max_timestamp(
        &self,
        topic: &Topic,
        partition: u32,
    ) -> Result<Option<StreamRecord>, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.record_with_max_timestamp(&log).await
    }

    pub async fn meta(&self, topic: Topic) -> Result<TopicMeta, ServiceError> {
        let offsets = match self.service.live_offsets(&partition_log(&topic, 0)?).await {
            Ok(offsets) => Some(offsets),
            Err(error) if error.kind == ErrorKind::Transferring => None,
            Err(error) => return Err(error),
        };

        Ok(TopicMeta { topic, offsets })
    }

    pub async fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        mut keep: impl FnMut(&Topic) -> bool,
    ) -> Result<Page<String, Topic>, ServiceError> {
        let now = now_ms();
        let prefix = canonical(prefix);

        let entries = self
            .page(&prefix, after, page::fetch_count(limit))
            .await?
            .into_iter()
            .map(|topic| (topic.name.canonical().to_owned(), Some(topic)));
        let page = Page::scan(entries, limit, |_, topic| {
            topic
                .as_ref()
                .is_some_and(|topic| topic.ready() && !topic.expired(now) && keep(topic))
        });

        Ok(Page {
            items: page
                .items
                .into_iter()
                .filter_map(|(name, topic)| Some((name, topic?)))
                .collect(),
            next: page.next,
        })
    }

    pub async fn update(&self, command: UpdateTopicCommand) -> Result<Topic, ServiceError> {
        command.validate()?;
        let name = TopicName::parse(&command.name)?;

        let _exclusive = self.locks.exclusive(name.canonical().to_owned()).await;
        let topic = self.require_live(name.canonical()).await?;

        self.modify(&topic, |current| {
            let added = command
                .partitions
                .map(|partitions| current.added_partitions(partitions, &command.owners))
                .transpose()?
                .unwrap_or_default();
            let chosen = self.shards_for(current.id, added.start, &command.owners, None)?;

            let mut next = command.apply(current);
            next.shards.extend(chosen);
            Ok(next)
        })
        .await
    }

    pub async fn delete(&self, name: &str) -> Result<bool, ServiceError> {
        let name = TopicName::parse(name)?;
        let _exclusive = self.locks.exclusive(name.canonical().to_owned()).await;

        let Some(topic) = self.metadata.lookup().topic(name.canonical()).await? else {
            return Ok(false);
        };
        self.remove(&topic).await
    }

    pub async fn close(&self, name: &str) -> Result<CloseResult, ServiceError> {
        let result = self
            .append(
                name,
                0,
                AppendCommand {
                    close_after: true,
                    ..Default::default()
                },
            )
            .await?;

        Ok(CloseResult {
            next_offset: result.next_offset,
        })
    }

    pub async fn append(
        &self,
        name: &str,
        partition: u32,
        command: AppendCommand,
    ) -> Result<AppendResult, ServiceError> {
        let command = command.normalized();
        let name = TopicName::parse(name)?;
        let key = name.canonical().to_owned();
        let (_shared, _exclusive) = if command.close_after {
            (None, Some(self.locks.exclusive(key).await))
        } else {
            (Some(self.locks.shared(key).await), None)
        };

        let topic = self.require_live(name.canonical()).await?;
        if command.close_after {
            topic.check_close()?;
        }
        let log = partition_log(&topic, partition)?;
        let mut append = self.service.begin_append(&log).await?;
        let next = append.next_offset();

        let decision = match &command.producer {
            Some(producer) => Some(append.producer_decision(producer).await?),
            None => None,
        };
        if let Some(decision) = decision
            && !matches!(decision, ProducerDecision::Accepted { .. })
        {
            if matches!(decision, ProducerDecision::Duplicate { .. }) {
                append.durable().await?;
            }
            let topic = match decision {
                ProducerDecision::Duplicate { .. } if command.close_after && !topic.closed => {
                    self.seal(&topic, closed_by(&command)).await?
                }
                _ => topic,
            };
            return producer_reject(&topic, next, decision, &command);
        }
        if topic.closed {
            return append_to_closed(&topic, &command, next);
        }
        topic
            .check_append(
                command.content_type.as_deref(),
                command.match_seq,
                command.records.is_empty(),
                command.close_after,
                next.record_offset(),
            )
            .map_err(|error| at_offset(error, next))?;

        let close_only = command.records.is_empty() && command.close_after;
        append
            .check_stream_seq(command.stream_seq.as_deref(), decision)
            .await?;
        if !command.close_after {
            self.touch(&topic).await?;
        }

        let closer = closed_by(&command);
        let written = (
            command.records.len(),
            command.records.iter().map(LogRecord::size_hint).sum(),
        );
        let committed = append
            .commit(
                command.records,
                command.stream_seq,
                command.producer.as_ref(),
                decision,
            )
            .await?;

        if !close_only {
            picomq_metrics::written(written.0, written.1);
        }
        if command.close_after {
            self.seal(&topic, closer).await?;
        }

        Ok(AppendResult {
            next_offset: committed.next_offset,
            applied: !close_only,
            timestamp_ms: committed.timestamp_ms,
            closed: command.close_after,
            producer_epoch: command.producer.as_ref().map(|p| p.epoch),
            producer_seq: command.producer.as_ref().map(|p| p.seq),
        })
    }

    pub async fn submit_batch(
        &self,
        topic: &Topic,
        partition: u32,
        payload: Bytes,
    ) -> Result<SubmittedBatchAppend, ServiceError> {
        let _shared = self.locks.shared(topic.name.canonical().to_owned()).await;

        let topic = self.require_live(topic.name.canonical()).await?;
        if topic.closed {
            return Err(ServiceError::kind(ErrorKind::Closed));
        }
        let log = partition_log(&topic, partition)?;
        self.touch(&topic).await?;

        self.service.submit_batch_append(&log, payload).await
    }

    pub async fn finish_batch(
        &self,
        submitted: SubmittedBatchAppend,
    ) -> Result<AppendBatchResult, ServiceError> {
        let written = (!submitted.duplicate()).then(|| {
            submitted
                .batches
                .iter()
                .fold((0, 0), |(records, bytes), batch| {
                    (records + batch.count as usize, bytes + batch.payload.len())
                })
        });

        let result = self.service.finish_batch_append(submitted).await?;
        if let Some((records, bytes)) = written {
            picomq_metrics::written(records, bytes);
        }
        Ok(result)
    }

    pub async fn read(
        &self,
        name: &str,
        partition: u32,
        from: OffsetToken,
        max_bytes: usize,
        max_records: usize,
    ) -> Result<ReadResult, ServiceError> {
        let topic = self.require(name).await?;
        let log = partition_log(&topic, partition)?;
        let topic = self.touch(&topic).await?;

        let read = self
            .service
            .read(&log, from, max_bytes, max_records)
            .await?;
        picomq_metrics::read(
            read.records.len(),
            read.records
                .iter()
                .map(|stored| stored.record.size_hint())
                .sum(),
        );

        Ok(ReadResult {
            records: read.records,
            content_type: topic.content_type,
            next_offset: read.next_offset,
            up_to_date: read.up_to_date,
            closed: topic.closed,
        })
    }

    pub async fn read_batches(
        &self,
        topic: &Topic,
        partition: u32,
        from: u64,
        max_bytes: usize,
    ) -> Result<BatchReadResult, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.touch(topic).await?;

        let read = self.service.read_batches(&log, from, max_bytes).await?;
        picomq_metrics::read(
            read.batches.iter().map(|batch| batch.count as usize).sum(),
            read.batches.iter().map(|batch| batch.payload.len()).sum(),
        );
        Ok(read)
    }

    pub async fn wait_appended(
        &self,
        name: &str,
        partition: u32,
        from: OffsetToken,
        timeout: Duration,
    ) -> Result<bool, ServiceError> {
        let Some(topic) = self.get(name).await? else {
            return Ok(false);
        };
        if topic.closed {
            return Ok(true);
        }

        self.wait_partition(&topic, partition, from, timeout).await
    }

    pub async fn wait_partition(
        &self,
        topic: &Topic,
        partition: u32,
        from: OffsetToken,
        timeout: Duration,
    ) -> Result<bool, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.wait_appended(&log, from, timeout).await
    }

    pub async fn trim(
        &self,
        name: &str,
        partition: u32,
        new_start_offset: u64,
    ) -> Result<u64, ServiceError> {
        let topic = self.require(name).await?;
        let log = partition_log(&topic, partition)?;
        self.service.trim(&log, new_start_offset).await
    }

    pub async fn delete_records(
        &self,
        topic: &Topic,
        partition: u32,
        offset: u64,
    ) -> Result<u64, ServiceError> {
        let log = partition_log(topic, partition)?;
        self.service.trim(&log, offset).await
    }

    pub fn spawn_ttl_sweep(
        self: &Arc<Self>,
        mut leadership: tokio::sync::watch::Receiver<bool>,
        tick: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let topics = self.clone();

        tokio::spawn(async move {
            let mut cursor: Option<String> = None;
            while let Some(leading) = crate::leadership::tick(&mut leadership, tick).await {
                if !leading {
                    continue;
                }

                let now = now_ms();
                for topic in topics.next_page(&mut cursor).await {
                    if !topic.ready() || topic.expired(now) {
                        topics.expire(&topic).await;
                    }
                }
            }
        })
    }

    async fn next_page(&self, cursor: &mut Option<String>) -> Vec<Topic> {
        match self.page("", cursor.as_deref(), PAGE).await {
            Ok(page) => {
                *cursor = match page.len() < PAGE {
                    true => None,
                    false => page.last().map(|topic| topic.name.canonical().to_owned()),
                };
                page
            }
            Err(error) => {
                tracing::debug!(%error, "topic page read failed");
                Vec::new()
            }
        }
    }

    async fn existing(
        &self,
        existing: Topic,
        requested: &Topic,
    ) -> Result<CreateResult, ServiceError> {
        if !existing.config_matches(requested) {
            return Err(TopicError::Conflict.into());
        }

        Ok(CreateResult {
            created: false,
            meta: self.meta(existing).await?,
        })
    }

    async fn append_initial_records(
        &self,
        topic: &Topic,
        records: Vec<LogRecord>,
    ) -> Result<(), ServiceError> {
        let log = partition_log(topic, 0)?;
        self.service.append_records(&log, records).await?;

        Ok(())
    }

    fn shards_for(
        &self,
        id: TopicId,
        first: u32,
        owners: &[i32],
        local: Option<i32>,
    ) -> Result<BTreeMap<u32, u64>, ServiceError> {
        let mut seed = [0u8; 8];
        seed.copy_from_slice(&id.0[..8]);
        let pick = u64::from_be_bytes(seed);

        let mut placed = BTreeMap::new();
        for (index, owner) in (first..).zip(owners) {
            let pick = pick.wrapping_add(u64::from(index));
            placed.insert(index, self.service.shard_for(*owner, pick)?);
        }
        if let Some(node) = local {
            if first == 0 && owners.first().is_some_and(|owner| *owner != node) {
                return Err(ServiceError::with_message(
                    ErrorKind::BadRequest,
                    None,
                    false,
                    format!(
                        "a topic's first records are written by node {node}, which creates it, so partition 0 cannot be given to another node"
                    ),
                ));
            }
            placed.insert(0, self.service.shard_for(node, pick)?);
        }
        Ok(placed)
    }

    async fn seal(
        &self,
        topic: &Topic,
        closed_by: Option<ClosedBy>,
    ) -> Result<Topic, ServiceError> {
        let sealed = self
            .modify(topic, |mut topic| {
                topic.closed = true;
                if closed_by.is_some() {
                    topic.closed_by = closed_by.clone();
                }
                Ok(topic.touched(now_ms()))
            })
            .await?;

        for log in partition_logs(&sealed) {
            self.service.notify_closed(&log);
        }

        Ok(sealed)
    }

    async fn touch(&self, topic: &Topic) -> Result<Topic, ServiceError> {
        if topic.clone().touched(now_ms()) == *topic {
            return Ok(topic.clone());
        }

        self.modify(topic, |topic| Ok(topic.touched(now_ms())))
            .await
    }

    async fn modify(
        &self,
        topic: &Topic,
        change: impl Fn(Topic) -> Result<Topic, ServiceError>,
    ) -> Result<Topic, ServiceError> {
        let canonical = topic.name.canonical();

        for _ in 0..MAX_WRITE_ATTEMPTS {
            let Some(current) = self
                .metadata
                .lookup()
                .topic(canonical)
                .await?
                .filter(|current| current.id == topic.id && current.ready())
            else {
                return Err(ServiceError::kind(ErrorKind::NotFound));
            };

            let next = change(current.clone())?;
            if next == current {
                return Ok(current);
            }

            let expected = Expected::Row(Box::new(CatalogRow::Topic(current)));
            if self
                .metadata
                .put(CatalogRow::Topic(next.clone()), expected)
                .await?
                .is_some()
            {
                return Ok(next);
            }
        }

        Err(ServiceError::with_message(
            ErrorKind::Conflict,
            None,
            false,
            "topic changed concurrently",
        ))
    }

    async fn expire(&self, topic: &Topic) {
        let _exclusive = self
            .locks
            .exclusive(topic.name.canonical().to_owned())
            .await;

        let Ok(Some(current)) = self.metadata.lookup().topic(topic.name.canonical()).await else {
            return;
        };
        let kept = current.ready() && !current.expired(now_ms());
        if current != *topic || kept || self.being_created(&current) {
            return;
        }

        if let Err(error) = self.remove(&current).await {
            tracing::warn!(%error, topic = %current.name, "topic not removed");
        }
    }

    fn being_created(&self, topic: &Topic) -> bool {
        match topic.state {
            TopicState::Creating { node_id } => {
                let local = self.metadata.lookup().local();
                let live = local
                    .nodes()
                    .get(&node_id)
                    .is_some_and(|node| !node.fenced());
                live && node_id != self.metadata.node_id()
            }
            TopicState::Ready => false,
        }
    }

    async fn finish(
        &self,
        creating: Topic,
        records: Vec<LogRecord>,
        closed: bool,
    ) -> Result<Topic, ServiceError> {
        let ready = Topic {
            state: TopicState::Ready,
            closed,
            ..creating.clone()
        };
        let finished = async {
            self.append_initial_records(&creating, records).await?;
            let expected = Expected::Row(Box::new(CatalogRow::Topic(creating.clone())));
            let row = CatalogRow::Topic(ready.clone());
            match self.metadata.put(row, expected).await? {
                Some(_) => Ok(ready),
                None => Err(unavailable(&creating.name)),
            }
        }
        .await;

        if finished.is_err()
            && let Err(error) = self.remove(&creating).await
        {
            tracing::warn!(%error, topic = %creating.name, "unfinished topic not removed, the leader removes it");
        }
        finished
    }

    /// Removes the topic's row, then what this node keeps of its partitions
    /// in memory. Their records go when their shards are next compacted.
    /// `false` when the row changed meanwhile, or belongs to a node that is
    /// still creating the topic.
    async fn remove(&self, topic: &Topic) -> Result<bool, ServiceError> {
        let key = CatalogKey::Topic(topic.name.canonical().to_owned());
        let row = CatalogRow::Topic(topic.clone());
        if self.metadata.delete(key, Some(row)).await?.is_none() {
            return Ok(false);
        }

        for index in 0..topic.partitions {
            if let (Ok(log), Some(stream_id)) = (partition_log(topic, index), topic.stream(index)) {
                self.service.evict(&log.key(), stream_id).await;
            }
        }
        Ok(true)
    }

    async fn require(&self, name: &str) -> Result<Topic, ServiceError> {
        self.get(name)
            .await?
            .ok_or_else(|| ServiceError::kind(ErrorKind::NotFound))
    }

    async fn require_live(&self, canonical: &str) -> Result<Topic, ServiceError> {
        self.metadata
            .lookup()
            .topic(canonical)
            .await?
            .filter(|topic| topic.ready() && !topic.expired(now_ms()))
            .ok_or_else(|| ServiceError::kind(ErrorKind::NotFound))
    }
}

pub fn partition_log(topic: &Topic, index: u32) -> Result<Log, ServiceError> {
    if index >= topic.partitions {
        return Err(ServiceError::kind(ErrorKind::NotFound));
    }

    Ok(Log::Partition(Partition::new(topic.id, index)))
}

fn partition_logs(topic: &Topic) -> Vec<Log> {
    (0..topic.partitions)
        .map(|index| Log::Partition(Partition::new(topic.id, index)))
        .collect()
}

fn producer_reject(
    topic: &Topic,
    next: OffsetToken,
    decision: ProducerDecision,
    command: &AppendCommand,
) -> Result<AppendResult, ServiceError> {
    match decision {
        ProducerDecision::Duplicate { last_seq } => Ok(AppendResult {
            next_offset: next,
            applied: false,
            timestamp_ms: None,
            closed: topic.closed,
            producer_epoch: command.producer.as_ref().map(|p| p.epoch),
            producer_seq: Some(last_seq),
        }),
        ProducerDecision::StaleEpoch { current_epoch } => Err(ServiceError::fenced(current_epoch)),
        ProducerDecision::InvalidEpochSeq => Err(ServiceError::with_message(
            ErrorKind::BadRequest,
            Some(next),
            false,
            "New epoch must start with sequence 0",
        )),
        ProducerDecision::SequenceGap { expected, received } => {
            Err(ServiceError::sequence_gap(expected, received))
        }
        ProducerDecision::Accepted { .. } => Err(ServiceError::kind(ErrorKind::BadRequest)),
    }
}

fn unavailable(name: &TopicName) -> ServiceError {
    ServiceError::with_message(
        ErrorKind::Unavailable,
        None,
        false,
        format!("topic {name} is being created or deleted, retry"),
    )
}

fn requested(command: &CreateCommand) -> Result<Topic, ServiceError> {
    Ok(Topic {
        id: TopicId(*uuid::Uuid::new_v4().as_bytes()),
        name: TopicName::parse(&command.name)?,
        partitions: command.partitions,
        content_type: command.content_type.clone(),
        ttl_seconds: command.ttl_seconds,
        expires_at_ms: command.expires_at_ms,
        deadline_ms: deadline_of(command.ttl_seconds, command.expires_at_ms, now_ms()),
        closed: command.closed,
        closed_by: None,
        retention: command.retention,
        state: TopicState::Ready,
        first_stream: 0,
        shards: BTreeMap::new(),
    })
}

fn closed_by(command: &AppendCommand) -> Option<ClosedBy> {
    command.producer.as_ref().map(|producer| ClosedBy {
        producer_id: producer.producer_id.clone(),
        epoch: producer.epoch,
        seq: producer.seq,
    })
}

fn append_to_closed(
    topic: &Topic,
    command: &AppendCommand,
    next: OffsetToken,
) -> Result<AppendResult, ServiceError> {
    let close_only = command.close_after && command.records.is_empty();
    if !topic.retries_close(closed_by(command).as_ref(), close_only) {
        return Err(at_offset(TopicError::Closed, next));
    }

    Ok(AppendResult {
        next_offset: next,
        applied: false,
        timestamp_ms: None,
        closed: true,
        producer_epoch: command.producer.as_ref().map(|p| p.epoch),
        producer_seq: command.producer.as_ref().map(|p| p.seq),
    })
}
