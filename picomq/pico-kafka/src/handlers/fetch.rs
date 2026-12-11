//! Fetch: verbatim batch reads with Kafka long-poll.

use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::select_all;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::{FetchRequest, fetch_request};
use kafka_protocol::protocol::Decodable;
use picomq_core::topic::{Topic, TopicId};
use picomq_server::{OffsetToken, StreamBatch, StreamWatermarks};
use uuid::Uuid;

use picomq_auth::Operation;

use crate::broker::BrokerContext;
use crate::dispatch::RequestContext;
use crate::handlers::common::{
    MAX_THROTTLE, NO_ERROR, OFFSET_OUT_OF_RANGE, TOPIC_AUTHORIZATION_FAILED, UNKNOWN_TOPIC_ID,
    check_leader_epoch, concat_batches, encode_response, leader_partition, resolve_topic,
    service_error_code, throttle_time_ms, topic_name,
};
use crate::handlers::{HandlerError, HandlerOutcome};

const FETCH_TOPIC_ID_VERSION: i16 = 13;

struct ResolvedTopic {
    name: String,
    topic_id: Uuid,
    partitions: Vec<FetchPartition>,
}

struct FetchPartition {
    index: i32,
    fetch_offset: i64,
    max_bytes: usize,
    current_leader_epoch: i32,
    target: Result<(Topic, u32), i16>,
}

struct PartitionRead {
    data: PartitionData,
    batches: Vec<StreamBatch>,
    bytes: usize,
    wait: Option<u64>,
}

impl PartitionRead {
    fn without_records(self) -> Self {
        Self {
            batches: Vec::new(),
            bytes: 0,
            wait: None,
            ..self
        }
    }

    fn with_records(self) -> PartitionData {
        match self.batches.is_empty() {
            true => self.data,
            false => self.data.with_records(Some(concat_batches(&self.batches))),
        }
    }
}

pub async fn handle(
    ctx: &BrokerContext,
    req: &RequestContext,
    body: &Bytes,
) -> Result<HandlerOutcome, HandlerError> {
    let mut body = body.clone();
    let request = FetchRequest::decode(&mut body, req.api_version)
        .map_err(|error| HandlerError::Protocol(error.to_string()))?;

    let deadline = Instant::now() + Duration::from_millis(request.max_wait_ms.max(0) as u64);
    let min_bytes = request.min_bytes.max(0) as usize;
    let response_limit = ctx.requests.response_limit();
    let max_bytes = match usize::try_from(request.max_bytes) {
        Ok(bytes) if bytes > 0 => bytes.min(response_limit),
        _ => response_limit,
    };

    let mut topics = Vec::with_capacity(request.topics.len());
    for topic in &request.topics {
        topics.push(
            resolve_fetch_topic(ctx, req, &topic.topic, topic.topic_id, &topic.partitions).await,
        );
    }

    loop {
        let mut reads = Vec::with_capacity(topics.len());
        let mut total_bytes = 0usize;
        let mut any_error = false;
        let mut waits: Vec<(&Topic, u32, u64)> = Vec::new();

        for topic in &topics {
            let mut partitions = Vec::with_capacity(topic.partitions.len());
            for requested in &topic.partitions {
                let (resolved, leader) = match &requested.target {
                    Ok((resolved, leader)) => (resolved, *leader),
                    Err(code) => {
                        any_error = true;
                        partitions.push(error_partition(requested.index, *code));
                        continue;
                    }
                };

                // Only the first partition with records may go past the
                // limits, so a client always gets something. A read always
                // returns its first batch, so for any later partition a
                // batch that does not fit is left for the next fetch.
                let budget = max_bytes
                    .saturating_sub(total_bytes)
                    .min(requested.max_bytes);
                let read = match (total_bytes, budget) {
                    (1.., 0) => unread_partition(ctx, resolved, leader, requested).await,
                    _ => read_partition(ctx, resolved, leader, requested, budget.max(1)).await,
                };
                let read = match total_bytes > 0 && read.bytes > budget {
                    true => read.without_records(),
                    false => read,
                };

                total_bytes += read.bytes;
                if read.data.error_code != NO_ERROR {
                    any_error = true;
                }
                if let Some(high_watermark) = read.wait
                    && !waits.iter().any(|(waiting, partition, _)| {
                        waiting.id == resolved.id && *partition == leader
                    })
                {
                    waits.push((resolved, leader, high_watermark));
                }
                partitions.push(read);
            }
            reads.push((topic, partitions));
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if total_bytes >= min_bytes || any_error || waits.is_empty() || remaining.is_zero() {
            let room = total_bytes == 0
                || ctx
                    .requests
                    .extend(&req.reservation, total_bytes, remaining.min(MAX_THROTTLE))
                    .await;
            let waited = match room {
                true => req.reservation.waited,
                false => MAX_THROTTLE,
            };

            let responses = reads
                .into_iter()
                .map(|(topic, partitions)| {
                    let partitions = partitions
                        .into_iter()
                        .map(|read| match room {
                            true => read.with_records(),
                            false => read.data,
                        })
                        .collect();
                    let response = FetchableTopicResponse::default().with_partitions(partitions);
                    match req.api_version >= FETCH_TOPIC_ID_VERSION {
                        true => response.with_topic_id(topic.topic_id),
                        false => response.with_topic(topic_name(&topic.name)),
                    }
                })
                .collect();
            let mut response = kafka_protocol::messages::FetchResponse::default()
                .with_responses(responses)
                .with_throttle_time_ms(throttle_time_ms(waited));
            if req.api_version >= 7 {
                response = response.with_session_id(0).with_error_code(NO_ERROR);
            }
            return Ok(HandlerOutcome::Response(encode_response(
                req.correlation_id,
                req.api_version,
                &response,
            )));
        }

        let waiters = waits.iter().map(|(topic, partition, high_watermark)| {
            let from = OffsetToken::of_record_offset(*high_watermark);
            Box::pin(
                ctx.topics
                    .wait_partition(topic, *partition, from, remaining),
            )
        });
        let _ = select_all(waiters).await;
    }
}

async fn resolve_fetch_topic(
    ctx: &BrokerContext,
    req: &RequestContext,
    requested_name: &kafka_protocol::messages::TopicName,
    requested_id: Uuid,
    requested: &[fetch_request::FetchPartition],
) -> ResolvedTopic {
    let (name, topic) = if req.api_version >= FETCH_TOPIC_ID_VERSION {
        let topic = match ctx.topics.by_id(&TopicId(*requested_id.as_bytes())).await {
            Ok(Some(topic)) if topic.name.kafka().is_some() => {
                let readable = req.allowed(
                    ctx.authorizer.as_deref(),
                    Operation::Read,
                    topic.name.kafka(),
                );
                readable.then_some(topic).ok_or(TOPIC_AUTHORIZATION_FAILED)
            }
            Ok(_) => Err(UNKNOWN_TOPIC_ID),
            Err(error) => Err(service_error_code(&error)),
        };
        let name = topic
            .as_ref()
            .ok()
            .and_then(|topic| topic.name.kafka())
            .unwrap_or_default()
            .to_owned();
        (name, topic)
    } else {
        let name = requested_name.to_string();
        let topic = resolve_topic(ctx, req, Operation::Read, &name).await;
        (name, topic)
    };

    let mut partitions = Vec::with_capacity(requested.len());
    for partition in requested {
        let index = partition.partition;
        let target = match &topic {
            Ok(topic) => leader_partition(ctx, topic, index)
                .await
                .map(|leader| (topic.clone(), leader)),
            Err(code) => Err(*code),
        };
        partitions.push(FetchPartition {
            index,
            fetch_offset: partition.fetch_offset,
            max_bytes: match usize::try_from(partition.partition_max_bytes) {
                Ok(bytes) if bytes > 0 => bytes,
                _ => usize::MAX,
            },
            current_leader_epoch: partition.current_leader_epoch,
            target,
        });
    }

    ResolvedTopic {
        name,
        topic_id: requested_id,
        partitions,
    }
}

async fn unread_partition(
    ctx: &BrokerContext,
    topic: &Topic,
    partition: u32,
    requested: &FetchPartition,
) -> PartitionRead {
    let index = requested.index;
    let watermarks = match ctx.topics.watermarks(topic, partition).await {
        Ok(watermarks) => watermarks,
        Err(error) => return error_partition(index, service_error_code(&error)),
    };
    if let Err(code) = check_leader_epoch(watermarks.epoch, requested.current_leader_epoch) {
        return error_partition(index, code);
    }

    PartitionRead {
        data: partition_data(index, NO_ERROR, &watermarks),
        batches: Vec::new(),
        bytes: 0,
        wait: None,
    }
}

async fn read_partition(
    ctx: &BrokerContext,
    topic: &Topic,
    partition: u32,
    requested: &FetchPartition,
    max_bytes: usize,
) -> PartitionRead {
    let index = requested.index;
    if requested.fetch_offset < 0 {
        return error_partition(index, OFFSET_OUT_OF_RANGE);
    }

    let from = requested.fetch_offset as u64;
    let read = match ctx
        .topics
        .read_batches(topic, partition, from, max_bytes)
        .await
    {
        Ok(read) => read,
        Err(error) => return error_partition(index, service_error_code(&error)),
    };
    if let Err(code) = check_leader_epoch(read.epoch, requested.current_leader_epoch) {
        return error_partition(index, code);
    }

    let watermarks = StreamWatermarks {
        log_start_offset: read.log_start_offset,
        high_watermark: read.high_watermark,
        epoch: read.epoch,
    };
    if from < watermarks.log_start_offset || from > watermarks.high_watermark {
        return PartitionRead {
            data: partition_data(index, OFFSET_OUT_OF_RANGE, &watermarks),
            batches: Vec::new(),
            bytes: 0,
            wait: None,
        };
    }
    if from == watermarks.high_watermark {
        return PartitionRead {
            data: partition_data(index, NO_ERROR, &watermarks),
            batches: Vec::new(),
            bytes: 0,
            wait: Some(watermarks.high_watermark),
        };
    }

    PartitionRead {
        bytes: read.batches.iter().map(|batch| batch.payload.len()).sum(),
        data: partition_data(index, NO_ERROR, &watermarks),
        batches: read.batches,
        wait: Some(watermarks.high_watermark),
    }
}

fn partition_data(index: i32, error_code: i16, watermarks: &StreamWatermarks) -> PartitionData {
    PartitionData::default()
        .with_partition_index(index)
        .with_error_code(error_code)
        .with_high_watermark(watermarks.high_watermark as i64)
        .with_last_stable_offset(watermarks.high_watermark as i64)
        .with_log_start_offset(watermarks.log_start_offset as i64)
        .with_aborted_transactions(None)
        .with_records(Some(Bytes::new()))
}

fn error_partition(partition_index: i32, error_code: i16) -> PartitionRead {
    PartitionRead {
        data: PartitionData::default()
            .with_partition_index(partition_index)
            .with_error_code(error_code)
            .with_high_watermark(-1)
            .with_last_stable_offset(-1)
            .with_log_start_offset(-1)
            .with_aborted_transactions(None),
        batches: Vec::new(),
        bytes: 0,
        wait: None,
    }
}
