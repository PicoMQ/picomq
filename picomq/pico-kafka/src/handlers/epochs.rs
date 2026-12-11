use bytes::Bytes;
use kafka_protocol::messages::OffsetForLeaderEpochRequest;
use kafka_protocol::messages::offset_for_leader_epoch_request::OffsetForLeaderPartition;
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderEpochResponse, OffsetForLeaderTopicResult,
};
use kafka_protocol::protocol::Decodable;
use picomq_core::record::leader_epoch;

use picomq_auth::Operation;
use picomq_core::topic::Topic;

use crate::broker::BrokerContext;
use crate::dispatch::RequestContext;
use crate::handlers::common::{
    NO_ERROR, encode_response, leader_partition, leader_watermarks, resolve_topic,
};
use crate::handlers::{HandlerError, HandlerOutcome};

const UNDEFINED: (i32, i64) = (-1, -1);

pub async fn handle(
    ctx: &BrokerContext,
    req: &RequestContext,
    body: &Bytes,
) -> Result<HandlerOutcome, HandlerError> {
    let mut body = body.clone();
    let request = OffsetForLeaderEpochRequest::decode(&mut body, req.api_version)
        .map_err(|error| HandlerError::Protocol(error.to_string()))?;

    let mut topics = Vec::with_capacity(request.topics.len());
    for topic in &request.topics {
        let resolved = resolve_topic(ctx, req, Operation::Head, topic.topic.as_str()).await;

        let mut partitions = Vec::with_capacity(topic.partitions.len());
        for partition in &topic.partitions {
            let result = match &resolved {
                Ok(resolved) => end_offset(ctx, resolved, partition).await,
                Err(code) => Err(*code),
            };
            let ((epoch, end_offset), code) = match result {
                Ok(found) => (found, NO_ERROR),
                Err(code) => (UNDEFINED, code),
            };

            partitions.push(
                EpochEndOffset::default()
                    .with_partition(partition.partition)
                    .with_error_code(code)
                    .with_leader_epoch(epoch)
                    .with_end_offset(end_offset),
            );
        }

        topics.push(
            OffsetForLeaderTopicResult::default()
                .with_topic(topic.topic.clone())
                .with_partitions(partitions),
        );
    }

    let response = OffsetForLeaderEpochResponse::default().with_topics(topics);
    Ok(HandlerOutcome::Response(encode_response(
        req.correlation_id,
        req.api_version,
        &response,
    )))
}

async fn end_offset(
    ctx: &BrokerContext,
    topic: &Topic,
    requested: &OffsetForLeaderPartition,
) -> Result<(i32, i64), i16> {
    let partition = leader_partition(ctx, topic, requested.partition).await?;
    let watermarks =
        leader_watermarks(ctx, topic, partition, requested.current_leader_epoch).await?;
    Ok(epoch_end(
        leader_epoch(watermarks.epoch),
        watermarks.high_watermark,
        requested.leader_epoch,
    ))
}

/// Where the records written under an epoch end. A client asks to find out
/// whether records it read were later cut off the log. Acknowledged records
/// never are, so every epoch up to the current one is answered with the
/// log's end, which tells the client to keep its position.
fn epoch_end(current: i32, high_watermark: u64, wanted: i32) -> (i32, i64) {
    if wanted < 0 || wanted > current {
        return UNDEFINED;
    }
    (wanted, high_watermark as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_epoch_up_to_the_current_one_ends_at_the_high_watermark() {
        assert_eq!(epoch_end(9, 55, 9), (9, 55));
        assert_eq!(epoch_end(9, 55, 2), (2, 55));
        assert_eq!(epoch_end(9, 55, 0), (0, 55));
    }

    #[test]
    fn undefined_and_future_epochs_have_no_end() {
        assert_eq!(epoch_end(9, 55, -1), UNDEFINED);
        assert_eq!(epoch_end(9, 55, 12), UNDEFINED);
    }
}
