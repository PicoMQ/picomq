use std::sync::Arc;

use async_trait::async_trait;
use picomq_core::topic::log_of;
use picomq_metadata::{Lookup, MetadataError};
use s3stream::{Error as StreamError, Retention, RetentionPolicy};

pub struct TopicRetention {
    lookup: Arc<Lookup>,
}

impl TopicRetention {
    pub fn new(lookup: Arc<Lookup>) -> Self {
        Self { lookup }
    }

    async fn of(&self, stream_id: u64) -> Result<Retention, MetadataError> {
        let (first_stream, partition) = log_of(stream_id);
        if let Some(topic) = self.lookup.topic_by_stream(first_stream).await? {
            let exists = partition < topic.partitions;
            return Ok(match exists {
                true => Retention::Limits {
                    age_ms: topic.retention.ms,
                    bytes: topic.retention.bytes,
                },
                false => Retention::Deleted,
            });
        }

        let group = match partition {
            0 => self.lookup.group_by_stream(stream_id).await?,
            _ => None,
        };
        Ok(match group {
            Some(_) => Retention::UNLIMITED,
            None => Retention::Deleted,
        })
    }
}

#[async_trait]
impl RetentionPolicy for TopicRetention {
    async fn retention(&self, stream_id: u64) -> Result<Retention, StreamError> {
        self.of(stream_id)
            .await
            .map_err(|error| error.to_stream_error())
    }
}
