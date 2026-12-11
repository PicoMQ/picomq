use std::collections::HashMap;
use std::sync::Arc;

use picomq_common::now_ms;
use picomq_core::topic::{Topic, TopicId, log_of};
use picomq_metadata::{CatalogRow, Listing, Lookup};
use s3stream::Extent;
use tokio::sync::Mutex;

use crate::error::{ErrorKind, ServiceError};
use crate::service::S3StreamService;

const REFRESH_MS: i64 = 60_000;
const RANKED: usize = 10;

pub struct Overview {
    service: Arc<S3StreamService>,
    lookup: Arc<Lookup>,
    usage: Mutex<Option<Arc<Usage>>>,
    latest: Mutex<Option<Pass>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Usage {
    pub measured_at_ms: i64,
    pub topics: HashMap<TopicId, TopicUsage>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopicUsage {
    pub bytes: u64,
    pub records: u64,
}

#[derive(Debug, Clone)]
pub struct Rankings {
    pub computed_at_ms: i64,
    pub by_size: Vec<(Topic, u64)>,
    pub by_write_rate: Vec<(Topic, f64)>,
    pub write_rate_since_ms: Option<i64>,
}

struct Pass {
    rankings: Arc<Rankings>,
    records: HashMap<TopicId, u64>,
}

impl Overview {
    pub fn new(service: Arc<S3StreamService>, lookup: Arc<Lookup>) -> Self {
        Self {
            service,
            lookup,
            usage: Mutex::new(None),
            latest: Mutex::new(None),
        }
    }

    pub async fn usage(&self) -> Result<Arc<Usage>, ServiceError> {
        self.usage_at(now_ms()).await
    }

    pub async fn usage_at(&self, now_ms: i64) -> Result<Arc<Usage>, ServiceError> {
        let mut usage = self.usage.lock().await;
        if let Some(usage) = usage.as_ref()
            && now_ms - usage.measured_at_ms < REFRESH_MS
        {
            return Ok(usage.clone());
        }

        let measured = Arc::new(Usage {
            measured_at_ms: now_ms,
            topics: self.measure().await?,
        });
        *usage = Some(measured.clone());
        Ok(measured)
    }

    pub async fn cached(&self) -> Option<Arc<Rankings>> {
        self.cached_at(now_ms()).await
    }

    pub async fn cached_at(&self, now_ms: i64) -> Option<Arc<Rankings>> {
        let latest = self.latest.lock().await;
        let rankings = &latest.as_ref()?.rankings;
        (now_ms - rankings.computed_at_ms < REFRESH_MS).then(|| rankings.clone())
    }

    pub async fn rank(&self, usages: &[Arc<Usage>]) -> Result<Arc<Rankings>, ServiceError> {
        self.rank_at(usages, now_ms()).await
    }

    pub async fn rank_at(
        &self,
        usages: &[Arc<Usage>],
        now_ms: i64,
    ) -> Result<Arc<Rankings>, ServiceError> {
        let mut latest = self.latest.lock().await;
        if let Some(previous) = latest.as_ref()
            && now_ms - previous.rankings.computed_at_ms < REFRESH_MS
        {
            return Ok(previous.rankings.clone());
        }
        let stored = sum(usages);

        let by_size = by_size(&stored);
        let mut by_size = self.existing(by_size, now_ms).await?;
        if by_size.len() < RANKED {
            self.add_empty(&mut by_size, now_ms).await?;
        }

        let since = latest
            .as_ref()
            .map(|previous| previous.rankings.computed_at_ms)
            .filter(|since| *since < now_ms);
        let by_write_rate = match (latest.as_ref(), since) {
            (Some(previous), Some(since)) => {
                let seconds = (now_ms - since) as f64 / 1000.0;
                let rates = by_write_rate(&stored, &previous.records, seconds);
                self.existing(rates, now_ms).await?
            }
            _ => Vec::new(),
        };

        let rankings = Arc::new(Rankings {
            computed_at_ms: now_ms,
            by_size,
            by_write_rate,
            write_rate_since_ms: since,
        });
        *latest = Some(Pass {
            rankings: rankings.clone(),
            records: stored
                .iter()
                .map(|(topic, stored)| (*topic, stored.records))
                .collect(),
        });
        Ok(rankings)
    }

    async fn measure(&self) -> Result<HashMap<TopicId, TopicUsage>, ServiceError> {
        let shards = self.service.shards();
        let mut streams = HashMap::new();
        for shard_id in shards.owned() {
            match shards.streams(shard_id).await {
                Ok(extents) => streams.extend(extents),
                Err(error) if error.kind == ErrorKind::Transferring => {}
                Err(error) => return Err(error),
            }
        }

        let mut logs: HashMap<u64, Vec<(u32, Extent)>> = HashMap::new();
        for (stream_id, extent) in streams {
            let (first_stream, partition) = log_of(stream_id);
            logs.entry(first_stream)
                .or_default()
                .push((partition, extent));
        }

        let mut topics: HashMap<TopicId, TopicUsage> = HashMap::new();
        for (first_stream, extents) in logs {
            let Some(topic) = self.lookup.topic_by_stream(first_stream).await? else {
                continue;
            };
            let stored = topics.entry(topic.id).or_default();
            for (_, extent) in extents
                .iter()
                .filter(|(index, _)| *index < topic.partitions)
            {
                stored.bytes += extent.bytes;
                stored.records += extent.end_offset;
            }
        }
        Ok(topics)
    }

    async fn add_empty(
        &self,
        ranked: &mut Vec<(Topic, u64)>,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        let wanted = RANKED + ranked.len();
        let rows = self.lookup.page(Listing::Topics, "", None, wanted).await?;
        for row in rows {
            if ranked.len() == RANKED {
                break;
            }
            if let CatalogRow::Topic(topic) = row
                && topic.ready()
                && !topic.expired(now_ms)
                && ranked.iter().all(|(listed, _)| listed.id != topic.id)
            {
                ranked.push((topic, 0));
            }
        }
        Ok(())
    }

    async fn existing<V: Copy>(
        &self,
        ranked: Vec<(TopicId, V)>,
        now_ms: i64,
    ) -> Result<Vec<(Topic, V)>, ServiceError> {
        let mut live = Vec::with_capacity(RANKED);
        for (topic_id, value) in ranked {
            if live.len() == RANKED {
                break;
            }
            if let Some(topic) = self.lookup.topic_by_id(topic_id).await?
                && topic.ready()
                && !topic.expired(now_ms)
            {
                live.push((topic, value));
            }
        }
        Ok(live)
    }
}

fn sum(usages: &[Arc<Usage>]) -> HashMap<TopicId, TopicUsage> {
    let mut total: HashMap<TopicId, TopicUsage> = HashMap::new();
    for node in usages {
        for (topic, stored) in &node.topics {
            let sum = total.entry(*topic).or_default();
            sum.bytes += stored.bytes;
            sum.records += stored.records;
        }
    }
    total
}

fn by_size(stored: &HashMap<TopicId, TopicUsage>) -> Vec<(TopicId, u64)> {
    let mut ranked: Vec<(TopicId, u64)> = stored
        .iter()
        .map(|(topic, stored)| (*topic, stored.bytes))
        .collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

fn by_write_rate(
    stored: &HashMap<TopicId, TopicUsage>,
    before: &HashMap<TopicId, u64>,
    seconds: f64,
) -> Vec<(TopicId, f64)> {
    let mut ranked: Vec<(TopicId, f64)> = stored
        .iter()
        .filter_map(|(topic, stored)| {
            let written = stored.records.saturating_sub(*before.get(topic)?);
            (written > 0).then(|| (*topic, written as f64 / seconds))
        })
        .collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(topics: &[(u8, u64, u64)]) -> Arc<Usage> {
        Arc::new(Usage {
            measured_at_ms: 0,
            topics: topics
                .iter()
                .map(|(topic, bytes, records)| {
                    let stored = TopicUsage {
                        bytes: *bytes,
                        records: *records,
                    };
                    (TopicId([*topic; 16]), stored)
                })
                .collect(),
        })
    }

    #[test]
    fn a_topic_is_ranked_by_what_all_nodes_hold_of_it() {
        let first = usage(&[(1, 100, 10), (2, 300, 5)]);
        let second = usage(&[(1, 250, 20), (3, 50, 1)]);

        let stored = sum(&[first, second]);
        assert_eq!(
            stored[&TopicId([1; 16])],
            TopicUsage {
                bytes: 350,
                records: 30
            }
        );
        let ranked: Vec<u8> = by_size(&stored).iter().map(|(id, _)| id.0[0]).collect();
        assert_eq!(ranked, vec![1, 2, 3]);
    }

    #[test]
    fn the_write_rate_counts_records_since_the_ranking_before() {
        let stored = sum(&[usage(&[(1, 0, 130), (2, 0, 40), (3, 0, 7)])]);
        let before = HashMap::from([(TopicId([1; 16]), 100), (TopicId([2; 16]), 40)]);

        let ranked = by_write_rate(&stored, &before, 10.0);
        assert_eq!(ranked, vec![(TopicId([1; 16]), 3.0)]);
    }
}
