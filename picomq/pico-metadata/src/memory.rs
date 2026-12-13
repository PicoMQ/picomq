use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use picomq_core::topic::{Topic, TopicId};
use tokio::sync::watch;

use crate::catalog::{CatalogRow, GroupRow, TokenRow};
use crate::changes::Changes;
use crate::durable::{DurableConfig, DurableSink};
use crate::keys::Keys;
use crate::lookup::Lookup;
use crate::state::{Counters, MetadataState, ProducersRow};
use crate::store::{Counts, Listing, Manifest, Since, Snapshot, Step, Store, StoreError};

struct Committed {
    version: u64,
    counters: Counters,
    changes: Changes,
}

#[derive(Default)]
struct Rows {
    state: MetadataState,
    version: u64,
    purged: u64,
    history: Vec<Committed>,
}

impl Rows {
    fn loaded(&self) -> Snapshot {
        Snapshot {
            version: self.version,
            counters: self.state.counters(),
            changes: self.state.local(),
        }
    }
}

pub struct MemoryStore {
    rows: Mutex<Rows>,
    versions: watch::Sender<u64>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            rows: Mutex::new(Rows::default()),
            versions: watch::channel(0).0,
        }
    }

    pub async fn sink(self: &Arc<Self>) -> (DurableSink, Arc<Lookup>) {
        let store: Arc<dyn Store> = self.clone();
        DurableSink::open(store, DurableConfig::default())
            .await
            .expect("a memory store always loads")
    }

    fn rows(&self) -> std::sync::MutexGuard<'_, Rows> {
        self.rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(self.rows().loaded())
    }

    async fn version(&self) -> Result<u64, StoreError> {
        Ok(self.rows().version)
    }

    async fn since(&self, version: u64) -> Result<Since, StoreError> {
        let rows = self.rows();
        if version == rows.version {
            return Ok(Since::Current);
        }
        if version < rows.purged || version > rows.version {
            return Ok(Since::Reloaded(rows.loaded()));
        }

        let mut changes = Changes::default();
        for committed in rows
            .history
            .iter()
            .filter(|committed| committed.version > version)
        {
            changes.extend(committed.changes.clone());
        }
        let counters = rows
            .history
            .last()
            .map_or(rows.state.counters(), |committed| committed.counters);
        Ok(Since::Changed {
            version: rows.version,
            counters,
            changes: changes.notified(),
        })
    }

    async fn commit(&self, keys: &Keys, step: Step<'_>) -> Result<u64, StoreError> {
        let mut rows = self.rows();
        let loaded = Snapshot {
            version: rows.version,
            counters: rows.state.counters(),
            changes: rows.state.select(keys),
        };
        let written = step(loaded);
        if written.changes.is_empty() && written.counters == rows.state.counters() {
            return Ok(rows.version);
        }

        rows.state
            .install(written.counters, written.changes.clone());
        rows.version += 1;
        let version = rows.version;
        rows.history.push(Committed {
            version,
            counters: written.counters,
            changes: written.changes,
        });
        drop(rows);

        self.versions.send_replace(version);
        Ok(version)
    }

    async fn purge(&self, through: u64) -> Result<(), StoreError> {
        let mut rows = self.rows();
        let through = through.min(rows.version);
        if through > rows.purged {
            rows.history.retain(|committed| committed.version > through);
            rows.purged = through;
        }
        Ok(())
    }

    fn versions(&self) -> Option<watch::Receiver<u64>> {
        Some(self.versions.subscribe())
    }

    async fn select(&self, keys: &Keys) -> Result<Snapshot, StoreError> {
        let rows = self.rows();
        Ok(Snapshot {
            version: rows.version,
            counters: rows.state.counters(),
            changes: rows.state.select(keys),
        })
    }

    async fn topic(&self, name: &str) -> Result<Option<Topic>, StoreError> {
        Ok(self.rows().state.topic(name).cloned())
    }

    async fn topic_by_id(&self, topic_id: TopicId) -> Result<Option<Topic>, StoreError> {
        Ok(self.rows().state.topic_by_id(&topic_id).cloned())
    }

    async fn topic_by_stream(&self, first_stream: u64) -> Result<Option<Topic>, StoreError> {
        Ok(self.rows().state.topic_by_stream(first_stream).cloned())
    }

    async fn group(&self, name: &str) -> Result<Option<GroupRow>, StoreError> {
        Ok(self.rows().state.group(name).cloned())
    }

    async fn group_by_stream(&self, stream_id: u64) -> Result<Option<GroupRow>, StoreError> {
        Ok(self.rows().state.group_by_stream(stream_id).cloned())
    }

    async fn token(&self, token_id: &str) -> Result<Option<TokenRow>, StoreError> {
        Ok(self.rows().state.token(token_id).cloned())
    }

    async fn manifest(&self, shard_ids: &[u64]) -> Result<Vec<Manifest>, StoreError> {
        let rows = self.rows();
        let manifests = shard_ids.iter().map(|shard_id| Manifest {
            objects: rows.state.objects_of(*shard_id).copied().collect(),
            trims: rows.state.trims_of(*shard_id).collect(),
        });
        Ok(manifests.collect())
    }

    async fn producers(&self, stream_id: u64) -> Result<Option<ProducersRow>, StoreError> {
        Ok(self.rows().state.producers(stream_id).cloned())
    }

    async fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CatalogRow>, StoreError> {
        Ok(self.rows().state.page(listing, prefix, after, limit))
    }

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StoreError> {
        Ok(self.rows().state.removed(before_ms, limit))
    }

    async fn counts(&self) -> Result<Counts, StoreError> {
        Ok(self.rows().state.counts())
    }
}

#[cfg(test)]
mod tests {
    use s3stream::{Change, Object, ObjectAttributes, ShardChange, Trim};

    use super::*;
    use crate::command::ShardAssignment;
    use crate::command::{MetadataCommand, MetadataResult, Proposer};
    use crate::sink::CommandSink;

    const SHARD: u64 = 4;

    fn register(node_id: i32, node_epoch: u64) -> MetadataCommand {
        MetadataCommand::RegisterNode {
            wal: String::new(),
            node_id: Some(node_id),
            node_epoch,
            http_address: String::new(),
            slots: 1,
            protocol_addresses: Default::default(),
            joining: false,
        }
    }

    fn take(node_id: i32, node_epoch: u64, expected_epoch: u64) -> MetadataCommand {
        MetadataCommand::AssignShards {
            proposer: Proposer::new(node_id, node_epoch),
            assignments: vec![ShardAssignment {
                shard_id: SHARD,
                node_id: Some(node_id),
                expected_epoch,
            }],
        }
    }

    fn prepare(node_id: i32, node_epoch: u64, count: u64) -> MetadataCommand {
        MetadataCommand::PrepareObjects {
            proposer: Proposer::new(node_id, node_epoch),
            count,
            ttl_ms: 60_000,
            now_ms: 0,
        }
    }

    fn upload(node_id: i32, node_epoch: u64, object_id: u64) -> MetadataCommand {
        MetadataCommand::CommitShards {
            proposer: Proposer::new(node_id, node_epoch),
            changes: vec![ShardChange {
                shard_id: SHARD,
                epoch: 1,
                change: Change {
                    added: vec![Object {
                        object_id,
                        size: 10,
                        attributes: ObjectAttributes::default(),
                        first: object_id,
                        last: object_id,
                        oldest_ms: 0,
                        newest_ms: 0,
                        lowest_stream: 0,
                        highest_stream: 1 << 40,
                    }],
                    trimmed: vec![Trim {
                        stream_id: 7,
                        offset: 3,
                    }],
                    ..Change::default()
                },
            }],
            now_ms: 100,
        }
    }

    #[tokio::test]
    async fn propose_applies_and_publishes_in_order() {
        let store = Arc::new(MemoryStore::new());
        let (sink, lookup) = store.sink().await;

        let first = sink.propose(register(1, 10)).await.unwrap();
        let second = sink.propose(take(1, 10, 0)).await.unwrap();

        assert_eq!((first.version, second.version), (1, 2));
        assert_eq!(second.result, MetadataResult::Epochs(vec![Ok(1)]));
        assert_eq!(lookup.local().version(), 2);
        assert_eq!(lookup.local().shard(SHARD).node_id, Some(1));
    }

    #[tokio::test]
    async fn a_failed_propose_writes_no_version() {
        let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
        sink.propose(register(1, 10)).await.unwrap();

        let error = sink.propose(take(9, 1, 0)).await.unwrap_err();

        assert_eq!(error.code(), 5);
        assert_eq!(lookup.local().version(), 1);
        assert_eq!(sink.propose(take(1, 10, 0)).await.unwrap().version, 2);
    }

    #[tokio::test]
    async fn every_sink_is_notified_of_who_holds_a_shard() {
        let store = Arc::new(MemoryStore::new());
        let (first, _) = store.sink().await;
        let (second, second_lookup) = store.sink().await;

        first.propose(register(1, 10)).await.unwrap();
        second.propose(register(2, 20)).await.unwrap();
        first.propose(take(1, 10, 0)).await.unwrap();
        second_lookup.wait(store.version().await.unwrap()).await;

        let notified = second_lookup.local();
        assert!(notified.nodes().contains_key(&1));
        assert_eq!(notified.shard(SHARD).node_id, Some(1));
        assert_eq!(notified.shard(SHARD).epoch, 1);
    }

    #[tokio::test]
    async fn a_shards_objects_and_trims_are_read_from_the_store_not_the_feed() {
        let store = Arc::new(MemoryStore::new());
        let (sink, lookup) = store.sink().await;
        sink.propose(register(1, 10)).await.unwrap();
        sink.propose(take(1, 10, 0)).await.unwrap();
        sink.propose(prepare(1, 10, 2)).await.unwrap();
        sink.propose(upload(1, 10, 0)).await.unwrap();
        sink.propose(upload(1, 10, 1)).await.unwrap();

        let manifest = store.manifest(&[SHARD]).await.unwrap().remove(0);
        let ids: Vec<u64> = manifest.objects.iter().map(|row| row.object_id).collect();
        assert_eq!(ids, vec![0, 1]);
        assert_eq!(manifest.trims, vec![(7, 3)]);
        assert_eq!(
            store.manifest(&[SHARD + 1]).await.unwrap().remove(0),
            Manifest::default()
        );
        assert_eq!(store.counts().await.unwrap().bytes, 20);

        let Since::Changed { changes, .. } = store.since(2).await.unwrap() else {
            panic!("expected the changes after version 2");
        };
        assert!(changes.is_empty());
        assert_eq!(lookup.local().version(), 5);
    }

    #[tokio::test]
    async fn a_reader_behind_the_purge_reloads() {
        let store = Arc::new(MemoryStore::new());
        let (sink, _) = store.sink().await;
        sink.propose(register(1, 10)).await.unwrap();
        sink.propose(take(1, 10, 0)).await.unwrap();

        assert!(matches!(
            store.since(1).await.unwrap(),
            Since::Changed { version: 2, .. }
        ));
        store.purge(2).await.unwrap();

        assert!(matches!(store.since(1).await.unwrap(), Since::Reloaded(_)));
        assert_eq!(store.since(2).await.unwrap(), Since::Current);
    }
}
