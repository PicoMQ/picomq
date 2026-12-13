use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use s3stream::{Error as StreamError, ShardChange, ShardContents, Trim};

use crate::catalog::{CatalogKey, CatalogRow, Expected};
use crate::command::{MetadataCommand, MetadataResult, Proposer, ShardAssignment};
use crate::error::MetadataError;
use crate::lookup::Lookup;
use crate::sink::{CommandSink, Proposed};
use crate::state::ProducersRow;

const RETRY_MIN: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(2);

/// What a node announces when it registers. `node_epoch` is the requested
/// epoch; registration may assign a higher one.
#[derive(Debug, Clone, Default)]
pub struct Registration {
    pub node_id: Option<i32>,
    pub node_epoch: u64,
    pub http_address: String,
    pub slots: u32,
    pub protocol_addresses: std::collections::BTreeMap<String, String>,
    pub wal: String,
    pub joining: bool,
}

/// A registered node's identity plus its channels to the metadata plane.
/// Every command it proposes names this node as the proposer. Cheap to
/// clone.
#[derive(Clone)]
pub struct MetadataNodeHandle {
    node_id: i32,
    node_epoch: u64,
    sink: Arc<dyn CommandSink>,
    lookup: Arc<Lookup>,
}

impl MetadataNodeHandle {
    /// Returns the handle at the epoch registration assigned.
    pub async fn register(
        sink: Arc<dyn CommandSink>,
        lookup: Arc<Lookup>,
        registration: Registration,
    ) -> Result<Self, MetadataError> {
        let Registration {
            node_id,
            node_epoch,
            http_address,
            slots,
            protocol_addresses,
            wal,
            joining,
        } = registration;
        let proposed = sink
            .propose(MetadataCommand::RegisterNode {
                node_id,
                node_epoch,
                http_address,
                slots,
                protocol_addresses,
                wal,
                joining,
            })
            .await?;

        match proposed.result {
            MetadataResult::Node { node_id, epoch } => Ok(Self {
                node_id,
                node_epoch: epoch,
                sink,
                lookup,
            }),
            other => Err(MetadataError::Unexpected {
                message: format!("unexpected register result {other:?}"),
            }),
        }
    }

    pub fn proposer(&self) -> Proposer {
        Proposer::new(self.node_id, self.node_epoch)
    }

    pub fn manifest(&self) -> Manifest {
        Manifest {
            node: self.clone(),
            prepared: Arc::default(),
        }
    }

    pub fn lookup(&self) -> &Arc<Lookup> {
        &self.lookup
    }

    pub fn node_id(&self) -> i32 {
        self.node_id
    }

    pub fn node_epoch(&self) -> u64 {
        self.node_epoch
    }

    pub async fn set_shards(&self, count: u64) -> Result<u64, MetadataError> {
        match self
            .sink
            .propose(MetadataCommand::SetShards {
                proposer: self.proposer(),
                count,
            })
            .await?
            .result
        {
            MetadataResult::Count(count) => Ok(count),
            other => Err(unexpected_result(other)),
        }
    }

    pub async fn assign_shard(
        &self,
        shard_id: u64,
        node_id: Option<i32>,
        expected_epoch: u64,
    ) -> Result<u64, MetadataError> {
        let assignment = ShardAssignment {
            shard_id,
            node_id,
            expected_epoch,
        };
        self.assign_shards(vec![assignment]).await?.remove(0)
    }

    pub async fn put_producers(
        &self,
        shard_id: u64,
        epoch: u64,
        stream_id: u64,
        row: ProducersRow,
    ) -> Result<(), MetadataError> {
        let command = MetadataCommand::PutProducers {
            proposer: self.proposer(),
            shard_id,
            epoch,
            stream_id,
            row,
        };
        self.sink.propose(command).await?;
        Ok(())
    }

    pub async fn producers(&self, stream_id: u64) -> Result<Option<ProducersRow>, MetadataError> {
        self.lookup.producers(stream_id).await
    }

    pub async fn assign_shards(
        &self,
        assignments: Vec<ShardAssignment>,
    ) -> Result<Vec<Result<u64, MetadataError>>, MetadataError> {
        let command = MetadataCommand::AssignShards {
            proposer: self.proposer(),
            assignments,
        };
        match self.sink.propose(command).await?.result {
            MetadataResult::Epochs(epochs) => Ok(epochs),
            other => Err(unexpected_result(other)),
        }
    }

    pub async fn create_log(&self, row: CatalogRow) -> Result<CatalogRow, MetadataError> {
        let proposed = self
            .sink
            .propose(MetadataCommand::CreateLog {
                proposer: self.proposer(),
                row,
            })
            .await?;
        match proposed.result {
            MetadataResult::Row(Some(row)) => Ok(*row),
            other => Err(unexpected_result(other)),
        }
    }

    /// Lease a block of `count` numeric producer ids, returning the first.
    pub async fn allocate_producer_ids(&self, count: u32) -> Result<u64, MetadataError> {
        match self
            .sink
            .propose(MetadataCommand::AllocateProducerIds {
                proposer: self.proposer(),
                count,
            })
            .await?
            .result
        {
            MetadataResult::Id(first) => Ok(first),
            other => Err(MetadataError::Unexpected {
                message: format!("unexpected allocate result {other:?}"),
            }),
        }
    }

    pub async fn set_node_slots(&self, node_id: i32, slots: u32) -> Result<(), MetadataError> {
        self.sink
            .propose(MetadataCommand::SetNodeSlots {
                proposer: self.proposer(),
                node_id,
                slots,
            })
            .await?;
        Ok(())
    }

    pub async fn join_node(&self) -> Result<(), MetadataError> {
        self.sink
            .propose(MetadataCommand::JoinNode {
                proposer: self.proposer(),
            })
            .await?;
        Ok(())
    }

    /// A node that registered again is not removed, and that is success.
    pub async fn remove_node(&self, node_id: i32, node_epoch: u64) -> Result<(), MetadataError> {
        match self
            .sink
            .propose(MetadataCommand::RemoveNode {
                proposer: self.proposer(),
                node_id,
                node_epoch,
            })
            .await
        {
            Ok(_) | Err(MetadataError::Redundant { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub async fn heartbeat(&self) -> Result<(), MetadataError> {
        self.sink
            .propose(MetadataCommand::Heartbeat {
                proposer: self.proposer(),
            })
            .await?;
        Ok(())
    }

    /// A node that moved on is not fenced, and that is success.
    pub async fn fence_node(
        &self,
        node_id: i32,
        node_epoch: u64,
        heartbeats: u64,
    ) -> Result<(), MetadataError> {
        match self
            .sink
            .propose(MetadataCommand::FenceNode {
                proposer: self.proposer(),
                node_id,
                node_epoch,
                heartbeats,
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is_redundant() => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub async fn put(
        &self,
        row: CatalogRow,
        expected: Expected,
    ) -> Result<Option<CatalogRow>, MetadataError> {
        self.conditional(MetadataCommand::PutCatalog {
            proposer: self.proposer(),
            row,
            expected,
        })
        .await
    }

    pub async fn delete(
        &self,
        key: CatalogKey,
        expected: Option<CatalogRow>,
    ) -> Result<Option<CatalogRow>, MetadataError> {
        self.conditional(MetadataCommand::DeleteCatalog {
            proposer: self.proposer(),
            key,
            expected,
        })
        .await
    }

    async fn conditional(
        &self,
        command: MetadataCommand,
    ) -> Result<Option<CatalogRow>, MetadataError> {
        match self.sink.propose(command).await {
            Ok(proposed) => match proposed.result {
                MetadataResult::Row(row) => Ok(row.map(|row| *row)),
                other => Err(unexpected_result(other)),
            },
            Err(error) if error.is_redundant() => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Proposes an engine command, retrying while the metadata store is
    /// unavailable. Engine commands are idempotent or deduplicated, and the
    /// engine treats any error as fatal for its upload pipeline.
    ///
    /// The command is built again for each attempt. One that carries a time
    /// is then judged at the time it lands, not at the time of its first
    /// attempt, which may be an outage ago.
    async fn propose_until_available(
        &self,
        command: impl Fn() -> MetadataCommand + Send,
    ) -> Result<Proposed, MetadataError> {
        let mut backoff = RETRY_MIN;
        loop {
            match self.sink.propose(command()).await {
                Err(MetadataError::Unavailable { message }) => {
                    tracing::warn!(%message, "metadata store unavailable, retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(RETRY_MAX);
                }
                outcome => return outcome,
            }
        }
    }

    async fn propose_engine(
        &self,
        command: impl Fn() -> MetadataCommand + Send,
    ) -> Result<MetadataResult, StreamError> {
        Ok(self
            .propose_until_available(command)
            .await
            .map_err(|e| e.to_stream_error())?
            .result)
    }
}

fn unexpected_result(result: MetadataResult) -> MetadataError {
    MetadataError::Unexpected {
        message: format!("unexpected metadata result {result:?}"),
    }
}

const PREPARE_AHEAD: u64 = 16;

#[derive(Clone)]
pub struct Manifest {
    node: MetadataNodeHandle,
    prepared: Arc<tokio::sync::Mutex<PreparedIds>>,
}

/// An id that is never used is swept once its deadline passes, and so is the
/// file of an upload that took it and has not committed by then. The ids are
/// therefore prepared for twice as long as an upload asks, and handed out
/// only while they still have all of what it asks left.
///
/// Each prepared id is a row until it is used or swept. A node prepares
/// `PREPARE_AHEAD` times what one request asks, and a request asks one id
/// for each shard of an upload, so at most `PREPARE_AHEAD` rows for each
/// shard wait for a node. A node that stops cleanly gives back what it has
/// not handed out. One that dies leaves at most that many rows, and the
/// sweep asks the storage once to delete as many files that never existed.
#[derive(Default)]
struct PreparedIds {
    next: u64,
    end: u64,
    deadline_ms: i64,
}

impl PreparedIds {
    fn take(&mut self, count: u64, ttl_ms: u64, now_ms: i64) -> Option<u64> {
        let ttl_ms = i64::try_from(ttl_ms).unwrap_or(i64::MAX);
        let enough = self.end - self.next >= count;
        let in_time = now_ms.saturating_add(ttl_ms) <= self.deadline_ms;
        if !enough || !in_time {
            return None;
        }

        let first = self.next;
        self.next += count;
        Some(first)
    }
}

impl Manifest {
    /// Gives back the ids that were prepared and not handed out. No upload
    /// took them, so there is no file to delete for them.
    pub async fn release_prepared(&self) -> Result<(), StreamError> {
        let unused = std::mem::take(&mut *self.prepared.lock().await);
        if unused.next >= unused.end {
            return Ok(());
        }

        let command = MetadataCommand::DeleteObjects {
            proposer: self.node.proposer(),
            object_ids: (unused.next..unused.end).collect(),
        };
        self.node.propose_engine(|| command.clone()).await?;
        Ok(())
    }
}

#[async_trait]
impl s3stream::Manifest for Manifest {
    async fn load(&self, shard_ids: &[u64]) -> Result<Vec<ShardContents>, StreamError> {
        let stored = self
            .node
            .lookup
            .manifest(shard_ids)
            .await
            .map_err(|error| error.to_stream_error())?;
        let contents = stored.into_iter().map(|stored| ShardContents {
            objects: stored.objects.iter().map(|row| row.object()).collect(),
            trims: stored
                .trims
                .into_iter()
                .map(|(stream_id, offset)| Trim { stream_id, offset })
                .collect(),
        });
        Ok(contents.collect())
    }

    async fn prepare(&self, count: u64, ttl_ms: u64) -> Result<u64, StreamError> {
        let mut prepared = self.prepared.lock().await;
        let now_ms = picomq_common::now_ms();
        if let Some(first) = prepared.take(count, ttl_ms, now_ms) {
            return Ok(first);
        }

        let ahead = count.saturating_mul(PREPARE_AHEAD);
        let ahead_ttl_ms = ttl_ms.saturating_mul(2);
        let command = || MetadataCommand::PrepareObjects {
            proposer: self.node.proposer(),
            count: ahead,
            ttl_ms: ahead_ttl_ms,
            now_ms: picomq_common::now_ms(),
        };
        let first = match self.node.propose_engine(command).await? {
            MetadataResult::Id(first) => first,
            other => {
                return Err(StreamError::Unexpected(format!(
                    "unexpected prepare result {other:?}"
                )));
            }
        };

        // The deadline kept here counts from before the proposal and the
        // stored one from the attempt that landed, so this one is never the
        // later of the two.
        let ahead_ttl_ms = i64::try_from(ahead_ttl_ms).unwrap_or(i64::MAX);
        *prepared = PreparedIds {
            next: first + count,
            end: first + ahead,
            deadline_ms: now_ms.saturating_add(ahead_ttl_ms),
        };
        Ok(first)
    }

    async fn commit(
        &self,
        changes: Vec<ShardChange>,
    ) -> Result<Vec<Result<(), StreamError>>, StreamError> {
        let command = || MetadataCommand::CommitShards {
            proposer: self.node.proposer(),
            changes: changes.clone(),
            now_ms: picomq_common::now_ms(),
        };
        match self.node.propose_engine(command).await? {
            MetadataResult::Shards(answers) => Ok(answers
                .into_iter()
                .map(|answer| answer.map_err(|error| error.to_stream_error()))
                .collect()),
            other => Err(StreamError::Unexpected(format!(
                "unexpected commit result {other:?}"
            ))),
        }
    }

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StreamError> {
        self.node
            .lookup
            .removed(before_ms, limit)
            .await
            .map_err(|error| error.to_stream_error())
    }

    async fn delete(&self, object_ids: &[u64]) -> Result<(), StreamError> {
        let command = MetadataCommand::DeleteObjects {
            proposer: self.node.proposer(),
            object_ids: object_ids.to_vec(),
        };
        self.node.propose_engine(|| command.clone()).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use s3stream::{Change, Manifest as _, Object, ObjectAttributes};

    use super::*;

    async fn commit(
        manifest: &Manifest,
        shard_id: u64,
        epoch: u64,
        change: Change,
    ) -> Result<(), StreamError> {
        let change = ShardChange {
            shard_id,
            epoch,
            change,
        };
        manifest.commit(vec![change]).await?.remove(0)
    }
    use crate::catalog::GroupRow;
    use crate::durable::DurableSink;
    use crate::memory::MemoryStore;

    struct Flaky {
        sink: DurableSink,
        outage: AtomicUsize,
    }

    #[async_trait]
    impl CommandSink for Flaky {
        async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
            let outage = self.outage.load(Ordering::SeqCst);
            if outage > 0 {
                self.outage.store(outage - 1, Ordering::SeqCst);
                return Err(MetadataError::Unavailable {
                    message: "store down".into(),
                });
            }
            self.sink.propose(command).await
        }
    }

    const SHARD: u64 = 3;

    async fn node(node_id: i32, store: &Arc<MemoryStore>) -> (MetadataNodeHandle, Arc<Flaky>) {
        let (sink, lookup) = store.sink().await;
        let flaky = Arc::new(Flaky {
            sink,
            outage: AtomicUsize::new(0),
        });
        let registration = Registration {
            node_id: Some(node_id),
            node_epoch: 1,
            slots: 1,
            ..Default::default()
        };
        let node = MetadataNodeHandle::register(flaky.clone(), lookup, registration)
            .await
            .unwrap();
        (node, flaky)
    }

    fn object(object_id: u64) -> Object {
        Object {
            object_id,
            size: 10,
            attributes: ObjectAttributes::default(),
            first: object_id,
            last: object_id,
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: 0,
            highest_stream: 1 << 40,
        }
    }

    fn added(object_id: u64) -> Change {
        Change {
            added: vec![object(object_id)],
            ..Change::default()
        }
    }

    #[tokio::test]
    async fn object_ids_for_the_next_uploads_come_without_another_commit() {
        use crate::store::Store;

        let store = Arc::new(MemoryStore::new());
        let (node, _) = node(1, &store).await;
        let manifest = node.manifest();

        let first = manifest.prepare(3, 60_000).await.unwrap();
        let committed = store.version().await.unwrap();
        assert_eq!(store.counts().await.unwrap().prepared, 3 * PREPARE_AHEAD);

        for upload in 1..PREPARE_AHEAD {
            let next = manifest.prepare(3, 60_000).await.unwrap();
            assert_eq!(next, first + 3 * upload);
        }
        assert_eq!(store.version().await.unwrap(), committed);

        let after = manifest.prepare(3, 60_000).await.unwrap();
        assert_eq!(after, first + 3 * PREPARE_AHEAD);
        assert_eq!(store.version().await.unwrap(), committed + 1);
    }

    #[test]
    fn a_prepared_id_is_handed_out_only_with_all_the_time_asked_for_left() {
        let mut prepared = PreparedIds {
            next: 10,
            end: 20,
            deadline_ms: 2_000,
        };

        assert_eq!(prepared.take(4, 1_000, 1_000), Some(10));
        assert_eq!(prepared.take(4, 1_000, 1_001), None);
        assert_eq!(prepared.take(7, 1_000, 1_000), None);
        assert_eq!(prepared.take(6, 1_000, 1_000), Some(14));
    }

    #[tokio::test]
    async fn engine_commands_outlast_an_outage_and_catalog_writes_do_not() {
        let store = Arc::new(MemoryStore::new());
        let (node, flaky) = node(1, &store).await;
        let manifest = node.manifest();

        flaky.outage.store(3, Ordering::SeqCst);
        let prepared = manifest.prepare(2, 1_000).await;
        assert_eq!(prepared.unwrap(), 0);

        flaky.outage.store(1, Ordering::SeqCst);
        let row = CatalogRow::Group(GroupRow {
            name: "g".into(),
            stream_id: 1,
            shard_id: 0,
        });
        assert!(node.put(row, Expected::Any).await.is_err());
        assert_eq!(node.lookup().group("g").await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_manifest_keeps_a_shards_objects_and_trims_for_its_next_holder() {
        let store = Arc::new(MemoryStore::new());
        let (first, _) = node(1, &store).await;
        let epoch = first
            .assign_shard(SHARD, Some(first.node_id()), 0)
            .await
            .unwrap();
        let manifest = first.manifest();
        let prepared = manifest.prepare(2, 60_000).await.unwrap();

        commit(&manifest, SHARD, epoch, added(prepared))
            .await
            .unwrap();
        let trim = Change {
            trimmed: vec![Trim {
                stream_id: 8,
                offset: 5,
            }],
            ..Change::default()
        };
        commit(&manifest, SHARD, epoch, trim).await.unwrap();
        let released = first.assign_shard(SHARD, None, epoch).await.unwrap();

        let (second, _) = node(2, &store).await;
        let loaded = second.manifest().load(&[SHARD]).await.unwrap().remove(0);
        assert_eq!(loaded.objects, vec![object(prepared)]);
        assert_eq!(
            loaded.trims,
            vec![Trim {
                stream_id: 8,
                offset: 5
            }]
        );
        let taken = second
            .assign_shard(SHARD, Some(second.node_id()), released)
            .await
            .unwrap();
        assert_eq!(taken, released + 1);
    }

    #[tokio::test]
    async fn a_commit_that_lands_after_its_ids_deadline_is_refused_whenever_it_was_first_tried() {
        let store = Arc::new(MemoryStore::new());
        let (node, flaky) = node(1, &store).await;
        let epoch = node
            .assign_shard(SHARD, Some(node.node_id()), 0)
            .await
            .unwrap();
        let manifest = node.manifest();
        let prepared = manifest.prepare(1, 100).await.unwrap();

        flaky.outage.store(4, Ordering::SeqCst);
        let late = commit(&manifest, SHARD, epoch, added(prepared)).await;

        assert!(late.is_err(), "{late:?}");
        let loaded = manifest.load(&[SHARD]).await.unwrap().remove(0);
        assert_eq!(loaded.objects, vec![]);
    }

    #[tokio::test]
    async fn a_commit_under_an_old_epoch_is_fenced_for_the_engine() {
        let store = Arc::new(MemoryStore::new());
        let (node, _) = node(1, &store).await;
        let epoch = node
            .assign_shard(SHARD, Some(node.node_id()), 0)
            .await
            .unwrap();
        let released = node.assign_shard(SHARD, None, epoch).await.unwrap();
        node.assign_shard(SHARD, Some(node.node_id()), released)
            .await
            .unwrap();

        let stale = commit(&node.manifest(), SHARD, epoch, added(0)).await;
        assert!(matches!(
            stale,
            Err(StreamError::ShardFenced {
                shard_id: SHARD,
                ..
            })
        ));
        let lost = node.assign_shard(SHARD, Some(node.node_id()), epoch).await;
        assert!(matches!(lost, Err(MetadataError::ShardFenced { .. })));
    }

    #[tokio::test]
    async fn ids_that_were_not_handed_out_are_given_back() {
        use crate::store::Store;

        let store = Arc::new(MemoryStore::new());
        let (node, _) = node(1, &store).await;
        let manifest = node.manifest();
        let handed_out = manifest.prepare(2, 60_000).await.unwrap();
        assert_eq!(store.counts().await.unwrap().prepared, 2 * PREPARE_AHEAD);

        manifest.release_prepared().await.unwrap();

        assert_eq!(store.counts().await.unwrap().prepared, 2);
        assert_eq!(
            manifest.removed(i64::MAX, 100).await.unwrap(),
            vec![handed_out, handed_out + 1]
        );
        let again = manifest.prepare(2, 60_000).await.unwrap();
        assert!(again > handed_out + 1);
    }

    #[tokio::test]
    async fn removed_objects_and_unused_prepared_ids_are_listed_until_deleted() {
        let store = Arc::new(MemoryStore::new());
        let (node, _) = node(1, &store).await;
        let epoch = node
            .assign_shard(SHARD, Some(node.node_id()), 0)
            .await
            .unwrap();
        let manifest = node.manifest();
        let prepared = manifest.prepare(1, 1).await.unwrap();
        commit(&manifest, SHARD, epoch, added(prepared))
            .await
            .unwrap();
        let dropped = Change {
            removed: vec![prepared],
            ..Change::default()
        };
        commit(&manifest, SHARD, epoch, dropped).await.unwrap();

        let mut due = manifest.removed(i64::MAX, 100).await.unwrap();
        due.sort_unstable();
        let ahead: Vec<u64> = (prepared..prepared + PREPARE_AHEAD).collect();
        assert_eq!(due, ahead);
        assert!(manifest.removed(0, 10).await.unwrap().is_empty());

        manifest.delete(&due).await.unwrap();
        assert!(manifest.removed(i64::MAX, 10).await.unwrap().is_empty());
        assert!(
            manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
    }
}
