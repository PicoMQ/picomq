//! Leader-gated background maintenance: prepared-object expiry + object GC.
//!
//! Loops run only while the leadership watch is `true` and exit when the
//! watch closes. The tick bodies propose through the node's
//! [`MetadataNodeHandle`], so the same lifecycle runs over `LocalSink` and
//! `SqlSink`.

use std::sync::Arc;
use std::time::Duration;

use s3stream::{CompactOperations, ObjectPath, ObjectStorageTrait, gen_object_key};
use tokio::sync::watch;

use crate::error::MetadataError;
use crate::manager::MetadataNodeHandle;

pub const MAX_DELETE_BATCH_COUNT: usize = 2000;

/// SECONDS)` timeouts in `ObjectCleaner#clean`.
const CLEAN_STEP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum CleanError {
    #[error("object storage delete failed: {0}")]
    Storage(String),
    #[error("metadata propose failed: {0}")]
    Metadata(#[from] MetadataError),
    #[error("timed out after {CLEAN_STEP_TIMEOUT:?}")]
    Timeout,
}

pub struct ObjectCleaner {
    node: MetadataNodeHandle,
    object_storage: Option<Arc<dyn ObjectStorageTrait>>,
}

impl ObjectCleaner {
    pub fn new(
        node: MetadataNodeHandle,
        object_storage: Option<Arc<dyn ObjectStorageTrait>>,
    ) -> Self {
        Self {
            node,
            object_storage,
        }
    }

    /// One cleanup pass over at most `limit` (≤ [`MAX_DELETE_BATCH_COUNT`])
    /// destroyed objects. Returns the ids removed from the catalog.
    ///
    /// Peek the FIFO with one consistent read of a loaded view, split
    /// `KEEP_DATA` (catalog-only) from deletable, batch-delete from storage,
    /// then propose `CleanDestroyedObjects` for everything cleaned.
    pub async fn clean(&self, limit: usize) -> Result<Vec<u64>, CleanError> {
        let batch = limit.min(MAX_DELETE_BATCH_COUNT);
        let marked = self.node.views().load().state.peek_destroyed_objects(batch);
        if marked.is_empty() {
            return Ok(Vec::new());
        }

        let mut deletable = Vec::new();
        let mut catalog_only = Vec::new();
        for (object_id, operation) in marked {
            if operation == CompactOperations::KeepData {
                catalog_only.push(object_id);
            } else {
                deletable.push(object_id);
            }
        }

        let mut cleaned = catalog_only;
        if !deletable.is_empty()
            && let Some(storage) = &self.object_storage
        {
            let bucket_id = storage.bucket_id();
            let paths: Vec<ObjectPath> = deletable
                .iter()
                .map(|id| ObjectPath {
                    bucket_id,
                    key: gen_object_key(0, *id),
                })
                .collect();
            tokio::time::timeout(CLEAN_STEP_TIMEOUT, storage.delete(&paths))
                .await
                .map_err(|_| CleanError::Timeout)?
                .map_err(|e| CleanError::Storage(e.to_string()))?;
            cleaned.append(&mut deletable);
        }

        if cleaned.is_empty() {
            return Ok(Vec::new());
        }
        tokio::time::timeout(
            CLEAN_STEP_TIMEOUT,
            self.node.clean_destroyed_objects(cleaned.clone()),
        )
        .await
        .map_err(|_| CleanError::Timeout)??;
        Ok(cleaned)
    }
}

pub struct MetadataLifecycle {
    node: MetadataNodeHandle,
    cleaner: Arc<ObjectCleaner>,
    tick: Duration,
}

impl MetadataLifecycle {
    pub fn new(node: MetadataNodeHandle, cleaner: Arc<ObjectCleaner>, tick: Duration) -> Self {
        Self {
            node,
            cleaner,
            tick,
        }
    }

    pub fn drive(
        self: Arc<Self>,
        leadership: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            tokio::join!(
                expire_loop(self.node.clone(), leadership.clone(), self.tick),
                clean_loop(self.cleaner.clone(), leadership, self.tick),
            );
        })
    }
}

async fn expire_loop(
    node: MetadataNodeHandle,
    mut leadership: watch::Receiver<bool>,
    tick: Duration,
) {
    while let Some(leader) = picomq_common::watch::tick(&mut leadership, tick).await {
        if !leader {
            continue;
        }
        if let Err(error) = node.expire_prepared_objects(picomq_common::now_ms()).await {
            tracing::debug!(%error, "expire prepared objects failed");
        }
    }
}

async fn clean_loop(
    cleaner: Arc<ObjectCleaner>,
    mut leadership: watch::Receiver<bool>,
    tick: Duration,
) {
    while let Some(leader) = picomq_common::watch::tick(&mut leadership, tick).await {
        if !leader {
            continue;
        }
        match cleaner.clean(MAX_DELETE_BATCH_COUNT).await {
            Err(error) => {
                tracing::warn!(%error, "object cleaner failed, destroyed marks retained")
            }
            Ok(_) => {
                let backlog = cleaner.node.views().load().state.mark_destroyed.len();
                if backlog > MAX_DELETE_BATCH_COUNT {
                    tracing::warn!(
                        backlog,
                        "gc backlog exceeds one clean batch; falling behind"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{MetadataCommand, MetadataResult, Proposer, Registration};
    use crate::sink::{CommandSink, LocalSink};
    use crate::view::ViewPublisher;
    use s3stream::MemoryObjectStorage;

    const NODE: i32 = 1;
    const EPOCH: i64 = 1;

    async fn registered_sink() -> (Arc<LocalSink>, MetadataNodeHandle, Arc<ViewPublisher>) {
        let (sink, views) = LocalSink::new();
        let sink = Arc::new(sink);
        let node = MetadataNodeHandle::register(
            sink.clone(),
            views.clone(),
            Registration {
                node_id: NODE,
                node_epoch: EPOCH,
                slots: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        (sink, node, views)
    }

    /// Commit `object_id` as a *stream object* of `stream_id`. The kind a
    /// later stream delete marks destroyed (the FIFO the cleaner drains).
    async fn commit_object(sink: &Arc<LocalSink>, stream_id: u64, object_id: u64) {
        sink.propose(MetadataCommand::PrepareObject {
            proposer: Proposer::new(NODE, EPOCH),

            count: 1,
            ttl_ms: 60_000,
            now_ms: 0,
        })
        .await
        .unwrap();
        sink.propose(MetadataCommand::CompactStreamObject {
            proposer: Proposer::new(NODE, EPOCH),

            request: s3stream::CompactStreamObjectRequest {
                object_id,
                object_size: 10,
                stream_id,
                stream_epoch: 1,
                start_offset: 0,
                end_offset: 0,
                source_object_ids: Vec::new(),
                operations: Vec::new(),
                attributes: 0,
            },
            now_ms: 0,
        })
        .await
        .unwrap();
    }

    /// Create+open a stream, write an object into it, delete the stream: the
    /// object lands in the destroyed FIFO with a deep-delete op.
    async fn destroyed_object_fixture(sink: &Arc<LocalSink>) -> u64 {
        let stream_id = match sink
            .propose(MetadataCommand::CreateStream {
                proposer: Proposer::new(NODE, EPOCH),
            })
            .await
            .unwrap()
            .result
        {
            MetadataResult::Id(id) => id,
            other => panic!("unexpected {other:?}"),
        };
        sink.propose(MetadataCommand::OpenStream {
            proposer: Proposer::new(NODE, EPOCH),

            stream_id,
            epoch: 1,
        })
        .await
        .unwrap();
        commit_object(sink, stream_id, 0).await;
        sink.propose(MetadataCommand::CloseStream {
            proposer: Proposer::new(NODE, EPOCH),

            stream_id,
            epoch: 1,
        })
        .await
        .unwrap();
        sink.propose(MetadataCommand::DeleteStream {
            proposer: Proposer::new(NODE, EPOCH),

            stream_id,
            epoch: 1,
        })
        .await
        .unwrap();
        0 // the committed object id
    }

    /// Clean deletes from storage AND drops the catalog marks.
    #[tokio::test]
    async fn clean_deletes_and_unmarks() {
        let (sink, node, views) = registered_sink().await;
        let object_id = destroyed_object_fixture(&sink).await;
        assert_eq!(views.load().state.peek_destroyed_objects(10).len(), 1);

        let storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
        let cleaner = ObjectCleaner::new(node.clone(), Some(storage));
        let cleaned = cleaner.clean(MAX_DELETE_BATCH_COUNT).await.unwrap();
        assert_eq!(cleaned, vec![object_id]);
        assert!(views.load().state.peek_destroyed_objects(10).is_empty());

        // Idempotent: nothing left to clean.
        assert!(
            cleaner
                .clean(MAX_DELETE_BATCH_COUNT)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn clean_without_storage_retains_deletable() {
        let (sink, node, views) = registered_sink().await;
        destroyed_object_fixture(&sink).await;

        let cleaner = ObjectCleaner::new(node.clone(), None);
        assert!(
            cleaner
                .clean(MAX_DELETE_BATCH_COUNT)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(views.load().state.peek_destroyed_objects(10).len(), 1);
    }

    /// `drive` follows a leadership watch: loops run only while `true`, pause on
    /// step-down, and exit when the watch closes.
    #[tokio::test]
    async fn drive_follows_leadership_watch() {
        let (sink, node, views) = registered_sink().await;
        sink.propose(MetadataCommand::PrepareObject {
            proposer: Proposer::new(NODE, EPOCH),

            count: 1,
            ttl_ms: 1,
            now_ms: 0,
        })
        .await
        .unwrap();

        let cleaner = Arc::new(ObjectCleaner::new(node.clone(), None));
        let lifecycle = Arc::new(MetadataLifecycle::new(
            node.clone(),
            cleaner,
            Duration::from_millis(5),
        ));
        let (tx, rx) = watch::channel(false);
        let driver = lifecycle.clone().drive(rx);

        // Not leader: nothing expires.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(views.load().state.prepared_objects_count(), 1);

        tx.send(true).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while views.load().state.prepared_objects_count() != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "expire loop never ran"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        // Step down: newly expired object is left untouched until re-elected.
        tx.send(false).unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        sink.propose(MetadataCommand::PrepareObject {
            proposer: Proposer::new(NODE, EPOCH),
            count: 1,
            ttl_ms: 1,
            now_ms: 0,
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(views.load().state.prepared_objects_count(), 1);

        drop(tx); // watch closed → driver stops the loops and exits
        driver.await.unwrap();
    }
}
