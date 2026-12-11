use std::sync::Arc;

use bytes::Bytes;
use picomq_metadata::{MemoryStore, MetadataNodeHandle, Registration};
use s3stream::{
    AppendContext, Config, FetchContext, MemoryObjectStorage, ObjectStorageTrait, ObjectWalConfig,
    ObjectWalService, RecordBatch, S3StreamBuilder, S3StreamEngine, ShardEpoch, Stream,
};

const SHARD: u64 = 3;
const STREAM: u64 = 42;

struct Cluster {
    store: Arc<MemoryStore>,
    objects: Arc<dyn ObjectStorageTrait>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            store: Arc::new(MemoryStore::new()),
            objects: Arc::new(MemoryObjectStorage::new(0)),
        }
    }

    async fn node(&self, node_id: i32) -> (MetadataNodeHandle, S3StreamEngine) {
        let (sink, lookup) = self.store.sink().await;
        let registration = Registration {
            node_id: Some(node_id),
            node_epoch: 1,
            http_address: format!("http://node-{node_id}:9090"),
            slots: 1,
            ..Default::default()
        };
        let handle = MetadataNodeHandle::register(Arc::new(sink), lookup, registration)
            .await
            .unwrap();

        let mut wal_config = ObjectWalConfig::defaults();
        wal_config.cluster_id = "metadata-e2e".into();
        wal_config.batch_interval = std::time::Duration::from_millis(5);
        wal_config.node_id = u32::try_from(node_id).unwrap();
        wal_config.epoch = handle.node_epoch();
        let wal_storage: Arc<dyn ObjectStorageTrait> =
            Arc::new(MemoryObjectStorage::new(i16::try_from(node_id).unwrap()));
        let engine = S3StreamBuilder::new(Config {
            compaction_interval_ms: 0,
            ..Config::default()
        })
        .object_storage(self.objects.clone())
        .write_ahead_log(Arc::new(ObjectWalService::new(wal_storage, wal_config)))
        .manifest(Arc::new(handle.manifest()))
        .build()
        .await
        .unwrap();
        (handle, engine)
    }
}

async fn append(stream: &Arc<dyn Stream>, count: u8) {
    for _ in 0..count {
        let byte = u8::try_from(stream.next_offset()).unwrap();
        let batch = RecordBatch::new(1, 0, Bytes::from(vec![byte; 64]));
        stream
            .append(AppendContext::default(), batch)
            .await
            .unwrap();
    }
}

async fn offsets(stream: &Arc<dyn Stream>, from: u64) -> Vec<u64> {
    let end = stream.confirm_offset();
    let fetched = stream
        .fetch(FetchContext::default(), from, end, usize::MAX)
        .await
        .unwrap();
    fetched.records.iter().map(|r| r.base_offset).collect()
}

fn now_ms() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.map_or(0, |since| since.as_millis() as i64)
}

#[tokio::test]
async fn a_shard_served_from_the_metadata_store_moves_between_nodes() {
    let cluster = Cluster::new();
    let (first, engine) = cluster.node(1).await;
    let epoch = first
        .assign_shard(SHARD, Some(first.node_id()), 0)
        .await
        .unwrap();
    let client = engine.stream_client();
    client
        .adopt(&[ShardEpoch {
            shard_id: SHARD,
            epoch,
        }])
        .await
        .unwrap();
    client.recover().await.unwrap();

    let stream = client.stream(SHARD, STREAM).await.unwrap();
    append(&stream, 10).await;
    assert_eq!(offsets(&stream, 0).await, (0..10).collect::<Vec<_>>());
    assert_eq!(stream.trim(4).await.unwrap(), 4);

    client.release(&[SHARD]).await.unwrap();
    let released = first.assign_shard(SHARD, None, epoch).await.unwrap();
    assert_eq!(first.lookup().counts().await.unwrap().objects, 1);

    let (second, other) = cluster.node(2).await;
    let taken = second
        .assign_shard(SHARD, Some(second.node_id()), released)
        .await
        .unwrap();
    let client = other.stream_client();
    client
        .adopt(&[ShardEpoch {
            shard_id: SHARD,
            epoch: taken,
        }])
        .await
        .unwrap();
    let stream = client.stream(SHARD, STREAM).await.unwrap();
    assert_eq!(stream.next_offset(), 10);
    assert_eq!(stream.start_offset().await.unwrap(), 4);
    assert_eq!(offsets(&stream, 4).await, (4..10).collect::<Vec<_>>());
    append(&stream, 3).await;
    assert_eq!(stream.next_offset(), 13);

    engine.shutdown().await;
    other.shutdown().await;
}

#[tokio::test]
async fn a_node_that_lost_its_shard_cannot_commit_to_it() {
    let cluster = Cluster::new();
    let (first, engine) = cluster.node(1).await;
    let epoch = first
        .assign_shard(SHARD, Some(first.node_id()), 0)
        .await
        .unwrap();
    let client = engine.stream_client();
    client
        .adopt(&[ShardEpoch {
            shard_id: SHARD,
            epoch,
        }])
        .await
        .unwrap();
    let stream = client.stream(SHARD, STREAM).await.unwrap();
    append(&stream, 3).await;

    let released = first.assign_shard(SHARD, None, epoch).await.unwrap();
    let (second, other) = cluster.node(2).await;
    second
        .assign_shard(SHARD, Some(second.node_id()), released)
        .await
        .unwrap();

    let refused = client.release(&[SHARD]).await.unwrap_err();
    assert!(refused.to_string().contains("fenced"), "{refused}");
    assert_eq!(second.lookup().counts().await.unwrap().objects, 0);
    other.shutdown().await;
}

#[tokio::test]
async fn compaction_and_the_sweep_run_through_the_metadata_store() {
    let cluster = Cluster::new();
    let (node, engine) = cluster.node(1).await;
    let mut epoch = node
        .assign_shard(SHARD, Some(node.node_id()), 0)
        .await
        .unwrap();
    let client = engine.stream_client();
    client
        .adopt(&[ShardEpoch {
            shard_id: SHARD,
            epoch,
        }])
        .await
        .unwrap();
    for _ in 0..4 {
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 5).await;
        client.release(&[SHARD]).await.unwrap();
        let released = node.assign_shard(SHARD, None, epoch).await.unwrap();
        epoch = node
            .assign_shard(SHARD, Some(node.node_id()), released)
            .await
            .unwrap();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch,
            }])
            .await
            .unwrap();
    }
    assert_eq!(node.lookup().counts().await.unwrap().objects, 4);

    assert_eq!(engine.compact().await, 1);
    let counts = node.lookup().counts().await.unwrap();
    assert_eq!((counts.objects, counts.destroyed), (1, 4));
    assert_eq!(engine.sweep(now_ms(), 100).await.unwrap(), 4);
    assert_eq!(node.lookup().counts().await.unwrap().destroyed, 0);

    let stream = client.stream(SHARD, STREAM).await.unwrap();
    assert_eq!(offsets(&stream, 0).await, (0..20).collect::<Vec<_>>());
    engine.shutdown().await;
}
