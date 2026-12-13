use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use picomq_metadata::{
    CommandSink, DurableConfig, DurableSink, MetadataNodeHandle, Registration, Store,
};
use picomq_sql::SqlStore;
use s3stream::{
    AppendContext, Config, FetchContext, MemoryObjectStorage, ObjectStorageTrait, ObjectWalConfig,
    ObjectWalService, RecordBatch, S3StreamBuilder, S3StreamEngine, ShardEpoch, Stream,
};

const SHARD: u64 = 3;
const STREAM: u64 = 42;

async fn node(
    path: &Path,
    objects: &Arc<dyn ObjectStorageTrait>,
    node_id: i32,
) -> (MetadataNodeHandle, S3StreamEngine, Arc<SqlStore>) {
    let store = Arc::new(SqlStore::sqlite(path).await.unwrap());
    let config = DurableConfig {
        poll_interval: Duration::from_millis(1),
        ..DurableConfig::default()
    };
    let (sink, lookup) = DurableSink::open(store.clone(), config).await.unwrap();
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let registration = Registration {
        node_id: Some(node_id),
        node_epoch: 1,
        http_address: format!("http://node-{node_id}:9090"),
        slots: 1,
        ..Default::default()
    };
    let handle = MetadataNodeHandle::register(sink, lookup, registration)
        .await
        .unwrap();

    let mut wal_config = ObjectWalConfig::defaults();
    wal_config.cluster_id = "sql-e2e".into();
    wal_config.batch_interval = std::time::Duration::from_millis(5);
    wal_config.node_id = u32::try_from(node_id).unwrap();
    wal_config.epoch = handle.node_epoch();
    let wal_storage: Arc<dyn ObjectStorageTrait> =
        Arc::new(MemoryObjectStorage::new(i16::try_from(node_id).unwrap()));
    let engine = S3StreamBuilder::new(Config {
        compaction_interval_ms: 0,
        ..Config::default()
    })
    .object_storage(objects.clone())
    .write_ahead_log(Arc::new(ObjectWalService::new(wal_storage, wal_config)))
    .manifest(Arc::new(handle.manifest()))
    .build()
    .await
    .unwrap();
    (handle, engine, store)
}

async fn append(stream: &Arc<dyn Stream>, count: u8) {
    for _ in 0..count {
        let byte = u8::try_from(stream.next_offset()).unwrap();
        let batch = RecordBatch::new(1, 0, Bytes::from(vec![byte; 128]));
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
async fn a_shard_kept_in_sql_moves_between_nodes_and_is_compacted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    let objects: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));

    let (first, engine, _) = node(&path, &objects, 1).await;
    let mut epoch = first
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
    for _ in 0..4 {
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 5).await;
        client.release(&[SHARD]).await.unwrap();
        let released = first.assign_shard(SHARD, None, epoch).await.unwrap();
        epoch = first
            .assign_shard(SHARD, Some(first.node_id()), released)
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
    let stream = client.stream(SHARD, STREAM).await.unwrap();
    assert_eq!(stream.trim(6).await.unwrap(), 6);
    client.release(&[SHARD]).await.unwrap();
    let released = first.assign_shard(SHARD, None, epoch).await.unwrap();

    let (second, other, store) = node(&path, &objects, 2).await;
    assert_eq!(store.counts().await.unwrap().objects, 4);
    let manifest = store.manifest(&[SHARD]).await.unwrap().remove(0);
    assert_eq!(manifest.trims, [(STREAM, 6)]);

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
    assert_eq!(stream.next_offset(), 20);
    assert_eq!(stream.start_offset().await.unwrap(), 6);
    assert_eq!(offsets(&stream, 6).await, (6..20).collect::<Vec<_>>());

    assert_eq!(other.compact().await, 1);
    let counts = store.counts().await.unwrap();
    assert_eq!((counts.objects, counts.destroyed), (1, 4));
    assert_eq!(other.sweep(now_ms(), 100).await.unwrap(), 4);
    assert_eq!(store.counts().await.unwrap().destroyed, 0);
    assert_eq!(offsets(&stream, 6).await, (6..20).collect::<Vec<_>>());
    append(&stream, 2).await;
    assert_eq!(stream.next_offset(), 22);

    engine.shutdown().await;
    other.shutdown().await;
}
