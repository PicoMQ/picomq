use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use picomq_core::record::{LogRecord, batch_header, encode_batch};
use picomq_core::topic::{MAX_NEW_PARTITIONS, Retention, Topic, TopicId, TopicState};
use picomq_metadata::sink::Proposed;
use picomq_metadata::{
    CatalogKey, CatalogRow, CommandSink, DurableSink, Lookup, MemoryStore, MetadataCommand,
    MetadataError,
};
use picomq_server::ownership::OwnershipService as _;
use picomq_server::retention::TopicRetention;
use picomq_server::wal::ObjectWal;
use picomq_server::{
    AppendBatchResult, AppendCommand, CreateCommand, ErrorKind, Location, Log, NodeConfig,
    NodeState, OffsetToken, PicoNode, ServiceError, Shards, Topics, WritePathMode, partition_log,
};
use s3stream::{
    MemoryObjectStorage, ObjectStorageTrait, Retention as StreamRetention, RetentionPolicy as _,
};

async fn start_node(node_id: i32, sink: Arc<dyn CommandSink>, lookup: Arc<Lookup>) -> PicoNode {
    start_engine(node_id, sink, lookup, s3stream::Config::default()).await
}

async fn node_on(store: &Arc<MemoryStore>, node_id: i32) -> PicoNode {
    let (sink, lookup) = store.sink().await;
    start_node(node_id, Arc::new(sink), lookup).await
}

async fn start_engine(
    node_id: i32,
    sink: Arc<dyn CommandSink>,
    lookup: Arc<Lookup>,
    engine: s3stream::Config,
) -> PicoNode {
    let object_storage: Arc<dyn ObjectStorageTrait> =
        Arc::new(MemoryObjectStorage::new((node_id * 2) as i16));
    let wal_storage: Arc<dyn ObjectStorageTrait> =
        Arc::new(MemoryObjectStorage::new((node_id * 2 + 1) as i16));
    let config = NodeConfig {
        node_id: Some(node_id),
        node_epoch: 1,
        http_address: format!("http://127.0.0.1:{}", 4000 + node_id),
        heartbeat_interval: Duration::from_millis(100),
        engine,
        ..Default::default()
    };
    let wal = ObjectWal::new(&config.cluster_id, &config.engine.wal_config, wal_storage);
    PicoNode::start(config, sink, lookup, object_storage, Arc::new(wal))
        .await
        .unwrap()
}

async fn local_node() -> PicoNode {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    start_node(1, Arc::new(sink), lookup).await
}

fn create(name: &str, content_type: &str) -> CreateCommand {
    CreateCommand::new(name, content_type)
}

fn create_on(name: &str, node_id: i32) -> CreateCommand {
    CreateCommand {
        owners: vec![node_id],
        ..create(name, "text/plain")
    }
}

fn append(values: &[&[u8]], content_type: &str) -> AppendCommand {
    AppendCommand {
        records: values
            .iter()
            .map(|v| LogRecord::value(Bytes::copy_from_slice(v)))
            .collect(),
        content_type: Some(content_type.into()),
        ..Default::default()
    }
}

async fn log_of(topics: &Topics, name: &str) -> Log {
    let topic = topics.get(name).await.unwrap().unwrap();
    partition_log(&topic, 0).unwrap()
}

#[tokio::test]
async fn create_append_read_close_via_topics() {
    let node = local_node().await;
    let topics = node.topics();

    let created = topics
        .create(create("/streams/demo", "text/plain"))
        .await
        .unwrap();
    assert!(created.created);

    let appended = topics
        .append("/streams/demo", 0, append(&[b"hello"], "text/plain"))
        .await
        .unwrap();
    assert!(appended.applied);
    assert!(!appended.closed);

    let batch = topics
        .read("/streams/demo", 0, OffsetToken::beginning(), 1024, 0)
        .await
        .unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(
        batch.records[0].record.value.as_deref(),
        Some(&b"hello"[..])
    );
    assert!(batch.up_to_date);

    let closed = topics.close("/streams/demo").await.unwrap();
    assert!(closed.next_offset.record_offset() >= 1);
    let closed = topics.get("/streams/demo").await.unwrap().unwrap();
    assert!(closed.closed);

    topics
        .create(create("/streams/batch", "application/octet-stream"))
        .await
        .unwrap();
    let appended = topics
        .append(
            "/streams/batch",
            0,
            append(&[b"a", b"bb", b"ccc"], "application/octet-stream"),
        )
        .await
        .unwrap();
    assert!(appended.applied);
    assert_eq!(appended.next_offset.record_offset(), 3);

    let all = topics
        .read("/streams/batch", 0, OffsetToken::beginning(), 1024, 0)
        .await
        .unwrap();
    let values: Vec<&[u8]> = all
        .records
        .iter()
        .map(|r| r.record.value.as_deref().unwrap())
        .collect();
    assert_eq!(values, [b"a".as_slice(), b"bb", b"ccc"]);
    let offsets: Vec<u64> = all.records.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [0, 1, 2]);
    assert!(all.up_to_date);

    let tail = topics
        .read(
            "/streams/batch",
            0,
            OffsetToken::of_record_offset(1),
            1024,
            0,
        )
        .await
        .unwrap();
    assert_eq!(tail.records.len(), 2);
    assert_eq!(tail.records[0].record.value.as_deref(), Some(&b"bb"[..]));

    let limited = topics
        .read("/streams/batch", 0, OffsetToken::beginning(), 1024, 2)
        .await
        .unwrap();
    assert_eq!(limited.records.len(), 2);
    assert_eq!(limited.next_offset.record_offset(), 2);
    assert!(!limited.up_to_date);

    let effective = topics.trim("/streams/batch", 0, 2).await.unwrap();
    assert!(effective <= 2, "effective trim {effective}");
    let topic = topics.get("/streams/batch").await.unwrap().unwrap();
    let offsets = topics.live_offsets(&topic, 0).await.unwrap();
    assert_eq!(offsets.start_offset.record_offset(), effective);

    let trimmed = topics
        .read(
            "/streams/batch",
            0,
            OffsetToken::of_record_offset(2),
            1024,
            0,
        )
        .await
        .unwrap();
    assert_eq!(trimmed.records.len(), 1);
    assert_eq!(
        trimmed.records[0].record.value.as_deref(),
        Some(&b"ccc"[..])
    );

    node.close().await;
}

#[tokio::test]
async fn concurrent_producers_on_one_topic_pipeline() {
    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/streams/hot", "application/octet-stream"))
        .await
        .unwrap();

    let mut tasks = tokio::task::JoinSet::new();
    for producer in 0..8u8 {
        let topics = Arc::clone(&topics);
        tasks.spawn(async move {
            for record in 0..16u8 {
                topics
                    .append(
                        "/streams/hot",
                        0,
                        append(&[&[producer, record]], "application/octet-stream"),
                    )
                    .await
                    .unwrap();
            }
        });
    }
    while let Some(joined) = tasks.join_next().await {
        joined.unwrap();
    }

    let all = topics
        .read("/streams/hot", 0, OffsetToken::beginning(), 1 << 20, 0)
        .await
        .unwrap();
    assert_eq!(all.records.len(), 128);
    assert!(all.up_to_date);
    for (i, record) in all.records.iter().enumerate() {
        assert_eq!(record.offset, i as u64, "offsets dense");
    }
    for producer in 0..8u8 {
        let seen: Vec<u8> = all
            .records
            .iter()
            .filter(|r| r.record.value.as_ref().unwrap()[0] == producer)
            .map(|r| r.record.value.as_ref().unwrap()[1])
            .collect();
        assert_eq!(
            seen,
            (0..16u8).collect::<Vec<_>>(),
            "producer {producer} order"
        );
    }

    node.close().await;
}

#[tokio::test]
async fn list_and_match_seq_via_topics() {
    let node = local_node().await;
    let topics = node.topics();

    for name in ["/list/a", "/list/b", "/list/c", "/other/x"] {
        topics.create(create(name, "text/plain")).await.unwrap();
    }

    let names = |page: &picomq_server::Page<String, picomq_core::topic::Topic>| -> Vec<String> {
        page.items
            .iter()
            .map(|(_, topic)| topic.name.spelling().to_owned())
            .collect()
    };

    let all = topics.list("/list/", None, 100, |_| true).await.unwrap();
    assert_eq!(names(&all), ["/list/a", "/list/b", "/list/c"]);
    assert_eq!(all.next, None);

    let page = topics.list("/list/", None, 2, |_| true).await.unwrap();
    assert_eq!(names(&page), ["/list/a", "/list/b"]);
    assert_eq!(page.next.as_deref(), Some("list.b"));

    let rest = topics
        .list("/list/", page.next.as_deref(), 100, |_| true)
        .await
        .unwrap();
    assert_eq!(names(&rest), ["/list/c"]);
    assert_eq!(rest.next, None);

    let at = |payload: &'static [u8], match_seq: u64| AppendCommand {
        match_seq: Some(match_seq),
        ..append(&[payload], "text/plain")
    };
    let first = topics.append("/list/a", 0, at(b"one", 0)).await.unwrap();
    assert!(first.applied);
    assert_eq!(first.next_offset.record_offset(), 1);

    let conflict = topics
        .append("/list/a", 0, at(b"stale", 0))
        .await
        .unwrap_err();
    assert_eq!(conflict.kind, ErrorKind::MatchFailed);
    assert_eq!(conflict.next_offset.unwrap().record_offset(), 1);

    assert!(
        topics
            .append("/list/a", 0, at(b"two", 1))
            .await
            .unwrap()
            .applied
    );

    node.close().await;
}

#[tokio::test]
async fn core_flow_on_sql_sink() {
    use picomq_metadata::{DurableConfig, DurableSink, Store};
    use picomq_sql::SqlStore;

    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn Store> =
        Arc::new(SqlStore::sqlite(&dir.path().join("meta.db")).await.unwrap());
    let (sink, lookup) = DurableSink::open(
        store,
        DurableConfig {
            poll_interval: Duration::from_millis(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let node = start_node(1, Arc::new(sink), lookup).await;
    let topics = node.topics();

    topics
        .create(create("/sql/demo", "application/json"))
        .await
        .unwrap();
    let appended = topics
        .append(
            "/sql/demo",
            0,
            append(&[br#"{"a":1}"#, br#"{"b":2}"#], "application/json"),
        )
        .await
        .unwrap();
    assert_eq!(appended.next_offset.record_offset(), 2);

    let read = topics
        .read("/sql/demo", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    assert_eq!(read.records.len(), 2);
    assert_eq!(
        read.records[0].record.value.as_deref(),
        Some(&br#"{"a":1}"#[..])
    );
    assert_eq!(
        read.records[1].record.value.as_deref(),
        Some(&br#"{"b":2}"#[..])
    );

    assert!(topics.delete("/sql/demo").await.unwrap());
    assert!(topics.get("/sql/demo").await.unwrap().is_none());
    assert!(!topics.delete("/sql/demo").await.unwrap());

    node.close().await;
}

#[tokio::test]
async fn wait_appended_long_poll() {
    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/poll/a", "text/plain"))
        .await
        .unwrap();

    let waiter = topics.clone();
    let parked = tokio::spawn(async move {
        waiter
            .wait_appended(
                "/poll/a",
                0,
                OffsetToken::beginning(),
                Duration::from_secs(10),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!parked.is_finished());

    topics
        .append("/poll/a", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    assert!(parked.await.unwrap().unwrap());

    let ready = topics
        .wait_appended(
            "/poll/a",
            0,
            OffsetToken::beginning(),
            Duration::from_millis(1),
        )
        .await
        .unwrap();
    assert!(ready);

    let unknown = topics
        .wait_appended(
            "/poll/none",
            0,
            OffsetToken::beginning(),
            Duration::from_millis(1),
        )
        .await
        .unwrap();
    assert!(!unknown);

    topics.close("/poll/a").await.unwrap();
    let closed = topics
        .wait_appended(
            "/poll/a",
            0,
            OffsetToken::of_record_offset(99),
            Duration::from_millis(1),
        )
        .await
        .unwrap();
    assert!(closed);

    node.close().await;
}

#[tokio::test]
async fn producer_idempotency_and_closed_replay() {
    use picomq_server::types::Producer;

    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/prod/a", "text/plain"))
        .await
        .unwrap();

    let with_producer = |payload: &'static [u8], epoch: u64, seq: u64| AppendCommand {
        producer: Some(Producer::new("p1", epoch, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };

    assert!(
        topics
            .append("/prod/a", 0, with_producer(b"one", 1, 0))
            .await
            .unwrap()
            .applied
    );
    let dup = topics
        .append("/prod/a", 0, with_producer(b"one", 1, 0))
        .await
        .unwrap();
    assert!(!dup.applied);
    assert_eq!(dup.producer_seq, Some(0));

    let gap = topics
        .append("/prod/a", 0, with_producer(b"three", 1, 2))
        .await
        .unwrap_err();
    assert_eq!(gap.kind, ErrorKind::SequenceGap);
    assert_eq!((gap.expected_seq, gap.received_seq), (Some(1), Some(2)));

    assert!(
        topics
            .append("/prod/a", 0, with_producer(b"two", 2, 0))
            .await
            .unwrap()
            .applied
    );
    let stale = topics
        .append("/prod/a", 0, with_producer(b"nope", 1, 1))
        .await
        .unwrap_err();
    assert_eq!(stale.kind, ErrorKind::Fenced);
    assert_eq!(stale.producer_epoch, Some(2));

    let close = AppendCommand {
        close_after: true,
        producer: Some(Producer::new("p1", 2, 1).unwrap()),
        ..append(&[b"last"], "text/plain")
    };
    assert!(
        topics
            .append("/prod/a", 0, close.clone())
            .await
            .unwrap()
            .closed
    );
    let replay = topics.append("/prod/a", 0, close).await.unwrap();
    assert!(replay.closed);
    assert!(!replay.applied);

    let other = AppendCommand {
        producer: Some(Producer::new("p2", 0, 0).unwrap()),
        ..append(&[b"x"], "text/plain")
    };
    let err = topics.append("/prod/a", 0, other).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Closed);
    assert!(err.closed);

    node.close().await;
}

#[tokio::test]
async fn ownership_routes_to_open_owner() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let node1 = start_node(1, sink.clone(), lookup.clone()).await;
    let node2 = start_node(2, sink.clone(), lookup.clone()).await;

    let absent = picomq_server::Partition::new(picomq_core::topic::TopicId([7u8; 16]), 0);
    let unknown = node1
        .ownership()
        .owner_of(&Log::Partition(absent))
        .await
        .unwrap();
    assert!(unknown.local());
    assert_eq!(unknown.stream_id, None);

    node1.topics().create(create_on("/own/a", 1)).await.unwrap();
    let log = log_of(&node1.topics(), "/own/a").await;

    let placed = node2.ownership().owner_of(&log).await.unwrap();
    assert!(!placed.local());
    assert_eq!(placed.node_id(), Some(1));

    node1
        .topics()
        .append("/own/a", 0, append(&[b"opened"], "text/plain"))
        .await
        .unwrap();
    let local = node1.ownership().owner_of(&log).await.unwrap();
    assert!(local.local());

    let remote = node2.ownership().owner_of(&log).await.unwrap();
    assert!(!remote.local());
    assert_eq!(remote.node_id(), Some(1));
    assert_eq!(remote.epoch, local.epoch);
    assert_eq!(
        remote.location,
        Location::Remote {
            node_id: 1,
            address: Some("http://127.0.0.1:4001".to_owned()),
        }
    );

    node1.close().await;
    let released = node2.ownership().owner_of(&log).await.unwrap();
    assert!(released.local());
    assert!(released.stream_id.is_some());

    node2.close().await;
}

async fn start_shared_node(
    node_id: i32,
    node_epoch: u64,
    sink: Arc<dyn CommandSink>,
    lookup: Arc<Lookup>,
    object_storage: Arc<dyn ObjectStorageTrait>,
    wal_storage: Arc<dyn ObjectStorageTrait>,
) -> PicoNode {
    let config = NodeConfig {
        node_id: Some(node_id),
        node_epoch,
        http_address: format!("http://127.0.0.1:{}", 4000 + node_id),
        ..Default::default()
    };
    let wal = ObjectWal::new(&config.cluster_id, &config.engine.wal_config, wal_storage);
    PicoNode::start(config, sink, lookup, object_storage, Arc::new(wal))
        .await
        .unwrap()
}

async fn owner_node(node: &PicoNode, log: &Log) -> Option<i32> {
    Shards::owner(&node.lookup().local(), shard_of(node, log).await)
}

async fn shard_of(node: &PicoNode, log: &Log) -> u64 {
    let log_stream = node.service().log_stream(log).await.unwrap().unwrap();
    log_stream.shard_id
}

async fn wait_until(what: &str, mut satisfied: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !satisfied().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_transfer_moves_the_logs_shard_to_the_target_node() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node1 = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;

    node1
        .topics()
        .create(create_on("/xfer/a", 1))
        .await
        .unwrap();
    node1
        .topics()
        .append("/xfer/a", 0, append(&[b"before"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node1.topics(), "/xfer/a").await;
    let topic = node1.topics().get("/xfer/a").await.unwrap().unwrap();
    let before = node1.topics().watermarks(&topic, 0).await.unwrap().epoch;

    let racer = {
        let topics = node1.topics();
        tokio::spawn(async move {
            let mut applied = 0u64;
            for i in 0..20u8 {
                match topics
                    .append("/xfer/a", 0, append(&[&[i]], "text/plain"))
                    .await
                {
                    Ok(_) => applied += 1,
                    Err(e) => {
                        assert_eq!(e.kind, ErrorKind::Transferring, "{e:?}");
                        break;
                    }
                }
            }
            applied
        })
    };
    assert_eq!(node1.transfer(&log, 2).await.unwrap().node_id, Some(2));
    let raced = racer.await.unwrap();

    let version = node1.lookup().local().version();
    node2.lookup().wait(version).await;
    let owner = node1.ownership().owner_of(&log).await.unwrap();
    assert!(!owner.local());
    assert_eq!(owner.node_id(), Some(2));
    assert!(node2.ownership().owner_of(&log).await.unwrap().local());
    let refused = node1
        .topics()
        .append("/xfer/a", 0, append(&[b"late"], "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(refused.kind, ErrorKind::Transferring);

    let appended = node2
        .topics()
        .append("/xfer/a", 0, append(&[b"after"], "text/plain"))
        .await
        .unwrap();
    assert!(appended.applied);
    let all = node2
        .topics()
        .read("/xfer/a", 0, OffsetToken::beginning(), 1 << 20, 0)
        .await
        .unwrap();
    assert_eq!(all.records.len() as u64, 2 + raced);
    assert_eq!(all.records[0].record.value.as_deref(), Some(&b"before"[..]));
    assert_eq!(
        all.records.last().unwrap().record.value.as_deref(),
        Some(&b"after"[..])
    );

    let after = node2.topics().watermarks(&topic, 0).await.unwrap().epoch;
    assert!(after > before, "epoch {before} -> {after}");

    let unknown = node2.transfer(&log, 99).await.unwrap_err();
    assert_eq!(unknown.kind, ErrorKind::BadRequest);

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn topics_survive_restart() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));

    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    node.topics()
        .create(create("/durable/a", "text/plain"))
        .await
        .unwrap();
    node.topics()
        .append("/durable/a", 0, append(&[b"kept"], "text/plain"))
        .await
        .unwrap();
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;

    let topic = node.topics().get("/durable/a").await.unwrap().unwrap();
    let offsets = node.topics().live_offsets(&topic, 0).await.unwrap();
    assert_eq!(offsets.next_offset.record_offset(), 1);
    let read = node
        .topics()
        .read("/durable/a", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    assert_eq!(read.records.len(), 1);
    assert_eq!(read.records[0].record.value.as_deref(), Some(&b"kept"[..]));

    node.close().await;
}

fn kafka_batch(producer: Option<(i64, i16, i32)>, values: &[&[u8]]) -> Bytes {
    let records: Vec<LogRecord> = values
        .iter()
        .map(|v| LogRecord::value(Bytes::copy_from_slice(v)))
        .collect();
    let mut batch = encode_batch(0, -1, 1, None, &records).to_vec();
    if let Some((id, epoch, base_seq)) = producer {
        batch[43..51].copy_from_slice(&id.to_be_bytes());
        batch[51..53].copy_from_slice(&epoch.to_be_bytes());
        batch[53..57].copy_from_slice(&base_seq.to_be_bytes());
        let crc = crc32c::crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());
    }
    Bytes::from(batch)
}

async fn produce(
    topics: &Topics,
    name: &str,
    payload: Bytes,
) -> Result<AppendBatchResult, ServiceError> {
    let topic = topics.get(name).await.unwrap().unwrap();
    let submitted = topics.submit_batch(&topic, 0, payload).await?;
    topics.finish_batch(submitted).await
}

async fn slow_wal_node() -> PicoNode {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let engine = s3stream::Config {
        wal_config: "1@s3://wal?batchInterval=1500".to_owned(),
        ..Default::default()
    };
    start_engine(1, Arc::new(sink), lookup, engine).await
}

#[tokio::test]
async fn a_kafka_retry_of_an_append_in_flight_is_answered_once_it_is_durable() {
    let node = slow_wal_node().await;
    let topics = node.topics();
    topics
        .create(create("/topics/inflight", "application/octet-stream"))
        .await
        .unwrap();
    let batch = kafka_batch(Some((42, 0, 0)), &[b"a", b"b"]);

    let first = tokio::spawn({
        let topics = topics.clone();
        let batch = batch.clone();
        async move { produce(&topics, "/topics/inflight", batch).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut retry = std::pin::pin!(produce(&topics, "/topics/inflight", batch));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut retry).await;
    assert!(
        early.is_err(),
        "answered before the first attempt was durable"
    );

    let first = first.await.unwrap().unwrap();
    let retry = retry.await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.base_offset, first.base_offset);

    node.close().await;
}

#[tokio::test]
async fn a_producer_the_log_has_no_state_for_continues_at_its_sequence() {
    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/topics/unknown", "application/octet-stream"))
        .await
        .unwrap();
    let send = |seq: i32| kafka_batch(Some((42, 0, seq)), &[b"v"]);

    let first = produce(&topics, "/topics/unknown", send(5)).await.unwrap();
    let again = produce(&topics, "/topics/unknown", send(5)).await.unwrap();
    let next = produce(&topics, "/topics/unknown", send(6)).await.unwrap();
    let gap = produce(&topics, "/topics/unknown", send(9)).await;

    assert_eq!((first.base_offset, first.duplicate), (0, false));
    assert_eq!((again.base_offset, again.duplicate), (0, true));
    assert_eq!(next.base_offset, 1);
    assert_eq!(gap.unwrap_err().kind, ErrorKind::SequenceGap);

    node.close().await;
}

#[tokio::test]
async fn a_producers_first_batch_is_taken_while_another_append_is_in_flight() {
    let node = slow_wal_node().await;
    let topics = node.topics();
    topics
        .create(create("/topics/behind", "application/octet-stream"))
        .await
        .unwrap();

    let plain = tokio::spawn({
        let topics = topics.clone();
        let batch = kafka_batch(None, &[b"a"]);
        async move { produce(&topics, "/topics/behind", batch).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let idempotent = produce(
        &topics,
        "/topics/behind",
        kafka_batch(Some((42, 0, 0)), &[b"b"]),
    )
    .await;

    assert_eq!(plain.await.unwrap().unwrap().base_offset, 0);
    assert_eq!(idempotent.unwrap().base_offset, 1);

    node.close().await;
}

#[tokio::test]
async fn a_log_dropped_from_memory_with_an_append_in_flight_is_read_once_that_is_durable() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let config = NodeConfig {
        node_id: Some(1),
        node_epoch: 1,
        log_memory_bytes: 0,
        engine: s3stream::Config {
            wal_config: "1@s3://wal?batchInterval=1500".to_owned(),
            ..Default::default()
        },
        ..Default::default()
    };
    let wal = ObjectWal::new(
        &config.cluster_id,
        &config.engine.wal_config,
        Arc::new(MemoryObjectStorage::new(1)),
    );
    let node = PicoNode::start(
        config,
        Arc::new(sink),
        lookup,
        Arc::new(MemoryObjectStorage::new(0)),
        Arc::new(wal),
    )
    .await
    .unwrap();
    let topics = node.topics();
    for name in ["/topics/left", "/topics/other"] {
        topics
            .create(create(name, "application/octet-stream"))
            .await
            .unwrap();
    }
    let abandon = |name: &'static str| {
        let topics = topics.clone();
        async move {
            let topic = topics.get(name).await.unwrap().unwrap();
            let batch = kafka_batch(None, &[b"a"]);
            drop(topics.submit_batch(&topic, 0, batch).await.unwrap());
        }
    };

    abandon("/topics/left").await;
    abandon("/topics/other").await;
    let idempotent = produce(
        &topics,
        "/topics/left",
        kafka_batch(Some((42, 0, 0)), &[b"b"]),
    )
    .await;

    assert_eq!(idempotent.unwrap().base_offset, 1);

    node.close().await;
}

#[tokio::test]
async fn an_http_retry_of_an_append_in_flight_is_answered_once_it_is_durable() {
    use picomq_server::types::Producer;

    let node = slow_wal_node().await;
    let topics = node.topics();
    topics
        .create(create("/inflight", "text/plain"))
        .await
        .unwrap();
    let send = || AppendCommand {
        producer: Some(Producer::new("p", 1, 0).unwrap()),
        ..append(&[b"x"], "text/plain")
    };

    let first = tokio::spawn({
        let topics = topics.clone();
        let command = send();
        async move { topics.append("/inflight", 0, command).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut retry = std::pin::pin!(topics.append("/inflight", 0, send()));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut retry).await;
    assert!(
        early.is_err(),
        "answered before the first attempt was durable"
    );

    assert!(first.await.unwrap().unwrap().applied);
    assert!(!retry.await.unwrap().applied);

    node.close().await;
}

#[tokio::test]
async fn kafka_producer_state_is_read_from_the_checkpoint_past_a_boundary() {
    use picomq_server::producers::CHECKPOINT_INTERVAL;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let batch = |id: i64, seq: i32, count: usize| {
        let values: Vec<&[u8]> = vec![b"v"; count];
        kafka_batch(Some((id, 0, seq)), &values)
    };
    let interval = CHECKPOINT_INTERVAL as usize;

    node.topics()
        .create(create("/topics/checked", "application/octet-stream"))
        .await
        .unwrap();
    let topics = node.topics();
    produce(&topics, "/topics/checked", batch(7, 0, 2))
        .await
        .unwrap();
    let crossing = produce(&topics, "/topics/checked", batch(42, 0, interval))
        .await
        .unwrap();
    assert_eq!(crossing.base_offset, 2);
    let after = produce(&topics, "/topics/checked", batch(42, interval as i32, 1))
        .await
        .unwrap();
    assert_eq!(after.base_offset, CHECKPOINT_INTERVAL + 2);
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let topics = node.topics();
    let early = produce(&topics, "/topics/checked", batch(7, 0, 2))
        .await
        .unwrap();
    assert!(early.duplicate, "known from the checkpoint alone");
    assert_eq!(early.base_offset, 0);
    let late = produce(&topics, "/topics/checked", batch(42, interval as i32, 1))
        .await
        .unwrap();
    assert!(late.duplicate);

    let log = log_of(&topics, "/topics/checked").await;
    let read = node
        .service()
        .read_batches(&log, 0, usize::MAX)
        .await
        .unwrap();
    let records: u32 = read.batches.iter().map(|batch| batch.count).sum();
    assert_eq!(u64::from(records), CHECKPOINT_INTERVAL + 3);
    for batch in &read.batches {
        assert!(picomq_core::record::batch_headers(&batch.payload).is_ok());
    }

    node.close().await;
}

#[tokio::test]
async fn kafka_batch_append_read_and_idempotency() {
    let node = local_node().await;
    let topics = node.topics();
    let service = node.service();
    let created = topics
        .create(create("/topics/demo", "application/octet-stream"))
        .await
        .unwrap();
    let log = log_of(&topics, "/topics/demo").await;

    let sent = kafka_batch(None, &[b"k1", b"k2", b"k3"]);
    let appended = produce(&topics, "/topics/demo", sent.clone())
        .await
        .unwrap();
    assert!(!appended.duplicate);
    assert_eq!(appended.base_offset, 0);
    assert_eq!(appended.log_start_offset, 0);

    let watermarks = service.watermarks(&log).await.unwrap();
    assert_eq!(watermarks.log_start_offset, 0);
    assert_eq!(watermarks.high_watermark, 3);

    let from_start = service.read_batches(&log, 0, usize::MAX).await.unwrap();
    assert_eq!(from_start.batches.len(), 1);
    assert_eq!(from_start.batches[0].base_offset, 0);
    assert_eq!(from_start.batches[0].last_offset, 3);
    assert_eq!(from_start.batches[0].count, 3);
    assert_eq!(&from_start.batches[0].payload[..8], &0i64.to_be_bytes());
    assert_eq!(&from_start.batches[0].payload[8..12], &sent[8..12]);
    assert_eq!(
        &from_start.batches[0].payload[12..16],
        &(watermarks.epoch as i32).to_be_bytes()
    );
    assert_eq!(&from_start.batches[0].payload[16..], &sent[16..]);
    assert_eq!(from_start.next_offset, 3);

    let mid = service.read_batches(&log, 1, usize::MAX).await.unwrap();
    assert_eq!(mid.batches.len(), 1);
    assert_eq!(mid.batches[0].base_offset, 0);
    assert_eq!(mid.next_offset, 3);

    let records = topics
        .read("/topics/demo", 0, OffsetToken::of_record_offset(1), 0, 0)
        .await
        .unwrap();
    let values: Vec<&[u8]> = records
        .records
        .iter()
        .map(|r| r.record.value.as_deref().unwrap())
        .collect();
    assert_eq!(values, [b"k2", b"k3"]);
    assert_eq!(records.records[0].offset, 1);
    assert!(records.up_to_date);

    let id = created.meta.topic.id;
    let by_id = topics.by_id(&id).await.unwrap().unwrap();
    assert_eq!(by_id.name.spelling(), "/topics/demo");
    assert!(
        topics
            .by_id(&picomq_core::topic::TopicId([7u8; 16]))
            .await
            .unwrap()
            .is_none()
    );

    let idem = produce(
        &topics,
        "/topics/demo",
        kafka_batch(Some((1, 0, 0)), &[b"i1", b"i2"]),
    )
    .await
    .unwrap();
    assert!(!idem.duplicate);
    assert_eq!(idem.base_offset, 3);

    let second = service.read_batches(&log, 3, usize::MAX).await.unwrap();
    assert_eq!(&second.batches[0].payload[..8], &3i64.to_be_bytes());

    let dup = produce(
        &topics,
        "/topics/demo",
        kafka_batch(Some((1, 0, 0)), &[b"i1", b"i2"]),
    )
    .await
    .unwrap();
    assert!(dup.duplicate);
    assert_eq!(dup.base_offset, 3);

    let gap = produce(
        &topics,
        "/topics/demo",
        kafka_batch(Some((1, 0, 3)), &[b"g"]),
    )
    .await
    .unwrap_err();
    assert_eq!(gap.kind, ErrorKind::SequenceGap);
    assert_eq!((gap.expected_seq, gap.received_seq), (Some(2), Some(3)));

    let bumped = produce(
        &topics,
        "/topics/demo",
        kafka_batch(Some((1, 1, 0)), &[b"e"]),
    )
    .await
    .unwrap();
    assert!(!bumped.duplicate);
    assert_eq!(bumped.base_offset, 5);

    let fenced = produce(
        &topics,
        "/topics/demo",
        kafka_batch(Some((1, 0, 1)), &[b"s"]),
    )
    .await
    .unwrap_err();
    assert_eq!(fenced.kind, ErrorKind::Fenced);
    assert_eq!(fenced.producer_epoch, Some(1));

    let junk = produce(
        &topics,
        "/topics/demo",
        Bytes::from_static(b"definitely not kafka"),
    )
    .await
    .unwrap_err();
    assert_eq!(junk.kind, ErrorKind::CorruptBatch);

    node.close().await;
}

#[tokio::test]
async fn http_and_kafka_writers_share_one_log() {
    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/mixed/log", "application/octet-stream"))
        .await
        .unwrap();
    let log = log_of(&topics, "/mixed/log").await;

    let http = topics
        .append(
            "/mixed/log",
            0,
            append(&[b"h1", b"h2"], "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(http.next_offset.record_offset(), 2);
    let kafka = produce(&topics, "/mixed/log", kafka_batch(None, &[b"k1"]))
        .await
        .unwrap();
    assert_eq!(kafka.base_offset, 2);
    let http = topics
        .append(
            "/mixed/log",
            0,
            append(&[b"h3"], "application/octet-stream"),
        )
        .await
        .unwrap();
    assert_eq!(http.next_offset.record_offset(), 4);

    let all = topics
        .read("/mixed/log", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    let values: Vec<&[u8]> = all
        .records
        .iter()
        .map(|r| r.record.value.as_deref().unwrap())
        .collect();
    assert_eq!(values, [b"h1", b"h2", b"k1", b"h3"]);
    let offsets: Vec<u64> = all.records.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [0, 1, 2, 3]);

    let ts: Vec<i64> = all.records.iter().map(|r| r.record.timestamp_ms).collect();
    assert_eq!(ts[0], ts[1]);
    assert!(ts[3] > ts[0]);
    assert_eq!(ts[2], 1);

    let batches = node
        .service()
        .read_batches(&log, 0, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        batches
            .batches
            .iter()
            .map(|b| (b.base_offset, b.last_offset))
            .collect::<Vec<_>>(),
        [(0, 2), (2, 3), (3, 4)]
    );
    for batch in &batches.batches {
        let header = batch_header(&batch.payload).unwrap();
        assert_eq!(header.base_offset, batch.base_offset);
        assert_eq!(header.record_count, batch.count);
    }

    node.close().await;
}

#[tokio::test]
async fn kafka_producer_state_survives_restart_via_rescan() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;

    let batch = |seq: i32, count: usize| {
        let values: Vec<Vec<u8>> = (0..count).map(|i| vec![i as u8]).collect();
        let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        kafka_batch(Some((42, 0, seq)), &values)
    };

    node.topics()
        .create(create("/topics/replayed", "application/octet-stream"))
        .await
        .unwrap();
    let first = produce(&node.topics(), "/topics/replayed", batch(0, 3))
        .await
        .unwrap();
    let second = produce(&node.topics(), "/topics/replayed", batch(3, 2))
        .await
        .unwrap();
    assert_eq!((first.base_offset, second.base_offset), (0, 3));
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;

    let retry = produce(&node.topics(), "/topics/replayed", batch(3, 2))
        .await
        .unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.base_offset, 3);
    let next = produce(&node.topics(), "/topics/replayed", batch(5, 1))
        .await
        .unwrap();
    assert!(!next.duplicate);
    assert_eq!(next.base_offset, 5);
    let gap = produce(&node.topics(), "/topics/replayed", batch(9, 1))
        .await
        .unwrap_err();
    assert_eq!(gap.kind, ErrorKind::SequenceGap);

    node.close().await;
}

#[tokio::test]
async fn kafka_multi_batch_spans() {
    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/topics/multi", "application/octet-stream"))
        .await
        .unwrap();
    let log = log_of(&topics, "/topics/multi").await;

    let one = kafka_batch(None, &[b"a", b"b"]);
    let two = kafka_batch(None, &[b"c", b"d", b"e"]);
    let payload = Bytes::from([&one[..], &two[..]].concat());
    let appended = produce(&topics, "/topics/multi", payload).await.unwrap();
    assert_eq!(appended.base_offset, 0);
    let watermarks = node.service().watermarks(&log).await.unwrap();
    assert_eq!(watermarks.high_watermark, 5);

    let read = node
        .service()
        .read_batches(&log, 0, usize::MAX)
        .await
        .unwrap();
    let stored: Vec<u8> = read
        .batches
        .iter()
        .flat_map(|b| b.payload.iter().copied())
        .collect();
    assert_eq!(stored.len(), one.len() + two.len());
    assert_eq!(&stored[..8], &0i64.to_be_bytes());
    assert_eq!(&stored[one.len()..one.len() + 8], &2i64.to_be_bytes());
    assert_eq!(read.next_offset, 5);

    let records = topics
        .read("/topics/multi", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    assert_eq!(records.records.len(), 5);
    assert_eq!(records.records[4].offset, 4);

    let with_producer = kafka_batch(Some((9, 0, 0)), &[b"x"]);
    let rejected = produce(
        &topics,
        "/topics/multi",
        Bytes::from([&with_producer[..], &two[..]].concat()),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected.kind, ErrorKind::BadRequest);

    node.close().await;
}

#[tokio::test]
async fn names_share_one_canonical_topic() {
    let node = local_node().await;
    let topics = node.topics();

    let created = topics
        .create(create("/orders/eu", "application/json"))
        .await
        .unwrap();
    assert!(created.created);
    assert_eq!(created.meta.topic.name.kafka(), Some("orders.eu"));

    let by_kafka = topics.get_kafka("orders.eu").await.unwrap().unwrap();
    assert_eq!(by_kafka.name.spelling(), "/orders/eu");
    let by_dots = topics.get("/orders.eu").await.unwrap().unwrap();
    assert_eq!(by_dots.id, created.meta.topic.id);

    let again = topics
        .create(create("/orders.eu", "application/json"))
        .await
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.meta.topic.id, created.meta.topic.id);
    assert_eq!(again.meta.topic.name.spelling(), "/orders/eu");

    let conflict = topics
        .create(create("/orders.eu", "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(conflict.kind, ErrorKind::Conflict);

    let spaced = topics
        .create(create("/has space", "application/json"))
        .await
        .unwrap();
    assert_eq!(spaced.meta.topic.name.kafka(), None);
    assert!(topics.get_kafka("has space").await.unwrap().is_none());

    let kafka: Vec<String> = topics
        .kafka_topics()
        .await
        .unwrap()
        .into_iter()
        .map(|topic| topic.name.canonical().to_owned())
        .collect();
    assert_eq!(kafka, ["orders.eu"]);

    node.close().await;
}

#[tokio::test]
async fn recreated_topic_starts_without_history() {
    let node = local_node().await;
    let topics = node.topics();

    let first = topics.create(create("/again", "text/plain")).await.unwrap();
    topics
        .append("/again", 0, append(&[b"old"], "text/plain"))
        .await
        .unwrap();
    assert!(topics.delete("/again").await.unwrap());

    let second = topics.create(create("/again", "text/plain")).await.unwrap();
    assert!(second.created);
    assert_ne!(second.meta.topic.id, first.meta.topic.id);
    assert!(topics.by_id(&first.meta.topic.id).await.unwrap().is_none());

    let read = topics
        .read("/again", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    assert!(read.records.is_empty());

    node.close().await;
}

#[tokio::test]
async fn topic_and_log_indexes_follow_create_and_delete() {
    let node = local_node().await;
    let topics = node.topics();

    let created = topics
        .create(create("/topics/indexed", "application/octet-stream"))
        .await
        .unwrap();
    let id = created.meta.topic.id;
    let log = log_of(&topics, "/topics/indexed").await;
    let stream_id = node.service().stream_id(&log).await.unwrap().unwrap();

    let lookup = node.metadata().lookup().clone();
    assert!(lookup.topic("topics.indexed").await.unwrap().is_some());
    assert_eq!(
        lookup
            .topic_by_id(id)
            .await
            .unwrap()
            .map(|topic| topic.name.canonical().to_owned()),
        Some("topics.indexed".to_owned())
    );
    let found = lookup.topic_by_stream(stream_id).await.unwrap();
    assert_eq!(found.map(|topic| topic.id), Some(id));

    assert!(topics.delete("/topics/indexed").await.unwrap());
    assert!(topics.by_id(&id).await.unwrap().is_none());

    assert!(lookup.topic("topics.indexed").await.unwrap().is_none());
    assert!(lookup.topic_by_id(id).await.unwrap().is_none());
    assert!(lookup.topic_by_stream(stream_id).await.unwrap().is_none());
    assert_eq!(node.service().stream_id(&log).await.unwrap(), None);

    node.close().await;
}

#[tokio::test]
async fn a_topics_partitions_are_the_streams_after_its_first() {
    let node = local_node().await;
    let topics = node.topics();
    let mut command = create("/numbered", "text/plain");
    command.partitions = 3;
    let topic = topics.create(command).await.unwrap().meta.topic;
    let other = topics.create(create("/next", "text/plain")).await.unwrap();

    for index in 0..3 {
        let log = partition_log(&topic, index).unwrap();
        let stream_id = node.service().stream_id(&log).await.unwrap();
        assert_eq!(stream_id, Some(topic.first_stream + u64::from(index)));
    }
    assert!(partition_log(&topic, 3).is_err());
    assert!(other.meta.topic.first_stream >= topic.first_stream + (1 << 20));

    let grown = grow(&topics, "/numbered", 5, &[]).await.unwrap();
    assert_eq!(grown.first_stream, topic.first_stream);
    let added = partition_log(&grown, 4).unwrap();
    assert_eq!(
        node.service().stream_id(&added).await.unwrap(),
        Some(topic.first_stream + 4)
    );
    topics
        .append("/numbered", 4, append(&[b"x"], "text/plain"))
        .await
        .unwrap();

    node.close().await;
}

async fn left_creating(node: &PicoNode, name: &str, node_id: i32) -> Topic {
    let template = node
        .topics()
        .create(create("/template", "text/plain"))
        .await
        .unwrap()
        .meta
        .topic;
    let row = Topic {
        id: TopicId([9; 16]),
        name: picomq_core::topic::TopicName::parse(name).unwrap(),
        state: TopicState::Creating { node_id },
        ..template
    };
    match node
        .metadata()
        .create_log(CatalogRow::Topic(row))
        .await
        .unwrap()
    {
        CatalogRow::Topic(topic) => topic,
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn a_topic_left_half_created_by_a_node_that_is_gone_is_made_again() {
    let node = local_node().await;
    let topics = node.topics();
    let abandoned = left_creating(&node, "/again", 99).await;
    assert!(topics.get("/again").await.unwrap().is_none());

    let created = topics.create(create("/again", "text/plain")).await.unwrap();

    assert!(created.created);
    assert_ne!(created.meta.topic.id, abandoned.id);
    assert_ne!(created.meta.topic.first_stream, abandoned.first_stream);
    node.close().await;
}

#[tokio::test]
async fn a_topic_another_node_is_creating_is_hidden_and_left_alone() {
    let (node1, node2) = shared_pair().await;
    let creating = left_creating(&node2, "/staged", 2).await;
    synced(&node2, &node1).await;
    let topics = node1.topics();

    assert!(topics.get("/staged").await.unwrap().is_none());
    let appended = topics
        .append("/staged", 0, append(&[b"x"], "text/plain"))
        .await;
    assert_eq!(appended.unwrap_err().kind, ErrorKind::NotFound);
    let raced = topics.create(create("/staged", "text/plain")).await;
    assert_eq!(raced.unwrap_err().kind, ErrorKind::Unavailable);
    assert!(!topics.delete("/staged").await.unwrap());

    let row = node1.lookup().topic("staged").await.unwrap();
    assert_eq!(row, Some(creating));
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_topic_whose_first_records_cannot_be_written_is_not_left_behind() {
    let (node, fail) = faulty_node().await;
    let topics = node.topics();
    let with_records = || CreateCommand {
        initial_records: vec![LogRecord::value("first")],
        closed: true,
        ..create("/seeded", "text/plain")
    };

    fail.store(true, Ordering::SeqCst);
    assert!(topics.create(with_records()).await.is_err());
    assert!(node.lookup().topic("seeded").await.unwrap().is_none());

    fail.store(false, Ordering::SeqCst);
    let created = topics.create(with_records()).await.unwrap();
    assert!(created.created);
    assert!(created.meta.topic.closed);
    assert_eq!(values(&topics, "/seeded").await, ["first"]);
    node.close().await;
}

#[tokio::test]
async fn first_records_are_written_by_the_node_that_creates_the_topic() {
    let (node1, node2) = shared_pair().await;
    let command = CreateCommand {
        initial_records: vec![LogRecord::value("first")],
        ..create_on("/elsewhere", 2)
    };

    let refused = node1.topics().create(command).await.unwrap_err();
    assert_eq!(refused.kind, ErrorKind::BadRequest);
    assert!(node1.lookup().topic("elsewhere").await.unwrap().is_none());

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn growing_a_topic_keeps_the_shards_of_the_partitions_it_has() {
    let node = local_node().await;
    let topics = node.topics();
    let mut command = create_on("/grown", 1);
    command.partitions = 2;
    command.owners = vec![1, 1];
    let created = topics.create(command).await.unwrap().meta.topic;

    let grown = topics
        .update(picomq_server::UpdateTopicCommand {
            name: "/grown".into(),
            retention_ms: None,
            retention_bytes: None,
            partitions: Some(4),
            owners: vec![1, 1],
        })
        .await
        .unwrap();

    assert_eq!(grown.partitions, 4);
    for partition in 0..2 {
        assert_eq!(grown.shards.get(&partition), created.shards.get(&partition));
    }
    assert!(grown.shards.contains_key(&3));
    node.close().await;
}

#[tokio::test]
async fn two_nodes_creating_a_name_agree_on_one_topic() {
    let dir = tempfile::tempdir().unwrap();
    let (node1, _, node2, _) = start_lagging_pair(&dir.path().join("meta.db")).await;

    let first = node1
        .topics()
        .create(create("/raced", "text/plain"))
        .await
        .unwrap();
    let second = node2
        .topics()
        .create(create("/raced", "text/plain"))
        .await
        .unwrap();

    assert!(first.created);
    assert!(!second.created);
    assert_eq!(second.meta.topic.id, first.meta.topic.id);
    assert_eq!(
        second.meta.topic.first_stream,
        first.meta.topic.first_stream
    );

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn the_leader_removes_a_topic_whose_creator_is_gone() {
    let node = local_node().await;
    let topics = node.topics();
    let topic = left_creating(&node, "/doomed", 99).await;
    assert!(topics.get("/doomed").await.unwrap().is_none());

    let (_leader, rx) = tokio::sync::watch::channel(true);
    let sweep = topics.spawn_ttl_sweep(rx, Duration::from_millis(20));
    let lookup = node.metadata().lookup().clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while lookup.topic("doomed").await.unwrap().is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the abandoned topic was never removed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    sweep.abort();

    for index in 0..topic.partitions {
        let log = partition_log(&topic, index).unwrap();
        assert_eq!(node.service().stream_id(&log).await.unwrap(), None);
    }
    node.close().await;
}

#[tokio::test]
async fn ttl_sweep_expires_untouched_topics() {
    let node = local_node().await;
    let topics = node.topics();

    let mut command = create("/streams/ephemeral", "text/plain");
    command.ttl_seconds = Some(1);
    topics.create(command).await.unwrap();
    let lookup = node.metadata().lookup().clone();
    assert!(lookup.topic("streams.ephemeral").await.unwrap().is_some());

    let (tx, rx) = tokio::sync::watch::channel(true);
    let sweep = topics.spawn_ttl_sweep(rx, Duration::from_millis(20));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while lookup.topic("streams.ephemeral").await.unwrap().is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sweep never expired the topic"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    drop(tx);
    sweep.await.unwrap();
    node.close().await;
}

#[tokio::test]
async fn a_filtered_list_spends_its_budget_and_resumes() {
    let node = local_node().await;
    let topics = node.topics();
    for i in 0..30 {
        topics
            .create(create(&format!("/page/{i:02}"), "text/plain"))
            .await
            .unwrap();
    }
    let wanted = |topic: &picomq_core::topic::Topic| {
        ["/page/15", "/page/25"].contains(&topic.name.spelling())
    };

    let first = topics.list("/page/", None, 1, wanted).await.unwrap();
    assert!(first.items.is_empty());
    assert_eq!(first.next.as_deref(), Some("page.09"));

    let mut after = None;
    let mut found = Vec::new();
    loop {
        let page = topics
            .list("/page/", after.as_deref(), 1, wanted)
            .await
            .unwrap();
        found.extend(page.items.into_iter().map(|(name, _)| name));
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(found, ["page.15", "page.25"]);

    node.close().await;
}

#[tokio::test]
async fn partitions_grow_and_stay_independent() {
    let node = local_node().await;
    let topics = node.topics();

    let created = topics
        .create(CreateCommand {
            partitions: 2,
            ..create("/parts", "text/plain")
        })
        .await
        .unwrap();
    assert_eq!(created.meta.topic.partitions, 2);

    topics
        .append("/parts", 1, append(&[b"one"], "text/plain"))
        .await
        .unwrap();
    let first = topics
        .read("/parts", 0, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    let second = topics
        .read("/parts", 1, OffsetToken::beginning(), 0, 0)
        .await
        .unwrap();
    assert!(first.records.is_empty());
    assert_eq!(second.records[0].record.value.as_deref(), Some(&b"one"[..]));

    let grown = grow(&topics, "/parts", 4, &[]).await.unwrap();
    assert_eq!(grown.partitions, 4);
    topics
        .append("/parts", 3, append(&[b"three"], "text/plain"))
        .await
        .unwrap();
    assert_eq!(
        grow(&topics, "/parts", 3, &[]).await.unwrap_err().kind,
        ErrorKind::BadRequest
    );

    let missing = topics
        .append("/parts", 4, append(&[b"x"], "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(missing.kind, ErrorKind::NotFound);

    let close = topics.close("/parts").await.unwrap_err();
    assert_eq!(close.kind, ErrorKind::BadRequest);

    node.close().await;
}

#[tokio::test]
async fn closed_topics_do_not_grow() {
    let node = local_node().await;
    let topics = node.topics();

    topics
        .create(create("/sealed", "text/plain"))
        .await
        .unwrap();
    topics.close("/sealed").await.unwrap();

    let grown = grow(&topics, "/sealed", 2, &[]).await.unwrap_err();
    assert_eq!(grown.kind, ErrorKind::Closed);
    assert_eq!(topics.get("/sealed").await.unwrap().unwrap().partitions, 1);

    node.close().await;
}

#[tokio::test]
async fn partition_counts_are_capped() {
    let node = local_node().await;
    let topics = node.topics();

    let oversized = topics
        .create(CreateCommand {
            partitions: MAX_NEW_PARTITIONS + 1,
            ..create("/huge", "text/plain")
        })
        .await
        .unwrap_err();
    assert_eq!(oversized.kind, ErrorKind::BadRequest);
    assert!(topics.get("/huge").await.unwrap().is_none());

    topics.create(create("/small", "text/plain")).await.unwrap();
    let grown = topics
        .update(picomq_server::UpdateTopicCommand {
            name: "/small".into(),
            partitions: Some(MAX_NEW_PARTITIONS + 2),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(grown.kind, ErrorKind::BadRequest);
    assert_eq!(topics.get("/small").await.unwrap().unwrap().partitions, 1);

    node.close().await;
}

async fn owner_nodes(node: &PicoNode, topic: &Topic) -> Vec<Option<i32>> {
    let mut owners = Vec::new();
    for index in 0..topic.partitions {
        owners.push(owner_node(node, &partition_log(topic, index).unwrap()).await);
    }
    owners
}

#[tokio::test]
async fn partitions_are_spread_over_the_nodes() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let node1 = start_node(1, sink.clone(), lookup.clone()).await;
    let node2 = node_on(&store, 2).await;

    let topic = node1
        .topics()
        .create(CreateCommand {
            partitions: 16,
            ..create("/spread", "text/plain")
        })
        .await
        .unwrap()
        .meta
        .topic;

    let placed = owner_nodes(&node1, &topic).await;
    for node_id in [1, 2] {
        assert!(placed.contains(&Some(node_id)), "{placed:?}");
    }

    let grown = grow(&node2.topics(), "/spread", 32, &[]).await.unwrap();
    let added = &owner_nodes(&node1, &grown).await[16..];
    for node_id in [1, 2] {
        assert!(added.contains(&Some(node_id)), "{added:?}");
    }

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn initial_records_keep_the_first_partition_local() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let node1 = start_node(1, sink.clone(), lookup.clone()).await;
    let node2 = node_on(&store, 2).await;

    for name in ["/seeded/a", "/seeded/b", "/seeded/c"] {
        let topic = node2
            .topics()
            .create(CreateCommand {
                initial_records: vec![LogRecord::value(Bytes::from_static(b"seed"))],
                ..create(name, "text/plain")
            })
            .await
            .unwrap()
            .meta
            .topic;

        let log = partition_log(&topic, 0).unwrap();
        let shard = node2.lookup().local().shard(shard_of(&node2, &log).await);
        assert_eq!(shard.node_id, Some(2));
    }

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_deleted_topic_is_gone_on_the_nodes_that_served_it() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let node1 = start_node(1, sink.clone(), lookup.clone()).await;
    let node2 = node_on(&store, 2).await;

    let topic = node1
        .topics()
        .create(CreateCommand {
            partitions: 2,
            owners: vec![1, 2],
            ..create("/doomed", "text/plain")
        })
        .await
        .unwrap()
        .meta
        .topic;
    let version = node1.lookup().local().version();
    node2.lookup().wait(version).await;
    node2
        .topics()
        .append("/doomed", 1, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    let log = partition_log(&topic, 1).unwrap();
    let stream_id = node2.service().stream_id(&log).await.unwrap().unwrap();

    assert!(node1.topics().delete("/doomed").await.unwrap());
    wait_until("the topic to be gone on node 2", async || {
        node2.service().stream_id(&log).await.unwrap().is_none()
    })
    .await;
    let refused = node2
        .topics()
        .append("/doomed", 1, append(&[b"y"], "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(refused.kind, ErrorKind::NotFound);
    let policy = TopicRetention::new(node2.lookup());
    assert_eq!(
        policy.retention(stream_id).await.unwrap(),
        StreamRetention::Deleted
    );

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_clean_shutdown_frees_shards_for_the_survivors() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node1 = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;

    node2
        .topics()
        .create(create_on("/handoff", 2))
        .await
        .unwrap();
    node2
        .topics()
        .append("/handoff", 0, append(&[b"kept"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/handoff").await;
    let version = node2.lookup().local().version();
    node1.lookup().wait(version).await;
    assert_eq!(owner_node(&node1, &log).await, Some(2));

    node2.close().await;

    let version = node2.lookup().local().version();
    node1.lookup().wait(version).await;
    assert_eq!(owner_node(&node1, &log).await, Some(1));
    assert_eq!(values(&node1.topics(), "/handoff").await, ["kept"]);

    node1.close().await;
}

struct RefusedCommits {
    inner: Arc<dyn CommandSink>,
    refused: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl CommandSink for RefusedCommits {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        let commit = matches!(command, MetadataCommand::CommitShards { .. });
        if commit && self.refused.load(Ordering::SeqCst) {
            return Err(MetadataError::Unexpected {
                message: "commit refused".into(),
            });
        }
        self.inner.propose(command).await
    }
}

#[tokio::test]
async fn a_node_whose_uploads_stopped_fences_itself_when_it_closes() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let refusing = Arc::new(RefusedCommits {
        inner: Arc::new(sink),
        refused: std::sync::atomic::AtomicBool::new(false),
    });
    let engine = s3stream::Config {
        wal_upload_interval_ms: 100,
        ..Default::default()
    };
    let node = start_engine(1, refusing.clone(), lookup.clone(), engine).await;
    let mut state = node.state();
    node.topics()
        .create(create("/stuck", "text/plain"))
        .await
        .unwrap();

    refusing.refused.store(true, Ordering::SeqCst);
    node.topics()
        .append("/stuck", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        state.wait_for(|state| *state == NodeState::Failed),
    )
    .await
    .expect("the node never noticed its uploads stopped")
    .unwrap();

    node.close().await;

    assert!(
        lookup.local().nodes()[&1].fenced(),
        "the node fenced itself, so its WAL is replayed at once"
    );
}

#[tokio::test]
async fn a_fenced_node_notices() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let node1 = start_node(1, sink.clone(), lookup.clone()).await;
    let node2 = start_node(2, sink.clone(), lookup.clone()).await;
    let mut state = node2.state();

    let heartbeats = lookup.local().nodes()[&2].heartbeats;
    node1
        .metadata()
        .fence_node(2, node2.metadata().node_epoch(), heartbeats)
        .await
        .unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        state.wait_for(|state| *state == NodeState::Fenced),
    )
    .await
    .expect("node 2 never noticed the fence")
    .unwrap();

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn delete_records_moves_the_log_start_before_and_after_the_upload() {
    let node = uploading_node().await;
    let topics = node.topics();
    topics
        .create(create("/trimmed", "text/plain"))
        .await
        .unwrap();
    topics
        .append("/trimmed", 0, append(&[b"a", b"b", b"c"], "text/plain"))
        .await
        .unwrap();
    let topic = topics.get("/trimmed").await.unwrap().unwrap();
    let start = async || {
        let offsets = topics.live_offsets(&topic, 0).await.unwrap();
        offsets.start_offset.record_offset()
    };

    assert_eq!(topics.delete_records(&topic, 0, 1).await.unwrap(), 1);
    assert_eq!(start().await, 1);

    append_object(&node, "/trimmed", b"d", 1).await;
    assert_eq!(topics.delete_records(&topic, 0, 3).await.unwrap(), 3);
    assert_eq!(start().await, 3);
    assert_eq!(topics.delete_records(&topic, 0, 99).await.unwrap(), 4);

    node.close().await;
}

#[tokio::test]
async fn a_retried_close_seals_after_an_interrupted_one() {
    use picomq_server::types::Producer;

    let node = local_node().await;
    let topics = node.topics();
    topics
        .create(create("/interrupted", "text/plain"))
        .await
        .unwrap();

    let last = |close_after| AppendCommand {
        producer: Some(Producer::new("p1", 1, 0).unwrap()),
        close_after,
        ..append(&[b"last"], "text/plain")
    };
    topics.append("/interrupted", 0, last(false)).await.unwrap();

    let retried = topics.append("/interrupted", 0, last(true)).await.unwrap();
    assert!(!retried.applied);
    assert!(retried.closed);
    assert!(topics.get("/interrupted").await.unwrap().unwrap().closed);

    let again = topics.append("/interrupted", 0, last(true)).await.unwrap();
    assert!(again.closed);
    assert_eq!(again.next_offset.record_offset(), 1);

    node.close().await;
}

async fn start_sqlite_node(
    path: &std::path::Path,
    node_id: i32,
    poll_interval: Duration,
    object_storage: Arc<dyn ObjectStorageTrait>,
    wal_storage: Arc<dyn ObjectStorageTrait>,
) -> (PicoNode, Arc<Lookup>) {
    use picomq_metadata::{DurableConfig, DurableSink, Store};
    use picomq_sql::SqlStore;

    let store: Arc<dyn Store> = Arc::new(SqlStore::sqlite(path).await.unwrap());
    let (sink, lookup) = DurableSink::open(
        store,
        DurableConfig {
            poll_interval,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let node = start_shared_node(
        node_id,
        1,
        Arc::new(sink),
        lookup.clone(),
        object_storage,
        wal_storage,
    )
    .await;
    (node, lookup)
}

async fn start_lagging_pair(
    path: &std::path::Path,
) -> (PicoNode, Arc<Lookup>, PicoNode, Arc<Lookup>) {
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let (node1, lookup1) = start_sqlite_node(
        path,
        1,
        Duration::from_millis(1),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (node2, lookup2) = start_sqlite_node(
        path,
        2,
        Duration::from_secs(60),
        object_storage,
        wal_storage,
    )
    .await;
    (node1, lookup1, node2, lookup2)
}

#[tokio::test]
async fn a_lagging_node_updates_a_topic_another_node_changed() {
    let dir = tempfile::tempdir().unwrap();
    let (node1, _, node2, _) = start_lagging_pair(&dir.path().join("meta.db")).await;
    let retention = |name: &str, ms: u64| picomq_server::UpdateTopicCommand {
        name: name.to_owned(),
        retention_ms: Some(Some(ms)),
        ..Default::default()
    };

    node1
        .topics()
        .create(create("/shared", "text/plain"))
        .await
        .unwrap();
    assert!(node2.topics().get("/shared").await.unwrap().is_some());
    node1
        .topics()
        .update(retention("/shared", 60_000))
        .await
        .unwrap();

    let updated = node2
        .topics()
        .update(retention("/shared", 120_000))
        .await
        .unwrap();

    assert_eq!(updated.retention.ms, Some(120_000));
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_lagging_node_finds_a_topic_another_node_created() {
    let dir = tempfile::tempdir().unwrap();
    let (node1, lookup1, node2, lookup2) = start_lagging_pair(&dir.path().join("meta.db")).await;

    assert!(node2.topics().get("/fresh").await.unwrap().is_none());
    node1
        .topics()
        .create(create("/fresh", "text/plain"))
        .await
        .unwrap();

    assert!(node2.topics().get("/fresh").await.unwrap().is_some());
    assert!(node2.topics().get("/missing").await.unwrap().is_none());
    assert!(lookup2.local().version() < lookup1.local().version());

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn the_engine_is_told_what_each_stream_keeps() {
    let node = local_node().await;
    let topics = node.topics();
    let policy = TopicRetention::new(node.lookup());
    let retention = Retention {
        ms: Some(60_000),
        bytes: Some(1 << 20),
    };

    topics
        .create(CreateCommand {
            retention,
            ..create("/aged", "text/plain")
        })
        .await
        .unwrap();
    let log = log_of(&topics, "/aged").await;
    let stream_id = node.service().stream_id(&log).await.unwrap().unwrap();
    assert_eq!(
        policy.retention(stream_id).await.unwrap(),
        StreamRetention::Limits {
            age_ms: Some(60_000),
            bytes: Some(1 << 20)
        }
    );

    let group = Log::Group("offsets".into());
    node.service().create_group("offsets").await.unwrap();
    let group_stream = node.service().stream_id(&group).await.unwrap().unwrap();
    assert_eq!(
        policy.retention(group_stream).await.unwrap(),
        StreamRetention::UNLIMITED
    );

    assert!(topics.delete("/aged").await.unwrap());
    assert_eq!(
        policy.retention(stream_id).await.unwrap(),
        StreamRetention::Deleted
    );
    assert_eq!(
        policy.retention(u64::MAX).await.unwrap(),
        StreamRetention::Deleted
    );

    node.close().await;
}

#[tokio::test]
async fn partitions_go_to_the_requested_owners() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node1 = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;
    let topics = node1.topics();
    let owners_of = async |topic: &Topic| -> Vec<i32> {
        let owners = owner_nodes(&node1, topic).await;
        owners.into_iter().map(Option::unwrap).collect()
    };

    topics
        .create(CreateCommand {
            partitions: 4,
            owners: vec![2, 1, 2, 1],
            ..create("/assigned", "text/plain")
        })
        .await
        .unwrap();
    let topic = topics.get("/assigned").await.unwrap().unwrap();
    assert_eq!(owners_of(&topic).await, [2, 1, 2, 1]);

    let grown = grow(&topics, "/assigned", 6, &[1, 2]).await.unwrap();
    assert_eq!(owners_of(&grown).await, [2, 1, 2, 1, 1, 2]);

    let missing = grow(&topics, "/assigned", 8, &[1]).await.unwrap_err();
    assert_eq!(missing.kind, ErrorKind::BadRequest);

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_restarted_coordinator_keeps_the_members_that_join_it() {
    use picomq_server::{JoinInput, JoinRole};

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let join = || JoinInput {
        group_id: "g".to_owned(),
        member_id: String::new(),
        instance_id: None,
        client_id: "test".to_owned(),
        client_host: String::new(),
        role: JoinRole::Subscribed(vec!["/a".to_owned()]),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 2_000,
        require_known_member_id: false,
    };

    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    assert!(node.groups().join(None, join()).await.result.is_ok());
    node.close().await;

    let restarted = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    assert!(restarted.groups().join(None, join()).await.result.is_ok());
    let described = restarted.groups().describe(None, "g").await.unwrap();
    assert_eq!(described.members.len(), 1);

    restarted.close().await;
}

#[tokio::test]
async fn a_log_created_twice_keeps_its_first_stream() {
    let dir = tempfile::tempdir().unwrap();
    let (node1, _, node2, _) = start_lagging_pair(&dir.path().join("meta.db")).await;
    let log = Log::Group("raced".into());

    assert_eq!(node2.service().stream_id(&log).await.unwrap(), None);
    node1.service().create_group("raced").await.unwrap();
    node2.service().create_group("raced").await.unwrap();

    let winner = node1.service().stream_id(&log).await.unwrap().unwrap();
    assert_eq!(node2.service().stream_id(&log).await.unwrap(), Some(winner));

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_shard_changes_hands_at_a_higher_epoch() {
    let store = Arc::new(MemoryStore::new());
    let node1 = node_on(&store, 1).await;
    let node2 = node_on(&store, 2).await;
    let first = node1.service().shards().clone();
    let second = node2.service().shards().clone();
    let synced = async || {
        let version = node1.lookup().local().version();
        let version = version.max(node2.lookup().local().version());
        node1.lookup().wait(version).await;
        node2.lookup().wait(version).await;
    };

    let local = node1.lookup().local();
    let shard = (0..first.count())
        .find(|shard| Shards::owner(&local, *shard) == Some(1))
        .unwrap();
    let elsewhere = second.serve(shard).await.unwrap_err();
    assert_eq!(elsewhere.kind, ErrorKind::Transferring);
    assert_eq!(first.serve(shard).await.unwrap(), 1);
    assert_eq!(first.serve(shard).await.unwrap(), 1);

    first.transfer(shard, 2).await.unwrap();
    synced().await;
    assert_eq!(first.epoch(shard), None);
    assert_eq!(
        first.serve(shard).await.unwrap_err().kind,
        ErrorKind::Transferring
    );
    assert_eq!(second.serve(shard).await.unwrap(), 3);

    second.release(shard).await.unwrap();
    synced().await;
    assert_eq!(Shards::owner(&node2.lookup().local(), shard), Some(1));
    assert_eq!(first.serve(shard).await.unwrap(), 5);
    assert_eq!(first.served(), [shard]);

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_release_the_store_refuses_leaves_the_shard_with_the_node() {
    let (sink, lookup) = CatalogFaults::new().await;
    let node = start_node(1, sink.clone(), lookup).await;
    let topics = node.topics();
    topics.create(create("/kept", "text/plain")).await.unwrap();
    topics
        .append("/kept", 0, append(&[b"one"], "text/plain"))
        .await
        .unwrap();
    let shards = node.service().shards().clone();
    let shard = shard_of(&node, &log_of(&topics, "/kept").await).await;
    let epoch = shards.epoch(shard).unwrap();

    sink.releases.store(1, Ordering::SeqCst);
    assert!(shards.release(shard).await.is_err());
    assert_eq!(shards.epoch(shard), None);
    assert_eq!(node.lookup().local().shard(shard).node_id, Some(1));

    topics
        .append("/kept", 0, append(&[b"two"], "text/plain"))
        .await
        .unwrap();
    assert!(shards.epoch(shard).unwrap() > epoch);
    assert_eq!(values(&topics, "/kept").await, ["one", "two"]);

    shards.release(shard).await.unwrap();
    assert_eq!(node.lookup().local().shard(shard).node_id, None);
    node.close().await;
}

#[tokio::test]
async fn a_release_that_finds_the_shard_moved_drops_it() {
    let (sink, lookup) = CatalogFaults::new().await;
    let node = start_node(1, sink.clone(), lookup).await;
    let topics = node.topics();
    topics.create(create("/moved", "text/plain")).await.unwrap();
    topics
        .append("/moved", 0, append(&[b"one"], "text/plain"))
        .await
        .unwrap();
    let shards = node.service().shards().clone();
    let shard = shard_of(&node, &log_of(&topics, "/moved").await).await;

    sink.fences.store(1, Ordering::SeqCst);
    let fenced = shards.release(shard).await.unwrap_err();
    assert_eq!(fenced.kind, ErrorKind::Transferring);
    assert_eq!(shards.epoch(shard), None);
    shards.release(shard).await.unwrap();

    node.close().await;
}

#[tokio::test]
async fn a_delete_the_store_refuses_is_an_error_not_a_miss() {
    let (sink, lookup) = CatalogFaults::new().await;
    let node = start_node(1, sink.clone(), lookup).await;
    let topics = node.topics();
    topics.create(create("/kept", "text/plain")).await.unwrap();

    sink.topics.store(1, Ordering::SeqCst);
    let refused = topics.delete("/kept").await;

    assert_eq!(refused.unwrap_err().kind, ErrorKind::Unavailable);
    assert!(topics.get("/kept").await.unwrap().is_some());
    assert!(topics.delete("/kept").await.unwrap());
    node.close().await;
}

#[tokio::test]
async fn a_log_is_not_created_for_a_node_that_is_fenced_or_gone() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let node = start_node(1, Arc::new(sink), lookup.clone()).await;
    let placed = node.topics().create(create_on("/unowned", 99)).await;

    assert_eq!(placed.unwrap_err().kind, ErrorKind::BadRequest);
    assert!(node.topics().get("/unowned").await.unwrap().is_none());

    node.close().await;
}

/// A node WAL that can be told to fail its next append before writing it.
struct Faulty {
    wal: picomq_server::wal::ObjectWal,
    fail: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl picomq_server::wal::Wal for Faulty {
    fn location(&self) -> String {
        self.wal.location()
    }

    async fn open(
        &self,
        node_id: u32,
        epoch: u64,
    ) -> Result<Arc<dyn s3stream::WriteAheadLogTrait>, s3stream::Error> {
        Ok(Arc::new(FaultyLog {
            log: self.wal.open(node_id, epoch).await?,
            fail: self.fail.clone(),
        }))
    }

    async fn take_over(
        &self,
        request: &s3stream::FailoverRequest,
    ) -> Result<Arc<dyn s3stream::WriteAheadLogTrait>, s3stream::Error> {
        self.wal.take_over(request).await
    }

    async fn remove(&self, request: &s3stream::FailoverRequest) -> Result<(), s3stream::Error> {
        self.wal.remove(request).await
    }
}

struct FaultyLog {
    log: Arc<dyn s3stream::WriteAheadLogTrait>,
    fail: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl s3stream::WriteAheadLogTrait for FaultyLog {
    async fn start(&self) -> Result<(), s3stream::WalError> {
        self.log.start().await
    }

    async fn shutdown_gracefully(&self) {
        self.log.shutdown_gracefully().await
    }

    fn metadata(&self) -> s3stream_wal::WalMetadata {
        self.log.metadata()
    }

    fn uri(&self) -> &str {
        self.log.uri()
    }

    fn submit(
        &self,
        record: s3stream::StreamRecordBatch,
    ) -> Result<s3stream_wal::PendingAppend, s3stream::WalError> {
        if self.fail.swap(false, Ordering::SeqCst) {
            let failed = std::io::Error::other("injected write failure");
            return Ok(s3stream_wal::PendingAppend {
                durable: Box::pin(async move { Err(s3stream::WalError::Io(failed)) }),
            });
        }
        self.log.submit(record)
    }

    fn set_append_listener(&self, listener: s3stream_wal::AppendListener) {
        self.log.set_append_listener(listener)
    }

    async fn get(
        &self,
        offset: s3stream_wal::RecordOffset,
    ) -> Result<s3stream::StreamRecordBatch, s3stream::WalError> {
        self.log.get(offset).await
    }

    async fn get_range(
        &self,
        start: s3stream_wal::RecordOffset,
        end: s3stream_wal::RecordOffset,
    ) -> Result<Vec<s3stream::StreamRecordBatch>, s3stream::WalError> {
        self.log.get_range(start, end).await
    }

    fn confirm_offset(&self) -> s3stream_wal::RecordOffset {
        self.log.confirm_offset()
    }

    fn recover(&self) -> s3stream_wal::RecoverStream {
        self.log.recover()
    }

    async fn reset(&self) -> Result<(), s3stream::WalError> {
        self.log.reset().await
    }

    async fn trim(&self, offset: s3stream_wal::RecordOffset) -> Result<(), s3stream::WalError> {
        self.log.trim(offset).await
    }
}

async fn faulty_node() -> (PicoNode, Arc<AtomicBool>) {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let fail = Arc::new(AtomicBool::new(false));
    let wal = Faulty {
        wal: ObjectWal::new("picomq", "", Arc::new(MemoryObjectStorage::new(1))),
        fail: fail.clone(),
    };
    let node = PicoNode::start(
        NodeConfig {
            node_id: Some(1),
            node_epoch: 1,
            ..Default::default()
        },
        Arc::new(sink),
        lookup,
        Arc::new(MemoryObjectStorage::new(0)),
        Arc::new(wal),
    )
    .await
    .unwrap();
    (node, fail)
}

async fn values(topics: &Topics, name: &str) -> Vec<Bytes> {
    topics
        .read(name, 0, OffsetToken::beginning(), 1 << 20, 0)
        .await
        .unwrap()
        .records
        .into_iter()
        .map(|record| record.record.value.unwrap())
        .collect()
}

#[tokio::test]
async fn a_retry_after_a_failed_append_is_written_not_deduplicated() {
    use picomq_server::types::Producer;

    let (node, fail) = faulty_node().await;
    let topics = node.topics();
    topics
        .create(create("/retried", "text/plain"))
        .await
        .unwrap();
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 0, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };

    topics
        .append("/retried", 0, send(b"zero", 0))
        .await
        .unwrap();
    fail.store(true, Ordering::SeqCst);
    let failed = topics
        .append("/retried", 0, send(b"one", 1))
        .await
        .unwrap_err();
    assert_eq!(failed.kind, ErrorKind::Durability);

    let retried = topics.append("/retried", 0, send(b"one", 1)).await.unwrap();
    assert!(
        retried.applied,
        "the retry is written, not acked as a duplicate"
    );
    assert_eq!(values(&topics, "/retried").await, ["zero", "one"]);

    node.close().await;
}

#[tokio::test]
async fn a_kafka_retry_after_a_failed_append_is_written_not_deduplicated() {
    let (node, fail) = faulty_node().await;
    let topics = node.topics();
    topics
        .create(create("/produced", "application/octet-stream"))
        .await
        .unwrap();

    produce(
        &topics,
        "/produced",
        kafka_batch(Some((1, 0, 0)), &[b"zero"]),
    )
    .await
    .unwrap();
    fail.store(true, Ordering::SeqCst);
    let failed = produce(
        &topics,
        "/produced",
        kafka_batch(Some((1, 0, 1)), &[b"one"]),
    )
    .await
    .unwrap_err();
    assert_eq!(failed.kind, ErrorKind::Durability);

    let retried = produce(
        &topics,
        "/produced",
        kafka_batch(Some((1, 0, 1)), &[b"one"]),
    )
    .await
    .unwrap();
    assert!(
        !retried.duplicate,
        "the retry is written, not acked as a duplicate"
    );
    assert_eq!(values(&topics, "/produced").await, ["zero", "one"]);

    node.close().await;
}

struct Outage {
    sink: DurableSink,
    down: AtomicBool,
}

#[async_trait::async_trait]
impl CommandSink for Outage {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(MetadataError::Unavailable {
                message: "store down".into(),
            });
        }
        self.sink.propose(command).await
    }
}

#[tokio::test]
async fn a_metadata_outage_is_reported_as_unavailable() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let outage = Arc::new(Outage {
        sink,
        down: Default::default(),
    });
    let node = start_node(1, outage.clone(), lookup).await;
    let topics = node.topics();

    outage.down.store(true, Ordering::SeqCst);
    let error = topics
        .create(CreateCommand::new("/during", "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unavailable, "{error}");

    outage.down.store(false, Ordering::SeqCst);
    topics
        .create(CreateCommand::new("/during", "text/plain"))
        .await
        .unwrap();

    node.close().await;
}

/// A Kafka batch whose records all carry `timestamp_ms` as their create time.
fn timed_batch(timestamp_ms: i64, values: &[&[u8]]) -> Vec<u8> {
    let records: Vec<LogRecord> = values
        .iter()
        .map(|v| LogRecord::value(Bytes::copy_from_slice(v)))
        .collect();
    let mut batch = encode_batch(0, -1, timestamp_ms, None, &records).to_vec();
    batch[21..23].copy_from_slice(&0i16.to_be_bytes());
    let crc = crc32c::crc32c(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
    batch
}

#[tokio::test]
async fn timestamp_lookups_skip_records_trimmed_inside_a_batch() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let engine = s3stream::Config {
        wal_upload_interval_ms: 100,
        ..Default::default()
    };
    let node = start_engine(1, Arc::new(sink), lookup, engine).await;
    let topics = node.topics();
    topics
        .create(create("/topics/timed", "application/octet-stream"))
        .await
        .unwrap();
    produce(
        &topics,
        "/topics/timed",
        Bytes::from(timed_batch(100, &[b"a", b"b"])),
    )
    .await
    .unwrap();
    let topic = topics.get("/topics/timed").await.unwrap().unwrap();
    let start = topics.delete_records(&topic, 0, 1).await.unwrap();
    assert_eq!(start, 1);

    let found = topics
        .record_at_or_after(&topic, 0, 100)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.offset, 1);
    let newest = topics
        .record_with_max_timestamp(&topic, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(newest.offset, 1);

    node.close().await;
}

#[tokio::test]
async fn timestamp_lookups_find_records_across_objects_and_the_wal() {
    let node = uploading_node().await;
    let topics = node.topics();
    topics
        .create(create("/stamped", "text/plain"))
        .await
        .unwrap();
    for objects in 1..=3 {
        append_object(&node, "/stamped", b"uploaded", objects).await;
    }
    topics
        .append("/stamped", 0, append(&[b"tail"], "text/plain"))
        .await
        .unwrap();
    let topic = topics.get("/stamped").await.unwrap().unwrap();
    let written = topics
        .read("/stamped", 0, OffsetToken::of_record_offset(0), 0, 0)
        .await
        .unwrap()
        .records;
    assert_eq!(written.len(), 4);

    for record in &written {
        let found = topics
            .record_at_or_after(&topic, 0, record.record.timestamp_ms)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.offset, record.offset);
    }
    let newest = written.last().unwrap();
    assert!(
        topics
            .record_at_or_after(&topic, 0, newest.record.timestamp_ms + 1)
            .await
            .unwrap()
            .is_none()
    );
    let found = topics
        .record_with_max_timestamp(&topic, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.offset, newest.offset);

    node.close().await;
}

#[tokio::test]
async fn the_max_timestamp_is_found_before_a_later_older_batch() {
    let node = uploading_node().await;
    let topics = node.topics();
    topics
        .create(create("/skewed", "application/octet-stream"))
        .await
        .unwrap();
    for (timestamp_ms, values) in [(100, &[&b"a"[..]][..]), (500, &[b"b", b"c"])] {
        produce(
            &topics,
            "/skewed",
            Bytes::from(timed_batch(timestamp_ms, values)),
        )
        .await
        .unwrap();
    }
    let log = log_of(&topics, "/skewed").await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while node.service().extents(&log).await.unwrap().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "no upload");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    produce(&topics, "/skewed", Bytes::from(timed_batch(300, &[b"d"])))
        .await
        .unwrap();
    let topic = topics.get("/skewed").await.unwrap().unwrap();

    let newest = topics
        .record_with_max_timestamp(&topic, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(newest.offset, 1);
    assert_eq!(newest.record.timestamp_ms, 500);

    node.close().await;
}

async fn uploading_node() -> PicoNode {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let engine = s3stream::Config {
        wal_upload_interval_ms: 100,
        ..Default::default()
    };
    start_engine(1, Arc::new(sink), lookup, engine).await
}

async fn append_object(node: &PicoNode, name: &str, value: &[u8], objects: usize) {
    let topics = node.topics();
    topics
        .append(name, 0, append(&[value], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&topics, name).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while node.service().extents(&log).await.unwrap().len() < objects {
        assert!(tokio::time::Instant::now() < deadline, "no upload");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn aged_records_go_when_their_shard_is_compacted() {
    let node = uploading_node().await;
    let retention = Retention {
        ms: Some(1),
        bytes: None,
    };
    node.topics()
        .create(CreateCommand {
            retention,
            ..create("/aged", "text/plain")
        })
        .await
        .unwrap();
    append_object(&node, "/aged", b"old", 1).await;
    append_object(&node, "/aged", b"new", 2).await;
    let topic = node.topics().get("/aged").await.unwrap().unwrap();
    assert_eq!(
        node.topics()
            .watermarks(&topic, 0)
            .await
            .unwrap()
            .log_start_offset,
        0
    );

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(node.engine().compact().await > 0);

    let kept = node.topics().watermarks(&topic, 0).await.unwrap();
    assert_eq!((kept.log_start_offset, kept.high_watermark), (1, 2));
    let log = log_of(&node.topics(), "/aged").await;
    assert_eq!(node.service().extents(&log).await.unwrap().len(), 1);

    node.close().await;
}

#[tokio::test]
async fn aged_records_are_gone_for_a_reader_while_their_object_holds_mostly_other_records() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let config = NodeConfig {
        node_id: Some(1),
        node_epoch: 1,
        http_address: "http://127.0.0.1:4001".into(),
        shards: 1,
        engine: s3stream::Config {
            wal_upload_interval_ms: 100,
            ..Default::default()
        },
        ..Default::default()
    };
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(2));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(3));
    let wal = ObjectWal::new(&config.cluster_id, &config.engine.wal_config, wal_storage);
    let node = PicoNode::start(
        config,
        Arc::new(sink),
        lookup,
        object_storage,
        Arc::new(wal),
    )
    .await
    .unwrap();
    let topics = node.topics();
    let retention = Retention {
        ms: Some(1),
        bytes: None,
    };
    topics
        .create(CreateCommand {
            retention,
            ..create("/aged", "text/plain")
        })
        .await
        .unwrap();
    topics.create(create("/kept", "text/plain")).await.unwrap();

    let large = vec![b'k'; 4096];
    let (aged, kept) = tokio::join!(
        topics.append("/aged", 0, append(&[b"old"], "text/plain")),
        topics.append("/kept", 0, append(&[&large], "text/plain")),
    );
    aged.unwrap();
    kept.unwrap();
    append_object(&node, "/aged", b"new", 2).await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(node.engine().compact().await, 0);

    let topic = topics.get("/aged").await.unwrap().unwrap();
    let readable = topics.watermarks(&topic, 0).await.unwrap();
    assert_eq!((readable.log_start_offset, readable.high_watermark), (1, 2));
    let log = log_of(&topics, "/aged").await;
    assert_eq!(node.service().extents(&log).await.unwrap().len(), 2);

    let from = |offset| topics.read("/aged", 0, OffsetToken::of_record_offset(offset), 0, 0);
    let expired = from(0).await.unwrap_err();
    assert_eq!(expired.kind, picomq_server::ErrorKind::OffsetOutOfRange);
    let kept = from(1).await.unwrap();
    assert_eq!(kept.records.len(), 1);

    node.close().await;
}

#[tokio::test]
async fn records_beyond_the_byte_budget_go_when_their_shard_is_compacted() {
    let node = uploading_node().await;
    let topics = node.topics();
    topics.create(create("/sized", "text/plain")).await.unwrap();
    append_object(&node, "/sized", b"first", 1).await;
    append_object(&node, "/sized", b"second", 2).await;
    let log = log_of(&topics, "/sized").await;
    let spans = node.service().extents(&log).await.unwrap();

    topics
        .update(picomq_server::UpdateTopicCommand {
            name: "/sized".to_owned(),
            retention_bytes: Some(Some(spans[1].bytes)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(node.engine().compact().await > 0);

    let topic = topics.get("/sized").await.unwrap().unwrap();
    let kept = topics.watermarks(&topic, 0).await.unwrap();
    assert_eq!(kept.log_start_offset, spans[0].end_offset);
    assert_eq!(node.service().extents(&log).await.unwrap().len(), 1);

    node.close().await;
}

async fn grow(
    topics: &Topics,
    name: &str,
    partitions: u32,
    owners: &[i32],
) -> Result<Topic, ServiceError> {
    topics
        .update(picomq_server::UpdateTopicCommand {
            name: name.to_owned(),
            partitions: Some(partitions),
            owners: owners.to_vec(),
            ..Default::default()
        })
        .await
}

async fn move_log(from: &PicoNode, log: &Log, to: i32) {
    from.transfer(log, to).await.unwrap();
}

#[tokio::test]
async fn a_named_producer_retry_after_a_round_trip_transfer_is_deduplicated() {
    use picomq_server::types::Producer;

    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = store.sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node1 = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 1, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };

    node1
        .topics()
        .create(create("/xfer/dedup", "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node1.topics(), "/xfer/dedup").await;
    node1
        .topics()
        .append("/xfer/dedup", 0, send(b"zero", 0))
        .await
        .unwrap();

    move_log(&node1, &log, 2).await;
    let moved = node2
        .topics()
        .append("/xfer/dedup", 0, send(b"one", 1))
        .await
        .unwrap();
    assert!(moved.applied);
    move_log(&node2, &log, 1).await;

    let retried = node1
        .topics()
        .append("/xfer/dedup", 0, send(b"one", 1))
        .await
        .unwrap();
    assert!(
        !retried.applied,
        "the retry is deduplicated by the new owner"
    );
    assert_eq!(retried.producer_seq, Some(1));
    let next = node1
        .topics()
        .append("/xfer/dedup", 0, send(b"two", 2))
        .await
        .unwrap();
    assert!(next.applied);
    assert_eq!(
        values(&node1.topics(), "/xfer/dedup").await,
        ["zero", "one", "two"]
    );

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn kafka_producer_state_is_replayed_after_a_restart_even_when_the_first_append_has_no_producer()
 {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let batch = |seq: i32, count: usize| {
        let values: Vec<Vec<u8>> = (0..count).map(|i| vec![i as u8]).collect();
        let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        kafka_batch(Some((42, 0, seq)), &values)
    };

    node.topics()
        .create(create("/topics/replayed-late", "application/octet-stream"))
        .await
        .unwrap();
    produce(&node.topics(), "/topics/replayed-late", batch(0, 3))
        .await
        .unwrap();
    produce(&node.topics(), "/topics/replayed-late", batch(3, 2))
        .await
        .unwrap();
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let plain = produce(
        &node.topics(),
        "/topics/replayed-late",
        kafka_batch(None, &[b"x"]),
    )
    .await
    .unwrap();
    assert_eq!(plain.base_offset, 5);

    let retry = produce(&node.topics(), "/topics/replayed-late", batch(3, 2))
        .await
        .unwrap();
    assert!(retry.duplicate, "the retry is deduplicated after replay");
    assert_eq!(retry.base_offset, 3);
    let next = produce(&node.topics(), "/topics/replayed-late", batch(5, 1))
        .await
        .unwrap();
    assert!(!next.duplicate);
    assert_eq!(next.base_offset, 6);

    node.close().await;
}

struct CatalogFaults {
    inner: DurableSink,
    releases: std::sync::atomic::AtomicUsize,
    fences: std::sync::atomic::AtomicUsize,
    topics: std::sync::atomic::AtomicUsize,
    assigns: std::sync::atomic::AtomicUsize,
}

impl CatalogFaults {
    async fn new() -> (Arc<Self>, Arc<Lookup>) {
        Self::with_store(&Arc::new(MemoryStore::new())).await
    }

    async fn with_store(store: &Arc<MemoryStore>) -> (Arc<Self>, Arc<Lookup>) {
        let (inner, lookup) = store.sink().await;
        let sink = Self {
            inner,
            releases: std::sync::atomic::AtomicUsize::new(0),
            fences: std::sync::atomic::AtomicUsize::new(0),
            topics: std::sync::atomic::AtomicUsize::new(0),
            assigns: std::sync::atomic::AtomicUsize::new(0),
        };
        (Arc::new(sink), lookup)
    }
}

#[async_trait::async_trait]
impl CommandSink for CatalogFaults {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        let refused = |left: usize| left.checked_sub(1);
        if matches!(command, MetadataCommand::AssignShards { .. }) {
            self.assigns.fetch_add(1, Ordering::SeqCst);
        }
        if let MetadataCommand::AssignShards { assignments, .. } = &command
            && let Some(freed) = assignments.iter().find(|shard| shard.node_id.is_none())
        {
            let (shard_id, expected_epoch) = (freed.shard_id, freed.expected_epoch);
            let count = |left: &std::sync::atomic::AtomicUsize| {
                left.try_update(Ordering::SeqCst, Ordering::SeqCst, refused)
                    .is_ok()
            };
            if count(&self.releases) {
                return Err(MetadataError::Unexpected {
                    message: "release refused".into(),
                });
            }
            if count(&self.fences) {
                return Err(MetadataError::ShardFenced {
                    shard_id,
                    epoch: expected_epoch,
                    message: "fenced".into(),
                });
            }
        }
        let topic = matches!(
            command,
            MetadataCommand::PutCatalog {
                row: CatalogRow::Topic(_),
                ..
            } | MetadataCommand::DeleteCatalog {
                key: CatalogKey::Topic(_),
                ..
            }
        );
        if topic
            && self
                .topics
                .try_update(Ordering::SeqCst, Ordering::SeqCst, refused)
                .is_ok()
        {
            return Err(MetadataError::Unavailable {
                message: "topic write refused".into(),
            });
        }
        self.inner.propose(command).await
    }
}

#[tokio::test]
async fn producer_state_outlives_appends_by_a_node_that_never_read_it() {
    use picomq_server::producers::CHECKPOINT_INTERVAL;
    use picomq_server::types::Producer;

    let (node1, node2) = shared_pair().await;
    let send = |seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 0, seq).unwrap()),
        ..append(&[b"x"], "text/plain")
    };
    node1
        .topics()
        .create(create_on("/carried", 1))
        .await
        .unwrap();
    let log = log_of(&node1.topics(), "/carried").await;
    node1.topics().append("/carried", 0, send(0)).await.unwrap();

    move_log(&node1, &log, 2).await;
    let many: Vec<&[u8]> = vec![b"y"; CHECKPOINT_INTERVAL as usize];
    let plain = node2
        .topics()
        .append("/carried", 0, append(&many, "text/plain"))
        .await
        .unwrap();
    assert_eq!(
        plain.next_offset.record_offset(),
        CHECKPOINT_INTERVAL + 1,
        "control records take no offsets"
    );
    move_log(&node2, &log, 1).await;

    let retried = node1.topics().append("/carried", 0, send(0)).await.unwrap();
    assert!(!retried.applied);
    let next = node1.topics().append("/carried", 0, send(1)).await.unwrap();
    assert!(next.applied);
    assert_eq!(
        values(&node1.topics(), "/carried").await.len() as u64,
        CHECKPOINT_INTERVAL + 2
    );

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn http_producer_state_is_rebuilt_from_the_log_after_a_restart() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 2, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };

    node.topics()
        .create(create("/rebuilt", "text/plain"))
        .await
        .unwrap();
    let payloads: [&'static [u8]; 3] = [b"zero", b"one", b"two"];
    for (seq, payload) in payloads.into_iter().enumerate() {
        node.topics()
            .append("/rebuilt", 0, send(payload, seq as u64))
            .await
            .unwrap();
    }
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let retried = node
        .topics()
        .append("/rebuilt", 0, send(b"two", 2))
        .await
        .unwrap();
    assert!(
        !retried.applied,
        "the retry is deduplicated from the log alone"
    );
    assert_eq!(retried.producer_seq, Some(2));
    let stale = node
        .topics()
        .append("/rebuilt", 0, send(b"nope", 1))
        .await
        .unwrap();
    assert!(!stale.applied);
    assert!(
        node.topics()
            .append("/rebuilt", 0, send(b"three", 3))
            .await
            .unwrap()
            .applied
    );
    assert_eq!(
        values(&node.topics(), "/rebuilt").await,
        ["zero", "one", "two", "three"]
    );

    node.close().await;
}

#[tokio::test]
async fn an_http_producer_is_restored_from_any_of_its_appends_still_in_the_log() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 2, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };

    node.topics()
        .create(create("/trimmed", "text/plain"))
        .await
        .unwrap();
    let payloads: [&'static [u8]; 3] = [b"zero", b"one", b"two"];
    for (seq, payload) in payloads.into_iter().enumerate() {
        node.topics()
            .append("/trimmed", 0, send(payload, seq as u64))
            .await
            .unwrap();
    }
    assert_eq!(node.topics().trim("/trimmed", 0, 2).await.unwrap(), 2);
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let retried = node
        .topics()
        .append("/trimmed", 0, send(b"two", 2))
        .await
        .unwrap();
    assert!(!retried.applied);
    assert!(
        node.topics()
            .append("/trimmed", 0, send(b"three", 3))
            .await
            .unwrap()
            .applied
    );

    node.close().await;
}

#[tokio::test]
async fn http_producer_state_outlives_a_trim_of_all_its_records_and_a_restart() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let send = |payload: &'static [u8], seq: u64, stream_seq: &str| AppendCommand {
        producer: Some(Producer::new("p", 2, seq).unwrap()),
        stream_seq: Some(stream_seq.to_owned()),
        ..append(&[payload], "text/plain")
    };

    node.topics()
        .create(create("/emptied", "text/plain"))
        .await
        .unwrap();
    node.topics()
        .append("/emptied", 0, send(b"zero", 0, "a"))
        .await
        .unwrap();
    node.topics()
        .append("/emptied", 0, send(b"one", 1, "b"))
        .await
        .unwrap();
    assert_eq!(node.topics().trim("/emptied", 0, 2).await.unwrap(), 2);
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let retried = node
        .topics()
        .append("/emptied", 0, send(b"one", 1, "b"))
        .await
        .unwrap();
    assert!(!retried.applied);
    let regressed = node
        .topics()
        .append("/emptied", 0, send(b"two", 2, "a"))
        .await
        .unwrap_err();
    assert_eq!(regressed.kind, ErrorKind::Conflict);
    assert!(
        node.topics()
            .append("/emptied", 0, send(b"two", 2, "c"))
            .await
            .unwrap()
            .applied
    );

    node.close().await;
}

#[tokio::test]
async fn kafka_producer_state_outlives_a_trim_of_all_its_records_and_a_restart() {
    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let node = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let batch = |seq: i32, count: usize| {
        let values: Vec<Vec<u8>> = (0..count).map(|i| vec![i as u8]).collect();
        let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        kafka_batch(Some((42, 0, seq)), &values)
    };

    node.topics()
        .create(create("/topics/emptied", "application/octet-stream"))
        .await
        .unwrap();
    produce(&node.topics(), "/topics/emptied", batch(0, 3))
        .await
        .unwrap();
    produce(&node.topics(), "/topics/emptied", batch(3, 2))
        .await
        .unwrap();
    assert_eq!(
        node.topics().trim("/topics/emptied", 0, 5).await.unwrap(),
        5
    );
    node.close().await;

    let node = start_shared_node(1, 2, sink, lookup, object_storage, wal_storage).await;
    let retry = produce(&node.topics(), "/topics/emptied", batch(3, 2))
        .await
        .unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.base_offset, 3);
    let next = produce(&node.topics(), "/topics/emptied", batch(5, 1))
        .await
        .unwrap();
    assert!(!next.duplicate);
    assert_eq!(next.base_offset, 5);

    node.close().await;
}

#[tokio::test]
async fn an_http_producer_keeps_its_sequence_when_retention_passes_its_producers_row() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let start = |epoch: u64| {
        start_shared_node(
            1,
            epoch,
            sink.clone(),
            lookup.clone(),
            object_storage.clone(),
            wal_storage.clone(),
        )
    };
    let send = |seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 1, seq).unwrap()),
        ..append(&[b"x"], "text/plain")
    };

    let node = start(1).await;
    node.topics()
        .create(create("/passed", "text/plain"))
        .await
        .unwrap();
    for seq in 0..3 {
        node.topics().append("/passed", 0, send(seq)).await.unwrap();
    }
    assert_eq!(node.topics().trim("/passed", 0, 3).await.unwrap(), 3);
    for seq in 3..5 {
        node.topics().append("/passed", 0, send(seq)).await.unwrap();
    }
    node.close().await;

    let node = start(2).await;
    node.topics().append("/passed", 0, send(5)).await.unwrap();
    node.close().await;

    let node = start(3).await;
    let log = log_of(&node.topics(), "/passed").await;
    let spans = node.service().extents(&log).await.unwrap();
    assert_eq!(spans.len(), 2);
    node.topics()
        .update(picomq_server::UpdateTopicCommand {
            name: "/passed".to_owned(),
            retention_bytes: Some(Some(spans[1].bytes)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(node.engine().compact().await > 0);
    let topic = node.topics().get("/passed").await.unwrap().unwrap();
    let kept = node.topics().watermarks(&topic, 0).await.unwrap();
    assert_eq!(kept.log_start_offset, 5, "past the row's end at 3");

    let next = node.topics().append("/passed", 0, send(6)).await.unwrap();
    assert!(next.applied);
    let retried = node.topics().append("/passed", 0, send(6)).await.unwrap();
    assert!(!retried.applied);

    node.close().await;
}

#[tokio::test]
async fn a_log_keeps_a_producer_row_only_once_a_trim_needs_it_and_until_its_topic_goes() {
    use picomq_server::types::Producer;

    let node = local_node().await;
    let topics = node.topics();
    let send = |seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 1, seq).unwrap()),
        ..append(&[b"x"], "text/plain")
    };
    let row = |stream_id: u64| {
        let lookup = node.lookup().clone();
        async move { lookup.producers(stream_id).await.unwrap() }
    };

    topics.create(create("/plain", "text/plain")).await.unwrap();
    topics
        .append("/plain", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    topics.trim("/plain", 0, 1).await.unwrap();
    let plain = node.lookup().topic("plain").await.unwrap().unwrap();
    assert_eq!(row(plain.stream(0).unwrap()).await, None, "no producers");

    topics.create(create("/kept", "text/plain")).await.unwrap();
    topics.append("/kept", 0, send(0)).await.unwrap();
    let kept = node.lookup().topic("kept").await.unwrap().unwrap();
    let stream_id = kept.stream(0).unwrap();
    assert_eq!(row(stream_id).await, None, "nothing trimmed yet");

    topics.trim("/kept", 0, 1).await.unwrap();
    assert_eq!(row(stream_id).await.map(|row| row.end), Some(1));

    assert!(topics.delete("/kept").await.unwrap());
    assert_eq!(row(stream_id).await, None, "gone with its topic");

    node.close().await;
}

#[tokio::test]
async fn a_stream_seq_is_kept_when_the_log_moves() {
    let (node1, node2) = shared_pair().await;
    let send = |payload: &'static [u8], seq: &str| AppendCommand {
        stream_seq: Some(seq.to_owned()),
        ..append(&[payload], "text/plain")
    };

    node1.topics().create(create_on("/taken", 1)).await.unwrap();
    let log = log_of(&node1.topics(), "/taken").await;
    node1
        .topics()
        .append("/taken", 0, send(b"a", "a"))
        .await
        .unwrap();
    move_log(&node1, &log, 2).await;

    let taken = node2
        .topics()
        .append("/taken", 0, send(b"c", "c"))
        .await
        .unwrap();
    assert!(taken.applied);
    let regressed = node2
        .topics()
        .append("/taken", 0, send(b"b", "b"))
        .await
        .unwrap_err();
    assert_eq!(regressed.kind, ErrorKind::Conflict);
    assert_eq!(values(&node2.topics(), "/taken").await, ["a", "c"]);

    node1.close().await;
    node2.close().await;
}

async fn shared_pair() -> (PicoNode, PicoNode) {
    let store = Arc::new(MemoryStore::new());
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let (sink1, lookup1) = store.sink().await;
    let node1 = start_shared_node(
        1,
        1,
        Arc::new(sink1),
        lookup1,
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;
    (node1, node2)
}

struct AtFence {
    inner: Arc<dyn CommandSink>,
    lookup: Arc<Lookup>,
    shard: std::sync::Mutex<Option<u64>>,
    owner: std::sync::Mutex<Option<Option<i32>>>,
}

#[async_trait::async_trait]
impl CommandSink for AtFence {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        let shard = *self.shard.lock().unwrap();
        if let (MetadataCommand::FenceNode { .. }, Some(shard_id)) = (&command, shard) {
            let owner = Shards::owner(&self.lookup.local(), shard_id);
            *self.owner.lock().unwrap() = Some(owner);
        }
        self.inner.propose(command).await
    }
}

#[tokio::test]
async fn a_node_that_leaves_is_given_none_of_the_shards_it_frees() {
    let store = Arc::new(MemoryStore::new());
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let (sink1, lookup1) = store.sink().await;
    let node1 = start_shared_node(
        1,
        1,
        Arc::new(sink1),
        lookup1,
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let (sink2, lookup2) = store.sink().await;
    let leaving = Arc::new(AtFence {
        inner: Arc::new(sink2),
        lookup: lookup2.clone(),
        shard: std::sync::Mutex::new(None),
        owner: std::sync::Mutex::new(None),
    });
    let node2 =
        start_shared_node(2, 1, leaving.clone(), lookup2, object_storage, wal_storage).await;

    node2.topics().create(create_on("/left", 2)).await.unwrap();
    node2
        .topics()
        .append("/left", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/left").await;
    *leaving.shard.lock().unwrap() = Some(shard_of(&node2, &log).await);

    node2.close().await;

    assert_eq!(
        *leaving.owner.lock().unwrap(),
        Some(Some(1)),
        "the freed shard is the other node's before this one is fenced"
    );
    synced(&node2, &node1).await;
    assert_eq!(values(&node1.topics(), "/left").await, ["x"]);

    node1.close().await;
}

#[tokio::test]
async fn a_node_that_leaves_frees_the_shards_it_was_given_and_never_served() {
    let (node1, node2) = shared_pair().await;
    node1.topics().create(create_on("/given", 1)).await.unwrap();
    node1
        .topics()
        .append("/given", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node1.topics(), "/given").await;
    let shard_id = shard_of(&node1, &log).await;
    move_log(&node1, &log, 2).await;
    synced(&node1, &node2).await;

    node2.close().await;

    synced(&node2, &node1).await;
    assert_eq!(
        node1.lookup().local().shard(shard_id).node_id,
        None,
        "nothing is left in the name of the node that left"
    );
    assert_eq!(values(&node1.topics(), "/given").await, ["x"]);

    node1.close().await;
}

async fn synced(from: &PicoNode, to: &PicoNode) {
    to.lookup().wait(from.lookup().local().version()).await;
}

async fn fence(leader: &PicoNode, dead: &PicoNode) {
    let node_id = dead.node_id();
    synced(dead, leader).await;
    let heartbeats = leader.lookup().local().nodes()[&node_id].heartbeats;
    leader
        .metadata()
        .fence_node(node_id, dead.metadata().node_epoch(), heartbeats)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dead_nodes_records_are_served_by_a_survivor() {
    let (node1, node2) = shared_pair().await;
    node2
        .topics()
        .create(create_on("/orphan", 2))
        .await
        .unwrap();
    node2
        .topics()
        .append("/orphan", 0, append(&[b"a", b"b"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/orphan").await;

    fence(&node1, &node2).await;
    assert_eq!(owner_node(&node1, &log).await, None);
    let waiting = node1
        .topics()
        .append("/orphan", 0, append(&[b"early"], "text/plain"))
        .await
        .unwrap_err();
    assert_eq!(waiting.kind, ErrorKind::Transferring);

    let (_lease, leadership) = tokio::sync::watch::channel(true);
    let failover = node1.spawn_failover(leadership, Duration::from_millis(20));
    wait_until("the shard to be recovered", async || {
        owner_node(&node1, &log).await == Some(1)
    })
    .await;

    assert_eq!(values(&node1.topics(), "/orphan").await, ["a", "b"]);
    node1
        .topics()
        .append("/orphan", 0, append(&[b"c"], "text/plain"))
        .await
        .unwrap();
    assert_eq!(values(&node1.topics(), "/orphan").await, ["a", "b", "c"]);
    let zombie = node2
        .topics()
        .append("/orphan", 0, append(&[b"late"], "text/plain"))
        .await;
    assert!(zombie.is_err());
    assert_eq!(values(&node1.topics(), "/orphan").await, ["a", "b", "c"]);

    failover.stop(Duration::from_secs(5)).await;
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_fenced_node_that_no_shard_names_is_removed() {
    let (node1, node2) = shared_pair().await;
    fence(&node1, &node2).await;
    assert!(node1.lookup().local().nodes()[&2].fenced());

    let (_lease, leadership) = tokio::sync::watch::channel(true);
    let failover = node1.spawn_failover(leadership, Duration::from_millis(20));
    wait_until("the fenced node's row to be removed", async || {
        !node1.lookup().local().nodes().contains_key(&2)
    })
    .await;

    failover.stop(Duration::from_secs(5)).await;
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_recovery_that_stopped_halfway_is_finished() {
    let (node1, node2) = shared_pair().await;
    node2.topics().create(create_on("/half", 2)).await.unwrap();
    node2
        .topics()
        .append("/half", 0, append(&[b"a", b"b"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/half").await;
    fence(&node1, &node2).await;

    let shard = shard_of(&node1, &log).await;
    let row = node1.lookup().local().shard(shard);
    let raised = node1
        .metadata()
        .assign_shard(shard, Some(2), row.epoch)
        .await
        .unwrap();
    assert_eq!(node1.lookup().local().shard(shard).node_id, Some(2));
    assert_eq!(owner_node(&node1, &log).await, None);

    let (_lease, leadership) = tokio::sync::watch::channel(true);
    let failover = node1.spawn_failover(leadership, Duration::from_millis(20));
    wait_until("the shard to be recovered", async || {
        owner_node(&node1, &log).await == Some(1)
    })
    .await;

    assert_eq!(values(&node1.topics(), "/half").await, ["a", "b"]);
    assert!(node1.lookup().local().shard(shard).epoch > raised);

    failover.stop(Duration::from_secs(5)).await;
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_node_that_joins_is_handed_its_share_of_the_shards() {
    let store = Arc::new(MemoryStore::new());
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let (sink1, lookup1) = store.sink().await;
    let node1 = start_shared_node(
        1,
        1,
        Arc::new(sink1),
        lookup1,
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let names = ["/share/a", "/share/b", "/share/c", "/share/d"];
    for name in names {
        node1
            .topics()
            .create(create(name, "text/plain"))
            .await
            .unwrap();
        node1
            .topics()
            .append(name, 0, append(&[name.as_bytes()], "text/plain"))
            .await
            .unwrap();
    }
    assert_eq!(node1.shards_served(), 4);

    let (sink2, lookup2) = store.sink().await;
    let node2 =
        start_shared_node(2, 1, Arc::new(sink2), lookup2, object_storage, wal_storage).await;
    let balancing = [
        node1.spawn_balance(Duration::from_millis(10)),
        node2.spawn_balance(Duration::from_millis(10)),
    ];
    let held_by = |node_id: i32| {
        let local = node1.lookup().local();
        let held = local
            .shards()
            .values()
            .filter(|row| row.node_id == Some(node_id));
        held.count()
    };
    wait_until("node 2 to hold half the shards", async || held_by(2) == 2).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!((held_by(1), held_by(2)), (2, 2));

    synced(&node1, &node2).await;
    for name in names {
        let log = log_of(&node1.topics(), name).await;
        let node = match owner_node(&node1, &log).await {
            Some(1) => &node1,
            _ => &node2,
        };
        assert_eq!(values(&node.topics(), name).await, [name.as_bytes()]);
    }

    for task in balancing {
        task.stop(Duration::from_secs(5)).await;
    }
    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn topics_are_ranked_by_what_the_nodes_hold_of_them() {
    let node = uploading_node().await;
    let topics = node.topics();
    let overview = node.overview();
    for name in ["/big", "/small"] {
        topics.create(create(name, "text/plain")).await.unwrap();
    }
    append_object(&node, "/big", &[7u8; 4096], 1).await;
    append_object(&node, "/small", b"x", 1).await;
    let id = async |name: &str| topics.get(name).await.unwrap().unwrap().id;
    let (big, small) = (id("/big").await, id("/small").await);

    let held = overview.usage_at(1_000).await.unwrap();
    assert!(held.topics[&big].bytes > held.topics[&small].bytes);
    assert_eq!(
        (held.topics[&big].records, held.topics[&small].records),
        (1, 1)
    );
    assert!(overview.cached_at(1_000).await.is_none());

    let first = overview
        .rank_at(std::slice::from_ref(&held), 1_000)
        .await
        .unwrap();
    let by_size: Vec<TopicId> = first.by_size.iter().map(|(topic, _)| topic.id).collect();
    assert_eq!(by_size, [big, small]);
    assert!(first.by_write_rate.is_empty());
    assert!(overview.cached_at(2_000).await.is_some());
    assert!(overview.cached_at(61_000).await.is_none());

    append_object(&node, "/small", b"y", 2).await;
    assert_eq!(overview.usage_at(2_000).await.unwrap(), held);
    let later = overview.usage_at(61_000).await.unwrap();
    let second = overview.rank_at(&[later], 61_000).await.unwrap();
    let rates: Vec<(TopicId, f64)> = second
        .by_write_rate
        .iter()
        .map(|(topic, rate)| (topic.id, *rate))
        .collect();
    assert_eq!(rates, [(small, 1.0 / 60.0)]);
    assert_eq!(second.write_rate_since_ms, Some(1_000));

    assert!(topics.delete("/big").await.unwrap());
    let third = overview.rank_at(&[held], 121_000).await.unwrap();
    let by_size: Vec<TopicId> = third.by_size.iter().map(|(topic, _)| topic.id).collect();
    assert_eq!(by_size, [small]);

    node.close().await;
}

#[tokio::test]
async fn a_node_back_before_its_recovery_finished_serves_its_own_records() {
    let store = Arc::new(MemoryStore::new());
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let started = async |node_id: i32, node_epoch: u64| {
        let (sink, lookup) = store.sink().await;
        start_shared_node(
            node_id,
            node_epoch,
            Arc::new(sink),
            lookup,
            object_storage.clone(),
            wal_storage.clone(),
        )
        .await
    };
    let node1 = started(1, 1).await;
    let node2 = started(2, 1).await;
    node2.topics().create(create_on("/back", 2)).await.unwrap();
    node2
        .topics()
        .append("/back", 0, append(&[b"a", b"b"], "text/plain"))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/back").await;

    fence(&node1, &node2).await;
    let shard = shard_of(&node1, &log).await;
    let row = node1.lookup().local().shard(shard);
    let raised = node1
        .metadata()
        .assign_shard(shard, Some(2), row.epoch)
        .await
        .unwrap();

    let returned = started(2, 2).await;
    let held = returned.lookup().local().shard(shard);
    assert_eq!(held.node_id, Some(2));
    assert!(held.epoch > raised);
    assert_eq!(returned.service().shards().epoch(shard), Some(held.epoch));
    assert_eq!(values(&returned.topics(), "/back").await, ["a", "b"]);
    returned
        .topics()
        .append("/back", 0, append(&[b"c"], "text/plain"))
        .await
        .unwrap();
    assert_eq!(values(&returned.topics(), "/back").await, ["a", "b", "c"]);

    let late = node1.metadata().assign_shard(shard, None, raised).await;
    assert!(
        late.is_err(),
        "a recovery cannot free a shard its node took back"
    );

    node1.close().await;
    returned.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_log_on_a_fenced_nodes_shard_is_unavailable_until_it_is_recovered() {
    let (node1, node2) = shared_pair().await;
    node2
        .topics()
        .create(create_on("/waiting", 2))
        .await
        .unwrap();
    let log = log_of(&node2.topics(), "/waiting").await;

    fence(&node1, &node2).await;
    let owner = node1.ownership().owner_of(&log).await.unwrap();
    assert_eq!(owner.location, Location::Unavailable);
    assert!(!owner.local());
    assert_eq!(owner.node_id(), None);

    node1.close().await;
    node2.close().await;
}

#[tokio::test]
async fn a_read_after_a_trim_gives_nothing_below_the_new_start() {
    let node = local_node().await;
    let topics = node.topics();
    topics.create(create("/cut", "text/plain")).await.unwrap();
    for value in [b"a", b"b", b"c"] {
        topics
            .append("/cut", 0, append(&[value], "text/plain"))
            .await
            .unwrap();
    }
    assert_eq!(values(&topics, "/cut").await, ["a", "b", "c"]);

    let topic = topics.get("/cut").await.unwrap().unwrap();
    assert_eq!(topics.delete_records(&topic, 0, 2).await.unwrap(), 2);
    let below = topics
        .read("/cut", 0, OffsetToken::beginning(), 1 << 20, 0)
        .await;
    assert_eq!(below.unwrap_err().kind, ErrorKind::OffsetOutOfRange);
    let read = topics
        .read("/cut", 0, OffsetToken::of_record_offset(2), 1 << 20, 0)
        .await
        .unwrap();
    assert_eq!(read.records.len(), 1);
    assert_eq!(read.records[0].record.value.as_deref(), Some(&b"c"[..]));

    node.close().await;
}

#[tokio::test]
async fn a_log_is_sized_on_a_shard_its_node_owns_but_does_not_serve_yet() {
    let node = uploading_node().await;
    let topics = node.topics();
    topics.create(create("/sized", "text/plain")).await.unwrap();
    append_object(&node, "/sized", b"one", 1).await;
    let log = log_of(&topics, "/sized").await;
    let shards = node.service().shards().clone();
    let shard = shard_of(&node, &log).await;

    shards.release(shard).await.unwrap();
    assert_eq!(shards.epoch(shard), None);
    assert!(shards.owned().contains(&shard));

    let stored = node.service().stored_bytes(&[log]).await.unwrap();
    assert!(stored[0].is_some_and(|bytes| bytes > 0));
    assert_eq!(shards.epoch(shard), None, "sizing a shard does not take it");

    node.close().await;
}

#[tokio::test]
async fn a_log_dropped_from_memory_is_read_again_from_the_log() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let config = NodeConfig {
        node_id: Some(1),
        node_epoch: 1,
        log_memory_bytes: 0,
        ..Default::default()
    };
    let wal = ObjectWal::new(
        &config.cluster_id,
        &config.engine.wal_config,
        Arc::new(MemoryObjectStorage::new(1)),
    );
    let node = PicoNode::start(
        config,
        Arc::new(sink),
        lookup,
        Arc::new(MemoryObjectStorage::new(0)),
        Arc::new(wal),
    )
    .await
    .unwrap();
    let topics = node.topics();
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 0, seq).unwrap()),
        stream_seq: Some(format!("s{seq}")),
        ..append(&[payload], "text/plain")
    };
    topics
        .create(create("/dropped", "text/plain"))
        .await
        .unwrap();
    topics.create(create("/other", "text/plain")).await.unwrap();

    topics.append("/dropped", 0, send(b"a", 0)).await.unwrap();
    topics
        .append("/other", 0, append(&[b"x"], "text/plain"))
        .await
        .unwrap();

    let retried = topics.append("/dropped", 0, send(b"a", 0)).await.unwrap();
    assert!(!retried.applied);
    topics
        .append("/other", 0, append(&[b"y"], "text/plain"))
        .await
        .unwrap();
    let regressed = AppendCommand {
        stream_seq: Some("s0".into()),
        ..append(&[b"late"], "text/plain")
    };
    let conflict = topics.append("/dropped", 0, regressed).await.unwrap_err();
    assert_eq!(conflict.kind, ErrorKind::Conflict);
    let next = topics.append("/dropped", 0, send(b"b", 1)).await.unwrap();
    assert!(next.applied);

    assert_eq!(values(&topics, "/dropped").await, ["a", "b"]);
    assert_eq!(values(&topics, "/other").await, ["x", "y"]);
    node.close().await;
}

async fn three_served_shards(node: &PicoNode) -> Vec<u64> {
    let topics = node.topics();
    let mut shards = Vec::new();
    for name in ["/one", "/two", "/three"] {
        topics.create(create(name, "text/plain")).await.unwrap();
        topics
            .append(name, 0, append(&[b"x"], "text/plain"))
            .await
            .unwrap();
        shards.push(shard_of(node, &log_of(&topics, name).await).await);
    }
    shards.sort_unstable();
    shards.dedup();
    assert_eq!(shards.len(), 3);
    shards
}

#[tokio::test]
async fn a_clean_stop_frees_every_shard_in_one_commit() {
    let (sink, lookup) = CatalogFaults::new().await;
    let node = start_node(1, sink.clone(), lookup).await;
    let shards = three_served_shards(&node).await;
    let before = sink.assigns.load(Ordering::SeqCst);

    node.service().shards().release_all().await;

    assert_eq!(sink.assigns.load(Ordering::SeqCst), before + 1);
    for shard in shards {
        assert_eq!(node.lookup().local().shard(shard).node_id, None);
    }
    node.close().await;
}

#[tokio::test]
async fn a_restart_takes_its_shards_back_in_one_commit() {
    let store = Arc::new(MemoryStore::new());
    let (sink, lookup) = CatalogFaults::with_store(&store).await;
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let wal_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(1));
    let crashed = start_shared_node(
        1,
        1,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        wal_storage.clone(),
    )
    .await;
    let shards = three_served_shards(&crashed).await;
    let epochs: Vec<u64> = shards
        .iter()
        .map(|shard| lookup.local().shard(*shard).epoch)
        .collect();
    let before = sink.assigns.load(Ordering::SeqCst);

    let node = start_shared_node(1, 2, sink.clone(), lookup, object_storage, wal_storage).await;

    assert_eq!(sink.assigns.load(Ordering::SeqCst), before + 1);
    for (shard, epoch) in shards.iter().zip(epochs) {
        let row = node.lookup().local().shard(*shard);
        assert_eq!((row.node_id, row.epoch), (Some(1), epoch + 1));
    }
    for name in ["/one", "/two", "/three"] {
        assert_eq!(values(&node.topics(), name).await, ["x"]);
    }
    node.close().await;
}

async fn start_on_path(
    node_epoch: u64,
    write_path: WritePathMode,
    sink: Arc<dyn CommandSink>,
    lookup: Arc<Lookup>,
    object_storage: Arc<dyn ObjectStorageTrait>,
    wal_storage: Arc<dyn ObjectStorageTrait>,
) -> PicoNode {
    let config = NodeConfig {
        node_id: Some(1),
        node_epoch,
        write_path,
        engine: s3stream::Config {
            flush_interval_ms: 20,
            ..Default::default()
        },
        ..Default::default()
    };
    let wal = ObjectWal::new(&config.cluster_id, &config.engine.wal_config, wal_storage);
    PicoNode::start(config, sink, lookup, object_storage, Arc::new(wal))
        .await
        .unwrap()
}

#[tokio::test]
async fn records_written_directly_outlive_a_crash_with_no_wal_to_replay() {
    use picomq_server::types::Producer;

    let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
    let sink: Arc<dyn CommandSink> = Arc::new(sink);
    let object_storage: Arc<dyn ObjectStorageTrait> = Arc::new(MemoryObjectStorage::new(0));
    let crashed = start_on_path(
        1,
        WritePathMode::Direct,
        sink.clone(),
        lookup.clone(),
        object_storage.clone(),
        Arc::new(MemoryObjectStorage::new(1)),
    )
    .await;
    let send = |payload: &'static [u8], seq: u64| AppendCommand {
        producer: Some(Producer::new("p", 0, seq).unwrap()),
        ..append(&[payload], "text/plain")
    };
    let topics = crashed.topics();
    topics
        .create(create("/direct", "text/plain"))
        .await
        .unwrap();
    topics.append("/direct", 0, send(b"a", 0)).await.unwrap();
    topics.append("/direct", 0, send(b"b", 1)).await.unwrap();
    topics
        .create(create("/topics/direct", "application/octet-stream"))
        .await
        .unwrap();
    let produced = produce(
        &topics,
        "/topics/direct",
        kafka_batch(Some((42, 0, 0)), &[b"k"]),
    )
    .await
    .unwrap();
    assert_eq!(produced.base_offset, 0);
    assert_eq!(values(&topics, "/direct").await, ["a", "b"]);

    let node = start_on_path(
        2,
        WritePathMode::Direct,
        sink,
        lookup,
        object_storage,
        Arc::new(MemoryObjectStorage::new(1)),
    )
    .await;
    let topics = node.topics();

    assert_eq!(values(&topics, "/direct").await, ["a", "b"]);
    let retried = topics.append("/direct", 0, send(b"b", 1)).await.unwrap();
    assert!(!retried.applied);
    let again = produce(
        &topics,
        "/topics/direct",
        kafka_batch(Some((42, 0, 0)), &[b"k"]),
    )
    .await
    .unwrap();
    assert!(again.duplicate);
    node.close().await;
}
