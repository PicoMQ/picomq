use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use picomq_metadata::{
    Change, Changes, CommandSink, Counters, DurableConfig, DurableSink, MetadataCommand,
    MetadataResult, MetadataState, Proposer, Since, Store, Written,
};
use picomq_sql::SqlStore;
use picomq_sql::testing::{contract_suite, rows_suite};
use s3stream::{CommitStreamSetObjectRequest, ObjectStreamRange};
use tokio::sync::watch;

const NODE: i32 = 1;
const EPOCH: u64 = 1;

fn config() -> DurableConfig {
    DurableConfig {
        poll_interval: Duration::from_millis(1),
        ..DurableConfig::default()
    }
}

#[tokio::test]
async fn sqlite_memory_contract() {
    contract_suite(&SqlStore::memory().await.unwrap()).await;
}

#[tokio::test]
async fn sqlite_rows_round_trip() {
    rows_suite(&SqlStore::memory().await.unwrap()).await;
}

#[tokio::test]
async fn sqlite_file_contract_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    contract_suite(&SqlStore::sqlite(&path).await.unwrap()).await;

    let loaded = SqlStore::sqlite(&path).await.unwrap().load().await.unwrap();

    assert_eq!(loaded.version, 3);
    assert_eq!(loaded.changes.kv.len(), 2);
}

#[tokio::test]
async fn sqlite_writers_serialize_on_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("race.db");
    let a = SqlStore::sqlite(&path).await.unwrap();
    let b = SqlStore::sqlite(&path).await.unwrap();
    let write = |name: String| Written {
        counters: Counters::default(),
        changes: Changes {
            kv: vec![Change::Put(name, Bytes::from_static(b"x"))],
            ..Changes::default()
        },
    };

    for round in 0..20u64 {
        let (left, right) = tokio::join!(
            a.commit(round * 2, Box::new(|_| write(format!("a-{round}")))),
            b.commit(round * 2, Box::new(|_| write(format!("b-{round}"))))
        );

        let mut versions = [left.unwrap(), right.unwrap()];
        versions.sort_unstable();
        assert_eq!(versions, [round * 2 + 1, round * 2 + 2]);
    }
    assert_eq!(a.load().await.unwrap().changes.kv.len(), 40);
}

fn register() -> MetadataCommand {
    MetadataCommand::RegisterNode {
        node_id: NODE,
        node_epoch: EPOCH,
        http_address: String::new(),
        slots: 1,
        protocol_addresses: BTreeMap::new(),
        wal: String::new(),
    }
}

async fn id(sink: &DurableSink, command: MetadataCommand) -> u64 {
    match sink.propose(command).await.unwrap().result {
        MetadataResult::Id(id) => id,
        other => panic!("unexpected {other:?}"),
    }
}

async fn write_objects(sink: &DurableSink, streams: &[u64]) {
    let proposer = Proposer::new(NODE, EPOCH);
    for &stream_id in streams {
        let object_id = id(
            sink,
            MetadataCommand::PrepareObject {
                proposer,
                count: 1,
                ttl_ms: 60_000,
                now_ms: 0,
            },
        )
        .await;
        sink.propose(MetadataCommand::CommitStreamSetObject {
            proposer,
            request: CommitStreamSetObjectRequest {
                object_id,
                object_size: 100,
                stream_ranges: vec![ObjectStreamRange {
                    stream_id,
                    epoch: 1,
                    start_offset: 0,
                    end_offset: 10,
                    size: 100,
                }],
                ..CommitStreamSetObjectRequest::default()
            },
            now_ms: 1,
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn catch_up_and_reload_both_reach_the_writers_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    let writer: Arc<dyn Store> = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let (sink, views) = DurableSink::open(writer.clone(), config()).await.unwrap();
    let proposer = Proposer::new(NODE, EPOCH);

    sink.propose(register()).await.unwrap();
    let mut streams = Vec::new();
    for _ in 0..3 {
        let stream_id = id(&sink, MetadataCommand::CreateStream { proposer }).await;
        sink.propose(MetadataCommand::OpenStream {
            proposer,
            stream_id,
            epoch: 1,
        })
        .await
        .unwrap();
        streams.push(stream_id);
    }
    sink.propose(MetadataCommand::PutKv {
        proposer,
        key: "topic/a".to_owned(),
        value: Bytes::from_static(b"a"),
    })
    .await
    .unwrap();
    let behind = views.load();

    write_objects(&sink, &streams).await;
    sink.propose(MetadataCommand::DeleteKv {
        proposer,
        key: "topic/a".to_owned(),
    })
    .await
    .unwrap();
    let ahead = views.load();

    let reader = SqlStore::sqlite(&path).await.unwrap();
    let Since::Changed {
        counters, changes, ..
    } = reader.since(behind.version).await.unwrap()
    else {
        panic!("a reader before any purge catches up by delta");
    };
    let mut caught_up = behind.state.clone();
    caught_up.install(counters, changes);
    assert_eq!(caught_up, ahead.state);

    let (_leader, leadership) = watch::channel(true);
    let purging = sink.spawn_purge(leadership, Duration::from_millis(5));
    let loaded = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Since::Reloaded(loaded) = reader.since(behind.version).await.unwrap() {
                return loaded;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the purge never passed the reader");
    purging.abort();
    let mut reloaded = MetadataState::new();
    reloaded.install(loaded.counters, loaded.changes);
    assert_eq!(reloaded, ahead.state);
    for stream_id in &streams {
        assert_eq!(reloaded.stream_bytes(*stream_id), 100);
    }
}
