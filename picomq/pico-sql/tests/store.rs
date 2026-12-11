use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{
    CatalogKey, CatalogRow, Change, Changes, CommandSink, Commit, Counters, DurableConfig,
    DurableSink, Expected, GroupRow, Keys, Listing, MetadataCommand, MetadataResult, MetadataState,
    Proposer, ShardAssignment, Since, Snapshot, Store,
};
use picomq_sql::SqlStore;
use picomq_sql::testing::{contract_suite, manifest_suite, pages_suite, rows_suite};
use s3stream::{Change as Manifest, Object, ObjectAttributes, ShardChange};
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
    pages_suite(&SqlStore::memory().await.unwrap()).await;
    manifest_suite(&SqlStore::memory().await.unwrap()).await;
}

#[tokio::test]
async fn sqlite_file_contract_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    contract_suite(&SqlStore::sqlite(&path).await.unwrap()).await;

    let reopened = SqlStore::sqlite(&path).await.unwrap();
    let groups = reopened.page(Listing::Groups, "", None, 10).await.unwrap();

    assert_eq!(reopened.version().await.unwrap(), 2);
    assert_eq!(
        groups,
        [CatalogRow::Group(GroupRow {
            name: "b".to_owned(),
            stream_id: 2,
            shard_id: 2,
        })]
    );
}

#[tokio::test]
async fn sqlite_writers_serialize_on_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("race.db");
    let a = SqlStore::sqlite(&path).await.unwrap();
    let b = SqlStore::sqlite(&path).await.unwrap();
    let write = |name: String, stream_id: u64| Commit {
        counters: Counters::default(),
        changes: Changes {
            groups: vec![Change::Put(
                name.clone(),
                GroupRow {
                    name,
                    stream_id,
                    shard_id: 0,
                },
            )],
            ..Changes::default()
        },
    };

    let keys = Keys::default();
    for round in 0..20u64 {
        let (left, right) = tokio::join!(
            a.commit(&keys, Box::new(|_| write(format!("a-{round}"), round * 2))),
            b.commit(
                &keys,
                Box::new(|_| write(format!("b-{round}"), round * 2 + 1))
            )
        );

        let mut versions = [left.unwrap(), right.unwrap()];
        versions.sort_unstable();
        assert_eq!(versions, [round * 2 + 1, round * 2 + 2]);
    }
    assert_eq!(
        a.page(Listing::Groups, "", None, 100).await.unwrap().len(),
        40
    );
}

fn register() -> MetadataCommand {
    MetadataCommand::RegisterNode {
        node_id: Some(NODE),
        node_epoch: EPOCH,
        http_address: String::new(),
        slots: 1,
        protocol_addresses: BTreeMap::new(),
        wal: String::new(),
        joining: false,
    }
}

async fn id(sink: &DurableSink, command: MetadataCommand) -> u64 {
    match sink.propose(command).await.unwrap().result {
        MetadataResult::Id(id) | MetadataResult::Epoch(id) => id,
        MetadataResult::Epochs(mut epochs) => epochs.remove(0).unwrap(),
        other => panic!("unexpected {other:?}"),
    }
}

async fn upload(sink: &DurableSink, shard_id: u64, epoch: u64) {
    let proposer = Proposer::new(NODE, EPOCH);
    let lease = MetadataCommand::PrepareObjects {
        proposer,
        count: 1,
        ttl_ms: 60_000,
        now_ms: 0,
    };
    let object_id = id(sink, lease).await;
    sink.propose(MetadataCommand::CommitShards {
        proposer,
        changes: vec![ShardChange {
            shard_id,
            epoch,
            change: Manifest {
                added: vec![Object {
                    object_id,
                    size: 100,
                    attributes: ObjectAttributes::default(),
                    first: object_id,
                    last: object_id,
                    oldest_ms: 0,
                    newest_ms: 1,
                    lowest_stream: 0,
                    highest_stream: 1 << 40,
                }],
                ..Manifest::default()
            },
        }],
        now_ms: 1,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn catch_up_and_reload_both_reach_the_writers_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    let writer: Arc<dyn Store> = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let (sink, lookup) = DurableSink::open(writer.clone(), config()).await.unwrap();
    let proposer = Proposer::new(NODE, EPOCH);

    sink.propose(register()).await.unwrap();
    sink.propose(MetadataCommand::PutCatalog {
        proposer,
        row: CatalogRow::Group(GroupRow {
            name: "orders".to_owned(),
            stream_id: 900,
            shard_id: 0,
        }),
        expected: Expected::Absent,
    })
    .await
    .unwrap();
    let behind = writer.load().await.unwrap();

    for shard_id in 0..3 {
        let take = MetadataCommand::AssignShards {
            proposer,
            assignments: vec![ShardAssignment {
                shard_id,
                node_id: Some(NODE),
                expected_epoch: 0,
            }],
        };
        let epoch = id(&sink, take).await;
        upload(&sink, shard_id, epoch).await;
    }
    sink.propose(MetadataCommand::DeleteCatalog {
        proposer,
        key: CatalogKey::Group("orders".to_owned()),
        expected: None,
    })
    .await
    .unwrap();
    let ahead = installed(writer.load().await.unwrap());
    assert_eq!(ahead.shards().len(), 3);
    assert_eq!(lookup.local().shards(), ahead.shards());

    let reader = SqlStore::sqlite(&path).await.unwrap();
    let Since::Changed {
        counters, changes, ..
    } = reader.since(behind.version).await.unwrap()
    else {
        panic!("a reader before any purge catches up by delta");
    };
    let mut caught_up = installed(behind.clone());
    caught_up.install(counters, changes.local());
    assert_eq!(caught_up, ahead);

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
    assert_eq!(installed(loaded), ahead);
    assert_eq!(reader.counts().await.unwrap().bytes, 300);
    for shard_id in 0..3 {
        assert_eq!(
            reader
                .manifest(&[shard_id])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            1
        );
    }
}

fn installed(loaded: Snapshot) -> MetadataState {
    let mut state = MetadataState::new();
    state.install(loaded.counters, loaded.changes);
    state
}

#[tokio::test]
async fn the_memory_store_keeps_manifests_like_sql() {
    manifest_suite(&picomq_metadata::MemoryStore::new()).await;
}

#[tokio::test]
async fn the_memory_store_round_trips_rows_like_sql() {
    let store = picomq_metadata::MemoryStore::new();
    rows_suite(&store).await;
}
