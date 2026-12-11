use std::sync::Arc;
use std::time::{Duration, Instant};

use picomq_metadata::{
    CommandSink, DurableConfig, DurableSink, MetadataCommand, MetadataResult, Proposer,
    ShardAssignment, Store,
};
use picomq_sql::SqlStore;
use s3stream::{Change, Object, ObjectAttributes, ShardChange};

const NODE: i32 = 1;
const EPOCH: u64 = 1;
const SHARDS: u64 = 64;
const CONCURRENCY: u64 = 1024;

fn config() -> DurableConfig {
    DurableConfig {
        poll_interval: Duration::from_millis(1),
        ..DurableConfig::default()
    }
}

fn upload(shard_id: u64, object_id: u64) -> MetadataCommand {
    MetadataCommand::CommitShards {
        proposer: Proposer::new(NODE, EPOCH),
        changes: vec![ShardChange {
            shard_id,
            epoch: 1,
            change: Change {
                added: vec![Object {
                    object_id,
                    size: 1 << 20,
                    attributes: ObjectAttributes::default(),
                    first: object_id,
                    last: object_id,
                    oldest_ms: 0,
                    newest_ms: 0,
                    lowest_stream: 0,
                    highest_stream: 1 << 40,
                }],
                ..Change::default()
            },
        }],
        now_ms: 0,
    }
}

async fn run_gate(uploads: u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scale.db");
    let store = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let (sink, _) = DurableSink::open(store.clone(), config()).await.unwrap();
    let sink = Arc::new(sink);
    sink.propose(MetadataCommand::RegisterNode {
        wal: String::new(),
        node_id: Some(NODE),
        node_epoch: EPOCH,
        http_address: String::new(),
        slots: 1,
        protocol_addresses: Default::default(),
        joining: false,
    })
    .await
    .unwrap();
    for shard_id in 0..SHARDS {
        let taken = sink
            .propose(MetadataCommand::AssignShards {
                proposer: Proposer::new(NODE, EPOCH),
                assignments: vec![ShardAssignment {
                    shard_id,
                    node_id: Some(NODE),
                    expected_epoch: 0,
                }],
            })
            .await
            .unwrap();
        assert_eq!(taken.result, MetadataResult::Epochs(vec![Ok(1)]));
    }
    sink.propose(MetadataCommand::PrepareObjects {
        proposer: Proposer::new(NODE, EPOCH),
        count: uploads,
        ttl_ms: 60_000,
        now_ms: 0,
    })
    .await
    .unwrap();
    let before = store.version().await.unwrap();

    let started = Instant::now();
    let mut next = 0;
    while next < uploads {
        let wave: Vec<_> = (next..uploads.min(next + CONCURRENCY))
            .map(|object_id| {
                let sink = sink.clone();
                tokio::spawn(
                    async move { sink.propose(upload(object_id % SHARDS, object_id)).await },
                )
            })
            .collect();
        next += CONCURRENCY;
        for upload in wave {
            upload.await.unwrap().unwrap();
        }
    }
    let elapsed = started.elapsed();
    let commits = store.version().await.unwrap() - before;
    eprintln!("{uploads} uploads in {commits} commits, {elapsed:?}");
    assert!(
        commits < uploads / 16,
        "uploads are grouped into far fewer commits: {commits}"
    );

    let counts = store.counts().await.unwrap();
    assert_eq!(counts.objects, uploads);
    assert_eq!(counts.bytes, uploads << 20);

    let cold = Instant::now();
    let loaded = store.load().await.unwrap();
    eprintln!("cold load in {:?}", cold.elapsed());
    assert_eq!(loaded.changes.nodes.len(), 1);
    assert_eq!(
        loaded.changes.shards.len(),
        usize::try_from(SHARDS).unwrap()
    );
    assert!(loaded.changes.objects.is_empty());

    let manifest = store.manifest(&[7]).await.unwrap().remove(0);
    assert_eq!(
        u64::try_from(manifest.objects.len()).unwrap(),
        uploads / SHARDS
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_k_uploads_gate() {
    run_gate(20_480).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "scale: run explicitly"]
async fn million_uploads_gate() {
    run_gate(1_048_576).await;
}
