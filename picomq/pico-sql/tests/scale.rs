//! Scale gates for the SQL sink. Every batch pays for one SQL transaction, so
//! the gates assert that throughput is bounded by batches (fewer transactions
//! than commands) and that a cold start loads the full state from the tables.
//!
//! The default gate runs 20k creates (CI-friendly, a few seconds on SQLite
//! with full-sync durability). The 1M gate is `#[ignore]`d. Run it explicitly
//! with `cargo test -p picomq-sql --test scale -- --ignored`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use picomq_metadata::{
    CommandSink, DurableConfig, DurableSink, MetadataCommand, MetadataResult, Proposer, Store,
};
use picomq_sql::SqlStore;

const NODE: i32 = 1;
const EPOCH: u64 = 1;
/// In-flight propose fan-out. Wider than `max_batch` (256) so group commit has
/// material to coalesce.
const CONCURRENCY: usize = 1024;

fn config() -> DurableConfig {
    DurableConfig {
        poll_interval: Duration::from_millis(1),
        ..DurableConfig::default()
    }
}

async fn run_gate(total: u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scale.db");
    let store = Arc::new(SqlStore::sqlite(&path).await.unwrap());

    let (sink, views) = DurableSink::open(store.clone(), config()).await.unwrap();
    let sink = Arc::new(sink);
    sink.propose(MetadataCommand::RegisterNode {
        wal: String::new(),
        node_id: NODE,
        node_epoch: EPOCH,
        http_address: String::new(),
        slots: 1,
        protocol_addresses: Default::default(),
    })
    .await
    .unwrap();

    // Create `total` streams with CONCURRENCY proposes in flight.
    let started = Instant::now();
    let mut ids: Vec<u64> = Vec::with_capacity(total as usize);
    let mut inflight = tokio::task::JoinSet::new();
    let mut submitted = 0u64;
    while ids.len() < total as usize {
        while submitted < total && inflight.len() < CONCURRENCY {
            let sink = sink.clone();
            inflight.spawn(async move {
                sink.propose(MetadataCommand::CreateStream {
                    proposer: Proposer::new(NODE, EPOCH),
                })
                .await
                .unwrap()
                .result
            });
            submitted += 1;
        }
        match inflight
            .join_next()
            .await
            .expect("inflight not empty")
            .unwrap()
        {
            MetadataResult::Id(id) => ids.push(id),
            other => panic!("unexpected result {other:?}"),
        }
    }
    let elapsed = started.elapsed();
    let per_sec = total as f64 / elapsed.as_secs_f64();
    println!("{total} creates through DurableSink: {elapsed:?} ({per_sec:.0}/s)");

    // No creates lost or duplicated.
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len() as u64, total, "every create got a unique id");
    assert_eq!(views.load().state.streams().len() as u64, total);

    let transactions = store.version().await.unwrap();
    println!(
        "transactions for {total} commands: {transactions} ({:.1} commands/transaction)",
        total as f64 / transactions as f64
    );
    assert!(
        transactions < total / 2,
        "batching should coalesce: {transactions} transactions for {total} commands"
    );
    drop(sink);

    let started = Instant::now();
    let store = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let (sink, views) = DurableSink::open(store, config()).await.unwrap();
    println!("cold start with {total} streams: {:?}", started.elapsed());
    assert_eq!(views.load().state.streams().len() as u64, total);
    let next = sink
        .propose(MetadataCommand::CreateStream {
            proposer: Proposer::new(NODE, EPOCH),
        })
        .await
        .unwrap();
    assert_eq!(
        next.result,
        MetadataResult::Id(total),
        "id counter survived at scale"
    );
}

/// CI-friendly gate: 20k creates through the durable sink.
#[tokio::test]
async fn twenty_k_creates_gate() {
    run_gate(20_000).await;
}

/// The full 1M gate. Run explicitly in release mode (see module docs).
#[tokio::test]
#[ignore = "run explicitly: cargo test --release -p picomq-sql --test scale -- --ignored --nocapture"]
async fn million_creates_gate() {
    run_gate(1_000_000).await;
}
