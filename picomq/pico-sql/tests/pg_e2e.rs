//! Postgres sink e2e. The DurableSink behaviors that matter in the clustered
//! posture, against a real Postgres when `PICO_TEST_PG_URL` is set:
//!
//! ```text
//! PICO_TEST_PG_URL=postgres://user:pass@localhost:5432/picomq \
//!     cargo test -p picomq-sql --test pg_e2e
//! ```
//!
//! Skipped (pass, with a note) when the variable is absent. WIPES the
//! metadata tables first. Point it at a dedicated test database.

use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{
    CommandSink, DurableConfig, DurableSink, LeaseConfig, LeaseKeeper, MetadataCommand,
    MetadataResult, Proposer,
};
use picomq_sql::SqlStore;

fn config() -> DurableConfig {
    DurableConfig {
        poll_interval: Duration::from_millis(5),
        ..DurableConfig::default()
    }
}

fn register(node_id: i32, node_epoch: u64) -> MetadataCommand {
    MetadataCommand::RegisterNode {
        wal: String::new(),
        node_id,
        node_epoch,
        http_address: String::new(),
        slots: 1,
        protocol_addresses: Default::default(),
    }
}

#[tokio::test]
async fn postgres_sink_multi_writer_and_lease() {
    let Ok(url) = std::env::var("PICO_TEST_PG_URL") else {
        eprintln!("PICO_TEST_PG_URL not set; skipping postgres e2e");
        return;
    };

    let admin = sqlx::PgPool::connect(&url)
        .await
        .expect("connect for cleanup");
    sqlx::query(
        "DROP TABLE IF EXISTS meta_state, meta_streams, meta_nodes, meta_transfers, meta_epochs, \
         meta_prepared, meta_stream_set_objects, meta_stream_objects, meta_destroyed, meta_kv, \
         meta_lease",
    )
    .execute(&admin)
    .await
    .expect("drop tables");
    admin.close().await;

    // Two independent sinks (two "nodes") over the same database.
    let store_a = Arc::new(SqlStore::postgres(&url).await.unwrap());
    let store_b = Arc::new(SqlStore::postgres(&url).await.unwrap());
    let (sink_a, views_a) = DurableSink::open(store_a.clone(), config()).await.unwrap();
    let (sink_b, views_b) = DurableSink::open(store_b.clone(), config()).await.unwrap();
    let (sink_a, sink_b) = (Arc::new(sink_a), Arc::new(sink_b));

    sink_a.propose(register(1, 10)).await.unwrap();
    sink_b.propose(register(2, 20)).await.unwrap();

    // Concurrent multi-writer creates: unique ids, nothing lost.
    let mut handles = Vec::new();
    for i in 0..60u32 {
        let (sink, node_id, node_epoch) = if i % 2 == 0 {
            (sink_a.clone(), 1, 10)
        } else {
            (sink_b.clone(), 2, 20)
        };
        handles.push(tokio::spawn(async move {
            sink.propose(MetadataCommand::CreateStream {
                proposer: Proposer::new(node_id, node_epoch),
            })
            .await
            .unwrap()
            .result
        }));
    }
    let mut ids = Vec::new();
    for handle in handles {
        match handle.await.unwrap() {
            MetadataResult::Id(id) => ids.push(id),
            other => panic!("unexpected result {other:?}"),
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..60).collect::<Vec<u64>>());

    // Both replicas converge.
    let target = views_a.load().version.max(views_b.load().version);
    let view_a = views_a.wait_version(target).await;
    let view_b = views_b.wait_version(target).await;
    assert_eq!(view_a.state, view_b.state);
    assert_eq!(view_a.state.streams().len(), 60);

    // Lease election on Postgres: exactly one leader, clean handover.
    let lease_config = LeaseConfig {
        ttl_ms: 1_000,
        check_interval: Duration::from_millis(50),
    };
    let keeper_a = LeaseKeeper::spawn(store_a.clone(), "node-a".into(), lease_config.clone());
    let mut rx_a = keeper_a.leadership();
    tokio::time::timeout(Duration::from_secs(5), rx_a.wait_for(|v| *v))
        .await
        .expect("a never became leader")
        .unwrap();
    let keeper_b = LeaseKeeper::spawn(store_b.clone(), "node-b".into(), lease_config);
    let mut rx_b = keeper_b.leadership();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!*rx_b.borrow(), "two leaders on one lease");
    keeper_a.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), rx_b.wait_for(|v| *v))
        .await
        .expect("b never took over")
        .unwrap();
    keeper_b.shutdown().await;

    // Restart: a fresh sink loads the tables.
    drop(sink_a);
    drop(sink_b);
    let store = Arc::new(SqlStore::postgres(&url).await.unwrap());
    let (sink, views) = DurableSink::open(store, config()).await.unwrap();
    assert_eq!(views.load().state.streams().len(), 60);
    let next = sink
        .propose(MetadataCommand::CreateStream {
            proposer: Proposer::new(1, 10),
        })
        .await
        .unwrap();
    assert_eq!(
        next.result,
        MetadataResult::Id(60),
        "id counter survived restart"
    );

    let quiet = DurableConfig {
        fallback_interval: Duration::from_secs(60),
        ..config()
    };
    let other = Arc::new(SqlStore::postgres(&url).await.unwrap());
    let (_other, other_views) = DurableSink::open(other, quiet).await.unwrap();
    let written = sink
        .propose(MetadataCommand::CreateStream {
            proposer: Proposer::new(1, 10),
        })
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        other_views.wait_version(written.version),
    )
    .await
    .expect("a commit notifies the other node well before its fallback poll");
}
