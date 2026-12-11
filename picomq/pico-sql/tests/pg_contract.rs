//! Postgres contract test. The same behavioral suite the SQLite backends
//! pass, run against a real Postgres when `PICO_TEST_PG_URL` is set, e.g.:
//!
//! ```text
//! PICO_TEST_PG_URL=postgres://user:pass@localhost:5432/picomq \
//!     cargo test -p picomq-sql --test pg_contract
//! ```
//!
//! Skipped (pass, with a note) when the variable is absent, so CI without a
//! database stays green. The test WIPES the metadata tables first.
//! Point it at a dedicated test database.

use std::time::Duration;

use picomq_metadata::{Change, Changes, Commit, Keys, ObjectRow, ShardRow, Store};
use picomq_sql::SqlStore;
use picomq_sql::testing::{contract_suite, manifest_suite, pages_suite, rows_suite};
use s3stream::ObjectAttributes;

const DROP: &str = "DROP TABLE IF EXISTS pico_meta, pico_shards, pico_nodes, pico_prepared, \
     pico_objects, pico_trims, pico_destroyed, pico_topics, pico_groups, \
     pico_tokens, pico_producers, \
     pico_lease";

async fn fresh(url: &str) -> SqlStore {
    let admin = sqlx::PgPool::connect(url)
        .await
        .expect("connect for cleanup");
    sqlx::query(DROP)
        .execute(&admin)
        .await
        .expect("drop tables");
    admin.close().await;
    SqlStore::postgres(url).await.expect("connect + migrate")
}

#[tokio::test]
async fn postgres_contract() {
    let Ok(url) = std::env::var("PICO_TEST_PG_URL") else {
        eprintln!("PICO_TEST_PG_URL not set; skipping postgres contract test");
        return;
    };

    contract_suite(&fresh(&url).await).await;
    rows_suite(&fresh(&url).await).await;
    pages_suite(&fresh(&url).await).await;
    manifest_suite(&fresh(&url).await).await;
    only_changes_to_notified_tables_notify(&fresh(&url).await).await;
}

async fn write(store: &SqlStore, changes: Changes) -> u64 {
    store
        .commit(
            &Keys::default(),
            Box::new(move |loaded| Commit {
                counters: loaded.counters,
                changes,
            }),
        )
        .await
        .unwrap()
}

async fn only_changes_to_notified_tables_notify(store: &SqlStore) {
    let shard = |node_id, epoch| Changes {
        shards: vec![Change::Put(
            71,
            ShardRow {
                shard_id: 71,
                node_id: Some(node_id),
                epoch,
            },
        )],
        ..Changes::default()
    };
    let object = |object_id| Changes {
        objects: vec![Change::Put(
            (71, object_id),
            ObjectRow {
                shard_id: 71,
                object_id,
                size: 10,
                attributes: ObjectAttributes::default(),
                first: object_id,
                last: object_id,
                oldest_ms: 0,
                newest_ms: 0,
                lowest_stream: 0,
                highest_stream: 1 << 40,
            },
        )],
        ..Changes::default()
    };
    let mut versions = store.versions().expect("postgres notifies");
    let quiet = Duration::from_millis(300);
    let limit = Duration::from_secs(5);

    let taken = write(store, shard(1, 1)).await;
    let reached = versions.wait_for(|version| *version >= taken);
    tokio::time::timeout(limit, reached).await.unwrap().unwrap();
    versions.borrow_and_update();

    write(store, object(1)).await;
    write(store, object(2)).await;
    assert!(
        tokio::time::timeout(quiet, versions.changed())
            .await
            .is_err()
    );

    let moved = write(store, shard(2, 2)).await;
    tokio::time::timeout(limit, versions.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*versions.borrow_and_update(), moved);
}
