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

use picomq_sql::SqlStore;
use picomq_sql::testing::{contract_suite, rows_suite};

const DROP: &str = "DROP TABLE IF EXISTS meta_state, meta_streams, meta_nodes, meta_transfers, \
     meta_epochs, meta_prepared, meta_stream_set_objects, meta_stream_objects, meta_destroyed, \
     meta_kv, meta_lease";

#[tokio::test]
async fn postgres_contract() {
    let Ok(url) = std::env::var("PICO_TEST_PG_URL") else {
        eprintln!("PICO_TEST_PG_URL not set; skipping postgres contract test");
        return;
    };

    // Fresh slate: the contract suite assumes an empty store.
    let admin = sqlx::PgPool::connect(&url)
        .await
        .expect("connect for cleanup");
    sqlx::query(DROP)
        .execute(&admin)
        .await
        .expect("drop tables");
    admin.close().await;

    let store = SqlStore::postgres(&url).await.expect("connect + migrate");
    contract_suite(&store).await;

    let admin = sqlx::PgPool::connect(&url)
        .await
        .expect("connect for cleanup");
    sqlx::query(DROP)
        .execute(&admin)
        .await
        .expect("drop tables");
    admin.close().await;
    rows_suite(&SqlStore::postgres(&url).await.expect("connect + migrate")).await;
}
