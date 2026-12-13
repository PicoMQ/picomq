use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{Lease, LeaseConfig, LeaseKeeper};
use picomq_sql::SqlStore;
use tokio::sync::watch;

fn fast_config() -> LeaseConfig {
    LeaseConfig {
        ttl_ms: 200,
        check_interval: Duration::from_millis(20),
    }
}

async fn wait_for(rx: &mut watch::Receiver<bool>, want: bool) {
    tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|v| *v == want))
        .await
        .expect("leadership never changed")
        .expect("keeper dropped");
}

#[tokio::test]
async fn single_leader_and_handover_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lease.db");
    let store_a: Arc<dyn Lease> = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let store_b: Arc<dyn Lease> = Arc::new(SqlStore::sqlite(&path).await.unwrap());

    let keeper_a = LeaseKeeper::spawn(store_a, "node-a".into(), fast_config());
    let mut rx_a = keeper_a.leadership();
    wait_for(&mut rx_a, true).await;

    let keeper_b = LeaseKeeper::spawn(store_b, "node-b".into(), fast_config());
    let mut rx_b = keeper_b.leadership();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!*rx_b.borrow(), "two leaders on one lease");
    assert!(*rx_a.borrow());

    keeper_a.shutdown().await;
    wait_for(&mut rx_b, true).await;
    keeper_b.shutdown().await;
}

#[tokio::test]
async fn takeover_after_ttl_on_crash() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lease.db");
    let store_a: Arc<dyn Lease> = Arc::new(SqlStore::sqlite(&path).await.unwrap());
    let store_b: Arc<dyn Lease> = Arc::new(SqlStore::sqlite(&path).await.unwrap());

    let keeper_a = LeaseKeeper::spawn(store_a, "node-a".into(), fast_config());
    let mut rx_a = keeper_a.leadership();
    wait_for(&mut rx_a, true).await;
    drop(keeper_a);

    let keeper_b = LeaseKeeper::spawn(store_b, "node-b".into(), fast_config());
    let mut rx_b = keeper_b.leadership();
    wait_for(&mut rx_b, true).await;
    keeper_b.shutdown().await;
}
