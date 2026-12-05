//! Fault injection against a running cluster. No acknowledged write may be
//! lost or stored twice, and no healthy node may be fenced.
//!
//! `PICO_FAULTS` is the command that injects a fault, run as
//! `$PICO_FAULTS <action> <target>` with a target of `node-<id>` or
//! `metadata`, and as `$PICO_FAULTS supports <action>`. `PICO_ADMINS` lists
//! the admin URL of every node in node id order.

mod common;

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{
    Harness, assert_exactly_once, produce, read_partitions, token, unique, write_continuously,
};
use serde_json::Value;

const PARTITIONS: i32 = 6;

struct Cluster {
    faults: String,
    admins: Vec<String>,
    http: reqwest::Client,
    harness: Harness,
}

fn node(id: usize) -> String {
    format!("node-{id}")
}

fn cluster_with(actions: &[&str], nodes: usize) -> Option<Cluster> {
    let Some(cluster) = Cluster::from_env() else {
        eprintln!("set PICO_FAULTS to run the chaos tests");
        return None;
    };
    if let Some(action) = actions.iter().find(|action| !cluster.supports(action)) {
        eprintln!("skipped: this cluster cannot {action}");
        return None;
    }
    if cluster.admins.len() < nodes {
        eprintln!("skipped: needs {nodes} nodes");
        return None;
    }

    Some(cluster)
}

impl Cluster {
    fn from_env() -> Option<Self> {
        let faults = std::env::var("PICO_FAULTS").ok()?;
        let admins = std::env::var("PICO_ADMINS")
            .unwrap_or_else(|_| "http://127.0.0.1:9090,http://127.0.0.1:9091".into())
            .split(',')
            .map(str::to_owned)
            .collect();

        Some(Self {
            faults,
            admins,
            http: reqwest::Client::new(),
            harness: Harness::new(),
        })
    }

    fn nodes(&self) -> std::ops::RangeInclusive<usize> {
        1..=self.admins.len()
    }

    fn other_than(&self, id: usize) -> usize {
        self.nodes().find(|node| *node != id).unwrap()
    }

    fn supports(&self, action: &str) -> bool {
        Command::new(&self.faults)
            .args(["supports", action])
            .status()
            .unwrap()
            .success()
    }

    fn fault(&self, action: &str, target: &str) {
        let status = Command::new(&self.faults)
            .args([action, target])
            .status()
            .unwrap();
        assert!(status.success(), "{action} {target} failed");
    }

    async fn get(&self, node: usize, path: &str) -> Option<Value> {
        let response = self
            .http
            .get(format!("{}{path}", self.admins[node - 1]))
            .bearer_auth(token())
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .ok()?;
        response.json().await.ok()
    }

    async fn ready(&self, node: usize) -> bool {
        self.get(node, "/ready")
            .await
            .is_some_and(|ready| ready["ready"] == true)
    }

    /// Node `id`'s row as `asker` sees it: (epoch, fenced).
    async fn row(&self, asker: usize, id: usize) -> Option<(i64, bool)> {
        let nodes = self.get(asker, "/admin/nodes").await?;
        nodes["items"].as_array()?.iter().find_map(|node| {
            (node["nodeId"] == id).then(|| {
                (
                    node["nodeEpoch"].as_i64().unwrap_or_default(),
                    node["fenced"] == true,
                )
            })
        })
    }

    async fn seen(&self, id: usize) -> Option<(i64, bool)> {
        for asker in self.nodes().filter(|asker| *asker != id) {
            if let Some(row) = self.row(asker, id).await {
                return Some(row);
            }
        }
        None
    }

    async fn epoch(&self, id: usize) -> i64 {
        self.row(id, id).await.unwrap().0
    }

    async fn all_ready(&self) {
        eventually(
            "every node to be ready",
            Duration::from_secs(300),
            || async {
                for node in self.nodes() {
                    if !self.ready(node).await {
                        return false;
                    }
                }
                true
            },
        )
        .await;
    }

    async fn fenced(&self, id: usize, epoch: i64) {
        eventually(
            &format!("node {id} to be fenced"),
            Duration::from_secs(120),
            || async { self.seen(id).await == Some((epoch, true)) },
        )
        .await;
    }

    async fn restarted(&self, id: usize, epoch: i64) {
        eventually(
            &format!("node {id} to restart"),
            Duration::from_secs(300),
            || async {
                self.seen(id)
                    .await
                    .is_some_and(|(now, fenced)| now > epoch && !fenced)
            },
        )
        .await;
    }

    /// The node holding the maintenance lease, which runs failover.
    async fn leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            for node in self.nodes() {
                if let Some(cluster) = self.get(node, "/admin/cluster").await
                    && cluster["leaseHolder"] == true
                {
                    return node;
                }
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for a lease holder"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn written_through(&self, name: &str, fault: impl AsyncFnOnce()) {
        self.all_ready().await;
        let topic = unique(name);
        self.harness.create_topic(&topic, PARTITIONS).await;
        let stop = Arc::new(AtomicBool::new(false));
        let writer = write_continuously(&self.harness, &topic, stop.clone());
        tokio::time::sleep(Duration::from_secs(2)).await;

        fault().await;

        self.all_ready().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.store(true, Ordering::SeqCst);
        let acked = writer.await.unwrap();
        assert!(!acked.is_empty());

        let read = read_partitions(&self.harness, &topic, PARTITIONS, acked.len()).await;
        assert_exactly_once(&acked, &read);
    }
}

async fn eventually<F, Fut>(what: &str, timeout: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_paused_node_loses_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["pause", "resume"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let epoch = cluster.epoch(2).await;
    let healthy = cluster.epoch(1).await;

    cluster
        .written_through("chaos-paused", async || {
            cluster.fault("pause", &node(2));
            cluster.fenced(2, epoch).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            cluster.fault("resume", &node(2));
        })
        .await;

    assert_eq!(cluster.seen(1).await, Some((healthy, false)));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_killed_node_loses_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["kill"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let epoch = cluster.epoch(2).await;

    cluster
        .written_through("chaos-killed", async || {
            cluster.fault("kill", &node(2));
            cluster.restarted(2, epoch).await;
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_powered_off_node_loses_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["power-off", "power-on"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let epoch = cluster.epoch(2).await;

    cluster
        .written_through("chaos-powered-off", async || {
            cluster.fault("power-off", &node(2));
            cluster.fenced(2, epoch).await;
            cluster.fault("power-on", &node(2));
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_node_cut_off_from_metadata_loses_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["cut-metadata", "restore-metadata"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let epoch = cluster.epoch(2).await;

    cluster
        .written_through("chaos-cut-off", async || {
            cluster.fault("cut-metadata", &node(2));
            cluster.fenced(2, epoch).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
            cluster.fault("restore-metadata", &node(2));
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn two_paused_nodes_lose_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["pause", "resume"], 3) else {
        return;
    };
    cluster.all_ready().await;
    let epochs = [cluster.epoch(2).await, cluster.epoch(3).await];

    cluster
        .written_through("chaos-two-paused", async || {
            cluster.fault("pause", &node(2));
            cluster.fault("pause", &node(3));
            cluster.fenced(2, epochs[0]).await;
            cluster.fenced(3, epochs[1]).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            cluster.fault("resume", &node(2));
            cluster.fault("resume", &node(3));
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_cluster_killed_at_once_loses_no_acknowledged_write() {
    let Some(cluster) = cluster_with(&["kill"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let mut epochs = Vec::new();
    for id in cluster.nodes() {
        epochs.push(cluster.epoch(id).await);
    }

    cluster
        .written_through("chaos-cluster-killed", async || {
            for id in cluster.nodes() {
                cluster.fault("kill", &node(id));
            }
            for (id, epoch) in cluster.nodes().zip(&epochs) {
                cluster.restarted(id, *epoch).await;
            }
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_paused_leader_does_not_fence_the_node_that_replaced_it() {
    let Some(cluster) = cluster_with(&["pause", "resume"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let leader = cluster.leader().await;
    let survivor = cluster.other_than(leader);
    let survivor_epoch = cluster.epoch(survivor).await;

    cluster.fault("pause", &node(leader));
    eventually(
        "the paused leader to be fenced",
        Duration::from_secs(90),
        || async { cluster.seen(leader).await.is_some_and(|(_, fenced)| fenced) },
    )
    .await;
    cluster.fault("resume", &node(leader));

    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        cluster.row(survivor, survivor).await,
        Some((survivor_epoch, false)),
        "the node that took over must stay live"
    );
    assert!(cluster.ready(survivor).await);
    cluster.all_ready().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_metadata_outage_fences_nobody() {
    let Some(cluster) = cluster_with(&["pause", "resume"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let mut before = Vec::new();
    for id in cluster.nodes() {
        before.push(cluster.row(1, id).await);
    }

    cluster.fault("pause", "metadata");
    tokio::time::sleep(Duration::from_secs(15)).await;
    cluster.fault("resume", "metadata");

    tokio::time::sleep(Duration::from_secs(10)).await;
    let mut after = Vec::new();
    for id in cluster.nodes() {
        after.push(cluster.row(1, id).await);
    }
    assert_eq!(
        after, before,
        "no node is fenced or restarted by the outage"
    );

    let topic = unique("chaos-outage");
    cluster.harness.create_topic(&topic, PARTITIONS).await;
    let producer = cluster.harness.producer();
    for value in 0..20 {
        let payload = value.to_string();
        produce(&producer, &topic, Some(&payload), &payload).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_stopped_node_hands_off_at_once() {
    let Some(cluster) = cluster_with(&["stop", "start"], 2) else {
        return;
    };
    cluster.all_ready().await;
    let epoch = cluster.epoch(2).await;

    cluster.fault("stop", &node(2));
    let stopped = Instant::now();
    cluster.fenced(2, epoch).await;
    assert!(
        stopped.elapsed() < Duration::from_secs(2),
        "a clean stop fences at once, not after the node timeout"
    );

    cluster.fault("start", &node(2));
    cluster.all_ready().await;
}
