//! Fault injection against a running cluster. No acknowledged write may be
//! lost or stored twice, and no healthy node may be fenced.

mod common;

use std::process::Command;
use std::time::{Duration, Instant};

use common::{
    Harness, Writer, assert_exactly_once, assert_none_twice, missing, produce, read_partitions,
    token, unique,
};
use serde_json::Value;

const PARTITIONS_PER_NODE: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Action {
    Pause,
    Resume,
    Stop,
    Start,
    Kill,
    PowerOff,
    PowerOn,
    CutMetadata,
    RestoreMetadata,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Stop => "stop",
            Self::Start => "start",
            Self::Kill => "kill",
            Self::PowerOff => "power-off",
            Self::PowerOn => "power-on",
            Self::CutMetadata => "cut-metadata",
            Self::RestoreMetadata => "restore-metadata",
        }
    }

    fn inverse(self) -> Action {
        match self {
            Self::Pause => Self::Resume,
            Self::Stop => Self::Start,
            Self::PowerOff => Self::PowerOn,
            Self::CutMetadata => Self::RestoreMetadata,
            other => panic!("{} has no inverse", other.name()),
        }
    }

    fn stops_cleanly(self) -> bool {
        matches!(self, Self::Stop | Self::PowerOff)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Target {
    Nodes(Vec<usize>),
    Metadata,
}

impl Target {
    fn scope(&self) -> &'static str {
        match self {
            Self::Nodes(_) => "node",
            Self::Metadata => "metadata",
        }
    }

    fn names(&self) -> Vec<String> {
        match self {
            Self::Nodes(ids) => ids.iter().map(|id| format!("node-{id}")).collect(),
            Self::Metadata => vec!["metadata".to_owned()],
        }
    }
}

#[derive(Clone)]
struct Faults {
    command: String,
}

impl Faults {
    fn supports(&self, action: Action, target: &Target) -> bool {
        let status = Command::new(&self.command)
            .args(["supports", action.name(), target.scope()])
            .status()
            .unwrap();

        match status.code() {
            Some(0) => true,
            Some(1) => false,
            code => panic!(
                "supports {} {} exited {code:?}",
                action.name(),
                target.scope()
            ),
        }
    }

    fn command(&self, action: Action, target: &Target) -> Command {
        let mut command = Command::new(&self.command);
        command.arg(action.name()).args(target.names());

        command
    }

    fn run(&self, action: Action, target: &Target) {
        let status = tokio::task::block_in_place(|| self.command(action, target).status().unwrap());

        assert!(status.success(), "{} {target:?} failed", action.name());
    }

    fn inject(&self, action: Action, target: Target) -> Fault {
        let fault = Fault {
            faults: self.clone(),
            action,
            target,
            undone: false,
        };
        self.run(action, &fault.target);

        fault
    }
}

struct Fault {
    faults: Faults,
    action: Action,
    target: Target,
    undone: bool,
}

impl Fault {
    fn undo(mut self) {
        self.undone = true;
        self.faults.run(self.action.inverse(), &self.target);
    }
}

impl Drop for Fault {
    fn drop(&mut self) {
        if !self.undone {
            let _ = self
                .faults
                .command(self.action.inverse(), &self.target)
                .status();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum WalKind {
    Object,
    Disk,
}

impl WalKind {
    fn named(name: &Value) -> Self {
        match name.as_str() {
            Some("object") => Self::Object,
            Some("disk") => Self::Disk,
            other => panic!("unknown WAL kind {other:?}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Row {
    epoch: i64,
    fenced: bool,
    open_streams: u64,
    wal: WalKind,
}

impl Row {
    fn open_streams_after(&self, action: Action) -> u64 {
        match self.wal {
            WalKind::Disk if !action.stops_cleanly() => self.open_streams,
            _ => 0,
        }
    }
}

struct Cluster {
    faults: Faults,
    admins: Vec<String>,
    http: reqwest::Client,
    harness: Harness,
}

fn cluster_for(faults: &[(Action, Target)], nodes: usize) -> Option<Cluster> {
    let Ok(command) = std::env::var("PICO_FAULTS") else {
        eprintln!("set PICO_FAULTS to run the chaos tests");
        return None;
    };
    let cluster = Cluster::new(Faults { command });

    let unsupported = faults
        .iter()
        .find(|(action, target)| !cluster.faults.supports(*action, target));
    if let Some((action, target)) = unsupported {
        eprintln!(
            "skipped: this cluster cannot {} a {}",
            action.name(),
            target.scope()
        );
        return None;
    }
    if cluster.admins.len() < nodes {
        eprintln!("skipped: needs {nodes} nodes");
        return None;
    }

    Some(cluster)
}

fn nodes(ids: &[usize]) -> Target {
    Target::Nodes(ids.to_vec())
}

fn node_timeout() -> Duration {
    let seconds = std::env::var("PICO_NODE_TIMEOUT_SEC")
        .map(|seconds| seconds.parse().unwrap())
        .unwrap_or(30);

    Duration::from_secs(seconds)
}

impl Cluster {
    fn new(faults: Faults) -> Self {
        let admins = std::env::var("PICO_ADMINS")
            .expect("set PICO_ADMINS to the admin URL of every node, in node id order")
            .split(',')
            .map(str::to_owned)
            .collect();

        Self {
            faults,
            admins,
            http: reqwest::Client::new(),
            harness: Harness::new(),
        }
    }

    fn ids(&self) -> Vec<usize> {
        (1..=self.admins.len()).collect()
    }

    fn partition_owners(&self) -> Vec<i32> {
        self.ids()
            .into_iter()
            .cycle()
            .take(self.admins.len() * PARTITIONS_PER_NODE)
            .map(|id| id as i32)
            .collect()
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

    async fn is_ready(&self, node: usize) -> bool {
        self.get(node, "/ready")
            .await
            .is_some_and(|ready| ready["ready"] == true)
    }

    async fn row_from(&self, asker: usize, id: usize) -> Option<Row> {
        let nodes = self.get(asker, "/admin/nodes").await?;
        nodes["items"].as_array()?.iter().find_map(|node| {
            (node["nodeId"] == id).then(|| Row {
                epoch: node["nodeEpoch"].as_i64().unwrap_or_default(),
                fenced: node["fenced"] == true,
                open_streams: node["openingCount"].as_u64().unwrap_or_default(),
                wal: WalKind::named(&node["walKind"]),
            })
        })
    }

    async fn row_from_another(&self, id: usize) -> Option<Row> {
        for asker in self.ids().into_iter().filter(|asker| *asker != id) {
            if let Some(row) = self.row_from(asker, id).await {
                return Some(row);
            }
        }
        None
    }

    async fn row(&self, id: usize) -> Row {
        self.row_from(id, id).await.unwrap()
    }

    async fn row_seen_by_another(&self, id: usize) -> Row {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(row) = self.row_from_another(id).await {
                return row;
            }

            assert!(Instant::now() < deadline, "no node answered for node {id}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn rows(&self, ids: &[usize]) -> Vec<Row> {
        let mut rows = Vec::new();
        for id in ids {
            rows.push(self.row(*id).await);
        }
        rows
    }

    fn except(&self, ids: &[usize]) -> Vec<usize> {
        self.ids()
            .into_iter()
            .filter(|id| !ids.contains(id))
            .collect()
    }

    async fn wait_ready(&self) {
        eventually(
            "every node to be ready",
            Duration::from_secs(300),
            || async {
                for node in self.ids() {
                    if !self.is_ready(node).await {
                        return false;
                    }
                }
                true
            },
        )
        .await;
    }

    async fn wait_fenced(&self, id: usize, before: Row) {
        eventually(
            &format!("node {id} to be fenced"),
            Duration::from_secs(120),
            || async {
                self.row_from_another(id)
                    .await
                    .is_some_and(|row| row.epoch == before.epoch && row.fenced)
            },
        )
        .await;
    }

    async fn wait_fenced_holding(&self, id: usize, before: Row, open_streams: u64) {
        assert!(before.open_streams > 0, "node {id} holds no open stream");

        eventually(
            &format!("node {id} to be fenced holding {open_streams} open streams"),
            Duration::from_secs(180),
            || async {
                self.row_from_another(id).await.is_some_and(|row| {
                    row.epoch == before.epoch && row.fenced && row.open_streams == open_streams
                })
            },
        )
        .await;
    }

    async fn assert_fenced_holding(&self, id: usize, before: Row, open_streams: u64) {
        let row = self.row_seen_by_another(id).await;

        assert_eq!(
            (row.epoch, row.fenced, row.open_streams),
            (before.epoch, true, open_streams),
            "node {id}"
        );
    }

    async fn wait_restarted(&self, id: usize, before: Row) {
        eventually(
            &format!("node {id} to restart"),
            Duration::from_secs(300),
            || async {
                self.row_from_another(id)
                    .await
                    .is_some_and(|row| row.epoch > before.epoch && !row.fenced)
            },
        )
        .await;
    }

    async fn assert_live_at_the_same_epoch(&self, ids: &[usize], before: &[Row]) {
        let after = self.rows(ids).await;
        let kept = before
            .iter()
            .zip(&after)
            .all(|(before, after)| after.epoch == before.epoch && !after.fenced);

        assert!(kept, "nodes {ids:?} went from {before:?} to {after:?}");
    }

    async fn release(&self, asker: usize, id: usize) -> (u16, Value) {
        let response = self
            .http
            .post(format!(
                "{}/admin/nodes/{id}/release",
                self.admins[asker - 1]
            ))
            .bearer_auth(token())
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();

        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn wait_released(&self, asker: usize, id: usize) -> u64 {
        let deadline = Instant::now() + node_timeout() * 6;
        loop {
            let (status, released) = self.release(asker, id).await;
            if status == 200 {
                return released["streams"].as_u64().unwrap();
            }

            assert!(
                Instant::now() < deadline,
                "node {id} was never released: {status} {released}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn lease_holder(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            for node in self.ids() {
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
}

struct Workload<'a> {
    cluster: &'a Cluster,
    topic: String,
    writer: Writer,
}

impl<'a> Workload<'a> {
    async fn start(cluster: &'a Cluster, name: &str) -> Self {
        Self::writing(cluster, name, Writer::start).await
    }

    async fn start_without_retries(cluster: &'a Cluster, name: &str) -> Self {
        Self::writing(cluster, name, Writer::start_without_retries).await
    }

    async fn writing(
        cluster: &'a Cluster,
        name: &str,
        writer: fn(&Harness, &str) -> Writer,
    ) -> Self {
        cluster.wait_ready().await;
        let topic = unique(name);
        cluster
            .harness
            .create_topic_on(&topic, &cluster.partition_owners())
            .await;
        let workload = Self {
            cluster,
            writer: writer(&cluster.harness, &topic),
            topic,
        };
        workload.wait_more_acknowledged().await;

        workload
    }

    async fn wait_more_acknowledged(&self) {
        let before = self.writer.acked_count();

        eventually(
            "more writes to be acknowledged",
            Duration::from_secs(180),
            || async { self.writer.acked_count() >= before + 50 },
        )
        .await;
    }

    async fn finish(self) {
        let (acked, read) = self.acknowledged_and_read().await;

        assert_exactly_once(&acked, &read);
    }

    async fn acknowledged_and_read(self) -> (Vec<String>, Vec<String>) {
        self.cluster.wait_ready().await;
        self.wait_more_acknowledged().await;
        let acked = self.writer.finish().await;

        let partitions = self.cluster.partition_owners().len() as i32;
        let read = read_partitions(&self.cluster.harness, &self.topic, partitions).await;

        (acked, read)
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

async fn a_fenced_node_loses_no_acknowledged_write(name: &str, action: Action, victims: &[usize]) {
    let needs_nodes = victims.len() + 1;
    let Some(cluster) = cluster_for(&[(action, nodes(victims))], needs_nodes) else {
        return;
    };
    let workload = Workload::start(&cluster, name).await;
    let healthy = cluster.except(victims);
    let healthy_before = cluster.rows(&healthy).await;
    let victims_before = cluster.rows(victims).await;

    let fault = cluster.faults.inject(action, nodes(victims));
    for (id, before) in victims.iter().zip(&victims_before) {
        let held = before.open_streams_after(action);
        cluster.wait_fenced_holding(*id, *before, held).await;
    }
    workload.wait_more_acknowledged().await;
    for (id, before) in victims.iter().zip(&victims_before) {
        let held = before.open_streams_after(action);
        cluster.assert_fenced_holding(*id, *before, held).await;
    }
    fault.undo();
    for (id, before) in victims.iter().zip(&victims_before) {
        cluster.wait_restarted(*id, *before).await;
    }

    workload.finish().await;
    cluster
        .assert_live_at_the_same_epoch(&healthy, &healthy_before)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_paused_node_loses_no_acknowledged_write() {
    a_fenced_node_loses_no_acknowledged_write("chaos-paused", Action::Pause, &[2]).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_powered_off_node_loses_no_acknowledged_write() {
    a_fenced_node_loses_no_acknowledged_write("chaos-powered-off", Action::PowerOff, &[2]).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_node_cut_off_from_metadata_loses_no_acknowledged_write() {
    a_fenced_node_loses_no_acknowledged_write("chaos-cut-off", Action::CutMetadata, &[2]).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn two_paused_nodes_lose_no_acknowledged_write() {
    a_fenced_node_loses_no_acknowledged_write("chaos-two-paused", Action::Pause, &[2, 3]).await;
}

async fn a_released_node_loses_no_write_acknowledged_after_the_release(name: &str, action: Action) {
    let victim = 2;
    let Some(cluster) = cluster_for(&[(action, nodes(&[victim]))], 2) else {
        return;
    };
    cluster.wait_ready().await;
    if cluster.row(victim).await.wal != WalKind::Disk {
        eprintln!("skipped: only a node with a disk WAL is released");
        return;
    }
    let workload = Workload::start_without_retries(&cluster, name).await;
    let healthy = cluster.except(&[victim]);
    let healthy_before = cluster.rows(&healthy).await;
    let before = cluster.row(victim).await;

    let fault = cluster.faults.inject(action, nodes(&[victim]));
    cluster
        .wait_fenced_holding(victim, before, before.open_streams)
        .await;
    let (early, _) = cluster.release(healthy[0], victim).await;
    let released = cluster.wait_released(healthy[0], victim).await;
    let acknowledged_before = workload.writer.acked_count();
    cluster.assert_fenced_holding(victim, before, 0).await;
    workload.wait_more_acknowledged().await;
    fault.undo();
    cluster.wait_restarted(victim, before).await;

    let (acked, read) = workload.acknowledged_and_read().await;
    let lost_after = missing(&acked[acknowledged_before..], &read);
    assert_eq!(early, 409, "a release before the node timeout is refused");
    assert_eq!(released, before.open_streams);
    assert!(
        lost_after.is_empty(),
        "writes acknowledged after the release were lost: {lost_after:?}"
    );
    assert_none_twice(&read);
    cluster
        .assert_live_at_the_same_epoch(&healthy, &healthy_before)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_paused_node_that_is_released_loses_no_write_acknowledged_after_it() {
    a_released_node_loses_no_write_acknowledged_after_the_release("chaos-released", Action::Pause)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_cut_off_node_that_is_released_loses_no_write_acknowledged_after_it() {
    a_released_node_loses_no_write_acknowledged_after_the_release(
        "chaos-cut-off-released",
        Action::CutMetadata,
    )
    .await;
}

async fn killed_nodes_lose_no_acknowledged_write(name: &str, victims: Option<&[usize]>) {
    let Some(cluster) = cluster_for(&[(Action::Kill, nodes(&[1]))], 2) else {
        return;
    };
    let victims = victims.map_or_else(|| cluster.ids(), <[usize]>::to_vec);
    let workload = Workload::start(&cluster, name).await;
    let before = cluster.rows(&victims).await;

    cluster.faults.run(Action::Kill, &nodes(&victims));
    for (id, before) in victims.iter().zip(&before) {
        cluster.wait_restarted(*id, *before).await;
    }

    workload.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_killed_node_loses_no_acknowledged_write() {
    killed_nodes_lose_no_acknowledged_write("chaos-killed", Some(&[2])).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_cluster_killed_at_once_loses_no_acknowledged_write() {
    killed_nodes_lose_no_acknowledged_write("chaos-cluster-killed", None).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_paused_lease_holder_does_not_fence_the_other_nodes() {
    let Some(cluster) = cluster_for(&[(Action::Pause, nodes(&[1]))], 2) else {
        return;
    };
    cluster.wait_ready().await;
    let lease_holder = cluster.lease_holder().await;
    let paused_before = cluster.row(lease_holder).await;
    let others = cluster.except(&[lease_holder]);
    let others_before = cluster.rows(&others).await;

    let paused = cluster.faults.inject(Action::Pause, nodes(&[lease_holder]));
    cluster.wait_fenced(lease_holder, paused_before).await;
    paused.undo();
    cluster.wait_restarted(lease_holder, paused_before).await;

    cluster
        .assert_live_at_the_same_epoch(&others, &others_before)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_metadata_outage_fences_nobody() {
    let Some(cluster) = cluster_for(&[(Action::Pause, Target::Metadata)], 2) else {
        return;
    };
    cluster.wait_ready().await;
    let ids = cluster.ids();
    let before = cluster.rows(&ids).await;

    let outage = cluster.faults.inject(Action::Pause, Target::Metadata);
    tokio::time::sleep(node_timeout() * 3 / 2).await;
    outage.undo();
    tokio::time::sleep(node_timeout()).await;

    cluster.assert_live_at_the_same_epoch(&ids, &before).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_cluster_accepts_writes_after_a_metadata_outage() {
    let Some(cluster) = cluster_for(&[(Action::Pause, Target::Metadata)], 2) else {
        return;
    };
    cluster.wait_ready().await;

    let outage = cluster.faults.inject(Action::Pause, Target::Metadata);
    tokio::time::sleep(node_timeout() / 2).await;
    outage.undo();

    let topic = unique("chaos-outage");
    cluster
        .harness
        .create_topic_on(&topic, &cluster.partition_owners())
        .await;
    let producer = cluster.harness.producer();
    for value in 0..20 {
        let payload = value.to_string();
        produce(&producer, &topic, Some(&payload), &payload).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_stopped_node_is_fenced_at_once() {
    let Some(cluster) = cluster_for(&[(Action::Stop, nodes(&[2]))], 2) else {
        return;
    };
    cluster.wait_ready().await;
    let before = cluster.row(2).await;

    let stopped = cluster.faults.inject(Action::Stop, nodes(&[2]));
    let since = Instant::now();
    cluster.wait_fenced(2, before).await;
    let elapsed = since.elapsed();
    stopped.undo();
    cluster.wait_restarted(2, before).await;

    assert!(
        elapsed < Duration::from_secs(2),
        "a clean stop fences at once, not after the node timeout"
    );
}
