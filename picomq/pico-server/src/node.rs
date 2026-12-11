//! Node assembly: metadata plane + s3stream engine + topics over logs.
//!
//! Intentionally not here: the metadata layer is a
//! [`picomq_metadata::CommandSink`] the host constructs (a
//! `DurableSink` over a store) and owns, including its shutdown and any lease
//! keeper.

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_auth::Authorizer;
use picomq_metadata::{
    CommandSink, Lookup, Manifest, MetadataError, MetadataNodeHandle, NodeRow, Registration,
    ShardRow,
};
use s3stream::{
    Adaptive, Always, Budget, Config, Error as StreamError, Memory, ObjectStorageTrait,
    S3StreamBuilder, S3StreamEngine, StorageFailureHandler, Utilization, WalError, WritePath,
    WritePolicy,
};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::auth::TokenService;
use crate::balance::Balance;
use crate::error::ServiceError;
use crate::failover::{Factory, Failover};
use crate::group::GroupCoordinator;
use crate::leadership;
use crate::log::Log;
use crate::overview::Overview;
use crate::ownership::MetadataOwnershipService;
use crate::page::Page;
use crate::requests::RequestMemory;
use crate::retention::TopicRetention;
use crate::service::S3StreamService;
use crate::shards::Shards;
use crate::task::Task;
use crate::topics::Topics;
use crate::utilization;
use crate::waiter::StreamWaiterRegistry;
use crate::wal::Wal;

const SWEEP_BATCH: usize = 2000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePathMode {
    Wal,
    Direct,
    Auto,
}

impl WritePathMode {
    fn policy(self) -> Arc<dyn WritePolicy> {
        match self {
            WritePathMode::Wal => Arc::new(Always(WritePath::Wal)),
            WritePathMode::Direct => Arc::new(Always(WritePath::Direct)),
            WritePathMode::Auto => Arc::new(Adaptive::default()),
        }
    }
}

/// Node identity and engine tuning the host passes in.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node_id: Option<i32>,
    /// The requested epoch. The node runs at the epoch its registration is
    /// assigned, at least one past every earlier incarnation.
    pub node_epoch: u64,
    /// Advertised address, used for redirects.
    pub http_address: String,
    /// Placement weight.
    pub slots: u32,
    /// Advertised addresses of additional wire protocols, keyed by protocol
    /// name (e.g. `"kafka"`).
    pub protocol_addresses: std::collections::BTreeMap<String, String>,
    pub cluster_id: String,
    pub heartbeat_interval: Duration,
    /// How long a node may go without a heartbeat before the cluster fences
    /// it.
    pub node_timeout: Duration,
    pub joining: bool,
    pub max_groups: usize,
    pub log_memory_bytes: usize,
    pub request_memory_bytes: u64,
    pub write_path: WritePathMode,
    pub shards: u64,
    pub engine: Config,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            node_id: Some(1),
            node_epoch: 1,
            http_address: "http://127.0.0.1:4437".to_owned(),
            slots: 1,
            protocol_addresses: Default::default(),
            cluster_id: "picomq".to_owned(),
            heartbeat_interval: Duration::from_secs(5),
            node_timeout: Duration::from_secs(30),
            joining: false,
            max_groups: crate::group::DEFAULT_MAX_GROUPS,
            log_memory_bytes: crate::memory::DEFAULT_LOG_MEMORY_BYTES,
            request_memory_bytes: crate::requests::DEFAULT_REQUEST_MEMORY_BYTES,
            write_path: WritePathMode::Wal,
            shards: 256,
            engine: Config::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeMemory {
    pub engine: Memory,
    pub log_memory: Budget,
    pub metadata_cache: Budget,
    pub requests: Budget,
}

impl NodeMemory {
    pub fn budgets(&self) -> Vec<(&'static str, Budget)> {
        let own = [
            ("log_memory", self.log_memory),
            ("metadata_cache", self.metadata_cache),
            ("requests", self.requests),
        ];

        self.engine.budgets().into_iter().chain(own).collect()
    }
}

pub struct PicoNode {
    config: NodeConfig,
    handle: MetadataNodeHandle,
    lookup: Arc<Lookup>,
    engine: Arc<S3StreamEngine>,
    wal: Arc<dyn Wal>,
    manifest: Manifest,
    service: Arc<S3StreamService>,
    topics: Arc<Topics>,
    ownership: Arc<MetadataOwnershipService>,
    groups: Arc<GroupCoordinator>,
    tokens: Arc<TokenService>,
    overview: Arc<Overview>,
    requests: Arc<RequestMemory>,
    liveness: tokio::task::JoinHandle<()>,
    sampler: tokio::task::JoinHandle<()>,
    state: watch::Sender<NodeState>,
}

/// Whether a node can still serve, and what its stop has to do.
///
/// | state     | `Fence`  | `Failure` | `close`                                   |
/// |-----------|----------|-----------|-------------------------------------------|
/// | `Running` | `Fenced` | `Failed`  | gives up its slots and shards, fences itself |
/// | `Fenced`  | `Fenced` | `Fenced`  | nothing: the cluster replays its WAL      |
/// | `Failed`  | `Fenced` | `Failed`  | fences itself, so its WAL is replayed now |
///
/// A failed node cannot upload, so it has no shard to give up: everything
/// it acknowledged is in its WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    Running,
    Fenced,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeEvent {
    Fence,
    Failure,
}

impl NodeState {
    fn on(self, event: NodeEvent) -> NodeState {
        match (self, event) {
            (_, NodeEvent::Fence) => NodeState::Fenced,
            (NodeState::Fenced, NodeEvent::Failure) => NodeState::Fenced,
            (NodeState::Running | NodeState::Failed, NodeEvent::Failure) => NodeState::Failed,
        }
    }
}

fn record(state: &watch::Sender<NodeState>, event: NodeEvent) {
    state.send_modify(|current| *current = current.on(event));
}

impl PicoNode {
    /// Registers the node, starts its heartbeat, then opens its WAL at the
    /// assigned epoch, takes back the shards it held and replays the WAL
    /// into them, so a slow recovery never looks like a silent node.
    pub async fn start(
        config: NodeConfig,
        sink: Arc<dyn CommandSink>,
        lookup: Arc<Lookup>,
        object_storage: Arc<dyn ObjectStorageTrait>,
        wal: Arc<dyn Wal>,
    ) -> Result<Self, ServiceError> {
        let handle = MetadataNodeHandle::register(
            sink,
            lookup.clone(),
            Registration {
                node_id: config.node_id,
                node_epoch: config.node_epoch,
                http_address: config.http_address.clone(),
                slots: config.slots,
                protocol_addresses: config.protocol_addresses.clone(),
                wal: wal.location(),
                joining: config.joining,
            },
        )
        .await?;

        let state = watch::Sender::new(NodeState::Running);
        let liveness = spawn_liveness(handle.clone(), config.heartbeat_interval, state.clone());
        let manifest = handle.manifest();
        let opened = Self::open(
            &config,
            &handle,
            &manifest,
            object_storage,
            wal.clone(),
            &state,
        )
        .await;
        let (engine, shards) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                liveness.abort();
                return Err(error);
            }
        };

        let service = Arc::new(S3StreamService::new(
            shards,
            handle.clone(),
            Arc::new(StreamWaiterRegistry::new()),
            config.log_memory_bytes,
        ));

        let topics = Arc::new(Topics::new(service.clone(), handle.clone()));

        let ownership = Arc::new(MetadataOwnershipService::new(
            lookup.clone(),
            handle.node_id(),
            config.http_address.clone(),
            service.clone(),
        ));
        let groups = GroupCoordinator::new(
            handle.node_id(),
            config.max_groups,
            service.clone(),
            topics.clone(),
            ownership.clone(),
            handle.clone(),
        );
        let overview = Arc::new(Overview::new(service.clone(), lookup.clone()));
        let tokens = Arc::new(TokenService::new(handle.clone()));

        let requests = Arc::new(RequestMemory::new(config.request_memory_bytes));
        let sampler = utilization::spawn(engine.clone(), requests.clone());

        Ok(Self {
            requests,
            sampler,
            config,
            handle,
            lookup,
            engine,
            wal,
            manifest,
            service,
            topics,
            ownership,
            groups,
            tokens,
            overview,
            liveness,
            state,
        })
    }

    async fn open(
        config: &NodeConfig,
        handle: &MetadataNodeHandle,
        manifest: &Manifest,
        object_storage: Arc<dyn ObjectStorageTrait>,
        wal: Arc<dyn Wal>,
        state: &watch::Sender<NodeState>,
    ) -> Result<(Arc<S3StreamEngine>, Arc<Shards>), ServiceError> {
        let node_id = u32::try_from(handle.node_id()).map_err(|_| {
            ServiceError::with_message(
                crate::ErrorKind::BadRequest,
                None,
                false,
                format!("node id {} is negative", handle.node_id()),
            )
        })?;
        let own = wal.open(node_id, handle.node_epoch()).await?;
        let engine = Config {
            node_id,
            node_epoch: handle.node_epoch(),
            wal_config: wal.location(),
            ..config.engine.clone()
        };

        let engine = S3StreamBuilder::new(engine)
            .object_storage(object_storage)
            .write_ahead_log(own)
            .manifest(Arc::new(manifest.clone()))
            .policy(Arc::new(TopicRetention::new(handle.lookup().clone())))
            .write_policy(config.write_path.policy())
            .failover_factory(Arc::new(Factory::new(wal)))
            .storage_failure_handler(Arc::new(StorageFailure(state.clone())))
            .build()
            .await?;
        let engine = Arc::new(engine);

        let shards = Shards::open(engine.stream_client(), handle.clone(), config.shards).await?;
        shards.resume().await?;
        Ok((engine, Arc::new(shards)))
    }

    pub fn service(&self) -> Arc<S3StreamService> {
        self.service.clone()
    }

    pub fn requests(&self) -> Arc<RequestMemory> {
        self.requests.clone()
    }

    pub fn topics(&self) -> Arc<Topics> {
        self.topics.clone()
    }

    pub fn ownership(&self) -> Arc<MetadataOwnershipService> {
        self.ownership.clone()
    }

    pub fn groups(&self) -> Arc<GroupCoordinator> {
        self.groups.clone()
    }

    pub fn overview(&self) -> Arc<Overview> {
        self.overview.clone()
    }

    pub fn tokens(&self) -> Arc<TokenService> {
        self.tokens.clone()
    }

    pub fn authorizer(&self) -> Arc<Authorizer> {
        self.tokens.authorizer()
    }

    pub fn advertised_address(&self) -> &str {
        &self.config.http_address
    }

    pub fn config(&self) -> &NodeConfig {
        &self.config
    }

    pub fn metadata(&self) -> &MetadataNodeHandle {
        &self.handle
    }

    pub fn registration(&self) -> Option<NodeRow> {
        let proposer = self.handle.proposer();
        self.lookup
            .local()
            .nodes()
            .get(&proposer.node_id)
            .filter(|row| row.epoch == proposer.node_epoch)
            .cloned()
    }

    pub async fn set_slots(&self, node_id: i32, slots: u32) -> Result<NodeRow, ServiceError> {
        let unregistered = || {
            ServiceError::with_message(
                crate::ErrorKind::NotFound,
                None,
                false,
                format!("node {node_id} is not registered"),
            )
        };
        if !self.lookup.local().nodes().contains_key(&node_id) {
            return Err(unregistered());
        }

        self.handle.set_node_slots(node_id, slots).await?;
        self.lookup
            .local()
            .nodes()
            .get(&node_id)
            .cloned()
            .ok_or_else(unregistered)
    }

    pub fn node(&self, node_id: i32) -> Option<NodeRow> {
        self.lookup.local().nodes().get(&node_id).cloned()
    }

    pub fn nodes(
        &self,
        after: Option<i32>,
        limit: usize,
        keep: impl FnMut(&i32, &NodeRow) -> bool,
    ) -> Page<i32, NodeRow> {
        let local = self.lookup.local();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);

        Page::scan(
            local
                .nodes()
                .range((start, Bound::Unbounded))
                .map(|(id, row)| (*id, row.clone())),
            limit,
            keep,
        )
    }

    pub fn shards(&self, after: Option<u64>, limit: usize) -> Page<u64, ShardRow> {
        let local = self.lookup.local();
        let first = after.map_or(0, |after| after.saturating_add(1));
        let count = self.service.shards().count();

        Page::scan(
            (first..count).map(|shard_id| (shard_id, local.shard(shard_id))),
            limit,
            |_, _| true,
        )
    }

    pub fn shard_counts(&self) -> HashMap<i32, u64> {
        let local = self.lookup.local();
        let mut counts = HashMap::new();
        for node_id in local.shards().values().filter_map(|row| row.node_id) {
            *counts.entry(node_id).or_default() += 1;
        }
        counts
    }

    pub async fn transfer(&self, log: &Log, to_node: i32) -> Result<ShardRow, ServiceError> {
        let Some(log_stream) = self.service.log_stream(log).await? else {
            return Err(ServiceError::kind(crate::ErrorKind::NotFound));
        };
        let target = self.lookup.local().nodes().get(&to_node).cloned();
        if !target.is_some_and(|node| node.assignable()) {
            return Err(ServiceError::with_message(
                crate::ErrorKind::BadRequest,
                None,
                false,
                format!("node {to_node} is not an active node with slots"),
            ));
        }

        let shards = self.service.shards();
        shards.transfer(log_stream.shard_id, to_node).await?;
        Ok(self.lookup.local().shard(log_stream.shard_id))
    }

    pub fn spawn_failover(&self, leadership: watch::Receiver<bool>, tick: Duration) -> Task {
        let failover = Failover {
            wal: self.wal.clone(),
            handle: self.handle.clone(),
            lookup: self.lookup.clone(),
            engine: self.engine.clone(),
            shards: self.service.shards().clone(),
            heartbeat_interval: self.config.heartbeat_interval,
            node_timeout: self.config.node_timeout,
        };

        Task::spawn(|stop| failover.run(leadership, tick, stop))
    }

    pub fn spawn_balance(&self, tick: Duration) -> Task {
        let balance = Balance {
            shards: self.service.shards().clone(),
            lookup: self.lookup.clone(),
            node_id: self.handle.node_id(),
        };

        Task::spawn(|stop| balance.run(tick, stop))
    }

    pub fn spawn_sweep(
        &self,
        mut leadership: watch::Receiver<bool>,
        tick: Duration,
        grace: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let engine = self.engine.clone();
        let grace = i64::try_from(grace.as_millis()).unwrap_or(i64::MAX);

        tokio::spawn(async move {
            while let Some(leading) = leadership::tick(&mut leadership, tick).await {
                if !leading {
                    continue;
                }
                let before = picomq_common::now_ms().saturating_sub(grace);
                match engine.sweep(before, SWEEP_BATCH).await {
                    Ok(0) => {}
                    Ok(deleted) => tracing::debug!(deleted, "swept dropped objects"),
                    Err(error) => tracing::warn!(%error, "sweep failed"),
                }
            }
        })
    }

    pub fn state(&self) -> watch::Receiver<NodeState> {
        self.state.subscribe()
    }

    pub fn node_id(&self) -> i32 {
        self.handle.node_id()
    }

    pub fn shards_served(&self) -> usize {
        self.service.shards().served().len()
    }

    pub fn memory(&self) -> NodeMemory {
        NodeMemory {
            engine: self.engine.memory(),
            log_memory: self.service.log_memory(),
            metadata_cache: self.lookup.cache_budget(),
            requests: self.requests.budget(),
        }
    }

    pub fn utilization(&self) -> Utilization {
        self.engine.utilization()
    }

    pub fn lookup(&self) -> Arc<Lookup> {
        self.lookup.clone()
    }

    pub fn engine(&self) -> &S3StreamEngine {
        &self.engine
    }

    /// What a node does on its way out follows from its state, see
    /// [`NodeState`]. A running node gives up its slots before its shards,
    /// so the shards it frees go to the other nodes at once and none comes
    /// back to it while it stops.
    pub async fn close(&self) {
        self.liveness.abort();
        self.sampler.abort();
        let node = self.handle.proposer();
        let state = *self.state.borrow();

        match state {
            NodeState::Running => {
                if let Err(error) = self.handle.set_node_slots(node.node_id, 0).await {
                    tracing::warn!(%error, "could not give up this node's slots");
                }
                self.service.shutdown().await;
            }
            NodeState::Fenced | NodeState::Failed => self.service.stop_live_reads(),
        }
        self.engine.shutdown().await;

        if state == NodeState::Fenced {
            return;
        }
        if let Err(error) = self.manifest.release_prepared().await {
            tracing::warn!(%error, "could not give back the prepared object ids");
        }
        let Some(heartbeats) = self
            .lookup
            .local()
            .nodes()
            .get(&node.node_id)
            .map(|row| row.heartbeats)
        else {
            return;
        };
        if let Err(error) = self
            .handle
            .fence_node(node.node_id, node.node_epoch, heartbeats)
            .await
        {
            tracing::warn!(%error, "could not leave the cluster");
        }
    }
}

/// Keeps this node's membership: heartbeats every interval and stops the
/// node once its registration is fenced or replaced. A node cut off from the
/// metadata store keeps serving. If the cluster fences it meanwhile, taking
/// over its WAL stops its writes, and it stops as soon as it can see the
/// fence.
fn spawn_liveness(
    handle: MetadataNodeHandle,
    interval: Duration,
    state: watch::Sender<NodeState>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let node = handle.proposer();
        let lookup = handle.lookup().clone();
        let mut beat = tokio::time::interval_at(Instant::now() + interval, interval);

        loop {
            let local = lookup.local();
            if local.fenced(node) {
                tracing::error!("this node was fenced by the cluster, stopping");
                record(&state, NodeEvent::Fence);
                return;
            }

            tokio::select! {
                _ = beat.tick() => {
                    match tokio::time::timeout(interval, handle.heartbeat()).await {
                        Ok(Ok(())) | Ok(Err(MetadataError::NodeEpochMismatch { .. })) => {}
                        Ok(Err(error)) => tracing::warn!(%error, "heartbeat failed"),
                        Err(_) => tracing::warn!("heartbeat timed out"),
                    }
                }
                () = lookup.wait_past(local.version(), interval) => {}
            }
        }
    })
}

struct StorageFailure(watch::Sender<NodeState>);

#[async_trait]
impl StorageFailureHandler for StorageFailure {
    async fn handle(&self, error: &StreamError) {
        let event = match error {
            StreamError::Wal(WalError::Fenced { .. }) => NodeEvent::Fence,
            StreamError::UploadsStopped { .. } => NodeEvent::Failure,
            _ => return,
        };
        tracing::error!(%error, "this node can no longer keep its records, stopping");
        record(&self.0, event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_write_path_mode_picks_its_policy() {
        let (quiet, busy) = (0, u64::MAX);

        assert_eq!(WritePathMode::Wal.policy().choose(busy), WritePath::Wal);
        assert_eq!(
            WritePathMode::Direct.policy().choose(quiet),
            WritePath::Direct
        );
        assert_eq!(WritePathMode::Auto.policy().choose(quiet), WritePath::Wal);
        assert_eq!(WritePathMode::Auto.policy().choose(busy), WritePath::Direct);
    }

    #[test]
    fn a_node_leaves_running_once_and_a_fence_is_final() {
        use NodeEvent::{Failure, Fence};
        use NodeState::{Failed, Fenced, Running};

        assert_eq!(Running.on(Fence), Fenced);
        assert_eq!(Running.on(Failure), Failed);
        assert_eq!(Failed.on(Failure), Failed);
        assert_eq!(Failed.on(Fence), Fenced);
        assert_eq!(Fenced.on(Failure), Fenced);
        assert_eq!(Fenced.on(Fence), Fenced);
    }
}
