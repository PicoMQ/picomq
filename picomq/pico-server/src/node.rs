//! Node assembly: metadata plane + s3stream engine + topics over logs.
//!
//! Intentionally not here: the metadata layer is a
//! [`picomq_metadata::CommandSink`] the host constructs (`LocalSink` or
//! `picomq-sql`'s `SqlSink`) and owns, including its shutdown and any lease
//! keeper.

use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_auth::Authorizer;
use picomq_metadata::{
    CommandSink, MetadataError, MetadataNodeHandle, NodeRow, PendingTransfer, Proposer,
    Registration, ViewPublisher,
};
use s3stream::{
    Config, Error as StreamError, ObjectStorageTrait, S3StreamBuilder, S3StreamEngine,
    StorageFailureHandler, StreamState, WalError,
};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::auth::TokenService;
use crate::error::ServiceError;
use crate::failover::Failover;
use crate::group::GroupCoordinator;
use crate::log::Log;
use crate::overview::Overview;
use crate::ownership::MetadataOwnershipService;
use crate::page::Page;
use crate::release::{Release, Released};
use crate::service::S3StreamService;
use crate::streams::Streams;
use crate::takeover::{self, Takeover};
use crate::topics::Topics;
use crate::transfer::TransferWatcher;
use crate::waiter::StreamWaiterRegistry;
use crate::wal::{Wal, WalKind, same_wal};

const DELETED_CLEANUP_TICK: Duration = Duration::from_secs(1);

/// Node identity and engine tuning the host passes in.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node_id: i32,
    /// The requested epoch. The node runs at the epoch its registration is
    /// assigned, at least one past every earlier incarnation.
    pub node_epoch: i64,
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
    pub max_groups: usize,
    pub engine: Config,
}

impl NodeConfig {
    fn timeout_beats(&self) -> u64 {
        let beats = self
            .node_timeout
            .as_millis()
            .div_ceil(self.heartbeat_interval.as_millis().max(1));

        u64::try_from(beats).unwrap_or(u64::MAX).max(1)
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            node_epoch: 1,
            http_address: "http://127.0.0.1:4437".to_owned(),
            slots: 1,
            protocol_addresses: Default::default(),
            cluster_id: "picomq".to_owned(),
            heartbeat_interval: Duration::from_secs(5),
            node_timeout: Duration::from_secs(30),
            max_groups: crate::group::DEFAULT_MAX_GROUPS,
            engine: Config::default(),
        }
    }
}

pub struct PicoNode {
    config: NodeConfig,
    handle: MetadataNodeHandle,
    views: Arc<ViewPublisher>,
    engine: Arc<S3StreamEngine>,
    service: Arc<S3StreamService>,
    topics: Arc<Topics>,
    ownership: Arc<MetadataOwnershipService>,
    groups: Arc<GroupCoordinator>,
    tokens: Arc<TokenService>,
    overview: Arc<Overview>,
    transfer_watcher: tokio::task::JoinHandle<()>,
    deleted_cleanup: tokio::task::JoinHandle<()>,
    liveness: tokio::task::JoinHandle<()>,
    release: Arc<Release>,
    release_watch: tokio::task::JoinHandle<()>,
    fenced: watch::Sender<bool>,
}

impl PicoNode {
    /// Registers the node, starts its heartbeat, then opens its WAL at the
    /// assigned epoch and recovers it, so a slow recovery never looks like a
    /// silent node.
    pub async fn start(
        config: NodeConfig,
        sink: Arc<dyn CommandSink>,
        views: Arc<ViewPublisher>,
        object_storage: Arc<dyn ObjectStorageTrait>,
        wal: Arc<dyn Wal>,
    ) -> Result<Self, ServiceError> {
        sink.sync().await?;
        verify_wal_for_open_streams(&views, &config, wal.as_ref()).await?;

        let silence_limit =
            (WalKind::of(&wal.location()) == WalKind::Disk).then_some(config.node_timeout);
        let handle = MetadataNodeHandle::register(
            sink,
            views.clone(),
            Registration {
                node_id: config.node_id,
                node_epoch: config.node_epoch,
                http_address: config.http_address.clone(),
                slots: config.slots,
                protocol_addresses: config.protocol_addresses.clone(),
                wal: wal.location(),
                timeout: config.node_timeout,
            },
        )
        .await?;

        let fenced = watch::Sender::new(false);
        let liveness = spawn_liveness(
            handle.clone(),
            config.heartbeat_interval,
            config.node_timeout,
            fenced.clone(),
        );
        let opened = Self::open_engine(&config, &handle, object_storage, wal, &fenced).await;
        let engine = match opened {
            Ok(engine) => Arc::new(engine),
            Err(error) => {
                liveness.abort();
                let node = handle.proposer();
                if let Err(fence_error) = handle.fence_node(node.node_id, node.node_epoch, 0).await
                {
                    tracing::warn!(%fence_error, "could not fence node after startup failure");
                }
                return Err(error);
            }
        };

        let release = Arc::new(Release::new(handle.clone(), views.clone()));
        let release_watch = release.spawn_watch(config.heartbeat_interval);

        let kv_client = handle.kv_client();
        let streams = Arc::new(Streams::new(
            engine.stream_client(),
            views.clone(),
            handle.clone(),
        ));
        let service = Arc::new(S3StreamService::new(
            streams,
            kv_client.clone(),
            views.clone(),
            Arc::new(StreamWaiterRegistry::new()),
            silence_limit,
        ));

        let topics = Arc::new(Topics::new(
            service.clone(),
            kv_client.clone(),
            views.clone(),
        ));

        let ownership = Arc::new(MetadataOwnershipService::new(
            views.clone(),
            config.node_id,
            config.http_address.clone(),
            service.clone(),
        ));
        let groups = GroupCoordinator::new(
            config.node_id,
            config.max_groups,
            service.clone(),
            topics.clone(),
            ownership.clone(),
            views.clone(),
        );
        let tokens = Arc::new(TokenService::new(kv_client));
        let overview = Arc::new(Overview::new(views.clone()));
        let transfer_watcher =
            TransferWatcher::spawn(service.clone(), views.clone(), config.node_id);
        let deleted_cleanup = service.spawn_deleted_cleanup(DELETED_CLEANUP_TICK);

        Ok(Self {
            config,
            handle,
            views,
            engine,
            service,
            topics,
            ownership,
            groups,
            tokens,
            overview,
            transfer_watcher,
            deleted_cleanup,
            liveness,
            release,
            release_watch,
            fenced,
        })
    }

    async fn open_engine(
        config: &NodeConfig,
        handle: &MetadataNodeHandle,
        object_storage: Arc<dyn ObjectStorageTrait>,
        wal: Arc<dyn Wal>,
        fenced: &watch::Sender<bool>,
    ) -> Result<S3StreamEngine, ServiceError> {
        let node = handle.proposer();

        let view = handle.views().load();
        if view.state.opening_count(node.node_id) == 0 {
            wal.format(node).await?;
        }
        let log = wal.open(node).await?;

        let engine = Config {
            node_id: config.node_id as u32,
            node_epoch: handle.node_epoch() as u64,
            wal_config: wal.location(),
            ..config.engine.clone()
        };

        Ok(S3StreamBuilder::new(engine)
            .object_storage(object_storage)
            .write_ahead_log(log)
            .stream_manager(Arc::new(handle.stream_manager()))
            .object_manager(Arc::new(handle.object_manager()))
            .failover_factory(Arc::new(takeover::TakeoverFactory::new(
                handle.clone(),
                wal,
            )))
            .storage_failure_handler(Arc::new(FenceHandler(fenced.clone())))
            .build()
            .await?)
    }

    pub fn service(&self) -> Arc<S3StreamService> {
        self.service.clone()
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
        self.views
            .load()
            .state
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
        if !self.views.load().state.nodes().contains_key(&node_id) {
            return Err(unregistered());
        }

        self.handle.set_node_slots(node_id, slots).await?;
        self.views
            .load()
            .state
            .nodes()
            .get(&node_id)
            .cloned()
            .ok_or_else(unregistered)
    }

    pub fn node(&self, node_id: i32) -> Option<NodeRow> {
        self.views.load().state.nodes().get(&node_id).cloned()
    }

    pub fn nodes(
        &self,
        after: Option<i32>,
        limit: usize,
        keep: impl FnMut(&i32, &NodeRow) -> bool,
    ) -> Page<i32, NodeRow> {
        let view = self.views.load();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);

        Page::scan(
            view.state
                .nodes()
                .range((start, Bound::Unbounded))
                .map(|(id, row)| (*id, row.clone())),
            limit,
            keep,
        )
    }

    pub fn transfers(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> Page<u64, (Option<Log>, PendingTransfer)> {
        let view = self.views.load();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);

        Page::scan(
            view.state
                .pending_transfers()
                .range((start, Bound::Unbounded))
                .map(|(stream_id, pending)| {
                    (
                        *stream_id,
                        (Log::of_stream(&view.state, *stream_id), *pending),
                    )
                }),
            limit,
            |_, _| true,
        )
    }

    /// Request a live ownership move of a log to another node.
    pub async fn transfer(&self, log: &Log, to_node: i32) -> Result<PendingTransfer, ServiceError> {
        let Some(stream_id) = self.service.stream_id(log)? else {
            return Err(ServiceError::kind(crate::ErrorKind::NotFound));
        };
        let view = self.views.load();
        let Some(row) = view.state.streams().get(&stream_id).copied() else {
            return Err(ServiceError::kind(crate::ErrorKind::NotFound));
        };
        if row.state != StreamState::Opened {
            return Err(ServiceError::with_message(
                crate::ErrorKind::Conflict,
                None,
                false,
                "the log is not open on any node, so there is nothing to move",
            ));
        }
        if !view
            .state
            .nodes()
            .get(&to_node)
            .is_some_and(|node| !node.fenced)
        {
            return Err(ServiceError::with_message(
                crate::ErrorKind::BadRequest,
                None,
                false,
                format!("node {to_node} is not a live node"),
            ));
        }

        self.handle
            .propose_transfer(stream_id, row.node_id, to_node)
            .await?;
        Ok(PendingTransfer {
            from_node: row.node_id,
            to_node,
        })
    }

    pub fn spawn_failover(
        &self,
        leadership: watch::Receiver<bool>,
        tick: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let failover = Failover {
            handle: self.handle.clone(),
            views: self.views.clone(),
            streams: self.service.streams().clone(),
            timeout_beats: self.config.timeout_beats(),
        };

        tokio::spawn(failover.run(leadership, tick))
    }

    pub fn spawn_takeover(
        &self,
        leadership: watch::Receiver<bool>,
        tick: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let takeover = Takeover {
            handle: self.handle.clone(),
            views: self.views.clone(),
            engine: self.engine.clone(),
        };

        tokio::spawn(takeover.run(leadership, tick))
    }

    pub async fn release(&self, node_id: i32) -> Result<Released, ServiceError> {
        self.release.release(node_id).await
    }

    pub fn fenced(&self) -> watch::Receiver<bool> {
        self.fenced.subscribe()
    }

    pub fn logs_owned(&self) -> u64 {
        self.views
            .load()
            .state
            .streams_by_node()
            .get(&self.config.node_id)
            .copied()
            .unwrap_or(0)
    }

    pub fn views(&self) -> Arc<ViewPublisher> {
        self.views.clone()
    }

    pub fn engine(&self) -> &S3StreamEngine {
        &self.engine
    }

    pub async fn close(&self) {
        self.transfer_watcher.abort();
        self.deleted_cleanup.abort();
        self.release_watch.abort();
        self.service.shutdown().await;
        self.engine.shutdown().await;
        self.liveness.abort();

        let node = self.handle.proposer();
        let Some(heartbeats) = self
            .views
            .load()
            .state
            .nodes()
            .get(&node.node_id)
            .filter(|_| !*self.fenced.borrow())
            .map(|row| row.heartbeats)
        else {
            return;
        };
        if let Err(error) = self
            .handle
            .fence_node(node.node_id, node.node_epoch, heartbeats)
            .await
        {
            tracing::warn!(%error, "could not hand off this node's streams");
        }
    }
}

/// Keeps this node's membership: heartbeats every interval and stops the
/// node once its registration is fenced or replaced. A node cut off from the
/// metadata log keeps serving. If the cluster fences it meanwhile, taking
/// over its object WAL stops its writes, and a disk WAL node stops
/// acknowledging by itself. It stops as soon as it can see the fence.
fn spawn_liveness(
    handle: MetadataNodeHandle,
    interval: Duration,
    timeout: Duration,
    fenced: watch::Sender<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let node = handle.proposer();
        let views = handle.views().clone();
        let mut beat = tokio::time::interval_at(Instant::now() + interval, interval);
        beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut sending = tokio::task::JoinSet::new();

        loop {
            let view = views.load();
            if !view.state.is_live(node) {
                tracing::error!("this node was fenced by the cluster, stopping");
                fenced.send_replace(true);
                return;
            }

            tokio::select! {
                _ = beat.tick() => {
                    if sending.is_empty() || sending.try_join_next().is_some() {
                        sending.spawn(send_heartbeat(handle.clone(), timeout));
                    }
                }
                () = views.wait_past(view.applied_index, interval) => {}
            }
        }
    })
}

async fn send_heartbeat(handle: MetadataNodeHandle, timeout: Duration) {
    match tokio::time::timeout(timeout, handle.heartbeat()).await {
        Ok(Ok(())) | Ok(Err(MetadataError::NodeEpochMismatch { .. })) => {}
        Ok(Err(error)) => tracing::warn!(%error, "heartbeat failed"),
        Err(_) => tracing::warn!("heartbeat timed out"),
    }
}

async fn verify_wal_for_open_streams(
    views: &ViewPublisher,
    config: &NodeConfig,
    wal: &dyn Wal,
) -> Result<(), ServiceError> {
    let node_id = config.node_id;
    let view = views.load();
    let Some(row) = view.state.nodes().get(&node_id) else {
        return Ok(());
    };
    if view.state.opening_count(node_id) == 0 {
        return Ok(());
    }

    let location = wal.location();
    if !same_wal(&row.wal, &location) {
        return Err(ServiceError::with_message(
            crate::ErrorKind::Conflict,
            None,
            false,
            format!(
                "node {node_id} holds open streams whose records are in its WAL at {}. Start it with that WAL, or once its streams are closed",
                row.wal
            ),
        ));
    }
    let node = Proposer::new(node_id, config.node_epoch);
    if !wal.formatted(node).await? {
        return Err(ServiceError::with_message(
            crate::ErrorKind::Conflict,
            None,
            false,
            format!(
                "node {node_id} holds open streams whose records were in its WAL, and {location} is not formatted. Release the node, then start it again"
            ),
        ));
    }

    Ok(())
}

struct FenceHandler(watch::Sender<bool>);

#[async_trait]
impl StorageFailureHandler for FenceHandler {
    async fn handle(&self, error: &StreamError) {
        if let StreamError::Wal(WalError::Fenced { .. } | WalError::Failed(_)) = error {
            tracing::error!(%error, "this node's WAL takes no more writes, stopping");
            self.0.send_replace(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn beats(heartbeat_interval: Duration, node_timeout: Duration) -> u64 {
        let config = NodeConfig {
            heartbeat_interval,
            node_timeout,
            ..Default::default()
        };

        config.timeout_beats()
    }

    #[test]
    fn the_node_timeout_is_counted_in_heartbeats() {
        assert_eq!(beats(Duration::from_secs(5), Duration::from_secs(30)), 6);
    }

    #[test]
    fn a_partial_heartbeat_interval_rounds_up() {
        assert_eq!(beats(Duration::from_secs(4), Duration::from_secs(30)), 8);
    }

    #[test]
    fn the_node_timeout_is_at_least_one_heartbeat() {
        assert_eq!(beats(Duration::from_secs(5), Duration::ZERO), 1);
        assert_eq!(beats(Duration::ZERO, Duration::ZERO), 1);
    }
}
