//! WAL takeover, run by every node: recover the WAL of a fenced node that
//! still holds open streams, which closes them so they can move. An object
//! WAL is taken over by the lease holder. A block WAL is taken over by the
//! live nodes of its zone, each waiting its turn.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};
use s3stream::{
    Client as _, Error as StreamError, FailoverFactory, FailoverRequest, ObjectManagerTrait,
    S3StreamEngine, StreamManagerTrait, WriteAheadLogTrait,
};
use tokio::sync::watch;

use crate::leadership;
use crate::wal::{Kind, ObjectWal, Wal, zone_peers};

pub(crate) struct Factory {
    handle: MetadataNodeHandle,
    wal: Arc<dyn Wal>,
    cluster_id: String,
}

impl Factory {
    pub(crate) fn new(handle: MetadataNodeHandle, wal: Arc<dyn Wal>, cluster_id: &str) -> Self {
        Self {
            handle,
            wal,
            cluster_id: cluster_id.to_owned(),
        }
    }
}

#[async_trait]
impl FailoverFactory for Factory {
    fn get_stream_manager(&self, node_id: u32, _epoch: u64) -> Arc<dyn StreamManagerTrait> {
        Arc::new(self.handle.stream_manager_of(node_id as i32))
    }

    fn get_object_manager(&self, _node_id: u32, _epoch: u64) -> Arc<dyn ObjectManagerTrait> {
        Arc::new(self.handle.object_manager())
    }

    async fn get_wal(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let own = Kind::of(&self.wal.location());

        match Kind::of(&request.wal_config) {
            kind if kind == own => self.wal.take_over(request).await,
            Kind::Object => {
                ObjectWal::at(&self.cluster_id, &request.wal_config)?
                    .take_over(request)
                    .await
            }
            Kind::Block => Err(StreamError::Unexpected(format!(
                "a node without a block WAL cannot take over {}",
                request.wal_config
            ))),
        }
    }
}

pub(crate) struct Takeover {
    pub(crate) handle: MetadataNodeHandle,
    pub(crate) views: Arc<ViewPublisher>,
    pub(crate) engine: Arc<S3StreamEngine>,
    pub(crate) timeout_beats: u64,
}

impl Takeover {
    pub(crate) async fn run(self, mut leadership: watch::Receiver<bool>, tick: Duration) {
        let local = self.handle.proposer();
        let mut turns = Turns::new(self.timeout_beats);

        while let Some(leading) = leadership::tick(&mut leadership, tick).await {
            let view = self.views.load();
            if !view.state.is_live(local) {
                turns.forget();
                continue;
            }

            for row in turns.due(&view.state, local, leading) {
                let request = FailoverRequest {
                    node_id: row.node_id as u32,
                    node_epoch: row.epoch as u64,
                    wal_config: row.wal.clone(),
                };

                if let Err(error) = self.engine.failover(request).await {
                    tracing::warn!(%error, node_id = row.node_id, "wal takeover failed");
                }
            }
        }
    }
}

struct Turns {
    timeout_beats: u64,
    since: HashMap<(i32, i64), u64>,
}

impl Turns {
    fn new(timeout_beats: u64) -> Self {
        Self {
            timeout_beats,
            since: HashMap::new(),
        }
    }

    fn forget(&mut self) {
        self.since.clear();
    }

    fn due<'a>(
        &mut self,
        state: &'a MetadataState,
        local: Proposer,
        leading: bool,
    ) -> Vec<&'a NodeRow> {
        let Some(own) = state.nodes().get(&local.node_id) else {
            return Vec::new();
        };
        let clock = own.heartbeats;

        let waiting: Vec<&NodeRow> = state
            .nodes()
            .values()
            .filter(|row| row.fenced && row.node_id != own.node_id)
            .filter(|row| state.opening_count(row.node_id) > 0)
            .collect();
        self.since.retain(|(node_id, epoch), _| {
            waiting
                .iter()
                .any(|row| (row.node_id, row.epoch) == (*node_id, *epoch))
        });

        waiting
            .into_iter()
            .filter(|row| {
                let since = *self.since.entry((row.node_id, row.epoch)).or_insert(clock);
                let waited = clock.saturating_sub(since);

                rank(state, own, row, leading)
                    .is_some_and(|rank| waited >= rank * self.timeout_beats)
            })
            .collect()
    }
}

fn rank(state: &MetadataState, own: &NodeRow, fenced: &NodeRow, leading: bool) -> Option<u64> {
    match Kind::of(&fenced.wal) {
        Kind::Object => leading.then_some(0),
        Kind::Block => zone_peers(state, fenced)
            .position(|row| row.node_id == own.node_id)
            .map(|position| position as u64),
    }
}

#[cfg(test)]
mod tests {
    use picomq_metadata::{LocalSink, MetadataCommand, MetadataResult, Registration, apply};
    use s3stream::MemoryObjectStorage;
    use s3stream::block::MemoryHost;

    use crate::wal::BlockWal;

    use super::*;

    const BEATS: u64 = 6;
    const OBJECT: &str = "1@s3://wal";

    fn block(node_id: i32) -> String {
        format!("0@block:///dev/wal-{node_id}")
    }

    fn register(state: &mut MetadataState, node_id: i32, wal: &str, zone: &str) -> Proposer {
        let registration = Registration {
            node_id,
            node_epoch: 1,
            slots: 1,
            wal: wal.to_owned(),
            zone: zone.to_owned(),
            ..Default::default()
        };

        match apply(state, &MetadataCommand::RegisterNode(registration)).unwrap() {
            MetadataResult::Id(epoch) => Proposer::new(node_id, epoch as i64),
            other => panic!("unexpected result {other:?}"),
        }
    }

    fn open_stream(state: &mut MetadataState, proposer: Proposer) {
        let created = apply(state, &MetadataCommand::CreateStream { proposer }).unwrap();
        let MetadataResult::Id(stream_id) = created else {
            panic!("unexpected result {created:?}");
        };
        let open = MetadataCommand::OpenStream {
            proposer,
            stream_id,
            epoch: 0,
        };

        apply(state, &open).unwrap();
    }

    fn fence(state: &mut MetadataState, proposer: Proposer) {
        let fence = MetadataCommand::FenceNode {
            proposer,
            node_id: proposer.node_id,
            node_epoch: proposer.node_epoch,
            heartbeats: 0,
        };

        apply(state, &fence).unwrap();
    }

    fn crashed(state: &mut MetadataState, node_id: i32, wal: &str, zone: &str) -> Proposer {
        let proposer = register(state, node_id, wal, zone);
        open_stream(state, proposer);
        fence(state, proposer);

        proposer
    }

    fn heartbeat(state: &mut MetadataState, proposer: Proposer, count: u64) {
        for _ in 0..count {
            apply(state, &MetadataCommand::Heartbeat { proposer }).unwrap();
        }
    }

    fn due(turns: &mut Turns, state: &MetadataState, local: Proposer, leading: bool) -> Vec<i32> {
        turns
            .due(state, local, leading)
            .into_iter()
            .map(|row| row.node_id)
            .collect()
    }

    #[test]
    fn an_object_wal_is_taken_over_by_the_lease_holder_only() {
        let mut state = MetadataState::new();
        let local = register(&mut state, 1, OBJECT, "");
        crashed(&mut state, 2, OBJECT, "");
        let mut turns = Turns::new(BEATS);

        let following = due(&mut turns, &state, local, false);
        let leading = due(&mut turns, &state, local, true);

        assert!(following.is_empty());
        assert_eq!(leading, [2]);
    }

    #[test]
    fn a_block_wal_is_taken_over_by_a_zone_peer_whether_or_not_it_leads() {
        let mut state = MetadataState::new();
        let local = register(&mut state, 1, &block(1), "a");
        crashed(&mut state, 2, &block(2), "a");

        assert_eq!(due(&mut Turns::new(BEATS), &state, local, false), [2]);
    }

    #[test]
    fn a_block_wal_is_never_taken_over_from_another_zone_or_without_a_block_wal() {
        let mut state = MetadataState::new();
        let elsewhere = register(&mut state, 1, &block(1), "b");
        crashed(&mut state, 2, &block(2), "a");
        let without = register(&mut state, 3, OBJECT, "a");
        let mut turns = Turns::new(BEATS);

        due(&mut turns, &state, elsewhere, true);
        due(&mut turns, &state, without, true);
        heartbeat(&mut state, elsewhere, 10 * BEATS);
        heartbeat(&mut state, without, 10 * BEATS);

        assert!(due(&mut turns, &state, elsewhere, true).is_empty());
        assert!(due(&mut turns, &state, without, true).is_empty());
    }

    #[test]
    fn zone_peers_take_turns_one_node_timeout_apart() {
        let mut state = MetadataState::new();
        crashed(&mut state, 1, &block(1), "a");
        let first = register(&mut state, 2, &block(2), "a");
        let second = register(&mut state, 3, &block(3), "a");
        let mut turns = Turns::new(BEATS);

        let at_once = due(&mut Turns::new(BEATS), &state, first, false);
        let early = due(&mut turns, &state, second, false);
        heartbeat(&mut state, second, BEATS - 1);
        let still_early = due(&mut turns, &state, second, false);
        heartbeat(&mut state, second, 1);
        let in_turn = due(&mut turns, &state, second, false);

        assert_eq!(at_once, [1]);
        assert!(early.is_empty());
        assert!(still_early.is_empty());
        assert_eq!(in_turn, [1]);
    }

    #[test]
    fn a_fenced_peer_holds_no_turn() {
        let mut state = MetadataState::new();
        crashed(&mut state, 1, &block(1), "a");
        crashed(&mut state, 2, &block(2), "a");
        let local = register(&mut state, 3, &block(3), "a");

        assert_eq!(due(&mut Turns::new(BEATS), &state, local, false), [1, 2]);
    }

    #[test]
    fn a_fenced_node_with_no_open_streams_is_not_taken_over() {
        let mut state = MetadataState::new();
        let local = register(&mut state, 1, &block(1), "a");
        let idle = register(&mut state, 2, &block(2), "a");
        fence(&mut state, idle);

        assert!(due(&mut Turns::new(BEATS), &state, local, true).is_empty());
    }

    #[test]
    fn a_node_fenced_again_at_a_new_epoch_restarts_the_wait() {
        let mut state = MetadataState::new();
        crashed(&mut state, 1, &block(1), "a");
        register(&mut state, 2, &block(2), "a");
        let local = register(&mut state, 3, &block(3), "a");
        let mut turns = Turns::new(BEATS);
        due(&mut turns, &state, local, false);
        heartbeat(&mut state, local, BEATS - 1);

        let returned = register(&mut state, 1, &block(1), "a");
        fence(&mut state, returned);
        let restarted = due(&mut turns, &state, local, false);
        heartbeat(&mut state, local, BEATS - 1);
        let waiting = due(&mut turns, &state, local, false);
        heartbeat(&mut state, local, 1);
        let in_turn = due(&mut turns, &state, local, false);

        assert!(restarted.is_empty());
        assert!(waiting.is_empty());
        assert_eq!(in_turn, [1]);
    }

    #[test]
    fn this_node_never_takes_itself_over() {
        let mut state = MetadataState::new();
        let local = crashed(&mut state, 1, &block(1), "a");
        register(&mut state, 2, &block(2), "a");

        assert!(due(&mut Turns::new(BEATS), &state, local, true).is_empty());
    }

    async fn factory(own: impl FnOnce(Arc<ViewPublisher>) -> Arc<dyn Wal>) -> Factory {
        let (sink, views) = LocalSink::new();
        let registration = Registration {
            node_id: 1,
            node_epoch: 1,
            slots: 1,
            ..Default::default()
        };
        let handle = MetadataNodeHandle::register(Arc::new(sink), views.clone(), registration)
            .await
            .unwrap();

        Factory::new(handle, own(views), "picomq")
    }

    fn request(wal_config: &str) -> FailoverRequest {
        FailoverRequest {
            node_id: 2,
            node_epoch: 1,
            wal_config: wal_config.to_owned(),
        }
    }

    #[tokio::test]
    async fn a_node_without_a_block_wal_refuses_to_take_one_over() {
        let factory = factory(|_| {
            let storage = Arc::new(MemoryObjectStorage::new(0));

            Arc::new(ObjectWal::new("picomq", "0@mem://wal", storage))
        })
        .await;

        let refused = factory.get_wal(&request(&block(2))).await.err().unwrap();

        assert!(
            refused.to_string().contains("without a block WAL"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_node_with_a_block_wal_takes_an_object_wal_over_from_its_bucket() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = format!("1@file://{}", dir.path().display());
        ObjectWal::at("picomq", &bucket)
            .unwrap()
            .open(2, 1)
            .await
            .unwrap();
        let factory = factory(|views| {
            let host = Arc::new(MemoryHost::new(1));

            Arc::new(BlockWal::new("picomq", &block(1), "a", host, views))
        })
        .await;

        let taken = factory.get_wal(&request(&bucket)).await;

        assert!(taken.is_ok());
    }
}
