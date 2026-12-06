use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};
use s3stream::{
    Client as _, Error as StreamError, FailoverFactory, FailoverRequest, ObjectManagerTrait,
    S3StreamEngine, StreamManagerTrait, WriteAheadLogTrait,
};
use tokio::sync::watch;

use crate::elapsed::Elapsed;
use crate::leadership;
use crate::wal::{self, Wal, WalKind};
use crate::zone;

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
        wal::take_over(self.wal.as_ref(), &self.cluster_id, request).await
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
                let fenced = Proposer::new(row.node_id, row.epoch);
                let request = wal::takeover_request(fenced, &row.wal);

                if let Err(error) = self.engine.failover(request).await {
                    tracing::warn!(%error, node_id = row.node_id, "wal takeover failed");
                }
            }
        }
    }
}

struct Turns {
    timeout_beats: u64,
    elapsed: Elapsed<(i32, i64)>,
}

impl Turns {
    fn new(timeout_beats: u64) -> Self {
        Self {
            timeout_beats,
            elapsed: Elapsed::new(),
        }
    }

    fn forget(&mut self) {
        self.elapsed.forget();
    }

    fn due<'a>(
        &mut self,
        state: &'a MetadataState,
        local: Proposer,
        leading: bool,
    ) -> Vec<&'a NodeRow> {
        let Some(local) = state.nodes().get(&local.node_id) else {
            return Vec::new();
        };
        let clock = local.heartbeats;

        let fenced: Vec<&NodeRow> = state
            .nodes()
            .values()
            .filter(|row| row.fenced && row.node_id != local.node_id)
            .filter(|row| state.holds_open_streams(row.node_id))
            .collect();
        self.elapsed.retain(|(node_id, epoch)| {
            fenced
                .iter()
                .any(|row| (row.node_id, row.epoch) == (*node_id, *epoch))
        });

        fenced
            .into_iter()
            .filter(|row| {
                let waited = self.elapsed.elapsed((row.node_id, row.epoch), clock);

                rank(state, local, row, leading)
                    .is_some_and(|rank| waited >= rank * self.timeout_beats)
            })
            .collect()
    }
}

fn rank(state: &MetadataState, local: &NodeRow, fenced: &NodeRow, leading: bool) -> Option<u64> {
    match WalKind::of(&fenced.wal) {
        WalKind::Object => leading.then_some(0),
        WalKind::Block => zone::live_peers(state, fenced)
            .position(|row| row.node_id == local.node_id)
            .map(|position| position as u64),
    }
}

#[cfg(test)]
mod tests {
    use crate::testing::{
        OBJECT_WAL, ZONE, fence, heartbeat, location, open_stream, register, registration,
    };

    use super::*;

    const BEATS: u64 = 6;

    fn live(state: &mut MetadataState, node_id: i32, wal: &str, zone: &str) -> Proposer {
        register(state, registration(node_id, wal, zone))
    }

    fn fenced_with_open_stream(
        state: &mut MetadataState,
        node_id: i32,
        wal: &str,
        zone: &str,
    ) -> Proposer {
        let proposer = live(state, node_id, wal, zone);
        open_stream(state, proposer);
        fence(state, proposer, proposer);

        proposer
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
        let local = live(&mut state, 1, OBJECT_WAL, "");
        fenced_with_open_stream(&mut state, 2, OBJECT_WAL, "");
        let mut turns = Turns::new(BEATS);

        let following = due(&mut turns, &state, local, false);
        let leading = due(&mut turns, &state, local, true);

        assert!(following.is_empty());
        assert_eq!(leading, [2]);
    }

    #[test]
    fn a_block_wal_is_taken_over_by_a_zone_peer_whether_or_not_it_leads() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, &location(1), ZONE);
        fenced_with_open_stream(&mut state, 2, &location(2), ZONE);

        assert_eq!(due(&mut Turns::new(BEATS), &state, local, false), [2]);
    }

    fn never_due(state: &mut MetadataState, local: Proposer) -> bool {
        let mut turns = Turns::new(BEATS);
        let at_once = due(&mut turns, state, local, true);
        heartbeat(state, local, 10 * BEATS);
        let later = due(&mut turns, state, local, true);

        at_once.is_empty() && later.is_empty()
    }

    #[test]
    fn a_block_wal_is_never_taken_over_from_another_zone() {
        let mut state = MetadataState::new();
        let elsewhere = live(&mut state, 1, &location(1), "b");
        fenced_with_open_stream(&mut state, 2, &location(2), ZONE);

        assert!(never_due(&mut state, elsewhere));
    }

    #[test]
    fn a_block_wal_is_never_taken_over_by_a_node_without_one() {
        let mut state = MetadataState::new();
        fenced_with_open_stream(&mut state, 2, &location(2), ZONE);
        let without = live(&mut state, 3, OBJECT_WAL, ZONE);

        assert!(never_due(&mut state, without));
    }

    #[test]
    fn zone_peers_take_turns_one_node_timeout_apart() {
        let mut state = MetadataState::new();
        fenced_with_open_stream(&mut state, 1, &location(1), ZONE);
        let first = live(&mut state, 2, &location(2), ZONE);
        let second = live(&mut state, 3, &location(3), ZONE);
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
        fenced_with_open_stream(&mut state, 1, &location(1), ZONE);
        fenced_with_open_stream(&mut state, 2, &location(2), ZONE);
        let local = live(&mut state, 3, &location(3), ZONE);

        assert_eq!(due(&mut Turns::new(BEATS), &state, local, false), [1, 2]);
    }

    #[test]
    fn a_fenced_node_with_no_open_streams_is_not_taken_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, &location(1), ZONE);
        let idle = live(&mut state, 2, &location(2), ZONE);
        fence(&mut state, idle, idle);

        assert!(due(&mut Turns::new(BEATS), &state, local, true).is_empty());
    }

    #[test]
    fn a_node_fenced_again_at_a_new_epoch_restarts_the_wait() {
        let mut state = MetadataState::new();
        fenced_with_open_stream(&mut state, 1, &location(1), ZONE);
        live(&mut state, 2, &location(2), ZONE);
        let local = live(&mut state, 3, &location(3), ZONE);
        let mut turns = Turns::new(BEATS);
        due(&mut turns, &state, local, false);
        heartbeat(&mut state, local, BEATS - 1);

        let returned = live(&mut state, 1, &location(1), ZONE);
        fence(&mut state, returned, returned);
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
        let local = fenced_with_open_stream(&mut state, 1, &location(1), ZONE);
        live(&mut state, 2, &location(2), ZONE);

        assert!(due(&mut Turns::new(BEATS), &state, local, true).is_empty());
    }
}
