//! Node failover, run by the lease holder: fence nodes that stopped
//! heartbeating, then move their streams to live nodes once a WAL takeover
//! has closed them.

use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};
use tokio::sync::watch;

use crate::elapsed::Elapsed;
use crate::error::ServiceError;
use crate::leadership;
use crate::log::stream_id_key;
use crate::streams::Streams;

pub(crate) struct Failover {
    pub(crate) handle: MetadataNodeHandle,
    pub(crate) views: Arc<ViewPublisher>,
    pub(crate) streams: Arc<Streams>,
    pub(crate) timeout_beats: u64,
}

impl Failover {
    pub(crate) async fn run(self, mut leadership: watch::Receiver<bool>, tick: Duration) {
        let local = self.handle.proposer();
        let mut liveness = Liveness::new(self.timeout_beats);

        while let Some(leading) = leadership::tick(&mut leadership, tick).await {
            let view = self.views.load();
            if !leading || !view.state.is_live(local) {
                liveness.forget();
                continue;
            }

            for row in liveness.dead(&view.state, local) {
                tracing::warn!(
                    node_id = row.node_id,
                    epoch = row.epoch,
                    "node stopped heartbeating, fencing it"
                );
                let fenced = self
                    .handle
                    .fence_node(row.node_id, row.epoch, row.heartbeats)
                    .await;
                if let Err(error) = fenced {
                    tracing::warn!(%error, node_id = row.node_id, "fencing failed");
                }
            }

            let fenced = view
                .state
                .nodes()
                .values()
                .filter(|row| row.fenced && row.node_id != local.node_id);
            for row in fenced {
                if !*leadership.borrow() {
                    break;
                }
                self.move_streams(&view.state, row).await;
            }
        }
    }

    async fn move_streams(&self, state: &MetadataState, row: &NodeRow) {
        for stream_id in state.placed_on(row.node_id) {
            let moved = if state.get_kv(&stream_id_key(stream_id)).is_none() {
                self.streams.destroy(stream_id).await
            } else if state.pending_transfers().contains_key(&stream_id) {
                let epoch = state.streams()[&stream_id].epoch;
                self.handle
                    .complete_transfer(stream_id, epoch)
                    .await
                    .map_err(ServiceError::from)
            } else {
                self.handle
                    .place_stream(stream_id, None)
                    .await
                    .map(|_| ())
                    .map_err(ServiceError::from)
            };

            if let Err(error) = moved {
                tracing::warn!(%error, stream_id, "stream of a fenced node not moved");
            }
        }
    }
}

/// Silence measured in the leader's own heartbeats as they land in the
/// metadata log: a node is dead once the leader heartbeated `timeout_beats`
/// times while the node did not heartbeat at all. A leader that is paused,
/// cut off from the log, or fenced stops this clock with its own heartbeats,
/// so time it did not observe never counts against anyone.
struct Liveness {
    timeout_beats: u64,
    elapsed: Elapsed<(i32, i64, u64)>,
}

impl Liveness {
    fn new(timeout_beats: u64) -> Self {
        Self {
            timeout_beats,
            elapsed: Elapsed::new(),
        }
    }

    fn forget(&mut self) {
        self.elapsed.forget();
    }

    /// Nodes that stayed silent for the timeout, as last seen: a fence must
    /// still find them at that epoch and heartbeat count.
    fn dead<'a>(&mut self, state: &'a MetadataState, local: Proposer) -> Vec<&'a NodeRow> {
        let Some(clock) = state.nodes().get(&local.node_id).map(|row| row.heartbeats) else {
            return Vec::new();
        };

        self.elapsed.retain(|(node_id, epoch, heartbeats)| {
            state
                .nodes()
                .get(node_id)
                .is_some_and(|row| (row.epoch, row.heartbeats) == (*epoch, *heartbeats))
        });

        state
            .nodes()
            .values()
            .filter(|row| row.node_id != local.node_id && !row.fenced)
            .filter(|row| {
                let silent = self
                    .elapsed
                    .elapsed((row.node_id, row.epoch, row.heartbeats), clock);

                silent >= self.timeout_beats
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use picomq_metadata::Registration;

    use crate::testing::{fence, heartbeat, register, registration};

    use super::*;

    const BEATS: u64 = 6;
    const LEADER: Proposer = Proposer {
        node_id: 1,
        node_epoch: 10,
    };
    const SECOND: Proposer = Proposer {
        node_id: 2,
        node_epoch: 20,
    };
    const THIRD: Proposer = Proposer {
        node_id: 3,
        node_epoch: 30,
    };

    fn live(state: &mut MetadataState, node: Proposer) {
        let registration = Registration {
            node_epoch: node.node_epoch,
            ..registration(node.node_id, "", "")
        };

        register(state, registration);
    }

    fn cluster() -> MetadataState {
        let mut state = MetadataState::new();
        for node in [LEADER, SECOND, THIRD] {
            live(&mut state, node);
        }

        state
    }

    fn dead(liveness: &mut Liveness, state: &MetadataState) -> Vec<i32> {
        liveness
            .dead(state, LEADER)
            .into_iter()
            .map(|row| row.node_id)
            .collect()
    }

    #[test]
    fn silent_nodes_are_reported_after_the_leader_heartbeats_through_the_timeout() {
        let mut state = cluster();
        let mut liveness = Liveness::new(BEATS);
        let at_first = dead(&mut liveness, &state);

        heartbeat(&mut state, LEADER, BEATS - 1);
        heartbeat(&mut state, THIRD, 1);
        let early = dead(&mut liveness, &state);
        heartbeat(&mut state, LEADER, 1);
        let timed_out = dead(&mut liveness, &state);

        assert!(at_first.is_empty());
        assert!(early.is_empty());
        assert_eq!(timed_out, [2]);
    }

    #[test]
    fn a_leader_whose_heartbeats_stop_reports_nobody() {
        let state = cluster();
        let mut liveness = Liveness::new(BEATS);
        dead(&mut liveness, &state);

        for _ in 0..100 {
            assert!(dead(&mut liveness, &state).is_empty());
        }
    }

    #[test]
    fn this_node_and_fenced_nodes_are_never_reported() {
        let mut state = cluster();
        fence(&mut state, LEADER, THIRD);
        let mut liveness = Liveness::new(BEATS);
        dead(&mut liveness, &state);

        heartbeat(&mut state, LEADER, BEATS);

        assert_eq!(dead(&mut liveness, &state), [2]);
    }

    #[test]
    fn a_new_epoch_restarts_the_clock() {
        let mut state = cluster();
        let mut liveness = Liveness::new(BEATS);
        dead(&mut liveness, &state);

        heartbeat(&mut state, LEADER, BEATS / 2);
        live(
            &mut state,
            Proposer::new(SECOND.node_id, SECOND.node_epoch + 1),
        );
        let restarted = dead(&mut liveness, &state);
        heartbeat(&mut state, LEADER, BEATS / 2);

        assert!(restarted.is_empty());
        assert_eq!(dead(&mut liveness, &state), [3]);
    }
}
