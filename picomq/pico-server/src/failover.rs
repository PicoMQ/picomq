//! Node failover, run by the lease holder: fence nodes that stopped
//! heartbeating, then move their streams to live nodes once a WAL takeover
//! has closed them.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};
use tokio::sync::watch;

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
/// metadata log: a node is dead once the leader heartbeated `beats` times
/// while the node did not heartbeat at all. A leader that is paused, cut off
/// from the log, or fenced stops this clock with its own heartbeats, so time
/// it did not observe never counts against anyone.
struct Liveness {
    beats: u64,
    since: HashMap<(i32, i64, u64), u64>,
}

impl Liveness {
    fn new(beats: u64) -> Self {
        Self {
            beats,
            since: HashMap::new(),
        }
    }

    fn forget(&mut self) {
        self.since.clear();
    }

    /// Nodes that stayed silent for the timeout, as last seen: a fence must
    /// still find them at that epoch and heartbeat count.
    fn dead<'a>(&mut self, state: &'a MetadataState, local: Proposer) -> Vec<&'a NodeRow> {
        let Some(clock) = state.nodes().get(&local.node_id).map(|row| row.heartbeats) else {
            return Vec::new();
        };

        self.since.retain(|(node_id, epoch, heartbeats), _| {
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
                let since = self
                    .since
                    .entry((row.node_id, row.epoch, row.heartbeats))
                    .or_insert(clock);
                clock.saturating_sub(*since) >= self.beats
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use picomq_metadata::{MetadataCommand, Registration, apply};

    use super::*;

    const BEATS: u64 = 6;
    const LEADER: Proposer = Proposer {
        node_id: 1,
        node_epoch: 10,
    };

    fn register(state: &mut MetadataState, node_id: i32, node_epoch: i64) {
        let command = MetadataCommand::RegisterNode(Registration {
            node_id,
            node_epoch,
            http_address: String::new(),
            slots: 1,
            protocol_addresses: Default::default(),
            wal: String::new(),
            zone: String::new(),
        });
        apply(state, &command).unwrap();
    }

    fn heartbeat(state: &mut MetadataState, node_id: i32, node_epoch: i64) {
        let command = MetadataCommand::Heartbeat {
            proposer: Proposer::new(node_id, node_epoch),
        };
        apply(state, &command).unwrap();
    }

    fn leader_heartbeats(state: &mut MetadataState, count: u64) {
        for _ in 0..count {
            heartbeat(state, LEADER.node_id, LEADER.node_epoch);
        }
    }

    fn cluster() -> MetadataState {
        let mut state = MetadataState::new();
        register(&mut state, 1, 10);
        register(&mut state, 2, 20);
        register(&mut state, 3, 30);
        state
    }

    #[test]
    fn silent_nodes_are_reported_after_the_leader_heartbeats_through_the_timeout() {
        let mut state = cluster();
        let mut liveness = Liveness::new(BEATS);
        assert!(liveness.dead(&state, LEADER).is_empty());

        leader_heartbeats(&mut state, 5);
        heartbeat(&mut state, 3, 30);
        assert!(liveness.dead(&state, LEADER).is_empty());

        leader_heartbeats(&mut state, 1);
        assert_eq!(liveness.dead(&state, LEADER), vec![&state.nodes()[&2]]);
    }

    #[test]
    fn a_leader_whose_heartbeats_stop_reports_nobody() {
        let state = cluster();
        let mut liveness = Liveness::new(BEATS);
        liveness.dead(&state, LEADER);

        for _ in 0..100 {
            assert!(liveness.dead(&state, LEADER).is_empty());
        }
    }

    #[test]
    fn this_node_and_fenced_nodes_are_never_reported() {
        let mut state = cluster();
        let heartbeats = state.nodes()[&3].heartbeats;
        apply(
            &mut state,
            &MetadataCommand::FenceNode {
                proposer: LEADER,
                node_id: 3,
                node_epoch: 30,
                heartbeats,
            },
        )
        .unwrap();
        let mut liveness = Liveness::new(BEATS);
        liveness.dead(&state, LEADER);

        leader_heartbeats(&mut state, 6);
        let dead: Vec<i32> = liveness
            .dead(&state, LEADER)
            .into_iter()
            .map(|row| row.node_id)
            .collect();

        assert_eq!(dead, vec![2]);
    }

    #[test]
    fn a_new_epoch_restarts_the_clock() {
        let mut state = cluster();
        let mut liveness = Liveness::new(BEATS);
        liveness.dead(&state, LEADER);

        leader_heartbeats(&mut state, 3);
        register(&mut state, 2, 21);
        assert!(liveness.dead(&state, LEADER).is_empty());

        leader_heartbeats(&mut state, 3);
        let dead: Vec<i32> = liveness
            .dead(&state, LEADER)
            .into_iter()
            .map(|row| row.node_id)
            .collect();
        assert_eq!(dead, vec![3], "node 2 restarted three heartbeats ago");
    }
}
