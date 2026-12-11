//! Node failover, run by the lease holder: fence nodes that stopped
//! heartbeating, then replay their WALs into their shards and free them.

use std::collections::HashMap;

use imbl::OrdMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::{FIRST_ASSIGNED_NODE_ID, Lookup, MetadataNodeHandle, NodeRow, Proposer};
use s3stream::{
    Error as StreamError, FailoverFactory, FailoverRequest, S3StreamEngine, WriteAheadLogTrait,
};
use tokio::sync::watch;

use crate::shards::Shards;
use crate::task::Stop;
use crate::wal::Wal;

pub(crate) struct Factory {
    wal: Arc<dyn Wal>,
}

impl Factory {
    pub(crate) fn new(wal: Arc<dyn Wal>) -> Self {
        Self { wal }
    }
}

#[async_trait]
impl FailoverFactory for Factory {
    async fn get_wal(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        self.wal.take_over(request).await
    }
}

pub(crate) struct Failover {
    pub(crate) wal: Arc<dyn Wal>,
    pub(crate) handle: MetadataNodeHandle,
    pub(crate) lookup: Arc<Lookup>,
    pub(crate) engine: Arc<S3StreamEngine>,
    pub(crate) shards: Arc<Shards>,
    pub(crate) heartbeat_interval: Duration,
    pub(crate) node_timeout: Duration,
}

impl Failover {
    pub(crate) async fn run(
        self,
        mut leadership: watch::Receiver<bool>,
        tick: Duration,
        mut stop: Stop,
    ) {
        let proposer = self.handle.proposer();
        let mut liveness = Liveness::new(self.heartbeat_interval, self.node_timeout);

        while stop.wait(tick).await {
            if leadership.has_changed().is_err() {
                return;
            }
            let leading = *leadership.borrow_and_update();
            let local = self.lookup.local();
            if !leading || !local.is_live(proposer) {
                liveness.clear();
                continue;
            }

            for row in liveness.dead(local.nodes(), proposer) {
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

            let local = self.lookup.local();
            let fenced = local
                .nodes()
                .values()
                .filter(|row| row.fenced() && row.node_id != proposer.node_id);
            for row in fenced {
                if !*leadership.borrow() {
                    break;
                }
                self.take_over(row).await;
                self.remove(row).await;
            }
        }
    }

    /// Removes the row of a fenced node that no shard names any more. One
    /// view shows both, which is what `RemoveNode` relies on.
    async fn remove(&self, row: &NodeRow) {
        let local = self.lookup.local();
        let fenced = local
            .nodes()
            .get(&row.node_id)
            .is_some_and(|stored| stored.fenced() && stored.epoch == row.epoch);
        let named = local
            .shards()
            .values()
            .any(|shard| shard.node_id == Some(row.node_id));
        if !fenced || named {
            return;
        }

        if row.node_id >= FIRST_ASSIGNED_NODE_ID
            && let Ok(node_id) = u32::try_from(row.node_id)
        {
            let request = FailoverRequest {
                node_id,
                node_epoch: row.epoch,
                wal_config: row.wal.clone(),
            };
            if let Err(error) = self.wal.remove(&request).await {
                tracing::warn!(%error, node_id = row.node_id, "fenced node's WAL not removed");
                return;
            }
        }

        match self.handle.remove_node(row.node_id, row.epoch).await {
            Ok(()) => tracing::info!(node_id = row.node_id, "removed a fenced node"),
            Err(error) => tracing::warn!(%error, node_id = row.node_id, "fenced node not removed"),
        }
    }

    async fn take_over(&self, row: &NodeRow) {
        let Ok(node_id) = u32::try_from(row.node_id) else {
            return;
        };
        let request = FailoverRequest {
            node_id,
            node_epoch: row.epoch,
            wal_config: row.wal.clone(),
        };
        let replay = || async {
            self.engine.failover(request).await?;
            Ok(())
        };

        match self.shards.recover(row.node_id, replay).await {
            Ok(0) => {}
            Ok(freed) => tracing::info!(node_id = row.node_id, freed, "recovered a fenced node"),
            Err(error) => {
                tracing::warn!(%error, node_id = row.node_id, "fenced node not recovered")
            }
        }
    }
}

/// Silence measured in the leader's own heartbeats as they land in the
/// metadata store: a node is dead once the leader heartbeated `beats` times
/// while the node did not heartbeat at all. A leader that is paused, cut off
/// from the store, or fenced stops this clock with its own heartbeats, so time
/// it did not observe never counts against anyone.
struct Liveness {
    beats: u64,
    since: HashMap<(i32, u64, u64), u64>,
}

impl Liveness {
    fn new(heartbeat_interval: Duration, node_timeout: Duration) -> Self {
        let beats = node_timeout
            .as_millis()
            .div_ceil(heartbeat_interval.as_millis().max(1));
        Self {
            beats: u64::try_from(beats).unwrap_or(u64::MAX).max(1),
            since: HashMap::new(),
        }
    }

    fn clear(&mut self) {
        self.since.clear();
    }

    /// Nodes that stayed silent for the timeout, as last seen: a fence must
    /// still find them at that epoch and heartbeat count.
    fn dead<'a>(
        &mut self,
        nodes: &'a OrdMap<i32, NodeRow>,
        proposer: Proposer,
    ) -> Vec<&'a NodeRow> {
        let Some(clock) = nodes.get(&proposer.node_id).map(|row| row.heartbeats) else {
            return Vec::new();
        };

        self.since.retain(|(node_id, epoch, heartbeats), _| {
            nodes
                .get(node_id)
                .is_some_and(|row| (row.epoch, row.heartbeats) == (*epoch, *heartbeats))
        });

        nodes
            .values()
            .filter(|row| row.node_id != proposer.node_id && !row.fenced())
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
    use picomq_metadata::{MetadataCommand, MetadataState, apply};

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(5);
    const TIMEOUT: Duration = Duration::from_secs(30);
    const LEADER: Proposer = Proposer {
        node_id: 1,
        node_epoch: 10,
    };

    fn register(state: &mut MetadataState, node_id: i32, node_epoch: u64) {
        let command = MetadataCommand::RegisterNode {
            node_id: Some(node_id),
            node_epoch,
            http_address: String::new(),
            slots: 1,
            protocol_addresses: Default::default(),
            wal: String::new(),
            joining: false,
        };
        apply(state, &command).unwrap();
    }

    fn heartbeat(state: &mut MetadataState, node_id: i32, node_epoch: u64) {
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
    fn the_timeout_is_counted_in_heartbeats() {
        assert_eq!(Liveness::new(INTERVAL, TIMEOUT).beats, 6);
        assert_eq!(
            Liveness::new(Duration::from_secs(4), TIMEOUT).beats,
            8,
            "a partial interval rounds up"
        );
    }

    #[test]
    fn silent_nodes_are_reported_after_the_leader_heartbeats_through_the_timeout() {
        let mut state = cluster();
        let mut liveness = Liveness::new(INTERVAL, TIMEOUT);
        assert!(liveness.dead(state.nodes(), LEADER).is_empty());

        leader_heartbeats(&mut state, 5);
        heartbeat(&mut state, 3, 30);
        assert!(liveness.dead(state.nodes(), LEADER).is_empty());

        leader_heartbeats(&mut state, 1);
        assert_eq!(
            liveness.dead(state.nodes(), LEADER),
            vec![&state.nodes()[&2]]
        );
    }

    #[test]
    fn a_leader_whose_heartbeats_stop_reports_nobody() {
        let state = cluster();
        let mut liveness = Liveness::new(INTERVAL, TIMEOUT);
        liveness.dead(state.nodes(), LEADER);

        for _ in 0..100 {
            assert!(liveness.dead(state.nodes(), LEADER).is_empty());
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
        let mut liveness = Liveness::new(INTERVAL, TIMEOUT);
        liveness.dead(state.nodes(), LEADER);

        leader_heartbeats(&mut state, 6);
        let dead: Vec<i32> = liveness
            .dead(state.nodes(), LEADER)
            .into_iter()
            .map(|row| row.node_id)
            .collect();

        assert_eq!(dead, vec![2]);
    }

    #[test]
    fn a_new_epoch_restarts_the_clock() {
        let mut state = cluster();
        let mut liveness = Liveness::new(INTERVAL, TIMEOUT);
        liveness.dead(state.nodes(), LEADER);

        leader_heartbeats(&mut state, 3);
        register(&mut state, 2, 21);
        assert!(liveness.dead(state.nodes(), LEADER).is_empty());

        leader_heartbeats(&mut state, 3);
        let dead: Vec<i32> = liveness
            .dead(state.nodes(), LEADER)
            .into_iter()
            .map(|row| row.node_id)
            .collect();
        assert_eq!(dead, vec![3], "node 2 restarted three heartbeats ago");
    }
}
