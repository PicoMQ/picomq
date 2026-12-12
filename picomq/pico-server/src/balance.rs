use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use imbl::OrdMap;
use picomq_metadata::{Lookup, Membership, NodeRow, ShardRow};

use crate::shards::{Shards, assigned};
use crate::task::Stop;

pub(crate) struct Balance {
    pub(crate) shards: Arc<Shards>,
    pub(crate) lookup: Arc<Lookup>,
    pub(crate) node_id: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Transfer {
    shard_id: u64,
    from: i32,
    to: i32,
}

impl Balance {
    pub(crate) async fn run(self, tick: Duration, mut stop: Stop) {
        let mut failed = BTreeSet::new();

        while stop.wait(tick).await {
            let local = self.lookup.local();
            let count = self.shards.count();
            let Some(next) = next(local.nodes(), local.shards(), count, &failed) else {
                failed.clear();
                continue;
            };
            if next.from != self.node_id {
                continue;
            }
            match self.shards.transfer(next.shard_id, next.to).await {
                Ok(()) => {
                    failed.clear();
                    tracing::info!(
                        shard_id = next.shard_id,
                        to = next.to,
                        "transferred a shard to a node below its share"
                    );
                }
                Err(error) => {
                    failed.insert(next.shard_id);
                    tracing::debug!(%error, shard_id = next.shard_id, "shard not transferred");
                }
            }
        }
    }
}

/// The move that brings the cluster closest to every node's share, if one
/// does. How far a node is from its share is counted in shards times the
/// cluster's slots, which keeps the sums whole.
/// A shard in `failed` is not picked.
fn next(
    nodes: &OrdMap<i32, NodeRow>,
    shards: &OrdMap<u64, ShardRow>,
    count: u64,
    failed: &BTreeSet<u64>,
) -> Option<Transfer> {
    let active = |node: &&NodeRow| node.membership == Membership::Active;

    let mut owned: BTreeMap<i32, i128> = BTreeMap::new();
    for shard_id in 0..count {
        let holder = shards.get(&shard_id).and_then(|row| row.node_id);
        if let Some(owner) = holder.or_else(|| assigned(nodes, shard_id)) {
            *owned.entry(owner).or_default() += 1;
        }
    }
    let owned_by = |node_id: i32| owned.get(&node_id).copied().unwrap_or(0);

    let slots: i128 = nodes
        .values()
        .filter(active)
        .map(|node| i128::from(node.slots))
        .sum();
    let total: i128 = nodes
        .values()
        .filter(active)
        .map(|node| owned_by(node.node_id))
        .sum();
    let above = |node: &NodeRow| owned_by(node.node_id) * slots - total * i128::from(node.slots);

    let candidates = || nodes.values().filter(active);
    let from = candidates().max_by_key(|node| (above(node), -i128::from(node.node_id)))?;
    let to = candidates()
        .filter(|node| node.slots > 0)
        .min_by_key(|node| (above(node), node.node_id))?;
    if above(from) - above(to) <= slots {
        return None;
    }

    // A shard that was moved to `from` by hand is not its own by the share
    // rule. One of its own goes first, so the count is evened out without
    // undoing the move.
    let held = || {
        shards
            .values()
            .filter(|row| row.node_id == Some(from.node_id))
            .filter(|row| !failed.contains(&row.shard_id))
    };
    let shard = held()
        .find(|row| assigned(nodes, row.shard_id) == Some(from.node_id))
        .or_else(|| held().next())?;
    Some(Transfer {
        shard_id: shard.shard_id,
        from: from.node_id,
        to: to.node_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(node_id: i32, slots: u32, fenced: bool) -> (i32, NodeRow) {
        let row = NodeRow {
            node_id,
            epoch: 1,
            http_address: String::new(),
            slots,
            protocol_addresses: Default::default(),
            wal: String::new(),
            heartbeats: 0,
            membership: match fenced {
                true => Membership::Fenced,
                false => Membership::Active,
            },
        };
        (node_id, row)
    }

    fn rows(counts: &[(i32, u64)]) -> OrdMap<u64, ShardRow> {
        let mut shards = OrdMap::new();
        for (node_id, count) in counts {
            for _ in 0..*count {
                let shard_id = shards.len() as u64;
                shards.insert(
                    shard_id,
                    ShardRow {
                        shard_id,
                        node_id: Some(*node_id),
                        epoch: 1,
                    },
                );
            }
        }
        shards
    }

    fn all_held(
        nodes: &OrdMap<i32, NodeRow>,
        shards: &OrdMap<u64, ShardRow>,
        failed: &BTreeSet<u64>,
    ) -> Option<Transfer> {
        next(nodes, shards, shards.len() as u64, failed)
    }

    fn balance(nodes: &OrdMap<i32, NodeRow>, mut shards: OrdMap<u64, ShardRow>) -> Vec<usize> {
        for _ in 0..10_000 {
            let Some(step) = all_held(nodes, &shards, &BTreeSet::new()) else {
                return nodes
                    .keys()
                    .map(|id| shards.values().filter(|r| r.node_id == Some(*id)).count())
                    .collect();
            };
            let row = shards.get_mut(&step.shard_id).unwrap();
            assert_eq!(row.node_id, Some(step.from));
            row.node_id = Some(step.to);
        }
        panic!("shards kept moving");
    }

    #[test]
    fn a_node_that_joins_gets_its_share() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false), node(3, 1, false)]);
        assert_eq!(
            balance(&nodes, rows(&[(1, 128), (2, 128)])),
            vec![85, 86, 85]
        );
    }

    #[test]
    fn a_joining_node_is_left_out_whatever_it_holds() {
        let mut joining = node(3, 1, false);
        joining.1.membership = Membership::Joining;
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false), joining]);

        assert_eq!(
            balance(&nodes, rows(&[(1, 100), (2, 100), (3, 56)])),
            vec![100, 100, 56]
        );
    }

    #[test]
    fn shares_follow_slots() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 3, false)]);
        assert_eq!(balance(&nodes, rows(&[(1, 256)])), vec![64, 192]);
    }

    #[test]
    fn a_node_with_no_slots_is_drained() {
        let nodes = OrdMap::from_iter([node(1, 0, false), node(2, 1, false), node(3, 1, false)]);
        assert_eq!(
            balance(&nodes, rows(&[(1, 3), (2, 10), (3, 10)])),
            vec![0, 12, 11]
        );
    }

    #[test]
    fn a_cluster_still_taking_its_free_shards_is_left_alone() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false), node(3, 1, false)]);
        let mut shards = OrdMap::new();
        for shard_id in (0..256).filter(|id| id % 3 == 0).take(10) {
            shards.insert(
                shard_id,
                ShardRow {
                    shard_id,
                    node_id: Some(1),
                    epoch: 1,
                },
            );
        }

        assert_eq!(next(&nodes, &shards, 256, &BTreeSet::new()), None);
    }

    #[test]
    fn a_balanced_cluster_is_left_alone() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false)]);
        assert_eq!(
            all_held(&nodes, &rows(&[(1, 5), (2, 4)]), &BTreeSet::new()),
            None
        );
        assert_eq!(all_held(&nodes, &rows(&[]), &BTreeSet::new()), None);

        let alone = OrdMap::from_iter([node(1, 1, false), node(2, 1, true)]);
        assert_eq!(all_held(&alone, &rows(&[(1, 9)]), &BTreeSet::new()), None);
    }

    #[test]
    fn a_shard_whose_transfer_failed_is_skipped() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false)]);
        let shards = rows(&[(1, 4)]);

        let first = all_held(&nodes, &shards, &BTreeSet::new()).unwrap();
        assert_eq!(first.shard_id, 0);
        let other = all_held(&nodes, &shards, &BTreeSet::from([0])).unwrap();
        assert_eq!((other.shard_id, other.from, other.to), (2, 1, 2));
        assert_eq!(
            all_held(&nodes, &shards, &BTreeSet::from([0, 1, 2, 3])),
            None
        );
    }

    #[test]
    fn a_shard_moved_by_hand_is_not_the_one_moved_back() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false)]);
        let mut shards = OrdMap::new();
        for shard_id in 0..8 {
            let node_id = assigned(&nodes, shard_id);
            shards.insert(
                shard_id,
                ShardRow {
                    shard_id,
                    node_id,
                    epoch: 1,
                },
            );
        }
        assert_eq!(all_held(&nodes, &shards, &BTreeSet::new()), None);
        shards.get_mut(&0).unwrap().node_id = Some(2);

        let back = all_held(&nodes, &shards, &BTreeSet::new()).unwrap();

        assert_eq!((back.shard_id, back.from, back.to), (1, 2, 1));
        shards.get_mut(&1).unwrap().node_id = Some(1);
        assert_eq!(all_held(&nodes, &shards, &BTreeSet::new()), None);
    }

    #[test]
    fn a_fenced_nodes_shards_are_not_counted_or_moved() {
        let nodes = OrdMap::from_iter([node(1, 1, false), node(2, 1, false), node(3, 1, true)]);
        assert_eq!(
            all_held(&nodes, &rows(&[(1, 4), (2, 4), (3, 50)]), &BTreeSet::new()),
            None
        );
    }
}
