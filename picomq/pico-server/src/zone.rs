use picomq_metadata::{MetadataState, NodeRow};

use crate::wal::WalKind;

pub fn peers<'a>(state: &'a MetadataState, node: &'a NodeRow) -> impl Iterator<Item = &'a NodeRow> {
    state
        .nodes()
        .values()
        .filter(move |row| in_zone(node) && in_zone(row) && row.zone == node.zone)
        .filter(move |row| row.node_id != node.node_id)
}

pub fn live_peers<'a>(
    state: &'a MetadataState,
    node: &'a NodeRow,
) -> impl Iterator<Item = &'a NodeRow> {
    peers(state, node).filter(|row| !row.fenced)
}

fn in_zone(node: &NodeRow) -> bool {
    !node.zone.is_empty() && WalKind::of(&node.wal) == WalKind::Block
}

#[cfg(test)]
mod tests {
    use picomq_metadata::Proposer;

    use crate::testing::{OBJECT_WAL, ZONE, fence, location, state};

    use super::*;

    fn ids<'a>(rows: impl Iterator<Item = &'a NodeRow>) -> Vec<i32> {
        rows.map(|row| row.node_id).collect()
    }

    fn cluster() -> MetadataState {
        state(&[
            (1, &location(1), ZONE),
            (2, &location(2), ZONE),
            (3, &location(3), ZONE),
            (4, OBJECT_WAL, ZONE),
            (5, &location(5), "b"),
            (6, &location(6), ""),
            (7, &location(7), ""),
        ])
    }

    #[test]
    fn peers_are_the_other_block_wal_nodes_of_the_zone() {
        let state = cluster();

        assert_eq!(ids(peers(&state, &state.nodes()[&1])), [2, 3]);
    }

    #[test]
    fn a_node_alone_in_its_zone_has_no_peer() {
        let state = cluster();

        assert!(ids(peers(&state, &state.nodes()[&5])).is_empty());
    }

    #[test]
    fn a_node_without_a_block_wal_has_no_peer() {
        let state = cluster();

        assert!(ids(peers(&state, &state.nodes()[&4])).is_empty());
    }

    #[test]
    fn nodes_without_a_zone_are_not_peers() {
        let state = cluster();

        assert!(ids(peers(&state, &state.nodes()[&6])).is_empty());
    }

    #[test]
    fn a_fenced_node_is_a_peer_but_not_a_live_one() {
        let mut state = cluster();
        fence(&mut state, Proposer::new(1, 1), Proposer::new(3, 1));
        let nodes = state.nodes();

        assert_eq!(ids(peers(&state, &nodes[&1])), [2, 3]);
        assert_eq!(ids(live_peers(&state, &nodes[&1])), [2]);
    }

    #[test]
    fn a_fenced_node_still_has_its_live_peers() {
        let mut state = cluster();
        fence(&mut state, Proposer::new(1, 1), Proposer::new(3, 1));

        assert_eq!(ids(live_peers(&state, &state.nodes()[&3])), [1, 2]);
    }
}
