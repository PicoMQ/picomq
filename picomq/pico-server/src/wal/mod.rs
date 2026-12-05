//! A node's access to write-ahead logs: its own, opened at its registered
//! epoch and fenced against takeovers, and a fenced node's, opened to
//! recover it.

mod block;
mod object;
mod peers;
#[cfg(test)]
mod testing;

use std::sync::Arc;

use async_trait::async_trait;
use picomq_metadata::{MetadataState, NodeRow};
use s3stream::{Error as StreamError, FailoverRequest, IdUri, WriteAheadLogTrait};

pub use block::BlockWal;
pub use object::ObjectWal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Object,
    Block,
}

impl Kind {
    pub fn of(location: &str) -> Self {
        match IdUri::parse(location) {
            Ok(uri) if uri.protocol == s3stream::block::PROTOCOL => Self::Block,
            _ => Self::Object,
        }
    }
}

pub fn zone_peers<'a>(
    state: &'a MetadataState,
    node: &'a NodeRow,
) -> impl Iterator<Item = &'a NodeRow> {
    state
        .nodes()
        .values()
        .filter(move |row| row.node_id != node.node_id && row.zone == node.zone)
        .filter(|row| !row.fenced && Kind::of(&row.wal) == Kind::Block)
}

#[async_trait]
pub trait Wal: Send + Sync {
    /// Where the WAL lives, recorded on the node's registration so another
    /// node can take it over.
    fn location(&self) -> String;

    async fn format(&self, node_id: i32, epoch: i64) -> Result<(), StreamError>;

    /// Opens this node's WAL. Writes fail once another node takes it over.
    async fn open(
        &self,
        node_id: i32,
        epoch: i64,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    /// Opens a fenced node's WAL to recover it, fencing its writer.
    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;
}

#[cfg(test)]
mod tests {
    use picomq_metadata::{MetadataCommand, Proposer, apply};

    use super::testing::{location, state};
    use super::*;

    #[test]
    fn zone_peers_are_the_other_live_block_wal_nodes_of_the_zone() {
        let (one, two, three, five) = (location(1), location(2), location(3), location(5));
        let mut state = state(&[
            (1, &one, "a"),
            (2, &two, "a"),
            (3, &three, "a"),
            (4, "1@s3://wal", "a"),
            (5, &five, "b"),
        ]);
        let fence = MetadataCommand::FenceNode {
            proposer: Proposer::new(3, 1),
            node_id: 3,
            node_epoch: 1,
            heartbeats: 0,
        };
        apply(&mut state, &fence).unwrap();
        let peers = |node_id: i32| -> Vec<i32> {
            zone_peers(&state, &state.nodes()[&node_id])
                .map(|row| row.node_id)
                .collect()
        };

        assert_eq!(peers(1), [2]);
        assert_eq!(peers(3), [1, 2]);
        assert!(peers(5).is_empty());
    }

    #[test]
    fn a_location_is_a_block_wal_only_under_the_block_protocol() {
        assert_eq!(Kind::of("0@block:///dev/disk/by-id/wal"), Kind::Block);
        assert_eq!(Kind::of("0@block:///dev/wal?reservation=none"), Kind::Block);
        assert_eq!(Kind::of("2@s3://bucket/wal"), Kind::Object);
        assert_eq!(Kind::of("-3@file://./objects"), Kind::Object);
        assert_eq!(Kind::of(""), Kind::Object);
    }
}
