//! A node's access to write-ahead logs: its own, opened at its registered
//! epoch and fenced against takeovers, and a fenced node's, opened to
//! recover it.

mod block;
mod object;
mod peers;

use std::sync::Arc;

use async_trait::async_trait;
use picomq_metadata::{MetadataState, NodeRow, Proposer};
use s3stream::{Error as StreamError, FailoverRequest, IdUri, WriteAheadLogTrait};

pub use block::BlockWal;
pub use object::ObjectWal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalKind {
    Object,
    Block,
}

impl WalKind {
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
        .filter(|row| WalKind::of(&row.wal) == WalKind::Block)
}

pub fn live_zone_peers<'a>(
    state: &'a MetadataState,
    node: &'a NodeRow,
) -> impl Iterator<Item = &'a NodeRow> {
    zone_peers(state, node).filter(|row| !row.fenced)
}

pub(crate) async fn take_over(
    local: &dyn Wal,
    cluster_id: &str,
    request: &FailoverRequest,
) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
    let local_kind = WalKind::of(&local.location());

    match WalKind::of(&request.wal_config) {
        kind if kind == local_kind => local.take_over(request).await,
        WalKind::Object => {
            ObjectWal::from_location(cluster_id, &request.wal_config)?
                .take_over(request)
                .await
        }
        WalKind::Block => Err(StreamError::Unexpected(format!(
            "a node without a block WAL cannot take over {}",
            request.wal_config
        ))),
    }
}

fn engine_identity(node: Proposer) -> (u32, u64) {
    (node.node_id as u32, node.node_epoch as u64)
}

#[async_trait]
pub trait Wal: Send + Sync {
    /// Where the WAL lives, recorded on the node's registration so another
    /// node can take it over.
    fn location(&self) -> String;

    async fn format(&self, _node: Proposer) -> Result<(), StreamError> {
        Ok(())
    }

    /// Opens this node's WAL. Writes fail once another node takes it over.
    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    /// Opens a fenced node's WAL to recover it, fencing its writer.
    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    async fn keep_peers(&self, _state: &MetadataState) {}
}

#[cfg(test)]
mod tests {
    use s3stream::MemoryObjectStorage;

    use crate::testing::{CLUSTER, ZONE, ZoneHosts, fence, location, state, takeover};

    use super::*;

    const OBJECT: &str = "1@s3://wal";

    fn ids<'a>(rows: impl Iterator<Item = &'a NodeRow>) -> Vec<i32> {
        rows.map(|row| row.node_id).collect()
    }

    fn zone() -> MetadataState {
        state(&[
            (1, &location(1), ZONE),
            (2, &location(2), ZONE),
            (3, &location(3), ZONE),
            (4, OBJECT, ZONE),
            (5, &location(5), "b"),
        ])
    }

    #[test]
    fn zone_peers_are_the_other_block_wal_nodes_of_the_zone() {
        let state = zone();

        assert_eq!(ids(zone_peers(&state, &state.nodes()[&1])), [2, 3]);
        assert!(ids(zone_peers(&state, &state.nodes()[&5])).is_empty());
    }

    #[test]
    fn a_fenced_node_is_a_zone_peer_but_not_a_live_one() {
        let mut state = zone();
        fence(&mut state, Proposer::new(3, 1));
        let nodes = state.nodes();

        assert_eq!(ids(zone_peers(&state, &nodes[&1])), [2, 3]);
        assert_eq!(ids(live_zone_peers(&state, &nodes[&1])), [2]);
        assert_eq!(ids(live_zone_peers(&state, &nodes[&3])), [1, 2]);
    }

    #[test]
    fn a_location_is_a_block_wal_only_under_the_block_protocol() {
        assert_eq!(WalKind::of("0@block:///dev/disk/by-id/wal"), WalKind::Block);
        assert_eq!(
            WalKind::of("0@block:///dev/wal?reservation=none"),
            WalKind::Block
        );
        assert_eq!(WalKind::of("2@s3://bucket/wal"), WalKind::Object);
        assert_eq!(WalKind::of("-3@file://./objects"), WalKind::Object);
        assert_eq!(WalKind::of(""), WalKind::Object);
    }

    #[tokio::test]
    async fn a_node_without_a_block_wal_does_not_take_one_over() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let local = ObjectWal::new(CLUSTER, "0@mem://wal", storage);
        let request = takeover(Proposer::new(2, 1), &location(2));

        let refused = take_over(&local, CLUSTER, &request).await.err().unwrap();

        assert!(
            refused.to_string().contains("without a block WAL"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_node_with_a_block_wal_takes_an_object_wal_over_from_its_bucket() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = format!("1@file://{}", directory.path().display());
        let fenced = Proposer::new(2, 1);
        ObjectWal::from_location(CLUSTER, &bucket)
            .unwrap()
            .open(fenced)
            .await
            .unwrap();
        let local = BlockWal::new(CLUSTER, &location(1), ZoneHosts::new(&[1]).host(1));

        let taken = take_over(&local, CLUSTER, &takeover(fenced, &bucket)).await;

        assert!(taken.is_ok());
    }
}
