//! A node's access to write-ahead logs: its own, opened at its registered
//! epoch and fenced against takeovers, and a fenced node's, opened to
//! recover it.

mod block;
mod object;
mod peers;

use std::sync::Arc;

use async_trait::async_trait;
use picomq_metadata::Proposer;
use s3stream::{Error as StreamError, FailoverRequest, IdUri, WriteAheadLogTrait};

pub use block::{BlockWal, UNOPENED_EPOCH};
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

    pub fn name(self) -> &'static str {
        match self {
            Self::Object => "object",
            Self::Block => "block",
        }
    }
}

pub fn takeover_request(fenced: Proposer, location: &str) -> FailoverRequest {
    let (node_id, node_epoch) = node_and_epoch(fenced);

    FailoverRequest {
        node_id,
        node_epoch,
        wal_config: location.to_owned(),
    }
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

fn node_and_epoch(node: Proposer) -> (u32, u64) {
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

    async fn join_peers(&self, _locations: &[String]) {}
}

#[cfg(test)]
mod tests {
    use s3stream::MemoryObjectStorage;

    use crate::testing::{CLUSTER, OBJECT_WAL, ZoneHosts, location};

    use super::*;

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

    #[test]
    fn a_takeover_request_names_the_fenced_node_its_epoch_and_its_wal() {
        let request = takeover_request(Proposer::new(2, 7), OBJECT_WAL);

        assert_eq!(
            (request.node_id, request.node_epoch, request.wal_config),
            (2, 7, OBJECT_WAL.to_owned())
        );
    }

    #[tokio::test]
    async fn a_node_without_a_block_wal_does_not_take_one_over() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let local = ObjectWal::new(CLUSTER, "0@mem://wal", storage);
        let request = takeover_request(Proposer::new(2, 1), &location(2));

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

        let taken = take_over(&local, CLUSTER, &takeover_request(fenced, &bucket)).await;

        assert!(taken.is_ok());
    }
}
