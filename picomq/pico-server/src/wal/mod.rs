//! A node's access to write-ahead logs: its own, opened at its registered
//! epoch, and a fenced node's, opened to recover it. A disk WAL is private
//! to its node, so what another node recovers from it is nothing.

mod disk;
mod object;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::Proposer;
use s3stream::{Error as StreamError, FailoverRequest, IdUri, WriteAheadLogTrait};
use s3stream_wal::memory::MemoryWriteAheadLog;

pub use disk::DiskWal;
pub use object::ObjectWal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalKind {
    Object,
    Disk,
}

impl WalKind {
    pub fn of(location: &str) -> Self {
        match IdUri::parse(location) {
            Ok(uri) if uri.protocol == s3stream::disk::PROTOCOL => Self::Disk,
            _ => Self::Object,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Object => "object",
            Self::Disk => "disk",
        }
    }

    pub fn upload_interval(self) -> Duration {
        match self {
            Self::Object => Duration::ZERO,
            Self::Disk => Duration::from_secs(10),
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
    request: &FailoverRequest,
) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
    match WalKind::of(&request.wal_config) {
        WalKind::Object => local.take_over(request).await,
        WalKind::Disk => Ok(Arc::new(MemoryWriteAheadLog::new(
            request.node_id,
            request.node_epoch,
        ))),
    }
}

fn node_and_epoch(node: Proposer) -> (u32, u64) {
    (node.node_id as u32, node.node_epoch as u64)
}

#[async_trait]
pub trait Wal: Send + Sync {
    /// Where the WAL lives, recorded on the node's registration.
    fn location(&self) -> String;

    async fn format(&self, _node: Proposer) -> Result<(), StreamError> {
        Ok(())
    }

    /// Opens this node's WAL.
    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    /// Opens a fenced node's object WAL to recover it, fencing its writer.
    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;
}

#[cfg(test)]
mod tests {
    use crate::testing::{CLUSTER, Disks, OBJECT_WAL, location};

    use super::*;

    #[test]
    fn a_location_is_a_disk_wal_only_under_the_disk_protocol() {
        assert_eq!(WalKind::of("0@disk:///dev/disk/by-id/wal"), WalKind::Disk);
        assert_eq!(
            WalKind::of("0@disk:///var/lib/pico/wal?capacity=1073741824"),
            WalKind::Disk
        );
        assert_eq!(WalKind::of("2@s3://bucket/wal"), WalKind::Object);
        assert_eq!(WalKind::of("-3@file://./objects"), WalKind::Object);
        assert_eq!(WalKind::of(""), WalKind::Object);
    }

    #[test]
    fn only_a_disk_wal_is_uploaded_on_a_timer() {
        assert_eq!(WalKind::Disk.upload_interval(), Duration::from_secs(10));
        assert_eq!(WalKind::Object.upload_interval(), Duration::ZERO);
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
    async fn a_disk_wal_is_taken_over_as_an_empty_log_of_its_node() {
        use futures::StreamExt;

        let disks = Disks::default();
        let local = DiskWal::new(CLUSTER, &location(1), disks.host(1));
        let request = takeover_request(Proposer::new(2, 7), &location(2));

        let taken = take_over(&local, &request).await.unwrap();
        let started = taken.start().await;
        let recovered = taken.recover().count().await;

        assert!(started.is_ok());
        assert_eq!(recovered, 0);
        assert_eq!((taken.metadata().node_id, taken.metadata().epoch), (2, 7));
    }

    #[tokio::test]
    async fn an_object_wal_is_taken_over_through_this_nodes_wal() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = format!("1@file://{}", directory.path().display());
        let fenced = Proposer::new(2, 1);
        let local = ObjectWal::from_location(CLUSTER, &bucket).unwrap();
        local.open(fenced).await.unwrap();

        let taken = take_over(&local, &takeover_request(fenced, &bucket)).await;

        assert!(taken.is_ok());
    }
}
