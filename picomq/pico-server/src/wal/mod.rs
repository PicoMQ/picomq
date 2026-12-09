mod disk;
mod object;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::Proposer;
use s3stream::{Error as StreamError, FailoverRequest, IdUri, WriteAheadLogTrait};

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

    pub fn upload_interval(self) -> Duration {
        match self {
            Self::Object => Duration::ZERO,
            Self::Disk => Duration::from_secs(10),
        }
    }
}

pub(crate) fn same_wal(location: &str, other: &str) -> bool {
    let identity = |location: &str| {
        IdUri::parse(location)
            .map(|uri| {
                let endpoint = uri.extension_str("endpoint").map(str::to_owned);
                let region = uri.extension_str("region").map(str::to_owned);
                (uri.id, uri.protocol, uri.path, endpoint, region)
            })
            .ok()
    };

    match (identity(location), identity(other)) {
        (Some(left), Some(right)) => left == right,
        _ => location == other,
    }
}

pub(crate) fn takeover_request(fenced: Proposer, location: &str) -> FailoverRequest {
    let (node_id, node_epoch) = node_and_epoch(fenced);

    FailoverRequest {
        node_id,
        node_epoch,
        wal_config: location.to_owned(),
    }
}

fn node_and_epoch(node: Proposer) -> (u32, u64) {
    (node.node_id as u32, node.node_epoch as u64)
}

#[async_trait]
pub trait Wal: Send + Sync {
    fn location(&self) -> String;

    async fn formatted(&self, node: Proposer) -> Result<bool, StreamError>;

    async fn format(&self, node: Proposer) -> Result<(), StreamError>;

    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;
}

#[cfg(test)]
mod tests {
    use crate::testing::{CLUSTER, OBJECT_WAL};

    use super::*;

    #[test]
    fn a_wal_is_the_same_whatever_its_parameters() {
        assert!(same_wal(
            "0@disk:///dev/wal?capacity=1073741824",
            "0@disk:///dev/wal?maxUnflushedBytes=1048576"
        ));
        assert!(same_wal(
            "2@s3://bucket/wal",
            "2@s3://bucket/wal?batchInterval=5"
        ));
        assert!(!same_wal(
            "2@s3://bucket/wal?endpoint=http://a:9000",
            "2@s3://bucket/wal?endpoint=http://b:9000"
        ));
        assert!(!same_wal(
            "2@s3://bucket/wal?region=us-east-1",
            "2@s3://bucket/wal?region=eu-west-1"
        ));
        assert!(!same_wal("0@disk:///dev/wal", "0@disk:///dev/other"));
        assert!(!same_wal("2@s3://bucket/wal", "3@s3://bucket/wal"));
        assert!(!same_wal("0@disk:///dev/wal", "0@s3:///dev/wal"));
    }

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
    async fn an_object_wal_is_taken_over_through_this_nodes_wal() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = format!("1@file://{}", directory.path().display());
        let fenced = Proposer::new(2, 1);
        let local = ObjectWal::from_location(CLUSTER, &bucket).unwrap();
        local.open(fenced).await.unwrap();

        let taken = local.take_over(&takeover_request(fenced, &bucket)).await;

        assert!(taken.is_ok());
    }
}
