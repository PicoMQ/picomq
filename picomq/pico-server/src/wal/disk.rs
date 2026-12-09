use std::io;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use picomq_metadata::Proposer;
use s3stream::disk::{DiskWalConfig, DiskWalService, Host};
use s3stream::{Error as StreamError, FailoverRequest, WalError, WriteAheadLogTrait};

use super::{ObjectWal, Wal, node_and_epoch};

pub struct DiskWal {
    cluster_id: String,
    location: String,
    host: Arc<dyn Host>,
}

impl DiskWal {
    pub fn new(cluster_id: &str, location: &str, host: Arc<dyn Host>) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            host,
        }
    }

    fn config(&self, node: Proposer) -> Result<DiskWalConfig, WalError> {
        let (node_id, epoch) = node_and_epoch(node);
        let mut config = DiskWalConfig::from_uri(&self.location)?;
        config.cluster_id = self.cluster_id.clone();
        config.node_id = node_id;
        config.epoch = epoch;

        Ok(config)
    }

    fn service(&self, node: Proposer) -> Result<DiskWalService, WalError> {
        let config = self.config(node)?;

        DiskWalService::open(self.host.as_ref(), config).map_err(WalError::from)
    }
}

#[async_trait]
impl Wal for DiskWal {
    fn location(&self) -> String {
        self.location.clone()
    }

    async fn formatted(&self, node: Proposer) -> Result<bool, StreamError> {
        let config = self.config(node)?;
        let device = match self.host.open_exclusive(Path::new(&config.path)) {
            Ok(device) => device,
            Err(missing) if missing.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(WalError::from(error).into()),
        };

        Ok(DiskWalService::new(device, config).formatted().await?)
    }

    async fn format(&self, node: Proposer) -> Result<(), StreamError> {
        Ok(self.service(node)?.format().await?)
    }

    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        Ok(Arc::new(self.service(node)?))
    }

    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        ObjectWal::from_location(&self.cluster_id, &request.wal_config)?
            .take_over(request)
            .await
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use crate::testing::{CLUSTER, Disks, OBJECT_WAL, location, record};
    use crate::wal::takeover_request;

    use super::*;

    fn node(epoch: i64) -> Proposer {
        Proposer::new(1, epoch)
    }

    fn wal(disks: &Disks) -> DiskWal {
        DiskWal::new(CLUSTER, &location(1), disks.host(1))
    }

    async fn recovered(log: &Arc<dyn WriteAheadLogTrait>) -> Vec<u64> {
        log.recover()
            .map(|recovered| recovered.unwrap().record.base_offset())
            .collect()
            .await
    }

    #[tokio::test]
    async fn a_disk_is_not_formatted_by_open() {
        let disks = Disks::default();
        let wal = wal(&disks);

        let unformatted = wal.open(node(1)).await.unwrap().start().await;

        assert!(matches!(unformatted, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn a_disk_is_formatted_only_after_a_format() {
        let disks = Disks::default();
        let wal = wal(&disks);
        let before = wal.formatted(node(1)).await.unwrap();

        wal.format(node(1)).await.unwrap();

        assert!(!before);
        assert!(wal.formatted(node(1)).await.unwrap());
    }

    #[tokio::test]
    async fn a_formatted_disk_opens() {
        let disks = Disks::default();
        let wal = wal(&disks);

        wal.format(node(1)).await.unwrap();
        let formatted = wal.open(node(1)).await.unwrap().start().await;

        assert!(formatted.is_ok());
    }

    #[tokio::test]
    async fn a_node_that_returns_recovers_what_it_wrote() {
        let disks = Disks::default();
        let wal = wal(&disks);
        wal.format(node(1)).await.unwrap();
        let log = wal.open(node(1)).await.unwrap();
        log.start().await.unwrap();
        recovered(&log).await;
        log.reset().await.unwrap();
        for base_offset in 0..3 {
            log.append(record(base_offset)).await.unwrap();
        }

        disks.host(1).exit_process();
        let returned = wal.open(node(2)).await.unwrap();
        returned.start().await.unwrap();

        assert_eq!(recovered(&returned).await, [0, 1, 2]);
    }

    #[tokio::test]
    async fn an_object_wal_is_taken_over_from_its_bucket() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = format!("1@file://{}", directory.path().display());
        let fenced = Proposer::new(2, 1);
        ObjectWal::from_location(CLUSTER, &bucket)
            .unwrap()
            .open(fenced)
            .await
            .unwrap();
        let disks = Disks::default();

        let taken = wal(&disks)
            .take_over(&takeover_request(fenced, &bucket))
            .await;

        assert!(taken.is_ok());
    }

    #[tokio::test]
    async fn checking_formatted_does_not_create_a_missing_device() {
        let host = Arc::new(s3stream::disk::MemoryHost::default());
        let wal = DiskWal::new(
            CLUSTER,
            "0@disk:///missing/wal?capacity=65536",
            host.clone(),
        );

        assert!(!wal.formatted(node(1)).await.unwrap());
        let opened = host.open_exclusive(Path::new("/missing/wal"));
        assert_eq!(opened.err().unwrap().kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn a_location_that_is_not_a_disk_is_refused() {
        let disks = Disks::default();
        let wal = DiskWal::new(CLUSTER, OBJECT_WAL, disks.host(1));

        let refused = wal.open(node(1)).await.err().unwrap();

        assert!(
            matches!(refused, StreamError::Wal(WalError::Refused(_))),
            "{refused}"
        );
    }
}
