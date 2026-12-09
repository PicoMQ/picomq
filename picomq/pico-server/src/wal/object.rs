use std::sync::Arc;

use async_trait::async_trait;
use s3stream::{
    Error as StreamError, FailoverRequest, ObjectReservationService, ObjectStorageTrait,
    ObjectStoreAdapter, ObjectWalConfig, ObjectWalService, OpenMode, ReservationService as _,
    WalError, WriteAheadLogTrait,
};

use picomq_metadata::Proposer;

use super::{Wal, node_and_epoch};

const NAMESPACE: &str = "_kafka_";

/// A WAL in object storage, fenced by a reservation object. A node writes
/// only while the reservation still names its epoch, and a takeover rewrites
/// it.
pub struct ObjectWal {
    cluster_id: String,
    location: String,
    storage: Arc<dyn ObjectStorageTrait>,
}

impl ObjectWal {
    pub fn new(cluster_id: &str, location: &str, storage: Arc<dyn ObjectStorageTrait>) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            storage,
        }
    }

    pub(crate) fn from_location(cluster_id: &str, location: &str) -> Result<Self, StreamError> {
        let storage = Arc::new(ObjectStoreAdapter::from_bucket_uri(location)?);

        Ok(Self::new(cluster_id, location, storage))
    }

    fn storage_for(&self, location: &str) -> Result<Arc<dyn ObjectStorageTrait>, StreamError> {
        if location == self.location {
            return Ok(self.storage.clone());
        }

        Ok(Arc::new(ObjectStoreAdapter::from_bucket_uri(location)?))
    }

    fn config(
        &self,
        location: &str,
        node_id: u32,
        epoch: u64,
        open_mode: OpenMode,
    ) -> Result<ObjectWalConfig, StreamError> {
        let mut config = ObjectWalConfig::from_uri_or_defaults(location)?;
        if !config.namespace.is_empty() {
            return Err(WalError::Refused(format!(
                "{location} sets a namespace, but PicoMQ keeps its WAL objects under {NAMESPACE}. Remove the namespace parameter"
            ))
            .into());
        }
        config.namespace = NAMESPACE.to_owned();
        config.cluster_id = self.cluster_id.clone();
        config.node_id = node_id;
        config.epoch = epoch;
        config.open_mode = open_mode;
        Ok(config)
    }
}

#[async_trait]
impl Wal for ObjectWal {
    fn location(&self) -> String {
        self.location.clone()
    }

    async fn formatted(&self, _node: Proposer) -> Result<bool, StreamError> {
        Ok(true)
    }

    async fn format(&self, _node: Proposer) -> Result<(), StreamError> {
        Ok(())
    }

    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let (node_id, epoch) = node_and_epoch(node);
        let mut config = self.config(&self.location, node_id, epoch, OpenMode::ReadWrite)?;
        let reservation = ObjectReservationService::new(self.storage.clone(), &config);
        reservation.acquire(node_id, epoch, false).await?;

        config.reservation_service = Arc::new(reservation);
        Ok(Arc::new(ObjectWalService::new(
            self.storage.clone(),
            config,
        )))
    }

    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let FailoverRequest {
            node_id,
            node_epoch,
            wal_config,
        } = request;
        let storage = self.storage_for(wal_config)?;
        let mut config = self.config(wal_config, *node_id, *node_epoch, OpenMode::Recovery)?;
        let reservation = ObjectReservationService::new(storage.clone(), &config);

        let visible = reservation.verify(*node_id, *node_epoch, false).await?
            || reservation.verify(*node_id, *node_epoch, true).await?;
        if !visible {
            return Err(StreamError::Unexpected(format!(
                "the WAL of node {node_id} at epoch {node_epoch} is not visible in {wal_config}"
            )));
        }
        reservation.acquire(*node_id, *node_epoch, true).await?;

        config.reservation_service = Arc::new(reservation);
        Ok(Arc::new(ObjectWalService::new(storage, config)))
    }
}

#[cfg(test)]
mod tests {
    use s3stream::MemoryObjectStorage;

    use crate::testing::record;
    use crate::wal::takeover_request;

    use super::*;

    const LOCATION: &str = "0@mem://wal";
    const NODE: Proposer = Proposer {
        node_id: 2,
        node_epoch: 7,
    };

    fn wal() -> ObjectWal {
        ObjectWal::new("cluster", LOCATION, Arc::new(MemoryObjectStorage::new(0)))
    }

    #[tokio::test]
    async fn a_taken_over_wal_rejects_its_owner() {
        let wal = wal();
        let owned = wal.open(NODE).await.unwrap();
        owned.start().await.unwrap();
        owned.append(record(0)).await.unwrap();

        wal.take_over(&takeover_request(NODE, LOCATION))
            .await
            .unwrap();

        let fenced = owned.append(record(1)).await.unwrap_err();
        assert!(matches!(fenced, WalError::Fenced { .. }), "{fenced}");
    }

    #[tokio::test]
    async fn a_location_that_sets_a_namespace_is_refused() {
        let location = "0@mem://wal?namespace=other";
        let wal = ObjectWal::new("cluster", location, Arc::new(MemoryObjectStorage::new(0)));

        let error = wal.open(NODE).await.err().unwrap();

        assert!(error.to_string().contains("sets a namespace"), "{error}");
    }

    #[tokio::test]
    async fn a_takeover_refuses_a_wal_it_cannot_see() {
        let request = takeover_request(NODE, LOCATION);

        let error = wal().take_over(&request).await.err().unwrap();

        assert!(error.to_string().contains("is not visible"), "{error}");
    }

    #[tokio::test]
    async fn a_takeover_refuses_a_newer_incarnation() {
        let wal = wal();
        wal.open(NODE).await.unwrap();
        wal.open(Proposer::new(NODE.node_id, NODE.node_epoch + 1))
            .await
            .unwrap();

        let error = wal
            .take_over(&takeover_request(NODE, LOCATION))
            .await
            .err()
            .unwrap();

        assert!(error.to_string().contains("is not visible"), "{error}");
    }
}
