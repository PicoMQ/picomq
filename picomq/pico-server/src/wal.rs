//! A node's write-ahead log: its own, opened at its registered epoch and
//! fenced against takeovers, and a fenced node's, opened by the leader to
//! recover it.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use s3stream::{
    Error as StreamError, FailoverRequest, IdUri, ObjectReservationService, ObjectStorageTrait,
    ObjectStoreAdapter, ObjectWalConfig, ObjectWalService, OpenMode, ReservationService as _,
    WriteAheadLogTrait,
};

#[async_trait]
pub trait Wal: Send + Sync {
    /// Where the WAL lives, recorded on the node's registration so another
    /// node can take it over.
    fn location(&self) -> String;

    /// Opens this node's WAL. Writes fail once another node takes it over.
    async fn open(
        &self,
        node_id: u32,
        epoch: u64,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    /// Opens a fenced node's WAL to recover it, fencing its writer.
    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError>;

    /// Deletes what is left of a node's WAL, and its reservation. Only for
    /// a node whose id never registers again: a node that came back under
    /// the same id would lose the reservation it had just taken.
    async fn remove(&self, request: &FailoverRequest) -> Result<(), StreamError>;
}

/// Where a WAL setting comes from. The WAL's location may carry it as a
/// parameter, and a value given there is never replaced without a word.
///
/// | setting       | the location has it | the location does not |
/// |---------------|---------------------|-----------------------|
/// | `Unset`       | the location's      | the engine's default  |
/// | `Fallback(v)` | the location's      | `v`                   |
/// | `Given(v)`    | refused             | `v`                   |
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Setting<T> {
    #[default]
    Unset,
    Fallback(T),
    Given(T),
}

impl<T> Setting<T> {
    fn resolve(self, location: Option<&IdUri>, parameter: &str) -> Result<Option<T>, StreamError> {
        let in_location = location.is_some_and(|uri| uri.extension_str(parameter).is_some());
        match (self, in_location) {
            (Setting::Given(_), true) => Err(StreamError::Unexpected(format!(
                "the WAL location sets {parameter}, and the same setting is given outside it"
            ))),
            (Setting::Given(value), false) | (Setting::Fallback(value), false) => Ok(Some(value)),
            (Setting::Fallback(_), true) | (Setting::Unset, _) => Ok(None),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Flush {
    pub interval: Setting<Duration>,
    pub bytes: Setting<u64>,
    pub min_interval: Setting<Duration>,
    pub waiting_bytes: Setting<u64>,
    pub uploads: Setting<usize>,
}

impl Flush {
    fn apply(self, location: &str, config: &mut ObjectWalConfig) -> Result<(), StreamError> {
        let location = IdUri::parse(location).ok();
        let location = location.as_ref();

        if let Some(interval) = self.interval.resolve(location, "batchInterval")? {
            config.batch_interval = interval;
        }
        if let Some(bytes) = self.bytes.resolve(location, "maxBytesInBatch")? {
            config.max_bytes_in_batch = bytes;
        }
        if let Some(min_interval) = self.min_interval.resolve(location, "minBatchInterval")? {
            config.min_batch_interval = min_interval;
        }
        if let Some(waiting_bytes) = self.waiting_bytes.resolve(location, "maxUnflushedBytes")? {
            config.max_unflushed_bytes = waiting_bytes;
        }
        if let Some(uploads) = self.uploads.resolve(location, "maxInflightUploadCount")? {
            config.max_inflight_upload_count = uploads.max(1);
        }
        Ok(())
    }
}

/// A WAL in object storage, fenced by a reservation object. A node writes
/// only while the reservation still names its epoch, and a takeover rewrites
/// it.
pub struct ObjectWal {
    cluster_id: String,
    location: String,
    storage: Arc<dyn ObjectStorageTrait>,
    pub flush: Flush,
}

impl ObjectWal {
    pub fn new(cluster_id: &str, location: &str, storage: Arc<dyn ObjectStorageTrait>) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            storage,
            flush: Flush::default(),
        }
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
        config.cluster_id = self.cluster_id.clone();
        config.node_id = node_id;
        config.epoch = epoch;
        config.open_mode = open_mode;
        Ok(config)
    }

    fn reservation(
        &self,
        storage: &Arc<dyn ObjectStorageTrait>,
        config: &ObjectWalConfig,
    ) -> ObjectReservationService {
        ObjectReservationService::new(storage.clone(), self.cluster_id.clone(), config.bucket_id)
    }
}

#[async_trait]
impl Wal for ObjectWal {
    fn location(&self) -> String {
        self.location.clone()
    }

    async fn open(
        &self,
        node_id: u32,
        epoch: u64,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let mut config = self.config(&self.location, node_id, epoch, OpenMode::ReadWrite)?;
        self.flush.apply(&self.location, &mut config)?;
        tracing::info!(
            interval = ?config.batch_interval,
            bytes = config.max_bytes_in_batch,
            min_interval = ?config.min_batch_interval,
            waiting_bytes = config.max_unflushed_bytes,
            uploads = config.max_inflight_upload_count,
            "wal flush settings"
        );
        let reservation = self.reservation(&self.storage, &config);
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
        let reservation = self.reservation(&storage, &config);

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

    async fn remove(&self, request: &FailoverRequest) -> Result<(), StreamError> {
        let FailoverRequest {
            node_id,
            node_epoch,
            wal_config,
        } = request;
        let storage = self.storage_for(wal_config)?;
        let config = self.config(wal_config, *node_id, *node_epoch, OpenMode::Recovery)?;
        let reservation = self.reservation(&storage, &config);

        // Taken first, so a writer that is still alive stops before its
        // objects go.
        reservation.acquire(*node_id, *node_epoch, true).await?;
        ObjectWalService::delete(&*storage, &config).await?;
        reservation.release(*node_id).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use s3stream::{MemoryObjectStorage, StreamRecordBatch, WalError};

    use super::*;

    const LOCATION: &str = "0@mem://wal";

    fn wal() -> ObjectWal {
        ObjectWal::new("cluster", LOCATION, Arc::new(MemoryObjectStorage::new(0)))
    }

    fn record(offset: u64) -> StreamRecordBatch {
        StreamRecordBatch::new(9, 1, offset, 1, Bytes::from_static(b"payload"))
    }

    #[test]
    fn a_setting_gives_way_to_the_location_unless_it_is_given() {
        let location = "0@mem://wal?batchInterval=5&maxBytesInBatch=100";
        let mut config = ObjectWalConfig::from_uri_or_defaults(location).unwrap();

        let flush = Flush {
            interval: Setting::Unset,
            bytes: Setting::Fallback(4096),
            min_interval: Setting::Fallback(Duration::from_millis(50)),
            waiting_bytes: Setting::Given(1 << 20),
            uploads: Setting::Unset,
        };
        flush.apply(location, &mut config).unwrap();

        assert_eq!(config.batch_interval, Duration::from_millis(5));
        assert_eq!(config.max_bytes_in_batch, 100);
        assert_eq!(config.min_batch_interval, Duration::from_millis(50));
        assert_eq!(config.max_unflushed_bytes, 1 << 20);
        assert_eq!(config.max_inflight_upload_count, 50);
    }

    #[test]
    fn a_setting_given_twice_is_refused() {
        let location = "0@mem://wal?maxBytesInBatch=100";
        let mut config = ObjectWalConfig::from_uri_or_defaults(location).unwrap();

        let flush = Flush {
            bytes: Setting::Given(4096),
            ..Flush::default()
        };
        let refused = flush.apply(location, &mut config).unwrap_err();

        assert!(refused.to_string().contains("maxBytesInBatch"), "{refused}");
        assert_eq!(config.max_bytes_in_batch, 100);
    }

    fn takeover(node_id: u32, node_epoch: u64) -> FailoverRequest {
        FailoverRequest {
            node_id,
            node_epoch,
            wal_config: LOCATION.to_owned(),
        }
    }

    #[tokio::test]
    async fn a_taken_over_wal_rejects_its_owner() {
        let wal = wal();
        let own = wal.open(2, 7).await.unwrap();
        own.start().await.unwrap();
        own.append(record(0)).await.unwrap();

        wal.take_over(&takeover(2, 7)).await.unwrap();

        let fenced = own.append(record(1)).await.unwrap_err();
        assert!(matches!(fenced, WalError::Fenced { .. }), "{fenced}");
    }

    #[tokio::test]
    async fn a_removed_wal_leaves_no_object_and_no_reservation() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let wal = ObjectWal::new("cluster", LOCATION, storage.clone());
        let own = wal.open(2, 7).await.unwrap();
        own.start().await.unwrap();
        own.append(record(0)).await.unwrap();
        own.shutdown_gracefully().await;
        assert!(!storage.list("").await.unwrap().is_empty());

        wal.remove(&takeover(2, 7)).await.unwrap();

        let left = storage.list("").await.unwrap();
        assert!(left.is_empty(), "{left:?}");
        wal.remove(&takeover(2, 7)).await.unwrap();
    }

    #[tokio::test]
    async fn a_takeover_refuses_a_wal_it_cannot_see() {
        let error = wal().take_over(&takeover(2, 7)).await.err().unwrap();

        assert!(error.to_string().contains("is not visible"), "{error}");
    }

    #[tokio::test]
    async fn a_takeover_refuses_a_newer_incarnation() {
        let wal = wal();
        wal.open(2, 7).await.unwrap();
        wal.open(2, 8).await.unwrap();

        let error = wal.take_over(&takeover(2, 7)).await.err().unwrap();
        assert!(error.to_string().contains("is not visible"), "{error}");
    }
}
