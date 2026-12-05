use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use picomq_metadata::ViewPublisher;
use s3stream::block::{BlockWalConfig, BlockWalService, Host, ReservationMode};
use s3stream::{
    Error as StreamError, FailoverRequest, NoopReservationService, ReservationService, WalError,
    WriteAheadLogTrait,
};

use super::Wal;
use super::peers::Peers;

pub struct BlockWal {
    cluster_id: String,
    location: String,
    zone: String,
    host: Arc<dyn Host>,
    views: Arc<ViewPublisher>,
    peers: OnceLock<Peers>,
}

impl BlockWal {
    pub fn new(
        cluster_id: &str,
        location: &str,
        zone: &str,
        host: Arc<dyn Host>,
        views: Arc<ViewPublisher>,
    ) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            zone: zone.to_owned(),
            host,
            views,
            peers: OnceLock::new(),
        }
    }

    pub async fn format_at(
        host: &dyn Host,
        cluster_id: &str,
        location: &str,
        node_id: i32,
        epoch: i64,
    ) -> Result<(), StreamError> {
        let config = config(cluster_id, location, node_id as u32, epoch as u64)?;
        let own = BlockWalService::open_owner(host, config).map_err(WalError::from)?;

        Ok(own.format().await?)
    }

    async fn peer_reservation(
        &self,
        config: &BlockWalConfig,
    ) -> Result<Arc<dyn ReservationService>, WalError> {
        if config.reservation_mode == ReservationMode::None {
            return Ok(Arc::new(NoopReservationService));
        }

        let peers = self.peers.get().ok_or(WalError::NotInitialized)?;
        Ok(peers.reservation(config).await?)
    }
}

fn config(
    cluster_id: &str,
    location: &str,
    node_id: u32,
    epoch: u64,
) -> Result<BlockWalConfig, WalError> {
    let mut config = BlockWalConfig::from_uri(location)?;
    config.cluster_id = cluster_id.to_owned();
    config.node_id = node_id;
    config.epoch = epoch;

    Ok(config)
}

#[async_trait]
impl Wal for BlockWal {
    fn location(&self) -> String {
        self.location.clone()
    }

    async fn format(&self, node_id: i32, epoch: i64) -> Result<(), StreamError> {
        let host = self.host.as_ref();

        Self::format_at(host, &self.cluster_id, &self.location, node_id, epoch).await
    }

    async fn open(
        &self,
        node_id: i32,
        epoch: i64,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let config = config(
            &self.cluster_id,
            &self.location,
            node_id as u32,
            epoch as u64,
        )?;
        let own = BlockWalService::open_owner(self.host.as_ref(), config.clone())
            .map_err(WalError::from)?;

        let peers = Peers::spawn(
            self.host.clone(),
            self.views.clone(),
            config,
            self.zone.clone(),
        );
        if self.peers.set(peers).is_err() {
            return Err(StreamError::Unexpected(format!(
                "the WAL in {} is already open",
                self.location
            )));
        }

        Ok(Arc::new(own))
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
        let config = config(&self.cluster_id, wal_config, *node_id, *node_epoch)?;
        let reservation = self.peer_reservation(&config).await?;
        let taken = BlockWalService::open_takeover(self.host.as_ref(), config, reservation)
            .map_err(WalError::from)?;

        Ok(Arc::new(taken))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::StreamExt;
    use s3stream::StreamRecordBatch;

    use super::super::testing::{CLUSTER, ZONE, devices, host, location, views};
    use super::*;

    fn record(base_offset: u64) -> StreamRecordBatch {
        StreamRecordBatch::new(9, 1, base_offset, 1, Bytes::from_static(b"payload"))
    }

    fn takeover(node_id: i32, wal_config: &str) -> FailoverRequest {
        FailoverRequest {
            node_id: node_id as u32,
            node_epoch: 1,
            wal_config: wal_config.to_owned(),
        }
    }

    async fn recovered(log: &Arc<dyn WriteAheadLogTrait>) -> Vec<u64> {
        log.recover()
            .map(|recovered| recovered.unwrap().record.base_offset())
            .collect()
            .await
    }

    async fn opened(wal: &BlockWal, node_id: i32) -> Arc<dyn WriteAheadLogTrait> {
        wal.format(node_id, 1).await.unwrap();
        let log = wal.open(node_id, 1).await.unwrap();
        log.start().await.unwrap();
        recovered(&log).await;
        log.reset().await.unwrap();

        log
    }

    #[tokio::test]
    async fn a_device_is_formatted_by_format_and_never_by_open() {
        let devices = devices(&[1]);
        let nodes = [(1, location(1))];
        let nodes: Vec<(i32, &str, &str)> = nodes
            .iter()
            .map(|(id, wal)| (*id, wal.as_str(), ZONE))
            .collect();
        let first = BlockWal::new(
            CLUSTER,
            &location(1),
            ZONE,
            host(1, &devices),
            views(&nodes),
        );
        let second = BlockWal::new(
            CLUSTER,
            &location(1),
            ZONE,
            host(2, &devices),
            views(&nodes),
        );

        let unformatted = first.open(1, 1).await.unwrap().start().await;
        second.format(1, 2).await.unwrap();
        let formatted = second.open(1, 2).await.unwrap().start().await;

        assert!(matches!(unformatted, Err(WalError::Refused(_))));
        assert!(formatted.is_ok());
    }

    #[tokio::test]
    async fn a_zone_peer_takes_the_wal_over_and_its_owner_is_fenced() {
        let devices = devices(&[1, 2]);
        let (one, two) = (location(1), location(2));
        let views = views(&[(1, &one, ZONE), (2, &two, ZONE)]);
        let peer = BlockWal::new(CLUSTER, &one, ZONE, host(1, &devices), views.clone());
        let owner = BlockWal::new(CLUSTER, &two, ZONE, host(2, &devices), views);
        let own = opened(&peer, 1).await;
        let owned = opened(&owner, 2).await;
        for base_offset in 0..3 {
            owned.append(record(base_offset)).await.unwrap();
        }

        let taken = peer.take_over(&takeover(2, &two)).await.unwrap();
        taken.start().await.unwrap();
        let read = recovered(&taken).await;
        let fenced = owned.append(record(3)).await;

        assert_eq!(read, [0, 1, 2]);
        assert!(matches!(fenced, Err(WalError::Fenced { .. })));
        assert!(own.append(record(0)).await.is_ok());
    }

    #[tokio::test]
    async fn a_wal_without_reservations_is_taken_over_without_one() {
        let devices = devices(&[1, 2]);
        let one = format!("{}?reservation=none", location(1));
        let two = format!("{}?reservation=none", location(2));
        let views = views(&[(1, &one, ZONE), (2, &two, ZONE)]);
        let peer = BlockWal::new(CLUSTER, &one, ZONE, host(1, &devices), views.clone());
        let owner = BlockWal::new(CLUSTER, &two, ZONE, host(2, &devices), views);
        let owned = opened(&owner, 2).await;
        owned.append(record(0)).await.unwrap();

        let taken = peer.take_over(&takeover(2, &two)).await.unwrap();
        taken.start().await.unwrap();

        assert_eq!(recovered(&taken).await, [0]);
    }

    #[tokio::test]
    async fn a_reserved_wal_is_not_taken_over_before_this_nodes_own_is_open() {
        let devices = devices(&[1, 2]);
        let (one, two) = (location(1), location(2));
        let views = views(&[(1, &one, ZONE), (2, &two, ZONE)]);
        let peer = BlockWal::new(CLUSTER, &one, ZONE, host(1, &devices), views);

        let early = peer.take_over(&takeover(2, &two)).await.err().unwrap();

        assert!(matches!(early, StreamError::Wal(WalError::NotInitialized)));
    }

    #[tokio::test]
    async fn a_location_that_is_not_a_block_device_is_refused() {
        let devices = devices(&[1]);
        let one = location(1);
        let nodes = views(&[(1, &one, ZONE)]);
        let peer = BlockWal::new(CLUSTER, &one, ZONE, host(1, &devices), nodes);

        let refused = peer.take_over(&takeover(2, "1@s3://wal")).await.err();

        assert!(matches!(
            refused,
            Some(StreamError::Wal(WalError::Refused(_)))
        ));
    }

    #[tokio::test]
    async fn a_wal_opens_once() {
        let devices = devices(&[1]);
        let one = location(1);
        let wal = BlockWal::new(
            CLUSTER,
            &one,
            ZONE,
            host(1, &devices),
            views(&[(1, &one, ZONE)]),
        );
        let _open = opened(&wal, 1).await;

        assert!(wal.open(1, 2).await.is_err());
    }
}
