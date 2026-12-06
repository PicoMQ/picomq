use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use picomq_metadata::Proposer;
use s3stream::block::{BlockWalConfig, BlockWalService, Host, ReservationMode};
use s3stream::{
    Error as StreamError, FailoverRequest, NoopReservationService, ReservationService, WalError,
    WriteAheadLogTrait,
};

use super::peers::PeerReservations;
use super::{Wal, node_and_epoch};

pub const UNOPENED_EPOCH: i64 = 0;

pub struct BlockWal {
    cluster_id: String,
    location: String,
    host: Arc<dyn Host>,
    opened: OnceLock<Opened>,
}

struct Opened {
    node: Proposer,
    peers: Arc<PeerReservations>,
}

impl BlockWal {
    pub fn new(cluster_id: &str, location: &str, host: Arc<dyn Host>) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            host,
            opened: OnceLock::new(),
        }
    }

    fn config(&self, location: &str, node_id: u32, epoch: u64) -> Result<BlockWalConfig, WalError> {
        let mut config = BlockWalConfig::from_uri(location)?;
        config.cluster_id = self.cluster_id.clone();
        config.node_id = node_id;
        config.epoch = epoch;

        Ok(config)
    }

    fn owner(&self, node: Proposer) -> Result<BlockWalService, WalError> {
        let (node_id, epoch) = node_and_epoch(node);
        let config = self.config(&self.location, node_id, epoch)?;

        BlockWalService::open_owner(self.host.as_ref(), config).map_err(WalError::from)
    }

    fn peer(&self, opened: &Opened, location: &str) -> Result<BlockWalConfig, WalError> {
        let (node_id, epoch) = node_and_epoch(opened.node);

        self.config(location, node_id, epoch)
    }

    fn reservation_service(
        &self,
        location: &str,
        mode: ReservationMode,
    ) -> Result<Arc<dyn ReservationService>, WalError> {
        if mode == ReservationMode::None {
            return Ok(Arc::new(NoopReservationService));
        }

        let opened = self
            .opened
            .get()
            .ok_or_else(|| WalError::Refused("this node's WAL is not open yet".into()))?;
        let peer = self.peer(opened, location)?;

        Ok(opened.peers.service(&peer)?)
    }
}

#[async_trait]
impl Wal for BlockWal {
    fn location(&self) -> String {
        self.location.clone()
    }

    async fn format(&self, node: Proposer) -> Result<(), StreamError> {
        Ok(self.owner(node)?.format().await?)
    }

    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let service = self.owner(node)?;

        self.opened.get_or_init(|| Opened {
            node,
            peers: Arc::new(PeerReservations::new(self.host.clone())),
        });

        Ok(Arc::new(service))
    }

    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let config = self.config(&request.wal_config, request.node_id, request.node_epoch)?;

        let reservation_service =
            self.reservation_service(&request.wal_config, config.reservation_mode)?;
        let service =
            BlockWalService::open_takeover(self.host.as_ref(), config, reservation_service)
                .map_err(WalError::from)?;

        Ok(Arc::new(service))
    }

    async fn join_peers(&self, locations: &[String]) {
        let Some(opened) = self.opened.get() else {
            return;
        };

        let peers: Vec<BlockWalConfig> = locations
            .iter()
            .filter_map(|location| match self.peer(opened, location) {
                Ok(peer) => Some(peer),
                Err(error) => {
                    tracing::warn!(%error, location, "a zone peer's WAL location does not parse");
                    None
                }
            })
            .filter(|peer| peer.reservation_mode == ReservationMode::Device)
            .collect();
        let reservations = opened.peers.clone();

        let joined = tokio::task::spawn_blocking(move || reservations.join(&peers)).await;
        if let Err(error) = joined {
            tracing::warn!(%error, "joining the devices of zone peers failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use crate::testing::{CLUSTER, OBJECT_WAL, ZoneHosts, location, path, record, unreserved};
    use crate::wal::takeover_request;

    use super::*;

    fn node(node_id: i32) -> Proposer {
        Proposer::new(node_id, 1)
    }

    fn wal(zone: &ZoneHosts, node_id: i32, location: &str) -> BlockWal {
        BlockWal::new(CLUSTER, location, zone.host(node_id))
    }

    async fn recovered(log: &Arc<dyn WriteAheadLogTrait>) -> Vec<u64> {
        log.recover()
            .map(|recovered| recovered.unwrap().record.base_offset())
            .collect()
            .await
    }

    async fn formatted_and_reset(wal: &BlockWal, node: Proposer) -> Arc<dyn WriteAheadLogTrait> {
        wal.format(node).await.unwrap();
        let log = wal.open(node).await.unwrap();
        log.start().await.unwrap();
        recovered(&log).await;
        log.reset().await.unwrap();

        log
    }

    struct TakenOver {
        records: Vec<u64>,
        owner: Arc<dyn WriteAheadLogTrait>,
        peer: Arc<dyn WriteAheadLogTrait>,
    }

    async fn node_two_taken_over_by_node_one() -> TakenOver {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));
        let peer = formatted_and_reset(&local, node(1)).await;
        let owner = formatted_and_reset(&wal(&zone, 2, &location(2)), node(2)).await;
        for base_offset in 0..3 {
            owner.append(record(base_offset)).await.unwrap();
        }

        let request = takeover_request(node(2), &location(2));
        let taken = local.take_over(&request).await.unwrap();
        taken.start().await.unwrap();

        TakenOver {
            records: recovered(&taken).await,
            owner,
            peer,
        }
    }

    #[tokio::test]
    async fn a_device_is_not_formatted_by_open() {
        let zone = ZoneHosts::new(&[1]);
        let wal = wal(&zone, 1, &location(1));

        let unformatted = wal.open(node(1)).await.unwrap().start().await;

        assert!(matches!(unformatted, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn a_formatted_device_opens() {
        let zone = ZoneHosts::new(&[1]);
        let wal = wal(&zone, 1, &location(1));

        wal.format(node(1)).await.unwrap();
        let formatted = wal.open(node(1)).await.unwrap().start().await;

        assert!(formatted.is_ok());
    }

    #[tokio::test]
    async fn a_takeover_by_a_zone_peer_reads_every_record() {
        let taken_over = node_two_taken_over_by_node_one().await;

        assert_eq!(taken_over.records, [0, 1, 2]);
    }

    #[tokio::test]
    async fn a_takeover_fences_the_owner() {
        let taken_over = node_two_taken_over_by_node_one().await;

        let late = taken_over.owner.append(record(3)).await;

        assert!(matches!(late, Err(WalError::Fenced { .. })));
    }

    #[tokio::test]
    async fn a_takeover_leaves_the_peers_own_wal_writable() {
        let taken_over = node_two_taken_over_by_node_one().await;

        assert!(taken_over.peer.append(record(0)).await.is_ok());
    }

    #[tokio::test]
    async fn a_wal_without_reservations_is_taken_over_without_one() {
        let zone = ZoneHosts::new(&[1, 2]);
        let peer = wal(&zone, 1, &unreserved(1));
        let owner = wal(&zone, 2, &unreserved(2));
        let owned = formatted_and_reset(&owner, node(2)).await;
        owned.append(record(0)).await.unwrap();

        let request = takeover_request(node(2), &unreserved(2));
        let taken = peer.take_over(&request).await.unwrap();
        taken.start().await.unwrap();

        assert_eq!(recovered(&taken).await, [0]);
    }

    #[tokio::test]
    async fn a_reserved_wal_is_not_taken_over_before_this_nodes_own_is_open() {
        let zone = ZoneHosts::new(&[1, 2]);
        let peer = wal(&zone, 1, &location(1));
        let request = takeover_request(node(2), &location(2));

        let early = peer.take_over(&request).await.err().unwrap();

        assert!(
            matches!(early, StreamError::Wal(WalError::Refused(_))),
            "{early}"
        );
    }

    #[tokio::test]
    async fn a_location_that_is_not_a_block_device_is_refused() {
        let zone = ZoneHosts::new(&[1]);
        let peer = wal(&zone, 1, &location(1));
        let request = takeover_request(node(2), OBJECT_WAL);

        let refused = peer.take_over(&request).await.err().unwrap();

        assert!(
            matches!(refused, StreamError::Wal(WalError::Refused(_))),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn an_open_wal_joins_the_device_of_a_zone_peer() {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));
        formatted_and_reset(&local, node(1)).await;

        local.join_peers(&[location(2)]).await;

        assert!(zone.host(1).registration(&path(2)).unwrap().is_some());
    }

    #[tokio::test]
    async fn a_wal_that_is_not_open_joins_no_device() {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));

        local.join_peers(&[location(2)]).await;

        assert_eq!(zone.host(1).registration(&path(2)).unwrap(), None);
    }

    #[tokio::test]
    async fn the_device_of_a_peer_without_reservations_is_not_joined() {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));
        formatted_and_reset(&local, node(1)).await;

        local.join_peers(&[unreserved(2)]).await;

        assert_eq!(zone.host(1).registration(&path(2)).unwrap(), None);
    }

    #[tokio::test]
    async fn a_peer_location_that_does_not_parse_does_not_stop_the_others() {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));
        formatted_and_reset(&local, node(1)).await;

        local
            .join_peers(&[OBJECT_WAL.to_owned(), location(2)])
            .await;

        assert!(zone.host(1).registration(&path(2)).unwrap().is_some());
    }
}
