use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use picomq_metadata::{MetadataState, Proposer};
use s3stream::block::{BlockWalConfig, BlockWalService, Host, ReservationMode};
use s3stream::{
    Error as StreamError, FailoverRequest, NoopReservationService, ReservationService, WalError,
    WriteAheadLogTrait,
};

use super::peers::PeerReservations;
use super::{Wal, engine_identity};

pub struct BlockWal {
    cluster_id: String,
    location: String,
    host: Arc<dyn Host>,
    peers: OnceLock<Arc<PeerReservations>>,
}

impl BlockWal {
    pub fn new(cluster_id: &str, location: &str, host: Arc<dyn Host>) -> Self {
        Self {
            cluster_id: cluster_id.to_owned(),
            location: location.to_owned(),
            host,
            peers: OnceLock::new(),
        }
    }

    pub async fn format_device(
        host: &dyn Host,
        cluster_id: &str,
        location: &str,
        node: Proposer,
    ) -> Result<(), StreamError> {
        let config = device_config(cluster_id, location, engine_identity(node))?;
        let service = BlockWalService::open_owner(host, config).map_err(WalError::from)?;

        Ok(service.format().await?)
    }

    fn reservation_service(
        &self,
        location: &str,
        mode: ReservationMode,
    ) -> Result<Arc<dyn ReservationService>, WalError> {
        if mode == ReservationMode::None {
            return Ok(Arc::new(NoopReservationService));
        }

        let peers = self
            .peers
            .get()
            .ok_or_else(|| WalError::Refused("this node's WAL is not open yet".into()))?;
        let peer = peers.config(location)?;

        Ok(peers.service(&peer)?)
    }
}

pub(super) fn device_config(
    cluster_id: &str,
    location: &str,
    (node_id, epoch): (u32, u64),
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

    async fn format(&self, node: Proposer) -> Result<(), StreamError> {
        Self::format_device(self.host.as_ref(), &self.cluster_id, &self.location, node).await
    }

    async fn open(&self, node: Proposer) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let config = device_config(&self.cluster_id, &self.location, engine_identity(node))?;
        let service =
            BlockWalService::open_owner(self.host.as_ref(), config).map_err(WalError::from)?;

        self.peers.get_or_init(|| {
            Arc::new(PeerReservations::new(
                self.host.clone(),
                &self.cluster_id,
                node,
            ))
        });

        Ok(Arc::new(service))
    }

    async fn take_over(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        let fenced = (request.node_id, request.node_epoch);
        let config = device_config(&self.cluster_id, &request.wal_config, fenced)?;

        let reservation_service =
            self.reservation_service(&request.wal_config, config.reservation_mode)?;
        let service =
            BlockWalService::open_takeover(self.host.as_ref(), config, reservation_service)
                .map_err(WalError::from)?;

        Ok(Arc::new(service))
    }

    async fn keep_peers(&self, state: &MetadataState) {
        let Some(peers) = self.peers.get().cloned() else {
            return;
        };

        let configs = peers.configs(state);
        let kept = tokio::task::spawn_blocking(move || peers.keep(&configs)).await;
        if let Err(error) = kept {
            tracing::warn!(%error, "keeping zone peer registrations failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use crate::testing::{CLUSTER, ZONE, ZoneHosts, location, path, record, state, takeover};

    use super::*;

    const UNRESERVED: &str = "?reservation=none";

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
    async fn a_zone_peer_takes_the_wal_over_and_its_owner_is_fenced() {
        let zone = ZoneHosts::new(&[1, 2]);
        let peer = wal(&zone, 1, &location(1));
        let owner = wal(&zone, 2, &location(2));
        let local = formatted_and_reset(&peer, node(1)).await;
        let owned = formatted_and_reset(&owner, node(2)).await;
        for base_offset in 0..3 {
            owned.append(record(base_offset)).await.unwrap();
        }

        let request = takeover(node(2), &location(2));
        let taken = peer.take_over(&request).await.unwrap();
        taken.start().await.unwrap();
        let read = recovered(&taken).await;
        let fenced = owned.append(record(3)).await;

        assert_eq!(read, [0, 1, 2]);
        assert!(matches!(fenced, Err(WalError::Fenced { .. })));
        assert!(local.append(record(0)).await.is_ok());
    }

    #[tokio::test]
    async fn a_wal_without_reservations_is_taken_over_without_one() {
        let zone = ZoneHosts::new(&[1, 2]);
        let unreserved = format!("{}{UNRESERVED}", location(2));
        let peer = wal(&zone, 1, &format!("{}{UNRESERVED}", location(1)));
        let owner = wal(&zone, 2, &unreserved);
        let owned = formatted_and_reset(&owner, node(2)).await;
        owned.append(record(0)).await.unwrap();

        let request = takeover(node(2), &unreserved);
        let taken = peer.take_over(&request).await.unwrap();
        taken.start().await.unwrap();

        assert_eq!(recovered(&taken).await, [0]);
    }

    #[tokio::test]
    async fn a_reserved_wal_is_not_taken_over_before_this_nodes_own_is_open() {
        let zone = ZoneHosts::new(&[1, 2]);
        let peer = wal(&zone, 1, &location(1));
        let request = takeover(node(2), &location(2));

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
        let request = takeover(node(2), "1@s3://wal");

        let refused = peer.take_over(&request).await.err().unwrap();

        assert!(
            matches!(refused, StreamError::Wal(WalError::Refused(_))),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn an_open_wal_keeps_this_node_registered_on_its_zone_peers() {
        let zone = ZoneHosts::new(&[1, 2]);
        let local = wal(&zone, 1, &location(1));
        let state = state(&[(1, &location(1), ZONE), (2, &location(2), ZONE)]);

        local.keep_peers(&state).await;
        let before_open = zone.host(1).registration(&path(2)).unwrap();
        formatted_and_reset(&local, node(1)).await;
        local.keep_peers(&state).await;
        let after_open = zone.host(1).registration(&path(2)).unwrap();

        assert_eq!(before_open, None);
        assert!(after_open.is_some());
    }
}
