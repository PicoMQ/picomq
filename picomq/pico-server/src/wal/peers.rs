use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use picomq_metadata::{MetadataState, Proposer};
use s3stream::WalError;
use s3stream::block::{BlockReservationService, BlockWalConfig, Host, ReservationMode};

use super::block::device_config;
use super::{engine_identity, zone_peers};

pub(super) struct PeerReservations {
    host: Arc<dyn Host>,
    cluster_id: String,
    local: Proposer,
    services: Mutex<HashMap<String, Arc<BlockReservationService>>>,
}

impl PeerReservations {
    pub(super) fn new(host: Arc<dyn Host>, cluster_id: &str, local: Proposer) -> Self {
        Self {
            host,
            cluster_id: cluster_id.to_owned(),
            local,
            services: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn config(&self, location: &str) -> Result<BlockWalConfig, WalError> {
        device_config(&self.cluster_id, location, engine_identity(self.local))
    }

    pub(super) fn configs(&self, state: &MetadataState) -> Vec<BlockWalConfig> {
        let Some(local) = state.nodes().get(&self.local.node_id) else {
            return Vec::new();
        };

        zone_peers(state, local)
            .filter_map(|row| match self.config(&row.wal) {
                Ok(peer) => Some(peer),
                Err(error) => {
                    tracing::warn!(%error, node_id = row.node_id, "a zone peer's WAL location does not parse");
                    None
                }
            })
            .filter(|peer| peer.reservation_mode == ReservationMode::Device)
            .collect()
    }

    pub(super) fn keep(&self, peers: &[BlockWalConfig]) {
        self.services()
            .retain(|path, _| peers.iter().any(|peer| peer.path == *path));

        for peer in peers {
            if let Err(error) = self.verify_or_join(peer) {
                tracing::warn!(%error, path = peer.path, "no registration on a zone peer's device");
            }
        }
    }

    pub(super) fn service(
        &self,
        peer: &BlockWalConfig,
    ) -> io::Result<Arc<BlockReservationService>> {
        if let Some(service) = self.services().get(&peer.path) {
            return Ok(service.clone());
        }

        let service = Arc::new(BlockReservationService::open(self.host.as_ref(), peer)?);
        self.services().insert(peer.path.clone(), service.clone());
        Ok(service)
    }

    fn verify_or_join(&self, peer: &BlockWalConfig) -> io::Result<()> {
        let service = self.service(peer)?;
        if !service.verify_registration()? {
            service.join()?;
        }

        Ok(())
    }

    fn services(&self) -> MutexGuard<'_, HashMap<String, Arc<BlockReservationService>>> {
        self.services.lock().expect("peer reservations poisoned")
    }
}

#[cfg(test)]
mod tests {
    use s3stream::block::{MemoryHost, reservation_key};

    use crate::testing::{CLUSTER, ZONE, ZoneHosts, location, path, state};

    use super::*;

    const LOCAL: Proposer = Proposer {
        node_id: 1,
        node_epoch: 1,
    };

    fn reservations(host: Arc<MemoryHost>) -> PeerReservations {
        PeerReservations::new(host, CLUSTER, LOCAL)
    }

    fn peer(reservations: &PeerReservations, node_id: i32) -> BlockWalConfig {
        reservations.config(&location(node_id)).unwrap()
    }

    fn held(reservations: &PeerReservations) -> Vec<String> {
        let mut paths: Vec<String> = reservations.services().keys().cloned().collect();
        paths.sort();

        paths
    }

    #[test]
    fn the_peers_to_keep_are_the_reserved_block_devices_of_the_zone() {
        let host = ZoneHosts::new(&[1, 2, 3, 5]).host(1);
        let unreserved = format!("{}?reservation=none", location(5));
        let state = state(&[
            (1, &location(1), ZONE),
            (2, &location(2), ZONE),
            (3, &location(3), "b"),
            (4, "1@s3://wal", ZONE),
            (5, &unreserved, ZONE),
        ]);

        let peers = reservations(host).configs(&state);

        let paths: Vec<&str> = peers.iter().map(|peer| peer.path.as_str()).collect();
        assert_eq!(paths, ["/dev/wal-2"]);
    }

    #[test]
    fn a_kept_peer_holds_this_nodes_registration() {
        let host = ZoneHosts::new(&[1, 2, 3]).host(1);
        let reservations = reservations(host.clone());

        reservations.keep(&[peer(&reservations, 2)]);

        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
        assert_eq!(host.registration(&path(1)).unwrap(), None);
        assert_eq!(host.registration(&path(3)).unwrap(), None);
    }

    #[test]
    fn a_lost_registration_is_joined_again() {
        let host = ZoneHosts::new(&[2]).host(1);
        let reservations = reservations(host.clone());
        reservations.keep(&[peer(&reservations, 2)]);

        host.controller_reset(&path(2)).unwrap();
        let lost = host.registration(&path(2)).unwrap();
        reservations.keep(&[peer(&reservations, 2)]);

        assert_eq!(lost, None);
        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
    }

    #[test]
    fn a_takeover_gets_the_service_that_was_kept() {
        let reservations = reservations(ZoneHosts::new(&[2]).host(1));
        reservations.keep(&[peer(&reservations, 2)]);
        let kept = reservations.services()["/dev/wal-2"].clone();

        let given = reservations.service(&peer(&reservations, 2)).unwrap();

        assert!(Arc::ptr_eq(&kept, &given));
    }

    #[test]
    fn a_peer_that_left_the_zone_is_no_longer_held() {
        let reservations = reservations(ZoneHosts::new(&[2, 3]).host(1));
        reservations.keep(&[peer(&reservations, 2), peer(&reservations, 3)]);

        reservations.keep(&[peer(&reservations, 3)]);

        assert_eq!(held(&reservations), ["/dev/wal-3"]);
    }

    #[test]
    fn a_device_that_does_not_open_does_not_stop_the_others() {
        let host = ZoneHosts::new(&[3]).host(1);
        let reservations = reservations(host.clone());

        reservations.keep(&[peer(&reservations, 2), peer(&reservations, 3)]);

        assert!(host.registration(&path(3)).unwrap().is_some());
        assert_eq!(held(&reservations), ["/dev/wal-3"]);
    }
}
