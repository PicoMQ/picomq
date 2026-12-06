use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use s3stream::block::{BlockReservationService, BlockWalConfig, Host};

pub(super) struct PeerReservations {
    host: Arc<dyn Host>,
    services: Mutex<HashMap<String, Arc<BlockReservationService>>>,
}

impl PeerReservations {
    pub(super) fn new(host: Arc<dyn Host>) -> Self {
        Self {
            host,
            services: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn join(&self, peers: &[BlockWalConfig]) {
        self.services()
            .retain(|path, _| peers.iter().any(|peer| peer.path == *path));

        for peer in peers {
            if let Err(error) = self.verify_or_join(peer) {
                tracing::warn!(%error, path = peer.path, "a zone peer's device is not joined");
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

    use crate::testing::{CLUSTER, ZoneHosts, location, path};

    use super::*;

    fn reservations(host: Arc<MemoryHost>) -> PeerReservations {
        PeerReservations::new(host)
    }

    fn peer(node_id: i32) -> BlockWalConfig {
        BlockWalConfig {
            cluster_id: CLUSTER.to_owned(),
            node_id: 1,
            epoch: 1,
            ..BlockWalConfig::from_uri(&location(node_id)).unwrap()
        }
    }

    fn joined(reservations: &PeerReservations) -> Vec<String> {
        let mut paths: Vec<String> = reservations.services().keys().cloned().collect();
        paths.sort();

        paths
    }

    #[test]
    fn a_joined_device_holds_this_nodes_key() {
        let host = ZoneHosts::new(&[2]).host(1);
        let reservations = reservations(host.clone());

        reservations.join(&[peer(2)]);

        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
    }

    #[test]
    fn a_device_that_is_not_a_peers_is_not_joined() {
        let host = ZoneHosts::new(&[1, 2, 3]).host(1);
        let reservations = reservations(host.clone());

        reservations.join(&[peer(2)]);

        assert_eq!(host.registration(&path(1)).unwrap(), None);
        assert_eq!(host.registration(&path(3)).unwrap(), None);
    }

    #[test]
    fn a_device_that_lost_this_nodes_key_is_joined_again() {
        let host = ZoneHosts::new(&[2]).host(1);
        let reservations = reservations(host.clone());
        reservations.join(&[peer(2)]);

        host.controller_reset(&path(2)).unwrap();
        let lost = host.registration(&path(2)).unwrap();
        reservations.join(&[peer(2)]);

        assert_eq!(lost, None);
        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
    }

    #[test]
    fn a_takeover_gets_the_service_that_joined() {
        let reservations = reservations(ZoneHosts::new(&[2]).host(1));
        reservations.join(&[peer(2)]);
        let joined = reservations.services()["/dev/wal-2"].clone();

        let given = reservations.service(&peer(2)).unwrap();

        assert!(Arc::ptr_eq(&joined, &given));
    }

    #[test]
    fn a_peer_that_left_the_zone_is_no_longer_held() {
        let reservations = reservations(ZoneHosts::new(&[2, 3]).host(1));
        reservations.join(&[peer(2), peer(3)]);

        reservations.join(&[peer(3)]);

        assert_eq!(joined(&reservations), ["/dev/wal-3"]);
    }

    #[test]
    fn a_device_that_does_not_open_does_not_stop_the_others() {
        let host = ZoneHosts::new(&[3]).host(1);
        let reservations = reservations(host.clone());

        reservations.join(&[peer(2), peer(3)]);

        assert!(host.registration(&path(3)).unwrap().is_some());
        assert_eq!(joined(&reservations), ["/dev/wal-3"]);
    }
}
