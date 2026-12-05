use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use picomq_metadata::{MetadataState, ViewPublisher};
use s3stream::block::{BlockReservationService, BlockWalConfig, Host, ReservationMode};

pub(super) struct Peers {
    registrations: Arc<Registrations>,
    keeper: tokio::task::JoinHandle<()>,
}

struct Registrations {
    host: Arc<dyn Host>,
    own: BlockWalConfig,
    zone: String,
    held: Mutex<HashMap<String, Arc<BlockReservationService>>>,
}

impl Peers {
    pub(super) fn spawn(
        host: Arc<dyn Host>,
        views: Arc<ViewPublisher>,
        own: BlockWalConfig,
        zone: String,
    ) -> Self {
        let interval = own.verify_interval;
        let registrations = Arc::new(Registrations {
            host,
            own,
            zone,
            held: Mutex::new(HashMap::new()),
        });

        let kept = registrations.clone();
        let keeper = tokio::spawn(async move {
            loop {
                let devices = kept.devices(&views.load().state);
                let keeping = kept.clone();
                let _ = tokio::task::spawn_blocking(move || keeping.keep(&devices)).await;

                tokio::time::sleep(interval).await;
            }
        });

        Self {
            registrations,
            keeper,
        }
    }

    pub(super) async fn reservation(
        &self,
        device: &BlockWalConfig,
    ) -> io::Result<Arc<BlockReservationService>> {
        let registrations = self.registrations.clone();
        let device = device.clone();

        tokio::task::spawn_blocking(move || registrations.registered(&device))
            .await
            .map_err(io::Error::other)?
    }
}

impl Drop for Peers {
    fn drop(&mut self) {
        self.keeper.abort();
    }
}

impl Registrations {
    fn devices(&self, state: &MetadataState) -> Vec<BlockWalConfig> {
        state
            .nodes()
            .values()
            .filter(|row| row.node_id as u32 != self.own.node_id && row.zone == self.zone)
            .filter_map(|row| BlockWalConfig::from_uri(&row.wal).ok())
            .filter(|device| device.reservation_mode == ReservationMode::Device)
            .collect()
    }

    fn keep(&self, devices: &[BlockWalConfig]) {
        self.held()
            .retain(|path, _| devices.iter().any(|device| device.path == *path));

        for device in devices {
            if let Err(error) = self.registered(device) {
                tracing::warn!(%error, path = device.path, "no registration on a zone peer's device");
            }
        }
    }

    fn registered(&self, device: &BlockWalConfig) -> io::Result<Arc<BlockReservationService>> {
        let held = self.held().get(&device.path).cloned();
        let reservation = match held {
            Some(reservation) => reservation,
            None => self.open(device)?,
        };
        if !reservation.verify_registration()? {
            reservation.join()?;
        }

        self.held().insert(device.path.clone(), reservation.clone());
        Ok(reservation)
    }

    fn open(&self, device: &BlockWalConfig) -> io::Result<Arc<BlockReservationService>> {
        let handle = self.host.open_reservation(Path::new(&device.path))?;

        Ok(Arc::new(BlockReservationService::new(
            handle,
            &self.own.cluster_id,
            self.own.node_id,
            self.own.epoch,
            device.settle_time,
        )))
    }

    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<BlockReservationService>>> {
        self.held.lock().expect("peer registrations poisoned")
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use s3stream::block::MemoryHost;
    use s3stream::block::reservation_key;

    use super::super::testing::{CLUSTER, ZONE, devices, host, location, path, state, views};
    use super::*;

    fn own(node_id: u32) -> BlockWalConfig {
        BlockWalConfig {
            cluster_id: CLUSTER.into(),
            node_id,
            epoch: 1,
            verify_interval: Duration::from_millis(10),
            ..BlockWalConfig::from_uri(&location(node_id as i32)).unwrap()
        }
    }

    fn registrations(host: &Arc<MemoryHost>, node_id: u32) -> Registrations {
        Registrations {
            host: host.clone(),
            own: own(node_id),
            zone: ZONE.into(),
            held: Mutex::new(HashMap::new()),
        }
    }

    fn device(node_id: i32) -> BlockWalConfig {
        BlockWalConfig::from_uri(&location(node_id)).unwrap()
    }

    #[test]
    fn a_node_registers_on_the_reserved_block_devices_of_its_zone_peers_only() {
        let devices = devices(&[1, 2, 3, 5]);
        let host = host(1, &devices);
        let unreserved = format!("{}?reservation=none", location(5));
        let state = state(&[
            (1, &location(1), ZONE),
            (2, &location(2), ZONE),
            (3, &location(3), "b"),
            (4, "1@s3://wal", ZONE),
            (5, &unreserved, ZONE),
        ]);
        let registrations = registrations(&host, 1);

        let peers = registrations.devices(&state);
        registrations.keep(&peers);

        let paths: Vec<&str> = peers.iter().map(|device| device.path.as_str()).collect();
        assert_eq!(paths, ["/dev/wal-2"]);
        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
        for other in [1, 3, 5] {
            assert_eq!(host.registration(&path(other)).unwrap(), None);
        }
    }

    #[test]
    fn a_lost_registration_is_joined_again() {
        let devices = devices(&[2]);
        let host = host(1, &devices);
        let registrations = registrations(&host, 1);
        registrations.keep(&[device(2)]);

        host.controller_reset(&path(2)).unwrap();
        let lost = host.registration(&path(2)).unwrap();
        registrations.keep(&[device(2)]);

        assert_eq!(lost, None);
        assert_eq!(
            host.registration(&path(2)).unwrap(),
            Some(reservation_key(CLUSTER, 1, 1))
        );
    }

    #[test]
    fn a_takeover_gets_the_registration_that_was_kept() {
        let devices = devices(&[2]);
        let registrations = registrations(&host(1, &devices), 1);
        registrations.keep(&[device(2)]);
        let kept = registrations.held()["/dev/wal-2"].clone();

        let given = registrations.registered(&device(2)).unwrap();

        assert!(Arc::ptr_eq(&kept, &given));
    }

    #[test]
    fn a_device_that_left_the_zone_is_no_longer_held() {
        let devices = devices(&[2, 3]);
        let registrations = registrations(&host(1, &devices), 1);
        registrations.keep(&[device(2), device(3)]);

        registrations.keep(&[device(3)]);

        let held: Vec<String> = registrations.held().keys().cloned().collect();
        assert_eq!(held, ["/dev/wal-3"]);
    }

    #[test]
    fn a_device_that_does_not_open_does_not_stop_the_others() {
        let devices = devices(&[3]);
        let host = host(1, &devices);
        let registrations = registrations(&host, 1);

        registrations.keep(&[device(2), device(3)]);

        assert!(host.registration(&path(3)).unwrap().is_some());
    }

    #[tokio::test]
    async fn peers_are_kept_registered_in_the_background() {
        let devices = devices(&[1, 2]);
        let host = host(1, &devices);
        let views = views(&[(1, &location(1), ZONE), (2, &location(2), ZONE)]);
        let peers = Peers::spawn(host.clone(), views, own(1), ZONE.into());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while host.registration(&path(2)).unwrap().is_none() {
            assert!(tokio::time::Instant::now() < deadline, "never registered");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        host.controller_reset(&path(2)).unwrap();
        while host.registration(&path(2)).unwrap().is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "never registered again"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(peers);
    }
}
