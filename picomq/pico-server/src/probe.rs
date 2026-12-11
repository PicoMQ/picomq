use std::time::Duration;

use async_trait::async_trait;

pub const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Tells whether an address a node advertises reaches that node at its
/// epoch.
///
/// A probe does not verify the certificate of the address. Its request
/// carries no credential, and its answer can only move the node to the
/// state the join timeout would bring it to anyway, so a forged answer
/// gains nothing. Verifying would make a node with a private certificate
/// wait out the timeout at each start unless it was also told to trust
/// itself.
#[async_trait]
pub trait Probe: Send + Sync {
    fn protocol(&self) -> &'static str;

    async fn reaches(&self) -> bool;
}
