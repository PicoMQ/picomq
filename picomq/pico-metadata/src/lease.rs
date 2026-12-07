use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A node's right to acknowledge writes that only it can see. It lasts for
/// `duration` after the node sent its last successful heartbeat. A zero
/// duration never runs out.
pub struct Lease {
    duration: Duration,
    renewed: Mutex<Instant>,
}

impl Lease {
    pub fn new(duration: Duration, sent: Instant) -> Self {
        Self {
            duration,
            renewed: Mutex::new(sent),
        }
    }

    pub fn duration(&self) -> Duration {
        self.duration
    }

    pub fn renew(&self, sent: Instant) {
        let mut renewed = self.renewed.lock().expect("lease poisoned");
        if sent > *renewed {
            *renewed = sent;
        }
    }

    pub fn held(&self, now: Instant) -> bool {
        if self.duration.is_zero() {
            return true;
        }
        let renewed = *self.renewed.lock().expect("lease poisoned");

        now.saturating_duration_since(renewed) < self.duration
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(30);

    #[test]
    fn a_lease_is_held_until_its_duration_after_the_last_heartbeat_was_sent() {
        let sent = Instant::now();
        let lease = Lease::new(LEASE, sent);

        assert!(lease.held(sent));
        assert!(lease.held(sent + LEASE - Duration::from_millis(1)));
        assert!(!lease.held(sent + LEASE));
        assert!(!lease.held(sent + LEASE * 10));
    }

    #[test]
    fn a_heartbeat_renews_the_lease_from_when_it_was_sent() {
        let registered = Instant::now();
        let lease = Lease::new(LEASE, registered);
        let sent = registered + LEASE / 2;

        lease.renew(sent);

        assert!(lease.held(registered + LEASE));
        assert!(!lease.held(sent + LEASE));
    }

    #[test]
    fn a_lease_that_ran_out_is_held_again_after_a_heartbeat() {
        let registered = Instant::now();
        let lease = Lease::new(LEASE, registered);
        let late = registered + LEASE * 3;
        let ran_out = !lease.held(late);

        lease.renew(late);

        assert!(ran_out);
        assert!(lease.held(late + Duration::from_secs(1)));
    }

    #[test]
    fn an_older_heartbeat_does_not_shorten_the_lease() {
        let registered = Instant::now();
        let lease = Lease::new(LEASE, registered);
        let newer = registered + Duration::from_secs(20);
        lease.renew(newer);

        lease.renew(registered + Duration::from_secs(5));

        assert!(lease.held(newer + LEASE - Duration::from_millis(1)));
    }

    #[test]
    fn a_zero_lease_never_runs_out() {
        let sent = Instant::now();
        let lease = Lease::new(Duration::ZERO, sent);

        assert!(lease.held(sent + Duration::from_secs(86_400)));
    }
}
