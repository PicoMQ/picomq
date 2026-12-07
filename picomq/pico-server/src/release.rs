use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use picomq_metadata::{MetadataState, NodeRow, Proposer, ViewPublisher};
use s3stream::{Client as _, S3StreamEngine};

use crate::elapsed::Elapsed;
use crate::error::{ErrorKind, ServiceError};
use crate::wal::{self, WalKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Released {
    pub node_id: i32,
    pub node_epoch: i64,
    pub closed_streams: usize,
}

pub(crate) struct Release {
    local: Proposer,
    views: Arc<ViewPublisher>,
    engine: Arc<S3StreamEngine>,
    started: Instant,
    fenced: Mutex<Elapsed<(i32, i64)>>,
}

impl Release {
    pub(crate) fn new(
        local: Proposer,
        views: Arc<ViewPublisher>,
        engine: Arc<S3StreamEngine>,
    ) -> Self {
        Self {
            local,
            views,
            engine,
            started: Instant::now(),
            fenced: Mutex::new(Elapsed::new()),
        }
    }

    pub(crate) fn spawn_watch(self: &Arc<Self>, interval: Duration) -> tokio::task::JoinHandle<()> {
        let release = self.clone();

        tokio::spawn(async move {
            loop {
                let view = release.views.load();
                release.observe(&view.state);

                release.views.wait_past(view.applied_index, interval).await;
            }
        })
    }

    fn observe(&self, state: &MetadataState) {
        let clock = self.clock();
        let mut fenced = self.fenced.lock().expect("fenced nodes poisoned");

        fenced.retain(|(node_id, epoch)| {
            state
                .nodes()
                .get(node_id)
                .is_some_and(|row| row.fenced && row.epoch == *epoch)
        });
        for row in state.nodes().values().filter(|row| row.fenced) {
            fenced.elapsed((row.node_id, row.epoch), clock);
        }
    }

    fn fenced_for(&self, row: &NodeRow) -> Duration {
        let clock = self.clock();
        let mut fenced = self.fenced.lock().expect("fenced nodes poisoned");

        Duration::from_millis(fenced.elapsed((row.node_id, row.epoch), clock))
    }

    fn clock(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) async fn release(&self, node_id: i32) -> Result<Released, ServiceError> {
        let view = self.views.load();
        let Some(row) = view.state.nodes().get(&node_id) else {
            return Err(ServiceError::with_message(
                ErrorKind::NotFound,
                None,
                false,
                format!("node {node_id} is not registered"),
            ));
        };
        check(row, self.local, self.fenced_for(row))?;

        let closed_streams = view.state.opening_count(node_id);
        let fenced = Proposer::new(row.node_id, row.epoch);
        self.engine
            .failover(wal::takeover_request(fenced, &row.wal))
            .await?;

        tracing::warn!(
            node_id,
            epoch = row.epoch,
            closed_streams,
            "node released, what was only on its disk is given up"
        );
        Ok(Released {
            node_id,
            node_epoch: row.epoch,
            closed_streams,
        })
    }
}

fn check(row: &NodeRow, local: Proposer, fenced_for: Duration) -> Result<(), ServiceError> {
    let node_id = row.node_id;
    let refused = |kind, message: String| ServiceError::with_message(kind, None, false, message);

    if node_id == local.node_id {
        return Err(refused(
            ErrorKind::BadRequest,
            format!("node {node_id} is this node, ask another node to release it"),
        ));
    }
    if !row.fenced {
        return Err(refused(
            ErrorKind::Conflict,
            format!("node {node_id} is live, only a fenced node is released"),
        ));
    }
    if WalKind::of(&row.wal) != WalKind::Disk {
        return Err(refused(
            ErrorKind::BadRequest,
            format!(
                "node {node_id} keeps its WAL in object storage, which is taken over without a release"
            ),
        ));
    }
    if row.lease.is_zero() {
        return Err(refused(
            ErrorKind::Conflict,
            format!(
                "node {node_id} announced no lease, so nothing says when it stopped acknowledging"
            ),
        ));
    }
    if fenced_for < row.lease {
        let wait = (row.lease - fenced_for).as_secs() + 1;
        return Err(refused(
            ErrorKind::Conflict,
            format!(
                "node {node_id} may still acknowledge writes: its lease is {} s and this node has seen it fenced for {} s. Release it in {wait} s",
                row.lease.as_secs(),
                fenced_for.as_secs()
            ),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use picomq_metadata::Registration;

    use crate::testing::{OBJECT_WAL, fence, location, register, registration};

    use super::*;

    const LEASE: Duration = Duration::from_secs(30);
    const LOCAL: Proposer = Proposer {
        node_id: 1,
        node_epoch: 1,
    };

    fn row(wal: &str, lease: Duration, fenced: bool) -> NodeRow {
        let mut state = MetadataState::new();
        let local = register(&mut state, registration(LOCAL.node_id, OBJECT_WAL));
        let node = register(
            &mut state,
            Registration {
                lease,
                ..registration(2, wal)
            },
        );
        if fenced {
            fence(&mut state, local, node);
        }

        state.nodes()[&2].clone()
    }

    fn refusal(row: &NodeRow, fenced_for: Duration) -> (ErrorKind, String) {
        let refused = check(row, LOCAL, fenced_for).unwrap_err();

        (refused.kind, refused.message)
    }

    #[test]
    fn a_fenced_disk_wal_node_is_released_once_its_lease_has_run_out() {
        let fenced = row(&location(2), LEASE, true);

        assert!(check(&fenced, LOCAL, LEASE).is_ok());
    }

    #[test]
    fn a_node_is_not_released_before_its_lease_has_run_out() {
        let fenced = row(&location(2), LEASE, true);

        let (kind, message) = refusal(&fenced, LEASE - Duration::from_secs(10));

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("Release it in 11 s"), "{message}");
    }

    #[test]
    fn a_live_node_is_not_released() {
        let live = row(&location(2), LEASE, false);

        let (kind, message) = refusal(&live, LEASE);

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("is live"), "{message}");
    }

    #[test]
    fn a_node_with_an_object_wal_is_not_released() {
        let fenced = row(OBJECT_WAL, Duration::ZERO, true);

        let (kind, message) = refusal(&fenced, LEASE);

        assert_eq!(kind, ErrorKind::BadRequest);
        assert!(message.contains("object storage"), "{message}");
    }

    #[test]
    fn a_node_that_announced_no_lease_is_not_released() {
        let fenced = row(&location(2), Duration::ZERO, true);

        let (kind, message) = refusal(&fenced, LEASE);

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("announced no lease"), "{message}");
    }

    #[test]
    fn a_node_does_not_release_itself() {
        let fenced = row(&location(2), LEASE, true);
        let itself = Proposer::new(2, fenced.epoch);

        let refused = check(&fenced, itself, LEASE).unwrap_err();

        assert_eq!(refused.kind, ErrorKind::BadRequest);
    }
}
