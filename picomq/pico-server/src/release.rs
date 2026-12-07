use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};

use crate::elapsed::Elapsed;
use crate::error::{ErrorKind, ServiceError};
use crate::wal::WalKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Released {
    pub node: Proposer,
    pub streams: u64,
}

pub(crate) struct Release {
    handle: MetadataNodeHandle,
    views: Arc<ViewPublisher>,
    started: Instant,
    fenced: Mutex<Elapsed<Proposer>>,
}

impl Release {
    pub(crate) fn new(handle: MetadataNodeHandle, views: Arc<ViewPublisher>) -> Self {
        Self {
            handle,
            views,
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

        fenced.retain(|node| {
            state
                .nodes()
                .get(&node.node_id)
                .is_some_and(|row| row.fenced && row.epoch == node.node_epoch)
        });
        for row in state.nodes().values().filter(|row| row.fenced) {
            fenced.elapsed(Proposer::new(row.node_id, row.epoch), clock);
        }
    }

    fn fenced_for(&self, node: Proposer) -> Duration {
        let clock = self.clock();
        let mut fenced = self.fenced.lock().expect("fenced nodes poisoned");

        Duration::from_millis(fenced.elapsed(node, clock))
    }

    fn clock(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) async fn release(&self, node_id: i32) -> Result<Released, ServiceError> {
        let view = self.views.load();
        let Some(row) = view.state.nodes().get(&node_id) else {
            return Err(refused(
                ErrorKind::NotFound,
                format!("node {node_id} is not registered"),
            ));
        };
        let node = Proposer::new(row.node_id, row.epoch);
        check(row, self.handle.proposer(), self.fenced_for(node))?;

        let streams = match self.handle.release_node(node_id, row.epoch).await {
            Ok(streams) => streams,
            Err(error) if error.is_redundant() => {
                return Err(refused(
                    ErrorKind::Conflict,
                    format!("node {node_id} returned before it was released"),
                ));
            }
            Err(error) => return Err(error.into()),
        };

        tracing::warn!(
            node_id,
            epoch = row.epoch,
            streams,
            "node released, what was only in its WAL is given up"
        );
        Ok(Released { node, streams })
    }
}

fn refused(kind: ErrorKind, message: String) -> ServiceError {
    ServiceError::with_message(kind, None, false, message)
}

fn check(row: &NodeRow, local: Proposer, fenced_for: Duration) -> Result<(), ServiceError> {
    let node_id = row.node_id;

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
    if row.timeout.is_zero() {
        return Err(refused(
            ErrorKind::Conflict,
            format!(
                "node {node_id} announced no node timeout, so nothing says when it stopped acknowledging"
            ),
        ));
    }
    if fenced_for < row.timeout {
        let wait = (row.timeout - fenced_for).as_secs() + 1;
        return Err(refused(
            ErrorKind::Conflict,
            format!(
                "node {node_id} may still acknowledge writes: its node timeout is {} s and this node has seen it fenced for {} s. Release it in {wait} s",
                row.timeout.as_secs(),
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

    const TIMEOUT: Duration = Duration::from_secs(30);
    const LOCAL: Proposer = Proposer {
        node_id: 1,
        node_epoch: 1,
    };

    fn row(wal: &str, timeout: Duration, fenced: bool) -> NodeRow {
        let mut state = MetadataState::new();
        let local = register(&mut state, registration(LOCAL.node_id, OBJECT_WAL));
        let node = register(
            &mut state,
            Registration {
                timeout,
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
    fn a_fenced_disk_wal_node_is_released_once_fenced_for_its_node_timeout() {
        let fenced = row(&location(2), TIMEOUT, true);

        assert!(check(&fenced, LOCAL, TIMEOUT).is_ok());
    }

    #[test]
    fn a_node_is_not_released_before_it_was_fenced_for_its_node_timeout() {
        let fenced = row(&location(2), TIMEOUT, true);

        let (kind, message) = refusal(&fenced, TIMEOUT - Duration::from_secs(10));

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("Release it in 11 s"), "{message}");
    }

    #[test]
    fn a_live_node_is_not_released() {
        let live = row(&location(2), TIMEOUT, false);

        let (kind, message) = refusal(&live, TIMEOUT);

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("is live"), "{message}");
    }

    #[test]
    fn a_node_with_an_object_wal_is_not_released() {
        let fenced = row(OBJECT_WAL, TIMEOUT, true);

        let (kind, message) = refusal(&fenced, TIMEOUT);

        assert_eq!(kind, ErrorKind::BadRequest);
        assert!(message.contains("object storage"), "{message}");
    }

    #[test]
    fn a_node_that_announced_no_node_timeout_is_not_released() {
        let fenced = row(&location(2), Duration::ZERO, true);

        let (kind, message) = refusal(&fenced, TIMEOUT);

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("announced no node timeout"), "{message}");
    }

    #[test]
    fn a_node_does_not_release_itself() {
        let fenced = row(&location(2), TIMEOUT, true);
        let itself = Proposer::new(2, fenced.epoch);

        let refused = check(&fenced, itself, TIMEOUT).unwrap_err();

        assert_eq!(refused.kind, ErrorKind::BadRequest);
    }
}
