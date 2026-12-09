use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use picomq_metadata::{
    CommandSink, MetadataCommand, MetadataError, MetadataNodeHandle, MetadataResult, MetadataState,
    NodeRow, Proposer, ViewPublisher,
};

use crate::error::{ErrorKind, ServiceError};
use crate::wal::WalKind;
use picomq_common::elapsed::Elapsed;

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
            fenced: Mutex::new(Elapsed::default()),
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
            fenced.track(Proposer::new(row.node_id, row.epoch), clock);
        }
    }

    fn fenced_for(&self, node: Proposer) -> Duration {
        let clock = self.clock();
        let fenced = self.fenced.lock().expect("fenced nodes poisoned");

        Duration::from_millis(fenced.elapsed(node, clock))
    }

    fn clock(&self) -> u64 {
        picomq_common::millis(self.started.elapsed())
    }

    pub(crate) async fn release(&self, node_id: i32) -> Result<Released, ServiceError> {
        let row = require_node(&self.views.load().state, node_id)?;
        let node = Proposer::new(row.node_id, row.epoch);
        validate_release(&row, self.handle.proposer(), self.fenced_for(node))?;

        let streams = self
            .handle
            .release_node(node_id, row.epoch)
            .await
            .map_err(|error| map_release_error(node, error))?;

        tracing::warn!(
            node_id,
            epoch = row.epoch,
            streams,
            "node released, what was only in its WAL is given up"
        );
        Ok(Released { node, streams })
    }
}

pub async fn release_through_metadata(
    sink: &dyn CommandSink,
    views: &ViewPublisher,
    node_id: i32,
) -> Result<Released, ServiceError> {
    sink.sync().await?;
    let seen = require_node(&views.load().state, node_id)?;
    validate_disk_wal_node(&seen)?;
    tokio::time::sleep(seen.timeout).await;

    sink.sync().await?;
    let now = require_node(&views.load().state, node_id)?;
    if (now.epoch, now.heartbeats) != (seen.epoch, seen.heartbeats) {
        return Err(node_is_live(&seen));
    }
    if !now.fenced {
        match sink
            .propose(MetadataCommand::FenceNode {
                proposer: None,
                node_id,
                node_epoch: seen.epoch,
                heartbeats: seen.heartbeats,
            })
            .await
        {
            Ok(_) => {}
            Err(error) if error.is_redundant() => {
                sink.sync().await?;
                let after = require_node(&views.load().state, node_id)?;
                if !(after.fenced
                    && after.epoch == seen.epoch
                    && after.heartbeats == seen.heartbeats)
                {
                    return Err(node_is_live(&seen));
                }
            }
            Err(error) => return Err(error.into()),
        }
    }

    let node = Proposer::new(seen.node_id, seen.epoch);
    let proposed = sink
        .propose(MetadataCommand::ReleaseNode {
            proposer: None,
            node_id,
            node_epoch: seen.epoch,
        })
        .await
        .map_err(|error| map_release_error(node, error))?;
    let MetadataResult::Count(streams) = proposed.result else {
        return Err(refused(
            ErrorKind::Internal,
            format!("unexpected release result {:?}", proposed.result),
        ));
    };

    tracing::warn!(
        node_id,
        epoch = seen.epoch,
        streams,
        "node released through metadata, what was only in its WAL is given up"
    );
    Ok(Released { node, streams })
}

fn node_is_live(row: &NodeRow) -> ServiceError {
    refused(
        ErrorKind::Conflict,
        format!(
            "node {} heartbeated or started again within its node timeout of {} s, so it is live. Stop it, or release it from another node once it is fenced",
            row.node_id,
            row.timeout.as_secs()
        ),
    )
}

fn require_node(state: &MetadataState, node_id: i32) -> Result<NodeRow, ServiceError> {
    state.nodes().get(&node_id).cloned().ok_or_else(|| {
        refused(
            ErrorKind::NotFound,
            format!("node {node_id} is not registered"),
        )
    })
}

fn map_release_error(node: Proposer, error: MetadataError) -> ServiceError {
    if !error.is_redundant() {
        return error.into();
    }

    refused(
        ErrorKind::Conflict,
        format!("node {} returned before it was released", node.node_id),
    )
}

fn refused(kind: ErrorKind, message: String) -> ServiceError {
    ServiceError::with_message(kind, None, false, message)
}

fn validate_release(
    row: &NodeRow,
    local: Proposer,
    fenced_for: Duration,
) -> Result<(), ServiceError> {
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
    validate_disk_wal_node(row)?;
    if fenced_for < row.timeout {
        let wait = picomq_common::millis(row.timeout - fenced_for)
            .div_ceil(1000)
            .max(1);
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

fn validate_disk_wal_node(row: &NodeRow) -> Result<(), ServiceError> {
    let node_id = row.node_id;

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
            ErrorKind::BadRequest,
            format!(
                "node {node_id} announced no node timeout, so nothing says when it stopped acknowledging"
            ),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use picomq_metadata::{LocalSink, Registration};

    use crate::testing::{OBJECT_WAL, fence, location, open_stream, register, registration};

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

    const SHORT: Duration = Duration::from_millis(50);

    fn alone(wal: &str) -> (LocalSink, Arc<ViewPublisher>) {
        let mut state = MetadataState::new();
        let node = register(
            &mut state,
            Registration {
                timeout: SHORT,
                ..registration(1, wal)
            },
        );
        open_stream(&mut state, node);

        LocalSink::with_state(state, 0)
    }

    #[tokio::test]
    async fn a_lone_node_is_fenced_and_released_through_metadata() {
        let (sink, views) = alone(&location(1));

        let released = release_through_metadata(&sink, &views, 1).await.unwrap();

        assert_eq!(released.streams, 1);
        let state = &views.load().state;
        assert!(state.nodes()[&1].fenced);
        assert_eq!(state.opening_count(1), 0);
    }

    #[tokio::test]
    async fn a_node_with_an_object_wal_is_not_released_through_metadata() {
        let (sink, views) = alone(OBJECT_WAL);

        let refused = release_through_metadata(&sink, &views, 1)
            .await
            .unwrap_err();

        assert_eq!(refused.kind, ErrorKind::BadRequest);
        assert!(!views.load().state.nodes()[&1].fenced);
    }

    #[tokio::test]
    async fn an_unknown_node_is_not_released_through_metadata() {
        let (sink, views) = alone(&location(1));

        let refused = release_through_metadata(&sink, &views, 9)
            .await
            .unwrap_err();

        assert_eq!(refused.kind, ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn a_node_that_heartbeats_during_the_wait_is_not_released() {
        let (sink, views) = alone(&location(1));
        let node = Proposer::new(1, views.load().state.nodes()[&1].epoch);
        let sink = Arc::new(sink);
        let beating = {
            let sink = sink.clone();
            tokio::spawn(async move {
                tokio::time::sleep(SHORT / 5).await;
                sink.propose(MetadataCommand::Heartbeat { proposer: node })
                    .await
                    .unwrap();
            })
        };

        let refused = release_through_metadata(sink.as_ref(), &views, 1)
            .await
            .unwrap_err();
        beating.await.unwrap();

        assert_eq!(refused.kind, ErrorKind::Conflict);
        let state = &views.load().state;
        assert!(!state.nodes()[&1].fenced);
        assert_eq!(state.opening_count(1), 1);
    }

    #[tokio::test]
    async fn a_node_that_returns_during_the_wait_is_not_released() {
        let (sink, views) = alone(&location(1));
        let sink = Arc::new(sink);
        let returning = {
            let sink = sink.clone();
            tokio::spawn(async move {
                tokio::time::sleep(SHORT / 5).await;
                let registration = Registration {
                    timeout: SHORT,
                    ..registration(1, &location(1))
                };
                sink.propose(MetadataCommand::RegisterNode(registration))
                    .await
                    .unwrap();
            })
        };

        let refused = release_through_metadata(sink.as_ref(), &views, 1)
            .await
            .unwrap_err();
        returning.await.unwrap();

        assert_eq!(refused.kind, ErrorKind::Conflict);
        assert_eq!(views.load().state.opening_count(1), 1);
    }

    fn refusal(row: &NodeRow, fenced_for: Duration) -> (ErrorKind, String) {
        let refused = validate_release(row, LOCAL, fenced_for).unwrap_err();

        (refused.kind, refused.message)
    }

    #[tokio::test]
    async fn release_through_metadata_succeeds_if_fenced_concurrently_without_heartbeat() {
        use async_trait::async_trait;
        use picomq_metadata::sink::Proposed;

        struct RacingFence {
            inner: LocalSink,
            raced: std::sync::atomic::AtomicBool,
        }

        #[async_trait]
        impl CommandSink for RacingFence {
            async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
                if matches!(command, MetadataCommand::FenceNode { .. })
                    && !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = self.inner.propose(command.clone()).await?;
                }
                self.inner.propose(command).await
            }

            async fn sync(&self) -> Result<(), MetadataError> {
                self.inner.sync().await
            }
        }

        let (inner, views) = alone(&location(1));
        let sink = RacingFence {
            inner,
            raced: std::sync::atomic::AtomicBool::new(false),
        };

        let released = release_through_metadata(&sink, &views, 1).await.unwrap();

        assert_eq!(released.streams, 1);
        let state = &views.load().state;
        assert!(state.nodes()[&1].fenced);
        assert_eq!(state.opening_count(1), 0);
    }

    #[test]
    fn a_fenced_disk_wal_node_is_released_once_fenced_for_its_node_timeout() {
        let fenced = row(&location(2), TIMEOUT, true);

        assert!(validate_release(&fenced, LOCAL, TIMEOUT).is_ok());
    }

    #[test]
    fn a_node_is_not_released_before_it_was_fenced_for_its_node_timeout() {
        let fenced = row(&location(2), TIMEOUT, true);

        let (kind, message) = refusal(&fenced, TIMEOUT - Duration::from_secs(10));

        assert_eq!(kind, ErrorKind::Conflict);
        assert!(message.contains("Release it in 10 s"), "{message}");

        let (kind, message) = refusal(&fenced, TIMEOUT - Duration::from_millis(10_001));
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

        assert_eq!(kind, ErrorKind::BadRequest);
        assert!(message.contains("announced no node timeout"), "{message}");
    }

    #[test]
    fn a_node_does_not_release_itself() {
        let fenced = row(&location(2), TIMEOUT, true);
        let itself = Proposer::new(2, fenced.epoch);

        let refused = validate_release(&fenced, itself, TIMEOUT).unwrap_err();

        assert_eq!(refused.kind, ErrorKind::BadRequest);
    }
}
