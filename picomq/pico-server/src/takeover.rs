use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::{MetadataNodeHandle, MetadataState, NodeRow, Proposer, ViewPublisher};
use s3stream::{
    Client as _, Error as StreamError, FailoverFactory, FailoverRequest, ObjectManagerTrait,
    S3StreamEngine, StreamManagerTrait, WriteAheadLogTrait,
};
use tokio::sync::watch;

use crate::leadership;
use crate::wal::{self, Wal, WalKind};

pub(crate) struct TakeoverFactory {
    handle: MetadataNodeHandle,
    wal: Arc<dyn Wal>,
}

impl TakeoverFactory {
    pub(crate) fn new(handle: MetadataNodeHandle, wal: Arc<dyn Wal>) -> Self {
        Self { handle, wal }
    }
}

#[async_trait]
impl FailoverFactory for TakeoverFactory {
    fn get_stream_manager(&self, node_id: u32, _epoch: u64) -> Arc<dyn StreamManagerTrait> {
        Arc::new(self.handle.stream_manager_of(node_id as i32))
    }

    fn get_object_manager(&self, _node_id: u32, _epoch: u64) -> Arc<dyn ObjectManagerTrait> {
        Arc::new(self.handle.object_manager())
    }

    async fn get_wal(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLogTrait>, StreamError> {
        self.wal.take_over(request).await
    }
}

pub(crate) struct Takeover {
    pub(crate) handle: MetadataNodeHandle,
    pub(crate) views: Arc<ViewPublisher>,
    pub(crate) engine: Arc<S3StreamEngine>,
}

impl Takeover {
    pub(crate) async fn run(self, mut leadership: watch::Receiver<bool>, tick: Duration) {
        let local = self.handle.proposer();

        while let Some(leading) = leadership::tick(&mut leadership, tick).await {
            let view = self.views.load();
            if !leading || !view.state.is_live(local) {
                continue;
            }

            for row in takeover_candidates(&view.state, local) {
                if !*leadership.borrow() {
                    break;
                }
                let fenced = Proposer::new(row.node_id, row.epoch);
                let request = wal::takeover_request(fenced, &row.wal);

                if let Err(error) = self.engine.failover(request).await {
                    tracing::warn!(%error, node_id = row.node_id, "wal takeover failed");
                }
            }
        }
    }
}

fn takeover_candidates(state: &MetadataState, local: Proposer) -> Vec<&NodeRow> {
    state
        .nodes()
        .values()
        .filter(|row| row.fenced && row.node_id != local.node_id)
        .filter(|row| WalKind::of(&row.wal) == WalKind::Object)
        .filter(|row| state.opening_count(row.node_id) > 0)
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::testing::{OBJECT_WAL, fence, location, open_stream, register, registration};

    use super::*;

    fn live(state: &mut MetadataState, node_id: i32, wal: &str) -> Proposer {
        register(state, registration(node_id, wal))
    }

    fn fenced_with_open_stream(state: &mut MetadataState, node_id: i32, wal: &str) -> Proposer {
        let proposer = live(state, node_id, wal);
        open_stream(state, proposer);
        fence(state, proposer, proposer);

        proposer
    }

    fn candidate_ids(state: &MetadataState, local: Proposer) -> Vec<i32> {
        takeover_candidates(state, local)
            .into_iter()
            .map(|row| row.node_id)
            .collect()
    }

    #[test]
    fn a_fenced_node_with_an_object_wal_and_open_streams_is_taken_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, OBJECT_WAL);
        fenced_with_open_stream(&mut state, 2, OBJECT_WAL);

        assert_eq!(candidate_ids(&state, local), [2]);
    }

    #[test]
    fn a_node_with_a_disk_wal_takes_an_object_wal_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, &location(1));
        fenced_with_open_stream(&mut state, 2, OBJECT_WAL);

        assert_eq!(candidate_ids(&state, local), [2]);
    }

    #[test]
    fn a_fenced_node_with_a_disk_wal_is_never_taken_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, &location(1));
        fenced_with_open_stream(&mut state, 2, &location(2));

        assert!(candidate_ids(&state, local).is_empty());
    }

    #[test]
    fn a_fenced_node_with_no_open_streams_is_not_taken_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, OBJECT_WAL);
        let idle = live(&mut state, 2, OBJECT_WAL);
        fence(&mut state, idle, idle);

        assert!(candidate_ids(&state, local).is_empty());
    }

    #[test]
    fn a_live_node_is_not_taken_over() {
        let mut state = MetadataState::new();
        let local = live(&mut state, 1, OBJECT_WAL);
        let busy = live(&mut state, 2, OBJECT_WAL);
        open_stream(&mut state, busy);

        assert!(candidate_ids(&state, local).is_empty());
    }

    #[test]
    fn this_node_never_takes_itself_over() {
        let mut state = MetadataState::new();
        let local = fenced_with_open_stream(&mut state, 1, OBJECT_WAL);
        live(&mut state, 2, OBJECT_WAL);

        assert!(candidate_ids(&state, local).is_empty());
    }
}
