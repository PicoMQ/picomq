use std::sync::Arc;

use async_trait::async_trait;

use crate::apply::apply;
use crate::command::{MetadataCommand, MetadataResult};
use crate::error::MetadataError;
use crate::state::MetadataState;
use crate::view::{MetadataView, ViewPublisher};

/// Outcome of a committed proposal: the version it applied at, plus the
/// command's result. The version feeds `ViewPublisher::wait_version` for
/// read-your-writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Proposed {
    pub version: u64,
    pub result: MetadataResult,
}

/// Where commands are proposed and (once committed) applied.
///
/// `propose` returns only after the command is durably committed, applied,
/// and its resulting view published, so a caller that reads `views.load()`
/// right after a successful propose sees its own write. `Err(Redundant)`
/// means "already applied".
#[async_trait]
pub trait CommandSink: Send + Sync {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError>;

    /// Returns once this node's view holds every command committed before
    /// the call.
    async fn sync(&self) -> Result<(), MetadataError>;
}

/// In-process sink: commands apply serially under a mutex, every successful
/// apply publishes a view. No durability. Failed applies do not consume an
/// index; callers only rely on `version` monotonicity.
pub struct LocalSink {
    state: tokio::sync::Mutex<(MetadataState, u64)>,
    views: Arc<ViewPublisher>,
}

impl LocalSink {
    /// Fresh empty state. Returns the sink and the publisher readers use.
    pub fn new() -> (Self, Arc<ViewPublisher>) {
        let views = Arc::new(ViewPublisher::new());
        let sink = Self {
            state: tokio::sync::Mutex::new((MetadataState::new(), 0)),
            views: views.clone(),
        };
        (sink, views)
    }
}

#[async_trait]
impl CommandSink for LocalSink {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        let mut guard = self.state.lock().await;
        let (state, version) = &mut *guard;
        let result = apply(state, &command)?;
        *version += 1;
        // Publish while still holding the lock so views appear in apply order.
        self.views.publish(MetadataView {
            version: *version,
            state: state.clone(),
        });
        Ok(Proposed {
            version: *version,
            result,
        })
    }

    async fn sync(&self) -> Result<(), MetadataError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::Proposer;

    fn register(node_id: i32, node_epoch: u64) -> MetadataCommand {
        MetadataCommand::RegisterNode {
            wal: String::new(),
            node_id,
            node_epoch,
            http_address: String::new(),
            slots: 1,
            protocol_addresses: Default::default(),
        }
    }

    #[tokio::test]
    async fn propose_applies_and_publishes_in_order() {
        let (sink, views) = LocalSink::new();
        let first = sink.propose(register(1, 10)).await.unwrap();
        assert_eq!(first.version, 1);
        let second = sink
            .propose(MetadataCommand::CreateStream {
                proposer: Proposer::new(1, 10),
            })
            .await
            .unwrap();
        assert_eq!(second.version, 2);
        assert_eq!(second.result, MetadataResult::Id(0));

        // Read-your-writes without waiting: the view is published before
        // propose returns.
        let view = views.load();
        assert_eq!(view.version, 2);
        assert!(view.state.get_stream(0).is_some());
    }

    #[tokio::test]
    async fn failed_propose_consumes_no_index_and_publishes_nothing() {
        let (sink, views) = LocalSink::new();
        sink.propose(register(1, 10)).await.unwrap();
        let err = sink
            .propose(MetadataCommand::CreateStream {
                proposer: Proposer::new(9, 1),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), 5);
        assert_eq!(views.load().version, 1);
        let next = sink
            .propose(MetadataCommand::CreateStream {
                proposer: Proposer::new(1, 10),
            })
            .await
            .unwrap();
        assert_eq!(next.version, 2);
    }
}
