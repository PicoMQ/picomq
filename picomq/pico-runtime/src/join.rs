use std::sync::Arc;
use std::time::Duration;

use picomq_metadata::{Membership, MetadataError};
use picomq_server::PicoNode;

const PROBE_INTERVAL: Duration = Duration::from_millis(500);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) struct Probes {
    pub http: picomq_http::Probe,
    pub kafka: Arc<picomq_kafka::Probe>,
}

impl Probes {
    async fn answers(&self) -> (bool, bool) {
        tokio::join!(self.http.answers(), self.kafka.answers())
    }
}

/// Joins a node that registered as joining, once clients can reach it: each
/// address it advertises has to reach this node at this epoch. Behind a
/// load balancer that is when the balancer routes to it. Addresses that
/// answer at once are joined before this returns, so a node that needs no
/// wait has none. Otherwise the wait goes on in the task returned, and ends
/// after `limit` with the node joining anyway.
///
/// The wait is for the sake of the other active nodes, which serve the
/// shards meanwhile. With none, nothing is served until this node joins, so
/// it joins at once.
pub(crate) async fn join(
    node: Arc<PicoNode>,
    probes: Probes,
    limit: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    if !others_active(&node) || probes.answers().await == (true, true) {
        propose(&node).await;
        return None;
    }

    Some(tokio::spawn(async move {
        let (mut http, mut kafka) = (false, false);
        let answered = async {
            loop {
                (http, kafka) = probes.answers().await;
                if http && kafka {
                    return;
                }
                tokio::time::sleep(PROBE_INTERVAL).await;
            }
        };
        if tokio::time::timeout(limit, answered).await.is_err() {
            tracing::warn!(
                http,
                kafka,
                limit_secs = limit.as_secs(),
                "an advertised address did not answer as this node, joining anyway"
            );
        }

        propose(&node).await;
    }))
}

fn others_active(node: &PicoNode) -> bool {
    let local = node.lookup().local();

    local
        .nodes()
        .values()
        .any(|row| row.node_id != node.node_id() && row.membership == Membership::Active)
}

async fn propose(node: &PicoNode) {
    loop {
        match node.metadata().join_node().await {
            Ok(()) => return tracing::info!("joined the cluster"),
            Err(error @ MetadataError::NodeEpochMismatch { .. }) => {
                return tracing::warn!(%error, "not joined, this node was fenced or replaced");
            }
            Err(error) => {
                tracing::warn!(%error, "could not join yet");
                tokio::time::sleep(RETRY_INTERVAL).await;
            }
        }
    }
}
