use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use picomq_metadata::MetadataError;
use picomq_server::PicoNode;
use picomq_server::probe::Probe;

const PROBE_INTERVAL: Duration = Duration::from_millis(500);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// The wait for the advertised addresses is for the sake of the other
/// active nodes, which serve the shards meanwhile. With none, nothing is
/// served until this node joins, so it joins at once.
pub(crate) async fn join(
    node: Arc<PicoNode>,
    probes: Vec<Arc<dyn Probe>>,
    timeout: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    if !others_active(&node) || unreached(&probes).await.is_empty() {
        propose(&node).await;
        return None;
    }

    Some(tokio::spawn(async move {
        let mut protocols = Vec::new();
        let reached = async {
            loop {
                protocols = unreached(&probes).await;
                if protocols.is_empty() {
                    return;
                }
                tokio::time::sleep(PROBE_INTERVAL).await;
            }
        };
        if tokio::time::timeout(timeout, reached).await.is_err() {
            tracing::warn!(
                ?protocols,
                timeout_secs = timeout.as_secs(),
                "an advertised address did not reach this node, joining anyway"
            );
        }

        propose(&node).await;
    }))
}

async fn unreached(probes: &[Arc<dyn Probe>]) -> Vec<&'static str> {
    let reached = join_all(probes.iter().map(|probe| probe.reaches())).await;
    let unreached = probes.iter().zip(reached).filter(|(_, reached)| !reached);

    unreached.map(|(probe, _)| probe.protocol()).collect()
}

fn others_active(node: &PicoNode) -> bool {
    let local = node.lookup().local();

    local
        .nodes()
        .values()
        .any(|row| row.node_id != node.node_id() && row.active())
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
