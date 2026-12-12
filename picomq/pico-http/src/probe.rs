use std::time::Duration;

use picomq_server::PicoNode;

use crate::forward::{NODE_EPOCH, NODE_ID, NODE_PATH};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct Probe {
    client: Option<reqwest::Client>,
    url: String,
    node_id: String,
    node_epoch: String,
}

impl Probe {
    // The certificate is not verified. The request carries no credential,
    // and the answer can only move the node to the state the limit would
    // bring it to anyway, so a forged answer gains nothing. Verifying would
    // make a node with a private certificate wait out the limit at each
    // start unless it was also told to trust itself.
    pub fn new(node: &PicoNode, address: &str) -> Self {
        let proposer = node.metadata().proposer();
        let client = reqwest::Client::builder()
            .timeout(PROBE_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(true)
            .build();

        Self {
            client: client.ok(),
            url: format!("{}{NODE_PATH}", address.trim_end_matches('/')),
            node_id: proposer.node_id.to_string(),
            node_epoch: proposer.node_epoch.to_string(),
        }
    }

    pub async fn answers(&self) -> bool {
        let Some(client) = &self.client else {
            return false;
        };
        let Ok(response) = client.get(&self.url).send().await else {
            return false;
        };
        let header = |name: &str| response.headers().get(name)?.to_str().ok();

        header(NODE_ID) == Some(&self.node_id) && header(NODE_EPOCH) == Some(&self.node_epoch)
    }
}
