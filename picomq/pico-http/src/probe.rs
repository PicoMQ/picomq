use async_trait::async_trait;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use picomq_server::PicoNode;
use picomq_server::probe::PROBE_TIMEOUT;

use crate::forward::NODE_ID;

const NODE_EPOCH: &str = "pico-node-epoch";
pub(crate) const NODE_PATH: &str = "/_node";

pub struct Probe {
    client: Option<reqwest::Client>,
    url: String,
    node_id: String,
    node_epoch: String,
}

impl Probe {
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
}

#[async_trait]
impl picomq_server::probe::Probe for Probe {
    fn protocol(&self) -> &'static str {
        "http"
    }

    async fn reaches(&self) -> bool {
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

pub(crate) fn identity(node: &PicoNode) -> Response {
    let proposer = node.metadata().proposer();
    let mut response = StatusCode::NO_CONTENT.into_response();

    let headers = response.headers_mut();
    headers.insert(NODE_ID, HeaderValue::from(proposer.node_id));
    headers.insert(NODE_EPOCH, HeaderValue::from(proposer.node_epoch));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
