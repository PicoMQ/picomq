use std::sync::Arc;

use picomq_auth::Authorizer;
use picomq_metadata::{Lookup, MetadataNodeHandle};
use picomq_server::{
    GroupCoordinator, MetadataOwnershipService, PicoNode, RequestMemory, S3StreamService, Topics,
};

use crate::probe::Probe;

/// Shared broker state wired from a running Pico node.
#[derive(Clone)]
pub struct BrokerContext {
    pub node_id: i32,
    pub cluster_id: String,
    pub topics: Arc<Topics>,
    pub ownership: Arc<MetadataOwnershipService>,
    pub lookup: Arc<Lookup>,
    pub metadata: MetadataNodeHandle,
    pub groups: Arc<GroupCoordinator>,
    pub service: Arc<S3StreamService>,
    pub requests: Arc<RequestMemory>,
    pub authorizer: Option<Arc<Authorizer>>,
    pub probe: Option<Arc<Probe>>,
}

impl BrokerContext {
    pub fn new(node: &PicoNode, authorizer: Option<Arc<Authorizer>>) -> Self {
        Self {
            authorizer,
            probe: None,
            node_id: node.node_id(),
            cluster_id: node.config().cluster_id.clone(),
            topics: node.topics(),
            ownership: node.ownership(),
            lookup: node.lookup(),
            metadata: node.metadata().clone(),
            groups: node.groups(),
            service: node.service(),
            requests: node.requests(),
        }
    }

    pub fn with_probe(self, probe: Arc<Probe>) -> Self {
        Self {
            probe: Some(probe),
            ..self
        }
    }

    pub fn broker_id(&self) -> i32 {
        self.node_id
    }
}
