//! Log ownership: which node serves a log (the HTTP layer turns a remote
//! owner into a 307 redirect).
//!
//! A log's stream belongs to a shard, and a shard has one owner: its
//! holder unless that node is fenced, or the node a free shard is assigned
//! to. The decision table:
//!
//! 1. partition of a topic that does not exist → local (create lands on
//!    this node).
//! 2. this node owns the shard → local. A free shard is taken on first use.
//! 3. another node owns the shard → remote.
//! 4. the shard has no owner → unavailable. A fenced node's shard has none
//!    until its WAL is replayed. A request for it is refused until then,
//!    and Kafka clients are told there is no leader yet.
//!
//! A group that does not exist yet has no stream, but it has a shard, worked
//! out from its name. Its log is located by that shard, so every node sends
//! the group's first request to the same node. A node that served it itself
//! would send a client from node to node for as long as the group is not
//! there.

use std::sync::Arc;

use async_trait::async_trait;
use picomq_metadata::{Local, Lookup};

use crate::error::ServiceError;
use crate::log::Log;
use crate::service::S3StreamService;
use crate::shards::Shards;
use crate::types::{Location, LogStream, NodeMeta, Owner};

#[async_trait]
pub trait OwnershipService: Send + Sync {
    async fn owner_of(&self, log: &Log) -> Result<Owner, ServiceError>;

    async fn owners_of(&self, logs: &[Log]) -> Result<Vec<Owner>, ServiceError> {
        let mut owners = Vec::with_capacity(logs.len());
        for log in logs {
            owners.push(self.owner_of(log).await?);
        }
        Ok(owners)
    }

    fn local_node(&self) -> NodeMeta;
}

pub struct MetadataOwnershipService {
    lookup: Arc<Lookup>,
    node_id: i32,
    http_address: String,
    service: Arc<S3StreamService>,
}

impl MetadataOwnershipService {
    pub fn new(
        lookup: Arc<Lookup>,
        node_id: i32,
        http_address: String,
        service: Arc<S3StreamService>,
    ) -> Self {
        Self {
            lookup,
            node_id,
            http_address,
            service,
        }
    }

    fn owner(&self, local: &Local, log: &Log, log_stream: Option<LogStream>) -> Owner {
        let Some(LogStream {
            stream_id,
            shard_id,
        }) = log_stream
        else {
            let location = match log {
                Log::Partition(_) => Location::Local,
                Log::Group(name) => self.location(local, self.service.group_shard(name)),
            };
            return Owner {
                stream_id: None,
                epoch: 0,
                location,
            };
        };

        Owner {
            stream_id: Some(stream_id),
            epoch: local.shard(shard_id).epoch,
            location: self.location(local, shard_id),
        }
    }

    fn location(&self, local: &Local, shard_id: u64) -> Location {
        match Shards::owner(local, shard_id) {
            Some(owner) if owner == self.node_id => Location::Local,
            Some(node_id) => Location::Remote {
                node_id,
                address: local.get_node_address(node_id).map(str::to_owned),
            },
            None => Location::Unavailable,
        }
    }
}

#[async_trait]
impl OwnershipService for MetadataOwnershipService {
    async fn owner_of(&self, log: &Log) -> Result<Owner, ServiceError> {
        let log_stream = self.service.log_stream(log).await?;
        Ok(self.owner(&self.lookup.local(), log, log_stream))
    }

    async fn owners_of(&self, logs: &[Log]) -> Result<Vec<Owner>, ServiceError> {
        let log_streams = self.service.log_streams(logs).await?;
        let local = self.lookup.local();
        Ok(logs
            .iter()
            .zip(log_streams)
            .map(|(log, log_stream)| self.owner(&local, log, log_stream))
            .collect())
    }

    fn local_node(&self) -> NodeMeta {
        NodeMeta {
            node_id: self.node_id,
            advertised_address: self.http_address.clone(),
        }
    }
}
