use std::error::Error;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;

use picomq_core::topic::{Topic, TopicId};

use crate::catalog::{CatalogRow, GroupRow, TokenRow};
use crate::changes::Changes;
use crate::keys::Keys;
use crate::state::{Counters, ObjectRow, ProducersRow};

#[derive(Debug, Clone, thiserror::Error)]
pub enum StoreError {
    #[error("metadata store is unavailable: {0}")]
    Unavailable(Arc<dyn Error + Send + Sync>),
    #[error("metadata store data is invalid: {0}")]
    Corrupt(Arc<dyn Error + Send + Sync>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub version: u64,
    pub counters: Counters,
    pub changes: Changes,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Since {
    Current,
    Changed {
        version: u64,
        counters: Counters,
        changes: Changes,
    },
    Reloaded(Snapshot),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Commit {
    pub counters: Counters,
    pub changes: Changes,
}

pub type Step<'a> = Box<dyn FnOnce(Snapshot) -> Commit + Send + 'a>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listing {
    Topics,
    Groups,
    Tokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Counts {
    pub shards: u64,
    pub objects: u64,
    pub bytes: u64,
    pub prepared: u64,
    pub destroyed: u64,
    pub oldest_destroyed: Option<u64>,
    pub topics: u64,
    pub tokens: u64,
}

/// What a shard durably is: its objects and its trims, as
/// `(stream_id, offset)`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Manifest {
    pub objects: Vec<ObjectRow>,
    pub trims: Vec<(u64, u64)>,
}

#[async_trait]
pub trait Store: Send + Sync {
    async fn load(&self) -> Result<Snapshot, StoreError>;

    async fn version(&self) -> Result<u64, StoreError>;

    async fn since(&self, version: u64) -> Result<Since, StoreError>;

    async fn commit(&self, keys: &Keys, step: Step<'_>) -> Result<u64, StoreError>;

    async fn purge(&self, through: u64) -> Result<(), StoreError>;

    async fn select(&self, keys: &Keys) -> Result<Snapshot, StoreError>;

    async fn topic(&self, name: &str) -> Result<Option<Topic>, StoreError>;

    async fn topic_by_id(&self, topic_id: TopicId) -> Result<Option<Topic>, StoreError>;

    async fn topic_by_stream(&self, first_stream: u64) -> Result<Option<Topic>, StoreError>;

    async fn group(&self, name: &str) -> Result<Option<GroupRow>, StoreError>;

    async fn group_by_stream(&self, stream_id: u64) -> Result<Option<GroupRow>, StoreError>;

    async fn token(&self, token_id: &str) -> Result<Option<TokenRow>, StoreError>;

    async fn manifest(&self, shard_ids: &[u64]) -> Result<Vec<Manifest>, StoreError>;

    async fn producers(&self, stream_id: u64) -> Result<Option<ProducersRow>, StoreError>;

    async fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CatalogRow>, StoreError>;

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StoreError>;

    async fn counts(&self) -> Result<Counts, StoreError>;

    fn versions(&self) -> Option<watch::Receiver<u64>>;
}
