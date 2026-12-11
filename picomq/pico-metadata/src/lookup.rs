use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use picomq_core::topic::{Topic, TopicId};
use tokio::sync::watch;

use crate::cache::Cache;
use crate::catalog::{CatalogKey, CatalogRow, GroupRow, TokenRow};
use crate::error::MetadataError;
use crate::keys::Keys;
use crate::local::Local;
use crate::state::{MetadataState, ProducersRow};
use crate::store::{Counts, Listing, Manifest, Store};
use s3stream::Budget;

pub struct Lookup {
    local: ArcSwap<Local>,
    versions: watch::Sender<u64>,
    cache: Cache,
    store: Arc<dyn Store>,
}

impl Lookup {
    pub(crate) fn new(local: Local, store: Arc<dyn Store>, cache_bytes: u64) -> Self {
        let (versions, _) = watch::channel(local.version);
        Self {
            local: ArcSwap::from_pointee(local),
            versions,
            cache: Cache::new(cache_bytes),
            store,
        }
    }

    pub fn cache_budget(&self) -> Budget {
        self.cache.budget()
    }

    pub fn local(&self) -> Arc<Local> {
        self.local.load_full()
    }

    pub async fn wait(&self, version: u64) -> Arc<Local> {
        let mut versions = self.versions.subscribe();
        versions
            .wait_for(|published| *published >= version)
            .await
            .expect("the sender lives in self");
        self.local()
    }

    pub async fn wait_past(&self, version: u64, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.wait(version + 1)).await;
    }

    pub(crate) fn publish(&self, local: Local) {
        let version = local.version;
        self.local.store(Arc::new(local));
        self.versions.send_replace(version);
    }

    pub(crate) fn cache(&self) -> &Cache {
        &self.cache
    }

    pub(crate) fn store(&self) -> &dyn Store {
        &*self.store
    }

    pub async fn topic(&self, name: &str) -> Result<Option<Topic>, MetadataError> {
        Ok(self.cache.topic(self.store(), name).await?)
    }

    pub async fn topic_by_id(&self, topic_id: TopicId) -> Result<Option<Topic>, MetadataError> {
        Ok(self.cache.topic_by_id(self.store(), topic_id).await?)
    }

    pub async fn topic_by_stream(&self, first_stream: u64) -> Result<Option<Topic>, MetadataError> {
        let cache = &self.cache;
        Ok(cache.topic_by_stream(self.store(), first_stream).await?)
    }

    pub async fn group(&self, name: &str) -> Result<Option<GroupRow>, MetadataError> {
        Ok(self.cache.group(self.store(), name).await?)
    }

    pub async fn group_by_stream(&self, stream_id: u64) -> Result<Option<GroupRow>, MetadataError> {
        Ok(self.cache.group_by_stream(self.store(), stream_id).await?)
    }

    pub async fn token(&self, token_id: &str) -> Result<Option<TokenRow>, MetadataError> {
        Ok(self.cache.token(self.store(), token_id).await?)
    }

    pub async fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CatalogRow>, MetadataError> {
        Ok(self.store.page(listing, prefix, after, limit).await?)
    }

    pub async fn counts(&self) -> Result<Counts, MetadataError> {
        Ok(self.store.counts().await?)
    }

    pub async fn manifest(&self, shard_ids: &[u64]) -> Result<Vec<Manifest>, MetadataError> {
        Ok(self.store.manifest(shard_ids).await?)
    }

    pub async fn producers(&self, stream_id: u64) -> Result<Option<ProducersRow>, MetadataError> {
        Ok(self.store.producers(stream_id).await?)
    }

    pub async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, MetadataError> {
        Ok(self.store.removed(before_ms, limit).await?)
    }

    pub async fn row(&self, key: CatalogKey) -> Result<Option<CatalogRow>, MetadataError> {
        let keys = Keys {
            catalog: [key.clone()].into(),
            ..Keys::default()
        };
        Ok(self.select(&keys).await?.catalog(&key))
    }

    async fn select(&self, keys: &Keys) -> Result<MetadataState, MetadataError> {
        let loaded = self.store.select(keys).await?;
        let mut state = MetadataState::new();
        state.install(loaded.counters, loaded.changes);
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;

    fn at(version: u64) -> Local {
        Local {
            version,
            ..Local::default()
        }
    }

    fn lookup(version: u64) -> Arc<Lookup> {
        Arc::new(Lookup::new(
            at(version),
            Arc::new(MemoryStore::new()),
            1 << 20,
        ))
    }

    #[test]
    fn a_lookup_starts_at_its_version_and_publishes_newer_ones() {
        let lookup = lookup(42);
        assert_eq!(lookup.local().version(), 42);

        lookup.publish(at(43));
        assert_eq!(lookup.local().version(), 43);
    }

    #[tokio::test]
    async fn a_wait_returns_at_once_when_the_version_is_there() {
        let lookup = lookup(5);
        assert_eq!(lookup.wait(5).await.version(), 5);
        assert_eq!(lookup.wait(0).await.version(), 5);
    }

    #[tokio::test]
    async fn a_wait_wakes_on_the_version_it_asked_for() {
        let lookup = lookup(0);
        let waiter = {
            let lookup = lookup.clone();
            tokio::spawn(async move { lookup.wait(2).await.version() })
        };

        tokio::time::sleep(Duration::from_millis(10)).await;
        lookup.publish(at(1));
        assert!(!waiter.is_finished());
        lookup.publish(at(2));

        assert_eq!(waiter.await.unwrap(), 2);
    }
}
