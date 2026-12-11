use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Mutex, MutexGuard};

use picomq_core::topic::{Topic, TopicId};
use s3stream::Budget;

use crate::catalog::{GroupRow, TokenRow};
use crate::changes::{Change, Changes};
use crate::store::{Store, StoreError};
use crate::table::{Read, Table};

const ENTRY_BYTES: usize = 64;

pub(crate) trait Kind: Send + Sync + 'static {
    type Key: Clone + Eq + Hash + Send + Sync + 'static;
    type Value: Clone + Send + Sync + 'static;

    const TABLE: Table;

    const SHARE: u64;

    /// Reads the value from the store. A `None` is not kept, so the next
    /// read asks the store again. A kind that wants a miss remembered
    /// makes its value an `Option`.
    fn read(
        store: &dyn Store,
        key: &Self::Key,
    ) -> impl Future<Output = Result<Option<Self::Value>, StoreError>> + Send;

    fn bytes(key: &Self::Key, value: &Self::Value) -> usize;

    fn changed(changes: &Changes) -> Vec<Self::Key>;
}

#[derive(Debug, Default)]
struct Readers {
    count: usize,
    stale: bool,
}

pub(crate) struct Cached<K: Kind> {
    entries: moka::sync::Cache<K::Key, K::Value>,
    reads: Mutex<HashMap<K::Key, Readers>>,
}

struct Pending<'a, K: Kind> {
    cached: &'a Cached<K>,
    key: Option<K::Key>,
}

impl<K: Kind> Pending<'_, K> {
    fn finish(
        mut self,
        read: Result<Option<K::Value>, StoreError>,
    ) -> Result<Option<K::Value>, StoreError> {
        let Some(key) = self.key.take() else {
            return read;
        };
        let mut reads = self.cached.reads();
        let stale = release(&mut reads, &key);

        let read = read?;
        if !stale && let Some(value) = &read {
            self.cached.entries.insert(key, value.clone());
        }
        Ok(read)
    }
}

impl<K: Kind> Drop for Pending<'_, K> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            release(&mut self.cached.reads(), &key);
        }
    }
}

impl<K: Kind> Cached<K> {
    fn new(capacity_bytes: u64) -> Self {
        debug_assert_eq!(K::TABLE.read(), Read::Cached);
        let weigh = |key: &K::Key, value: &K::Value| {
            let bytes = ENTRY_BYTES.saturating_add(K::bytes(key, value));
            u32::try_from(bytes).unwrap_or(u32::MAX)
        };

        Self {
            entries: moka::sync::Cache::builder()
                .max_capacity(capacity_bytes * K::SHARE / 100)
                .weigher(weigh)
                .build(),
            reads: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn get(
        &self,
        store: &dyn Store,
        key: &K::Key,
    ) -> Result<Option<K::Value>, StoreError> {
        if let Some(value) = self.entries.get(key) {
            return Ok(Some(value));
        }

        let pending = self.begin(key.clone());
        let read = K::read(store, key).await;
        pending.finish(read)
    }

    fn invalidate(&self, changes: &Changes) {
        let mut reads = self.reads();
        for key in K::changed(changes) {
            self.entries.invalidate(&key);
            if let Some(readers) = reads.get_mut(&key) {
                readers.stale = true;
            }
        }
    }

    fn clear(&self) {
        let mut reads = self.reads();
        self.entries.invalidate_all();
        for readers in reads.values_mut() {
            readers.stale = true;
        }
    }

    fn begin(&self, key: K::Key) -> Pending<'_, K> {
        self.reads().entry(key.clone()).or_default().count += 1;
        Pending {
            cached: self,
            key: Some(key),
        }
    }

    fn reads(&self) -> MutexGuard<'_, HashMap<K::Key, Readers>> {
        self.reads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn release<Key: Eq + Hash>(reads: &mut HashMap<Key, Readers>, key: &Key) -> bool {
    let Some(readers) = reads.get_mut(key) else {
        return true;
    };

    readers.count -= 1;
    let stale = readers.stale;
    if readers.count == 0 {
        reads.remove(key);
    }
    stale
}

struct Topics;

impl Kind for Topics {
    type Key = String;
    type Value = Topic;
    const TABLE: Table = Table::Topics;
    const SHARE: u64 = 50;

    async fn read(store: &dyn Store, name: &String) -> Result<Option<Topic>, StoreError> {
        store.topic(name).await
    }

    fn bytes(name: &String, topic: &Topic) -> usize {
        name.len()
            + topic.name.spelling().len() * 2
            + topic.content_type.len()
            + topic.shards.len() * 16
            + 128
    }

    fn changed(changes: &Changes) -> Vec<String> {
        changes
            .topics
            .iter()
            .map(|change| change.key().clone())
            .collect()
    }
}

struct TopicIds;

impl Kind for TopicIds {
    type Key = TopicId;
    type Value = String;
    const TABLE: Table = Table::Topics;
    const SHARE: u64 = 10;

    async fn read(store: &dyn Store, topic_id: &TopicId) -> Result<Option<String>, StoreError> {
        let topic = store.topic_by_id(*topic_id).await?;
        Ok(topic.map(|topic| topic.name.canonical().to_owned()))
    }

    fn bytes(_: &TopicId, name: &String) -> usize {
        name.len()
    }

    fn changed(changes: &Changes) -> Vec<TopicId> {
        let put = changes.topics.iter().filter_map(Change::value);
        put.map(|topic| topic.id).collect()
    }
}

struct StreamTopics;

impl Kind for StreamTopics {
    type Key = u64;
    type Value = Option<String>;
    const TABLE: Table = Table::Topics;
    const SHARE: u64 = 10;

    async fn read(store: &dyn Store, first: &u64) -> Result<Option<Self::Value>, StoreError> {
        let topic = store.topic_by_stream(*first).await?;
        Ok(Some(topic.map(|topic| topic.name.canonical().to_owned())))
    }

    fn bytes(_: &u64, name: &Option<String>) -> usize {
        name.as_ref().map_or(0, String::len)
    }

    fn changed(changes: &Changes) -> Vec<u64> {
        let put = changes.topics.iter().filter_map(Change::value);
        put.map(|topic| topic.first_stream).collect()
    }
}

struct Groups;

impl Kind for Groups {
    type Key = String;
    type Value = Option<GroupRow>;
    const TABLE: Table = Table::Groups;
    const SHARE: u64 = 10;

    async fn read(store: &dyn Store, name: &String) -> Result<Option<Self::Value>, StoreError> {
        Ok(Some(store.group(name).await?))
    }

    fn bytes(name: &String, row: &Option<GroupRow>) -> usize {
        name.len() + row.as_ref().map_or(0, |row| row.name.len() + 16)
    }

    fn changed(changes: &Changes) -> Vec<String> {
        changes
            .groups
            .iter()
            .map(|change| change.key().clone())
            .collect()
    }
}

struct StreamGroups;

impl Kind for StreamGroups {
    type Key = u64;
    type Value = Option<String>;
    const TABLE: Table = Table::Groups;
    const SHARE: u64 = 10;

    async fn read(store: &dyn Store, stream_id: &u64) -> Result<Option<Self::Value>, StoreError> {
        let group = store.group_by_stream(*stream_id).await?;
        Ok(Some(group.map(|group| group.name)))
    }

    fn bytes(_: &u64, name: &Option<String>) -> usize {
        name.as_ref().map_or(0, String::len)
    }

    fn changed(changes: &Changes) -> Vec<u64> {
        let put = changes.groups.iter().filter_map(Change::value);
        put.map(|group| group.stream_id).collect()
    }
}

struct Tokens;

impl Kind for Tokens {
    type Key = String;
    type Value = Option<TokenRow>;
    const TABLE: Table = Table::Tokens;
    const SHARE: u64 = 10;

    async fn read(store: &dyn Store, token_id: &String) -> Result<Option<Self::Value>, StoreError> {
        Ok(Some(store.token(token_id).await?))
    }

    fn bytes(token_id: &String, row: &Option<TokenRow>) -> usize {
        let row = row.as_ref();
        token_id.len() + row.map_or(0, |row| row.token_id.len() + row.verifier.len() + 256)
    }

    fn changed(changes: &Changes) -> Vec<String> {
        changes
            .tokens
            .iter()
            .map(|change| change.key().clone())
            .collect()
    }
}

pub struct Cache {
    topics: Cached<Topics>,
    topic_ids: Cached<TopicIds>,
    stream_topics: Cached<StreamTopics>,
    groups: Cached<Groups>,
    stream_groups: Cached<StreamGroups>,
    tokens: Cached<Tokens>,
    limit: u64,
}

impl Cache {
    pub fn budget(&self) -> Budget {
        let used = self.topics.entries.weighted_size()
            + self.topic_ids.entries.weighted_size()
            + self.stream_topics.entries.weighted_size()
            + self.groups.entries.weighted_size()
            + self.stream_groups.entries.weighted_size()
            + self.tokens.entries.weighted_size();

        Budget {
            used,
            limit: self.limit,
        }
    }

    pub fn new(capacity_bytes: u64) -> Self {
        Self {
            limit: capacity_bytes,
            topics: Cached::new(capacity_bytes),
            topic_ids: Cached::new(capacity_bytes),
            stream_topics: Cached::new(capacity_bytes),
            groups: Cached::new(capacity_bytes),
            stream_groups: Cached::new(capacity_bytes),
            tokens: Cached::new(capacity_bytes),
        }
    }

    pub async fn topic(&self, store: &dyn Store, name: &str) -> Result<Option<Topic>, StoreError> {
        self.topics.get(store, &name.to_owned()).await
    }

    pub async fn topic_by_id(
        &self,
        store: &dyn Store,
        topic_id: TopicId,
    ) -> Result<Option<Topic>, StoreError> {
        let Some(name) = self.topic_ids.get(store, &topic_id).await? else {
            return Ok(None);
        };
        let topic = self.topic(store, &name).await?;
        Ok(topic.filter(|topic| topic.id == topic_id))
    }

    pub async fn topic_by_stream(
        &self,
        store: &dyn Store,
        first_stream: u64,
    ) -> Result<Option<Topic>, StoreError> {
        let Some(name) = self
            .stream_topics
            .get(store, &first_stream)
            .await?
            .flatten()
        else {
            return Ok(None);
        };
        let topic = self.topic(store, &name).await?;
        Ok(topic.filter(|topic| topic.first_stream == first_stream))
    }

    pub async fn group(
        &self,
        store: &dyn Store,
        name: &str,
    ) -> Result<Option<GroupRow>, StoreError> {
        Ok(self.groups.get(store, &name.to_owned()).await?.flatten())
    }

    pub async fn group_by_stream(
        &self,
        store: &dyn Store,
        stream_id: u64,
    ) -> Result<Option<GroupRow>, StoreError> {
        let Some(name) = self.stream_groups.get(store, &stream_id).await?.flatten() else {
            return Ok(None);
        };
        let group = self.group(store, &name).await?;
        Ok(group.filter(|group| group.stream_id == stream_id))
    }

    pub async fn token(
        &self,
        store: &dyn Store,
        token_id: &str,
    ) -> Result<Option<TokenRow>, StoreError> {
        Ok(self
            .tokens
            .get(store, &token_id.to_owned())
            .await?
            .flatten())
    }

    pub(crate) fn invalidate(&self, changes: &Changes) {
        self.topics.invalidate(changes);
        self.topic_ids.invalidate(changes);
        self.stream_topics.invalidate(changes);
        self.groups.invalidate(changes);
        self.stream_groups.invalidate(changes);
        self.tokens.invalidate(changes);
    }

    pub(crate) fn clear(&self) {
        self.topics.clear();
        self.topic_ids.clear();
        self.stream_topics.clear();
        self.groups.clear();
        self.stream_groups.clear();
        self.tokens.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use picomq_core::topic::{Retention, TopicName, TopicState, first_stream};

    use super::*;
    use crate::keys::Keys;
    use crate::memory::MemoryStore;
    use crate::store::Commit;

    fn topic(name: &str, id: u8) -> Topic {
        Topic {
            id: TopicId([id; 16]),
            name: TopicName::parse(name).unwrap(),
            partitions: 1,
            content_type: "application/octet-stream".to_owned(),
            ttl_seconds: None,
            expires_at_ms: None,
            deadline_ms: None,
            closed: false,
            closed_by: None,
            retention: Retention::default(),
            state: TopicState::Ready,
            first_stream: first_stream(u64::from(id)).unwrap(),
            shards: Default::default(),
        }
    }

    async fn write(store: &MemoryStore, changes: Changes) {
        store
            .commit(
                &Keys::default(),
                Box::new(|loaded| Commit {
                    counters: loaded.counters,
                    changes,
                }),
            )
            .await
            .unwrap();
    }

    fn row(name: &str, stream_id: u64) -> GroupRow {
        GroupRow {
            name: name.to_owned(),
            stream_id,
            shard_id: 0,
        }
    }

    fn group(name: &str, stream_id: u64) -> Changes {
        Changes {
            groups: vec![Change::Put(name.to_owned(), row(name, stream_id))],
            ..Changes::default()
        }
    }

    fn created(topic: Topic) -> Changes {
        Changes {
            topics: vec![Change::Put(topic.name.canonical().to_owned(), topic)],
            ..Changes::default()
        }
    }

    fn groups() -> Cached<Groups> {
        Cached::new(1 << 20)
    }

    fn contains(cached: &Cached<Groups>, name: &str) -> bool {
        cached.entries.get(&name.to_owned()).is_some()
    }

    #[tokio::test]
    async fn a_group_is_read_once_and_held() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);
        write(&store, group("billing", 7)).await;

        assert_eq!(
            cache.group(&*store, "billing").await.unwrap(),
            Some(row("billing", 7))
        );
        write(&store, group("billing", 9)).await;
        assert_eq!(
            cache.group(&*store, "billing").await.unwrap(),
            Some(row("billing", 7))
        );

        cache.invalidate(&group("billing", 9));
        assert_eq!(
            cache.group(&*store, "billing").await.unwrap(),
            Some(row("billing", 9))
        );
    }

    #[tokio::test]
    async fn a_missing_group_is_remembered_until_it_appears() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);

        assert_eq!(cache.group(&*store, "billing").await.unwrap(), None);
        let created = group("billing", 7);
        write(&store, created.clone()).await;
        assert_eq!(cache.group(&*store, "billing").await.unwrap(), None);

        cache.invalidate(&created);
        assert_eq!(
            cache.group(&*store, "billing").await.unwrap(),
            Some(row("billing", 7))
        );
    }

    #[tokio::test]
    async fn a_missing_topic_is_read_again() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);

        assert_eq!(cache.topic(&*store, "orders").await.unwrap(), None);
        write(&store, created(topic("orders", 1))).await;

        assert_eq!(
            cache.topic(&*store, "orders").await.unwrap(),
            Some(topic("orders", 1))
        );
    }

    #[tokio::test]
    async fn a_stream_leads_to_its_topic_or_its_group() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);
        let orders = topic("orders", 3);
        let first = orders.first_stream;

        assert_eq!(cache.topic_by_stream(&*store, first).await.unwrap(), None);
        write(&store, created(orders.clone())).await;
        assert_eq!(
            cache.topic_by_stream(&*store, first).await.unwrap(),
            None,
            "a miss is remembered"
        );
        cache.invalidate(&created(orders.clone()));
        assert_eq!(
            cache.topic_by_stream(&*store, first).await.unwrap(),
            Some(orders)
        );

        write(&store, group("billing", 40)).await;
        assert_eq!(
            cache.group_by_stream(&*store, 40).await.unwrap(),
            Some(row("billing", 40))
        );
        assert_eq!(cache.group_by_stream(&*store, 41).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_stream_does_not_lead_to_a_topic_that_was_deleted_and_made_again() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);
        let first = topic("orders", 1);
        write(&store, created(first.clone())).await;
        let stream = first.first_stream;
        assert!(
            cache
                .topic_by_stream(&*store, stream)
                .await
                .unwrap()
                .is_some()
        );

        let again = topic("orders", 2);
        write(&store, created(again.clone())).await;
        cache.invalidate(&created(again.clone()));

        assert_eq!(cache.topic_by_stream(&*store, stream).await.unwrap(), None);
        assert_eq!(
            cache
                .topic_by_stream(&*store, again.first_stream)
                .await
                .unwrap(),
            Some(again)
        );
    }

    #[test]
    fn a_read_overlapping_a_change_to_its_key_is_not_kept() {
        let cached = groups();

        let pending = cached.begin("g3".to_owned());
        cached.invalidate(&group("g3", 0));
        pending.finish(Ok(Some(Some(row("g3", 1))))).unwrap();

        assert!(!contains(&cached, "g3"));
    }

    #[test]
    fn a_read_that_began_before_a_change_is_never_kept() {
        let cached = groups();

        let slow = cached.begin("g5".to_owned());
        let fast = cached.begin("g5".to_owned());
        fast.finish(Ok(Some(Some(row("g5", 2))))).unwrap();
        cached.invalidate(&group("g5", 0));
        slow.finish(Ok(Some(Some(row("g5", 1))))).unwrap();

        assert!(!contains(&cached, "g5"));
    }

    #[test]
    fn a_read_overlapping_a_change_to_another_key_is_kept() {
        let cached = groups();

        let pending = cached.begin("g3".to_owned());
        cached.invalidate(&group("g4", 0));
        pending.finish(Ok(Some(Some(row("g3", 1))))).unwrap();

        assert!(contains(&cached, "g3"));
    }

    #[test]
    fn a_read_overlapping_a_clear_is_not_kept() {
        let cached = groups();

        let pending = cached.begin("g3".to_owned());
        cached.clear();
        pending.finish(Ok(Some(Some(row("g3", 1))))).unwrap();

        assert!(!contains(&cached, "g3"));
    }

    #[test]
    fn a_dropped_read_releases_its_key() {
        let cached = groups();

        drop(cached.begin("g3".to_owned()));
        cached.invalidate(&group("g3", 0));
        let pending = cached.begin("g3".to_owned());
        pending.finish(Ok(Some(Some(row("g3", 2))))).unwrap();

        assert!(cached.reads().is_empty());
        assert!(contains(&cached, "g3"));
    }

    #[test]
    fn the_cached_tables_are_the_ones_with_a_kind() {
        let kinds = [
            Topics::TABLE,
            TopicIds::TABLE,
            StreamTopics::TABLE,
            Groups::TABLE,
            StreamGroups::TABLE,
            Tokens::TABLE,
        ];

        for table in Table::ALL {
            let cached = table.read() == Read::Cached;
            assert_eq!(kinds.contains(&table), cached, "{table:?}");
        }
    }

    #[test]
    fn each_kind_fills_only_its_share() {
        let shares = Topics::SHARE
            + TopicIds::SHARE
            + StreamTopics::SHARE
            + Groups::SHARE
            + StreamGroups::SHARE
            + Tokens::SHARE;
        assert_eq!(shares, 100);
    }

    #[tokio::test]
    async fn a_topic_id_follows_its_topic_through_delete_and_recreate() {
        let store = Arc::new(MemoryStore::new());
        let cache = Cache::new(1 << 20);
        let first = topic("orders", 1);
        write(&store, created(first.clone())).await;
        assert_eq!(
            cache.topic_by_id(&*store, first.id).await.unwrap(),
            Some(first.clone())
        );

        let recreated = created(topic("orders", 2));
        write(&store, recreated.clone()).await;
        cache.invalidate(&recreated);

        assert_eq!(cache.topic_by_id(&*store, first.id).await.unwrap(), None);
        assert_eq!(
            cache.topic_by_id(&*store, TopicId([2; 16])).await.unwrap(),
            Some(topic("orders", 2))
        );
    }
}
