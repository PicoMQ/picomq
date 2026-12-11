//! The metadata state: compact rows in persistent maps, plus the secondary
//! indexes that make every query O(what it touches).

use std::collections::BTreeMap;

use imbl::OrdMap;
use picomq_core::topic::{Topic, TopicId};
use s3stream::{Object, ObjectAttributes};

use crate::catalog::{CatalogKey, CatalogRow, GroupRow, TokenRow};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardRow {
    pub shard_id: u64,
    pub node_id: Option<i32>,
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Counters {
    pub next_log: u64,
    pub next_object_id: u64,
    pub next_producer_id: u64,
    pub next_destroyed_seq: u64,
    /// The last epoch a node was registered at. Every registration gets a
    /// higher one, so a node's epoch rises without a row to remember it.
    pub node_epoch: u64,
    /// The id the next node that registers without one is given, at least
    /// `FIRST_ASSIGNED_NODE_ID`. Ids are never given twice.
    pub next_node_id: i32,
    /// How many shards the cluster's streams are split over. Zero until the
    /// first node sets it, and fixed from then on.
    pub shards: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Destroyed {
    pub object_id: u64,
    pub at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRow {
    pub node_id: i32,
    pub epoch: u64,
    /// Advertised HTTP address. Empty when never provided.
    pub http_address: String,
    /// Placement weight for stream assignment. Default 1.
    pub slots: u32,
    /// Advertised listener addresses of additional wire protocols, keyed by
    /// protocol name (e.g. `"kafka"`).
    pub protocol_addresses: BTreeMap<String, String>,
    pub wal: String,
    pub heartbeats: u64,
    pub membership: Membership,
}

impl NodeRow {
    pub fn fenced(&self) -> bool {
        self.membership == Membership::Fenced
    }

    pub fn assignable(&self) -> bool {
        self.membership == Membership::Active && self.slots > 0
    }
}

/// The cluster gives ids from here up, and a node that brings its own id
/// stays below. So an id says by itself whether it can ever register again:
/// one from this range cannot.
pub const FIRST_ASSIGNED_NODE_ID: i32 = 1 << 20;

/// Where a node stands in the cluster. The transitions are in
/// `apply::next_membership`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Membership {
    /// Registered, and its address is not known to answer yet. It keeps the
    /// shards that already name it and is given no other.
    Joining,
    Active,
    /// Takes no shard and proposes nothing. Its shards are recovered, and
    /// then its row is removed.
    Fenced,
}

impl Membership {
    pub const ALL: [Membership; 3] = [Membership::Joining, Membership::Active, Membership::Fenced];

    pub fn as_str(self) -> &'static str {
        match self {
            Membership::Joining => "joining",
            Membership::Active => "active",
            Membership::Fenced => "fenced",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectRow {
    pub shard_id: u64,
    pub object_id: u64,
    pub size: u64,
    pub attributes: ObjectAttributes,
    pub first: u64,
    pub last: u64,
    pub oldest_ms: i64,
    pub newest_ms: i64,
    pub lowest_stream: u64,
    pub highest_stream: u64,
}

impl ObjectRow {
    pub fn new(shard_id: u64, object: &Object) -> Self {
        Self {
            shard_id,
            object_id: object.object_id,
            size: object.size,
            attributes: object.attributes,
            first: object.first,
            last: object.last,
            oldest_ms: object.oldest_ms,
            newest_ms: object.newest_ms,
            lowest_stream: object.lowest_stream,
            highest_stream: object.highest_stream,
        }
    }

    pub fn object(&self) -> Object {
        Object {
            object_id: self.object_id,
            size: self.size,
            attributes: self.attributes,
            first: self.first,
            last: self.last,
            oldest_ms: self.oldest_ms,
            newest_ms: self.newest_ms,
            lowest_stream: self.lowest_stream,
            highest_stream: self.highest_stream,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducersRow {
    pub end: u64,
    pub checkpoint: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetadataState {
    pub(crate) counters: Counters,
    pub(crate) nodes: OrdMap<i32, NodeRow>,
    pub(crate) shards: OrdMap<u64, ShardRow>,
    /// `(shard_id, object_id)`, so one shard's objects are one range.
    pub(crate) objects: OrdMap<(u64, u64), ObjectRow>,
    /// `(shard_id, stream_id)` to the offset the stream is trimmed to.
    pub(crate) trims: OrdMap<(u64, u64), u64>,

    pub(crate) prepared: OrdMap<u64, i64>,
    pub(crate) prepared_by_deadline: OrdMap<(i64, u64), ()>,
    /// Keyed by an insertion sequence, so the oldest come out first.
    pub(crate) mark_destroyed: OrdMap<u64, Destroyed>,
    pub(crate) destroyed_by_id: OrdMap<u64, u64>,

    pub(crate) topics: OrdMap<String, Topic>,
    pub(crate) topic_names: OrdMap<TopicId, String>,
    /// A topic's first stream to its name.
    pub(crate) topic_streams: OrdMap<u64, String>,
    pub(crate) groups: OrdMap<String, GroupRow>,
    pub(crate) group_streams: OrdMap<u64, String>,
    pub(crate) tokens: OrdMap<String, TokenRow>,
    /// By stream.
    pub(crate) producers: OrdMap<u64, ProducersRow>,
}

impl MetadataState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn counters(&self) -> Counters {
        self.counters
    }

    pub fn nodes(&self) -> &OrdMap<i32, NodeRow> {
        &self.nodes
    }

    pub fn shards(&self) -> &OrdMap<u64, ShardRow> {
        &self.shards
    }

    pub fn topics(&self) -> &OrdMap<String, Topic> {
        &self.topics
    }

    pub fn tokens(&self) -> &OrdMap<String, TokenRow> {
        &self.tokens
    }

    pub fn objects_of(&self, shard_id: u64) -> impl Iterator<Item = &ObjectRow> {
        self.objects
            .range((shard_id, 0)..=(shard_id, u64::MAX))
            .map(|(_, row)| row)
    }

    pub fn trims_of(&self, shard_id: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.trims
            .range((shard_id, 0)..=(shard_id, u64::MAX))
            .map(|((_, stream_id), offset)| (*stream_id, *offset))
    }

    pub fn producers(&self, stream_id: u64) -> Option<&ProducersRow> {
        self.producers.get(&stream_id)
    }

    pub(crate) fn put_prepared(&mut self, object_id: u64, deadline: i64) {
        self.remove_prepared(object_id);

        self.prepared.insert(object_id, deadline);
        self.prepared_by_deadline.insert((deadline, object_id), ());
    }

    pub(crate) fn remove_prepared(&mut self, object_id: u64) {
        if let Some(deadline) = self.prepared.remove(&object_id) {
            self.prepared_by_deadline.remove(&(deadline, object_id));
        }
    }

    pub(crate) fn put_destroyed(&mut self, seq: u64, destroyed: Destroyed) {
        self.remove_destroyed_seq(seq);

        self.mark_destroyed.insert(seq, destroyed);
        self.destroyed_by_id.insert(destroyed.object_id, seq);
    }

    pub(crate) fn remove_destroyed(&mut self, object_id: u64) {
        if let Some(seq) = self.destroyed_by_id.remove(&object_id) {
            self.mark_destroyed.remove(&seq);
        }
    }

    pub(crate) fn remove_destroyed_seq(&mut self, seq: u64) {
        let Some(destroyed) = self.mark_destroyed.remove(&seq) else {
            return;
        };
        if self.destroyed_by_id.get(&destroyed.object_id) == Some(&seq) {
            self.destroyed_by_id.remove(&destroyed.object_id);
        }
    }

    pub fn catalog(&self, key: &CatalogKey) -> Option<CatalogRow> {
        match key {
            CatalogKey::Topic(name) => self.topics.get(name).cloned().map(CatalogRow::Topic),
            CatalogKey::Group(name) => self.groups.get(name).cloned().map(CatalogRow::Group),
            CatalogKey::Token(id) => self.tokens.get(id).cloned().map(CatalogRow::Token),
        }
    }

    pub(crate) fn put_catalog(&mut self, row: CatalogRow) {
        let key = row.key();
        self.remove_catalog(&key);

        match row {
            CatalogRow::Topic(topic) => {
                let name = topic.name.canonical().to_owned();
                self.topic_names.insert(topic.id, name.clone());
                self.topic_streams.insert(topic.first_stream, name.clone());
                self.topics.insert(name, topic);
            }
            CatalogRow::Group(row) => {
                self.group_streams.insert(row.stream_id, row.name.clone());
                self.groups.insert(row.name.clone(), row);
            }
            CatalogRow::Token(row) => {
                self.tokens.insert(row.token_id.clone(), row);
            }
        }
    }

    pub(crate) fn remove_catalog(&mut self, key: &CatalogKey) -> Option<CatalogRow> {
        let removed = self.catalog(key)?;

        match &removed {
            CatalogRow::Topic(topic) => {
                self.topics.remove(topic.name.canonical());
                self.topic_names.remove(&topic.id);
                self.topic_streams.remove(&topic.first_stream);
            }
            CatalogRow::Group(row) => {
                self.groups.remove(&row.name);
                self.group_streams.remove(&row.stream_id);
            }
            CatalogRow::Token(row) => {
                self.tokens.remove(&row.token_id);
            }
        }
        Some(removed)
    }
}
