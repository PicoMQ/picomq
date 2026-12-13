use std::collections::BTreeSet;

use picomq_core::topic::Topic;

use crate::catalog::{CatalogKey, CatalogRow};
use crate::changes::{Change, Changes};
use s3stream::ShardChange;

use crate::command::MetadataCommand;
use crate::state::MetadataState;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Keys {
    pub shards: BTreeSet<u64>,
    /// `(shard_id, object_id)`.
    pub objects: BTreeSet<(u64, u64)>,
    /// `(shard_id, stream_id)`.
    pub trims: BTreeSet<(u64, u64)>,
    pub prepared: BTreeSet<u64>,
    pub destroyed: BTreeSet<u64>,
    pub catalog: BTreeSet<CatalogKey>,
    /// Runs of stream ids, each from its first to one past its last.
    pub producers: BTreeSet<(u64, u64)>,
}

impl Keys {
    pub fn extend(&mut self, other: Keys) {
        self.shards.extend(other.shards);
        self.objects.extend(other.objects);
        self.trims.extend(other.trims);
        self.prepared.extend(other.prepared);
        self.destroyed.extend(other.destroyed);
        self.catalog.extend(other.catalog);
        self.producers.extend(other.producers);
    }
}

impl MetadataCommand {
    pub fn keys(&self) -> Keys {
        match self {
            MetadataCommand::RegisterNode { .. }
            | MetadataCommand::SetNodeSlots { .. }
            | MetadataCommand::Heartbeat { .. }
            | MetadataCommand::JoinNode { .. }
            | MetadataCommand::RemoveNode { .. }
            | MetadataCommand::FenceNode { .. }
            | MetadataCommand::SetShards { .. }
            | MetadataCommand::PrepareObjects { .. }
            | MetadataCommand::AllocateProducerIds { .. } => Keys::default(),
            MetadataCommand::AssignShards { assignments, .. } => Keys {
                shards: assignments
                    .iter()
                    .map(|assignment| assignment.shard_id)
                    .collect(),
                ..Keys::default()
            },
            MetadataCommand::CommitShards { changes, .. } => {
                let mut keys = Keys::default();
                for ShardChange {
                    shard_id, change, ..
                } in changes
                {
                    let added = change.added.iter().map(|object| object.object_id);
                    let trims = change.trimmed.iter().chain(&change.finished_trims);
                    keys.extend(Keys {
                        shards: BTreeSet::from([*shard_id]),
                        objects: added
                            .clone()
                            .chain(change.removed.iter().copied())
                            .map(|object_id| (*shard_id, object_id))
                            .collect(),
                        trims: trims.map(|trim| (*shard_id, trim.stream_id)).collect(),
                        prepared: added.collect(),
                        destroyed: change.removed.iter().copied().collect(),
                        ..Keys::default()
                    });
                }
                keys
            }
            MetadataCommand::DeleteObjects { object_ids, .. } => Keys {
                destroyed: object_ids.iter().copied().collect(),
                prepared: object_ids.iter().copied().collect(),
                ..Keys::default()
            },
            MetadataCommand::PutCatalog { row, .. } | MetadataCommand::CreateLog { row, .. } => {
                Keys {
                    catalog: BTreeSet::from([row.key()]),
                    ..Keys::default()
                }
            }
            MetadataCommand::PutProducers { shard_id, .. } => Keys {
                shards: BTreeSet::from([*shard_id]),
                ..Keys::default()
            },
            MetadataCommand::DeleteCatalog { key, expected, .. } => Keys {
                catalog: BTreeSet::from([key.clone()]),
                producers: match expected {
                    Some(CatalogRow::Topic(topic)) => BTreeSet::from([streams(topic)]),
                    _ => BTreeSet::new(),
                },
                ..Keys::default()
            },
        }
    }
}

impl MetadataState {
    pub fn select(&self, keys: &Keys) -> Changes {
        let mut rows = Changes::default();
        for key in &keys.catalog {
            if let Some(row) = self.catalog(key) {
                rows.extend(row_change(row));
            }
        }

        Changes {
            nodes: self
                .nodes
                .iter()
                .map(|(id, row)| Change::Put(*id, row.clone()))
                .collect(),
            shards: puts(&keys.shards, |id| self.shards.get(id).copied()),
            objects: puts(&keys.objects, |key| self.objects.get(key).copied()),
            trims: puts(&keys.trims, |key| self.trims.get(key).copied()),
            prepared: puts(&keys.prepared, |id| self.prepared.get(id).copied()),
            destroyed: keys
                .destroyed
                .iter()
                .filter_map(|id| self.destroyed_by_id.get(id))
                .filter_map(|seq| {
                    let destroyed = self.mark_destroyed.get(seq)?;
                    Some(Change::Put(*seq, *destroyed))
                })
                .collect(),
            producers: keys
                .producers
                .iter()
                .flat_map(|(first, end)| self.producers.range(*first..*end))
                .map(|(stream_id, row)| Change::Put(*stream_id, row.clone()))
                .collect(),
            ..rows
        }
    }
}

pub(crate) fn streams(topic: &Topic) -> (u64, u64) {
    (
        topic.first_stream,
        topic.first_stream + u64::from(topic.partitions),
    )
}

fn puts<K: Clone, V>(keys: &BTreeSet<K>, row: impl Fn(&K) -> Option<V>) -> Vec<Change<K, V>> {
    keys.iter()
        .filter_map(|key| Some(Change::Put(key.clone(), row(key)?)))
        .collect()
}

fn row_change(row: CatalogRow) -> Changes {
    let mut changes = Changes::default();
    match row {
        CatalogRow::Topic(topic) => changes
            .topics
            .push(Change::Put(topic.name.canonical().to_owned(), topic)),
        CatalogRow::Group(row) => changes.groups.push(Change::Put(row.name.clone(), row)),
        CatalogRow::Token(row) => changes.tokens.push(Change::Put(row.token_id.clone(), row)),
    }
    changes
}
