use imbl::OrdMap;
use imbl::ordmap::DiffItem;
use picomq_core::topic::Topic;

use crate::catalog::{CatalogKey, CatalogRow, GroupRow, TokenRow};
use crate::state::{
    Counters, Destroyed, MetadataState, NodeRow, ObjectRow, ProducersRow, ShardRow,
};
use crate::table::{Read, Table};

#[derive(Debug, Clone, PartialEq)]
pub enum Change<K, V> {
    Put(K, V),
    Remove(K),
}

impl<K, V> Change<K, V> {
    pub fn key(&self) -> &K {
        match self {
            Change::Put(key, _) | Change::Remove(key) => key,
        }
    }

    pub fn value(&self) -> Option<&V> {
        match self {
            Change::Put(_, value) => Some(value),
            Change::Remove(_) => None,
        }
    }

    pub fn put(self) -> Option<(K, V)> {
        match self {
            Change::Put(key, value) => Some((key, value)),
            Change::Remove(_) => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Changes {
    pub nodes: Vec<Change<i32, NodeRow>>,
    pub shards: Vec<Change<u64, ShardRow>>,
    /// Keyed by `(shard_id, object_id)`.
    pub objects: Vec<Change<(u64, u64), ObjectRow>>,
    /// Keyed by `(shard_id, stream_id)`, to the offset trimmed to.
    pub trims: Vec<Change<(u64, u64), u64>>,
    pub prepared: Vec<Change<u64, i64>>,
    pub destroyed: Vec<Change<u64, Destroyed>>,
    pub topics: Vec<Change<String, Topic>>,
    pub groups: Vec<Change<String, GroupRow>>,
    pub tokens: Vec<Change<String, TokenRow>>,
    /// Keyed by stream.
    pub producers: Vec<Change<u64, ProducersRow>>,
}

impl Changes {
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
            && self.shards.is_empty()
            && self.objects.is_empty()
            && self.trims.is_empty()
            && self.prepared.is_empty()
            && self.destroyed.is_empty()
            && self.topics.is_empty()
            && self.groups.is_empty()
            && self.tokens.is_empty()
            && self.producers.is_empty()
    }

    pub fn extend(&mut self, later: Changes) {
        self.nodes.extend(later.nodes);
        self.shards.extend(later.shards);
        self.objects.extend(later.objects);
        self.trims.extend(later.trims);
        self.prepared.extend(later.prepared);
        self.destroyed.extend(later.destroyed);
        self.topics.extend(later.topics);
        self.groups.extend(later.groups);
        self.tokens.extend(later.tokens);
        self.producers.extend(later.producers);
    }

    pub fn notified(self) -> Self {
        self.filter(Table::notified)
    }

    pub fn local(self) -> Self {
        self.filter(|table| table.read() == Read::Local)
    }

    fn filter(self, keep: impl Fn(Table) -> bool) -> Self {
        fn retain<T>(keep: bool, changes: Vec<T>) -> Vec<T> {
            match keep {
                true => changes,
                false => Vec::new(),
            }
        }

        Self {
            nodes: retain(keep(Table::Nodes), self.nodes),
            shards: retain(keep(Table::Shards), self.shards),
            objects: retain(keep(Table::Objects), self.objects),
            trims: retain(keep(Table::Trims), self.trims),
            prepared: retain(keep(Table::Prepared), self.prepared),
            destroyed: retain(keep(Table::Destroyed), self.destroyed),
            topics: retain(keep(Table::Topics), self.topics),
            groups: retain(keep(Table::Groups), self.groups),
            tokens: retain(keep(Table::Tokens), self.tokens),
            producers: retain(keep(Table::Producers), self.producers),
        }
    }

    pub fn between(before: &MetadataState, after: &MetadataState) -> Self {
        Self {
            nodes: diff(&before.nodes, &after.nodes, |id| *id, Clone::clone),
            shards: diff(&before.shards, &after.shards, |id| *id, |row| *row),
            objects: diff(&before.objects, &after.objects, |key| *key, |row| *row),
            trims: diff(&before.trims, &after.trims, |key| *key, |offset| *offset),
            prepared: diff(
                &before.prepared,
                &after.prepared,
                |id| *id,
                |deadline| *deadline,
            ),
            destroyed: diff(
                &before.mark_destroyed,
                &after.mark_destroyed,
                |seq| *seq,
                |destroyed| *destroyed,
            ),
            topics: diff(&before.topics, &after.topics, Clone::clone, Clone::clone),
            groups: diff(&before.groups, &after.groups, Clone::clone, Clone::clone),
            tokens: diff(&before.tokens, &after.tokens, Clone::clone, Clone::clone),
            producers: diff(
                &before.producers,
                &after.producers,
                |stream_id| *stream_id,
                Clone::clone,
            ),
        }
    }
}

impl MetadataState {
    pub fn install(&mut self, counters: Counters, changes: Changes) {
        self.counters = counters;

        for change in changes.nodes {
            match change {
                Change::Put(id, row) => self.nodes.insert(id, row),
                Change::Remove(id) => self.nodes.remove(&id),
            };
        }

        for change in changes.shards {
            match change {
                Change::Put(id, row) => self.shards.insert(id, row),
                Change::Remove(id) => self.shards.remove(&id),
            };
        }
        for change in changes.objects {
            match change {
                Change::Put(key, row) => self.objects.insert(key, row),
                Change::Remove(key) => self.objects.remove(&key),
            };
        }
        for change in changes.trims {
            match change {
                Change::Put(key, offset) => self.trims.insert(key, offset),
                Change::Remove(key) => self.trims.remove(&key),
            };
        }
        for change in changes.prepared {
            match change {
                Change::Put(id, deadline) => self.put_prepared(id, deadline),
                Change::Remove(id) => self.remove_prepared(id),
            }
        }
        for change in changes.destroyed {
            match change {
                Change::Put(seq, destroyed) => self.put_destroyed(seq, destroyed),
                Change::Remove(seq) => self.remove_destroyed_seq(seq),
            }
        }

        for change in changes.topics {
            self.install_catalog(change, CatalogKey::Topic, |_, topic| {
                CatalogRow::Topic(topic)
            });
        }

        for change in changes.groups {
            self.install_catalog(change, CatalogKey::Group, |_, row| CatalogRow::Group(row));
        }

        for change in changes.tokens {
            self.install_catalog(change, CatalogKey::Token, |_, row| CatalogRow::Token(row));
        }

        for change in changes.producers {
            match change {
                Change::Put(stream_id, row) => self.producers.insert(stream_id, row),
                Change::Remove(stream_id) => self.producers.remove(&stream_id),
            };
        }
    }

    fn install_catalog<K, V>(
        &mut self,
        change: Change<K, V>,
        key: impl FnOnce(K) -> CatalogKey,
        row: impl FnOnce(K, V) -> CatalogRow,
    ) {
        match change {
            Change::Put(id, value) => self.put_catalog(row(id, value)),
            Change::Remove(id) => {
                self.remove_catalog(&key(id));
            }
        }
    }
}

fn diff<K, V, I, R>(
    before: &OrdMap<K, V>,
    after: &OrdMap<K, V>,
    id: impl Fn(&K) -> I,
    row: impl Fn(&V) -> R,
) -> Vec<Change<I, R>>
where
    K: Ord + Clone,
    V: PartialEq + Clone,
{
    let mut removed = Vec::new();
    let mut put = Vec::new();
    for item in before.diff(after) {
        match item {
            DiffItem::Add(key, value) => put.push(Change::Put(id(key), row(value))),
            DiffItem::Update {
                new: (key, value), ..
            } => put.push(Change::Put(id(key), row(value))),
            DiffItem::Remove(key, _) => removed.push(Change::Remove(id(key))),
        }
    }

    removed.extend(put);
    removed
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::apply::apply;
    use crate::command::ShardAssignment;
    use crate::command::{MetadataCommand, Proposer};

    fn register(state: &mut MetadataState, node_id: i32) {
        apply(
            state,
            &MetadataCommand::RegisterNode {
                node_id: Some(node_id),
                node_epoch: 1,
                http_address: format!("node-{node_id}"),
                slots: 1,
                protocol_addresses: BTreeMap::new(),
                wal: String::new(),
                joining: false,
            },
        )
        .unwrap();
    }

    fn replay(before: &MetadataState, after: &MetadataState) -> MetadataState {
        let mut copy = before.clone();
        copy.install(after.counters(), Changes::between(before, after));
        copy
    }

    #[test]
    fn installing_the_changes_reproduces_the_state() {
        let mut state = MetadataState::new();
        register(&mut state, 1);
        let proposer = Proposer::new(1, 1);

        let before = state.clone();
        apply(
            &mut state,
            &MetadataCommand::AssignShards {
                proposer,
                assignments: vec![ShardAssignment {
                    shard_id: 4,
                    node_id: Some(1),
                    expected_epoch: 0,
                }],
            },
        )
        .unwrap();
        apply(
            &mut state,
            &MetadataCommand::PrepareObjects {
                proposer,
                count: 3,
                ttl_ms: 1_000,
                now_ms: 0,
            },
        )
        .unwrap();
        apply(
            &mut state,
            &MetadataCommand::PutCatalog {
                proposer,
                row: CatalogRow::Group(GroupRow {
                    name: "orders".into(),
                    stream_id: 1,
                    shard_id: 0,
                }),
                expected: crate::catalog::Expected::Absent,
            },
        )
        .unwrap();

        assert_eq!(replay(&before, &state), state);
        assert_eq!(replay(&state, &before), before);
    }

    #[test]
    fn an_unchanged_state_has_no_changes() {
        let mut state = MetadataState::new();
        register(&mut state, 1);

        assert!(Changes::between(&state, &state.clone()).is_empty());
    }

    #[test]
    fn a_remark_installs_in_any_order() {
        let destroyed = |at_ms| Destroyed {
            object_id: 7,
            at_ms,
        };
        let mut state = MetadataState::new();
        state.install(
            Counters::default(),
            Changes {
                destroyed: vec![Change::Put(1, destroyed(0))],
                ..Changes::default()
            },
        );

        let remarked = Changes {
            destroyed: vec![Change::Put(2, destroyed(5)), Change::Remove(1)],
            ..Changes::default()
        };
        state.install(Counters::default(), remarked);

        assert_eq!(state.mark_destroyed.len(), 1);
        assert_eq!(state.destroyed_by_id.get(&7), Some(&2));
    }
}
