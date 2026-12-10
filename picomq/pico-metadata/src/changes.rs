use bytes::Bytes;
use imbl::OrdMap;
use imbl::ordmap::DiffItem;

use crate::state::{
    Counters, Destroyed, MetadataState, NodeRow, PendingTransfer, StreamObjectRow, StreamRow,
    StreamSetObjectRow,
};

#[derive(Debug, Clone, PartialEq)]
pub enum Change<K, V> {
    Put(K, V),
    Remove(K),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Changes {
    pub streams: Vec<Change<u64, StreamRow>>,
    pub nodes: Vec<Change<i32, NodeRow>>,
    pub transfers: Vec<Change<u64, PendingTransfer>>,
    pub epochs: Vec<Change<(u64, u64), u64>>,
    pub prepared: Vec<Change<u64, i64>>,
    pub stream_set_objects: Vec<Change<u64, StreamSetObjectRow>>,
    pub stream_objects: Vec<Change<u64, StreamObjectRow>>,
    pub destroyed: Vec<Change<u64, Destroyed>>,
    pub kv: Vec<Change<String, Bytes>>,
}

impl Changes {
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
            && self.nodes.is_empty()
            && self.transfers.is_empty()
            && self.epochs.is_empty()
            && self.prepared.is_empty()
            && self.stream_set_objects.is_empty()
            && self.stream_objects.is_empty()
            && self.destroyed.is_empty()
            && self.kv.is_empty()
    }

    pub fn extend(&mut self, later: Changes) {
        self.streams.extend(later.streams);
        self.nodes.extend(later.nodes);
        self.transfers.extend(later.transfers);
        self.epochs.extend(later.epochs);
        self.prepared.extend(later.prepared);
        self.stream_set_objects.extend(later.stream_set_objects);
        self.stream_objects.extend(later.stream_objects);
        self.destroyed.extend(later.destroyed);
        self.kv.extend(later.kv);
    }

    pub fn between(before: &MetadataState, after: &MetadataState) -> Self {
        Self {
            streams: diff(&before.streams, &after.streams, |id| *id, |row| *row),
            nodes: diff(&before.nodes, &after.nodes, |id| *id, Clone::clone),
            transfers: diff(
                &before.pending_transfers,
                &after.pending_transfers,
                |id| *id,
                |transfer| *transfer,
            ),
            epochs: diff(&before.epochs, &after.epochs, |key| *key, |start| *start),
            prepared: diff(
                &before.prepared,
                &after.prepared,
                |id| *id,
                |deadline| *deadline,
            ),
            stream_set_objects: diff(
                &before.stream_set_objects,
                &after.stream_set_objects,
                |id| *id,
                Clone::clone,
            ),
            stream_objects: diff(
                &before.stream_objects,
                &after.stream_objects,
                |key| key.2,
                Clone::clone,
            ),
            destroyed: diff(
                &before.mark_destroyed,
                &after.mark_destroyed,
                |seq| *seq,
                |destroyed| *destroyed,
            ),
            kv: diff(&before.kv, &after.kv, Clone::clone, Clone::clone),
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

        for change in changes.streams {
            match change {
                Change::Put(_, row) => self.put_stream(row),
                Change::Remove(id) => self.remove_stream(id),
            }
        }

        for change in changes.transfers {
            match change {
                Change::Put(id, transfer) => self.pending_transfers.insert(id, transfer),
                Change::Remove(id) => self.pending_transfers.remove(&id),
            };
        }

        for change in changes.epochs {
            match change {
                Change::Put(key, start) => self.epochs.insert(key, start),
                Change::Remove(key) => self.epochs.remove(&key),
            };
        }

        for change in changes.prepared {
            match change {
                Change::Put(id, deadline) => self.put_prepared(id, deadline),
                Change::Remove(id) => self.remove_prepared(id),
            }
        }

        for change in changes.stream_set_objects {
            match change {
                Change::Put(_, row) => self.put_stream_set_object(row),
                Change::Remove(id) => self.remove_stream_set_object(id),
            }
        }

        for change in changes.stream_objects {
            match change {
                Change::Put(_, row) => self.put_stream_object(row),
                Change::Remove(id) => self.remove_stream_object(id),
            }
        }

        for change in changes.destroyed {
            match change {
                Change::Put(seq, destroyed) => self.put_destroyed(seq, destroyed),
                Change::Remove(seq) => self.remove_destroyed_seq(seq),
            }
        }

        for change in changes.kv {
            match change {
                Change::Put(key, value) => self.put_kv(&key, value),
                Change::Remove(key) => {
                    self.remove_kv(&key);
                }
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

    use s3stream::CompactOperations;

    use super::*;
    use crate::apply::apply;
    use crate::command::{MetadataCommand, Proposer};

    fn register(state: &mut MetadataState, node_id: i32) {
        apply(
            state,
            &MetadataCommand::RegisterNode {
                node_id,
                node_epoch: 1,
                http_address: format!("node-{node_id}"),
                slots: 1,
                protocol_addresses: BTreeMap::new(),
                wal: String::new(),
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
        for _ in 0..3 {
            apply(&mut state, &MetadataCommand::CreateStream { proposer }).unwrap();
        }
        apply(
            &mut state,
            &MetadataCommand::PutKv {
                proposer,
                key: "topic/a".into(),
                value: Bytes::from_static(b"a"),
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
        let destroyed = |operation| Destroyed {
            object_id: 7,
            operation,
        };
        let mut state = MetadataState::new();
        state.install(
            Counters::default(),
            Changes {
                destroyed: vec![Change::Put(1, destroyed(CompactOperations::Delete))],
                ..Changes::default()
            },
        );

        let remarked = Changes {
            destroyed: vec![
                Change::Put(2, destroyed(CompactOperations::KeepData)),
                Change::Remove(1),
            ],
            ..Changes::default()
        };
        state.install(Counters::default(), remarked);

        assert_eq!(state.mark_destroyed.len(), 1);
        assert_eq!(state.destroyed_by_id.get(&7), Some(&2));
    }
}
