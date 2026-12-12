use imbl::OrdMap;

use crate::changes::{Change, Changes};
use crate::command::Proposer;
use crate::state::{Counters, MetadataState, NodeRow, ShardRow};
use crate::store::Snapshot;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Local {
    pub(crate) version: u64,
    pub(crate) state: MetadataState,
}

impl Local {
    pub(crate) fn loaded(loaded: Snapshot) -> Self {
        let mut state = MetadataState::new();
        state.install(loaded.counters, loaded.changes.local());
        Self {
            version: loaded.version,
            state,
        }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn counters(&self) -> Counters {
        self.state.counters()
    }

    pub fn nodes(&self) -> &OrdMap<i32, NodeRow> {
        self.state.nodes()
    }

    pub fn shards(&self) -> &OrdMap<u64, ShardRow> {
        self.state.shards()
    }

    pub fn shard(&self, shard_id: u64) -> ShardRow {
        self.state
            .shards()
            .get(&shard_id)
            .copied()
            .unwrap_or(ShardRow {
                shard_id,
                node_id: None,
                epoch: 0,
            })
    }

    pub fn is_live(&self, node: Proposer) -> bool {
        self.state.is_live(node)
    }

    pub fn get_node_address(&self, node_id: i32) -> Option<&str> {
        self.state.get_node_address(node_id)
    }

    pub fn get_node_protocol_address(&self, node_id: i32, protocol: &str) -> Option<&str> {
        self.state.get_node_protocol_address(node_id, protocol)
    }
}

impl MetadataState {
    pub fn local(&self) -> Changes {
        Changes {
            nodes: self
                .nodes
                .iter()
                .map(|(id, row)| Change::Put(*id, row.clone()))
                .collect(),
            shards: self
                .shards
                .iter()
                .map(|(id, row)| Change::Put(*id, *row))
                .collect(),
            ..Changes::default()
        }
    }

    pub(crate) fn install_local(&mut self, counters: Counters, changes: Changes) {
        self.install(counters, changes.local());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use s3stream::{Change as Manifest, Object, ObjectAttributes, ShardChange};

    use super::*;
    use crate::apply::apply;
    use crate::command::MetadataCommand;
    use crate::command::ShardAssignment;

    fn committed() -> (MetadataState, MetadataState) {
        let mut state = MetadataState::new();
        apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                node_id: Some(1),
                node_epoch: 1,
                http_address: "node-1".into(),
                slots: 1,
                protocol_addresses: BTreeMap::new(),
                wal: String::new(),
                joining: false,
            },
        )
        .unwrap();
        let before = state.clone();

        let proposer = Proposer::new(1, 1);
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
        state.put_prepared(9, i64::MAX);
        apply(
            &mut state,
            &MetadataCommand::CommitShards {
                proposer,
                changes: vec![ShardChange {
                    shard_id: 4,
                    epoch: 1,
                    change: Manifest {
                        added: vec![Object {
                            object_id: 9,
                            size: 1,
                            attributes: ObjectAttributes::default(),
                            first: 0,
                            last: 0,
                            oldest_ms: 0,
                            newest_ms: 0,
                            lowest_stream: 0,
                            highest_stream: 1 << 40,
                        }],
                        ..Manifest::default()
                    },
                }],
                now_ms: 0,
            },
        )
        .unwrap();
        (before, state)
    }

    #[test]
    fn a_node_holds_nodes_and_shards_and_no_objects() {
        let (_, state) = committed();
        let local = Local::loaded(Snapshot {
            version: 3,
            counters: state.counters(),
            changes: state.local(),
        });

        assert_eq!(local.version(), 3);
        assert_eq!(local.nodes().len(), 1);
        assert_eq!(local.shard(4).node_id, Some(1));
        assert_eq!(local.shard(4).epoch, 1);
        assert_eq!(local.shard(5).node_id, None);
        assert_eq!(local.shard(5).epoch, 0);
        assert_eq!(local.state.objects_of(4).count(), 0);
    }

    #[test]
    fn the_rows_a_node_loads_are_the_local_tables() {
        let (_, state) = committed();
        let all = Changes::between(&MetadataState::new(), &state);

        assert_eq!(state.local(), all.local());
    }

    #[test]
    fn a_commit_feeds_only_nodes_and_shards() {
        let (before, after) = committed();
        let changes = Changes::between(&before, &after);
        assert_eq!(changes.objects.len(), 1);

        assert_eq!(changes.clone().notified().shards.len(), 1);
        assert!(changes.clone().notified().objects.is_empty());
        assert!(changes.local().objects.is_empty());

        let mut local = before.clone();
        local.install_local(after.counters(), Changes::between(&before, &after));
        assert_eq!(local.shards().len(), 1);
        assert_eq!(local.objects_of(4).count(), 0);
    }
}
