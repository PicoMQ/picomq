//! Read-side queries, implemented directly on [`MetadataState`].
//!

use std::ops::Bound;

use imbl::OrdMap;
use picomq_core::topic::{Topic, TopicId};

use crate::catalog::{CatalogRow, GroupRow, TokenRow};
use crate::command::Proposer;
use crate::state::MetadataState;
use crate::store::{Counts, Listing};

impl MetadataState {
    /// Whether that incarnation of the node is fenced, replaced by a newer
    /// one, or gone.
    pub fn fenced(&self, node: Proposer) -> bool {
        self.nodes
            .get(&node.node_id)
            .is_none_or(|row| row.epoch != node.node_epoch || row.fenced())
    }

    /// (`None` when unregistered or
    /// never advertised).
    pub fn get_node_address(&self, node_id: i32) -> Option<&str> {
        self.nodes
            .get(&node_id)
            .map(|n| n.http_address.as_str())
            .filter(|a| !a.is_empty())
    }

    /// Advertised listener address of `protocol` (`None` when unregistered
    /// or the node does not serve that protocol).
    pub fn get_node_protocol_address(&self, node_id: i32, protocol: &str) -> Option<&str> {
        self.nodes
            .get(&node_id)
            .and_then(|n| n.protocol_addresses.get(protocol))
            .map(String::as_str)
            .filter(|a| !a.is_empty())
    }

    pub fn removed(&self, before_ms: i64, limit: usize) -> Vec<u64> {
        let dropped = self
            .mark_destroyed
            .values()
            .filter(|destroyed| destroyed.at_ms <= before_ms)
            .map(|destroyed| destroyed.object_id);
        let unused = self
            .prepared_by_deadline
            .range(..=(before_ms, u64::MAX))
            .map(|((_, object_id), ())| *object_id);
        dropped.chain(unused).take(limit).collect()
    }

    pub fn topic(&self, name: &str) -> Option<&Topic> {
        self.topics.get(name)
    }

    pub fn topic_by_id(&self, topic_id: &TopicId) -> Option<&Topic> {
        self.topic_names
            .get(topic_id)
            .and_then(|name| self.topics.get(name))
    }

    pub fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Vec<CatalogRow> {
        match listing {
            Listing::Topics => page(&self.topics, prefix, after, limit)
                .map(|(_, topic)| CatalogRow::Topic(topic.clone()))
                .collect(),
            Listing::Groups => page(&self.groups, prefix, after, limit)
                .map(|(_, row)| CatalogRow::Group(row.clone()))
                .collect(),
            Listing::Tokens => page(&self.tokens, prefix, after, limit)
                .map(|(_, row)| CatalogRow::Token(row.clone()))
                .collect(),
        }
    }

    pub fn counts(&self) -> Counts {
        Counts {
            shards: self.shards.len() as u64,
            objects: self.objects.len() as u64,
            bytes: self.objects.values().map(|row| row.size).sum(),
            prepared: self.prepared.len() as u64,
            destroyed: self.mark_destroyed.len() as u64,
            oldest_destroyed: self.mark_destroyed.keys().next().copied(),
            topics: self.topics.len() as u64,
            tokens: self.tokens.len() as u64,
        }
    }

    pub fn topic_by_stream(&self, first_stream: u64) -> Option<&Topic> {
        self.topic_streams
            .get(&first_stream)
            .and_then(|name| self.topics.get(name))
    }

    pub fn group(&self, name: &str) -> Option<&GroupRow> {
        self.groups.get(name)
    }

    pub fn group_by_stream(&self, stream_id: u64) -> Option<&GroupRow> {
        self.group_streams
            .get(&stream_id)
            .and_then(|name| self.groups.get(name))
    }

    pub fn token(&self, token_id: &str) -> Option<&TokenRow> {
        self.tokens.get(token_id)
    }
}

fn page<'a, V>(
    map: &'a OrdMap<String, V>,
    prefix: &str,
    after: Option<&str>,
    limit: usize,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    let from = match after {
        Some(after) if after >= prefix => Bound::Excluded(after.to_owned()),
        _ => Bound::Included(prefix.to_owned()),
    };
    let prefix = prefix.to_owned();

    map.range((from, Bound::Unbounded))
        .take_while(move |(key, _)| key.starts_with(&prefix))
        .take(limit)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::apply::apply;
    use crate::catalog::{CatalogRow, Expected, GroupRow};
    use crate::command::{MetadataCommand, Proposer};
    use crate::state::{Destroyed, MetadataState};
    use crate::store::Listing;

    const NODE: i32 = 1;
    const EPOCH: u64 = 10;

    fn registered() -> MetadataState {
        let mut state = MetadataState::new();
        apply(
            &mut state,
            &MetadataCommand::RegisterNode {
                node_id: Some(NODE),
                node_epoch: EPOCH,
                http_address: "http://n1:9090".into(),
                slots: 1,
                protocol_addresses: BTreeMap::from([("kafka".to_owned(), "n1:9092".to_owned())]),
                wal: String::new(),
                joining: false,
            },
        )
        .unwrap();
        state
    }

    #[test]
    fn only_the_current_incarnation_of_a_node_is_not_fenced() {
        let state = registered();
        assert!(!state.fenced(Proposer::new(NODE, EPOCH)));
        assert!(state.fenced(Proposer::new(NODE, EPOCH - 1)));
        assert!(state.fenced(Proposer::new(NODE + 1, EPOCH)));
    }

    #[test]
    fn node_addresses_are_read_by_protocol() {
        let state = registered();
        assert_eq!(state.get_node_address(NODE), Some("http://n1:9090"));
        assert_eq!(
            state.get_node_protocol_address(NODE, "kafka"),
            Some("n1:9092")
        );
        assert_eq!(state.get_node_protocol_address(NODE, "other"), None);
        assert_eq!(state.get_node_address(NODE + 1), None);
    }

    #[test]
    fn removed_lists_dropped_objects_and_unused_prepared_ids_that_waited() {
        let mut state = registered();
        state.put_destroyed(
            0,
            Destroyed {
                object_id: 7,
                at_ms: 100,
            },
        );
        state.put_destroyed(
            1,
            Destroyed {
                object_id: 8,
                at_ms: 300,
            },
        );
        state.put_prepared(9, 200);

        assert_eq!(state.removed(50, 10), Vec::<u64>::new());
        assert_eq!(state.removed(250, 10), vec![7, 9]);
        assert_eq!(state.removed(i64::MAX, 10), vec![7, 8, 9]);
        assert_eq!(state.removed(i64::MAX, 1), vec![7]);
    }

    #[test]
    fn pages_follow_a_prefix_in_name_order() {
        let mut state = registered();
        for (name, stream_id) in [("a/1", 1), ("a/2", 2), ("b/1", 3)] {
            apply(
                &mut state,
                &MetadataCommand::PutCatalog {
                    proposer: Proposer::new(NODE, EPOCH),
                    row: CatalogRow::Group(GroupRow {
                        name: name.into(),
                        stream_id,
                        shard_id: 0,
                    }),
                    expected: Expected::Absent,
                },
            )
            .unwrap();
        }

        let names = |rows: Vec<CatalogRow>| -> Vec<String> {
            rows.into_iter()
                .filter_map(|row| match row {
                    CatalogRow::Group(row) => Some(row.name),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            names(state.page(Listing::Groups, "a/", None, 10)),
            ["a/1", "a/2"]
        );
        assert_eq!(
            names(state.page(Listing::Groups, "a/", Some("a/1"), 10)),
            ["a/2"]
        );
        assert_eq!(
            names(state.page(Listing::Groups, "", None, 2)),
            ["a/1", "a/2"]
        );
        assert_eq!(state.group("b/1").map(|row| row.stream_id), Some(3));
        assert_eq!(state.counts().topics, 0);
    }
}
