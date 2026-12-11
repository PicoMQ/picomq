use std::collections::{BTreeMap, BTreeSet};

use picomq_core::topic::{ClosedBy, Retention, Topic, TopicId, TopicName, TopicState};
use picomq_metadata::store::Manifest;
use picomq_metadata::{
    CatalogKey, Change, Changes, Commit, Counters, Destroyed, GroupRow, Keys, Lease, Listing,
    Membership, MetadataState, NodeRow, ObjectRow, ProducersRow, ShardRow, Since, Snapshot, Store,
    TokenRow,
};
use s3stream::ObjectAttributes;
use serde_json::json;

pub fn sorted(mut changes: Changes) -> Changes {
    by_key(&mut changes.nodes);
    by_key(&mut changes.shards);
    by_key(&mut changes.objects);
    by_key(&mut changes.trims);
    by_key(&mut changes.prepared);
    by_key(&mut changes.destroyed);
    by_key(&mut changes.topics);
    by_key(&mut changes.groups);
    by_key(&mut changes.tokens);
    by_key(&mut changes.producers);
    changes
}

fn group(name: &str, stream_id: u64) -> Change<String, GroupRow> {
    let row = GroupRow {
        name: name.to_owned(),
        stream_id,
        shard_id: stream_id % 4,
    };
    Change::Put(name.to_owned(), row)
}

fn by_key<K: Ord + Clone, V: PartialEq>(changes: &mut Vec<Change<K, V>>) {
    changes.sort_by_key(|change| match change {
        Change::Put(key, _) | Change::Remove(key) => key.clone(),
    });
    changes.dedup();
}

fn keys<K: Clone + Ord, V>(changes: &[Change<K, V>]) -> BTreeSet<K> {
    changes.iter().map(|change| change.key().clone()).collect()
}

fn selections(changes: &Changes) -> Vec<Keys> {
    let mut catalog = BTreeSet::new();
    catalog.extend(keys(&changes.topics).into_iter().map(CatalogKey::Topic));
    catalog.extend(keys(&changes.groups).into_iter().map(CatalogKey::Group));
    catalog.extend(keys(&changes.tokens).into_iter().map(CatalogKey::Token));

    let destroyed: BTreeSet<u64> = changes
        .destroyed
        .iter()
        .filter_map(|change| change.value().map(|destroyed| destroyed.object_id))
        .collect();

    vec![
        Keys::default(),
        Keys {
            shards: keys(&changes.shards),
            objects: keys(&changes.objects),
            trims: keys(&changes.trims),
            prepared: keys(&changes.prepared),
            destroyed,
            catalog,
            producers: BTreeSet::from([(0, 1 << 40)]),
        },
        Keys {
            objects: BTreeSet::from([(4, 30), (4, 99), (9, 30)]),
            ..Keys::default()
        },
        Keys {
            trims: BTreeSet::from([(4, 7), (5, 7)]),
            ..Keys::default()
        },
        Keys {
            shards: BTreeSet::from([4, 12]),
            ..Keys::default()
        },
    ]
}

fn shard(shard_id: u64, node_id: Option<i32>, epoch: u64) -> Change<u64, ShardRow> {
    Change::Put(
        shard_id,
        ShardRow {
            shard_id,
            node_id,
            epoch,
        },
    )
}

fn object(shard_id: u64, object_id: u64, size: u64) -> Change<(u64, u64), ObjectRow> {
    Change::Put(
        (shard_id, object_id),
        ObjectRow {
            shard_id,
            object_id,
            size,
            attributes: ObjectAttributes::new(1),
            first: object_id,
            last: object_id + 2,
            oldest_ms: 1_700_000_000_000,
            newest_ms: 1_700_000_000_500,
            lowest_stream: 3,
            highest_stream: 1 << 40,
        },
    )
}

fn destroyed(object_id: u64, at_ms: i64) -> Destroyed {
    Destroyed { object_id, at_ms }
}

pub async fn contract_suite<S: Store + Lease>(store: &S) {
    let empty = store.load().await.unwrap();
    assert_eq!(empty.version, 0);
    assert!(empty.changes.is_empty());
    assert_eq!(store.since(0).await.unwrap(), Since::Current);

    let counters = Counters {
        next_log: 4,
        ..Counters::default()
    };
    let first = Commit {
        counters,
        changes: Changes {
            shards: vec![shard(3, Some(1), 2)],
            groups: vec![group("a", 1), group("b", 2)],
            ..Changes::default()
        },
    };
    let keys = Keys {
        shards: BTreeSet::from([3]),
        catalog: BTreeSet::from([
            CatalogKey::Group("a".to_owned()),
            CatalogKey::Group("b".to_owned()),
        ]),
        ..Keys::default()
    };

    let mut seen = Vec::new();
    let version = store
        .commit(
            &keys,
            Box::new(|loaded| {
                seen.push(loaded);
                first.clone()
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 1);
    assert_eq!(seen.len(), 1);
    assert!(seen[0].changes.is_empty());

    let unchanged = store
        .commit(
            &keys,
            Box::new(|_| Commit {
                counters,
                changes: Changes::default(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(unchanged, 1);

    let second = Commit {
        counters,
        changes: Changes {
            groups: vec![Change::Remove("a".to_owned())],
            ..Changes::default()
        },
    };
    let mut current = Vec::new();
    let version = store
        .commit(
            &keys,
            Box::new(|loaded| {
                current.push(loaded);
                second.clone()
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 2);
    let Some(Snapshot {
        version: base,
        counters: loaded_counters,
        changes: rows,
    }) = current.pop()
    else {
        panic!("a commit sees the rows of its keys");
    };
    assert_eq!((base, loaded_counters), (1, counters));
    assert_eq!(sorted(rows), first.changes);

    let mut after_remove = Vec::new();
    store
        .commit(
            &keys,
            Box::new(|loaded| {
                after_remove.push(loaded.changes);
                Commit {
                    counters,
                    changes: Changes::default(),
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        after_remove.pop().map(|changes| changes.groups),
        Some(vec![group("b", 2)]),
        "a removed row is not selected"
    );

    let Since::Changed {
        version: delta,
        changes,
        ..
    } = store.since(1).await.unwrap()
    else {
        panic!("one write behind is a delta");
    };
    assert_eq!(delta, 2);
    assert_eq!(changes, second.changes);

    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.version, 2);
    assert_eq!(loaded.counters, counters);
    assert_eq!(loaded.changes.shards, [shard(3, Some(1), 2)]);
    assert!(loaded.changes.groups.is_empty());

    store.purge(2).await.unwrap();
    assert!(matches!(store.since(1).await.unwrap(), Since::Reloaded(_)));
    assert_eq!(store.since(2).await.unwrap(), Since::Current);
    store.purge(99).await.unwrap();
    assert_eq!(store.since(2).await.unwrap(), Since::Current);
    assert_eq!(store.version().await.unwrap(), 2);

    lease_suite(store).await;
}

async fn lease_suite<L: Lease>(lease: &L) {
    let now = 1_000;
    let ttl = 100;

    let first = lease.acquire("a", now, ttl).await.unwrap().unwrap();
    assert!(first >= 1);
    assert_eq!(lease.acquire("b", now + 50, ttl).await.unwrap(), None);

    assert!(lease.renew("a", first, now + 50, ttl).await.unwrap());
    assert_eq!(lease.acquire("b", now + 120, ttl).await.unwrap(), None);

    let second = lease.acquire("b", now + 200, ttl).await.unwrap().unwrap();
    assert!(second > first);
    assert!(!lease.renew("a", first, now + 210, ttl).await.unwrap());

    let third = lease.acquire("b", now + 220, ttl).await.unwrap().unwrap();
    assert!(third > second);

    lease.release("b", second).await.unwrap();
    assert_eq!(lease.acquire("a", now + 230, ttl).await.unwrap(), None);
    lease.release("b", third).await.unwrap();
    let fourth = lease.acquire("a", now + 230, ttl).await.unwrap().unwrap();
    assert!(fourth > third);
}

fn every_table() -> Commit {
    let topic = Topic {
        id: TopicId([9; 16]),
        name: TopicName::parse("Orders.EU").unwrap(),
        partitions: 3,
        content_type: "application/json".to_owned(),
        ttl_seconds: Some(60),
        expires_at_ms: Some(1_700_000_060_000),
        deadline_ms: Some(1_700_000_120_000),
        closed: true,
        closed_by: Some(ClosedBy {
            producer_id: "writer-1".to_owned(),
            epoch: 3,
            seq: 9,
        }),
        retention: Retention {
            ms: Some(86_400_000),
            bytes: None,
        },
        state: TopicState::Creating { node_id: 3 },
        first_stream: 7 << 20,
        shards: BTreeMap::from([(0, 4), (2, 63)]),
    };

    Commit {
        counters: Counters {
            next_log: 9,
            next_object_id: 40,
            next_producer_id: 4096,
            next_destroyed_seq: 3,
            shards: 64,
            last_node_epoch: 7,
            next_node_id: 3,
        },
        changes: Changes {
            nodes: vec![Change::Put(
                2,
                NodeRow {
                    node_id: 2,
                    epoch: 7,
                    http_address: "10.0.0.2:8080".to_owned(),
                    slots: 3,
                    protocol_addresses: BTreeMap::from([
                        ("kafka".to_owned(), "10.0.0.2:9092".to_owned()),
                        ("pico".to_owned(), String::new()),
                    ]),
                    wal: "0@file:///wal".to_owned(),
                    heartbeats: 12,
                    membership: Membership::Fenced,
                },
            )],
            shards: vec![shard(4, Some(2), 6), shard(5, None, 1)],
            objects: vec![object(4, 30, 4096), object(4, 31, 512), object(5, 32, 9)],
            trims: vec![Change::Put((4, 7), 120), Change::Put((5, 7), 3)],
            prepared: vec![Change::Put(33, 1_700_000_000_000)],
            destroyed: vec![
                Change::Put(1, destroyed(28, 1_700_000_000_001)),
                Change::Put(2, destroyed(29, 1_700_000_000_002)),
            ],
            topics: vec![Change::Put(
                topic.name.canonical().to_owned(),
                topic.clone(),
            )],
            groups: vec![group("billing", 5)],
            tokens: vec![Change::Put(
                "ops".to_owned(),
                TokenRow {
                    token_id: "ops".to_owned(),
                    verifier: vec![7; 32],
                    scope: json!({"ops": ["read", "append"], "streams": [{"prefix": "orders"}]}),
                    created_at_ms: 10,
                    issued_by: None,
                    expires_at_ms: Some(99),
                },
            )],
            producers: vec![producers(41, 12, b"first"), producers(42, 0, b"")],
        },
    }
}

fn producers(stream_id: u64, end: u64, checkpoint: &[u8]) -> Change<u64, ProducersRow> {
    let row = ProducersRow {
        end,
        checkpoint: checkpoint.to_vec(),
    };
    Change::Put(stream_id, row)
}

pub async fn rows_suite<S: Store>(store: &S) {
    let written = every_table();
    let version = store
        .commit(&Keys::default(), Box::new(|_| written.clone()))
        .await
        .unwrap();
    assert_eq!(version, 1);

    let everything = &selections(&written.changes)[1];
    let Snapshot {
        counters, changes, ..
    } = store.select(everything).await.unwrap();
    assert_eq!(counters, written.counters);
    assert_eq!(sorted(changes), written.changes);

    let mut state = MetadataState::new();
    state.install(written.counters, written.changes.clone());
    assert_reads(store, &state).await;
    assert_local(store, &state).await;
    assert_notified(store, 0, written.changes.clone()).await;

    let moved = Commit {
        counters: written.counters,
        changes: Changes {
            shards: vec![shard(4, Some(3), 7)],
            objects: vec![object(4, 30, 8192), Change::Remove((4, 31))],
            trims: vec![Change::Put((4, 7), 200), Change::Remove((5, 7))],
            prepared: vec![Change::Remove(33)],
            destroyed: vec![
                Change::Put(3, destroyed(31, 1_700_000_000_003)),
                Change::Remove(1),
            ],
            groups: vec![Change::Remove("billing".to_owned())],
            producers: vec![producers(41, 90, b"second"), Change::Remove(42)],
            ..Changes::default()
        },
    };
    let mut loaded = Vec::new();
    let version = store
        .commit(
            everything,
            Box::new(|rows| {
                loaded.push(rows.changes);
                moved.clone()
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 2);
    assert_eq!(loaded.pop().map(sorted), Some(written.changes.clone()));

    state.install(moved.counters, moved.changes.clone());
    assert_reads(store, &state).await;
    assert_local(store, &state).await;
    assert_notified(store, 1, moved.changes.clone()).await;

    let Since::Changed {
        counters, changes, ..
    } = store.since(0).await.unwrap()
    else {
        panic!("two writes behind is a delta");
    };
    let mut notified = MetadataState::new();
    notified.install(counters, changes);
    let shards: Vec<ShardRow> = notified.shards().values().copied().collect();
    let expected = [shard(4, Some(3), 7), shard(5, None, 1)].map(|change| change.put().unwrap().1);
    assert_eq!(shards, expected);
    assert_eq!(notified.group("billing"), None);
    assert_eq!(notified.objects_of(4).count(), 0);
    assert_eq!(notified.trims_of(4).count(), 0);
}

async fn assert_local<S: Store>(store: &S, state: &MetadataState) {
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.counters, state.counters());
    assert_eq!(sorted(loaded.changes), sorted(state.local()));
}

async fn assert_notified<S: Store>(store: &S, since: u64, written: Changes) {
    let Since::Changed { changes, .. } = store.since(since).await.unwrap() else {
        panic!("a write behind is a delta");
    };
    assert_eq!(sorted(changes), sorted(written.notified()));
}

async fn assert_reads<S: Store>(store: &S, state: &MetadataState) {
    assert_eq!(store.counts().await.unwrap(), state.counts());
    for shard_id in [4, 5, 6] {
        let mut manifest = store.manifest(&[shard_id]).await.unwrap().remove(0);
        manifest.objects.sort_by_key(|row| row.object_id);
        manifest.trims.sort_unstable();
        let expected = Manifest {
            objects: state.objects_of(shard_id).copied().collect(),
            trims: state.trims_of(shard_id).collect(),
        };
        assert_eq!(manifest, expected, "shard {shard_id}");
    }
    for stream_id in [40, 41, 42] {
        assert_eq!(
            store.producers(stream_id).await.unwrap().as_ref(),
            state.producers(stream_id),
            "producers of stream {stream_id}"
        );
    }
    for before_ms in [0, 1_700_000_000_001, i64::MAX] {
        for limit in [1, 2, 100] {
            assert_eq!(
                store.removed(before_ms, limit).await.unwrap(),
                state.removed(before_ms, limit),
                "removed before {before_ms} limit {limit}"
            );
        }
    }

    let rows = Changes::between(&MetadataState::new(), state);
    let mut names = vec!["missing".to_owned()];
    let mut topic_ids = vec![TopicId([7; 16])];
    for change in &rows.topics {
        if let Change::Put(name, topic) = change {
            names.push(name.clone());
            topic_ids.push(topic.id);
        }
    }
    for name in &names {
        assert_eq!(store.topic(name).await.unwrap(), state.topic(name).cloned());
    }
    for topic_id in topic_ids {
        assert_eq!(
            store.topic_by_id(topic_id).await.unwrap(),
            state.topic_by_id(&topic_id).cloned()
        );
    }
    let firsts = rows.topics.iter().filter_map(Change::value);
    for first_stream in firsts.map(|topic| topic.first_stream).chain([3]) {
        assert_eq!(
            store.topic_by_stream(first_stream).await.unwrap(),
            state.topic_by_stream(first_stream).cloned()
        );
    }
    let groups = rows.groups.iter().filter_map(Change::value);
    for (name, stream_id) in groups
        .map(|group| (group.name.clone(), group.stream_id))
        .chain([("missing".to_owned(), 99)])
    {
        assert_eq!(
            store.group(&name).await.unwrap(),
            state.group(&name).cloned()
        );
        assert_eq!(
            store.group_by_stream(stream_id).await.unwrap(),
            state.group_by_stream(stream_id).cloned()
        );
    }
    let tokens = rows.tokens.iter().map(|change| change.key().clone());
    for token_id in tokens.chain(["missing".to_owned()]) {
        assert_eq!(
            store.token(&token_id).await.unwrap(),
            state.token(&token_id).cloned()
        );
    }

    for keys in selections(&rows) {
        let selected = store.select(&keys).await.unwrap();
        assert_eq!(
            sorted(selected.changes),
            sorted(state.select(&keys)),
            "{keys:?}"
        );
    }

    let prefixes = ["", "a", "ab", "\u{e9}", "z", "q", "\u{10FFFF}"];
    let afters = [None, Some("a"), Some("ab"), Some("b"), Some("zz")];
    for listing in [Listing::Topics, Listing::Groups, Listing::Tokens] {
        for prefix in prefixes {
            for after in afters {
                for limit in [1, 2, 100] {
                    assert_eq!(
                        store.page(listing, prefix, after, limit).await.unwrap(),
                        state.page(listing, prefix, after, limit),
                        "{listing:?} {prefix:?} {after:?} {limit}"
                    );
                }
            }
        }
    }
}

pub async fn manifest_suite<S: Store>(store: &S) {
    let shards = Changes {
        shards: vec![shard(1, Some(1), 1), shard(2, Some(1), 1)],
        objects: (0..6).map(|id| object(1 + id % 2, 10 + id, 100)).collect(),
        trims: vec![Change::Put((1, 5), 40)],
        prepared: vec![Change::Put(90, 50), Change::Put(91, 500)],
        ..Changes::default()
    };
    let counters = Counters {
        next_object_id: 92,
        ..Counters::default()
    };
    store
        .commit(
            &Keys::default(),
            Box::new(|_| Commit {
                counters,
                changes: shards.clone(),
            }),
        )
        .await
        .unwrap();

    let ids = |manifest: &Manifest| -> Vec<u64> {
        let mut ids: Vec<u64> = manifest.objects.iter().map(|row| row.object_id).collect();
        ids.sort_unstable();
        ids
    };
    let first = store.manifest(&[1]).await.unwrap().remove(0);
    assert_eq!(ids(&first), [10, 12, 14]);
    assert_eq!(first.trims, [(5, 40)]);
    let second = store.manifest(&[2]).await.unwrap().remove(0);
    assert_eq!(ids(&second), [11, 13, 15]);
    assert!(second.trims.is_empty());
    assert_eq!(
        store.manifest(&[3]).await.unwrap().remove(0),
        Manifest::default()
    );
    assert_eq!(store.counts().await.unwrap().bytes, 600);

    let many = store.manifest(&[3, 2, 1]).await.unwrap();
    let shards: Vec<Vec<u64>> = many.iter().map(ids).collect();
    assert_eq!(shards, [vec![], vec![11, 13, 15], vec![10, 12, 14]]);
    assert_eq!(many[2].trims, [(5, 40)]);

    let dropped = Changes {
        objects: vec![Change::Remove((1, 10)), Change::Remove((1, 12))],
        trims: vec![Change::Remove((1, 5))],
        destroyed: vec![
            Change::Put(0, destroyed(10, 100)),
            Change::Put(1, destroyed(12, 300)),
        ],
        ..Changes::default()
    };
    let keys = Keys {
        objects: BTreeSet::from([(1, 10), (1, 12)]),
        trims: BTreeSet::from([(1, 5)]),
        ..Keys::default()
    };
    store
        .commit(
            &keys,
            Box::new(|loaded| {
                assert_eq!(loaded.changes.objects.len(), 2);
                assert_eq!(loaded.changes.trims.len(), 1);
                Commit {
                    counters: Counters {
                        next_destroyed_seq: 2,
                        ..counters
                    },
                    changes: dropped.clone(),
                }
            }),
        )
        .await
        .unwrap();

    let after = store.manifest(&[1]).await.unwrap().remove(0);
    assert_eq!(ids(&after), [14]);
    assert!(after.trims.is_empty());
    assert_eq!(
        ids(&store.manifest(&[2]).await.unwrap().remove(0)),
        [11, 13, 15]
    );

    assert!(store.removed(40, 10).await.unwrap().is_empty());
    assert_eq!(store.removed(60, 10).await.unwrap(), [90]);
    assert_eq!(store.removed(200, 10).await.unwrap(), [10, 90]);
    assert_eq!(store.removed(i64::MAX, 10).await.unwrap(), [10, 12, 90, 91]);
    assert_eq!(store.removed(i64::MAX, 3).await.unwrap(), [10, 12, 90]);

    let forgotten = Changes {
        prepared: vec![Change::Remove(90)],
        destroyed: vec![Change::Remove(0)],
        ..Changes::default()
    };
    store
        .commit(
            &Keys::default(),
            Box::new(|loaded| Commit {
                counters: loaded.counters,
                changes: forgotten.clone(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(store.removed(i64::MAX, 10).await.unwrap(), [12, 91]);

    let Since::Changed { changes, .. } = store.since(1).await.unwrap() else {
        panic!("two writes behind is a delta");
    };
    assert!(
        changes.is_empty(),
        "no node is notified of a shard's objects"
    );
}

pub async fn pages_suite<S: Store>(store: &S) {
    let names = [
        "a",
        "ab",
        "abc",
        "ab\u{10FFFF}",
        "b",
        "Z",
        "\u{e9}",
        "\u{e9}a",
        "z",
        "\u{10FFFF}",
    ];
    let written = Commit {
        counters: Counters::default(),
        changes: Changes {
            groups: names
                .iter()
                .zip(1..)
                .map(|(name, stream_id)| group(name, stream_id))
                .collect(),
            ..Changes::default()
        },
    };
    store
        .commit(&Keys::default(), Box::new(|_| written.clone()))
        .await
        .unwrap();

    let mut state = MetadataState::new();
    state.install(written.counters, written.changes.clone());
    assert_reads(store, &state).await;
}
