use std::collections::BTreeMap;

use bytes::Bytes;
use picomq_metadata::state::{StreamObjectRow, StreamSetObjectRow};
use picomq_metadata::{
    Change, Changes, Counters, Destroyed, Lease, Loaded, NodeRow, PendingTransfer, Since, Store,
    StreamRow, Written,
};
use s3stream::{
    CompactOperations, ObjectAttributes, S3ObjectMetadata, S3ObjectType, StreamOffsetRange,
    StreamState,
};

pub fn sorted(mut changes: Changes) -> Changes {
    by_key(&mut changes.streams);
    by_key(&mut changes.nodes);
    by_key(&mut changes.transfers);
    by_key(&mut changes.epochs);
    by_key(&mut changes.prepared);
    by_key(&mut changes.stream_set_objects);
    by_key(&mut changes.stream_objects);
    by_key(&mut changes.destroyed);
    by_key(&mut changes.kv);
    changes
}

fn by_key<K: Ord + Clone, V>(changes: &mut [Change<K, V>]) {
    changes.sort_by_key(|change| match change {
        Change::Put(key, _) | Change::Remove(key) => key.clone(),
    });
}

fn stream(stream_id: u64) -> StreamRow {
    StreamRow {
        stream_id,
        epoch: 2,
        start_offset: 0,
        end_offset: 9,
        state: StreamState::Opened,
        node_id: Some(1),
    }
}

pub async fn contract_suite<S: Store + Lease>(store: &S) {
    let empty = store.load().await.unwrap();
    assert_eq!(empty.version, 0);
    assert!(empty.changes.is_empty());
    assert_eq!(store.since(0).await.unwrap(), Since::Current);

    let counters = Counters {
        next_stream_id: 4,
        ..Counters::default()
    };
    let first = Written {
        counters,
        changes: Changes {
            streams: vec![Change::Put(3, stream(3))],
            kv: vec![
                Change::Put("topic/a".to_owned(), Bytes::from_static(b"a")),
                Change::Put("topic/b".to_owned(), Bytes::from_static(&[0, 255])),
            ],
            ..Changes::default()
        },
    };
    let mut seen = Vec::new();
    let version = store
        .commit(
            0,
            Box::new(|since| {
                seen.push(since);
                first.clone()
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 1);
    assert_eq!(seen, [Since::Current]);

    let unchanged = store
        .commit(
            1,
            Box::new(|_| Written {
                counters,
                changes: Changes::default(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(unchanged, 1);

    let second = Written {
        counters,
        changes: Changes {
            kv: vec![Change::Remove("topic/a".to_owned())],
            ..Changes::default()
        },
    };
    let mut caught_up = Vec::new();
    let version = store
        .commit(
            0,
            Box::new(|since| {
                caught_up.push(since);
                second.clone()
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 2);
    let Some(Since::Changed {
        version: behind,
        changes: missed,
        ..
    }) = caught_up.pop()
    else {
        panic!("a stale writer must catch up first");
    };
    assert_eq!(behind, 1);
    assert_eq!(sorted(missed), first.changes);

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
    assert_eq!(loaded.changes.streams, [Change::Put(3, stream(3))]);
    assert_eq!(
        loaded.changes.kv,
        [Change::Put(
            "topic/b".to_owned(),
            Bytes::from_static(&[0, 255])
        )]
    );

    store.purge(2).await.unwrap();
    assert!(matches!(store.since(1).await.unwrap(), Since::Reloaded(_)));
    assert_eq!(store.since(2).await.unwrap(), Since::Current);
    store.purge(99).await.unwrap();
    assert_eq!(store.since(2).await.unwrap(), Since::Current);
    assert_eq!(store.version().await.unwrap(), 2);

    let mut stale = Vec::new();
    let version = store
        .commit(
            1,
            Box::new(|since| {
                stale.push(since);
                Written {
                    counters,
                    changes: Changes {
                        kv: vec![Change::Put("topic/c".to_owned(), Bytes::from_static(b"c"))],
                        ..Changes::default()
                    },
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 3);
    let Some(Since::Reloaded(full)) = stale.pop() else {
        panic!("a writer behind the purge commits on top of a full reload");
    };
    assert_eq!(full.version, 2);
    assert_eq!(sorted(full.changes), sorted(loaded.changes.clone()));

    let mut ahead = Vec::new();
    let version = store
        .commit(
            99,
            Box::new(|since| {
                ahead.push(since);
                Written {
                    counters,
                    changes: Changes::default(),
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 3);
    let Some(Since::Reloaded(full)) = ahead.pop() else {
        panic!("a writer ahead of the store commits on top of a full reload");
    };
    assert_eq!(full.version, 3);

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

pub async fn rows_suite<S: Store>(store: &S) {
    let range = |stream_id, start_offset, end_offset| StreamOffsetRange {
        stream_id,
        start_offset,
        end_offset,
    };
    let written = Written {
        counters: Counters {
            next_stream_id: 9,
            next_object_id: 40,
            next_producer_id: 4096,
            next_destroyed_seq: 3,
        },
        changes: Changes {
            streams: vec![Change::Put(
                1,
                StreamRow {
                    stream_id: 1,
                    epoch: 0,
                    start_offset: 0,
                    end_offset: 0,
                    state: StreamState::Closed,
                    node_id: None,
                },
            )],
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
                    fenced: true,
                },
            )],
            transfers: vec![Change::Put(
                1,
                PendingTransfer {
                    from_node: 2,
                    to_node: 5,
                },
            )],
            epochs: vec![Change::Put((1, 0), 0), Change::Put((1, 4), 120)],
            prepared: vec![Change::Put(33, 1_700_000_000_000)],
            stream_set_objects: vec![Change::Put(
                30,
                StreamSetObjectRow {
                    node_id: 2,
                    object: S3ObjectMetadata {
                        object_id: 30,
                        object_type: S3ObjectType::StreamSet,
                        offset_ranges: vec![range(1, 0, 10), range(4, 5, 6)],
                        object_size: 4096,
                        attributes: ObjectAttributes::new(1, false, false),
                        committed_timestamp_ms: 11,
                        data_timestamp_ms: 10,
                    },
                    range_sizes: vec![3000, 1096],
                    last_write_ms: 12,
                },
            )],
            stream_objects: vec![Change::Put(
                31,
                StreamObjectRow {
                    object: S3ObjectMetadata {
                        object_id: 31,
                        object_type: S3ObjectType::Stream,
                        offset_ranges: vec![range(1, 10, 20)],
                        object_size: 512,
                        attributes: ObjectAttributes::new(0, true, true),
                        committed_timestamp_ms: 21,
                        data_timestamp_ms: 20,
                    },
                    last_write_ms: 22,
                },
            )],
            destroyed: vec![
                Change::Put(
                    1,
                    Destroyed {
                        object_id: 28,
                        operation: CompactOperations::KeepData,
                    },
                ),
                Change::Put(
                    2,
                    Destroyed {
                        object_id: 29,
                        operation: CompactOperations::DeepDelete,
                    },
                ),
            ],
            kv: vec![Change::Put("auth/token/a".to_owned(), Bytes::new())],
        },
    };

    let version = store
        .commit(0, Box::new(|_| written.clone()))
        .await
        .unwrap();
    assert_eq!(version, 1);

    let Loaded {
        counters, changes, ..
    } = store.load().await.unwrap();
    assert_eq!(counters, written.counters);
    assert_eq!(sorted(changes), written.changes);

    let removed = Changes {
        streams: vec![Change::Remove(1)],
        nodes: vec![Change::Remove(2)],
        transfers: vec![Change::Remove(1)],
        epochs: vec![Change::Remove((1, 0)), Change::Remove((1, 4))],
        prepared: vec![Change::Remove(33)],
        stream_set_objects: vec![Change::Remove(30)],
        stream_objects: vec![Change::Remove(31)],
        destroyed: vec![Change::Remove(1), Change::Remove(2)],
        kv: vec![Change::Remove("auth/token/a".to_owned())],
    };
    let version = store
        .commit(
            1,
            Box::new(|_| Written {
                counters: written.counters,
                changes: removed.clone(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(version, 2);

    assert!(store.load().await.unwrap().changes.is_empty());
    let Since::Changed { changes, .. } = store.since(1).await.unwrap() else {
        panic!("one write behind is a delta");
    };
    assert_eq!(sorted(changes), removed);
}
