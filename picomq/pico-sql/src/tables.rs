use bytes::Bytes;
use picomq_metadata::state::{StreamObjectRow, StreamSetObjectRow};
use picomq_metadata::{Change, Changes, Counters, Destroyed, NodeRow, PendingTransfer, StreamRow};
use s3stream::{
    CompactOperations, ObjectAttributes, S3ObjectMetadata, S3ObjectType, StreamOffsetRange,
    StreamState,
};

use crate::blobs::{decode_addresses, decode_ranges, encode_addresses, encode_ranges};
use crate::cells::{Kind, Row, Value, unsigned};
use crate::error::SqlError;

const MAX_PARAMS: usize = 30_000;
const COUNTERS: usize = 4;

pub(crate) const CHANNEL: &str = "meta_version";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Name {
    Streams,
    Nodes,
    Transfers,
    Epochs,
    Prepared,
    StreamSetObjects,
    StreamObjects,
    Destroyed,
    Kv,
}

struct Table {
    name: Name,
    table: &'static str,
    changed: &'static str,
    keys: usize,
    columns: &'static [(&'static str, Kind)],
}

const TABLES: [Table; 9] = [
    Table {
        name: Name::Streams,
        table: "meta_streams",
        changed: "streams_changed",
        keys: 1,
        columns: &[
            ("stream_id", Kind::Int),
            ("epoch", Kind::Int),
            ("start_offset", Kind::Int),
            ("end_offset", Kind::Int),
            ("state", Kind::Int),
            ("node_id", Kind::OptionalInt),
        ],
    },
    Table {
        name: Name::Nodes,
        table: "meta_nodes",
        changed: "nodes_changed",
        keys: 1,
        columns: &[
            ("node_id", Kind::Int),
            ("epoch", Kind::Int),
            ("http_address", Kind::Text),
            ("slots", Kind::Int),
            ("protocol_addresses", Kind::Blob),
            ("wal", Kind::Text),
            ("heartbeats", Kind::Int),
            ("fenced", Kind::Flag),
        ],
    },
    Table {
        name: Name::Transfers,
        table: "meta_transfers",
        changed: "transfers_changed",
        keys: 1,
        columns: &[
            ("stream_id", Kind::Int),
            ("from_node", Kind::Int),
            ("to_node", Kind::Int),
        ],
    },
    Table {
        name: Name::Epochs,
        table: "meta_epochs",
        changed: "epochs_changed",
        keys: 2,
        columns: &[
            ("stream_id", Kind::Int),
            ("epoch", Kind::Int),
            ("start_offset", Kind::Int),
        ],
    },
    Table {
        name: Name::Prepared,
        table: "meta_prepared",
        changed: "prepared_changed",
        keys: 1,
        columns: &[("object_id", Kind::Int), ("deadline_ms", Kind::Int)],
    },
    Table {
        name: Name::StreamSetObjects,
        table: "meta_stream_set_objects",
        changed: "stream_set_objects_changed",
        keys: 1,
        columns: &[
            ("object_id", Kind::Int),
            ("node_id", Kind::Int),
            ("object_size", Kind::Int),
            ("attributes", Kind::Int),
            ("committed_ms", Kind::Int),
            ("data_ms", Kind::Int),
            ("last_write_ms", Kind::Int),
            ("ranges", Kind::Blob),
        ],
    },
    Table {
        name: Name::StreamObjects,
        table: "meta_stream_objects",
        changed: "stream_objects_changed",
        keys: 1,
        columns: &[
            ("object_id", Kind::Int),
            ("stream_id", Kind::Int),
            ("start_offset", Kind::Int),
            ("end_offset", Kind::Int),
            ("object_size", Kind::Int),
            ("attributes", Kind::Int),
            ("committed_ms", Kind::Int),
            ("data_ms", Kind::Int),
            ("last_write_ms", Kind::Int),
        ],
    },
    Table {
        name: Name::Destroyed,
        table: "meta_destroyed",
        changed: "destroyed_changed",
        keys: 1,
        columns: &[
            ("seq", Kind::Int),
            ("object_id", Kind::Int),
            ("operation", Kind::Int),
        ],
    },
    Table {
        name: Name::Kv,
        table: "meta_kv",
        changed: "kv_changed",
        keys: 1,
        columns: &[("name", Kind::Text), ("value", Kind::Blob)],
    },
];

pub(crate) struct StateRow {
    pub(crate) version: u64,
    pub(crate) purged: u64,
    pub(crate) counters: Counters,
    changed: [u64; TABLES.len()],
}

pub(crate) struct Read {
    name: Name,
    pub(crate) sql: String,
    pub(crate) kinds: Vec<Kind>,
    pub(crate) params: Vec<Value>,
}

pub(crate) struct Write {
    pub(crate) sql: String,
    pub(crate) params: Vec<Value>,
    pub(crate) cached: bool,
}

pub(crate) struct Statements {
    pub(crate) schema: Vec<String>,
    pub(crate) state: String,
    pub(crate) lock: String,
    pub(crate) version: String,
    advance: String,
    state_kinds: Vec<Kind>,
}

impl Statements {
    pub(crate) fn new(dialect: Dialect, lease: &[String]) -> Self {
        let int = kind_type(dialect, Kind::Int);
        let changed: Vec<String> = TABLES
            .iter()
            .map(|table| format!("{} {int} NOT NULL DEFAULT 0", table.changed))
            .collect();

        let mut schema = vec![format!(
            "CREATE TABLE IF NOT EXISTS meta_state (id INTEGER PRIMARY KEY, version {int} NOT NULL,
                 purged {int} NOT NULL, next_stream_id {int} NOT NULL,
                 next_object_id {int} NOT NULL, next_producer_id {int} NOT NULL,
                 next_destroyed_seq {int} NOT NULL, {})",
            changed.join(", ")
        )];
        schema.push(
            "INSERT INTO meta_state (id, version, purged, next_stream_id, next_object_id,
                 next_producer_id, next_destroyed_seq)
             VALUES (0, 0, 0, 0, 0, 0, 0) ON CONFLICT (id) DO NOTHING"
                .to_owned(),
        );
        for table in &TABLES {
            schema.extend(create(dialect, table));
        }
        schema.extend(lease.iter().cloned());

        let columns: Vec<&str> = TABLES.iter().map(|table| table.changed).collect();
        let state = format!(
            "SELECT version, purged, next_stream_id, next_object_id, next_producer_id,
                 next_destroyed_seq, {} FROM meta_state WHERE id = 0",
            columns.join(", ")
        );
        let lock = match dialect {
            Dialect::Postgres => format!("{state} FOR UPDATE"),
            Dialect::Sqlite => state.clone(),
        };

        let changed: Vec<String> = TABLES
            .iter()
            .enumerate()
            .map(|(index, table)| format!("{} = ${}", table.changed, 2 + COUNTERS + index))
            .collect();
        let update = format!(
            "UPDATE meta_state SET version = $1, next_stream_id = $2, next_object_id = $3,
                 next_producer_id = $4, next_destroyed_seq = $5, {} WHERE id = 0",
            changed.join(", ")
        );
        let advance = match dialect {
            Dialect::Postgres => format!(
                "WITH advanced AS ({update} RETURNING version)
                 SELECT pg_notify('{CHANNEL}', version::text) FROM advanced"
            ),
            Dialect::Sqlite => update,
        };

        Self {
            schema,
            state,
            lock,
            version: "SELECT version FROM meta_state WHERE id = 0".to_owned(),
            advance,
            state_kinds: vec![Kind::Int; 2 + COUNTERS + TABLES.len()],
        }
    }

    pub(crate) fn state_kinds(&self) -> &[Kind] {
        &self.state_kinds
    }

    pub(crate) fn live(&self) -> Vec<Read> {
        TABLES
            .iter()
            .map(|table| Read {
                name: table.name,
                sql: format!(
                    "SELECT {}, deleted FROM {} WHERE NOT deleted",
                    names(table).join(", "),
                    table.table
                ),
                kinds: kinds(table),
                params: Vec::new(),
            })
            .collect()
    }

    pub(crate) fn since(&self, current: &StateRow, version: u64) -> Result<Vec<Read>, SqlError> {
        let at = unsigned(version)?;
        Ok(TABLES
            .iter()
            .zip(current.changed)
            .filter(|(_, changed)| *changed > version)
            .map(|(table, _)| Read {
                name: table.name,
                sql: format!(
                    "SELECT {}, deleted FROM {} WHERE version > $1",
                    names(table).join(", "),
                    table.table
                ),
                kinds: kinds(table),
                params: vec![at.clone()],
            })
            .collect())
    }

    pub(crate) fn purge(&self, through: u64) -> Result<Vec<Write>, SqlError> {
        let through = unsigned(through)?;
        let mut writes: Vec<Write> = TABLES
            .iter()
            .map(|table| Write {
                sql: format!(
                    "DELETE FROM {} WHERE deleted AND version <= $1",
                    table.table
                ),
                params: vec![through.clone()],
                cached: true,
            })
            .collect();

        writes.push(Write {
            sql: "UPDATE meta_state SET purged = $1 WHERE id = 0".to_owned(),
            params: vec![through],
            cached: true,
        });
        Ok(writes)
    }

    pub(crate) fn changes(&self, results: Vec<(Read, Vec<Row>)>) -> Result<Changes, SqlError> {
        let mut changes = Changes::default();
        for (read, rows) in results {
            let columns = read.kinds.len() - 1;
            match read.name {
                Name::Streams => changes.streams = decode(&rows, columns, key, stream)?,
                Name::Nodes => changes.nodes = decode(&rows, columns, node_key, node)?,
                Name::Transfers => changes.transfers = decode(&rows, columns, key, transfer)?,
                Name::Epochs => {
                    changes.epochs = decode(&rows, columns, epoch_key, |row| row.unsigned(2))?
                }
                Name::Prepared => changes.prepared = decode(&rows, columns, key, |row| row.int(1))?,
                Name::StreamSetObjects => {
                    changes.stream_set_objects = decode(&rows, columns, key, stream_set_object)?
                }
                Name::StreamObjects => {
                    changes.stream_objects = decode(&rows, columns, key, stream_object)?
                }
                Name::Destroyed => changes.destroyed = decode(&rows, columns, key, destroyed)?,
                Name::Kv => {
                    changes.kv = decode(
                        &rows,
                        columns,
                        |row| Ok(row.text(0)?.to_owned()),
                        |row| Ok(Bytes::copy_from_slice(row.blob(1)?)),
                    )?
                }
            }
        }
        Ok(changes)
    }

    pub(crate) fn writes(
        &self,
        current: &StateRow,
        version: u64,
        counters: Counters,
        changes: &Changes,
    ) -> Result<Vec<Write>, SqlError> {
        let at = unsigned(version)?;
        let mut writes = Vec::new();
        let mut changed = current.changed;

        for (index, table) in TABLES.iter().enumerate() {
            let (puts, removes) = split_table(table.name, changes)?;
            if puts.is_empty() && removes.is_empty() {
                continue;
            }

            changed[index] = version;
            writes.extend(self.removes(table, &at, removes));
            writes.extend(self.puts(table, &at, puts));
        }

        let mut params = vec![
            at,
            unsigned(counters.next_stream_id)?,
            unsigned(counters.next_object_id)?,
            unsigned(counters.next_producer_id)?,
            unsigned(counters.next_destroyed_seq)?,
        ];
        for version in changed {
            params.push(unsigned(version)?);
        }

        writes.push(Write {
            sql: self.advance.clone(),
            params,
            cached: true,
        });
        Ok(writes)
    }

    fn puts(&self, table: &Table, at: &Value, rows: Vec<Vec<Value>>) -> Vec<Write> {
        let names = names(table);
        let updates: Vec<String> = names[table.keys..]
            .iter()
            .map(|name| format!("{name} = excluded.{name}"))
            .chain([
                "version = excluded.version".to_owned(),
                "deleted = FALSE".to_owned(),
            ])
            .collect();

        rows.chunks(MAX_PARAMS / names.len())
            .map(|chunk| {
                let mut params = vec![at.clone()];
                let mut tuples = Vec::with_capacity(chunk.len());
                for row in chunk {
                    let mut slots = Vec::with_capacity(row.len() + 2);
                    for value in row {
                        params.push(value.clone());
                        slots.push(format!("${}", params.len()));
                    }
                    slots.push("$1".to_owned());
                    slots.push("FALSE".to_owned());
                    tuples.push(format!("({})", slots.join(", ")));
                }

                Write {
                    sql: format!(
                        "INSERT INTO {} ({}, version, deleted) VALUES {}
                         ON CONFLICT ({}) DO UPDATE SET {}",
                        table.table,
                        names.join(", "),
                        tuples.join(", "),
                        names[..table.keys].join(", "),
                        updates.join(", ")
                    ),
                    params,
                    cached: false,
                }
            })
            .collect()
    }

    fn removes(&self, table: &Table, at: &Value, keys: Vec<Vec<Value>>) -> Vec<Write> {
        let names = names(table);
        let target = match table.keys {
            1 => names[0].to_owned(),
            _ => format!("({})", names[..table.keys].join(", ")),
        };

        keys.chunks(MAX_PARAMS / table.keys)
            .map(|chunk| {
                let mut params = vec![at.clone()];
                let mut tuples = Vec::with_capacity(chunk.len());
                for key in chunk {
                    let mut slots = Vec::with_capacity(key.len());
                    for value in key {
                        params.push(value.clone());
                        slots.push(format!("${}", params.len()));
                    }
                    tuples.push(match table.keys {
                        1 => slots.join(", "),
                        _ => format!("({})", slots.join(", ")),
                    });
                }

                let set = match table.keys {
                    1 => tuples.join(", "),
                    _ => format!("VALUES {}", tuples.join(", ")),
                };
                Write {
                    sql: format!(
                        "UPDATE {} SET version = $1, deleted = TRUE WHERE {target} IN ({set})",
                        table.table
                    ),
                    params,
                    cached: false,
                }
            })
            .collect()
    }
}

pub(crate) fn state_row(row: &Row) -> Result<StateRow, SqlError> {
    let mut changed = [0; TABLES.len()];
    for (index, slot) in changed.iter_mut().enumerate() {
        *slot = row.unsigned(2 + COUNTERS + index)?;
    }

    Ok(StateRow {
        version: row.unsigned(0)?,
        purged: row.unsigned(1)?,
        counters: Counters {
            next_stream_id: row.unsigned(2)?,
            next_object_id: row.unsigned(3)?,
            next_producer_id: row.unsigned(4)?,
            next_destroyed_seq: row.unsigned(5)?,
        },
        changed,
    })
}

pub(crate) fn kind_type(dialect: Dialect, kind: Kind) -> &'static str {
    match (dialect, kind) {
        (Dialect::Postgres, Kind::Int | Kind::OptionalInt) => "BIGINT",
        (Dialect::Postgres, Kind::Flag) => "BOOLEAN",
        (Dialect::Postgres, Kind::Blob) => "BYTEA",
        (Dialect::Sqlite, Kind::Int | Kind::OptionalInt | Kind::Flag) => "INTEGER",
        (Dialect::Sqlite, Kind::Blob) => "BLOB",
        (_, Kind::Text) => "TEXT",
    }
}

fn create(dialect: Dialect, table: &Table) -> [String; 3] {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|(name, kind)| match kind {
            Kind::OptionalInt => format!("{name} {}", kind_type(dialect, *kind)),
            _ => format!("{name} {} NOT NULL", kind_type(dialect, *kind)),
        })
        .collect();

    [
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, version {} NOT NULL, deleted {} NOT NULL,
                 PRIMARY KEY ({}))",
            table.table,
            columns.join(", "),
            kind_type(dialect, Kind::Int),
            kind_type(dialect, Kind::Flag),
            names(table)[..table.keys].join(", "),
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {0}_version ON {0} (version)",
            table.table
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {0}_tombstones ON {0} (version) WHERE deleted",
            table.table
        ),
    ]
}

fn names(table: &Table) -> Vec<&'static str> {
    table.columns.iter().map(|(name, _)| *name).collect()
}

fn kinds(table: &Table) -> Vec<Kind> {
    let mut kinds: Vec<Kind> = table.columns.iter().map(|(_, kind)| *kind).collect();
    kinds.push(Kind::Flag);
    kinds
}

type Split = (Vec<Vec<Value>>, Vec<Vec<Value>>);

fn split_table(name: Name, changes: &Changes) -> Result<Split, SqlError> {
    match name {
        Name::Streams => split(
            &changes.streams,
            |id| Ok(vec![unsigned(*id)?]),
            |_, row| stream_values(row),
        ),
        Name::Nodes => split(
            &changes.nodes,
            |id| Ok(vec![Value::Int(i64::from(*id))]),
            |_, row| node_values(row),
        ),
        Name::Transfers => split(
            &changes.transfers,
            |id| Ok(vec![unsigned(*id)?]),
            |id, transfer| {
                Ok(vec![
                    unsigned(*id)?,
                    Value::Int(i64::from(transfer.from_node)),
                    Value::Int(i64::from(transfer.to_node)),
                ])
            },
        ),
        Name::Epochs => split(
            &changes.epochs,
            |(stream_id, epoch)| Ok(vec![unsigned(*stream_id)?, unsigned(*epoch)?]),
            |(stream_id, epoch), start| {
                Ok(vec![
                    unsigned(*stream_id)?,
                    unsigned(*epoch)?,
                    unsigned(*start)?,
                ])
            },
        ),
        Name::Prepared => split(
            &changes.prepared,
            |id| Ok(vec![unsigned(*id)?]),
            |id, deadline| Ok(vec![unsigned(*id)?, Value::Int(*deadline)]),
        ),
        Name::StreamSetObjects => split(
            &changes.stream_set_objects,
            |id| Ok(vec![unsigned(*id)?]),
            |_, row| stream_set_object_values(row),
        ),
        Name::StreamObjects => split(
            &changes.stream_objects,
            |id| Ok(vec![unsigned(*id)?]),
            |_, row| stream_object_values(row),
        ),
        Name::Destroyed => split(
            &changes.destroyed,
            |seq| Ok(vec![unsigned(*seq)?]),
            |seq, destroyed| {
                Ok(vec![
                    unsigned(*seq)?,
                    unsigned(destroyed.object_id)?,
                    Value::Int(operation_code(destroyed.operation)),
                ])
            },
        ),
        Name::Kv => split(
            &changes.kv,
            |name| Ok(vec![Value::Text(name.clone())]),
            |name, value| Ok(vec![Value::Text(name.clone()), Value::Blob(value.to_vec())]),
        ),
    }
}

fn split<K, V>(
    changes: &[Change<K, V>],
    key: impl Fn(&K) -> Result<Vec<Value>, SqlError>,
    value: impl Fn(&K, &V) -> Result<Vec<Value>, SqlError>,
) -> Result<Split, SqlError> {
    let mut puts = Vec::new();
    let mut removes = Vec::new();
    for change in changes {
        match change {
            Change::Put(id, row) => puts.push(value(id, row)?),
            Change::Remove(id) => removes.push(key(id)?),
        }
    }
    Ok((puts, removes))
}

fn decode<K, V>(
    rows: &[Row],
    columns: usize,
    key: impl Fn(&Row) -> Result<K, SqlError>,
    value: impl Fn(&Row) -> Result<V, SqlError>,
) -> Result<Vec<Change<K, V>>, SqlError> {
    rows.iter()
        .map(|row| match row.flag(columns)? {
            true => Ok(Change::Remove(key(row)?)),
            false => Ok(Change::Put(key(row)?, value(row)?)),
        })
        .collect()
}

fn key(row: &Row) -> Result<u64, SqlError> {
    row.unsigned(0)
}

fn node_key(row: &Row) -> Result<i32, SqlError> {
    row.int32(0)
}

fn epoch_key(row: &Row) -> Result<(u64, u64), SqlError> {
    Ok((row.unsigned(0)?, row.unsigned(1)?))
}

fn stream(row: &Row) -> Result<StreamRow, SqlError> {
    let state = match row.int(4)? {
        0 => StreamState::Closed,
        1 => StreamState::Opened,
        code => {
            return Err(SqlError::UnknownCode {
                field: "stream state",
                code,
            });
        }
    };

    Ok(StreamRow {
        stream_id: row.unsigned(0)?,
        epoch: row.unsigned(1)?,
        start_offset: row.unsigned(2)?,
        end_offset: row.unsigned(3)?,
        state,
        node_id: row.optional_int32(5)?,
    })
}

fn stream_values(row: &StreamRow) -> Result<Vec<Value>, SqlError> {
    let state = match row.state {
        StreamState::Closed => 0,
        StreamState::Opened => 1,
    };

    Ok(vec![
        unsigned(row.stream_id)?,
        unsigned(row.epoch)?,
        unsigned(row.start_offset)?,
        unsigned(row.end_offset)?,
        Value::Int(state),
        row.node_id
            .map_or(Value::Null, |node_id| Value::Int(i64::from(node_id))),
    ])
}

fn node(row: &Row) -> Result<NodeRow, SqlError> {
    Ok(NodeRow {
        node_id: row.int32(0)?,
        epoch: row.unsigned(1)?,
        http_address: row.text(2)?.to_owned(),
        slots: u32::try_from(row.int(3)?).map_err(|_| SqlError::OutOfRange(3))?,
        protocol_addresses: decode_addresses(row.blob(4)?)?,
        wal: row.text(5)?.to_owned(),
        heartbeats: row.unsigned(6)?,
        fenced: row.flag(7)?,
    })
}

fn node_values(row: &NodeRow) -> Result<Vec<Value>, SqlError> {
    Ok(vec![
        Value::Int(i64::from(row.node_id)),
        unsigned(row.epoch)?,
        Value::Text(row.http_address.clone()),
        Value::Int(i64::from(row.slots)),
        Value::Blob(encode_addresses(&row.protocol_addresses)?),
        Value::Text(row.wal.clone()),
        unsigned(row.heartbeats)?,
        Value::Flag(row.fenced),
    ])
}

fn transfer(row: &Row) -> Result<PendingTransfer, SqlError> {
    Ok(PendingTransfer {
        from_node: row.int32(1)?,
        to_node: row.int32(2)?,
    })
}

fn stream_set_object(row: &Row) -> Result<StreamSetObjectRow, SqlError> {
    let (offset_ranges, range_sizes) = decode_ranges(row.blob(7)?)?;

    Ok(StreamSetObjectRow {
        node_id: row.int32(1)?,
        object: S3ObjectMetadata {
            object_id: row.unsigned(0)?,
            object_type: S3ObjectType::StreamSet,
            offset_ranges,
            object_size: row.unsigned(2)?,
            attributes: attributes(row, 3)?,
            committed_timestamp_ms: row.int(4)?,
            data_timestamp_ms: row.int(5)?,
        },
        range_sizes,
        last_write_ms: row.int(6)?,
    })
}

fn stream_set_object_values(row: &StreamSetObjectRow) -> Result<Vec<Value>, SqlError> {
    Ok(vec![
        unsigned(row.object.object_id)?,
        Value::Int(i64::from(row.node_id)),
        unsigned(row.object.object_size)?,
        Value::Int(i64::from(row.object.attributes.0)),
        Value::Int(row.object.committed_timestamp_ms),
        Value::Int(row.object.data_timestamp_ms),
        Value::Int(row.last_write_ms),
        Value::Blob(encode_ranges(&row.object.offset_ranges, &row.range_sizes)?),
    ])
}

fn stream_object(row: &Row) -> Result<StreamObjectRow, SqlError> {
    Ok(StreamObjectRow {
        object: S3ObjectMetadata {
            object_id: row.unsigned(0)?,
            object_type: S3ObjectType::Stream,
            offset_ranges: vec![StreamOffsetRange {
                stream_id: row.unsigned(1)?,
                start_offset: row.unsigned(2)?,
                end_offset: row.unsigned(3)?,
            }],
            object_size: row.unsigned(4)?,
            attributes: attributes(row, 5)?,
            committed_timestamp_ms: row.int(6)?,
            data_timestamp_ms: row.int(7)?,
        },
        last_write_ms: row.int(8)?,
    })
}

fn stream_object_values(row: &StreamObjectRow) -> Result<Vec<Value>, SqlError> {
    let [range] = row.object.offset_ranges.as_slice() else {
        return Err(SqlError::Unstorable(
            "a stream object without exactly one range",
        ));
    };

    Ok(vec![
        unsigned(row.object.object_id)?,
        unsigned(range.stream_id)?,
        unsigned(range.start_offset)?,
        unsigned(range.end_offset)?,
        unsigned(row.object.object_size)?,
        Value::Int(i64::from(row.object.attributes.0)),
        Value::Int(row.object.committed_timestamp_ms),
        Value::Int(row.object.data_timestamp_ms),
        Value::Int(row.last_write_ms),
    ])
}

fn destroyed(row: &Row) -> Result<Destroyed, SqlError> {
    let operation = match row.int(2)? {
        0 => CompactOperations::Delete,
        1 => CompactOperations::KeepData,
        2 => CompactOperations::DeepDelete,
        code => {
            return Err(SqlError::UnknownCode {
                field: "destroy operation",
                code,
            });
        }
    };

    Ok(Destroyed {
        object_id: row.unsigned(1)?,
        operation,
    })
}

fn operation_code(operation: CompactOperations) -> i64 {
    match operation {
        CompactOperations::Delete => 0,
        CompactOperations::KeepData => 1,
        CompactOperations::DeepDelete => 2,
    }
}

fn attributes(row: &Row, index: usize) -> Result<ObjectAttributes, SqlError> {
    u32::try_from(row.int(index)?)
        .map(ObjectAttributes)
        .map_err(|_| SqlError::OutOfRange(index))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current() -> StateRow {
        StateRow {
            version: 6,
            purged: 0,
            counters: Counters::default(),
            changed: [3; TABLES.len()],
        }
    }

    fn kv(count: usize) -> Changes {
        Changes {
            kv: (0..count)
                .map(|index| Change::Put(format!("key/{index}"), Bytes::from_static(b"x")))
                .collect(),
            streams: vec![Change::Remove(1), Change::Remove(2)],
            ..Changes::default()
        }
    }

    #[test]
    fn a_batch_is_a_statement_per_table_and_change_kind() {
        let statements = Statements::new(Dialect::Postgres, &[]);

        let writes = statements
            .writes(&current(), 7, Counters::default(), &kv(256))
            .unwrap();

        assert_eq!(writes.len(), 3);
        assert!(
            writes[0]
                .sql
                .starts_with("UPDATE meta_streams SET version = $1, deleted = TRUE")
        );
        assert!(writes[1].sql.starts_with("INSERT INTO meta_kv"));
        assert_eq!(writes[1].params.len(), 1 + 256 * 2);
        assert!(!writes[0].cached && !writes[1].cached && writes[2].cached);
        assert_eq!(writes[2].sql, statements.advance);
        let changed: Vec<&Value> = writes[2].params[5..].iter().collect();
        assert_eq!(changed[0], &Value::Int(7));
        assert_eq!(changed[1], &Value::Int(3));
        assert_eq!(changed[8], &Value::Int(7));
    }

    #[test]
    fn a_large_batch_stays_under_the_parameter_limit() {
        let statements = Statements::new(Dialect::Sqlite, &[]);

        let writes = statements
            .writes(&current(), 7, Counters::default(), &kv(40_000))
            .unwrap();

        assert!(
            writes
                .iter()
                .all(|write| write.params.len() <= MAX_PARAMS + 1)
        );
    }

    #[test]
    fn two_column_keys_are_removed_as_row_values() {
        let statements = Statements::new(Dialect::Postgres, &[]);
        let changes = Changes {
            epochs: vec![Change::Remove((1, 2)), Change::Remove((1, 3))],
            ..Changes::default()
        };

        let writes = statements
            .writes(&current(), 9, Counters::default(), &changes)
            .unwrap();

        assert!(
            writes[0]
                .sql
                .ends_with("WHERE (stream_id, epoch) IN (VALUES ($2, $3), ($4, $5))")
        );
    }
}
