use std::collections::{BTreeMap, BTreeSet};

use picomq_core::topic::{ClosedBy, Retention, Topic, TopicId, TopicName, TopicState};
use picomq_metadata::table::Read::Local;
use picomq_metadata::{
    CatalogKey, Change, Changes, Counters, Destroyed, GroupRow, Keys, Listing, Membership, NodeRow,
    ObjectRow, ProducersRow, ShardRow, Table, TokenRow,
};
use s3stream::ObjectAttributes;

use crate::blobs::{decode_addresses, encode_addresses};
use crate::cells::{Kind, Row, Value, optional_int, optional_text, optional_unsigned, unsigned};
use crate::error::SqlError;

const COUNTERS: usize = 7;

const JOINING: i64 = 0;
const ACTIVE: i64 = 1;
const FENCED: i64 = 2;

pub(crate) const CHANNEL: &str = "pico_version";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
    Sqlite,
    Postgres,
}

impl Dialect {
    /// sqlx-sqlite statement cost grows faster than linearly with bind
    /// parameters, so SQLite runs many small statements.
    fn statement_params(self) -> usize {
        match self {
            Dialect::Sqlite => 100,
            Dialect::Postgres => 30_000,
        }
    }
}

struct Schema {
    name: Table,
    table: &'static str,
    changed: &'static str,
    keys: usize,
    columns: &'static [(&'static str, Kind)],
    unique: &'static [&'static str],
    indexes: &'static [&'static str],
    checks: &'static [&'static str],
}

const TABLES: [Schema; 10] = [
    Schema {
        name: Table::Shards,
        table: "pico_shards",
        changed: "shards_changed",
        keys: 1,
        columns: &[
            ("shard_id", Kind::Int),
            ("node_id", Kind::OptionalInt),
            ("epoch", Kind::Int),
        ],
        unique: &[],
        indexes: &["node_id"],
        checks: &[],
    },
    Schema {
        name: Table::Nodes,
        table: "pico_nodes",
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
            ("membership", Kind::Int),
        ],
        unique: &[],
        indexes: &[],
        checks: &[],
    },
    Schema {
        name: Table::Prepared,
        table: "pico_prepared",
        changed: "prepared_changed",
        keys: 1,
        columns: &[("object_id", Kind::Int), ("deadline_ms", Kind::Int)],
        unique: &[],
        indexes: &["deadline_ms"],
        checks: &[],
    },
    Schema {
        name: Table::Objects,
        table: "pico_objects",
        changed: "objects_changed",
        keys: 2,
        columns: &[
            ("shard_id", Kind::Int),
            ("object_id", Kind::Int),
            ("size", Kind::Int),
            ("bucket_id", Kind::Int),
            ("first_seq", Kind::Int),
            ("last_seq", Kind::Int),
            ("oldest_ms", Kind::Int),
            ("newest_ms", Kind::Int),
            ("lowest_stream", Kind::Int),
            ("highest_stream", Kind::Int),
        ],
        unique: &[],
        indexes: &[],
        checks: &["last_seq >= first_seq"],
    },
    Schema {
        name: Table::Trims,
        table: "pico_trims",
        changed: "trims_changed",
        keys: 2,
        columns: &[
            ("shard_id", Kind::Int),
            ("stream_id", Kind::Int),
            ("start_offset", Kind::Int),
        ],
        unique: &[],
        indexes: &[],
        checks: &[],
    },
    Schema {
        name: Table::Destroyed,
        table: "pico_destroyed",
        changed: "destroyed_changed",
        keys: 1,
        columns: &[
            ("seq", Kind::Int),
            ("object_id", Kind::Int),
            ("at_ms", Kind::Int),
        ],
        unique: &[],
        indexes: &["object_id", "at_ms"],
        checks: &[],
    },
    Schema {
        name: Table::Topics,
        table: "pico_topics",
        changed: "topics_changed",
        keys: 1,
        columns: &[
            ("name", Kind::Text),
            ("topic_id", Kind::Blob),
            ("spelling", Kind::Text),
            ("partitions", Kind::Int),
            ("content_type", Kind::Text),
            ("ttl_seconds", Kind::OptionalInt),
            ("expires_at_ms", Kind::OptionalInt),
            ("deadline_ms", Kind::OptionalInt),
            ("closed", Kind::Flag),
            ("closed_by_producer", Kind::OptionalText),
            ("closed_by_epoch", Kind::OptionalInt),
            ("closed_by_seq", Kind::OptionalInt),
            ("retention_ms", Kind::OptionalInt),
            ("retention_bytes", Kind::OptionalInt),
            ("creator", Kind::OptionalInt),
            ("first_stream", Kind::Int),
            ("shards", Kind::Json),
        ],
        unique: &["topic_id", "first_stream"],
        indexes: &[],
        checks: &[],
    },
    Schema {
        name: Table::Groups,
        table: "pico_groups",
        changed: "groups_changed",
        keys: 1,
        columns: &[
            ("name", Kind::Text),
            ("stream_id", Kind::Int),
            ("shard_id", Kind::Int),
        ],
        unique: &["stream_id"],
        indexes: &[],
        checks: &[],
    },
    Schema {
        name: Table::Tokens,
        table: "pico_tokens",
        changed: "tokens_changed",
        keys: 1,
        columns: &[
            ("token_id", Kind::Text),
            ("verifier", Kind::Blob),
            ("scope", Kind::Json),
            ("created_at_ms", Kind::Int),
            ("issued_by", Kind::OptionalText),
            ("expires_at_ms", Kind::OptionalInt),
        ],
        unique: &[],
        indexes: &[],
        checks: &[],
    },
    Schema {
        name: Table::Producers,
        table: "pico_producers",
        changed: "producers_changed",
        keys: 1,
        columns: &[
            ("stream_id", Kind::Int),
            ("end_offset", Kind::Int),
            ("checkpoint", Kind::Blob),
        ],
        unique: &[],
        indexes: &[],
        checks: &[],
    },
];

pub(crate) struct StateRow {
    pub(crate) version: u64,
    pub(crate) purged: u64,
    pub(crate) counters: Counters,
    changed: [u64; TABLES.len()],
}

pub(crate) struct Read {
    name: Table,
    pub(crate) sql: String,
    pub(crate) kinds: Vec<Kind>,
    pub(crate) params: Vec<Value>,
    pub(crate) cached: bool,
}

pub(crate) struct Write {
    pub(crate) sql: String,
    pub(crate) params: Vec<Value>,
    pub(crate) cached: bool,
}

pub(crate) struct Statements {
    dialect: Dialect,
    params: usize,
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
            "CREATE TABLE IF NOT EXISTS pico_meta (id INTEGER PRIMARY KEY, version {int} NOT NULL,
                 purged {int} NOT NULL, next_log {int} NOT NULL,
                 next_object_id {int} NOT NULL, next_producer_id {int} NOT NULL,
                 next_destroyed_seq {int} NOT NULL, shards {int} NOT NULL,
                 last_node_epoch {int} NOT NULL, next_node_id {int} NOT NULL, {})",
            changed.join(", ")
        )];
        schema.push(
            "INSERT INTO pico_meta (id, version, purged, next_log, next_object_id,
                 next_producer_id, next_destroyed_seq, shards, last_node_epoch, next_node_id)
             VALUES (0, 0, 0, 0, 0, 0, 0, 0, 0, 0) ON CONFLICT (id) DO NOTHING"
                .to_owned(),
        );
        for table in &TABLES {
            schema.extend(create(dialect, table));
        }
        schema.extend(lease.iter().cloned());

        let columns: Vec<&str> = TABLES.iter().map(|table| table.changed).collect();
        let state = format!(
            "SELECT version, purged, next_log, next_object_id, next_producer_id,
                 next_destroyed_seq, shards, last_node_epoch, next_node_id, {}
             FROM pico_meta WHERE id = 0",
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
            "UPDATE pico_meta SET version = $1, next_log = $2, next_object_id = $3,
                 next_producer_id = $4, next_destroyed_seq = $5, shards = $6,
                 last_node_epoch = $7, next_node_id = $8, {} WHERE id = 0",
            changed.join(", ")
        );
        let advance = match dialect {
            Dialect::Postgres => format!(
                "WITH advanced AS ({update} RETURNING version)
                 SELECT pg_notify('{CHANNEL}', version::text) FROM advanced WHERE ${}",
                2 + COUNTERS + TABLES.len()
            ),
            Dialect::Sqlite => update,
        };

        Self {
            dialect,
            params: dialect.statement_params(),
            schema,
            state,
            lock,
            version: "SELECT version FROM pico_meta WHERE id = 0".to_owned(),
            advance,
            state_kinds: vec![Kind::Int; 2 + COUNTERS + TABLES.len()],
        }
    }

    pub(crate) fn state_kinds(&self) -> &[Kind] {
        &self.state_kinds
    }

    pub(crate) fn since(&self, current: &StateRow, version: u64) -> Result<Vec<Read>, SqlError> {
        let at = unsigned(version)?;

        Ok(TABLES
            .iter()
            .zip(current.changed)
            .filter(|(table, changed)| *changed > version && table.name.notified())
            .map(|(table, _)| Read {
                cached: true,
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

    pub(crate) fn local(&self) -> Vec<Read> {
        Table::ALL
            .into_iter()
            .filter(|table| table.read() == Local)
            .map(|table| self.live(table, "", Vec::new()))
            .collect()
    }

    pub(crate) fn manifest(&self, shard_ids: &[u64]) -> Result<Vec<Read>, SqlError> {
        let shard_ids: BTreeSet<u64> = shard_ids.iter().copied().collect();
        let mut reads = self.by_ids(Table::Objects, "shard_id", &shard_ids)?;
        reads.extend(self.by_ids(Table::Trims, "shard_id", &shard_ids)?);
        Ok(reads)
    }

    pub(crate) fn producers(&self, stream_id: u64) -> Result<Read, SqlError> {
        Ok(self.live(
            Table::Producers,
            " AND stream_id = $1",
            vec![unsigned(stream_id)?],
        ))
    }

    pub(crate) fn removed(&self, before_ms: i64, limit: usize) -> Vec<Read> {
        let params = vec![Value::Int(before_ms), limit_value(limit)];
        vec![
            self.live(
                Table::Destroyed,
                " AND at_ms <= $1 ORDER BY seq LIMIT $2",
                params.clone(),
            ),
            self.live(
                Table::Prepared,
                " AND deadline_ms <= $1 ORDER BY deadline_ms, object_id LIMIT $2",
                params,
            ),
        ]
    }

    fn live(&self, name: Table, condition: &str, params: Vec<Value>) -> Read {
        let table = table(name);
        Read {
            cached: true,
            name,
            sql: format!(
                "SELECT {}, deleted FROM {} WHERE NOT deleted{condition}",
                names(table).join(", "),
                table.table
            ),
            kinds: kinds(table),
            params,
        }
    }

    pub(crate) fn selected(&self, keys: &Keys) -> Result<Vec<Read>, SqlError> {
        let mut reads = vec![self.live(Table::Nodes, "", Vec::new())];

        reads.extend(self.by_ids(Table::Shards, "shard_id", &keys.shards)?);
        reads.extend(self.by_pairs(Table::Objects, &["shard_id", "object_id"], &keys.objects)?);
        reads.extend(self.by_pairs(Table::Trims, &["shard_id", "stream_id"], &keys.trims)?);
        reads.extend(self.by_ids(Table::Prepared, "object_id", &keys.prepared)?);
        reads.extend(self.by_ids(Table::Destroyed, "object_id", &keys.destroyed)?);
        for (name, tuples) in catalog_keys(&keys.catalog)? {
            let key_columns = &names(table(name))[..table(name).keys];
            reads.extend(self.select_in(name, key_columns, tuples));
        }
        for (first, end) in &keys.producers {
            reads.push(self.live(
                Table::Producers,
                " AND stream_id >= $1 AND stream_id < $2",
                vec![unsigned(*first)?, unsigned(*end)?],
            ));
        }
        Ok(reads)
    }

    fn by_pairs(
        &self,
        name: Table,
        columns: &[&str],
        pairs: &BTreeSet<(u64, u64)>,
    ) -> Result<Vec<Read>, SqlError> {
        let tuples = pairs
            .iter()
            .map(|(first, second)| Ok(vec![unsigned(*first)?, unsigned(*second)?]))
            .collect::<Result<Vec<_>, SqlError>>()?;
        Ok(self.select_in(name, columns, tuples))
    }

    fn by_ids(
        &self,
        name: Table,
        column: &str,
        ids: &BTreeSet<u64>,
    ) -> Result<Vec<Read>, SqlError> {
        let tuples = ids
            .iter()
            .map(|id| Ok(vec![unsigned(*id)?]))
            .collect::<Result<Vec<_>, SqlError>>()?;
        Ok(self.select_in(name, &[column], tuples))
    }

    fn select_in(&self, name: Table, columns: &[&str], tuples: Tuples) -> Vec<Read> {
        let table = table(name);
        if let (Dialect::Postgres, Some(keys)) = (self.dialect, column_kinds(table, columns))
            && !tuples.is_empty()
        {
            return vec![select_any(name, table, columns, &keys, tuples)];
        }

        let target = match columns {
            [column] => (*column).to_owned(),
            _ => format!("({})", columns.join(", ")),
        };

        tuples
            .chunks(self.params / columns.len())
            .map(|chunk| {
                let mut params = Vec::with_capacity(chunk.len() * columns.len());
                let mut set = Vec::with_capacity(chunk.len());
                for tuple in chunk {
                    let mut slots = Vec::with_capacity(tuple.len());
                    for value in tuple {
                        params.push(value.clone());
                        slots.push(format!("${}", params.len()));
                    }
                    set.push(match columns.len() {
                        1 => slots.join(", "),
                        _ => format!("({})", slots.join(", ")),
                    });
                }

                let set = match columns.len() {
                    1 => set.join(", "),
                    _ => format!("VALUES {}", set.join(", ")),
                };
                Read {
                    cached: chunk.len() == 1,
                    name,
                    sql: format!(
                        "SELECT {}, deleted FROM {} WHERE NOT deleted AND {target} IN ({set})",
                        names(table).join(", "),
                        table.table
                    ),
                    kinds: kinds(table),
                    params,
                }
            })
            .collect()
    }

    pub(crate) fn topic(&self, name: &str) -> Option<Read> {
        self.one(Table::Topics, "name", Value::Text(name.to_owned()))
    }

    pub(crate) fn topic_by_id(&self, topic_id: TopicId) -> Option<Read> {
        self.one(Table::Topics, "topic_id", Value::Blob(topic_id.0.to_vec()))
    }

    pub(crate) fn topic_by_stream(&self, first_stream: u64) -> Result<Option<Read>, SqlError> {
        Ok(self.one(Table::Topics, "first_stream", unsigned(first_stream)?))
    }

    pub(crate) fn group(&self, name: &str) -> Option<Read> {
        self.one(Table::Groups, "name", Value::Text(name.to_owned()))
    }

    pub(crate) fn group_by_stream(&self, stream_id: u64) -> Result<Option<Read>, SqlError> {
        Ok(self.one(Table::Groups, "stream_id", unsigned(stream_id)?))
    }

    pub(crate) fn token(&self, token_id: &str) -> Option<Read> {
        self.one(Table::Tokens, "token_id", Value::Text(token_id.to_owned()))
    }

    fn one(&self, name: Table, column: &str, value: Value) -> Option<Read> {
        self.select_in(name, &[column], vec![vec![value]]).pop()
    }

    pub(crate) fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Read, SqlError> {
        let name = match listing {
            Listing::Topics => Table::Topics,
            Listing::Groups => Table::Groups,
            Listing::Tokens => Table::Tokens,
        };
        let table = table(name);
        let key = names(table)[0];

        let mut params = Vec::new();
        let mut conditions = vec!["NOT deleted".to_owned()];
        match after {
            Some(after) if after >= prefix => {
                params.push(Value::Text(after.to_owned()));
                conditions.push(format!("{key} > ${}", params.len()));
            }
            _ => {
                params.push(Value::Text(prefix.to_owned()));
                conditions.push(format!("{key} >= ${}", params.len()));
            }
        }
        if let Some(end) = prefix_end(prefix) {
            params.push(Value::Text(end));
            conditions.push(format!("{key} < ${}", params.len()));
        }
        params.push(limit_value(limit));

        Ok(Read {
            cached: true,
            name,
            sql: format!(
                "SELECT {}, deleted FROM {} WHERE {} ORDER BY {key} LIMIT ${}",
                names(table).join(", "),
                table.table,
                conditions.join(" AND "),
                params.len()
            ),
            kinds: kinds(table),
            params,
        })
    }

    pub(crate) fn counts(&self) -> (String, Vec<Kind>) {
        let live = |table: &str| format!("(SELECT COUNT(*) FROM {table} WHERE NOT deleted)");
        let sql = format!(
            "SELECT {}, {}, (SELECT CAST(COALESCE(SUM(size), 0) AS BIGINT) FROM pico_objects
                             WHERE NOT deleted),
                 {}, {}, (SELECT MIN(seq) FROM pico_destroyed WHERE NOT deleted), {}, {}",
            live("pico_shards"),
            live("pico_objects"),
            live("pico_prepared"),
            live("pico_destroyed"),
            live("pico_topics"),
            live("pico_tokens"),
        );
        let mut kinds = vec![Kind::Int; 8];
        kinds[5] = Kind::OptionalInt;
        (sql, kinds)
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
            sql: "UPDATE pico_meta SET purged = $1 WHERE id = 0".to_owned(),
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
                Table::Shards => changes.shards.extend(decode(&rows, columns, key, shard)?),
                Table::Nodes => changes
                    .nodes
                    .extend(decode(&rows, columns, node_key, node)?),
                Table::Prepared => changes
                    .prepared
                    .extend(decode(&rows, columns, key, |row| row.int(1))?),
                Table::Objects => changes
                    .objects
                    .extend(decode(&rows, columns, pair_key, object)?),
                Table::Trims => changes
                    .trims
                    .extend(decode(&rows, columns, pair_key, |row| row.unsigned(2))?),
                Table::Destroyed => changes
                    .destroyed
                    .extend(decode(&rows, columns, key, destroyed)?),
                Table::Topics => changes
                    .topics
                    .extend(decode(&rows, columns, text_key, topic)?),
                Table::Groups => changes
                    .groups
                    .extend(decode(&rows, columns, text_key, group)?),
                Table::Tokens => changes
                    .tokens
                    .extend(decode(&rows, columns, text_key, token)?),
                Table::Producers => changes
                    .producers
                    .extend(decode(&rows, columns, key, producers)?),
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
        let mut notify = false;

        for (index, table) in TABLES.iter().enumerate() {
            let (puts, removes) = split_table(table.name, changes)?;
            if puts.is_empty() && removes.is_empty() {
                continue;
            }

            notify |= table.name.notified();
            changed[index] = version;
            match self.dialect {
                Dialect::Postgres => {
                    if !removes.is_empty() {
                        writes.push(unnest_removes(table, &at, removes));
                    }
                    if !puts.is_empty() {
                        writes.push(unnest_puts(table, &at, puts));
                    }
                }
                Dialect::Sqlite => {
                    writes.extend(self.removes(table, &at, removes));
                    writes.extend(self.puts(table, &at, puts));
                }
            }
        }

        let mut params = vec![
            at,
            unsigned(counters.next_log)?,
            unsigned(counters.next_object_id)?,
            unsigned(counters.next_producer_id)?,
            unsigned(counters.next_destroyed_seq)?,
            unsigned(counters.shards)?,
            unsigned(counters.last_node_epoch)?,
            Value::Int(i64::from(counters.next_node_id)),
        ];
        for version in changed {
            params.push(unsigned(version)?);
        }
        if let Dialect::Postgres = self.dialect {
            params.push(Value::Flag(notify));
        }

        writes.push(Write {
            sql: self.advance.clone(),
            params,
            cached: true,
        });
        Ok(writes)
    }

    fn puts(&self, table: &Schema, at: &Value, rows: Vec<Vec<Value>>) -> Vec<Write> {
        let names = names(table);
        let updates: Vec<String> = names[table.keys..]
            .iter()
            .map(|name| format!("{name} = excluded.{name}"))
            .chain([
                "version = excluded.version".to_owned(),
                "deleted = FALSE".to_owned(),
            ])
            .collect();

        rows.chunks(self.params / names.len())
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

    fn removes(&self, table: &Schema, at: &Value, keys: Vec<Vec<Value>>) -> Vec<Write> {
        let names = names(table);
        let target = match table.keys {
            1 => names[0].to_owned(),
            _ => format!("({})", names[..table.keys].join(", ")),
        };

        let marked = table.name.notified();
        keys.chunks(self.params / table.keys)
            .map(|chunk| {
                let mut params = match marked {
                    true => vec![at.clone()],
                    false => Vec::new(),
                };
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
                let sql = match marked {
                    true => format!(
                        "UPDATE {} SET {} WHERE {target} IN ({set})",
                        table.table, REMOVAL
                    ),
                    false => format!("DELETE FROM {} WHERE {target} IN ({set})", table.table),
                };
                Write {
                    sql,
                    params,
                    cached: false,
                }
            })
            .collect()
    }
}

fn column_kinds(table: &Schema, columns: &[&str]) -> Option<Vec<Kind>> {
    columns
        .iter()
        .map(|column| {
            table
                .columns
                .iter()
                .find(|(name, _)| name == column)
                .map(|(_, kind)| *kind)
        })
        .collect()
}

fn select_any(
    name: Table,
    table: &Schema,
    columns: &[&str],
    keys: &[Kind],
    tuples: Tuples,
) -> Read {
    let mut params = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());
    for (index, kind) in keys.iter().enumerate() {
        let column = tuples.iter().map(|tuple| tuple[index].clone()).collect();
        params.push(Value::Array(*kind, column));
        arrays.push(format!("${}::{}", params.len(), array_type(*kind)));
    }

    let filter = match columns {
        [column] => format!("{column} = ANY({})", arrays[0]),
        _ => format!(
            "({}) IN (SELECT * FROM UNNEST({}))",
            columns.join(", "),
            arrays.join(", ")
        ),
    };
    Read {
        cached: true,
        name,
        sql: format!(
            "SELECT {}, deleted FROM {} WHERE NOT deleted AND {filter}",
            names(table).join(", "),
            table.table
        ),
        kinds: kinds(table),
        params,
    }
}

fn unnest_puts(table: &Schema, at: &Value, rows: Vec<Vec<Value>>) -> Write {
    let names = names(table);
    let mut params = vec![at.clone()];
    let mut arrays = Vec::with_capacity(names.len());
    for (index, (_, kind)) in table.columns.iter().enumerate() {
        let column = rows.iter().map(|row| row[index].clone()).collect();
        params.push(Value::Array(*kind, column));
        arrays.push(format!("${}::{}", params.len(), array_type(*kind)));
    }
    let updates: Vec<String> = names[table.keys..]
        .iter()
        .map(|name| format!("{name} = excluded.{name}"))
        .chain([
            "version = excluded.version".to_owned(),
            "deleted = FALSE".to_owned(),
        ])
        .collect();

    Write {
        sql: format!(
            "INSERT INTO {} ({}, version, deleted)
             SELECT u.*, $1::BIGINT, FALSE FROM UNNEST({}) AS u
             ON CONFLICT ({}) DO UPDATE SET {}",
            table.table,
            names.join(", "),
            arrays.join(", "),
            names[..table.keys].join(", "),
            updates.join(", ")
        ),
        params,
        cached: true,
    }
}

/// Removes rows. A table nodes are told of keeps a marked row until the
/// purge, so a node that reads changes sees the removal. The others lose
/// the row at once.
fn unnest_removes(table: &Schema, at: &Value, keys: Vec<Vec<Value>>) -> Write {
    let names = names(table);
    let marked = table.name.notified();
    let mut params = match marked {
        true => vec![at.clone()],
        false => Vec::new(),
    };
    let mut arrays = Vec::with_capacity(table.keys);
    for (index, (_, kind)) in table.columns[..table.keys].iter().enumerate() {
        let column = keys.iter().map(|key| key[index].clone()).collect();
        params.push(Value::Array(*kind, column));
        arrays.push(format!("${}::{}", params.len(), array_type(*kind)));
    }

    let keys = &names[..table.keys];
    let matches: Vec<String> = keys
        .iter()
        .map(|name| format!("{}.{name} = u.{name}", table.table))
        .collect();
    let sql = match (table.keys, marked) {
        (1, true) => format!(
            "UPDATE {} SET {} WHERE {} = ANY({})",
            table.table, REMOVAL, names[0], arrays[0]
        ),
        (1, false) => format!(
            "DELETE FROM {} WHERE {} = ANY({})",
            table.table, names[0], arrays[0]
        ),
        (_, true) => format!(
            "UPDATE {} SET {}
             FROM UNNEST({}) AS u({}) WHERE {}",
            table.table,
            REMOVAL,
            arrays.join(", "),
            keys.join(", "),
            matches.join(" AND ")
        ),
        (_, false) => format!(
            "DELETE FROM {}
             USING UNNEST({}) AS u({}) WHERE {}",
            table.table,
            arrays.join(", "),
            keys.join(", "),
            matches.join(" AND ")
        ),
    };

    Write {
        sql,
        params,
        cached: true,
    }
}

const REMOVAL: &str = "version = $1, deleted = TRUE";

fn array_type(kind: Kind) -> &'static str {
    match kind {
        Kind::Int | Kind::OptionalInt => "BIGINT[]",
        Kind::Flag => "BOOLEAN[]",
        Kind::Blob => "BYTEA[]",
        Kind::Text | Kind::OptionalText => "TEXT[]",
        Kind::Json => "JSONB[]",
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
            next_log: row.unsigned(2)?,
            next_object_id: row.unsigned(3)?,
            next_producer_id: row.unsigned(4)?,
            next_destroyed_seq: row.unsigned(5)?,
            shards: row.unsigned(6)?,
            last_node_epoch: row.unsigned(7)?,
            next_node_id: row.int32(8)?,
        },
        changed,
    })
}

pub(crate) fn kind_type(dialect: Dialect, kind: Kind) -> &'static str {
    match (dialect, kind) {
        (Dialect::Postgres, Kind::Int | Kind::OptionalInt) => "BIGINT",
        (Dialect::Postgres, Kind::Flag) => "BOOLEAN",
        (Dialect::Postgres, Kind::Blob) => "BYTEA",
        (Dialect::Postgres, Kind::Json) => "JSONB",
        (Dialect::Sqlite, Kind::Int | Kind::OptionalInt | Kind::Flag) => "INTEGER",
        (Dialect::Sqlite, Kind::Blob) => "BLOB",
        (Dialect::Sqlite, Kind::Json) => "TEXT",
        (Dialect::Postgres, Kind::Text | Kind::OptionalText) => "TEXT COLLATE \"C\"",
        (Dialect::Sqlite, Kind::Text | Kind::OptionalText) => "TEXT",
    }
}

fn create(dialect: Dialect, table: &Schema) -> Vec<String> {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|(name, kind)| match kind {
            Kind::OptionalInt | Kind::OptionalText => {
                format!("{name} {}", kind_type(dialect, *kind))
            }
            _ => format!("{name} {} NOT NULL", kind_type(dialect, *kind)),
        })
        .collect();

    let checks: String = table
        .checks
        .iter()
        .map(|check| format!(", CHECK ({check})"))
        .collect();

    let mut statements = vec![
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, version {} NOT NULL, deleted {} NOT NULL,
                 PRIMARY KEY ({}){checks})",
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
    ];
    for column in table.unique {
        statements.push(format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS {0}_{1} ON {0} ({1}) WHERE NOT deleted",
            table.table, column
        ));
    }
    for column in table.indexes {
        statements.push(format!(
            "CREATE INDEX IF NOT EXISTS {0}_{1} ON {0} ({1})",
            table.table, column
        ));
    }
    statements
}

fn limit_value(limit: usize) -> Value {
    Value::Int(i64::try_from(limit).unwrap_or(i64::MAX))
}

fn prefix_end(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
        if let Some(next) = next {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn table(name: Table) -> &'static Schema {
    TABLES
        .iter()
        .find(|table| table.name == name)
        .expect("every table name has a table")
}

fn catalog_keys(keys: &BTreeSet<CatalogKey>) -> Result<Vec<(Table, Tuples)>, SqlError> {
    let mut grouped: Vec<(Table, Tuples)> = Vec::new();
    for key in keys {
        let (name, tuple) = match key {
            CatalogKey::Topic(name) => (Table::Topics, vec![Value::Text(name.clone())]),
            CatalogKey::Group(name) => (Table::Groups, vec![Value::Text(name.clone())]),
            CatalogKey::Token(id) => (Table::Tokens, vec![Value::Text(id.clone())]),
        };

        match grouped.iter_mut().find(|(grouped, _)| *grouped == name) {
            Some((_, tuples)) => tuples.push(tuple),
            None => grouped.push((name, vec![tuple])),
        }
    }
    Ok(grouped)
}

fn names(table: &Schema) -> Vec<&'static str> {
    table.columns.iter().map(|(name, _)| *name).collect()
}

fn kinds(table: &Schema) -> Vec<Kind> {
    let mut kinds: Vec<Kind> = table.columns.iter().map(|(_, kind)| *kind).collect();
    kinds.push(Kind::Flag);
    kinds
}

type Tuples = Vec<Vec<Value>>;

type Split = (Tuples, Tuples);

fn split_table(name: Table, changes: &Changes) -> Result<Split, SqlError> {
    match name {
        Table::Shards => split(
            &changes.shards,
            |id| Ok(vec![unsigned(*id)?]),
            |_, row| {
                Ok(vec![
                    unsigned(row.shard_id)?,
                    optional_int(row.node_id.map(i64::from)),
                    unsigned(row.epoch)?,
                ])
            },
        ),
        Table::Nodes => split(
            &changes.nodes,
            |id| Ok(vec![Value::Int(i64::from(*id))]),
            |_, row| node_values(row),
        ),
        Table::Prepared => split(
            &changes.prepared,
            |id| Ok(vec![unsigned(*id)?]),
            |id, deadline| Ok(vec![unsigned(*id)?, Value::Int(*deadline)]),
        ),
        Table::Objects => split(&changes.objects, pair_values, |_, row| object_values(row)),
        Table::Trims => split(&changes.trims, pair_values, |key, offset| {
            let mut values = pair_values(key)?;
            values.push(unsigned(*offset)?);
            Ok(values)
        }),
        Table::Destroyed => split(
            &changes.destroyed,
            |seq| Ok(vec![unsigned(*seq)?]),
            |seq, destroyed| {
                Ok(vec![
                    unsigned(*seq)?,
                    unsigned(destroyed.object_id)?,
                    Value::Int(destroyed.at_ms),
                ])
            },
        ),
        Table::Topics => split(
            &changes.topics,
            |name| Ok(vec![Value::Text(name.clone())]),
            |_, topic| topic_values(topic),
        ),
        Table::Groups => split(
            &changes.groups,
            |name| Ok(vec![Value::Text(name.clone())]),
            |name, row| {
                Ok(vec![
                    Value::Text(name.clone()),
                    unsigned(row.stream_id)?,
                    unsigned(row.shard_id)?,
                ])
            },
        ),
        Table::Tokens => split(
            &changes.tokens,
            |token_id| Ok(vec![Value::Text(token_id.clone())]),
            |_, row| {
                Ok(vec![
                    Value::Text(row.token_id.clone()),
                    Value::Blob(row.verifier.clone()),
                    Value::Json(row.scope.clone()),
                    Value::Int(row.created_at_ms),
                    optional_text(row.issued_by.as_deref()),
                    optional_int(row.expires_at_ms),
                ])
            },
        ),
        Table::Producers => split(
            &changes.producers,
            |stream_id| Ok(vec![unsigned(*stream_id)?]),
            |stream_id, row| {
                Ok(vec![
                    unsigned(*stream_id)?,
                    unsigned(row.end)?,
                    Value::Blob(row.checkpoint.clone()),
                ])
            },
        ),
    }
}

fn text_key(row: &Row) -> Result<String, SqlError> {
    Ok(row.text(0)?.to_owned())
}

fn group(row: &Row) -> Result<GroupRow, SqlError> {
    Ok(GroupRow {
        name: row.text(0)?.to_owned(),
        stream_id: row.unsigned(1)?,
        shard_id: row.unsigned(2)?,
    })
}

fn topic_id(row: &Row, index: usize) -> Result<TopicId, SqlError> {
    let bytes: [u8; 16] = row
        .blob(index)?
        .try_into()
        .map_err(|_| SqlError::OutOfRange(index))?;
    Ok(TopicId(bytes))
}

fn topic(row: &Row) -> Result<Topic, SqlError> {
    let closed_by = row
        .optional_text(9)?
        .map(|producer_id| {
            Ok::<_, SqlError>(ClosedBy {
                producer_id: producer_id.to_owned(),
                epoch: row.optional_unsigned(10)?.ok_or(SqlError::Column(10))?,
                seq: row.optional_unsigned(11)?.ok_or(SqlError::Column(11))?,
            })
        })
        .transpose()?;

    Ok(Topic {
        id: topic_id(row, 1)?,
        name: TopicName::parse(row.text(2)?).map_err(|_| SqlError::Invalid("topic name"))?,
        partitions: u32::try_from(row.int(3)?).map_err(|_| SqlError::OutOfRange(3))?,
        content_type: row.text(4)?.to_owned(),
        ttl_seconds: row.optional_unsigned(5)?,
        expires_at_ms: row.optional_int(6)?,
        deadline_ms: row.optional_int(7)?,
        closed: row.flag(8)?,
        closed_by,
        retention: Retention {
            ms: row.optional_unsigned(12)?,
            bytes: row.optional_unsigned(13)?,
        },
        state: match row.optional_int32(14)? {
            Some(node_id) => TopicState::Creating { node_id },
            None => TopicState::Ready,
        },
        first_stream: row.unsigned(15)?,
        shards: shards(row.json(16)?).ok_or(SqlError::Invalid("partition shards"))?,
    })
}

/// A topic's chosen shards are kept as `[[partition, shard], ...]`.
fn shards(json: &serde_json::Value) -> Option<BTreeMap<u32, u64>> {
    let pairs = json.as_array()?.iter().map(|pair| {
        let partition = u32::try_from(pair.get(0)?.as_u64()?).ok()?;
        Some((partition, pair.get(1)?.as_u64()?))
    });
    pairs.collect()
}

fn topic_values(topic: &Topic) -> Result<Vec<Value>, SqlError> {
    let closed_by = topic.closed_by.as_ref();

    let mut values = vec![
        Value::Text(topic.name.canonical().to_owned()),
        Value::Blob(topic.id.0.to_vec()),
        Value::Text(topic.name.spelling().to_owned()),
        Value::Int(i64::from(topic.partitions)),
        Value::Text(topic.content_type.clone()),
        optional_unsigned(topic.ttl_seconds)?,
        optional_int(topic.expires_at_ms),
        optional_int(topic.deadline_ms),
        Value::Flag(topic.closed),
        optional_text(closed_by.map(|by| by.producer_id.as_str())),
        optional_unsigned(closed_by.map(|by| by.epoch))?,
        optional_unsigned(closed_by.map(|by| by.seq))?,
        optional_unsigned(topic.retention.ms)?,
        optional_unsigned(topic.retention.bytes)?,
    ];
    let shards: Vec<[u64; 2]> = topic
        .shards
        .iter()
        .map(|(partition, shard_id)| [u64::from(*partition), *shard_id])
        .collect();
    values.extend([
        optional_int(match topic.state {
            TopicState::Creating { node_id } => Some(i64::from(node_id)),
            TopicState::Ready => None,
        }),
        unsigned(topic.first_stream)?,
        Value::Json(serde_json::json!(shards)),
    ]);
    Ok(values)
}

fn token(row: &Row) -> Result<TokenRow, SqlError> {
    Ok(TokenRow {
        token_id: row.text(0)?.to_owned(),
        verifier: row.blob(1)?.to_vec(),
        scope: row.json(2)?.clone(),
        created_at_ms: row.int(3)?,
        issued_by: row.optional_text(4)?.map(str::to_owned),
        expires_at_ms: row.optional_int(5)?,
    })
}

fn producers(row: &Row) -> Result<ProducersRow, SqlError> {
    Ok(ProducersRow {
        end: row.unsigned(1)?,
        checkpoint: row.blob(2)?.to_vec(),
    })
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

fn pair_key(row: &Row) -> Result<(u64, u64), SqlError> {
    Ok((row.unsigned(0)?, row.unsigned(1)?))
}

fn pair_values(key: &(u64, u64)) -> Result<Vec<Value>, SqlError> {
    Ok(vec![unsigned(key.0)?, unsigned(key.1)?])
}

fn shard(row: &Row) -> Result<ShardRow, SqlError> {
    Ok(ShardRow {
        shard_id: row.unsigned(0)?,
        node_id: row.optional_int32(1)?,
        epoch: row.unsigned(2)?,
    })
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
        membership: match row.int(7)? {
            JOINING => Membership::Joining,
            ACTIVE => Membership::Active,
            FENCED => Membership::Fenced,
            _ => return Err(SqlError::OutOfRange(7)),
        },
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
        Value::Int(match row.membership {
            Membership::Joining => JOINING,
            Membership::Active => ACTIVE,
            Membership::Fenced => FENCED,
        }),
    ])
}

fn object(row: &Row) -> Result<ObjectRow, SqlError> {
    let bucket_id = i16::try_from(row.int(3)?).map_err(|_| SqlError::OutOfRange(3))?;

    Ok(ObjectRow {
        shard_id: row.unsigned(0)?,
        object_id: row.unsigned(1)?,
        size: row.unsigned(2)?,
        attributes: ObjectAttributes::new(bucket_id),
        first: row.unsigned(4)?,
        last: row.unsigned(5)?,
        oldest_ms: row.int(6)?,
        newest_ms: row.int(7)?,
        lowest_stream: row.unsigned(8)?,
        highest_stream: row.unsigned(9)?,
    })
}

fn object_values(row: &ObjectRow) -> Result<Vec<Value>, SqlError> {
    Ok(vec![
        unsigned(row.shard_id)?,
        unsigned(row.object_id)?,
        unsigned(row.size)?,
        Value::Int(i64::from(row.attributes.bucket_id())),
        unsigned(row.first)?,
        unsigned(row.last)?,
        Value::Int(row.oldest_ms),
        Value::Int(row.newest_ms),
        unsigned(row.lowest_stream)?,
        unsigned(row.highest_stream)?,
    ])
}

fn destroyed(row: &Row) -> Result<Destroyed, SqlError> {
    Ok(Destroyed {
        object_id: row.unsigned(1)?,
        at_ms: row.int(2)?,
    })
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

    fn groups(count: u64) -> Changes {
        Changes {
            groups: (0..count)
                .map(|index| {
                    let name = format!("group-{index}");
                    let row = GroupRow {
                        name: name.clone(),
                        stream_id: index,
                        shard_id: 0,
                    };
                    Change::Put(name, row)
                })
                .collect(),
            shards: vec![Change::Remove(1), Change::Remove(2)],
            ..Changes::default()
        }
    }

    #[test]
    fn a_batch_is_a_statement_per_table_and_change_kind() {
        let statements = Statements::new(Dialect::Postgres, &[]);

        let writes = statements
            .writes(&current(), 7, Counters::default(), &groups(256))
            .unwrap();

        assert_eq!(writes.len(), 3);
        assert!(
            writes[0]
                .sql
                .starts_with("UPDATE pico_shards SET version = $1, deleted = TRUE")
        );
        assert!(writes[1].sql.starts_with("INSERT INTO pico_groups"));
        assert_eq!(writes[1].params.len(), 4);
        assert!(
            matches!(&writes[1].params[1], Value::Array(Kind::Text, names) if names.len() == 256)
        );
        assert!(writes.iter().all(|write| write.cached));
        assert_eq!(writes[2].sql, statements.advance);
        let changed: Vec<&Value> = writes[2].params[1 + COUNTERS..].iter().collect();
        assert_eq!(changed[0], &Value::Int(7));
        assert_eq!(changed[1], &Value::Int(3));
        assert_eq!(changed[7], &Value::Int(7));
    }

    #[test]
    fn a_large_batch_stays_under_the_parameter_limit() {
        let statements = Statements::new(Dialect::Sqlite, &[]);

        let writes = statements
            .writes(&current(), 7, Counters::default(), &groups(40_000))
            .unwrap();

        assert!(
            writes
                .iter()
                .all(|write| write.params.len() <= Dialect::Sqlite.statement_params() + 1)
        );
    }

    #[test]
    fn a_keyed_read_on_postgres_is_one_cached_statement() {
        let statements = Statements::new(Dialect::Postgres, &[]);
        let ids: BTreeSet<u64> = (0..40_000).collect();

        let reads = statements.by_ids(Table::Shards, "shard_id", &ids).unwrap();

        assert_eq!(reads.len(), 1);
        assert!(reads[0].cached);
        assert!(reads[0].sql.ends_with("shard_id = ANY($1::BIGINT[])"));
        assert_eq!(reads[0].params.len(), 1);
    }

    #[test]
    fn two_column_keys_are_removed_as_row_values() {
        let changes = Changes {
            trims: vec![Change::Remove((1, 2)), Change::Remove((1, 3))],
            ..Changes::default()
        };
        let removes = |dialect| {
            Statements::new(dialect, &[])
                .writes(&current(), 9, Counters::default(), &changes)
                .unwrap()
                .remove(0)
        };

        let sqlite = removes(Dialect::Sqlite);
        let postgres = removes(Dialect::Postgres);

        assert!(
            sqlite
                .sql
                .ends_with("WHERE (shard_id, stream_id) IN (VALUES ($1, $2), ($3, $4))")
        );
        assert!(postgres.sql.ends_with(
            "WHERE pico_trims.shard_id = u.shard_id AND pico_trims.stream_id = u.stream_id"
        ));
        assert_eq!(postgres.params.len(), 2);
    }

    #[test]
    fn rows_no_node_is_told_of_are_deleted_and_the_others_marked() {
        let changes = Changes {
            trims: vec![Change::Remove((1, 2))],
            shards: vec![Change::Remove(4)],
            ..Changes::default()
        };

        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            let writes = Statements::new(dialect, &[])
                .writes(&current(), 9, Counters::default(), &changes)
                .unwrap();
            let removal = |table: &str| {
                writes
                    .iter()
                    .find(|write| write.sql.contains(table))
                    .map(|write| write.sql.clone())
                    .unwrap()
            };

            assert!(removal("pico_trims").starts_with("DELETE FROM pico_trims"));
            assert!(removal("pico_shards").starts_with("UPDATE pico_shards SET version"));
        }
    }
}
