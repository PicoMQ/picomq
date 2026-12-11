use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use picomq_core::topic::{Topic, TopicId};
use picomq_metadata::store::Manifest;
use picomq_metadata::{
    CatalogRow, Change, Changes, Counts, GroupRow, Keys, Listing, ProducersRow, Since, Snapshot,
    Step, Store, StoreError, TokenRow,
};
use sqlx::postgres::{PgListener, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{PgPool, SqlitePool};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cells::{Kind, Row};
use crate::error::SqlError;
use crate::exec::{Conn, Exec, Tx};
use crate::lease;
use crate::tables::{CHANNEL, Dialect, Read, StateRow, Statements, Write, state_row};

const READ_SNAPSHOT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
const WRITE_LOCK: &str = "BEGIN IMMEDIATE";
const RETRY: Duration = Duration::from_secs(1);
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

enum Pool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

pub struct SqlStore {
    pool: Pool,
    statements: Statements,
    versions: Option<watch::Receiver<u64>>,
    listener: Option<JoinHandle<()>>,
}

impl SqlStore {
    pub async fn memory() -> Result<Self, SqlError> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(SqliteConnectOptions::new().in_memory(true))
            .await?;
        Self::sqlite_pool(pool).await
    }

    pub async fn sqlite(path: &Path) -> Result<Self, SqlError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(BUSY_TIMEOUT);
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await?;
        Self::sqlite_pool(pool).await
    }

    pub async fn postgres(url: &str) -> Result<Self, SqlError> {
        let pool = PgPoolOptions::new().max_connections(8).connect(url).await?;
        let mut store = Self::new(Pool::Postgres(pool.clone()), Dialect::Postgres);

        let mut tx = Tx::Postgres(pool.begin().await?);
        tx.exec()
            .run(
                "SELECT pg_advisory_xact_lock(x'7069636f'::int8)",
                &[],
                false,
            )
            .await?;
        store.migrate(tx).await?;

        let mut listener = PgListener::connect(url).await?;
        listener.listen(CHANNEL).await?;
        let (sender, receiver) = watch::channel(0);
        store.versions = Some(receiver);
        let version = store.statements.version.clone();
        store.listener = Some(tokio::spawn(listen(listener, pool, version, sender)));
        Ok(store)
    }

    async fn sqlite_pool(pool: SqlitePool) -> Result<Self, SqlError> {
        let store = Self::new(Pool::Sqlite(pool.clone()), Dialect::Sqlite);
        let tx = Tx::Sqlite(pool.begin_with(WRITE_LOCK).await?);
        store.migrate(tx).await?;
        Ok(store)
    }

    fn new(pool: Pool, dialect: Dialect) -> Self {
        Self {
            pool,
            statements: Statements::new(dialect, &lease::schema(dialect)),
            versions: None,
            listener: None,
        }
    }

    async fn migrate(&self, mut tx: Tx) -> Result<(), SqlError> {
        for sql in &self.statements.schema {
            tx.exec().run(sql, &[], false).await?;
        }

        tx.commit().await
    }

    pub(crate) async fn connection(&self) -> Result<Conn, SqlError> {
        Ok(match &self.pool {
            Pool::Sqlite(pool) => Conn::Sqlite(pool.acquire().await?),
            Pool::Postgres(pool) => Conn::Postgres(pool.acquire().await?),
        })
    }

    async fn read(&self) -> Result<Tx, SqlError> {
        Ok(match &self.pool {
            Pool::Sqlite(pool) => Tx::Sqlite(pool.begin().await?),
            Pool::Postgres(pool) => Tx::Postgres(pool.begin_with(READ_SNAPSHOT).await?),
        })
    }

    pub(crate) async fn write(&self) -> Result<Tx, SqlError> {
        Ok(match &self.pool {
            Pool::Sqlite(pool) => Tx::Sqlite(pool.begin_with(WRITE_LOCK).await?),
            Pool::Postgres(pool) => Tx::Postgres(pool.begin().await?),
        })
    }

    async fn read_changes(&self, read: Read) -> Result<Changes, SqlError> {
        let mut conn = self.connection().await?;
        let results = query_all(conn.exec(), vec![read]).await?;
        self.statements.changes(results)
    }

    async fn read_one(&self, read: Option<Read>) -> Result<Changes, SqlError> {
        match read {
            Some(read) => self.read_changes(read).await,
            None => Ok(Changes::default()),
        }
    }
}

impl Drop for SqlStore {
    fn drop(&mut self) {
        if let Some(listener) = &self.listener {
            listener.abort();
        }
    }
}

#[async_trait]
impl Store for SqlStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        let mut tx = self.read().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.state).await?;
        let loaded = load_in(tx.exec(), &self.statements, &current).await?;
        tx.commit().await?;
        Ok(loaded)
    }

    async fn version(&self) -> Result<u64, StoreError> {
        let mut conn = self.connection().await?;
        let rows = conn
            .exec()
            .rows(&self.statements.version, &[Kind::Int], &[], true)
            .await?;
        Ok(rows.first().ok_or(SqlError::MissingState)?.unsigned(0)?)
    }

    async fn since(&self, version: u64) -> Result<Since, StoreError> {
        let mut tx = self.read().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.state).await?;
        let since = since_in(tx.exec(), &self.statements, &current, version).await?;
        tx.commit().await?;
        Ok(since)
    }

    async fn commit(&self, keys: &Keys, step: Step<'_>) -> Result<u64, StoreError> {
        let mut tx = self.write().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.lock).await?;
        let loaded = select_in(tx.exec(), &self.statements, &current, keys).await?;

        let written = step(loaded);
        if written.changes.is_empty() && written.counters == current.counters {
            tx.commit().await?;
            return Ok(current.version);
        }

        let next = current.version + 1;
        let writes = self
            .statements
            .writes(&current, next, written.counters, &written.changes)?;
        run_all(tx.exec(), writes).await?;
        tx.commit().await?;
        Ok(next)
    }

    async fn purge(&self, through: u64) -> Result<(), StoreError> {
        let mut tx = self.write().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.lock).await?;
        let through = through.min(current.version);
        if through <= current.purged {
            tx.commit().await?;
            return Ok(());
        }

        run_all(tx.exec(), self.statements.purge(through)?).await?;
        Ok(tx.commit().await?)
    }

    fn versions(&self) -> Option<watch::Receiver<u64>> {
        self.versions.clone()
    }

    async fn select(&self, keys: &Keys) -> Result<Snapshot, StoreError> {
        let mut tx = self.read().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.state).await?;
        let loaded = select_in(tx.exec(), &self.statements, &current, keys).await?;
        tx.commit().await?;
        Ok(loaded)
    }

    async fn topic(&self, name: &str) -> Result<Option<Topic>, StoreError> {
        let changes = self.read_one(self.statements.topic(name)).await?;
        Ok(first(changes.topics))
    }

    async fn topic_by_id(&self, topic_id: TopicId) -> Result<Option<Topic>, StoreError> {
        let changes = self.read_one(self.statements.topic_by_id(topic_id)).await?;
        Ok(first(changes.topics))
    }

    async fn topic_by_stream(&self, first_stream: u64) -> Result<Option<Topic>, StoreError> {
        let read = self.statements.topic_by_stream(first_stream)?;
        Ok(first(self.read_one(read).await?.topics))
    }

    async fn group(&self, name: &str) -> Result<Option<GroupRow>, StoreError> {
        let changes = self.read_one(self.statements.group(name)).await?;
        Ok(first(changes.groups))
    }

    async fn group_by_stream(&self, stream_id: u64) -> Result<Option<GroupRow>, StoreError> {
        let read = self.statements.group_by_stream(stream_id)?;
        Ok(first(self.read_one(read).await?.groups))
    }

    async fn token(&self, token_id: &str) -> Result<Option<TokenRow>, StoreError> {
        let changes = self.read_one(self.statements.token(token_id)).await?;
        Ok(first(changes.tokens))
    }

    async fn manifest(&self, shard_ids: &[u64]) -> Result<Vec<Manifest>, StoreError> {
        let reads = self
            .statements
            .manifest(shard_ids)
            .map_err(StoreError::from)?;
        let mut tx = self.read().await?;
        let results = query_all(tx.exec(), reads).await?;
        tx.commit().await?;
        let changes = self.statements.changes(results)?;

        let mut manifests: HashMap<u64, Manifest> = HashMap::new();
        for ((shard_id, _), row) in changes.objects.into_iter().filter_map(Change::put) {
            manifests.entry(shard_id).or_default().objects.push(row);
        }
        for ((shard_id, stream_id), offset) in changes.trims.into_iter().filter_map(Change::put) {
            manifests
                .entry(shard_id)
                .or_default()
                .trims
                .push((stream_id, offset));
        }
        let manifests = shard_ids
            .iter()
            .map(|shard_id| manifests.get(shard_id).cloned().unwrap_or_default());
        Ok(manifests.collect())
    }

    async fn producers(&self, stream_id: u64) -> Result<Option<ProducersRow>, StoreError> {
        let read = self.statements.producers(stream_id)?;
        let changes = self.read_changes(read).await?;
        let mut rows = changes.producers.into_iter().filter_map(Change::put);

        Ok(rows.next().map(|(_, row)| row))
    }

    async fn page(
        &self,
        listing: Listing,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CatalogRow>, StoreError> {
        let read = self.statements.page(listing, prefix, after, limit)?;
        let changes = self.read_changes(read).await?;

        let rows = match listing {
            Listing::Topics => changes
                .topics
                .into_iter()
                .filter_map(Change::put)
                .map(|(_, topic)| CatalogRow::Topic(topic))
                .collect(),
            Listing::Groups => changes
                .groups
                .into_iter()
                .filter_map(Change::put)
                .map(|(_, row)| CatalogRow::Group(row))
                .collect(),
            Listing::Tokens => changes
                .tokens
                .into_iter()
                .filter_map(Change::put)
                .map(|(_, row)| CatalogRow::Token(row))
                .collect(),
        };
        Ok(rows)
    }

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StoreError> {
        let mut conn = self.connection().await?;
        let reads = self.statements.removed(before_ms, limit);
        let changes = self
            .statements
            .changes(query_all(conn.exec(), reads).await?)?;

        let dropped = changes
            .destroyed
            .into_iter()
            .filter_map(Change::put)
            .map(|(_, destroyed)| destroyed.object_id);
        let unused = changes
            .prepared
            .into_iter()
            .filter_map(Change::put)
            .map(|(object_id, _)| object_id);
        Ok(dropped.chain(unused).take(limit).collect())
    }

    async fn counts(&self) -> Result<Counts, StoreError> {
        let (sql, kinds) = self.statements.counts();
        let mut conn = self.connection().await?;
        let rows = conn.exec().rows(&sql, &kinds, &[], true).await?;
        let row = rows.first().ok_or(SqlError::MissingState)?;

        Ok(Counts {
            shards: row.unsigned(0)?,
            objects: row.unsigned(1)?,
            bytes: row.unsigned(2)?,
            prepared: row.unsigned(3)?,
            destroyed: row.unsigned(4)?,
            oldest_destroyed: row.optional_unsigned(5)?,
            topics: row.unsigned(6)?,
            tokens: row.unsigned(7)?,
        })
    }
}

async fn listen(
    mut listener: PgListener,
    pool: PgPool,
    version: String,
    sender: watch::Sender<u64>,
) {
    loop {
        let notified = match listener.try_recv().await {
            Ok(Some(notification)) => notification.payload().parse::<u64>().ok(),
            Ok(None) => committed(&pool, &version).await,
            Err(error) => {
                tracing::warn!(%error, "metadata notification listener failed; retrying");
                tokio::time::sleep(RETRY).await;
                committed(&pool, &version).await
            }
        };

        if let Some(version) = notified {
            sender.send_if_modified(|seen| {
                let newer = version > *seen;
                if newer {
                    *seen = version;
                }
                newer
            });
        }
    }
}

async fn committed(pool: &PgPool, sql: &str) -> Option<u64> {
    let mut conn = Conn::Postgres(pool.acquire().await.ok()?);
    let rows = conn.exec().rows(sql, &[Kind::Int], &[], true).await.ok()?;
    rows.first()?.unsigned(0).ok()
}

async fn read_state(
    exec: &mut dyn Exec,
    statements: &Statements,
    sql: &str,
) -> Result<StateRow, SqlError> {
    let rows = exec.rows(sql, statements.state_kinds(), &[], true).await?;
    let row = rows.first().ok_or(SqlError::MissingState)?;
    state_row(row)
}

async fn query_all(
    exec: &mut dyn Exec,
    reads: Vec<Read>,
) -> Result<Vec<(Read, Vec<Row>)>, SqlError> {
    let mut results = Vec::with_capacity(reads.len());
    for read in reads {
        let rows = exec
            .rows(&read.sql, &read.kinds, &read.params, read.cached)
            .await?;
        results.push((read, rows));
    }
    Ok(results)
}

async fn run_all(exec: &mut dyn Exec, writes: Vec<Write>) -> Result<(), SqlError> {
    for write in writes {
        exec.run(&write.sql, &write.params, write.cached).await?;
    }
    Ok(())
}

async fn load_in(
    exec: &mut dyn Exec,
    statements: &Statements,
    current: &StateRow,
) -> Result<Snapshot, SqlError> {
    let changes = statements.changes(query_all(exec, statements.local()).await?)?;
    Ok(Snapshot {
        version: current.version,
        counters: current.counters,
        changes,
    })
}

async fn select_in(
    exec: &mut dyn Exec,
    statements: &Statements,
    current: &StateRow,
    keys: &Keys,
) -> Result<Snapshot, SqlError> {
    let changes = statements.changes(query_all(exec, statements.selected(keys)?).await?)?;
    Ok(Snapshot {
        version: current.version,
        counters: current.counters,
        changes,
    })
}

async fn since_in(
    exec: &mut dyn Exec,
    statements: &Statements,
    current: &StateRow,
    version: u64,
) -> Result<Since, SqlError> {
    if version == current.version {
        return Ok(Since::Current);
    }
    if version < current.purged || version > current.version {
        let loaded = load_in(exec, statements, current).await?;
        return Ok(Since::Reloaded(loaded));
    }

    let reads = statements.since(current, version)?;
    let changes = statements.changes(query_all(exec, reads).await?)?;
    Ok(Since::Changed {
        version: current.version,
        counters: current.counters,
        changes,
    })
}

fn first<K, V>(changes: Vec<Change<K, V>>) -> Option<V> {
    changes
        .into_iter()
        .find_map(Change::put)
        .map(|(_, value)| value)
}
