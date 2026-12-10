use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use picomq_metadata::{Changes, Loaded, Since, Step, Store, StoreError};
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
        store.listener = Some(tokio::spawn(listen(listener, sender)));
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

    async fn load_rows(&self) -> Result<Loaded, SqlError> {
        let mut tx = self.read().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.state).await?;
        let loaded = load_in(tx.exec(), &self.statements, &current).await?;
        tx.commit().await?;
        Ok(loaded)
    }

    async fn read_version(&self) -> Result<u64, SqlError> {
        let mut conn = self.connection().await?;
        let rows = conn
            .exec()
            .rows(&self.statements.version, &[Kind::Int], &[])
            .await?;
        rows.first().ok_or(SqlError::MissingState)?.unsigned(0)
    }

    async fn read_since(&self, version: u64) -> Result<Since, SqlError> {
        let mut tx = self.read().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.state).await?;
        let since = since_in(tx.exec(), &self.statements, &current, version).await?;
        tx.commit().await?;
        Ok(since)
    }

    async fn write_commit(&self, version: u64, step: Step<'_>) -> Result<u64, SqlError> {
        let mut reloaded: Option<Loaded> = None;
        let (mut tx, current, since) = loop {
            let mut tx = self.write().await?;
            let current = read_state(tx.exec(), &self.statements, &self.statements.lock).await?;
            let from = reloaded.as_ref().map_or(version, |loaded| loaded.version);
            if from < current.purged || from > current.version {
                drop(tx);
                reloaded = Some(self.load_rows().await?);
                continue;
            }

            let delta = since_in(tx.exec(), &self.statements, &current, from).await?;
            let since = match reloaded.take() {
                Some(loaded) => Since::Reloaded(after(loaded, delta)),
                None => delta,
            };
            break (tx, current, since);
        };

        let written = step(since);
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

    async fn write_purge(&self, through: u64) -> Result<(), SqlError> {
        let mut tx = self.write().await?;
        let current = read_state(tx.exec(), &self.statements, &self.statements.lock).await?;
        let through = through.min(current.version);
        if through <= current.purged {
            tx.commit().await?;
            return Ok(());
        }

        run_all(tx.exec(), self.statements.purge(through)?).await?;
        tx.commit().await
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
    async fn load(&self) -> Result<Loaded, StoreError> {
        Ok(self.load_rows().await?)
    }

    async fn version(&self) -> Result<u64, StoreError> {
        Ok(self.read_version().await?)
    }

    async fn since(&self, version: u64) -> Result<Since, StoreError> {
        Ok(self.read_since(version).await?)
    }

    async fn commit(&self, version: u64, step: Step<'_>) -> Result<u64, StoreError> {
        Ok(self.write_commit(version, step).await?)
    }

    async fn purge(&self, through: u64) -> Result<(), StoreError> {
        Ok(self.write_purge(through).await?)
    }

    fn versions(&self) -> Option<watch::Receiver<u64>> {
        self.versions.clone()
    }
}

async fn listen(mut listener: PgListener, sender: watch::Sender<u64>) {
    loop {
        match listener.try_recv().await {
            Ok(Some(notification)) => {
                if let Ok(version) = notification.payload().parse::<u64>() {
                    sender.send_if_modified(|seen| {
                        let newer = version > *seen;
                        if newer {
                            *seen = version;
                        }
                        newer
                    });
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "metadata notification listener failed; retrying");
                tokio::time::sleep(RETRY).await;
            }
        }
    }
}

async fn read_state(
    exec: &mut dyn Exec,
    statements: &Statements,
    sql: &str,
) -> Result<StateRow, SqlError> {
    let rows = exec.rows(sql, statements.state_kinds(), &[]).await?;
    let row = rows.first().ok_or(SqlError::MissingState)?;
    state_row(row)
}

async fn query_all(
    exec: &mut dyn Exec,
    reads: Vec<Read>,
) -> Result<Vec<(Read, Vec<Row>)>, SqlError> {
    let mut results = Vec::with_capacity(reads.len());
    for read in reads {
        let rows = exec.rows(&read.sql, &read.kinds, &read.params).await?;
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
) -> Result<Loaded, SqlError> {
    let results = query_all(exec, statements.live()).await?;

    Ok(Loaded {
        version: current.version,
        counters: current.counters,
        changes: statements.changes(results)?,
    })
}

fn after(loaded: Loaded, delta: Since) -> Loaded {
    match delta {
        Since::Current => loaded,
        Since::Reloaded(full) => full,
        Since::Changed {
            version,
            counters,
            changes,
        } => {
            let mut all: Changes = loaded.changes;
            all.extend(changes);
            Loaded {
                version,
                counters,
                changes: all,
            }
        }
    }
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
        return Ok(Since::Reloaded(load_in(exec, statements, current).await?));
    }

    let results = query_all(exec, statements.since(current, version)?).await?;
    Ok(Since::Changed {
        version: current.version,
        counters: current.counters,
        changes: statements.changes(results)?,
    })
}
