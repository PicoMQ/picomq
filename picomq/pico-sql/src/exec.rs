use async_trait::async_trait;
use sqlx::database::HasStatementCache;
use sqlx::pool::PoolConnection;
use sqlx::postgres::PgConnection;
use sqlx::query::Query;
use sqlx::sqlite::SqliteConnection;
use sqlx::{
    AssertSqlSafe, ColumnIndex, Database, Decode, Encode, Postgres, Sqlite, Transaction, Type,
};

use crate::cells::{Kind, Row, Value};
use crate::error::SqlError;

pub(crate) enum Conn {
    Sqlite(PoolConnection<Sqlite>),
    Postgres(PoolConnection<Postgres>),
}

impl Conn {
    pub(crate) fn exec(&mut self) -> &mut dyn Exec {
        match self {
            Self::Sqlite(conn) => &mut **conn,
            Self::Postgres(conn) => &mut **conn,
        }
    }
}

pub(crate) enum Tx {
    Sqlite(Transaction<'static, Sqlite>),
    Postgres(Transaction<'static, Postgres>),
}

impl Tx {
    pub(crate) fn exec(&mut self) -> &mut dyn Exec {
        match self {
            Self::Sqlite(tx) => &mut **tx,
            Self::Postgres(tx) => &mut **tx,
        }
    }

    pub(crate) async fn commit(self) -> Result<(), SqlError> {
        match self {
            Self::Sqlite(tx) => tx.commit().await?,
            Self::Postgres(tx) => tx.commit().await?,
        }
        Ok(())
    }
}

#[async_trait]
pub(crate) trait Exec: Send {
    async fn rows(
        &mut self,
        sql: &str,
        kinds: &[Kind],
        params: &[Value],
    ) -> Result<Vec<Row>, SqlError>;

    async fn run(&mut self, sql: &str, params: &[Value], cached: bool) -> Result<u64, SqlError>;
}

#[async_trait]
impl Exec for SqliteConnection {
    async fn rows(
        &mut self,
        sql: &str,
        kinds: &[Kind],
        params: &[Value],
    ) -> Result<Vec<Row>, SqlError> {
        bound(sql, params, true)
            .fetch_all(self)
            .await?
            .iter()
            .map(|row| cells(row, kinds))
            .collect()
    }

    async fn run(&mut self, sql: &str, params: &[Value], cached: bool) -> Result<u64, SqlError> {
        Ok(bound(sql, params, cached)
            .execute(self)
            .await?
            .rows_affected())
    }
}

#[async_trait]
impl Exec for PgConnection {
    async fn rows(
        &mut self,
        sql: &str,
        kinds: &[Kind],
        params: &[Value],
    ) -> Result<Vec<Row>, SqlError> {
        bound(sql, params, true)
            .fetch_all(self)
            .await?
            .iter()
            .map(|row| cells(row, kinds))
            .collect()
    }

    async fn run(&mut self, sql: &str, params: &[Value], cached: bool) -> Result<u64, SqlError> {
        Ok(bound(sql, params, cached)
            .execute(self)
            .await?
            .rows_affected())
    }
}

fn bound<'q, DB>(
    sql: &str,
    params: &[Value],
    cached: bool,
) -> Query<'q, DB, <DB as Database>::Arguments>
where
    DB: Database + HasStatementCache,
    i64: Encode<'q, DB> + Type<DB>,
    Option<i64>: Encode<'q, DB> + Type<DB>,
    bool: Encode<'q, DB> + Type<DB>,
    Vec<u8>: Encode<'q, DB> + Type<DB>,
    String: Encode<'q, DB> + Type<DB>,
{
    let mut query = sqlx::query(AssertSqlSafe(sql.to_owned())).persistent(cached);
    for param in params {
        query = match param.clone() {
            Value::Null => query.bind(None::<i64>),
            Value::Int(value) => query.bind(value),
            Value::Flag(value) => query.bind(value),
            Value::Blob(value) => query.bind(value),
            Value::Text(value) => query.bind(value),
        };
    }
    query
}

fn cells<R>(row: &R, kinds: &[Kind]) -> Result<Row, SqlError>
where
    R: sqlx::Row,
    usize: ColumnIndex<R>,
    i64: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    Option<i64>: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    bool: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    Vec<u8>: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    String: for<'r> Decode<'r, R::Database> + Type<R::Database>,
{
    let mut values = Vec::with_capacity(kinds.len());
    for (index, kind) in kinds.iter().enumerate() {
        values.push(match kind {
            Kind::Int => Value::Int(row.try_get(index)?),
            Kind::OptionalInt => match row.try_get::<Option<i64>, _>(index)? {
                Some(value) => Value::Int(value),
                None => Value::Null,
            },
            Kind::Flag => Value::Flag(row.try_get(index)?),
            Kind::Blob => Value::Blob(row.try_get(index)?),
            Kind::Text => Value::Text(row.try_get(index)?),
        });
    }
    Ok(Row::new(values))
}
