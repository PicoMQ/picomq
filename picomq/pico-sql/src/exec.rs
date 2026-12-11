use async_trait::async_trait;
use sqlx::database::HasStatementCache;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgConnection};
use sqlx::query::Query;
use sqlx::sqlite::SqliteConnection;
use sqlx::types::Json;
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
        cached: bool,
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
        cached: bool,
    ) -> Result<Vec<Row>, SqlError> {
        bound(sql, params, cached)?
            .fetch_all(self)
            .await?
            .iter()
            .map(|row| cells(row, kinds))
            .collect()
    }

    async fn run(&mut self, sql: &str, params: &[Value], cached: bool) -> Result<u64, SqlError> {
        Ok(bound(sql, params, cached)?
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
        cached: bool,
    ) -> Result<Vec<Row>, SqlError> {
        bound_postgres(sql, params, cached)?
            .fetch_all(self)
            .await?
            .iter()
            .map(|row| cells(row, kinds))
            .collect()
    }

    async fn run(&mut self, sql: &str, params: &[Value], cached: bool) -> Result<u64, SqlError> {
        Ok(bound_postgres(sql, params, cached)?
            .execute(self)
            .await?
            .rows_affected())
    }
}

fn bound<'q, DB>(
    sql: &str,
    params: &[Value],
    cached: bool,
) -> Result<Query<'q, DB, <DB as Database>::Arguments>, SqlError>
where
    DB: Database + HasStatementCache,
    i64: Encode<'q, DB> + Type<DB>,
    Option<i64>: Encode<'q, DB> + Type<DB>,
    Option<String>: Encode<'q, DB> + Type<DB>,
    Json<serde_json::Value>: Encode<'q, DB> + Type<DB>,
    bool: Encode<'q, DB> + Type<DB>,
    Vec<u8>: Encode<'q, DB> + Type<DB>,
    String: Encode<'q, DB> + Type<DB>,
{
    let mut query = sqlx::query(AssertSqlSafe(sql.to_owned())).persistent(cached);
    for param in params {
        query = scalar(query, param.clone())?;
    }
    Ok(query)
}

fn bound_postgres<'q>(
    sql: &str,
    params: &[Value],
    cached: bool,
) -> Result<Query<'q, Postgres, PgArguments>, SqlError> {
    let mut query = sqlx::query(AssertSqlSafe(sql.to_owned())).persistent(cached);
    for param in params {
        query = match param.clone() {
            Value::Array(kind, values) => array(query, kind, values)?,
            value => scalar(query, value)?,
        };
    }
    Ok(query)
}

fn scalar<'q, DB>(
    query: Query<'q, DB, <DB as Database>::Arguments>,
    value: Value,
) -> Result<Query<'q, DB, <DB as Database>::Arguments>, SqlError>
where
    DB: Database,
    i64: Encode<'q, DB> + Type<DB>,
    Option<i64>: Encode<'q, DB> + Type<DB>,
    Option<String>: Encode<'q, DB> + Type<DB>,
    Json<serde_json::Value>: Encode<'q, DB> + Type<DB>,
    bool: Encode<'q, DB> + Type<DB>,
    Vec<u8>: Encode<'q, DB> + Type<DB>,
    String: Encode<'q, DB> + Type<DB>,
{
    Ok(match value {
        Value::Null(Kind::OptionalText) => query.bind(None::<String>),
        Value::Null(_) => query.bind(None::<i64>),
        Value::Json(value) => query.bind(Json(value)),
        Value::Int(value) => query.bind(value),
        Value::Flag(value) => query.bind(value),
        Value::Blob(value) => query.bind(value),
        Value::Text(value) => query.bind(value),
        Value::Array(..) => return Err(SqlError::Invalid("array parameter")),
    })
}

fn array<'q>(
    query: Query<'q, Postgres, PgArguments>,
    kind: Kind,
    values: Vec<Value>,
) -> Result<Query<'q, Postgres, PgArguments>, SqlError> {
    let invalid = || SqlError::Invalid("array element");
    let items = values.into_iter();

    Ok(match kind {
        Kind::Int => query.bind(
            items
                .map(|value| match value {
                    Value::Int(value) => Ok(value),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<i64>, _>>()?,
        ),
        Kind::OptionalInt => query.bind(
            items
                .map(|value| match value {
                    Value::Int(value) => Ok(Some(value)),
                    Value::Null(_) => Ok(None),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<Option<i64>>, _>>()?,
        ),
        Kind::Flag => query.bind(
            items
                .map(|value| match value {
                    Value::Flag(value) => Ok(value),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<bool>, _>>()?,
        ),
        Kind::Blob => query.bind(
            items
                .map(|value| match value {
                    Value::Blob(value) => Ok(value),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<Vec<u8>>, _>>()?,
        ),
        Kind::Text => query.bind(
            items
                .map(|value| match value {
                    Value::Text(value) => Ok(value),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<String>, _>>()?,
        ),
        Kind::OptionalText => query.bind(
            items
                .map(|value| match value {
                    Value::Text(value) => Ok(Some(value)),
                    Value::Null(_) => Ok(None),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<Option<String>>, _>>()?,
        ),
        Kind::Json => query.bind(
            items
                .map(|value| match value {
                    Value::Json(value) => Ok(Json(value)),
                    _ => Err(invalid()),
                })
                .collect::<Result<Vec<Json<serde_json::Value>>, _>>()?,
        ),
    })
}

fn cells<R>(row: &R, kinds: &[Kind]) -> Result<Row, SqlError>
where
    R: sqlx::Row,
    usize: ColumnIndex<R>,
    i64: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    Option<i64>: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    Option<String>: for<'r> Decode<'r, R::Database> + Type<R::Database>,
    Json<serde_json::Value>: for<'r> Decode<'r, R::Database> + Type<R::Database>,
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
                None => Value::Null(Kind::OptionalInt),
            },
            Kind::OptionalText => match row.try_get::<Option<String>, _>(index)? {
                Some(value) => Value::Text(value),
                None => Value::Null(Kind::OptionalText),
            },
            Kind::Json => Value::Json(row.try_get::<Json<serde_json::Value>, _>(index)?.0),
            Kind::Flag => Value::Flag(row.try_get(index)?),
            Kind::Blob => Value::Blob(row.try_get(index)?),
            Kind::Text => Value::Text(row.try_get(index)?),
        });
    }
    Ok(Row::new(values))
}
