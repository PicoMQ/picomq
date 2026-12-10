use std::sync::Arc;

use picomq_metadata::StoreError;
use sqlx::error::ErrorKind;

#[derive(Debug, thiserror::Error)]
pub enum SqlError {
    #[error("sql: {0}")]
    Sql(#[from] sqlx::Error),
    #[error("meta_state has no row")]
    MissingState,
    #[error("column {0} is missing or has the wrong type")]
    Column(usize),
    #[error("column {0} is out of range")]
    OutOfRange(usize),
    #[error("{field} code {code} is unknown")]
    UnknownCode { field: &'static str, code: i64 },
    #[error("{0} is truncated")]
    Truncated(&'static str),
    #[error("{0} is not utf-8")]
    NotUtf8(&'static str),
    #[error("{0} cannot be stored")]
    Unstorable(&'static str),
}

impl SqlError {
    fn is_transient(&self) -> bool {
        match self {
            SqlError::Sql(error) => match error {
                sqlx::Error::Io(_)
                | sqlx::Error::Tls(_)
                | sqlx::Error::Protocol(_)
                | sqlx::Error::PoolTimedOut
                | sqlx::Error::PoolClosed
                | sqlx::Error::WorkerCrashed
                | sqlx::Error::BeginFailed => true,
                sqlx::Error::Database(database) => database.kind() == ErrorKind::Other,
                _ => false,
            },
            _ => false,
        }
    }
}

impl From<SqlError> for StoreError {
    fn from(error: SqlError) -> Self {
        if error.is_transient() {
            StoreError::Unavailable(Arc::new(error))
        } else {
            StoreError::Corrupt(Arc::new(error))
        }
    }
}
