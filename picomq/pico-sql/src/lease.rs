use async_trait::async_trait;
use picomq_metadata::{Lease, StoreError};

use crate::cells::{Kind, Value, unsigned};
use crate::error::SqlError;
use crate::store::SqlStore;
use crate::tables::{Dialect, kind_type};

const ACQUIRE: &str = "UPDATE pico_lease SET holder = $1, epoch = epoch + 1, expires_at_ms = $2
     WHERE id = 0 AND (expires_at_ms < $3 OR holder = $1) RETURNING epoch";

const RENEW: &str = "UPDATE pico_lease SET expires_at_ms = $1
     WHERE id = 0 AND holder = $2 AND epoch = $3 AND expires_at_ms >= $4";

const RELEASE: &str =
    "UPDATE pico_lease SET expires_at_ms = 0 WHERE id = 0 AND holder = $1 AND epoch = $2";

pub(crate) fn schema(dialect: Dialect) -> Vec<String> {
    let int = kind_type(dialect, Kind::Int);

    vec![
        format!(
            "CREATE TABLE IF NOT EXISTS pico_lease (id INTEGER PRIMARY KEY, holder TEXT NOT NULL,
                 epoch {int} NOT NULL, expires_at_ms {int} NOT NULL)"
        ),
        "INSERT INTO pico_lease (id, holder, epoch, expires_at_ms) VALUES (0, '', 0, 0)
             ON CONFLICT (id) DO NOTHING"
            .to_owned(),
    ]
}

async fn acquire(
    store: &SqlStore,
    holder: &str,
    now_ms: i64,
    ttl_ms: i64,
) -> Result<Option<u64>, SqlError> {
    let mut conn = store.connection().await?;
    let rows = conn
        .exec()
        .rows(
            ACQUIRE,
            &[Kind::Int],
            &[
                Value::Text(holder.to_owned()),
                Value::Int(now_ms + ttl_ms),
                Value::Int(now_ms),
            ],
            true,
        )
        .await?;

    rows.first().map(|row| row.unsigned(0)).transpose()
}

async fn renew(
    store: &SqlStore,
    holder: &str,
    epoch: u64,
    now_ms: i64,
    ttl_ms: i64,
) -> Result<bool, SqlError> {
    let mut conn = store.connection().await?;
    let renewed = conn
        .exec()
        .run(
            RENEW,
            &[
                Value::Int(now_ms + ttl_ms),
                Value::Text(holder.to_owned()),
                unsigned(epoch)?,
                Value::Int(now_ms),
            ],
            true,
        )
        .await?;

    Ok(renewed == 1)
}

async fn release(store: &SqlStore, holder: &str, epoch: u64) -> Result<(), SqlError> {
    let mut conn = store.connection().await?;
    conn.exec()
        .run(
            RELEASE,
            &[Value::Text(holder.to_owned()), unsigned(epoch)?],
            true,
        )
        .await?;
    Ok(())
}

#[async_trait]
impl Lease for SqlStore {
    async fn acquire(
        &self,
        holder: &str,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<Option<u64>, StoreError> {
        Ok(acquire(self, holder, now_ms, ttl_ms).await?)
    }

    async fn renew(
        &self,
        holder: &str,
        epoch: u64,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<bool, StoreError> {
        Ok(renew(self, holder, epoch, now_ms, ttl_ms).await?)
    }

    async fn release(&self, holder: &str, epoch: u64) -> Result<(), StoreError> {
        Ok(release(self, holder, epoch).await?)
    }
}
