use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_auth::{
    AuthError, Authorizer, ID_MAX_LEN, ID_MIN_LEN, TokenRecord, TokenStore, Verifier,
    scope_from_json, scope_to_json,
};
use picomq_metadata::{CatalogKey, CatalogRow, Expected, Listing, MetadataNodeHandle, TokenRow};

const EXPIRY_PAGE: usize = 1_000;
const EXPIRY_KEY: &str = "expiresAtMs";

pub struct CatalogTokenStore {
    metadata: MetadataNodeHandle,
}

impl CatalogTokenStore {
    pub fn new(metadata: MetadataNodeHandle) -> Self {
        Self { metadata }
    }

    fn map_err(err: impl std::fmt::Display) -> AuthError {
        AuthError::Store(err.to_string())
    }
}

fn validate_id(id: &str) -> Result<(), AuthError> {
    if !(ID_MIN_LEN..=ID_MAX_LEN).contains(&id.len()) {
        return Err(AuthError::Malformed);
    }
    Ok(())
}

fn token_row(record: &TokenRecord) -> TokenRow {
    let mut scope = scope_to_json(&record.scope);
    if let Some(object) = scope.as_object_mut() {
        object.remove(EXPIRY_KEY);
    }

    TokenRow {
        token_id: record.id.clone(),
        verifier: record.verifier.as_bytes().to_vec(),
        scope,
        created_at_ms: record.created_at_ms,
        issued_by: (!record.issued_by.is_empty()).then(|| record.issued_by.clone()),
        expires_at_ms: record.scope.expires_at_ms,
    }
}

fn token_record(row: &TokenRow) -> Result<TokenRecord, AuthError> {
    let verifier = row
        .verifier
        .as_slice()
        .try_into()
        .map(Verifier::from_bytes)
        .map_err(|_| AuthError::Malformed)?;
    let mut scope = scope_from_json(&row.scope)?;
    scope.expires_at_ms = row.expires_at_ms;

    Ok(TokenRecord {
        id: row.token_id.clone(),
        verifier,
        scope,
        created_at_ms: row.created_at_ms,
        issued_by: row.issued_by.clone().unwrap_or_default(),
    })
}

#[async_trait]
impl TokenStore for CatalogTokenStore {
    async fn get(&self, id: &str) -> Result<Option<TokenRecord>, AuthError> {
        self.metadata
            .lookup()
            .token(id)
            .await
            .map_err(Self::map_err)?
            .as_ref()
            .map(token_record)
            .transpose()
    }

    async fn put_if_absent(&self, record: TokenRecord) -> Result<bool, AuthError> {
        validate_id(&record.id)?;
        let row = CatalogRow::Token(token_row(&record));
        let stored = self
            .metadata
            .put(row.clone(), Expected::Absent)
            .await
            .map_err(Self::map_err)?;
        Ok(stored == Some(row))
    }

    async fn delete_if(&self, id: &str, expected: &Verifier) -> Result<bool, AuthError> {
        let Some(row) = self
            .metadata
            .lookup()
            .token(id)
            .await
            .map_err(Self::map_err)?
        else {
            return Ok(false);
        };
        if row.verifier != expected.as_bytes() {
            return Ok(false);
        }
        let removed = self
            .metadata
            .delete(
                CatalogKey::Token(id.to_owned()),
                Some(CatalogRow::Token(row)),
            )
            .await
            .map_err(Self::map_err)?;
        Ok(removed.is_some())
    }

    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TokenRecord>, AuthError> {
        self.metadata
            .lookup()
            .page(Listing::Tokens, prefix, after, limit)
            .await
            .map_err(Self::map_err)?
            .iter()
            .filter_map(|row| match row {
                CatalogRow::Token(row) => Some(token_record(row)),
                _ => None,
            })
            .collect()
    }

    async fn count(&self) -> Result<usize, AuthError> {
        let counts = self
            .metadata
            .lookup()
            .counts()
            .await
            .map_err(Self::map_err)?;
        usize::try_from(counts.tokens).map_err(Self::map_err)
    }
}

/// Token control plane: owns the store and the authorizer built over it.
pub struct TokenService {
    store: Arc<CatalogTokenStore>,
    authorizer: Arc<Authorizer>,
}

impl TokenService {
    pub fn new(metadata: MetadataNodeHandle) -> Self {
        let store = Arc::new(CatalogTokenStore::new(metadata));
        let authorizer = Arc::new(Authorizer::new(store.clone()));
        Self { store, authorizer }
    }

    pub fn authorizer(&self) -> Arc<Authorizer> {
        self.authorizer.clone()
    }

    pub fn store(&self) -> Arc<CatalogTokenStore> {
        self.store.clone()
    }

    /// One expiry pass returning the number removed. `delete_if` skips records
    /// rotated since the list.
    pub async fn remove_expired(&self, now_ms: i64) -> Result<usize, AuthError> {
        let mut removed = 0;
        let mut after = None;

        loop {
            let records = self
                .store
                .list_page("", after.as_deref(), EXPIRY_PAGE)
                .await?;
            for record in &records {
                if record.scope.is_expired(now_ms)
                    && self.store.delete_if(&record.id, &record.verifier).await?
                {
                    removed += 1;
                }
            }

            if records.len() < EXPIRY_PAGE {
                return Ok(removed);
            }
            after = records.last().map(|record| record.id.clone());
        }
    }

    /// Background expiry loop, gated on the leadership watch. Exits when the
    /// sender is dropped.
    pub fn spawn_expiry_loop(
        self: &Arc<Self>,
        mut leadership: tokio::sync::watch::Receiver<bool>,
        tick: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            while let Some(leading) = crate::leadership::tick(&mut leadership, tick).await {
                if leading && let Err(error) = service.remove_expired(picomq_common::now_ms()).await
                {
                    tracing::debug!(%error, "token expiry failed");
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use picomq_auth::{AccessToken, Scope};
    use picomq_metadata::{MemoryStore, MetadataNodeHandle, Registration};

    async fn metadata() -> MetadataNodeHandle {
        let (sink, lookup) = Arc::new(MemoryStore::new()).sink().await;
        let registration = Registration {
            node_id: Some(1),
            node_epoch: 1,
            slots: 1,
            ..Default::default()
        };
        MetadataNodeHandle::register(Arc::new(sink), lookup, registration)
            .await
            .unwrap()
    }

    fn record(id: &str) -> TokenRecord {
        let (_, verifier) = AccessToken::issue(id).unwrap();
        TokenRecord {
            id: id.into(),
            verifier,
            scope: Scope::default(),
            created_at_ms: 1,
            issued_by: String::new(),
        }
    }

    #[tokio::test]
    async fn put_get_duplicate_and_delete_if() {
        let store = CatalogTokenStore::new(metadata().await);
        let first = record("a/one");
        assert!(store.put_if_absent(first.clone()).await.unwrap());
        assert_eq!(store.get("a/one").await.unwrap().as_ref(), Some(&first));
        assert!(!store.put_if_absent(record("a/one")).await.unwrap());
        assert_eq!(store.count().await.unwrap(), 1);

        let other = record("other").verifier;
        assert!(!store.delete_if("a/one", &other).await.unwrap());
        assert!(store.get("a/one").await.unwrap().is_some());

        let verifier = first.verifier;
        assert!(store.delete_if("a/one", &verifier).await.unwrap());
        assert!(store.get("a/one").await.unwrap().is_none());
        assert!(!store.delete_if("a/one", &verifier).await.unwrap());
    }

    #[tokio::test]
    async fn list_page_is_ordered_bounded_and_resumable() {
        let store = CatalogTokenStore::new(metadata().await);
        for id in ["t/b", "t/a", "u/x", "t/c"] {
            assert!(store.put_if_absent(record(id)).await.unwrap());
        }
        let ids = |records: Vec<TokenRecord>| records.into_iter().map(|r| r.id).collect::<Vec<_>>();

        assert_eq!(
            ids(store.list_page("t/", None, 2).await.unwrap()),
            ["t/a", "t/b"]
        );
        assert_eq!(
            ids(store.list_page("t/", Some("t/b"), 2).await.unwrap()),
            ["t/c"]
        );
        assert_eq!(
            ids(store.list_page("", Some("t/c"), 5).await.unwrap()),
            ["u/x"]
        );
        assert_eq!(store.count().await.unwrap(), 4);
    }

    #[tokio::test]
    async fn a_record_keeps_its_scope_and_expiry_through_a_row() {
        let mut record = record("ops/root");
        record.scope.auto_prefix = true;
        record.scope.expires_at_ms = Some(99);
        record.issued_by = "ops/admin".into();

        let row = token_row(&record);

        assert_eq!(row.expires_at_ms, Some(99));
        assert!(row.scope.get(EXPIRY_KEY).is_none());
        assert_eq!(token_record(&row).unwrap(), record);
    }

    fn expiring_record(id: &str, expires_at_ms: i64) -> TokenRecord {
        let mut rec = record(id);
        rec.scope.expires_at_ms = Some(expires_at_ms);
        rec
    }

    #[tokio::test]
    async fn remove_expired_only_removes_expired() {
        let metadata = metadata().await;
        let store = CatalogTokenStore::new(metadata.clone());
        let service = TokenService::new(metadata);
        store
            .put_if_absent(expiring_record("dead", 10))
            .await
            .unwrap();
        store
            .put_if_absent(expiring_record("live", 1_000))
            .await
            .unwrap();
        store.put_if_absent(record("forever")).await.unwrap();

        assert_eq!(service.remove_expired(100).await.unwrap(), 1);
        assert!(store.get("dead").await.unwrap().is_none());
        assert!(store.get("live").await.unwrap().is_some());
        assert!(store.get("forever").await.unwrap().is_some());
        assert_eq!(service.remove_expired(100).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn remove_expired_walks_every_page() {
        let metadata = metadata().await;
        let store = CatalogTokenStore::new(metadata.clone());
        let service = TokenService::new(metadata);
        let total = EXPIRY_PAGE * 2 + 500;
        for n in 0..total {
            let id = format!("svc/{n:05}");
            let expires_at_ms = if n % 2 == 0 { 10 } else { 1_000 };
            store
                .put_if_absent(expiring_record(&id, expires_at_ms))
                .await
                .unwrap();
        }

        assert_eq!(service.remove_expired(100).await.unwrap(), total / 2);
        assert_eq!(store.count().await.unwrap(), total / 2);
        assert_eq!(service.remove_expired(100).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn expiry_loop_gated_on_leadership() {
        let metadata = metadata().await;
        let store = CatalogTokenStore::new(metadata.clone());
        let service = Arc::new(TokenService::new(metadata));
        store
            .put_if_absent(expiring_record("dead", 1))
            .await
            .unwrap();

        let (tx, rx) = tokio::sync::watch::channel(false);
        let handle = service.spawn_expiry_loop(rx, Duration::from_millis(2));

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(store.get("dead").await.unwrap().is_some());

        tx.send(true).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while store.get("dead").await.unwrap().is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "expiry loop never ran"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        drop(tx);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn empty_id_rejected_on_put() {
        let store = CatalogTokenStore::new(metadata().await);
        let mut rec = record("ok");
        rec.id.clear();
        assert!(matches!(
            store.put_if_absent(rec).await,
            Err(AuthError::Malformed)
        ));
    }
}
