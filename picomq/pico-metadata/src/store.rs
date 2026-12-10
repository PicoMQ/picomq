use std::error::Error;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;

use crate::changes::Changes;
use crate::state::Counters;

#[derive(Debug, Clone, thiserror::Error)]
pub enum StoreError {
    #[error("metadata store is unavailable: {0}")]
    Unavailable(Arc<dyn Error + Send + Sync>),
    #[error("metadata store data is invalid: {0}")]
    Corrupt(Arc<dyn Error + Send + Sync>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Loaded {
    pub version: u64,
    pub counters: Counters,
    pub changes: Changes,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Since {
    Current,
    Changed {
        version: u64,
        counters: Counters,
        changes: Changes,
    },
    Reloaded(Loaded),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Written {
    pub counters: Counters,
    pub changes: Changes,
}

pub type Step<'a> = Box<dyn FnOnce(Since) -> Written + Send + 'a>;

#[async_trait]
pub trait Store: Send + Sync {
    async fn load(&self) -> Result<Loaded, StoreError>;

    async fn version(&self) -> Result<u64, StoreError>;

    async fn since(&self, version: u64) -> Result<Since, StoreError>;

    async fn commit(&self, version: u64, step: Step<'_>) -> Result<u64, StoreError>;

    async fn purge(&self, through: u64) -> Result<(), StoreError>;

    fn versions(&self) -> Option<watch::Receiver<u64>>;
}
