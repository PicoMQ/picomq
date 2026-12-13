use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use picomq_common::now_ms;
use tokio::sync::watch;

use crate::store::StoreError;

pub const DEFAULT_LEASE_TTL_MS: i64 = 10_000;

#[async_trait]
pub trait Lease: Send + Sync {
    async fn acquire(
        &self,
        holder: &str,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<Option<u64>, StoreError>;

    async fn renew(
        &self,
        holder: &str,
        epoch: u64,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<bool, StoreError>;

    async fn release(&self, holder: &str, epoch: u64) -> Result<(), StoreError>;
}

#[derive(Debug, Clone)]
pub struct LeaseConfig {
    pub ttl_ms: i64,
    pub check_interval: Duration,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            ttl_ms: DEFAULT_LEASE_TTL_MS,
            check_interval: Duration::from_millis(DEFAULT_LEASE_TTL_MS.unsigned_abs() / 4),
        }
    }
}

pub struct LeaseKeeper {
    leadership: watch::Receiver<bool>,
    stop: Arc<tokio::sync::Notify>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl LeaseKeeper {
    pub fn spawn(lease: Arc<dyn Lease>, holder: String, config: LeaseConfig) -> Self {
        let (tx, leadership) = watch::channel(false);
        let stop = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(keeper_task(lease, holder, config, tx, stop.clone()));
        Self {
            leadership,
            stop,
            task: Some(task),
        }
    }

    pub fn leadership(&self) -> watch::Receiver<bool> {
        self.leadership.clone()
    }

    pub async fn shutdown(mut self) {
        self.stop.notify_one();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn keeper_task(
    lease: Arc<dyn Lease>,
    holder: String,
    config: LeaseConfig,
    tx: watch::Sender<bool>,
    stop: Arc<tokio::sync::Notify>,
) {
    let mut held: Option<(u64, i64)> = None;
    loop {
        let now = now_ms();
        let attempt = match held {
            None => lease.acquire(&holder, now, config.ttl_ms).await,
            Some((epoch, renewed_at)) => {
                let left = u64::try_from(renewed_at + config.ttl_ms - now).unwrap_or(0);
                let renew = lease.renew(&holder, epoch, now, config.ttl_ms);

                match tokio::time::timeout(Duration::from_millis(left), renew).await {
                    Ok(renewed) => renewed.map(|renewed| renewed.then_some(epoch)),
                    Err(elapsed) => Err(StoreError::Unavailable(Arc::new(elapsed))),
                }
            }
        };

        match attempt {
            Ok(Some(epoch)) => {
                held = Some((epoch, now));
                tx.send_if_modified(|leader| !std::mem::replace(leader, true));
            }
            Ok(None) => {
                held = None;
                tx.send_if_modified(|leader| std::mem::replace(leader, false));
            }
            Err(error) => {
                tracing::warn!(%error, "lease store unreachable");
                if let Some((_, renewed_at)) = held
                    && now_ms() - renewed_at >= config.ttl_ms
                {
                    held = None;
                    tx.send_if_modified(|leader| std::mem::replace(leader, false));
                }
            }
        }
        tokio::select! {
            _ = stop.notified() => break,
            _ = tokio::time::sleep(config.check_interval) => {}
        }
    }
    if let Some((epoch, _)) = held {
        let _ = lease.release(&holder, epoch).await;
    }
    let _ = tx.send(false);
}
