use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::apply::apply;
use crate::changes::Changes;
use crate::command::{MetadataCommand, MetadataResult};
use crate::error::MetadataError;
use crate::sink::{CommandSink, Proposed};
use crate::state::MetadataState;
use crate::store::{Loaded, Since, Store, StoreError, Written};
use crate::view::{MetadataView, ViewPublisher};

#[derive(Debug, Clone)]
pub struct DurableConfig {
    pub poll_interval: Duration,
    pub fallback_interval: Duration,
    pub max_batch: usize,
    pub queue_depth: usize,
}

impl Default for DurableConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(10),
            fallback_interval: Duration::from_secs(1),
            max_batch: 256,
            queue_depth: 4096,
        }
    }
}

struct Current {
    state: MetadataState,
    version: u64,
}

impl Current {
    fn catch_up(&mut self, since: Since) {
        match since {
            Since::Current => {}
            Since::Changed {
                version,
                counters,
                changes,
            } => {
                self.state.install(counters, changes);
                self.version = version;
            }
            Since::Reloaded(loaded) => *self = Self::loaded(loaded),
        }
    }

    fn loaded(loaded: Loaded) -> Self {
        let mut state = MetadataState::new();
        state.install(loaded.counters, loaded.changes);

        Self {
            state,
            version: loaded.version,
        }
    }
}

struct Shared {
    store: Arc<dyn Store>,
    views: Arc<ViewPublisher>,
    current: Mutex<Current>,
    nudge: Notify,
}

impl Shared {
    fn publish(&self, current: &Current) {
        if self.views.load().version < current.version {
            self.views.publish(MetadataView {
                version: current.version,
                state: current.state.clone(),
            });
        }
    }
}

type Reply = oneshot::Sender<Result<Proposed, MetadataError>>;

pub struct DurableSink {
    shared: Arc<Shared>,
    queue: mpsc::Sender<(MetadataCommand, Reply)>,
    tasks: Vec<JoinHandle<()>>,
}

impl DurableSink {
    pub async fn open(
        store: Arc<dyn Store>,
        config: DurableConfig,
    ) -> Result<(Self, Arc<ViewPublisher>), StoreError> {
        let current = Current::loaded(store.load().await?);
        let views = Arc::new(ViewPublisher::with_view(MetadataView {
            version: current.version,
            state: current.state.clone(),
        }));
        let shared = Arc::new(Shared {
            store,
            views: views.clone(),
            current: Mutex::new(current),
            nudge: Notify::new(),
        });

        let (queue, requests) = mpsc::channel(config.queue_depth);
        let tasks = vec![
            tokio::spawn(tail(shared.clone(), config.clone())),
            tokio::spawn(flush(shared.clone(), requests, config.max_batch)),
        ];

        Ok((
            Self {
                shared,
                queue,
                tasks,
            },
            views,
        ))
    }

    pub fn spawn_purge(
        &self,
        leadership: watch::Receiver<bool>,
        interval: Duration,
    ) -> JoinHandle<()> {
        tokio::spawn(purge(self.shared.clone(), leadership, interval))
    }
}

impl Drop for DurableSink {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[async_trait]
impl CommandSink for DurableSink {
    async fn propose(&self, command: MetadataCommand) -> Result<Proposed, MetadataError> {
        let (reply, receiver) = oneshot::channel();
        self.queue
            .send((command, reply))
            .await
            .map_err(|_| MetadataError::ShutDown)?;

        receiver.await.map_err(|_| MetadataError::ShutDown)?
    }

    async fn sync(&self) -> Result<(), MetadataError> {
        let committed = self.shared.store.version().await?;
        if self.shared.views.load().version >= committed {
            return Ok(());
        }

        self.shared.nudge.notify_one();
        self.shared.views.wait_version(committed).await;
        Ok(())
    }
}

enum Wake {
    Check,
    Notified(u64),
}

async fn tail(shared: Arc<Shared>, config: DurableConfig) {
    let mut versions = shared.store.versions();
    loop {
        let wake = match versions.as_mut() {
            Some(feed) => tokio::select! {
                _ = shared.nudge.notified() => Some(Wake::Check),
                changed = feed.changed() => match changed {
                    Ok(()) => Some(Wake::Notified(*feed.borrow_and_update())),
                    Err(_) => None,
                },
                _ = tokio::time::sleep(config.fallback_interval) => Some(Wake::Check),
            },
            None => tokio::select! {
                _ = shared.nudge.notified() => Some(Wake::Check),
                _ = tokio::time::sleep(config.poll_interval) => Some(Wake::Check),
            },
        };
        let Some(wake) = wake else {
            versions = None;
            continue;
        };

        let committed = match wake {
            Wake::Notified(version) => version,
            Wake::Check => match shared.store.version().await {
                Ok(committed) => committed,
                Err(error) => {
                    tracing::warn!(%error, "metadata version read failed; retrying");
                    continue;
                }
            },
        };
        let mut current = shared.current.lock().await;
        if committed <= current.version {
            continue;
        }

        match shared.store.since(current.version).await {
            Ok(since) => {
                current.catch_up(since);
                shared.publish(&current);
            }
            Err(error) => tracing::warn!(%error, "metadata catch-up failed; retrying"),
        }
    }
}

async fn flush(
    shared: Arc<Shared>,
    mut requests: mpsc::Receiver<(MetadataCommand, Reply)>,
    max_batch: usize,
) {
    while let Some(first) = requests.recv().await {
        let mut commands = vec![first.0];
        let mut replies = vec![first.1];
        while commands.len() < max_batch {
            match requests.try_recv() {
                Ok((command, reply)) => {
                    commands.push(command);
                    replies.push(reply);
                }
                Err(_) => break,
            }
        }

        commit(&shared, &commands, replies).await;
    }
}

async fn commit(shared: &Shared, commands: &[MetadataCommand], replies: Vec<Reply>) {
    let mut current = shared.current.lock().await;
    let base = current.state.clone();
    let base_version = current.version;
    let mut results: Vec<Result<MetadataResult, MetadataError>> = Vec::new();

    let committed = shared
        .store
        .commit(
            base_version,
            Box::new(|since| {
                current.catch_up(since);

                let before = current.state.clone();
                results = commands
                    .iter()
                    .map(|command| apply(&mut current.state, command))
                    .collect();

                Written {
                    counters: current.state.counters(),
                    changes: Changes::between(&before, &current.state),
                }
            }),
        )
        .await;

    match committed {
        Ok(version) => {
            current.version = version;
            shared.publish(&current);
            for (reply, result) in replies.into_iter().zip(results) {
                let _ = reply.send(result.map(|result| Proposed { version, result }));
            }
        }
        Err(error) => {
            current.state = base;
            current.version = base_version;
            tracing::warn!(%error, "metadata commit failed");
            for reply in replies {
                let _ = reply.send(Err(error.clone().into()));
            }
        }
    }
}

async fn purge(shared: Arc<Shared>, mut leadership: watch::Receiver<bool>, interval: Duration) {
    let mut previous = None;
    let mut purged = 0;
    loop {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = leadership.changed() => {
                if changed.is_err() {
                    return;
                }
                previous = None;
                continue;
            }
        }
        if !*leadership.borrow() {
            continue;
        }

        let committed = match shared.store.version().await {
            Ok(committed) => committed,
            Err(error) => {
                tracing::warn!(%error, "metadata version read failed; skipping purge");
                continue;
            }
        };
        if let Some(through) = previous.filter(|&through| through > purged) {
            match shared.store.purge(through).await {
                Ok(()) => purged = through,
                Err(error) => tracing::warn!(%error, "metadata tombstone purge failed"),
            }
        }
        previous = Some(committed);
    }
}
