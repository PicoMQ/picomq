use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::apply::apply;
use crate::changes::Changes;
use crate::command::{MetadataCommand, MetadataResult};
use crate::error::MetadataError;
use crate::keys::Keys;
use crate::local::Local;
use crate::lookup::Lookup;
use crate::sink::{CommandSink, Proposed};
use crate::state::{Counters, MetadataState};
use crate::store::{Commit, Since, Store, StoreError};

#[derive(Debug, Clone)]
pub struct DurableConfig {
    pub poll_interval: Duration,
    pub fallback_interval: Duration,
    pub max_batch: usize,
    pub queue_depth: usize,
    pub cache_bytes: u64,
}

impl Default for DurableConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(10),
            fallback_interval: Duration::from_secs(1),
            max_batch: 256,
            queue_depth: 4096,
            cache_bytes: 64 * 1024 * 1024,
        }
    }
}

struct Inner {
    store: Arc<dyn Store>,
    lookup: Arc<Lookup>,
    current: Mutex<Local>,
    nudge: Notify,
}

impl Inner {
    fn catch_up(&self, current: &mut Local, since: Since) {
        match since {
            Since::Current => {}
            Since::Changed {
                version,
                counters,
                changes,
            } => {
                self.install(current, counters, changes);
                current.version = version;
            }
            Since::Reloaded(loaded) => {
                self.lookup.cache().clear();
                *current = Local::loaded(loaded);
            }
        }
    }

    fn install(&self, current: &mut Local, counters: Counters, changes: Changes) {
        self.lookup.cache().invalidate(&changes);
        current.state.install_local(counters, changes);
    }

    async fn observe(&self, version: u64, own: Option<Commit>) {
        let mut current = self.current.lock().await;
        if version <= current.version {
            return;
        }

        match own {
            Some(own) if current.version + 1 == version => {
                self.install(&mut current, own.counters, own.changes);
                current.version = version;
            }
            _ => match self.store.since(current.version).await {
                Ok(since) => self.catch_up(&mut current, since),
                Err(error) => {
                    tracing::warn!(%error, "metadata catch-up after commit failed");
                    self.nudge.notify_one();
                    return;
                }
            },
        }
        self.publish(&current);
    }

    fn publish(&self, current: &Local) {
        if self.lookup.local().version < current.version {
            self.lookup.publish(current.clone());
        }
    }
}

type Reply = oneshot::Sender<Result<Proposed, MetadataError>>;

pub struct DurableSink {
    inner: Arc<Inner>,
    queue: mpsc::Sender<(MetadataCommand, Reply)>,
    tasks: Vec<JoinHandle<()>>,
}

impl DurableSink {
    pub async fn open(
        store: Arc<dyn Store>,
        config: DurableConfig,
    ) -> Result<(Self, Arc<Lookup>), StoreError> {
        let current = Local::loaded(store.load().await?);
        let lookup = Arc::new(Lookup::new(
            current.clone(),
            store.clone(),
            config.cache_bytes,
        ));
        let inner = Arc::new(Inner {
            store,
            lookup: lookup.clone(),
            current: Mutex::new(current),
            nudge: Notify::new(),
        });

        let (queue, requests) = mpsc::channel(config.queue_depth);
        let tasks = vec![
            tokio::spawn(tail(inner.clone(), config.clone())),
            tokio::spawn(flush(inner.clone(), requests, config.max_batch)),
        ];

        Ok((
            Self {
                inner,
                queue,
                tasks,
            },
            lookup,
        ))
    }

    pub fn spawn_purge(
        &self,
        leadership: watch::Receiver<bool>,
        interval: Duration,
    ) -> JoinHandle<()> {
        tokio::spawn(purge(self.inner.clone(), leadership, interval))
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
}

enum Wake {
    Check,
    Notified(u64),
}

async fn tail(inner: Arc<Inner>, config: DurableConfig) {
    let mut versions = inner.store.versions();
    loop {
        let wake = match versions.as_mut() {
            Some(feed) => tokio::select! {
                _ = inner.nudge.notified() => Some(Wake::Check),
                changed = feed.changed() => match changed {
                    Ok(()) => Some(Wake::Notified(*feed.borrow_and_update())),
                    Err(_) => None,
                },
                _ = tokio::time::sleep(config.fallback_interval) => Some(Wake::Check),
            },
            None => tokio::select! {
                _ = inner.nudge.notified() => Some(Wake::Check),
                _ = tokio::time::sleep(config.poll_interval) => Some(Wake::Check),
            },
        };
        let Some(wake) = wake else {
            versions = None;
            continue;
        };

        let committed = match wake {
            Wake::Notified(version) => version,
            Wake::Check => match inner.store.version().await {
                Ok(committed) => committed,
                Err(error) => {
                    tracing::warn!(%error, "metadata version read failed; retrying");
                    continue;
                }
            },
        };
        let mut current = inner.current.lock().await;
        if committed <= current.version {
            continue;
        }

        match inner.store.since(current.version).await {
            Ok(since) => {
                inner.catch_up(&mut current, since);
                inner.publish(&current);
            }
            Err(error) => tracing::warn!(%error, "metadata catch-up failed; retrying"),
        }
    }
}

async fn flush(
    inner: Arc<Inner>,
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

        commit(&inner, &commands, replies).await;
    }
}

async fn commit(inner: &Inner, commands: &[MetadataCommand], replies: Vec<Reply>) {
    let mut keys = Keys::default();
    for command in commands {
        keys.extend(command.keys());
    }

    let mut results: Vec<Result<MetadataResult, MetadataError>> = Vec::new();
    let mut own: Option<Commit> = None;
    let committed = inner
        .store
        .commit(
            &keys,
            Box::new(|loaded| {
                let mut state = MetadataState::new();
                state.install(loaded.counters, loaded.changes);
                let selected = state.clone();

                results = commands
                    .iter()
                    .map(|command| apply(&mut state, command))
                    .collect();

                let written = Commit {
                    counters: state.counters(),
                    changes: Changes::between(&selected, &state),
                };
                if !written.changes.is_empty() || written.counters != loaded.counters {
                    own = Some(written.clone());
                }
                written
            }),
        )
        .await;

    match committed {
        Ok(version) => {
            inner.observe(version, own).await;
            inner.lookup.wait(version).await;
            for (reply, result) in replies.into_iter().zip(results) {
                let _ = reply.send(result.map(|result| Proposed { version, result }));
            }
        }
        Err(error) => {
            tracing::warn!(%error, "metadata commit failed");
            for reply in replies {
                let _ = reply.send(Err(error.clone().into()));
            }
        }
    }
}

async fn purge(inner: Arc<Inner>, mut leadership: watch::Receiver<bool>, interval: Duration) {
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

        let committed = match inner.store.version().await {
            Ok(committed) => committed,
            Err(error) => {
                tracing::warn!(%error, "metadata version read failed; skipping purge");
                continue;
            }
        };
        if let Some(through) = previous.filter(|&through| through > purged) {
            match inner.store.purge(through).await {
                Ok(()) => purged = through,
                Err(error) => tracing::warn!(%error, "metadata tombstone purge failed"),
            }
        }
        previous = Some(committed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::Proposer;
    use crate::command::ShardAssignment;
    use crate::memory::MemoryStore;

    #[tokio::test]
    async fn a_reply_comes_once_the_node_holds_what_it_committed() {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let (sink, lookup) = DurableSink::open(store, DurableConfig::default())
            .await
            .unwrap();

        sink.propose(MetadataCommand::RegisterNode {
            node_id: Some(1),
            node_epoch: 1,
            http_address: String::new(),
            slots: 1,
            protocol_addresses: Default::default(),
            wal: String::new(),
            joining: false,
        })
        .await
        .unwrap();
        for shard_id in 0..20 {
            let taken = sink
                .propose(MetadataCommand::AssignShards {
                    proposer: Proposer::new(1, 1),
                    assignments: vec![ShardAssignment {
                        shard_id,
                        node_id: Some(1),
                        expected_epoch: 0,
                    }],
                })
                .await
                .unwrap();

            let local = lookup.local();
            assert!(local.version() >= taken.version);
            assert_eq!(local.shard(shard_id).node_id, Some(1));
        }
    }
}
