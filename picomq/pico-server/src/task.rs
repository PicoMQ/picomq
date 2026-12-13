use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

/// A background loop that is ended between two rounds of its work, not in
/// the middle of one. A round that transfers a shard or recovers a node
/// leaves nothing half done when the node stops.
pub struct Task {
    stop: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

impl Task {
    pub(crate) fn spawn<F>(work: impl FnOnce(Stop) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (stop, stopped) = watch::channel(false);
        Self {
            stop,
            handle: tokio::spawn(work(Stop(stopped))),
        }
    }

    pub async fn stop(mut self, within: Duration) {
        self.stop.send_replace(true);
        if tokio::time::timeout(within, &mut self.handle)
            .await
            .is_err()
        {
            self.handle.abort();
        }
    }
}

pub(crate) struct Stop(watch::Receiver<bool>);

impl Stop {
    pub(crate) async fn wait(&mut self, period: Duration) -> bool {
        let stopped = tokio::time::timeout(period, self.0.wait_for(|stop| *stop)).await;
        stopped.is_err()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn a_stop_waits_for_the_round_in_progress() {
        let rounds = Arc::new(AtomicUsize::new(0));
        let task = Task::spawn({
            let rounds = rounds.clone();
            |mut stop| async move {
                while stop.wait(Duration::from_millis(1)).await {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    rounds.fetch_add(1, Ordering::SeqCst);
                }
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        task.stop(Duration::from_secs(5)).await;

        let finished = rounds.load(Ordering::SeqCst);
        assert!(finished >= 1, "the round that had started was finished");
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(rounds.load(Ordering::SeqCst), finished, "no round after");
    }

    #[tokio::test]
    async fn a_round_that_takes_too_long_is_cut_off() {
        let task = Task::spawn(|mut stop| async move {
            while stop.wait(Duration::from_millis(1)).await {
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = std::time::Instant::now();
        task.stop(Duration::from_millis(50)).await;
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
