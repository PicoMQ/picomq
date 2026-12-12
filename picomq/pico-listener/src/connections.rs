use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// What an open connection holds in memory, about. Measured on a node with
/// 2,000 idle connections of each kind: 29 KiB for an HTTP connection that
/// has served a request, 17 KiB for a Kafka one.
pub const CONNECTION_BYTES: u64 = 32 * 1024;

const SWEEP_INTERVAL: Duration = Duration::from_secs(10);

/// The connections a node has open, held to a limit.
///
/// A connection is admitted once it has been accepted. At the limit the
/// idle connection that was used least recently is told to close, and the
/// new one waits for its permit. While it waits the listener accepts no
/// other, so the rest stay in the kernel's queue. A connection that has
/// been idle for `idle_timeout` is told to close as well.
#[derive(Debug)]
pub struct Connections {
    limit: usize,
    idle_timeout: Duration,
    permits: Arc<Semaphore>,
    idle: Mutex<Idle>,
}

/// The idle connections, the one idle for longest first.
#[derive(Debug, Default)]
struct Idle {
    next_id: u64,
    since: BTreeMap<(Instant, u64), Arc<Notify>>,
    /// Admissions that found no permit and no idle connection. The next
    /// connection to go idle is closed for one of them.
    waiting: Vec<u64>,
}

pub struct Connection {
    connections: Arc<Connections>,
    id: u64,
    close: Arc<Notify>,
    activity: Mutex<Activity>,
    _permit: OwnedSemaphorePermit,
}

/// Whether a connection has requests in flight.
///
/// | activity  | a request starts | a request ends               |
/// |-----------|------------------|------------------------------|
/// | `Idle`    | `Busy(1)`        | stays                        |
/// | `Busy(1)` | `Busy(2)`        | `Idle`, from now             |
/// | `Busy(n)` | `Busy(n + 1)`    | `Busy(n - 1)`                |
///
/// Only an idle connection is ever told to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Activity {
    Idle(Instant),
    Busy(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Start,
    End,
}

impl Activity {
    fn next(self, event: Event, now: Instant) -> Activity {
        match (self, event) {
            (Activity::Idle(_), Event::Start) => Activity::Busy(1),
            (Activity::Busy(requests), Event::Start) => Activity::Busy(requests + 1),
            (Activity::Busy(1), Event::End) => Activity::Idle(now),
            (Activity::Busy(requests), Event::End) => Activity::Busy(requests - 1),
            (Activity::Idle(since), Event::End) => Activity::Idle(since),
        }
    }
}

pub struct Busy {
    connection: Arc<Connection>,
}

impl Connections {
    pub fn new(limit: usize, idle_timeout: Duration) -> Arc<Self> {
        let limit = limit.clamp(1, Semaphore::MAX_PERMITS);
        let connections = Arc::new(Self {
            limit,
            idle_timeout,
            permits: Arc::new(Semaphore::new(limit)),
            idle: Mutex::default(),
        });

        tokio::spawn(sweep(Arc::downgrade(&connections)));
        connections
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn count(&self) -> usize {
        self.limit - self.permits.available_permits()
    }

    pub async fn admit(self: &Arc<Self>) -> Arc<Connection> {
        let permit = match self.permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let waiting = self.evict_idle();
                let permit = self
                    .permits
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("the permits are never closed");

                if let Some(waiting) = waiting {
                    let mut idle = self.idle.lock().expect("idle poisoned");
                    idle.waiting.retain(|id| *id != waiting);
                }
                permit
            }
        };

        let now = Instant::now();
        let close = Arc::new(Notify::new());
        let id = {
            let mut idle = self.idle.lock().expect("idle poisoned");
            let id = idle.next_id;
            idle.next_id += 1;
            idle.since.insert((now, id), close.clone());
            id
        };

        Arc::new(Connection {
            connections: self.clone(),
            id,
            close,
            activity: Mutex::new(Activity::Idle(now)),
            _permit: permit,
        })
    }

    /// Tells the idle connection used least recently to close. When none is
    /// idle, registers the wait and returns its id, so the next connection
    /// to go idle is closed instead.
    fn evict_idle(&self) -> Option<u64> {
        let mut idle = self.idle.lock().expect("idle poisoned");
        if let Some(entry) = idle.since.first_entry() {
            entry.remove().notify_one();
            return None;
        }

        let id = idle.next_id;
        idle.next_id += 1;
        idle.waiting.push(id);
        Some(id)
    }

    fn close_idle(&self, most: usize, before: Option<Instant>) {
        let mut idle = self.idle.lock().expect("idle poisoned");
        for _ in 0..most {
            let Some(entry) = idle.since.first_entry() else {
                return;
            };
            if before.is_some_and(|before| entry.key().0 > before) {
                return;
            }
            entry.remove().notify_one();
        }
    }
}

async fn sweep(connections: Weak<Connections>) {
    loop {
        tokio::time::sleep(SWEEP_INTERVAL).await;
        let Some(connections) = connections.upgrade() else {
            return;
        };

        if let Some(before) = Instant::now().checked_sub(connections.idle_timeout) {
            connections.close_idle(usize::MAX, Some(before));
        }
    }
}

impl Connection {
    pub fn busy(self: &Arc<Self>) -> Busy {
        self.record(Event::Start);

        Busy {
            connection: self.clone(),
        }
    }

    /// Resolves once the connection has been told to close: it was idle
    /// for too long, or its permit was needed. Never resolves for `None`,
    /// a connection on a listener without a limit.
    ///
    /// Only a connection with nothing in flight is told to close, so the
    /// protocol that acts on this cuts no request off.
    pub async fn closed(connection: Option<&Connection>) {
        match connection {
            Some(connection) => connection.close.notified().await,
            None => std::future::pending().await,
        }
    }

    // The node's idle set is touched only when the connection goes idle or
    // stops being idle, so a connection with requests one after another on
    // it takes no lock it shares with the others. Where both locks are
    // taken the order is activity, then idle.
    fn record(&self, event: Event) {
        let mut activity = self.activity.lock().expect("activity poisoned");
        let before = *activity;
        let next = before.next(event, Instant::now());
        *activity = next;

        let stays_busy = matches!((before, next), (Activity::Busy(_), Activity::Busy(_)));
        if stays_busy || before == next {
            return;
        }
        let mut idle = self.connections.idle.lock().expect("idle poisoned");
        if let Activity::Idle(since) = before {
            idle.since.remove(&(since, self.id));
        }
        if let Activity::Idle(since) = next {
            match idle.waiting.pop() {
                Some(_) => self.close.notify_one(),
                None => {
                    idle.since.insert((since, self.id), self.close.clone());
                }
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let activity = *self.activity.lock().expect("activity poisoned");
        if let Activity::Idle(since) = activity {
            let mut idle = self.connections.idle.lock().expect("idle poisoned");
            idle.since.remove(&(since, self.id));
        }
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.connection.record(Event::End);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(50);
    const LONG: Duration = Duration::from_secs(600);

    async fn told_to_close(connection: &Connection) -> bool {
        tokio::time::timeout(WAIT, Connection::closed(Some(connection)))
            .await
            .is_ok()
    }

    #[test]
    fn a_connection_is_idle_only_while_nothing_is_in_flight() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        let table = [
            (Activity::Idle(now), Event::Start, Activity::Busy(1)),
            (Activity::Idle(now), Event::End, Activity::Idle(now)),
            (Activity::Busy(1), Event::Start, Activity::Busy(2)),
            (Activity::Busy(1), Event::End, Activity::Idle(later)),
            (Activity::Busy(2), Event::Start, Activity::Busy(3)),
            (Activity::Busy(2), Event::End, Activity::Busy(1)),
        ];

        for (activity, event, next) in table {
            assert_eq!(
                activity.next(event, later),
                next,
                "{activity:?} on {event:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_full_node_closes_the_connection_idle_for_longest_to_take_another() {
        let connections = Connections::new(2, LONG);
        let first = connections.admit().await;
        let second = connections.admit().await;
        assert_eq!(connections.count(), 2);

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });

        assert!(told_to_close(&first).await);
        assert!(!told_to_close(&second).await);
        drop(first);
        let third = waiting.await.unwrap();
        assert_eq!(connections.count(), 2);
        drop((second, third));
        assert_eq!(connections.count(), 0);
    }

    #[tokio::test]
    async fn a_busy_connection_is_never_the_one_closed() {
        let connections = Connections::new(2, LONG);
        let first = connections.admit().await;
        let second = connections.admit().await;
        let request = first.busy();

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });

        assert!(told_to_close(&second).await);
        assert!(!told_to_close(&first).await);
        drop(second);
        waiting.await.unwrap();
        drop(request);
    }

    #[tokio::test]
    async fn a_full_node_with_no_idle_connection_makes_the_next_one_wait() {
        let connections = Connections::new(1, LONG);
        let only = connections.admit().await;
        let request = only.busy();

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });
        tokio::time::sleep(WAIT).await;
        assert!(!waiting.is_finished());
        assert!(!told_to_close(&only).await);

        drop(request);
        assert!(told_to_close(&only).await);
        drop(only);
        waiting.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_idle_for_too_long_is_told_to_close() {
        let connections = Connections::new(8, Duration::from_secs(60));
        let idle = connections.admit().await;
        let used = connections.admit().await;

        tokio::time::sleep(Duration::from_secs(45)).await;
        drop(used.busy());
        tokio::time::sleep(Duration::from_secs(30)).await;

        assert!(told_to_close(&idle).await);
        assert!(!told_to_close(&used).await);
    }

    #[tokio::test]
    async fn the_connection_used_last_is_closed_last() {
        let connections = Connections::new(2, LONG);
        let first = connections.admit().await;
        let second = connections.admit().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        drop(first.busy());

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });

        assert!(told_to_close(&second).await);
        assert!(!told_to_close(&first).await);
        drop(second);
        waiting.await.unwrap();
    }
}
