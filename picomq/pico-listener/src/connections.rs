use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

/// What an open connection holds in memory, about. Measured on a node with
/// 2,000 idle connections of each kind: 29 KiB for an HTTP connection that
/// has served a request, 17 KiB for a Kafka one.
pub const CONNECTION_BYTES: u64 = 32 * 1024;

/// How long a connection that was told to close may take to end. The
/// protocol that serves it closes the socket when this has passed, whatever
/// the peer does.
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a transfer may make no progress, in or out, before its
/// connection is closed. What the transfer holds, memory and a place, is
/// held until then.
pub const STALL_TIMEOUT: Duration = Duration::from_secs(30);

const SWEEP_INTERVAL: Duration = Duration::from_secs(10);

/// The connections a node has open, held to a limit.
///
/// A connection is admitted once it has been accepted. At the limit the
/// admission waits for a place, and while it waits the listener accepts no
/// other, so the rest stay in the kernel's queue. For each admission that
/// waits, one idle connection is told to close, the one used least
/// recently first. A connection that has been idle for `idle_timeout` is
/// told to close as well.
#[derive(Debug)]
pub struct Connections {
    limit: usize,
    idle_timeout: Duration,
    open: Mutex<Open>,
    // The admissions that wait for a place. Written only with `open`
    // locked, and read without it by a connection that goes idle, so a
    // request takes no lock it shares with other connections.
    waiting: AtomicUsize,
    places: Semaphore,
}

/// The open connections. `count` includes a place that a closed connection
/// handed to a waiting admission, so it is never above the limit.
#[derive(Debug, Default)]
struct Open {
    next_id: u64,
    count: usize,
    closing: usize,
    activity: HashMap<u64, watch::Sender<Activity>>,
}

pub struct Connection {
    connections: Arc<Connections>,
    id: u64,
    activity: watch::Sender<Activity>,
}

/// What a connection is doing.
///
/// | activity  | a request starts | a request ends   | told to close |
/// |-----------|------------------|------------------|---------------|
/// | `Idle`    | `Busy(1)`        | stays            | `Closing`     |
/// | `Busy(1)` | `Busy(2)`        | `Idle`, from now | stays         |
/// | `Busy(n)` | `Busy(n + 1)`    | `Busy(n - 1)`    | stays         |
/// | `Closing` | stays            | stays            | stays         |
///
/// Only an idle connection is told to close, and `Closing` is final: the
/// connection ends within `CLOSE_TIMEOUT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Activity {
    Idle(Instant),
    Busy(usize),
    Closing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Start,
    End,
    Close,
}

impl Activity {
    fn next(self, event: Event, now: Instant) -> Activity {
        match (self, event) {
            (Activity::Idle(_), Event::Start) => Activity::Busy(1),
            (Activity::Busy(requests), Event::Start) => Activity::Busy(requests + 1),
            (Activity::Busy(1), Event::End) => Activity::Idle(now),
            (Activity::Busy(requests), Event::End) => Activity::Busy(requests - 1),
            (Activity::Idle(since), Event::End) => Activity::Idle(since),
            (Activity::Idle(_), Event::Close) => Activity::Closing,
            (Activity::Busy(requests), Event::Close) => Activity::Busy(requests),
            (Activity::Closing, _) => Activity::Closing,
        }
    }
}

pub struct Busy {
    connection: Arc<Connection>,
}

impl Connections {
    pub fn new(limit: usize, idle_timeout: Duration) -> Arc<Self> {
        let connections = Arc::new(Self {
            limit: limit.max(1),
            idle_timeout,
            open: Mutex::default(),
            waiting: AtomicUsize::new(0),
            places: Semaphore::new(0),
        });

        tokio::spawn(sweep(Arc::downgrade(&connections)));
        connections
    }

    pub fn count(&self) -> usize {
        self.open.lock().expect("open poisoned").count
    }

    pub fn used_bytes(&self) -> u64 {
        self.count() as u64 * CONNECTION_BYTES
    }

    pub fn limit_bytes(&self) -> u64 {
        self.limit as u64 * CONNECTION_BYTES
    }

    pub async fn admit(self: &Arc<Self>) -> Arc<Connection> {
        let full = {
            let mut open = self.open.lock().expect("open poisoned");
            let full = open.count == self.limit;
            match full {
                true => {
                    let waiting = self.waiting.fetch_add(1, Ordering::SeqCst) + 1;
                    open.close_for(waiting);
                }
                false => open.count += 1,
            }
            full
        };
        if full {
            let place = self.places.acquire().await;
            place.expect("the places are never closed").forget();
        }

        let (activity, _) = watch::channel(Activity::Idle(Instant::now()));
        let id = {
            let mut open = self.open.lock().expect("open poisoned");
            let id = open.next_id;
            open.next_id += 1;
            open.activity.insert(id, activity.clone());
            id
        };

        Arc::new(Connection {
            connections: self.clone(),
            id,
            activity,
        })
    }

    fn close_for_waiting(&self) {
        let mut open = self.open.lock().expect("open poisoned");
        open.close_for(self.waiting.load(Ordering::SeqCst));
    }
}

impl Open {
    /// Tells idle connections to close, the one used least recently first,
    /// until as many are closing as admissions wait.
    fn close_for(&mut self, waiting: usize) {
        while self.closing < waiting {
            let Some(longest) = self.idle_longest() else {
                return;
            };

            let closed = close(&self.activity[&longest], |_| true);
            self.closing += usize::from(closed);
        }
    }

    fn close_idle_since(&mut self, before: Instant) {
        for activity in self.activity.values() {
            let closed = close(activity, |since| since <= before);
            self.closing += usize::from(closed);
        }
    }

    fn idle_longest(&self) -> Option<u64> {
        let idle = self
            .activity
            .iter()
            .filter_map(|(id, activity)| match *activity.borrow() {
                Activity::Idle(since) => Some((since, *id)),
                Activity::Busy(_) | Activity::Closing => None,
            });

        idle.min().map(|(_, id)| id)
    }
}

fn close(activity: &watch::Sender<Activity>, idle: impl Fn(Instant) -> bool) -> bool {
    activity.send_if_modified(|activity| {
        let Activity::Idle(since) = *activity else {
            return false;
        };
        if !idle(since) {
            return false;
        }

        *activity = activity.next(Event::Close, since);
        true
    })
}

async fn sweep(connections: Weak<Connections>) {
    loop {
        tokio::time::sleep(SWEEP_INTERVAL).await;
        let Some(connections) = connections.upgrade() else {
            return;
        };

        if let Some(before) = Instant::now().checked_sub(connections.idle_timeout) {
            let mut open = connections.open.lock().expect("open poisoned");
            open.close_idle_since(before);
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
    /// for too long, or its place was needed. Never resolves for `None`,
    /// a connection on a listener without a limit.
    ///
    /// The protocol then ends the connection within `CLOSE_TIMEOUT`. A
    /// request that arrives as the connection is told to close may be
    /// answered in that time or dropped, and the client sends it again.
    pub async fn closing(connection: Option<&Connection>) {
        let Some(connection) = connection else {
            return std::future::pending().await;
        };

        let mut activity = connection.activity.subscribe();
        let closing = activity.wait_for(|activity| *activity == Activity::Closing);
        let _ = closing.await;
    }

    fn record(&self, event: Event) {
        let mut idle = false;
        self.activity.send_if_modified(|activity| {
            let next = activity.next(event, Instant::now());
            idle = next != *activity && matches!(next, Activity::Idle(_));
            *activity = next;
            false
        });

        if idle && self.connections.waiting.load(Ordering::SeqCst) > 0 {
            self.connections.close_for_waiting();
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let connections = &self.connections;
        let mut open = connections.open.lock().expect("open poisoned");
        open.activity.remove(&self.id);
        if *self.activity.borrow() == Activity::Closing {
            open.closing -= 1;
        }

        if connections.waiting.load(Ordering::SeqCst) == 0 {
            open.count -= 1;
            return;
        }
        connections.waiting.fetch_sub(1, Ordering::SeqCst);
        connections.places.add_permits(1);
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
        tokio::time::timeout(WAIT, Connection::closing(Some(connection)))
            .await
            .is_ok()
    }

    #[test]
    fn a_connection_is_idle_only_while_nothing_is_in_flight_and_closing_is_final() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        let table = [
            (Activity::Idle(now), Event::Start, Activity::Busy(1)),
            (Activity::Idle(now), Event::End, Activity::Idle(now)),
            (Activity::Busy(1), Event::Start, Activity::Busy(2)),
            (Activity::Busy(1), Event::End, Activity::Idle(later)),
            (Activity::Busy(2), Event::Start, Activity::Busy(3)),
            (Activity::Busy(2), Event::End, Activity::Busy(1)),
            (Activity::Idle(now), Event::Close, Activity::Closing),
            (Activity::Busy(1), Event::Close, Activity::Busy(1)),
            (Activity::Busy(2), Event::Close, Activity::Busy(2)),
            (Activity::Closing, Event::Start, Activity::Closing),
            (Activity::Closing, Event::End, Activity::Closing),
            (Activity::Closing, Event::Close, Activity::Closing),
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

    #[tokio::test]
    async fn two_admissions_that_wait_at_once_both_get_a_place() {
        let connections = Connections::new(2, LONG);
        let first = connections.admit().await;
        let second = connections.admit().await;
        let requests = (first.busy(), second.busy());

        let waiting = [(); 2].map(|()| {
            let connections = connections.clone();
            tokio::spawn(async move { connections.admit().await })
        });
        tokio::time::sleep(WAIT).await;

        drop(requests.0);
        assert!(told_to_close(&first).await);
        drop(requests.1);
        assert!(told_to_close(&second).await);
        drop((first, second));

        let [third, fourth] = waiting;
        let admitted = (third.await.unwrap(), fourth.await.unwrap());
        assert_eq!(connections.count(), 2);
        drop(admitted);
        assert_eq!(connections.count(), 0);
    }

    #[tokio::test]
    async fn one_connection_is_told_to_close_for_each_admission_that_waits() {
        let connections = Connections::new(3, LONG);
        let first = connections.admit().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let second = connections.admit().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let third = connections.admit().await;

        let waiting = [(); 2].map(|()| {
            let connections = connections.clone();
            tokio::spawn(async move { connections.admit().await })
        });

        assert!(told_to_close(&first).await);
        assert!(told_to_close(&second).await);
        assert!(!told_to_close(&third).await);
        drop((first, second));
        for admitted in waiting {
            admitted.await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_connection_that_ends_by_itself_gives_its_place_to_the_admission_that_waits() {
        let connections = Connections::new(1, LONG);
        let only = connections.admit().await;
        let request = only.busy();

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });
        tokio::time::sleep(WAIT).await;
        drop((request, only));

        let next = waiting.await.unwrap();
        assert_eq!(connections.count(), 1);
        assert!(!told_to_close(&next).await);
    }

    #[tokio::test]
    async fn a_request_on_a_closing_connection_leaves_it_closing() {
        let connections = Connections::new(1, LONG);
        let only = connections.admit().await;

        let waiting = tokio::spawn({
            let connections = connections.clone();
            async move { connections.admit().await }
        });
        assert!(told_to_close(&only).await);

        drop(only.busy());
        assert!(told_to_close(&only).await);
        drop(only);
        waiting.await.unwrap();
    }
}
