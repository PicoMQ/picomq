use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use s3stream::Budget;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub const DEFAULT_REQUEST_MEMORY_BYTES: u64 = 256 * 1024 * 1024;

pub struct RequestMemory {
    permits: Arc<Semaphore>,
    limit: u32,
}

#[derive(Debug, Default)]
pub struct Reservation {
    pub waited: Duration,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}

impl RequestMemory {
    pub fn new(limit: u64) -> Self {
        let limit = u32::try_from(limit).unwrap_or(u32::MAX).max(1);
        Self {
            permits: Arc::new(Semaphore::new(limit as usize)),
            limit,
        }
    }

    pub async fn reserve(&self, bytes: usize) -> Reservation {
        let started = Instant::now();
        let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
        let permit = self.acquire(bytes.clamp(1, self.limit)).await;

        Reservation {
            waited: started.elapsed(),
            permit: Mutex::new(Some(permit)),
        }
    }

    pub async fn reserve_within(&self, bytes: usize, wait: Duration) -> Option<Reservation> {
        tokio::time::timeout(wait, self.reserve(bytes)).await.ok()
    }

    /// Reserves the bytes of a response before it is built. A response
    /// counts for `response_limit` at most, so two of them never wait for
    /// each other. `None` when no room comes within `wait`.
    pub async fn reserve_response(&self, bytes: usize, wait: Duration) -> Option<Reservation> {
        if bytes == 0 {
            return Some(Reservation::default());
        }

        self.reserve_within(bytes.min(self.response_limit()), wait)
            .await
    }

    // The wait has an end because the request keeps what it holds while it
    // waits for more: requests that all wait for each other would never go.
    // What it holds and what it asks for stay within the limit together, so
    // a request that needs more than the limit is served alone.
    pub async fn extend(&self, reservation: &Reservation, bytes: usize, wait: Duration) -> bool {
        let room = self.limit.saturating_sub(reservation.held());
        let bytes = u32::try_from(bytes).unwrap_or(u32::MAX).min(room);
        if bytes == 0 {
            return true;
        }
        let Ok(more) = tokio::time::timeout(wait, self.acquire(bytes)).await else {
            return false;
        };

        let mut held = reservation
            .permit
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match held.as_mut() {
            Some(held) => held.merge(more),
            None => *held = Some(more),
        }
        true
    }

    pub fn response_limit(&self) -> usize {
        (self.limit / 2).max(1) as usize
    }

    pub fn budget(&self) -> Budget {
        let free = u32::try_from(self.permits.available_permits()).unwrap_or(u32::MAX);
        Budget {
            used: u64::from(self.limit.saturating_sub(free)),
            limit: u64::from(self.limit),
        }
    }

    async fn acquire(&self, bytes: u32) -> OwnedSemaphorePermit {
        self.permits
            .clone()
            .acquire_many_owned(bytes)
            .await
            .expect("the request memory is never closed")
    }
}

impl Reservation {
    fn held(&self) -> u32 {
        let held = self
            .permit
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        held.as_ref().map_or(0, |held| held.num_permits() as u32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn a_request_waits_while_the_memory_is_taken_and_goes_once_it_is_given_back() {
        let memory = RequestMemory::new(100);
        let first = memory.reserve(80).await;
        assert_eq!(memory.budget().used, 80);

        assert!(memory.reserve_within(30, WAIT).await.is_none());

        drop(first);
        let second = memory.reserve_within(30, WAIT).await.unwrap();
        assert_eq!(memory.budget().used, 30);
        drop(second);
        assert_eq!(memory.budget().used, 0);
    }

    #[tokio::test]
    async fn a_request_larger_than_the_limit_is_served_alone() {
        let memory = RequestMemory::new(100);
        let large = memory.reserve_within(1_000, WAIT).await.unwrap();
        assert_eq!(memory.budget().used, 100);

        assert!(memory.reserve_within(1, WAIT).await.is_none());
        drop(large);
        assert!(memory.reserve_within(1, WAIT).await.is_some());
    }

    #[tokio::test]
    async fn a_reservation_is_extended_and_gives_everything_back_at_once() {
        let memory = RequestMemory::new(100);
        let request = memory.reserve(10).await;

        assert!(memory.extend(&request, 40, WAIT).await);
        assert_eq!(memory.budget().used, 50);

        drop(request);
        assert_eq!(memory.budget().used, 0);
    }

    #[tokio::test]
    async fn a_reservation_extended_past_the_limit_takes_what_is_left_and_is_served_alone() {
        let memory = RequestMemory::new(100);
        let request = memory.reserve(10).await;

        assert!(memory.extend(&request, 1_000, WAIT).await);
        assert_eq!(memory.budget().used, 100);
        assert!(memory.extend(&request, 1_000, WAIT).await);
        assert!(memory.reserve_within(1, WAIT).await.is_none());

        drop(request);
        assert_eq!(memory.budget().used, 0);
    }

    #[tokio::test]
    async fn a_response_counts_for_half_of_the_memory_at_most() {
        let memory = RequestMemory::new(100);

        let large = memory.reserve_response(1_000, WAIT).await.unwrap();
        assert_eq!(memory.budget().used, 50);
        let second = memory.reserve_response(1_000, WAIT).await.unwrap();
        assert_eq!(memory.budget().used, 100);
        assert!(memory.reserve_response(1, WAIT).await.is_none());

        drop((large, second));
        let nothing = memory.reserve_response(0, WAIT).await.unwrap();
        assert_eq!(memory.budget().used, 0);
        drop(nothing);
    }

    #[tokio::test]
    async fn a_reservation_that_holds_nothing_can_be_extended() {
        let memory = RequestMemory::new(100);
        let request = Reservation::default();

        assert!(memory.extend(&request, 30, WAIT).await);
        assert!(memory.extend(&request, 30, WAIT).await);
        assert_eq!(memory.budget().used, 60);

        drop(request);
        assert_eq!(memory.budget().used, 0);
    }

    #[tokio::test]
    async fn an_extension_gives_up_when_there_is_no_room_in_time() {
        let memory = RequestMemory::new(100);
        let request = memory.reserve(10).await;
        let other = memory.reserve(60).await;

        assert!(!memory.extend(&request, 40, WAIT).await);
        assert_eq!(memory.budget().used, 70);

        drop(other);
        assert!(memory.extend(&request, 40, WAIT).await);
        assert_eq!(memory.budget().used, 50);
    }

    #[tokio::test]
    async fn a_request_that_waited_says_for_how_long() {
        let memory = Arc::new(RequestMemory::new(10));
        let held = memory.reserve(10).await;
        let waiting = tokio::spawn({
            let memory = memory.clone();
            async move { memory.reserve(5).await.waited }
        });

        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(held);

        assert!(waiting.await.unwrap() >= Duration::from_millis(80));
    }
}
