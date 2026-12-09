use std::future::Future;
use std::time::Duration;

use crate::error::{ClientError, Result};

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub multiplier: f64,
}

impl RetryPolicy {
    pub fn none() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            multiplier: 1.0,
        }
    }

    pub fn attempts(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
            multiplier: 2.0,
        }
    }

    fn backoff(&self, attempt: u32) -> Duration {
        if self.initial_backoff.is_zero() || self.max_backoff.is_zero() {
            return Duration::ZERO;
        }
        let max = self.max_backoff;
        if !self.multiplier.is_finite() || self.multiplier <= 0.0 {
            return self.initial_backoff.min(max);
        }
        let exp = i32::try_from(attempt).unwrap_or(i32::MAX);
        let scaled = self.initial_backoff.as_secs_f64() * self.multiplier.powi(exp);
        if !scaled.is_finite() || scaled >= max.as_secs_f64() {
            return max;
        }
        Duration::try_from_secs_f64(scaled).unwrap_or(max).min(max)
    }

    pub fn delay(&self, attempt: u32) -> Option<Duration> {
        (attempt.saturating_add(1) < self.max_attempts).then(|| self.backoff(attempt))
    }

    pub(crate) async fn run_if<T, F, Fut, P>(
        &self,
        mut should_retry: P,
        mut operation: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
        P: FnMut(&ClientError) -> bool,
    {
        let mut attempt = 0u32;
        loop {
            match operation().await {
                Ok(value) => return Ok(value),
                Err(error) if should_retry(&error) => match self.delay(attempt) {
                    Some(delay) => {
                        tokio::time::sleep(delay).await;
                        attempt = attempt.saturating_add(1);
                    }
                    None => return Err(error),
                },
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn run<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.run_if(ClientError::retryable, operation).await
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ClientError, ErrorKind};
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test]
    async fn retries_transport_failures_up_to_the_limit() {
        let calls = AtomicU32::new(0);
        let policy = RetryPolicy {
            initial_backoff: Duration::ZERO,
            ..RetryPolicy::attempts(3)
        };
        let result: Result<()> = policy
            .run(|| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Err(ClientError::transport("connection refused"))
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn does_not_retry_client_errors() {
        let calls = AtomicU32::new(0);
        let policy = RetryPolicy {
            initial_backoff: Duration::ZERO,
            ..RetryPolicy::attempts(3)
        };
        let result: Result<()> = policy
            .run(|| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Err(ClientError::new(404, ErrorKind::NotFound, "not_found"))
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1, "404 is not retryable");
    }

    #[test]
    fn backoff_preserves_sub_ms_and_saturates_large_attempts() {
        let policy = RetryPolicy {
            max_attempts: u32::MAX,
            initial_backoff: Duration::from_micros(500),
            max_backoff: Duration::from_millis(10),
            multiplier: 2.0,
        };
        assert_eq!(policy.delay(0), Some(Duration::from_micros(500)));
        assert_eq!(policy.delay(1), Some(Duration::from_millis(1)));
        assert_eq!(policy.delay(1000), Some(Duration::from_millis(10)));
        assert_eq!(policy.delay(u32::MAX - 2), Some(Duration::from_millis(10)));
        assert_eq!(policy.delay(u32::MAX - 1), None);
    }
}
