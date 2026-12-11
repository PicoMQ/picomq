use std::sync::Arc;
use std::time::{Duration, Instant};

use s3stream::{S3StreamEngine, Utilization};

use crate::requests::RequestMemory;

/// How often the node's utilization is measured. The CPU part is the
/// average over this long.
const INTERVAL: Duration = Duration::from_secs(10);

/// Measures how busy the node is and tells the engine, which does work
/// that can wait only while the node is under half utilized.
///
/// The utilization is the highest of three shares:
/// - of the cores the process may use, the CPU time it used,
/// - of the WAL's buffer, the bytes not yet durable,
/// - of the request memory, the bytes in use.
///
/// The caches are left out. They fill up and stay full on a node that does
/// nothing.
pub(crate) fn spawn(
    engine: Arc<S3StreamEngine>,
    requests: Arc<RequestMemory>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut cpu = Cpu::start();

        loop {
            tokio::time::sleep(INTERVAL).await;
            let wal = Utilization::of(engine.memory().wal);
            let requests = Utilization::of(requests.budget());

            engine.set_utilization(cpu.sample().max(wal).max(requests));
        }
    })
}

struct Cpu {
    at: Instant,
    used: Option<Duration>,
}

impl Cpu {
    fn start() -> Self {
        Self {
            at: Instant::now(),
            used: picomq_common::cpu::used(),
        }
    }

    /// The share of its cores the process used since the last sample.
    /// Nothing where the system does not say how much CPU time it used.
    fn sample(&mut self) -> Utilization {
        let last = std::mem::replace(self, Self::start());
        let (Some(before), Some(now)) = (last.used, self.used) else {
            return Utilization::default();
        };

        let used = now.saturating_sub(before);
        let elapsed = self.at.duration_since(last.at);
        share(used, elapsed, picomq_common::cpu::cores())
    }
}

fn share(used: Duration, elapsed: Duration, cores: usize) -> Utilization {
    let available = elapsed.as_micros().saturating_mul(cores as u128);
    if available == 0 {
        return Utilization::default();
    }

    let percent = used.as_micros().saturating_mul(100) / available;
    Utilization::new(u64::try_from(percent).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_utilization_is_the_time_used_over_the_time_every_core_had() {
        let seconds = Duration::from_secs;

        assert_eq!(share(seconds(10), seconds(10), 4).percent(), 25);
        assert_eq!(share(seconds(40), seconds(10), 4).percent(), 100);
        assert_eq!(share(seconds(50), seconds(10), 4).percent(), 100);
        assert_eq!(share(seconds(0), seconds(10), 4).percent(), 0);
        assert_eq!(share(seconds(1), seconds(0), 4).percent(), 0);
    }
}
