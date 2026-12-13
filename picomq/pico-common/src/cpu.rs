use std::fs;
use std::time::Duration;

// The kernel reports process times in ticks of a hundredth of a second,
// whatever its own timer runs at.
const TICK: Duration = Duration::from_millis(10);

/// The CPU time this process has used since it started, on every thread.
/// `None` where the system does not say.
pub fn used() -> Option<Duration> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;

    process_time(&stat)
}

pub fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

// The process name sits in brackets and may hold spaces and brackets of its
// own, so the fields are counted from the last closing bracket. User time
// and system time are the 14th and 15th field of the line.
fn process_time(stat: &str) -> Option<Duration> {
    let (_, fields) = stat.rsplit_once(')')?;
    let mut fields = fields.split_ascii_whitespace().skip(11);
    let user: u32 = fields.next()?.parse().ok()?;
    let system: u32 = fields.next()?.parse().ok()?;

    Some(TICK * user.saturating_add(system))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_time_is_user_and_system_time_whatever_the_process_is_called() {
        let stat = "4242 (pico (serve) x) S 1 4242 4242 0 -1 4194560 900 0 0 0 150 50 0 0 20 0 9 0 100 1 2";

        assert_eq!(process_time(stat), Some(Duration::from_secs(2)));
        assert_eq!(process_time("4242 (pico) S 1"), None);
        assert_eq!(process_time(""), None);
    }
}
