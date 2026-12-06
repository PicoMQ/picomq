use std::collections::HashMap;
use std::hash::Hash;

pub(crate) struct Waits<K> {
    since: HashMap<K, u64>,
}

impl<K: Eq + Hash + Copy> Waits<K> {
    pub(crate) fn new() -> Self {
        Self {
            since: HashMap::new(),
        }
    }

    pub(crate) fn forget(&mut self) {
        self.since.clear();
    }

    pub(crate) fn retain(&mut self, waiting: impl Fn(&K) -> bool) {
        self.since.retain(|key, _| waiting(key));
    }

    pub(crate) fn waited(&mut self, key: K, clock: u64) -> u64 {
        let since = *self.since.entry(key).or_insert(clock);

        clock.saturating_sub(since)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_starts_when_its_key_is_first_seen() {
        let mut waits = Waits::new();

        let first = waits.waited("a", 10);
        let later = waits.waited("a", 14);
        let other = waits.waited("b", 14);

        assert_eq!((first, later, other), (0, 4, 0));
    }

    #[test]
    fn a_key_that_is_not_retained_or_is_forgotten_waits_from_the_start_again() {
        let mut waits = Waits::new();
        waits.waited("a", 10);
        waits.waited("b", 10);

        waits.retain(|key| *key == "a");
        let kept = waits.waited("a", 15);
        let dropped = waits.waited("b", 15);
        waits.forget();
        let forgotten = waits.waited("a", 20);

        assert_eq!((kept, dropped, forgotten), (5, 0, 0));
    }

    #[test]
    fn a_clock_that_goes_back_counts_as_no_wait() {
        let mut waits = Waits::new();
        waits.waited("a", 10);

        assert_eq!(waits.waited("a", 3), 0);
    }
}
