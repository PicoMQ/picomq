use std::collections::HashMap;
use std::hash::Hash;

pub struct Elapsed<K> {
    since: HashMap<K, u64>,
}

impl<K> Default for Elapsed<K> {
    fn default() -> Self {
        Self {
            since: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash + Copy> Elapsed<K> {
    pub fn forget(&mut self) {
        self.since.clear();
    }

    pub fn retain(&mut self, tracked: impl Fn(&K) -> bool) {
        self.since.retain(|key, _| tracked(key));
    }

    pub fn track(&mut self, key: K, clock: u64) {
        self.since.entry(key).or_insert(clock);
    }

    pub fn elapsed(&self, key: K, clock: u64) -> u64 {
        self.since
            .get(&key)
            .map_or(0, |since| clock.saturating_sub(*since))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_has_elapsed_when_a_key_is_first_tracked() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        assert_eq!(elapsed.elapsed("a", 10), 0);
    }

    #[test]
    fn reading_a_key_does_not_start_its_clock() {
        let mut elapsed = Elapsed::default();
        assert_eq!(elapsed.elapsed("a", 10), 0);

        elapsed.track("a", 20);

        assert_eq!(elapsed.elapsed("a", 25), 5);
    }

    #[test]
    fn tracking_a_key_again_keeps_its_first_clock() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        elapsed.track("a", 18);

        assert_eq!(elapsed.elapsed("a", 20), 10);
    }

    #[test]
    fn the_clock_elapses_from_when_a_key_was_first_seen() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        assert_eq!(elapsed.elapsed("a", 14), 4);
    }

    #[test]
    fn each_key_elapses_on_its_own() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        assert_eq!(elapsed.elapsed("b", 14), 0);
    }

    #[test]
    fn a_retained_key_keeps_elapsing() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        elapsed.retain(|key| *key == "a");

        assert_eq!(elapsed.elapsed("a", 15), 5);
    }

    #[test]
    fn a_key_that_is_not_retained_starts_again() {
        let mut elapsed = Elapsed::default();
        elapsed.track("b", 10);

        elapsed.retain(|key| *key == "a");

        assert_eq!(elapsed.elapsed("b", 15), 0);
    }

    #[test]
    fn a_forgotten_key_starts_again() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        elapsed.forget();

        assert_eq!(elapsed.elapsed("a", 20), 0);
    }

    #[test]
    fn a_clock_that_goes_back_counts_as_nothing_elapsed() {
        let mut elapsed = Elapsed::default();
        elapsed.track("a", 10);

        assert_eq!(elapsed.elapsed("a", 3), 0);
    }
}
