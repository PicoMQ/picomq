use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

pub struct Locks<K> {
    held: Mutex<HashMap<K, Arc<RwLock<()>>>>,
}

pub struct Guard<'a, K: Eq + Hash, H> {
    locks: &'a Locks<K>,
    key: K,
    held: Option<H>,
}

pub type Shared<'a, K> = Guard<'a, K, OwnedRwLockReadGuard<()>>;
pub type Exclusive<'a, K> = Guard<'a, K, OwnedRwLockWriteGuard<()>>;

impl<K: Eq + Hash + Clone> Locks<K> {
    pub fn new() -> Self {
        Self {
            held: Mutex::new(HashMap::new()),
        }
    }

    pub async fn shared(&self, key: K) -> Shared<'_, K> {
        let (lock, mut guard) = self.enter(key);
        guard.held = Some(lock.read_owned().await);
        guard
    }

    pub async fn exclusive(&self, key: K) -> Exclusive<'_, K> {
        let (lock, mut guard) = self.enter(key);
        guard.held = Some(lock.write_owned().await);
        guard
    }

    fn enter<H>(&self, key: K) -> (Arc<RwLock<()>>, Guard<'_, K, H>) {
        let lock = self
            .held
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        let guard = Guard {
            locks: self,
            key,
            held: None,
        };

        (lock, guard)
    }
}

impl<K: Eq + Hash + Clone> Default for Locks<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash, H> Drop for Guard<'_, K, H> {
    fn drop(&mut self) {
        self.held.take();
        let mut held = self.locks.held.lock().unwrap();
        let unused = held
            .get(&self.key)
            .is_some_and(|lock| Arc::strong_count(lock) == 1);
        if unused {
            held.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn size(locks: &Locks<u64>) -> usize {
        locks.held.lock().unwrap().len()
    }

    #[tokio::test]
    async fn an_exclusive_hold_keeps_others_of_its_key_out() {
        let locks = Locks::new();
        let first = locks.exclusive(1u64).await;

        let second = tokio::time::timeout(Duration::from_millis(50), locks.exclusive(1)).await;
        assert!(second.is_err());
        let shared = tokio::time::timeout(Duration::from_millis(50), locks.shared(1)).await;
        assert!(shared.is_err());

        drop(first);
        locks.exclusive(1).await;
    }

    #[tokio::test]
    async fn keys_do_not_wait_for_each_other() {
        let locks = Locks::new();
        let _first = locks.exclusive(1u64).await;
        let _second = locks.exclusive(2).await;
    }

    #[tokio::test]
    async fn shared_holds_of_a_key_overlap() {
        let locks = Locks::new();
        let _first = locks.shared(1u64).await;
        let _second = locks.shared(1).await;

        let exclusive = tokio::time::timeout(Duration::from_millis(50), locks.exclusive(1)).await;
        assert!(exclusive.is_err());
    }

    #[tokio::test]
    async fn a_key_nobody_holds_is_forgotten() {
        let locks = Locks::new();
        let first = locks.exclusive(1u64).await;
        let second = locks.shared(2).await;
        assert_eq!(size(&locks), 2);

        let waiting = tokio::time::timeout(Duration::from_millis(50), locks.exclusive(1)).await;
        assert!(waiting.is_err());
        assert_eq!(size(&locks), 2);

        drop(first);
        assert_eq!(size(&locks), 1);
        drop(second);
        assert_eq!(size(&locks), 0);
    }
}
