//! Published read views: lock-free, consistent, tagged with the metadata version.

use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::state::MetadataState;

/// An immutable, consistent fork of the metadata state.
#[derive(Debug, Clone)]
pub struct MetadataView {
    pub version: u64,
    /// O(1) fork of the state at that version.
    pub state: MetadataState,
}

/// Single-writer view publication point.
///
/// The sink calls [`Self::publish`]. Every reader (query layer, ownership
/// router, engine manager impls) holds a clone and calls [`Self::load`].
#[derive(Debug)]
pub struct ViewPublisher {
    current: ArcSwap<MetadataView>,
    notify: tokio::sync::watch::Sender<u64>,
}

impl ViewPublisher {
    /// Start at an empty state, `version == 0`.
    pub fn new() -> Self {
        Self::with_view(MetadataView {
            version: 0,
            state: MetadataState::new(),
        })
    }

    /// Start from a loaded view (restart).
    pub fn with_view(view: MetadataView) -> Self {
        let (notify, _) = tokio::sync::watch::channel(view.version);
        Self {
            current: ArcSwap::from_pointee(view),
            notify,
        }
    }

    /// The latest published view (lock-free).
    pub fn load(&self) -> Arc<MetadataView> {
        self.current.load_full()
    }

    /// Publish a new view. Called only by the sink, with a monotonically
    /// increasing `version`.
    pub fn publish(&self, view: MetadataView) {
        let version = view.version;
        debug_assert!(
            version >= self.notify.borrow().to_owned(),
            "version regressed"
        );
        // Order matters: the view must be visible before waiters wake.
        self.current.store(Arc::new(view));
        self.notify.send_replace(version);
    }

    /// Wait until a view with `version >= wanted` is published
    ///
    /// The returned view may be newer than `wanted`. Never older.
    pub async fn wait_version(&self, wanted: u64) -> Arc<MetadataView> {
        let mut receiver = self.notify.subscribe();
        // The sender lives in `self`, so `changed` cannot fail while we borrow it.
        receiver
            .wait_for(|version| *version >= wanted)
            .await
            .expect("publisher dropped");
        self.load()
    }

    pub async fn wait_past(&self, version: u64, timeout: std::time::Duration) {
        let _ = tokio::time::timeout(timeout, self.wait_version(version + 1)).await;
    }
}

impl Default for ViewPublisher {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn view_at(version: u64) -> MetadataView {
        MetadataView {
            version,
            state: MetadataState::new(),
        }
    }

    #[test]
    fn publish_and_load() {
        let publisher = ViewPublisher::new();
        assert_eq!(publisher.load().version, 0);
        publisher.publish(view_at(3));
        assert_eq!(publisher.load().version, 3);
    }

    #[tokio::test]
    async fn wait_version_returns_immediately_when_satisfied() {
        let publisher = ViewPublisher::new();
        publisher.publish(view_at(5));
        assert_eq!(publisher.wait_version(5).await.version, 5);
        assert_eq!(publisher.wait_version(0).await.version, 5, "never older");
    }

    #[tokio::test]
    async fn wait_version_wakes_on_publish() {
        let publisher = std::sync::Arc::new(ViewPublisher::new());
        let waiter = {
            let publisher = publisher.clone();
            tokio::spawn(async move { publisher.wait_version(2).await.version })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        publisher.publish(view_at(1)); // not enough — waiter keeps waiting
        publisher.publish(view_at(2));
        assert!(waiter.await.unwrap() >= 2);
    }

    #[tokio::test]
    async fn a_loaded_publisher_starts_at_its_version() {
        let publisher = ViewPublisher::with_view(view_at(42));
        assert_eq!(publisher.load().version, 42);
        assert_eq!(publisher.wait_version(42).await.version, 42);
    }
}
