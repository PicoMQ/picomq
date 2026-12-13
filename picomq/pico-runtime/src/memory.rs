use std::sync::OnceLock;
use std::time::Duration;

use picomq_common::limits::open_files;
use picomq_common::memory::{container_limit, physical};
use picomq_listener::CONNECTION_BYTES;
use picomq_server::wal::Setting;
use s3stream::OPEN_STREAM_BYTES;

use crate::config::ServerConfig;

const MIB: u64 = 1 << 20;
const FALLBACK: u64 = 2048 * MIB;

pub const WAL_FLUSH_BYTES: u64 = 4 * MIB;
pub const WAL_MIN_FLUSH_INTERVAL: Duration = Duration::from_millis(50);

/// What each holder of memory may use on a node with `total` bytes, in
/// percent of it. They add up to 75. The rest is for what no limit counts:
/// uploads in flight and the allocator's own overhead.
///
/// | holder         | share | what it holds                                   |
/// |----------------|-------|-------------------------------------------------|
/// | log cache      | 20    | records that wait to be uploaded as data objects |
/// | log memory     | 15    | each log's recent records and producer state    |
/// | block cache    | 10    | data blocks read back from objects              |
/// | WAL            | 5     | records the WAL has taken and not made durable  |
/// | requests       | 5     | request bodies and read responses               |
/// | open streams   | 5     | stream handles, at `OPEN_STREAM_BYTES` each     |
/// | index cache    | 5     | index blocks of objects                         |
/// | metadata cache | 5     | topics, groups and tokens                       |
/// | connections    | 5     | open connections, at `CONNECTION_BYTES` each    |
const LOG_CACHE: u64 = 20;
const LOG_MEMORY: u64 = 15;
const BLOCK_CACHE: u64 = 10;
const WAL: u64 = 5;
const REQUESTS: u64 = 5;
const OPEN_STREAMS: u64 = 5;
const INDEX_CACHE: u64 = 5;
const METADATA_CACHE: u64 = 5;
const CONNECTIONS: u64 = 5;

/// File descriptors left for what is not a client connection: object
/// storage, the metadata store, the other nodes and files.
const OTHER_FILES: u64 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemorySource {
    Given,
    Container,
    Machine,
    Fallback,
}

impl MemorySource {
    pub fn as_str(self) -> &'static str {
        match self {
            MemorySource::Given => "given",
            MemorySource::Container => "the container's limit",
            MemorySource::Machine => "half of the machine's memory, no container limit found",
            MemorySource::Fallback => "a fixed size, the machine's memory could not be read",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimits {
    pub total: u64,
    pub source: MemorySource,
    pub log_cache: u64,
    pub upload_threshold: u64,
    pub log_memory: u64,
    pub block_cache: u64,
    pub index_cache: u64,
    pub metadata_cache: u64,
    pub wal: u64,
    pub wal_uploads: usize,
    pub requests: u64,
    pub open_streams: usize,
    pub connections: usize,
}

impl MemoryLimits {
    pub fn detect(flush_bytes: u64) -> Self {
        static DETECTED: OnceLock<(u64, MemorySource)> = OnceLock::new();
        let (total, source) = *DETECTED.get_or_init(|| match (container_limit(), physical()) {
            (Some(limit), Some(physical)) => (limit.min(physical), MemorySource::Container),
            (Some(limit), None) => (limit, MemorySource::Container),
            (None, Some(physical)) => (physical / 2, MemorySource::Machine),
            (None, None) => (FALLBACK, MemorySource::Fallback),
        });

        Self::split(total, source, flush_bytes)
    }

    pub fn given(total: u64, flush_bytes: u64) -> Self {
        Self::split(total, MemorySource::Given, flush_bytes)
    }

    /// `flush_bytes` is the size of one WAL upload, which holds a copy of
    /// its records while it is in flight. Uploads in flight are held to
    /// half of the WAL's share.
    fn split(total: u64, source: MemorySource, flush_bytes: u64) -> Self {
        let share = |percent: u64| total / 100 * percent;
        let log_cache = share(LOG_CACHE);
        let wal = share(WAL);
        let uploads = wal / 2 / flush_bytes.max(1);

        Self {
            total,
            source,
            log_cache,
            upload_threshold: (log_cache / 4).clamp(16 * MIB, 256 * MIB),
            log_memory: share(LOG_MEMORY),
            block_cache: share(BLOCK_CACHE),
            index_cache: share(INDEX_CACHE),
            metadata_cache: share(METADATA_CACHE),
            wal,
            wal_uploads: usize::try_from(uploads).unwrap_or(usize::MAX).clamp(2, 50),
            requests: share(REQUESTS),
            open_streams: usize::try_from(share(OPEN_STREAMS) / OPEN_STREAM_BYTES)
                .unwrap_or(usize::MAX)
                .max(1024),
            connections: connections(share(CONNECTIONS), open_files()),
        }
    }

    pub fn apply(&self, config: &mut ServerConfig) {
        config.max_connections = self.connections;

        config.engine.wal_cache_size = self.log_cache;
        config.engine.wal_upload_threshold = self.upload_threshold;
        config.engine.block_cache_size = self.block_cache;
        config.engine.index_cache_size = self.index_cache;
        config.engine.max_open_streams = self.open_streams;

        config.log_memory_bytes = usize::try_from(self.log_memory).unwrap_or(usize::MAX);
        config.metadata_cache_bytes = self.metadata_cache;
        config.request_memory_bytes = self.requests;

        config.wal_flush.waiting_bytes = Setting::Fallback(self.wal);
        config.wal_flush.uploads = Setting::Fallback(self.wal_uploads);
    }
}

// A connection is a file descriptor as well as memory, so the smaller of
// the two limits counts.
fn connections(bytes: u64, open_files: Option<u64>) -> usize {
    let by_memory = bytes / CONNECTION_BYTES;
    let by_files = open_files.map_or(u64::MAX, |files| files.saturating_sub(OTHER_FILES));

    usize::try_from(by_memory.min(by_files))
        .unwrap_or(usize::MAX)
        .max(64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * MIB;

    #[test]
    fn the_named_holders_leave_a_quarter_for_the_rest() {
        for total in [GIB, 2 * GIB, 16 * GIB, 64 * GIB] {
            let limits = MemoryLimits::given(total, 4 * MIB);
            let open_streams = limits.open_streams as u64 * OPEN_STREAM_BYTES;
            let connections = connections(total / 100 * CONNECTIONS, None) as u64;
            let named = connections * CONNECTION_BYTES
                + limits.log_cache
                + limits.log_memory
                + limits.block_cache
                + limits.index_cache
                + limits.metadata_cache
                + limits.wal
                + limits.requests
                + open_streams;

            assert!(named <= total / 100 * 75, "{total}: {named}");
            assert!(named >= total / 100 * 70, "{total}: {named}");
        }
    }

    #[test]
    fn a_small_node_and_a_large_node_get_limits_of_their_size() {
        let small = MemoryLimits::given(2 * GIB, 4 * MIB);
        assert_eq!(small.log_cache / MIB, 409);
        assert_eq!(small.upload_threshold / MIB, 102);
        assert_eq!(small.wal / MIB, 102);
        assert_eq!(small.wal_uploads, 12);
        assert_eq!(small.requests / MIB, 102);
        assert_eq!(small.open_streams, 69_905);

        let large = MemoryLimits::given(64 * GIB, 4 * MIB);
        assert_eq!(large.log_cache / GIB, 12);
        assert_eq!(large.upload_threshold / MIB, 256);
        assert_eq!(large.wal_uploads, 50);
        assert_eq!(large.open_streams, 2_236_962);
    }

    #[test]
    fn connections_follow_memory_and_stay_under_the_open_file_limit() {
        let share = 2 * GIB / 100 * CONNECTIONS;

        assert_eq!(connections(share, None), 3_276);
        assert_eq!(connections(share, Some(1024)), 768);
        assert_eq!(connections(share, Some(100)), 64);
        assert_eq!(
            connections(64 * GIB / 100 * CONNECTIONS, Some(65_535)),
            65_279
        );
    }

    #[test]
    fn uploads_in_flight_never_go_below_two() {
        assert_eq!(MemoryLimits::given(256 * MIB, 64 * MIB).wal_uploads, 2);
    }

    #[test]
    fn a_config_takes_every_limit_of_the_split() {
        let limits = MemoryLimits::given(2 * GIB, 4 * MIB);
        let mut config = ServerConfig::default();
        limits.apply(&mut config);

        assert_eq!(config.engine.wal_cache_size, limits.log_cache);
        assert_eq!(config.engine.wal_upload_threshold, limits.upload_threshold);
        assert_eq!(config.engine.block_cache_size, limits.block_cache);
        assert_eq!(config.engine.index_cache_size, limits.index_cache);
        assert_eq!(config.engine.max_open_streams, limits.open_streams);
        assert_eq!(config.log_memory_bytes as u64, limits.log_memory);
        assert_eq!(config.metadata_cache_bytes, limits.metadata_cache);
        assert_eq!(config.request_memory_bytes, limits.requests);
        assert_eq!(config.max_connections, limits.connections);
        assert_eq!(
            config.wal_flush.waiting_bytes,
            Setting::Fallback(limits.wal)
        );
        assert_eq!(
            config.wal_flush.uploads,
            Setting::Fallback(limits.wal_uploads)
        );
    }

    #[test]
    fn a_default_config_is_sized_for_the_memory_that_was_detected() {
        let limits = MemoryLimits::detect(WAL_FLUSH_BYTES);
        let config = ServerConfig::default();

        assert_eq!(config.engine.wal_cache_size, limits.log_cache);
        assert_eq!(config.request_memory_bytes, limits.requests);
        assert_eq!(config.wal_flush.bytes, Setting::Fallback(WAL_FLUSH_BYTES));
    }
}
