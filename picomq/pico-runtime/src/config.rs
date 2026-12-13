//! What a PicoMQ process needs to know to start.
//!
//! One [`ServerConfig::meta_url`] points at the SQL metadata store (see
//! `picomq_sql`). Argument parsing belongs to the binary (`pico serve`), which
//! builds this struct.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use picomq_common::now_ms;
use picomq_http::{HttpProtocol, RoutingMode};
use picomq_listener::TlsConfig;
use picomq_server::wal::{Flush, Setting};

use crate::memory::{MemoryLimits, WAL_FLUSH_BYTES, WAL_MIN_FLUSH_INTERVAL};

/// Where the metadata store lives.
///
/// (`lite`) deployment. Postgres is the clustered one.
#[derive(Debug, Clone)]
pub enum MetaBackend {
    /// A SQLite file. `None` is an in-memory database (single process, wiped
    /// in a temp dir.
    Sqlite(Option<PathBuf>),
    /// A Postgres connection URL (`postgres://...`).
    Postgres(String),
}

impl MetaBackend {
    /// Parse the `--meta-url` form: `sqlite::memory:`, `sqlite:<path>` (also
    /// `sqlite://<path>`), or any `postgres://` / `postgresql://` URL.
    pub fn parse(url: &str) -> Result<Self, InvalidMetaUrl> {
        if url == "sqlite::memory:" || url == "sqlite://:memory:" {
            return Ok(Self::Sqlite(None));
        }
        if let Some(path) = url
            .strip_prefix("sqlite://")
            .or_else(|| url.strip_prefix("sqlite:"))
        {
            if path.is_empty() {
                return Err(InvalidMetaUrl {
                    url: url.to_owned(),
                });
            }
            return Ok(Self::Sqlite(Some(PathBuf::from(path))));
        }
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            return Ok(Self::Postgres(url.to_owned()));
        }
        Err(InvalidMetaUrl {
            url: url.to_owned(),
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("unsupported --meta-url {url:?}: expected sqlite::memory:, sqlite:<path> or postgres://…")]
pub struct InvalidMetaUrl {
    pub url: String,
}

/// Whether the frontends and the admin plane require bearer tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMode {
    /// No enforcement. Non-loopback binds are refused in this mode.
    #[default]
    Off,
    /// Every classified request needs a token that passes scope checks.
    Required,
}

/// The Kafka listener every node runs. Every stream is reachable over Kafka
/// regardless of which HTTP protocol wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaConfig {
    pub listen: SocketAddr,
    /// `host:port` advertised in Metadata responses. Defaults to the bound
    /// address.
    pub advertise: Option<String>,
}

impl KafkaConfig {
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            advertise: None,
        }
    }
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self::new(SocketAddr::from(([127, 0, 0, 1], 9092)))
    }
}

/// The connection limit of a node whose memory limits were not applied.
/// `MemoryLimits::apply` replaces it with what the node's memory allows.
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub node_id: Option<i32>,
    /// The requested epoch, the current time by default. Registration assigns
    /// at least one past the node's previous epoch.
    pub node_epoch: u64,
    pub addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    pub advertised_url: Option<String>,
    pub admin_url: Option<String>,
    /// Which HTTP protocol the data listener speaks.
    pub http_protocol: HttpProtocol,
    pub kafka: KafkaConfig,
    pub meta_backend: MetaBackend,
    pub storage_uri: String,
    /// WAL bucket URI. Defaults to the data bucket (with the next bucket id)
    /// when unset.
    pub wal_uri: Option<String>,
    pub wal_flush: Flush,
    pub cluster_id: String,
    pub routing_mode: RoutingMode,
    pub slots: u32,
    pub shards: u64,
    pub heartbeat_interval: Duration,
    pub node_timeout: Duration,
    /// How long a node waits for its advertised addresses to reach it
    /// before it joins anyway. `None` joins at once, without asking.
    pub join_timeout: Option<Duration>,
    pub max_groups: usize,
    pub log_memory_bytes: usize,
    pub metadata_cache_bytes: u64,
    pub request_memory_bytes: u64,
    pub max_connections: usize,
    pub connection_idle_timeout: Duration,
    pub write_path: picomq_server::WritePathMode,
    pub long_poll_timeout: Duration,
    pub sse_max_duration: Duration,
    pub max_chunk_size: usize,
    /// Cap on a single request body. Oversized bodies get `413`.
    pub max_request_size: usize,
    pub shutdown_drain: Duration,
    pub shutdown_timeout: Duration,
    /// `acceptQueueSize`). The kernel clamps it to `somaxconn`.
    pub backlog: i32,
    pub auth_mode: AuthMode,
    /// Permits non-loopback binds with auth off.
    pub insecure_allow_remote: bool,
    /// Root token (wire form) seeded at startup with [`Scope::root`]
    /// (`picomq_auth::Scope::root`). Idempotent across restarts. A different
    /// stored token under the same id fails startup.
    pub bootstrap_token: Option<String>,
    pub tls: Option<TlsConfig>,
    pub tls_ca_certificate: Option<PathBuf>,
    pub engine: s3stream::Config,
}

/// Defaults: Pico on 127.0.0.1:4437, Kafka on 127.0.0.1:9092, admin 9090,
/// redirect routing, 25s long poll, 55s SSE, 64 KiB chunks, 32 MiB request
/// bodies, no drain, storage under `./objects`.
impl Default for ServerConfig {
    fn default() -> Self {
        let mut config = Self {
            node_id: Some(1),
            node_epoch: u64::try_from(now_ms()).expect("system clock before unix epoch"),
            addr: SocketAddr::from(([127, 0, 0, 1], 4437)),
            admin_addr: Some(SocketAddr::from(([127, 0, 0, 1], 9090))),
            advertised_url: None,
            admin_url: None,
            http_protocol: HttpProtocol::Pico,
            kafka: KafkaConfig::default(),
            meta_backend: MetaBackend::Sqlite(Some(PathBuf::from("./data/meta.db"))),
            storage_uri: "-2@file://./objects".to_owned(),
            wal_uri: None,
            wal_flush: Flush {
                bytes: Setting::Fallback(WAL_FLUSH_BYTES),
                min_interval: Setting::Fallback(WAL_MIN_FLUSH_INTERVAL),
                ..Flush::default()
            },
            cluster_id: "picomq".to_owned(),
            routing_mode: RoutingMode::Redirect,
            slots: 1,
            shards: 256,
            heartbeat_interval: Duration::from_secs(5),
            node_timeout: Duration::from_secs(30),
            join_timeout: Some(Duration::from_secs(30)),
            max_groups: picomq_server::DEFAULT_MAX_GROUPS,
            log_memory_bytes: picomq_server::DEFAULT_LOG_MEMORY_BYTES,
            metadata_cache_bytes: picomq_metadata::DurableConfig::default().cache_bytes,
            request_memory_bytes: picomq_server::DEFAULT_REQUEST_MEMORY_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            connection_idle_timeout: Duration::from_secs(600),
            write_path: picomq_server::WritePathMode::Wal,
            long_poll_timeout: Duration::from_secs(25),
            sse_max_duration: Duration::from_secs(55),
            max_chunk_size: 64 * 1024,
            max_request_size: 32 * 1024 * 1024,
            shutdown_drain: Duration::ZERO,
            shutdown_timeout: Duration::from_secs(10),
            backlog: 1024,
            auth_mode: AuthMode::Off,
            insecure_allow_remote: false,
            bootstrap_token: None,
            tls: None,
            tls_ca_certificate: None,
            engine: s3stream::Config::default(),
        };
        MemoryLimits::detect(WAL_FLUSH_BYTES).apply(&mut config);

        config
    }
}

impl ServerConfig {
    pub fn advertised_url(&self, bound: SocketAddr) -> String {
        self.advertised_url
            .clone()
            .unwrap_or_else(|| format!("{}://{bound}", self.scheme()))
    }

    pub fn admin_url(&self, bound: SocketAddr) -> String {
        self.admin_url
            .clone()
            .unwrap_or_else(|| format!("{}://{bound}", self.scheme()))
    }

    pub fn scheme(&self) -> &'static str {
        if self.tls.is_some() { "https" } else { "http" }
    }

    /// WAL when `--wal` is absent. The bucket id is the engine's per-bucket
    /// handle, so the WAL gets its own: sharing one id would make WAL and data
    /// objects collide in the same namespace.
    pub fn wal_uri(&self) -> String {
        self.wal_uri
            .clone()
            .unwrap_or_else(|| derive_wal_uri(&self.storage_uri))
    }
}

/// `-2@file://./objects` → `-3@file://./objects`: same backend, next bucket id.
fn derive_wal_uri(storage_uri: &str) -> String {
    match storage_uri.split_once('@') {
        Some((id, rest)) => match id.trim().parse::<i16>() {
            Ok(id) => format!("{}@{rest}", id.saturating_sub(1)),
            Err(_) => storage_uri.to_owned(),
        },
        None => storage_uri.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_meta_urls() {
        assert!(matches!(
            MetaBackend::parse("sqlite::memory:").unwrap(),
            MetaBackend::Sqlite(None)
        ));
        assert!(matches!(
            MetaBackend::parse("sqlite:/tmp/meta.db").unwrap(),
            MetaBackend::Sqlite(Some(path)) if path == std::path::Path::new("/tmp/meta.db")
        ));
        assert!(matches!(
            MetaBackend::parse("postgres://user@host/pico").unwrap(),
            MetaBackend::Postgres(_)
        ));
        assert!(MetaBackend::parse("mysql://host/pico").is_err());
        assert!(MetaBackend::parse("sqlite:").is_err());
    }

    #[test]
    fn wal_uri_defaults_to_the_next_bucket_id() {
        let config = ServerConfig {
            storage_uri: "-2@file://./objects".to_owned(),
            ..Default::default()
        };
        assert_eq!(config.wal_uri(), "-3@file://./objects");
    }

    #[test]
    fn advertised_url_defaults_to_the_bound_address() {
        let bound = SocketAddr::from(([127, 0, 0, 1], 50_123));
        assert_eq!(
            ServerConfig::default().advertised_url(bound),
            "http://127.0.0.1:50123"
        );

        let configured = ServerConfig {
            advertised_url: Some("http://pico.example".to_owned()),
            ..Default::default()
        };
        assert_eq!(configured.advertised_url(bound), "http://pico.example");

        let tls = ServerConfig {
            tls: Some(TlsConfig::new("certificate.pem", "key.pem")),
            ..Default::default()
        };
        assert_eq!(tls.advertised_url(bound), "https://127.0.0.1:50123");
    }

    #[test]
    fn admin_url_defaults_to_the_bound_address() {
        let bound = SocketAddr::from(([127, 0, 0, 1], 9_091));
        assert_eq!(
            ServerConfig::default().admin_url(bound),
            "http://127.0.0.1:9091"
        );

        let configured = ServerConfig {
            admin_url: Some("https://node2.internal:9090".to_owned()),
            ..Default::default()
        };
        assert_eq!(configured.admin_url(bound), "https://node2.internal:9090");

        let tls = ServerConfig {
            tls: Some(TlsConfig::new("certificate.pem", "key.pem")),
            ..Default::default()
        };
        assert_eq!(tls.admin_url(bound), "https://127.0.0.1:9091");
    }
}
