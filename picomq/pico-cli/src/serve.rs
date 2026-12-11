//! `pico serve` arguments.
//!
//! One `--meta-url` points at the SQL metadata store, and `--protocol` picks
//! which HTTP frontend is mounted. The Kafka listener always runs alongside it.
//!
//! This module only *parses*: every field maps to
//! [`picomq_runtime::ServerConfig`], which owns what starting a server means.
//! `--topo` / `ClusterConfig` files are not ported.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, ValueEnum};
use picomq_http::{HttpProtocol, RoutingMode};
use picomq_runtime::{
    AuthMode, KafkaConfig, MemoryLimits, MetaBackend, ServerConfig, Setting, TlsConfig,
    WAL_FLUSH_BYTES, WritePathMode,
};

use crate::stream::ProtocolArg;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeIdArg {
    Given(i32),
    Auto,
}

impl std::str::FromStr for NodeIdArg {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "auto" {
            return Ok(NodeIdArg::Auto);
        }

        let node_id = value
            .parse()
            .map_err(|_| format!("`{value}` is neither a node id nor `auto`"))?;
        Ok(NodeIdArg::Given(node_id))
    }
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// This node's id, unique in the cluster, or `auto` for one the cluster
    /// gives it that no node had before. A node with a fixed id takes its
    /// partitions back at once when it restarts. One with `auto` comes back
    /// as a new node: after a clean stop nothing is left to take back, and
    /// after a crash what it held is recovered once `--node-timeout-sec`
    /// has passed.
    #[arg(long, env = "PICO_NODE_ID", default_value = "1")]
    node_id: NodeIdArg,

    /// `--http-port`, collapsed into one flag).
    #[arg(long, env = "PICO_LISTEN", default_value = "127.0.0.1:4437")]
    listen: SocketAddr,

    #[arg(long, env = "PICO_ADMIN_LISTEN", default_value = "127.0.0.1:9090")]
    admin_listen: SocketAddr,

    /// Kafka listener bind address.
    #[arg(long, env = "PICO_KAFKA_LISTEN", default_value = "127.0.0.1:9092")]
    kafka_listen: SocketAddr,

    /// Kafka address advertised to clients. Defaults to `--kafka-listen`.
    #[arg(long, env = "PICO_KAFKA_ADVERTISE")]
    kafka_advertise: Option<String>,

    #[arg(long, env = "PICO_NO_ADMIN")]
    no_admin: bool,

    /// Public URL of this node, used for cross-node redirects and registered
    /// in metadata. Defaults to `http://{listen}`, or `https://{listen}` with
    /// TLS, which only works single-node on localhost.
    #[arg(long, env = "PICO_HTTP_ADDRESS")]
    http_address: Option<String>,

    /// Public URL of this node's admin listener, registered so other nodes
    /// can forward console requests to it. Defaults to `http://{admin-listen}`,
    /// or `https://{admin-listen}` with TLS.
    #[arg(long, env = "PICO_ADMIN_ADDRESS")]
    admin_address: Option<String>,

    /// Metadata store: `sqlite::memory:`, `sqlite:<path>` or `postgres://…`
    #[arg(long, env = "PICO_META_URL", default_value = "sqlite:./data/meta.db")]
    meta_url: String,

    #[arg(
        long,
        env = "PICO_STORAGE",
        default_value = "-2@file://./objects",
        allow_hyphen_values = true
    )]
    storage: String,

    /// WAL location: a bucket URI. Defaults to the data bucket with its own
    /// bucket id. The flush settings can also be parameters of it
    /// (`batchInterval`, `maxBytesInBatch`, `minBatchInterval`). A
    /// parameter is used when its flag is not given. Giving both is
    /// refused.
    #[arg(long, env = "PICO_WAL", allow_hyphen_values = true)]
    wal: Option<String>,

    #[arg(long, env = "PICO_CLUSTER_ID", default_value = "picomq")]
    cluster_id: String,

    /// `--routing`).
    #[arg(long, value_enum, env = "PICO_ROUTING", default_value_t = RoutingArg::Redirect)]
    routing: RoutingArg,

    /// The node's share of the shards. A node with 4 slots serves four
    /// times the shards of a node with 1, and 0 drains it.
    #[arg(long, env = "PICO_SLOTS", default_value_t = 1)]
    slots: u32,

    /// How many shards the cluster's streams are spread over. A shard is
    /// served by one node at a time and moves whole. Only the first node
    /// to start a cluster sets it, and it stays for the cluster's life.
    #[arg(long, env = "PICO_SHARDS", default_value_t = 256, value_parser = clap::value_parser!(u64).range(1..))]
    shards: u64,

    /// `--long-poll-timeout-sec`).
    #[arg(long, env = "PICO_LONG_POLL_TIMEOUT_SEC", default_value_t = 25)]
    long_poll_timeout_sec: u64,

    #[arg(long, env = "PICO_SSE_MAX_DURATION_SEC", default_value_t = 55)]
    sse_max_duration_sec: u64,

    /// Seconds between this node's heartbeats.
    #[arg(long, env = "PICO_HEARTBEAT_INTERVAL_SEC", default_value_t = 5)]
    heartbeat_interval_sec: u64,

    /// Seconds a node may miss heartbeats before its partitions fail over.
    #[arg(long, env = "PICO_NODE_TIMEOUT_SEC", default_value_t = 30)]
    node_timeout_sec: u64,

    /// Seconds a starting node waits for its advertised addresses, HTTP and
    /// Kafka, to reach it before it takes partitions. Behind a load
    /// balancer that is when the balancer routes to the node. After this
    /// long it takes them anyway. 0 takes them at once, which is the value
    /// for a node that cannot reach its own advertised addresses.
    #[arg(long, env = "PICO_JOIN_TIMEOUT_SEC", default_value_t = 30)]
    join_timeout_sec: u64,

    /// Consumer groups this node holds in memory at once. Groups without
    /// members are unloaded first.
    #[arg(long, env = "PICO_MAX_GROUPS", default_value_t = 10_000)]
    max_groups: usize,

    /// Bytes of memory this node may use. The caches and buffers below
    /// each take a share of it unless they are set themselves. Default:
    /// the container's limit, or half of the machine's memory without one.
    #[arg(long, env = "PICO_MEMORY")]
    memory: Option<u64>,

    /// Bytes of memory this node keeps for the logs it serves: their most
    /// recent records and producer state. The least recently used logs
    /// are dropped from memory first and read again when needed.
    #[arg(long, env = "PICO_LOG_MEMORY_BYTES")]
    log_memory_bytes: Option<usize>,

    /// Bytes of request bodies and read responses this node holds at once.
    /// A request waits for room before its body is read. A Kafka
    /// connection is not read meanwhile. An HTTP request waits up to a
    /// second and is then answered 503 with `Retry-After`, and so does an
    /// HTTP read for its response. A fetch takes half of it at most, and
    /// one that finds no room in its wait time is answered without
    /// records and with a throttle time.
    #[arg(long, env = "PICO_REQUEST_MEMORY_BYTES")]
    request_memory_bytes: Option<u64>,

    /// Client connections this node keeps open, HTTP and Kafka together.
    /// When all are in use, the connection that has had nothing in flight
    /// for longest is closed to take a new one, and when every connection
    /// has a request in flight a new one waits to be accepted. Default: 5 %
    /// of `--memory` at 32 KiB a connection, and under the open-file limit.
    #[arg(long, env = "PICO_MAX_CONNECTIONS")]
    max_connections: Option<usize>,

    /// Seconds a client connection may have nothing in flight before the
    /// node closes it. A long poll, an event stream and a waiting fetch are
    /// in flight.
    #[arg(long, env = "PICO_CONNECTION_IDLE_TIMEOUT_SEC", default_value_t = 600)]
    connection_idle_timeout_sec: u64,

    /// How appends are made durable before they are acknowledged. `wal`
    /// writes one WAL object for the whole node per flush and uploads data
    /// objects later. `direct` writes each shard's data object straight
    /// away and keeps no WAL, at one write per shard with records. `auto`
    /// writes directly only where that costs no more writes than the WAL.
    #[arg(long, env = "PICO_WRITE_PATH", value_enum, default_value = "wal")]
    write_path: WritePathArg,

    #[arg(long, env = "PICO_MAX_CHUNK_SIZE", default_value_t = 64 * 1024)]
    max_chunk_size: usize,

    /// Cap on a single request body. Oversized bodies get `413`.
    #[arg(long, env = "PICO_MAX_REQUEST_SIZE", default_value_t = 32 * 1024 * 1024)]
    max_request_size: usize,

    /// Seconds to fail readiness before closing listeners, so a load balancer
    #[arg(long, env = "PICO_SHUTDOWN_DRAIN_SEC", default_value_t = 0)]
    shutdown_drain_sec: u64,

    /// Seconds to wait for open connections once the listeners stop
    /// accepting. After that the node stops waiting and hands off its
    /// streams, so a stalled client cannot hold up the handoff.
    #[arg(long, env = "PICO_SHUTDOWN_TIMEOUT_SEC", default_value_t = 10)]
    shutdown_timeout_sec: u64,

    /// Accept queue depth for the listeners. The kernel clamps it to
    /// `somaxconn` (128 on macOS, 4096 on current Linux).
    #[arg(long, env = "PICO_BACKLOG", default_value_t = 1024)]
    backlog: i32,

    /// Bytes of records kept in memory until they are uploaded as data
    /// objects. Appends wait while it is full. Default: 20 % of `--memory`.
    #[arg(long, env = "PICO_WAL_CACHE_SIZE")]
    wal_cache_size: Option<u64>,

    /// Bytes of data blocks read back from objects and kept in memory.
    /// Default: 10 % of `--memory`.
    #[arg(long, env = "PICO_BLOCK_CACHE_SIZE")]
    block_cache_size: Option<u64>,

    /// Bytes of object index blocks kept in memory, across all shards.
    /// Default: 5 % of `--memory`.
    #[arg(long, env = "PICO_INDEX_CACHE_SIZE")]
    index_cache_size: Option<u64>,

    /// Stream handles kept open. The least recently used idle ones are
    /// closed over this, and a stream is opened again when next used.
    #[arg(long, env = "PICO_MAX_OPEN_STREAMS")]
    max_open_streams: Option<usize>,

    /// Upload the records in memory as data objects once this many bytes
    /// wait. Default: a quarter of the log cache's share of `--memory`,
    /// between 16 MiB and 256 MiB.
    #[arg(long, env = "PICO_WAL_UPLOAD_THRESHOLD")]
    wal_upload_threshold: Option<u64>,

    /// Upload buffered WAL this often even below the threshold. 0 disables it.
    #[arg(long, env = "PICO_WAL_UPLOAD_INTERVAL_MS")]
    wal_upload_interval_ms: Option<u64>,

    /// How long an append that arrives alone waits for the WAL flush that
    /// makes it durable. Under load a flush goes earlier, once
    /// `--wal-flush-bytes` wait. Default 250.
    #[arg(long, env = "PICO_WAL_FLUSH_INTERVAL_MS")]
    wal_flush_interval_ms: Option<u64>,

    /// Flush the WAL early once this many bytes wait. Default 4 MiB.
    #[arg(long, env = "PICO_WAL_FLUSH_BYTES")]
    wal_flush_bytes: Option<u64>,

    /// The least time between two WAL flushes that `--wal-flush-bytes`
    /// brings on. It caps the writes to object storage a busy node makes.
    /// Default 50.
    #[arg(long, env = "PICO_WAL_MIN_FLUSH_INTERVAL_MS")]
    wal_min_flush_interval_ms: Option<u64>,

    /// `off` leaves requests open and refuses non-loopback binds.
    #[arg(long, value_enum, env = "PICO_AUTH", default_value_t = AuthArg::Off)]
    auth: AuthArg,

    /// Permit non-loopback binds with auth off, when something else guards
    /// the network.
    #[arg(long, env = "PICO_INSECURE_ALLOW_REMOTE")]
    insecure_allow_remote: bool,

    /// Root token (wire form) seeded at startup. Idempotent across restarts,
    /// a different stored token under the same id fails startup.
    #[arg(long, env = "PICO_AUTH_BOOTSTRAP_TOKEN")]
    auth_bootstrap_token: Option<String>,

    /// Read the bootstrap token from this file instead.
    #[arg(
        long,
        env = "PICO_AUTH_BOOTSTRAP_TOKEN_FILE",
        conflicts_with = "auth_bootstrap_token"
    )]
    auth_bootstrap_token_file: Option<PathBuf>,

    /// PEM certificate chain served by every listener. Turns on TLS: HTTPS
    /// for the stream and admin listeners, SASL_SSL or SSL for Kafka. The
    /// file is reread every minute, so a renewed certificate needs no
    /// restart.
    #[arg(long, env = "PICO_TLS_CERTIFICATE", requires = "tls_key")]
    tls_certificate: Option<PathBuf>,

    /// PEM private key for `--tls-certificate`.
    #[arg(long, env = "PICO_TLS_KEY", requires = "tls_certificate")]
    tls_key: Option<PathBuf>,

    /// PEM file of CA certificates this node trusts, on top of the system's,
    /// when it calls another node's admin listener. Needed when node
    /// certificates come from a private CA.
    #[arg(long, env = "PICO_TLS_CA_CERTIFICATE")]
    tls_ca_certificate: Option<PathBuf>,

    /// Seconds a client has to finish its TLS handshake.
    #[arg(long, env = "PICO_TLS_HANDSHAKE_TIMEOUT_SEC", default_value_t = 10)]
    tls_handshake_timeout_sec: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum AuthArg {
    Off,
    Required,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum WritePathArg {
    Wal,
    Direct,
    Auto,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RoutingArg {
    Redirect,
    Local,
}

impl ServeArgs {
    /// `protocol` is the global `--protocol` flag: which HTTP frontend to
    /// serve. Kafka is a listener, not a frontend choice, so `--protocol
    /// kafka` is rejected here.
    pub fn into_config(
        self,
        protocol: ProtocolArg,
    ) -> Result<ServerConfig, Box<dyn std::error::Error>> {
        let http_protocol = match protocol {
            ProtocolArg::Pico => HttpProtocol::Pico,
            ProtocolArg::Ds => HttpProtocol::Ds,
            ProtocolArg::Kafka => {
                return Err(
                    "`serve` takes --protocol pico or ds; the Kafka listener is always on".into(),
                );
            }
        };
        let defaults = ServerConfig::default();
        let flush_bytes = self.wal_flush_bytes.unwrap_or(WAL_FLUSH_BYTES);
        let limits = match self.memory {
            Some(total) => MemoryLimits::given(total, flush_bytes),
            None => MemoryLimits::detect(flush_bytes),
        };
        tracing::info!(
            bytes = limits.total,
            source = limits.source.as_str(),
            "memory this node is sized for"
        );

        let bootstrap_token = match (self.auth_bootstrap_token, self.auth_bootstrap_token_file) {
            (token @ Some(_), None) => token,
            (None, Some(path)) => Some(
                std::fs::read_to_string(&path)
                    .map_err(|e| format!("read bootstrap token file {}: {e}", path.display()))?
                    .trim()
                    .to_owned(),
            ),
            (None, None) => None,
            (Some(_), Some(_)) => unreachable!("clap conflicts_with"),
        };

        let mut config = ServerConfig {
            node_id: match self.node_id {
                NodeIdArg::Given(node_id) => Some(node_id),
                NodeIdArg::Auto => None,
            },
            node_epoch: defaults.node_epoch,
            addr: self.listen,
            admin_addr: (!self.no_admin).then_some(self.admin_listen),
            advertised_url: self.http_address,
            admin_url: self.admin_address,
            http_protocol,
            kafka: KafkaConfig {
                listen: self.kafka_listen,
                advertise: self.kafka_advertise,
            },
            meta_backend: MetaBackend::parse(&self.meta_url)?,
            storage_uri: self.storage,
            wal_uri: self.wal,
            wal_flush: defaults.wal_flush,
            cluster_id: self.cluster_id,
            routing_mode: match self.routing {
                RoutingArg::Redirect => RoutingMode::Redirect,
                RoutingArg::Local => RoutingMode::LocalAlways,
            },
            slots: self.slots,
            shards: self.shards,
            long_poll_timeout: Duration::from_secs(self.long_poll_timeout_sec),
            sse_max_duration: Duration::from_secs(self.sse_max_duration_sec),
            heartbeat_interval: Duration::from_secs(self.heartbeat_interval_sec),
            node_timeout: Duration::from_secs(self.node_timeout_sec),
            join_timeout: (self.join_timeout_sec > 0)
                .then(|| Duration::from_secs(self.join_timeout_sec)),
            max_groups: self.max_groups,
            log_memory_bytes: defaults.log_memory_bytes,
            metadata_cache_bytes: defaults.metadata_cache_bytes,
            request_memory_bytes: defaults.request_memory_bytes,
            max_connections: defaults.max_connections,
            connection_idle_timeout: Duration::from_secs(self.connection_idle_timeout_sec),
            write_path: match self.write_path {
                WritePathArg::Wal => WritePathMode::Wal,
                WritePathArg::Direct => WritePathMode::Direct,
                WritePathArg::Auto => WritePathMode::Auto,
            },
            max_chunk_size: self.max_chunk_size,
            max_request_size: self.max_request_size,
            shutdown_drain: Duration::from_secs(self.shutdown_drain_sec),
            shutdown_timeout: Duration::from_secs(self.shutdown_timeout_sec),
            backlog: self.backlog,
            auth_mode: match self.auth {
                AuthArg::Off => AuthMode::Off,
                AuthArg::Required => AuthMode::Required,
            },
            insecure_allow_remote: self.insecure_allow_remote,
            bootstrap_token,
            tls: self
                .tls_certificate
                .zip(self.tls_key)
                .map(|(certificate, key)| TlsConfig {
                    handshake_timeout: Duration::from_secs(self.tls_handshake_timeout_sec),
                    ..TlsConfig::new(certificate, key)
                }),
            tls_ca_certificate: self.tls_ca_certificate,
            engine: defaults.engine,
        };
        limits.apply(&mut config);

        if let Some(ms) = self.wal_flush_interval_ms {
            config.wal_flush.interval = Setting::Given(Duration::from_millis(ms));
        }
        if let Some(bytes) = self.wal_flush_bytes {
            config.wal_flush.bytes = Setting::Given(bytes);
        }
        if let Some(ms) = self.wal_min_flush_interval_ms {
            config.wal_flush.min_interval = Setting::Given(Duration::from_millis(ms));
        }

        if let Some(bytes) = self.log_memory_bytes {
            config.log_memory_bytes = bytes;
        }
        if let Some(bytes) = self.request_memory_bytes {
            config.request_memory_bytes = bytes;
        }
        if let Some(count) = self.max_connections {
            config.max_connections = count;
        }
        if let Some(bytes) = self.wal_cache_size {
            config.engine.wal_cache_size = bytes;
        }
        if let Some(bytes) = self.wal_upload_threshold {
            config.engine.wal_upload_threshold = bytes;
        }
        if let Some(ms) = self.wal_upload_interval_ms {
            config.engine.wal_upload_interval_ms = ms;
        }
        if let Some(bytes) = self.block_cache_size {
            config.engine.block_cache_size = bytes;
        }
        if let Some(bytes) = self.index_cache_size {
            config.engine.index_cache_size = bytes;
        }
        if let Some(count) = self.max_open_streams {
            config.engine.max_open_streams = count;
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use clap::Command;

    use super::*;

    #[test]
    fn a_node_id_is_a_number_or_auto() {
        assert_eq!("7".parse(), Ok(NodeIdArg::Given(7)));
        assert_eq!("auto".parse(), Ok(NodeIdArg::Auto));
        assert!("seven".parse::<NodeIdArg>().is_err());
    }

    #[test]
    fn every_flag_has_an_environment_variable() {
        let command = ServeArgs::augment_args(Command::new("serve"));

        let missing: Vec<_> = command
            .get_arguments()
            .filter(|arg| arg.get_env().is_none())
            .map(|arg| arg.get_id().to_string())
            .collect();
        assert!(missing.is_empty(), "flags without PICO_*: {missing:?}");
    }
}
