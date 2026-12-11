//! Assemble a `ServerConfig` into a running node: metadata store, storage, engine, listeners.

pub mod config;
mod join;
pub mod memory;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use picomq_auth::{AccessToken, Scope, TokenRecord, TokenStore, Verifier};
use picomq_http::forward::{Forward, ForwardError};
use picomq_http::{RunningServer, ServeOptions};
use picomq_listener::{Connections, Listener, Tls};
use picomq_metadata::{
    CommandSink, DurableConfig, DurableSink, Lease, LeaseConfig, LeaseKeeper, Store, StoreError,
};
use picomq_metrics::{ListenerKind, Metrics};
use picomq_server::wal::ObjectWal;
use picomq_server::{CatalogTokenStore, NodeConfig, PicoNode, Task};
use picomq_sql::SqlStore;
use s3stream::{IdUri, ObjectStorageTrait, ObjectStoreAdapter};

pub use config::{AuthMode, KafkaConfig, MetaBackend, ServerConfig};
pub use memory::{MemoryLimits, WAL_FLUSH_BYTES, WAL_MIN_FLUSH_INTERVAL};
pub use picomq_listener::TlsConfig;
pub use picomq_server::wal::{Flush, Setting};
pub use picomq_server::{NodeState, WritePathMode};

/// How long the file of an object a shard dropped is kept, so a node that
/// learns of the rewrite late can still read it.
const REMOVED_GRACE: Duration = Duration::from_secs(30);
const LIFECYCLE_TICK: Duration = Duration::from_secs(1);
const BALANCE_TICK: Duration = Duration::from_secs(1);
const TASK_STOP_TIMEOUT: Duration = Duration::from_secs(30);
const PURGE_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Store(#[from] picomq_metadata::StoreError),
    #[error("object storage: {0}")]
    Storage(#[from] s3stream::ObjectError),
    #[error("node startup: {0}")]
    Node(#[from] picomq_server::ServiceError),
    #[error("bind {addr}: {source}")]
    Bind {
        addr: std::net::SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("create data directory {path}: {source}")]
    DataDir {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "refusing non-loopback bind {addr} on an unauthenticated listener: run with auth required, bind loopback, or pass --insecure-allow-remote"
    )]
    InsecureBind { addr: std::net::SocketAddr },
    #[error("bootstrap token: {0}")]
    BootstrapToken(#[from] picomq_auth::AuthError),
    #[error("bootstrap token {id:?} conflicts with a stored token of the same id")]
    BootstrapConflict { id: String },
    #[error("node id {node_id} is negative")]
    NodeId { node_id: i32 },
    #[error("node timeout {timeout:?} must exceed a non-zero heartbeat interval {interval:?}")]
    Liveness {
        interval: Duration,
        timeout: Duration,
    },
    #[error("tls: {0}")]
    Tls(#[from] picomq_listener::TlsError),
    #[error("tls ca certificate {path}: {reason}")]
    CaCertificate { path: PathBuf, reason: String },
    #[error("forwarding: {0}")]
    Forward(#[from] ForwardError),
}

/// A running PicoMQ process: metadata store, node, background maintenance and
/// the HTTP listeners.
pub struct PicoServer {
    server: RunningServer,
    join: Option<tokio::task::JoinHandle<()>>,
    kafka_addr: std::net::SocketAddr,
    kafka: tokio::task::JoinHandle<()>,
    lease: LeaseKeeper,
    sweep: tokio::task::JoinHandle<()>,
    token_expiry: tokio::task::JoinHandle<()>,
    ttl_sweep: tokio::task::JoinHandle<()>,
    failover: Task,
    balance: Task,
    purge: tokio::task::JoinHandle<()>,
    /// Kept alive for the process lifetime: dropping it aborts the sink's
    /// flusher/tailer tasks, so it must outlive the node.
    sink: Arc<DurableSink>,
}

/// Open the metadata store, start the node, and serve the configured listeners,
/// in that order: metadata first (a node must be registered before it can
/// own streams), then storage and the engine, then listeners.
pub async fn start(config: ServerConfig) -> Result<PicoServer, RuntimeError> {
    let metrics = Metrics::install();
    picomq_kafka::name_operations();

    if let Some(node_id) = config.node_id.filter(|node_id| *node_id < 0) {
        return Err(RuntimeError::NodeId { node_id });
    }

    if config.heartbeat_interval.is_zero() || config.node_timeout <= config.heartbeat_interval {
        return Err(RuntimeError::Liveness {
            interval: config.heartbeat_interval,
            timeout: config.node_timeout,
        });
    }

    if !config.insecure_allow_remote {
        let auth_off = config.auth_mode == AuthMode::Off;
        for addr in [
            auth_off.then_some(config.addr),
            auth_off.then_some(config.admin_addr).flatten(),
            auth_off.then_some(config.kafka.listen),
        ]
        .into_iter()
        .flatten()
        {
            if !addr.ip().is_loopback() {
                return Err(RuntimeError::InsecureBind { addr });
            }
        }
    }

    let (store, lease) = open_store(&config.meta_backend).await?;
    let durable = DurableConfig {
        cache_bytes: config.metadata_cache_bytes,
        ..DurableConfig::default()
    };
    let (sink, lookup) = DurableSink::open(store, durable).await?;
    let sink = Arc::new(sink);

    let storage_uri = config.storage_uri.clone();
    let object_storage = open_bucket(&storage_uri)?;

    let engine = s3stream::Config {
        cluster_id: config.cluster_id.clone(),
        data_buckets: vec![storage_uri],
        wal_config: config.wal_uri(),
        ..config.engine.clone()
    };
    let forward = forward(config.tls_ca_certificate.as_deref())?;
    // Bind before node registration so a default advertise (port 0 configs)
    // carries the real bound port.
    let kafka_tls = config.tls.clone().map(Tls::load).transpose()?;
    let http_tls = kafka_tls.as_ref().map(|tls| tls.alpn(picomq_http::ALPN));
    let connections = Connections::new(config.max_connections, config.connection_idle_timeout);
    let bind = |kind, addr, tls: &Option<Tls>, connections: Option<&Arc<Connections>>| {
        Listener::bind_limited(
            kind,
            addr,
            config.backlog,
            tls.clone(),
            connections.cloned(),
        )
        .map_err(|source| RuntimeError::Bind { addr, source })
    };
    let clients = Some(&connections);
    let http_listener = bind(ListenerKind::Stream, config.addr, &http_tls, clients)?;
    let http_bound = http_listener.local_addr();
    let admin_listener = config
        .admin_addr
        .map(|addr| bind(ListenerKind::Admin, addr, &http_tls, None))
        .transpose()?;
    let kafka_listener = bind(
        ListenerKind::Kafka,
        config.kafka.listen,
        &kafka_tls,
        clients,
    )?;
    let kafka_addr = kafka_listener.local_addr();
    let kafka_advertise = config
        .kafka
        .advertise
        .clone()
        .unwrap_or_else(|| kafka_addr.to_string());
    let mut protocol_addresses = std::collections::BTreeMap::from([(
        picomq_kafka::PROTOCOL_NAME.to_owned(),
        kafka_advertise.clone(),
    )]);
    if let Some(admin) = &admin_listener {
        protocol_addresses.insert(
            picomq_http::admin::PROTOCOL_NAME.to_owned(),
            config.admin_url(admin.local_addr()),
        );
    }
    let node_config = NodeConfig {
        node_id: config.node_id,
        node_epoch: config.node_epoch,
        http_address: config.advertised_url(http_bound),
        slots: config.slots,
        protocol_addresses,
        cluster_id: config.cluster_id.clone(),
        heartbeat_interval: config.heartbeat_interval,
        node_timeout: config.node_timeout,
        joining: config.join_timeout.is_some(),
        max_groups: config.max_groups,
        log_memory_bytes: config.log_memory_bytes,
        request_memory_bytes: config.request_memory_bytes,
        write_path: config.write_path,
        shards: config.shards,
        engine,
    };
    let wal_uri = config.wal_uri();
    let mut wal = ObjectWal::new(&node_config.cluster_id, &wal_uri, open_bucket(&wal_uri)?);
    wal.flush = config.wal_flush;
    let node = PicoNode::start(
        node_config,
        sink.clone() as Arc<dyn CommandSink>,
        lookup,
        object_storage.clone(),
        Arc::new(wal),
    )
    .await?;
    let node = Arc::new(node);

    if let Some(wire) = &config.bootstrap_token {
        bootstrap_token(node.tokens().store().as_ref(), wire).await?;
    }

    let lease = LeaseKeeper::spawn(
        lease,
        format!("node-{}-{}", node.node_id(), node.metadata().node_epoch()),
        LeaseConfig::default(),
    );
    let sweep = node.spawn_sweep(lease.leadership(), LIFECYCLE_TICK, REMOVED_GRACE);
    let token_expiry = node
        .tokens()
        .spawn_expiry_loop(lease.leadership(), LIFECYCLE_TICK);
    let ttl_sweep = node
        .topics()
        .spawn_ttl_sweep(lease.leadership(), LIFECYCLE_TICK);
    let failover = node.spawn_failover(lease.leadership(), LIFECYCLE_TICK);
    let purge = sink.spawn_purge(lease.leadership(), PURGE_INTERVAL);
    let balance = node.spawn_balance(BALANCE_TICK);

    let authorizer = match config.auth_mode {
        AuthMode::Required => Some(node.authorizer()),
        AuthMode::Off => None,
    };
    let kafka_probe = config.join_timeout.map(|_| {
        let probe = picomq_kafka::Probe::new(&node, &kafka_advertise, kafka_tls.is_some());
        Arc::new(probe)
    });
    let http_probe = picomq_http::Probe::new(&node, &config.advertised_url(http_bound));
    let kafka = spawn_kafka(
        &config,
        &node,
        authorizer.clone(),
        kafka_listener,
        kafka_probe.clone(),
    );
    let joining = node.clone();
    let server = picomq_http::serve(
        node,
        http_listener,
        admin_listener,
        ServeOptions {
            protocol: config.http_protocol,
            routing_mode: config.routing_mode,
            long_poll_timeout: config.long_poll_timeout,
            sse_max_duration: config.sse_max_duration,
            max_chunk_size: config.max_chunk_size,
            max_request_size: config.max_request_size,
            shutdown_drain: config.shutdown_drain,
            shutdown_timeout: config.shutdown_timeout,
            forward: Some(forward),
            connections: Some(connections),
            metrics: Some(metrics),
            leadership: Some(lease.leadership()),
            authorizer,
        },
    )
    .await;
    let join = match (config.join_timeout, kafka_probe) {
        (Some(timeout), Some(kafka)) => {
            join::join(joining, vec![Arc::new(http_probe), kafka], timeout).await
        }
        _ => None,
    };

    Ok(PicoServer {
        server,
        join,
        kafka_addr,
        kafka,
        lease,
        sweep,
        token_expiry,
        ttl_sweep,
        failover,
        balance,
        purge,
        sink,
    })
}

fn spawn_kafka(
    config: &ServerConfig,
    node: &Arc<PicoNode>,
    authorizer: Option<Arc<picomq_auth::Authorizer>>,
    listener: Listener,
    probe: Option<Arc<picomq_kafka::Probe>>,
) -> tokio::task::JoinHandle<()> {
    let broker = picomq_kafka::BrokerContext::new(node, authorizer);
    let broker = Arc::new(match probe {
        Some(probe) => broker.with_probe(probe),
        None => broker,
    });
    let listener_config = picomq_kafka::ListenerConfig {
        max_request_bytes: config.max_request_size,
        ..Default::default()
    };
    tracing::info!(bound = %listener.local_addr(), "kafka listener started");
    tokio::spawn(picomq_kafka::KafkaListener::new(listener_config, broker).serve(listener))
}

/// Seed the operator's root token. Idempotent: a restart with the same token
/// is a no-op. A different token under the same id fails startup instead of
/// silently rotating a live credential.
async fn bootstrap_token(store: &CatalogTokenStore, wire: &str) -> Result<(), RuntimeError> {
    let token = AccessToken::parse(wire)?;
    let verifier = Verifier::from_secret(&token.secret);
    let record = TokenRecord {
        id: token.id.clone(),
        verifier,
        scope: Scope::root(),
        created_at_ms: picomq_common::now_ms(),
        issued_by: String::new(),
    };
    if store.put_if_absent(record).await? {
        tracing::info!(id = %token.id, "bootstrap token stored");
        return Ok(());
    }
    let existing = store
        .get(&token.id)
        .await?
        .ok_or_else(|| RuntimeError::BootstrapConflict {
            id: token.id.clone(),
        })?;
    if existing.verifier == verifier && existing.scope == Scope::root() {
        return Ok(());
    }
    Err(RuntimeError::BootstrapConflict { id: token.id })
}

fn open_adapter(uri: &str) -> Result<ObjectStoreAdapter, RuntimeError> {
    let parsed = IdUri::parse(uri)?;
    if parsed.protocol == "file" {
        let path = std::path::PathBuf::from(&parsed.path);
        std::fs::create_dir_all(&path).map_err(|source| RuntimeError::DataDir { path, source })?;
    }
    Ok(ObjectStoreAdapter::from_bucket_uri(uri)?)
}

fn open_bucket(uri: &str) -> Result<Arc<dyn ObjectStorageTrait>, RuntimeError> {
    Ok(Arc::new(open_adapter(uri)?))
}

async fn open_store(
    backend: &MetaBackend,
) -> Result<(Arc<dyn Store>, Arc<dyn Lease>), RuntimeError> {
    let store = match backend {
        MetaBackend::Sqlite(None) => SqlStore::memory().await,
        MetaBackend::Sqlite(Some(path)) => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|source| RuntimeError::DataDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
            SqlStore::sqlite(path).await
        }
        MetaBackend::Postgres(url) => SqlStore::postgres(url).await,
    };

    Ok(shared(store.map_err(StoreError::from)?))
}

fn shared<B: Store + Lease + 'static>(backend: B) -> (Arc<dyn Store>, Arc<dyn Lease>) {
    let backend = Arc::new(backend);
    (backend.clone(), backend)
}

impl PicoServer {
    /// The bound protocol address (resolves a configured port 0).
    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.server.local_addr()
    }

    /// The bound admin address, when the admin listener is enabled.
    pub fn admin_addr(&self) -> Option<std::net::SocketAddr> {
        self.server.admin_addr()
    }

    pub fn base_url(&self) -> &str {
        self.server.base_url()
    }

    pub fn node(&self) -> Arc<PicoNode> {
        self.server.node()
    }

    pub fn kafka_addr(&self) -> std::net::SocketAddr {
        self.kafka_addr
    }

    pub fn state(&self) -> tokio::sync::watch::Receiver<NodeState> {
        self.server.node().state()
    }

    pub async fn shutdown(self) {
        if let Some(join) = &self.join {
            join.abort();
        }
        self.sweep.abort();
        self.token_expiry.abort();
        self.ttl_sweep.abort();
        self.purge.abort();
        self.balance.stop(TASK_STOP_TIMEOUT).await;
        self.failover.stop(TASK_STOP_TIMEOUT).await;

        // Both listeners accept until the drain is over, so a client that
        // still has this node in its metadata is served meanwhile.
        self.server.drain().await;
        self.kafka.abort();
        self.server.stop().await;
        self.lease.shutdown().await;
        drop(self.sink);
    }
}

fn forward(ca_certificate: Option<&Path>) -> Result<Forward, RuntimeError> {
    let Some(path) = ca_certificate else {
        return Ok(Forward::new(None)?);
    };
    let refused = |reason: String| RuntimeError::CaCertificate {
        path: path.to_owned(),
        reason,
    };

    let pem = std::fs::read(path).map_err(|error| refused(error.to_string()))?;
    Forward::new(Some(&pem)).map_err(|error| refused(error.to_string()))
}
