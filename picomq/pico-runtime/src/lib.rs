//! Assemble a `ServerConfig` into a running node: metadata store, storage, engine, listeners.

pub mod config;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use picomq_auth::{AccessToken, Scope, TokenRecord, TokenStore, Verifier};
use picomq_http::forward::{Forward, ForwardError};
use picomq_http::{RunningServer, ServeOptions};
use picomq_listener::{Listener, Tls};
use picomq_metadata::{CommandSink, MetadataLifecycle, ObjectCleaner};
use picomq_metrics::{ListenerKind, Metrics};
use picomq_server::wal::{DiskWal, ObjectWal, Wal, WalKind};
use picomq_server::{KvTokenStore, NodeConfig, PicoNode};
use picomq_sql::{
    LeaseConfig, LeaseKeeper, MetaStore, PgStore, SqlSink, SqlSinkConfig, SqliteStore,
};
use s3stream::{IdUri, ObjectStorageTrait, ObjectStoreAdapter};

pub use config::{AuthMode, KafkaConfig, MetaBackend, ServerConfig};
pub use picomq_listener::TlsConfig;

/// (`MetadataLifecycle`).
const LIFECYCLE_TICK: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("metadata store: {0}")]
    Store(#[from] picomq_sql::StoreError),
    #[error("metadata log: {0}")]
    MetadataLog(#[from] picomq_sql::SqlSinkError),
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
    #[error("node timeout {timeout:?} must exceed a non-zero heartbeat interval {interval:?}")]
    Liveness {
        interval: Duration,
        timeout: Duration,
    },
    #[error(
        "set wal_upload_interval on the server config, not engine.wal_upload_interval_ms ({interval_ms} ms)"
    )]
    EngineUploadInterval { interval_ms: u64 },
    #[error("release: {0}")]
    Release(#[source] picomq_server::ServiceError),
    #[error("disk WAL: {0}")]
    DiskWal(#[source] std::io::Error),
    #[error("tls: {0}")]
    Tls(#[from] picomq_listener::TlsError),
    #[error("tls ca certificate {path}: {reason}")]
    CaCertificate { path: PathBuf, reason: String },
    #[error("forwarding: {0}")]
    Forward(#[from] ForwardError),
}

/// A running PicoMQ process: metadata log, node, background maintenance and
/// the HTTP listeners.
pub struct PicoServer {
    server: RunningServer,
    kafka_addr: std::net::SocketAddr,
    kafka: tokio::task::JoinHandle<()>,
    lease: LeaseKeeper,
    lifecycle: tokio::task::JoinHandle<()>,
    token_expiry: tokio::task::JoinHandle<()>,
    ttl_sweep: tokio::task::JoinHandle<()>,
    retention_sweep: tokio::task::JoinHandle<()>,
    failover: tokio::task::JoinHandle<()>,
    takeover: tokio::task::JoinHandle<()>,
    compaction_check: tokio::task::JoinHandle<()>,
    /// Kept alive for the process lifetime: dropping it aborts the log's
    /// flusher/tailer tasks, so it must outlive the node.
    sink: Arc<SqlSink>,
}

/// Open the metadata log, start the node, and serve the configured listeners,
/// in that order: metadata first (a node must be registered before it can
/// own streams), then storage and the engine, then listeners.
pub async fn start(config: ServerConfig) -> Result<PicoServer, RuntimeError> {
    let metrics = Metrics::install();
    picomq_kafka::name_operations();

    if config.heartbeat_interval.is_zero() || config.node_timeout <= config.heartbeat_interval {
        return Err(RuntimeError::Liveness {
            interval: config.heartbeat_interval,
            timeout: config.node_timeout,
        });
    }
    if config.engine.wal_upload_interval_ms != 0 {
        return Err(RuntimeError::EngineUploadInterval {
            interval_ms: config.engine.wal_upload_interval_ms,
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

    let store = open_store(&config.meta_backend).await?;
    let (sink, views) = SqlSink::open(store.clone(), SqlSinkConfig::default()).await?;
    let sink = Arc::new(sink);

    let storage_uri = config.storage_uri.clone();
    let object_storage = open_bucket(&storage_uri)?;

    let engine = s3stream::Config {
        cluster_id: config.cluster_id.clone(),
        node_id: u32::try_from(config.node_id).unwrap_or_default(),
        node_epoch: u64::try_from(config.node_epoch).unwrap_or_default(),
        data_buckets: vec![storage_uri],
        wal_config: config.wal_uri(),
        wal_upload_interval_ms: picomq_common::millis(config.wal_upload_interval()),
        ..config.engine.clone()
    };
    let forward = forward(config.tls_ca_certificate.as_deref())?;
    // Bind before node registration so a default advertise (port 0 configs)
    // carries the real bound port.
    let kafka_tls = config.tls.clone().map(Tls::load).transpose()?;
    let http_tls = kafka_tls.as_ref().map(|tls| tls.alpn(picomq_http::ALPN));
    let bind = |kind, addr, tls: &Option<Tls>| {
        Listener::bind(kind, addr, config.backlog, tls.clone())
            .map_err(|source| RuntimeError::Bind { addr, source })
    };
    let http_listener = bind(ListenerKind::Stream, config.addr, &http_tls)?;
    let http_bound = http_listener.local_addr();
    let admin_listener = config
        .admin_addr
        .map(|addr| bind(ListenerKind::Admin, addr, &http_tls))
        .transpose()?;
    let kafka_listener = bind(ListenerKind::Kafka, config.kafka.listen, &kafka_tls)?;
    let kafka_addr = kafka_listener.local_addr();
    let kafka_advertise = config
        .kafka
        .advertise
        .clone()
        .unwrap_or_else(|| kafka_addr.to_string());
    let mut protocol_addresses = std::collections::BTreeMap::from([(
        picomq_kafka::PROTOCOL_NAME.to_owned(),
        kafka_advertise,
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
        max_groups: config.max_groups,
        engine,
    };
    let wal = open_wal(&config)?;
    let node = PicoNode::start(
        node_config,
        sink.clone() as Arc<dyn CommandSink>,
        views,
        object_storage.clone(),
        wal,
    )
    .await?;
    let node = Arc::new(node);

    if let Some(wire) = &config.bootstrap_token {
        bootstrap_token(node.tokens().store().as_ref(), wire).await?;
    }

    let lease = LeaseKeeper::spawn(
        store,
        format!("node-{}-{}", config.node_id, config.node_epoch),
        LeaseConfig::default(),
    );
    let lifecycle = Arc::new(MetadataLifecycle::new(
        node.metadata().clone(),
        Arc::new(ObjectCleaner::new(
            node.metadata().clone(),
            Some(object_storage),
        )),
        LIFECYCLE_TICK,
    ))
    .drive(lease.leadership());
    let token_expiry = node
        .tokens()
        .spawn_expiry_loop(lease.leadership(), LIFECYCLE_TICK);
    let ttl_sweep = node
        .topics()
        .spawn_ttl_sweep(lease.leadership(), LIFECYCLE_TICK);
    let failover = node.spawn_failover(lease.leadership(), LIFECYCLE_TICK);
    let takeover = node.spawn_takeover(lease.leadership(), LIFECYCLE_TICK);
    let retention_sweep = node.topics().spawn_retention_sweep(LIFECYCLE_TICK);
    let compaction_check = node
        .service()
        .streams()
        .spawn_compaction_check(LIFECYCLE_TICK);

    let authorizer = match config.auth_mode {
        AuthMode::Required => Some(node.authorizer()),
        AuthMode::Off => None,
    };
    let kafka = spawn_kafka(&config, &node, authorizer.clone(), kafka_listener);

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
            metrics: Some(metrics),
            leadership: Some(lease.leadership()),
            authorizer,
        },
    )
    .await;

    Ok(PicoServer {
        server,
        kafka_addr,
        kafka,
        lease,
        lifecycle,
        token_expiry,
        ttl_sweep,
        retention_sweep,
        failover,
        takeover,
        compaction_check,
        sink,
    })
}

fn spawn_kafka(
    config: &ServerConfig,
    node: &Arc<PicoNode>,
    authorizer: Option<Arc<picomq_auth::Authorizer>>,
    listener: Listener,
) -> tokio::task::JoinHandle<()> {
    let broker = Arc::new(picomq_kafka::BrokerContext::new(node, authorizer));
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
async fn bootstrap_token(store: &KvTokenStore, wire: &str) -> Result<(), RuntimeError> {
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

fn open_wal(config: &ServerConfig) -> Result<Arc<dyn Wal>, RuntimeError> {
    let location = config.wal_uri();

    Ok(match WalKind::of(&location) {
        WalKind::Object => Arc::new(ObjectWal::new(
            &config.cluster_id,
            &location,
            open_bucket(&location)?,
        )),
        WalKind::Disk => {
            let host = s3stream::disk::current_host().map_err(RuntimeError::DiskWal)?;

            Arc::new(DiskWal::new(&config.cluster_id, &location, host))
        }
    })
}

fn open_bucket(uri: &str) -> Result<Arc<dyn ObjectStorageTrait>, RuntimeError> {
    Ok(Arc::new(open_adapter(uri)?))
}

pub async fn release_through_metadata(
    backend: &MetaBackend,
    node_id: i32,
) -> Result<picomq_server::Released, RuntimeError> {
    let store = open_store(backend).await?;
    let (sink, views) = SqlSink::open(store, SqlSinkConfig::default()).await?;

    picomq_server::release_through_metadata(&sink, &views, node_id)
        .await
        .map_err(RuntimeError::Release)
}

async fn open_store(backend: &MetaBackend) -> Result<Arc<dyn MetaStore>, RuntimeError> {
    Ok(match backend {
        MetaBackend::Sqlite(None) => Arc::new(SqliteStore::memory().await?),
        MetaBackend::Sqlite(Some(path)) => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|source| RuntimeError::DataDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
            Arc::new(SqliteStore::open(path).await?)
        }
        MetaBackend::Postgres(url) => Arc::new(PgStore::connect(url).await?),
    })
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

    pub fn fenced(&self) -> tokio::sync::watch::Receiver<bool> {
        self.server.node().fenced()
    }

    pub async fn shutdown(self) {
        self.kafka.abort();
        self.lifecycle.abort();
        self.token_expiry.abort();
        self.ttl_sweep.abort();
        self.retention_sweep.abort();
        self.failover.abort();
        self.takeover.abort();
        self.compaction_check.abort();
        self.server.shutdown().await;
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
