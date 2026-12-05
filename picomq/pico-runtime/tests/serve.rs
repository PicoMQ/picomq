//! Booting a real process configuration: SQLite metadata log, object storage
//! from a bucket URI, admin + protocol listeners. Start the server, drive it
//! over HTTP, restart it.

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use picomq_auth::AccessToken;
use picomq_http::HttpProtocol;
use picomq_listener::testing::Authority;
use picomq_runtime::{AuthMode, KafkaConfig, MetaBackend, RuntimeError, ServerConfig, TlsConfig};

fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// A config with ephemeral ports (HTTP, admin and Kafka), a SQLite log and
/// storage under `dir`.
fn config(dir: &Path, protocol: HttpProtocol, node_epoch: i64) -> ServerConfig {
    ServerConfig {
        node_epoch,
        addr: loopback(),
        admin_addr: Some(loopback()),
        http_protocol: protocol,
        kafka: KafkaConfig::new(loopback()),
        meta_backend: MetaBackend::parse(&format!("sqlite:{}", dir.join("meta.db").display()))
            .unwrap(),
        storage_uri: format!("1@file://{}", dir.join("objects").display()),
        wal_uri: Some(format!("2@file://{}", dir.join("wal").display())),
        engine: s3stream::Config {
            wal_upload_interval_ms: 200,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn pico_protocol_over_a_started_process() {
    let dir = tempfile::tempdir().unwrap();
    let server = picomq_runtime::start(config(dir.path(), HttpProtocol::Pico, 1))
        .await
        .unwrap();
    let http = reqwest::Client::new();
    let base = format!("http://{}", server.local_addr());
    let admin = format!("http://{}", server.admin_addr().unwrap());

    let ready: serde_json::Value = http
        .get(format!("{admin}/ready"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ready["ready"], true, "registered against the SQLite log");

    let url = format!("{base}/streams/orders");
    let created = http
        .put(&url)
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    let appended = http
        .post(&url)
        .header("Content-Type", "text/plain")
        .body("hello-from-pico")
        .send()
        .await
        .unwrap();
    assert_eq!(appended.status(), 200);
    assert_eq!(appended.headers()["Pico-Next-Seq"], "1");

    let read = http.get(format!("{url}?seq=0")).send().await.unwrap();
    assert_eq!(read.status(), 200);
    let records: serde_json::Value = read.json().await.unwrap();
    assert_eq!(records[0]["seq"], 0);
    assert_eq!(records[0]["body"], "hello-from-pico");

    server.shutdown().await;
}

#[tokio::test]
async fn ds_protocol_over_a_started_process() {
    let dir = tempfile::tempdir().unwrap();
    let server = picomq_runtime::start(config(dir.path(), HttpProtocol::Ds, 1))
        .await
        .unwrap();
    let http = reqwest::Client::new();
    let url = format!("http://{}/streams/events", server.local_addr());

    let created = http
        .put(&url)
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    // The Durable Streams protocol acks an append with 204 + the new offset.
    let appended = http
        .post(&url)
        .header("Content-Type", "text/plain")
        .body("hello-from-ds")
        .send()
        .await
        .unwrap();
    assert_eq!(appended.status(), 204);

    let read = http.get(format!("{url}?offset=-1")).send().await.unwrap();
    assert_eq!(read.status(), 200);
    assert_eq!(read.text().await.unwrap(), "hello-from-ds");

    server.shutdown().await;
}

/// ApiVersions v0 request framed by hand (api_key, version, correlation id,
/// null client id); returns the response body.
async fn kafka_api_versions(addr: SocketAddr) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut frame = Vec::new();
    frame.extend_from_slice(&18i16.to_be_bytes());
    frame.extend_from_slice(&0i16.to_be_bytes());
    frame.extend_from_slice(&77i32.to_be_bytes());
    frame.extend_from_slice(&(-1i16).to_be_bytes());
    let mut request = (frame.len() as i32).to_be_bytes().to_vec();
    request.extend_from_slice(&frame);

    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket.write_all(&request).await.unwrap();
    let mut len = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(2), socket.read_exact(&mut len))
        .await
        .unwrap()
        .unwrap();
    let mut body = vec![0u8; i32::from_be_bytes(len) as usize];
    socket.read_exact(&mut body).await.unwrap();
    body
}

/// The Kafka listener runs alongside whichever HTTP protocol is mounted: it
/// answers ApiVersions while the HTTP data router and admin surface serve.
#[tokio::test]
async fn kafka_listener_runs_alongside_each_http_protocol() {
    for protocol in [HttpProtocol::Pico, HttpProtocol::Ds] {
        let dir = tempfile::tempdir().unwrap();
        let server = picomq_runtime::start(config(dir.path(), protocol, 1))
            .await
            .unwrap();
        let kafka_addr = server.kafka_addr();

        let body = kafka_api_versions(kafka_addr).await;
        assert_eq!(&body[..4], &77i32.to_be_bytes());

        let http = reqwest::Client::new();
        let admin = format!("http://{}", server.admin_addr().unwrap());
        let ready: serde_json::Value = http
            .get(format!("{admin}/ready"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ready["ready"], true);

        let created = http
            .put(format!("http://{}/streams/orders", server.local_addr()))
            .header("Content-Type", "text/plain")
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), 201, "{protocol:?} data router mounted");

        server.shutdown().await;
    }
}

#[tokio::test]
async fn liveness_settings_are_validated() {
    let dir = tempfile::tempdir().unwrap();

    let mut silent = config(dir.path(), HttpProtocol::Pico, 1);
    silent.heartbeat_interval = Duration::ZERO;
    let mut impatient = config(dir.path(), HttpProtocol::Pico, 1);
    impatient.node_timeout = impatient.heartbeat_interval;

    for refused in [silent, impatient] {
        assert!(matches!(
            picomq_runtime::start(refused).await,
            Err(RuntimeError::Liveness { .. })
        ));
    }
}

#[tokio::test]
async fn a_block_wal_needs_a_zone() {
    let dir = tempfile::tempdir().unwrap();
    let config = ServerConfig {
        wal_uri: Some("0@block:///dev/disk/by-id/wal".into()),
        ..config(dir.path(), HttpProtocol::Pico, 1)
    };

    let refused = picomq_runtime::start(config).await.err().unwrap();

    assert!(matches!(refused, RuntimeError::Zone), "{refused}");
}

#[tokio::test]
async fn auth_off_refuses_non_loopback_binds() {
    let dir = tempfile::tempdir().unwrap();
    let mut refused = config(dir.path(), HttpProtocol::Pico, 1);
    refused.addr = SocketAddr::from(([0, 0, 0, 0], 0));
    assert!(matches!(
        picomq_runtime::start(refused).await,
        Err(RuntimeError::InsecureBind { .. })
    ));

    let mut refused_admin = config(dir.path(), HttpProtocol::Pico, 1);
    refused_admin.admin_addr = Some(SocketAddr::from(([0, 0, 0, 0], 0)));
    assert!(matches!(
        picomq_runtime::start(refused_admin).await,
        Err(RuntimeError::InsecureBind { .. })
    ));

    let mut refused_kafka = config(dir.path(), HttpProtocol::Pico, 1);
    refused_kafka.kafka = KafkaConfig::new(SocketAddr::from(([0, 0, 0, 0], 0)));
    assert!(matches!(
        picomq_runtime::start(refused_kafka).await,
        Err(RuntimeError::InsecureBind { .. })
    ));
}

#[tokio::test]
async fn auth_required_permits_non_loopback_binds() {
    let dir = tempfile::tempdir().unwrap();
    let mut allowed = config(dir.path(), HttpProtocol::Pico, 1);
    allowed.auth_mode = AuthMode::Required;
    allowed.addr = SocketAddr::from(([0, 0, 0, 0], 0));
    allowed.admin_addr = Some(SocketAddr::from(([0, 0, 0, 0], 0)));
    allowed.kafka = KafkaConfig::new(SocketAddr::from(([0, 0, 0, 0], 0)));
    let server = picomq_runtime::start(allowed).await.unwrap();
    server.shutdown().await;
}

#[tokio::test]
async fn insecure_allow_remote_permits_non_loopback_binds() {
    let dir = tempfile::tempdir().unwrap();
    let mut allowed = config(dir.path(), HttpProtocol::Pico, 1);
    allowed.addr = SocketAddr::from(([0, 0, 0, 0], 0));
    allowed.admin_addr = Some(SocketAddr::from(([0, 0, 0, 0], 0)));
    allowed.insecure_allow_remote = true;
    let server = picomq_runtime::start(allowed).await.unwrap();
    server.shutdown().await;
}

/// Bootstrap seeds the root token once, enforcement turns on with the mode,
/// a restart with the same token is a no-op, and a different token under the
/// same id refuses to start.
#[tokio::test]
async fn bootstrap_enforces_and_stays_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let (root, _) = AccessToken::issue("ops/root").unwrap();
    let secured = |epoch: i64, wire: String| {
        let mut config = config(dir.path(), HttpProtocol::Pico, epoch);
        config.auth_mode = AuthMode::Required;
        config.bootstrap_token = Some(wire);
        config
    };

    let http = reqwest::Client::new();
    let first = picomq_runtime::start(secured(1, root.render()))
        .await
        .unwrap();
    let url = format!("http://{}/streams/locked", first.local_addr());
    assert_eq!(
        http.put(&url)
            .header("Content-Type", "text/plain")
            .send()
            .await
            .unwrap()
            .status(),
        401,
        "enforcement is on"
    );
    assert_eq!(
        http.put(&url)
            .header("Content-Type", "text/plain")
            .bearer_auth(root.render())
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    first.shutdown().await;

    let second = picomq_runtime::start(secured(2, root.render()))
        .await
        .unwrap();
    second.shutdown().await;

    let (imposter, _) = AccessToken::issue("ops/root").unwrap();
    assert!(matches!(
        picomq_runtime::start(secured(3, imposter.render())).await,
        Err(RuntimeError::BootstrapConflict { id }) if id == "ops/root"
    ));
}

/// The point of a SQL log plus object storage: state survives the process.
#[tokio::test]
async fn state_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();

    let first = picomq_runtime::start(config(dir.path(), HttpProtocol::Pico, 1))
        .await
        .unwrap();
    let url = format!("http://{}/streams/durable", first.local_addr());
    assert_eq!(
        http.put(&url)
            .header("Content-Type", "text/plain")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        http.post(&url)
            .header("Content-Type", "text/plain")
            .body("survives")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // Let the periodic WAL upload land the record in object storage before the
    // process goes away.
    tokio::time::sleep(Duration::from_millis(500)).await;
    first.shutdown().await;

    // `nodeEpoch = System.currentTimeMillis()`).
    let second = picomq_runtime::start(config(dir.path(), HttpProtocol::Pico, 2))
        .await
        .unwrap();
    let url = format!("http://{}/streams/durable", second.local_addr());
    let head = http.head(&url).send().await.unwrap();
    assert_eq!(head.status(), 200, "stream metadata survived the restart");
    assert_eq!(head.headers()["Pico-Next-Seq"], "1");

    let read = http.get(format!("{url}?seq=0")).send().await.unwrap();
    assert_eq!(read.status(), 200);
    let records: serde_json::Value = read.json().await.unwrap();
    assert_eq!(records[0]["body"], "survives");

    second.shutdown().await;
}

fn certificate(dir: &Path) -> (TlsConfig, Authority) {
    let authority = Authority::new().unwrap();
    let config = authority.issue(&["localhost"]).unwrap().write(dir).unwrap();
    (config, authority)
}

#[tokio::test]
async fn a_bad_ca_certificate_stops_startup() {
    let dir = tempfile::tempdir().unwrap();
    let garbage = dir.path().join("ca.pem");
    std::fs::write(&garbage, "not a certificate").unwrap();

    for path in [garbage, dir.path().join("missing.pem")] {
        let started = picomq_runtime::start(ServerConfig {
            tls_ca_certificate: Some(path),
            ..config(dir.path(), HttpProtocol::Pico, 1)
        })
        .await;
        assert!(matches!(started, Err(RuntimeError::CaCertificate { .. })));
    }
}

#[tokio::test]
async fn nodes_register_their_admin_address() {
    let dir = tempfile::tempdir().unwrap();
    let server = picomq_runtime::start(config(dir.path(), HttpProtocol::Pico, 1))
        .await
        .unwrap();
    let admin = |server: &picomq_runtime::PicoServer| {
        server
            .node()
            .views()
            .load()
            .state
            .nodes()
            .get(&1)
            .and_then(|node| node.protocol_addresses.get("admin").cloned())
    };

    assert_eq!(
        admin(&server),
        Some(format!("http://{}", server.admin_addr().unwrap()))
    );
    server.shutdown().await;

    let advertised = picomq_runtime::start(ServerConfig {
        admin_url: Some("https://node1.internal:9090".to_owned()),
        ..config(dir.path(), HttpProtocol::Pico, 2)
    })
    .await
    .unwrap();
    assert_eq!(
        admin(&advertised).as_deref(),
        Some("https://node1.internal:9090")
    );
    advertised.shutdown().await;
}

#[tokio::test]
async fn a_plain_node_can_advertise_a_proxy_that_terminates_tls() {
    let dir = tempfile::tempdir().unwrap();
    let mut proxied = config(dir.path(), HttpProtocol::Pico, 1);
    proxied.advertised_url = Some("https://picomq.example".to_owned());

    let server = picomq_runtime::start(proxied).await.unwrap();
    assert_eq!(server.base_url(), "https://picomq.example");

    server.shutdown().await;
}

#[tokio::test]
async fn tls_covers_every_listener() {
    let dir = tempfile::tempdir().unwrap();
    let (tls, authority) = certificate(dir.path());
    let mut secured = config(dir.path(), HttpProtocol::Pico, 1);
    secured.tls = Some(tls);
    let server = picomq_runtime::start(secured).await.unwrap();
    let (stream, admin, kafka) = (
        server.local_addr(),
        server.admin_addr().unwrap(),
        server.kafka_addr(),
    );

    let http = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_der(authority.root()).unwrap())
        .resolve("localhost", stream)
        .build()
        .unwrap();
    let ready = http
        .get(format!("https://localhost:{}/ready", admin.port()))
        .send()
        .await
        .unwrap();
    assert!(ready.status().is_success());
    assert_eq!(ready.version(), reqwest::Version::HTTP_2);
    let created = http
        .put(format!(
            "https://localhost:{}/streams/orders",
            stream.port()
        ))
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    assert_eq!(created.version(), reqwest::Version::HTTP_2);
    assert!(
        reqwest::get(format!("http://{stream}/streams/orders"))
            .await
            .is_err(),
        "plain http reached a tls listener"
    );

    let mut roots = rustls::RootCertStore::empty();
    roots.add(authority.root().clone()).unwrap();
    let mut client = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client.alpn_protocols = vec![b"h2".to_vec()];
    let handshake = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client))
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            tokio::net::TcpStream::connect(kafka).await.unwrap(),
        )
        .await
        .expect("kafka listener did not speak tls");
    assert_eq!(
        handshake.get_ref().1.alpn_protocol(),
        None,
        "kafka listener offered an http protocol"
    );

    server.shutdown().await;
}
