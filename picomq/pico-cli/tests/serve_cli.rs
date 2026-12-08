//! `pico serve` as an operator runs it: flags in, a serving process out.

mod common;

use std::process::Command;
use std::time::Duration;

use common::{Server, await_ready, start, start_node};

#[tokio::test]
async fn serves_streams_with_only_flags() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), "pico");
    let client = reqwest::Client::new();
    await_ready(&client, &server.admin_url).await;

    // The storage directories did not exist: serve created them.
    assert!(dir.path().join("objects").is_dir());
    assert!(dir.path().join("wal").is_dir());

    let url = format!("{}/streams/cli", server.base_url);
    assert_eq!(
        client
            .put(&url)
            .header("Content-Type", "text/plain")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        client
            .post(&url)
            .header("Content-Type", "text/plain")
            .body("from-the-cli")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let records: serde_json::Value = client
        .get(format!("{url}?seq=0"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(records[0]["body"], "from-the-cli");
}

/// Kafka is a listener that runs alongside the HTTP frontend, not a frontend
/// choice: `--protocol kafka` is a client-side notion only.
#[tokio::test]
async fn serve_rejects_protocol_kafka() {
    let output = Command::new(env!("CARGO_BIN_EXE_pico"))
        .env("PICO_CONFIG", common::no_config())
        .env("PICO_NO_KEYRING", "1")
        .args([
            "--protocol",
            "kafka",
            "serve",
            "--meta-url",
            "sqlite::memory:",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--protocol pico or ds"), "{stderr}");
}

#[tokio::test]
async fn rejects_an_unsupported_meta_url() {
    let output = Command::new(env!("CARGO_BIN_EXE_pico"))
        .args(["serve", "--meta-url", "mysql://localhost/pico"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("unsupported --meta-url"), "{stderr}");
}

async fn owner_of(client: &reqwest::Client, admin_url: &str, stream: &str) -> i64 {
    let body: serde_json::Value = client
        .get(format!(
            "{admin_url}/admin/topics/{}/partitions/0",
            picomq_protocol::stream_segment(stream)
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["ownerNodeId"].as_i64().unwrap()
}

const LIVENESS: [&str; 4] = ["--heartbeat-interval-sec", "1", "--node-timeout-sec", "3"];

struct Stranded {
    client: reqwest::Client,
    first: Server,
    second: Server,
    stream: String,
}

async fn records_only_in_the_wal_of_node_two(
    dir: &std::path::Path,
    wal: &impl Fn(i32) -> String,
) -> Stranded {
    let client = reqwest::Client::new();

    let first = start_node(dir, 1, &wal(1), &LIVENESS);
    await_ready(&client, &first.admin_url).await;
    let second = start_node(
        dir,
        2,
        &wal(2),
        &[&LIVENESS[..], &["--wal-upload-interval-ms", "600000"]].concat(),
    );
    await_ready(&client, &second.admin_url).await;

    let mut stranded = None;
    for index in 0..8 {
        let stream = format!("fail/{index}");
        let created = client
            .put(format!("{}/{stream}", first.base_url))
            .header("Content-Type", "text/plain")
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), 201);

        if owner_of(&client, &first.admin_url, &stream).await == 2 {
            stranded = Some(stream);
            break;
        }
    }
    let stream = stranded.expect("one topic placed on node 2");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while client
        .head(format!("{}/{stream}", second.base_url))
        .send()
        .await
        .unwrap()
        .status()
        != 200
    {
        assert!(
            std::time::Instant::now() < deadline,
            "node 2 never saw {stream}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for body in ["one", "two", "three"] {
        let appended = client
            .post(format!("{}/{stream}", second.base_url))
            .header("Content-Type", "text/plain")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(appended.status(), 200);
    }

    Stranded {
        client,
        first,
        second,
        stream,
    }
}

async fn await_bodies(client: &reqwest::Client, base_url: &str, stream: &str) -> Vec<String> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let records: Vec<serde_json::Value> = loop {
        let read = client
            .get(format!("{base_url}/{stream}?seq=0"))
            .send()
            .await;
        if let Ok(read) = read
            && read.status() == 200
        {
            break read.json().await.unwrap();
        }

        assert!(
            std::time::Instant::now() < deadline,
            "{stream} never became readable at {base_url}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    records
        .iter()
        .map(|record| record["body"].as_str().unwrap().to_owned())
        .collect()
}

async fn await_fenced(client: &reqwest::Client, admin_url: &str, node_id: i32, within: Duration) {
    let deadline = std::time::Instant::now() + within;
    loop {
        let nodes: serde_json::Value = client
            .get(format!("{admin_url}/admin/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let fenced = nodes["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|node| node["nodeId"] == node_id && node["fenced"] == true);
        if fenced {
            return;
        }

        assert!(
            std::time::Instant::now() < deadline,
            "node {node_id} was not fenced within {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn sigterm_hands_the_node_off_and_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let wal = |node_id: i32| {
        format!(
            "2@file://{}",
            dir.path().join(format!("wal-{node_id}")).display()
        )
    };
    let liveness = ["--heartbeat-interval-sec", "1", "--node-timeout-sec", "60"];
    let client = reqwest::Client::new();
    let first = start_node(dir.path(), 1, &wal(1), &liveness);
    await_ready(&client, &first.admin_url).await;
    let second = start_node(dir.path(), 2, &wal(2), &liveness);
    await_ready(&client, &second.admin_url).await;

    let status = second.terminate();

    assert!(status.success(), "{status}");
    await_fenced(&client, &first.admin_url, 2, Duration::from_secs(5)).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_killed_node_with_a_disk_wal_keeps_its_stream_until_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    for node_id in [1, 2] {
        std::fs::File::create(path.join(format!("wal-{node_id}")))
            .unwrap()
            .set_len(256 << 20)
            .unwrap();
    }
    let wal = |node_id: i32| {
        let disk = path.join(format!("wal-{node_id}"));

        format!("0@disk://{}", disk.display())
    };
    let Stranded {
        client,
        first,
        second,
        stream,
    } = records_only_in_the_wal_of_node_two(dir.path(), &wal).await;

    drop(second);
    await_fenced(&client, &first.admin_url, 2, Duration::from_secs(30)).await;
    let returned = start_node(dir.path(), 2, &wal(2), &LIVENESS);
    await_ready(&client, &returned.admin_url).await;

    let bodies = await_bodies(&client, &returned.base_url, &stream).await;
    assert_eq!(bodies, ["one", "two", "three"]);
    assert_eq!(owner_of(&client, &first.admin_url, &stream).await, 2);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_lone_node_that_lost_its_disk_starts_again_once_released_through_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let disk = dir.path().join("wal-1");
    let wal = format!("0@disk://{}?capacity={}", disk.display(), 256u64 << 20);
    let client = reqwest::Client::new();
    let node = start_node(
        dir.path(),
        1,
        &wal,
        &[&LIVENESS[..], &["--wal-upload-interval-ms", "600000"]].concat(),
    );
    await_ready(&client, &node.admin_url).await;
    let append = |base_url: &str, body: &'static str| {
        client
            .post(format!("{base_url}/lost"))
            .header("Content-Type", "text/plain")
            .body(body)
            .send()
    };
    let created = client
        .put(format!("{}/lost", node.base_url))
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let before = append(&node.base_url, "only on the disk").await.unwrap();
    assert!(before.status().is_success(), "{}", before.status());

    drop(node);
    std::fs::remove_file(&disk).unwrap();
    let meta_url = format!("sqlite:{}", dir.path().join("meta.db").display());
    let released = common::pico_raw(
        &common::no_config(),
        &["admin", "release", "1", "--yes", "--meta-url", &meta_url],
        None,
    )
    .ok();

    assert!(released.stderr.contains("streams=1"), "{}", released.stderr);
    let returned = start_node(dir.path(), 1, &wal, &LIVENESS);
    await_ready(&client, &returned.admin_url).await;
    let after = append(&returned.base_url, "after the release")
        .await
        .unwrap();
    assert!(after.status().is_success(), "{}", after.status());
    let bodies = await_bodies(&client, &returned.base_url, "lost").await;
    assert_eq!(bodies, ["after the release"]);
}

#[tokio::test]
async fn a_killed_node_fails_over_to_the_survivor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let wal = |node_id: i32| format!("2@file://{}", path.join(format!("wal-{node_id}")).display());
    let Stranded {
        client,
        first,
        second,
        stream,
    } = records_only_in_the_wal_of_node_two(dir.path(), &wal).await;

    drop(second);

    let bodies = await_bodies(&client, &first.base_url, &stream).await;
    assert_eq!(bodies, ["one", "two", "three"]);

    let returned = start_node(dir.path(), 2, &wal(2), &LIVENESS);
    await_ready(&client, &returned.admin_url).await;

    let created = client
        .put(format!("{}/fail/back", first.base_url))
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert_eq!(owner_of(&client, &first.admin_url, "fail/back").await, 2);
    assert_eq!(owner_of(&client, &first.admin_url, &stream).await, 1);
}
