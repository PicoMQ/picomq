mod common;

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[tokio::test]
async fn a_bench_ends_at_its_first_failed_write() {
    let dir = tempfile::tempdir().unwrap();
    let server = common::start(dir.path(), "pico");
    common::await_ready(&reqwest::Client::new(), &server.admin_url).await;

    let mut bench = Command::new(env!("CARGO_BIN_EXE_pico"))
        .env("PICO_CONFIG", common::no_config())
        .env("PICO_NO_KEYRING", "1")
        .args([
            "--endpoint",
            server.base_url.as_str(),
            "--protocol",
            "pico",
            "bench",
            "--duration",
            "300",
            "--interval",
            "1",
            "--no-read",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;

    server.terminate();
    let stopped = Instant::now();
    let status = loop {
        if let Some(status) = bench.try_wait().unwrap() {
            break status;
        }
        if stopped.elapsed() > Duration::from_secs(60) {
            bench.kill().unwrap();
            panic!("the bench kept running after its writes failed");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    assert_eq!(status.code(), Some(1));
}
