mod common;

use common::{Run, pico_raw};
use tempfile::TempDir;

fn format(dir: &TempDir, wal: &str) -> Run {
    let config = dir.path().join("config.toml");

    pico_raw(
        &config,
        &["wal", "format", "--wal", wal, "--node-id", "3"],
        None,
    )
}

#[cfg(target_os = "linux")]
#[test]
fn a_wal_in_object_storage_is_not_formatted() {
    let dir = TempDir::new().unwrap();
    let bucket = format!("2@file://{}", dir.path().join("wal").display());

    let refused = format(&dir, &bucket);

    assert_ne!(refused.code, 0);
    assert!(
        refused
            .stderr
            .contains("a block WAL location starts with block://"),
        "{}",
        refused.stderr
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn a_wal_is_formatted_only_on_linux() {
    let dir = TempDir::new().unwrap();

    let refused = format(&dir, "0@block:///dev/disk/by-id/wal");

    assert_ne!(refused.code, 0);
    assert!(refused.stderr.contains("needs Linux"), "{}", refused.stderr);
}

#[cfg(target_os = "linux")]
#[test]
fn a_block_wal_device_is_formatted_and_formatting_it_again_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let device = dir.path().join("wal");
    std::fs::File::create(&device)
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    let location = format!("0@block://{}?reservation=none", device.display());

    let first = format(&dir, &location).ok();
    let header = std::fs::read(&device).unwrap()[..8192].to_vec();
    format(&dir, &location).ok();

    assert!(first.stdout.contains("formatted"), "{}", first.stdout);
    assert!(header.iter().any(|byte| *byte != 0));
    assert_eq!(std::fs::read(&device).unwrap()[..8192], header[..]);
}
