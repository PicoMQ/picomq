//! `pico bench`. Write and read a temporary stream, and report what it did.
//!
//! `cli/ds/DsBench` and `cli/BenchStats`, kept
//! comparable on purpose: the same flags and defaults (1 KiB records, 15
//! seconds, 32 concurrent appends, batch of 1), bytes counted **on ack** so the
//! figure includes the durability wait, a reader running alongside the writer,
//! and the same summary line.
//!
//! Additions: per-interval lines, `--streams` and `--connections` so the load
//! generator can outrun a single connection, a discarded `--warmup`, and
//! `--output json`.

mod http;
mod kafka;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use clap::Args;
use hdrhistogram::sync::SyncHistogram;
use picomq_client::ClientError;
use serde_json::json;

use crate::io::note;
use crate::stream::{ProtocolArg, Target};

#[derive(Debug, Args)]
pub struct BenchArgs {
    #[arg(short = 'b', long, default_value_t = 1024)]
    record_size: usize,

    #[arg(short = 'd', long, default_value_t = 15)]
    duration: u64,

    #[arg(short = 'w', long, default_value_t = 32)]
    in_flight: usize,

    /// Records per append: a binary batch on Pico, a JSON array on Durable
    #[arg(short = 'n', long, default_value_t = 1)]
    batch: usize,

    #[arg(short = 't', long, default_value_t = 0.0)]
    target_mibps: f64,

    #[arg(long, default_value_t = 1)]
    streams: usize,

    /// Partitions per topic (Kafka only).
    #[arg(long, default_value_t = 1)]
    partitions: i32,

    /// Connection pools to spread appends over, so one pool is not the limit.
    #[arg(long, default_value_t = 1)]
    connections: usize,

    /// Seconds to run before measurement starts.
    #[arg(long, default_value_t = 0)]
    warmup: u64,

    /// Seconds between progress lines. 0 prints only the summary.
    #[arg(long, default_value_t = 1)]
    interval: u64,

    /// Write only, with no reader alongside.
    #[arg(long)]
    no_read: bool,

    /// Offer the load through a producer session (Pico protocol only): one
    /// record at a time, with the session batching and pipelining. `--batch`
    /// becomes the session's maximum batch size.
    #[arg(long)]
    producer: bool,

    /// Leave the benchmark streams behind for inspection.
    #[arg(long)]
    keep: bool,

    /// Emit a JSON object on stdout instead of a human summary.
    #[arg(long, default_value = "text")]
    output: OutputFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
}

#[derive(Default)]
pub(crate) struct Counters {
    bytes: AtomicU64,
    records: AtomicU64,
    unavailable: AtomicU64,
    errors: AtomicU64,
}

impl Counters {
    pub(crate) fn add(&self, bytes: u64, records: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.records.fetch_add(records, Ordering::Relaxed);
    }

    pub(crate) fn add_unavailable(&self) {
        self.unavailable.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn unavailable(&self) -> u64 {
        self.unavailable.load(Ordering::Relaxed)
    }

    pub(crate) fn add_error(&self) -> u64 {
        self.errors.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    pub(crate) fn snapshot(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Relaxed),
            self.records.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn reset(&self) {
        self.bytes.store(0, Ordering::Relaxed);
        self.records.store(0, Ordering::Relaxed);
        self.unavailable.store(0, Ordering::Relaxed);
        self.errors.store(0, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Schedule {
    pub(crate) started: Instant,
    pub(crate) deadline: Instant,
    pub(crate) target_bytes_per_sec: f64,
}

pub async fn run(endpoint: &Target, args: BenchArgs) -> Result<i32, ClientError> {
    match endpoint.protocol {
        ProtocolArg::Kafka => kafka::run(endpoint, args).await,
        ProtocolArg::Pico | ProtocolArg::Ds if args.partitions > 1 => Err(
            ClientError::unsupported("--partitions needs --protocol kafka"),
        ),
        ProtocolArg::Pico | ProtocolArg::Ds => http::run(endpoint, args).await,
    }
}

pub(crate) async fn report_progress(
    latency: &mut SyncHistogram<u64>,
    write: &Counters,
    read: &Counters,
    measured_from: Instant,
    deadline: Instant,
    args: &BenchArgs,
) {
    if args.interval == 0 || args.output == OutputFormat::Json {
        tokio::time::sleep_until(deadline.into()).await;
        return;
    }

    let step = Duration::from_secs(args.interval);
    let mut last = (0u64, 0u64, 0u64, 0u64);
    let mut at = Instant::now() + step;

    while at < deadline {
        tokio::time::sleep_until(at.into()).await;
        let (write_bytes, write_records) = write.snapshot();
        let (read_bytes, read_records) = read.snapshot();
        latency.refresh_timeout(Duration::from_millis(100));

        note(format!(
            "[{:>5.1}s] write {} | read {} | p50 {} p99 {}",
            measured_from.elapsed().as_secs_f64(),
            rate(write_bytes - last.0, write_records - last.1, step),
            rate(read_bytes - last.2, read_records - last.3, step),
            millis(latency.value_at_quantile(0.5)),
            millis(latency.value_at_quantile(0.99)),
        ));
        last = (write_bytes, write_records, read_bytes, read_records);
        at += step;
    }
    tokio::time::sleep_until(deadline.into()).await;
}

fn rate(bytes: u64, records: u64, over: Duration) -> String {
    let secs = over.as_secs_f64().max(0.001);
    format!(
        "{:>7.2} MiB/s {:>8.0} rec/s",
        bytes as f64 / (1024.0 * 1024.0) / secs,
        records as f64 / secs
    )
}

pub(crate) const LAST_READS: Duration = Duration::from_secs(1);
const SENT_MARK: &[u8; 8] = b"picosent";
const SENT_LEN: usize = 16;

pub(crate) fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as u64)
}

pub(crate) fn sent_record(size: usize) -> Option<bytes::Bytes> {
    if size < SENT_LEN {
        return None;
    }

    let mut body = vec![0u8; size];
    body[..8].copy_from_slice(SENT_MARK);
    body[8..SENT_LEN].copy_from_slice(&now_micros().to_be_bytes());
    Some(body.into())
}

pub(crate) fn sent_micros(body: &[u8]) -> Option<u64> {
    if body.len() < SENT_LEN || &body[..8] != SENT_MARK {
        return None;
    }

    let micros = body[8..SENT_LEN].try_into().expect("8 bytes");
    Some(u64::from_be_bytes(micros))
}

pub(crate) fn delivery_histogram() -> SyncHistogram<u64> {
    hdrhistogram::Histogram::<u64>::new_with_bounds(1, 600_000_000, 3)
        .expect("histogram bounds")
        .into()
}

fn millis(micros: u64) -> String {
    format!("{:.2}ms", micros as f64 / 1000.0)
}

fn summary(label: &str, bytes: u64, records: u64, elapsed: Duration) -> String {
    let secs = elapsed.as_secs_f64().max(0.001);
    format!(
        "{label}: {:.2} MiB/s, {:.0} records/s ({bytes} bytes, {records} records in {secs:.2}s)",
        bytes as f64 / (1024.0 * 1024.0) / secs,
        records as f64 / secs,
    )
}

pub(crate) fn emit(
    args: &BenchArgs,
    protocol: &str,
    latency: &SyncHistogram<u64>,
    delivery: &SyncHistogram<u64>,
    write: &Counters,
    read: &Counters,
    elapsed: Duration,
) {
    let (write_bytes, write_records) = write.snapshot();
    let (read_bytes, read_records) = read.snapshot();

    if args.output == OutputFormat::Text {
        note(summary("Write", write_bytes, write_records, elapsed));
        note(format!(
            "Append latency: p50 {} p90 {} p99 {} p99.9 {} max {}",
            millis(latency.value_at_quantile(0.5)),
            millis(latency.value_at_quantile(0.9)),
            millis(latency.value_at_quantile(0.99)),
            millis(latency.value_at_quantile(0.999)),
            millis(latency.max()),
        ));
        if write.unavailable() > 0 {
            note(format!(
                "Appends answered 503 and sent again: {}",
                write.unavailable()
            ));
        }
        note(summary("Read", read_bytes, read_records, elapsed));
        if read.errors() > 0 {
            note(format!(
                "Read errors the readers went on after: {}",
                read.errors()
            ));
        }
        if !delivery.is_empty() {
            note(format!(
                "Delivery latency, send to read: p50 {} p90 {} p99 {} p99.9 {} max {} ({} records)",
                millis(delivery.value_at_quantile(0.5)),
                millis(delivery.value_at_quantile(0.9)),
                millis(delivery.value_at_quantile(0.99)),
                millis(delivery.value_at_quantile(0.999)),
                millis(delivery.max()),
                delivery.len(),
            ));
        }
        return;
    }

    let secs = elapsed.as_secs_f64().max(0.001);
    let body = json!({
        "protocol": protocol,
        "record_size": args.record_size,
        "batch": args.batch,
        "in_flight": args.in_flight,
        "streams": args.streams,
        "connections": args.connections,
        "elapsed_sec": secs,
        "write": {
            "mib_per_sec": write_bytes as f64 / (1024.0 * 1024.0) / secs,
            "records_per_sec": write_records as f64 / secs,
            "bytes": write_bytes,
            "records": write_records,
            "p50_ms": latency.value_at_quantile(0.5) as f64 / 1000.0,
            "p90_ms": latency.value_at_quantile(0.9) as f64 / 1000.0,
            "p99_ms": latency.value_at_quantile(0.99) as f64 / 1000.0,
            "p999_ms": latency.value_at_quantile(0.999) as f64 / 1000.0,
            "max_ms": latency.max() as f64 / 1000.0,
            "unavailable": write.unavailable(),
        },
        "read": {
            "mib_per_sec": read_bytes as f64 / (1024.0 * 1024.0) / secs,
            "records_per_sec": read_records as f64 / secs,
            "bytes": read_bytes,
            "records": read_records,
            "delivery_p50_ms": delivery.value_at_quantile(0.5) as f64 / 1000.0,
            "delivery_p90_ms": delivery.value_at_quantile(0.9) as f64 / 1000.0,
            "delivery_p99_ms": delivery.value_at_quantile(0.99) as f64 / 1000.0,
            "delivery_p999_ms": delivery.value_at_quantile(0.999) as f64 / 1000.0,
            "delivery_max_ms": delivery.max() as f64 / 1000.0,
            "delivery_records": delivery.len(),
            "errors": read.errors(),
        },
    });
    println!("{}", serde_json::to_string_pretty(&body).expect("json"));
}
