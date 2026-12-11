use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hdrhistogram::Histogram;
use hdrhistogram::sync::{Recorder, SyncHistogram};
use picomq_client::producer::{Pending, Producer, ProducerConfig};
use picomq_client::{
    ClientError, CreateOptions, DsClient, Live, PicoClient, Protocol, ReadLimits, StreamApi,
};

use super::{
    BenchArgs, Counters, LAST_READS, Schedule, delivery_histogram, emit, now_micros,
    report_progress, sent_micros, sent_record,
};
use crate::io::note;
use crate::stream::Target;

const READ_BYTES: u64 = 4 * 1024 * 1024;
const READ_IDLE_BACKOFF: Duration = Duration::from_millis(10);
const UNAVAILABLE_BACKOFF: Duration = Duration::from_millis(200);
const SETUP: usize = 64;

enum Client {
    Pico(PicoClient),
    Ds(DsClient),
}

impl Client {
    fn open(protocol: Protocol, endpoint: &Target) -> Result<Self, ClientError> {
        let config = endpoint.client_config();
        let url = &endpoint.endpoint;
        Ok(match protocol {
            Protocol::Pico => Self::Pico(PicoClient::with_config(url, &config)?),
            Protocol::Ds => Self::Ds(DsClient::with_config(url, &config)?),
        })
    }

    fn api(&self) -> &dyn StreamApi {
        match self {
            Self::Pico(client) => client,
            Self::Ds(client) => client,
        }
    }
}

#[derive(Clone, Copy)]
enum Setup {
    Create(&'static str),
    Delete,
}

async fn setup(
    clients: &[Arc<Client>],
    names: &Arc<Vec<String>>,
    step: Setup,
) -> Result<(), ClientError> {
    let workers: Vec<_> = (0..SETUP.min(names.len()))
        .map(|worker| {
            let client = clients[worker % clients.len()].clone();
            let names = names.clone();
            tokio::spawn(async move {
                for name in names.iter().skip(worker).step_by(SETUP) {
                    match step {
                        Setup::Create(content_type) => {
                            client
                                .api()
                                .create(name, &CreateOptions::new(content_type))
                                .await?;
                        }
                        Setup::Delete => {
                            client.api().delete(name).await?;
                        }
                    }
                }
                Ok::<(), ClientError>(())
            })
        })
        .collect();
    for worker in workers {
        worker.await.expect("setup worker")?;
    }

    Ok(())
}

struct Payload {
    records: Vec<Bytes>,
    content_type: &'static str,
    record_count: u64,
    record_bytes: u64,
}

impl Payload {
    fn sent_records(&self) -> Vec<Bytes> {
        let mut records = self.records.clone();
        let stamped = match self.content_type {
            "application/octet-stream" => sent_record(records[0].len()),
            _ => None,
        };
        if let Some(stamped) = stamped {
            records[0] = stamped;
        }
        records
    }

    fn build(protocol: Protocol, record_size: usize, batch: usize) -> Self {
        let record_size = record_size.max(1);
        let batch = batch.max(1);
        match protocol {
            Protocol::Pico => Self {
                records: vec![Bytes::from(vec![0u8; record_size]); batch],
                content_type: "application/octet-stream",
                record_count: batch as u64,
                record_bytes: record_size as u64,
            },
            Protocol::Ds if batch > 1 => Self {
                records: vec![json_batch(record_size, batch)],
                content_type: "application/json",
                record_count: batch as u64,
                record_bytes: record_size as u64,
            },
            Protocol::Ds => Self {
                records: vec![Bytes::from(vec![b'x'; record_size])],
                content_type: "application/octet-stream",
                record_count: 1,
                record_bytes: record_size as u64,
            },
        }
    }
}

fn json_batch(record_size: usize, batch: usize) -> Bytes {
    let message = "x".repeat(record_size.saturating_sub(2).max(1));
    let mut out = String::with_capacity(batch * (record_size + 1) + 2);
    out.push('[');
    for i in 0..batch {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(&message);
        out.push('"');
    }
    out.push(']');
    Bytes::from(out.into_bytes())
}

pub(super) async fn run(endpoint: &Target, args: BenchArgs) -> Result<i32, ClientError> {
    let protocol = endpoint.protocol.client_protocol()?;
    let payload = Arc::new(Payload::build(protocol, args.record_size, args.batch));
    let streams = args.streams.max(1);
    let workers = args.in_flight.max(1);
    let clients: Vec<Arc<Client>> = (0..args.connections.max(1))
        .map(|_| Client::open(protocol, endpoint).map(Arc::new))
        .collect::<Result<_, _>>()?;

    let run_id = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or_default()
    );
    let names: Arc<Vec<String>> = Arc::new(
        (0..streams)
            .map(|i| format!("/bench/{run_id}-{i}"))
            .collect(),
    );
    setup(&clients, &names, Setup::Create(payload.content_type)).await?;
    note(format!(
        "created {} stream{} for {} bench",
        names.len(),
        if names.len() == 1 { "" } else { "s" },
        protocol.as_str()
    ));

    let write = Arc::new(Counters::default());
    let read = Arc::new(Counters::default());
    let stop = Arc::new(AtomicBool::new(false));
    let sent_bytes = Arc::new(AtomicU64::new(0));
    let failure: Arc<std::sync::Mutex<Option<ClientError>>> = Arc::new(Default::default());
    let mut latency: SyncHistogram<u64> = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
        .expect("histogram bounds")
        .into();

    let mut delivery = delivery_histogram();

    let readers: Vec<_> = if args.no_read {
        Vec::new()
    } else {
        let pool = args.in_flight.max(1).min(names.len());
        (0..pool)
            .map(|i| {
                let share: Vec<String> = names.iter().skip(i).step_by(pool).cloned().collect();
                tokio::spawn(reader(
                    clients[i % clients.len()].clone(),
                    share,
                    read.clone(),
                    delivery.recorder(),
                    stop.clone(),
                ))
            })
            .collect()
    };

    let started = Instant::now();
    let deadline = started + Duration::from_secs(args.duration.max(1) + args.warmup);
    let target_bytes_per_sec = if args.target_mibps > 0.0 {
        args.target_mibps * 1024.0 * 1024.0
    } else {
        0.0
    };
    let schedule = Schedule {
        started,
        deadline,
        target_bytes_per_sec,
    };
    let writers: Vec<_> = if args.producer {
        names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                tokio::spawn(producer_writer(
                    clients[i % clients.len()].clone(),
                    name.clone(),
                    payload.clone(),
                    latency.recorder(),
                    write.clone(),
                    failure.clone(),
                    schedule,
                    args.batch.max(1),
                    workers / names.len().max(1),
                ))
            })
            .collect()
    } else {
        (0..workers)
            .map(|i| {
                let share: Vec<String> = match workers >= names.len() {
                    true => vec![names[i % names.len()].clone()],
                    false => names.iter().skip(i).step_by(workers).cloned().collect(),
                };
                tokio::spawn(writer(
                    clients[i % clients.len()].clone(),
                    share,
                    payload.clone(),
                    latency.recorder(),
                    write.clone(),
                    sent_bytes.clone(),
                    failure.clone(),
                    schedule,
                ))
            })
            .collect()
    };

    if args.warmup > 0 {
        tokio::time::sleep(Duration::from_secs(args.warmup)).await;
        write.reset();
        read.reset();
        latency.refresh_timeout(Duration::from_millis(200));
        latency.reset();
        delivery.refresh_timeout(Duration::from_millis(200));
        delivery.reset();
        note(format!("warmup of {}s discarded", args.warmup));
    }

    let measured_from = Instant::now();
    report_progress(&mut latency, &write, &read, measured_from, deadline, &args).await;

    for writer in writers {
        let _ = writer.await;
    }
    let elapsed = measured_from.elapsed();
    if !readers.is_empty() {
        tokio::time::sleep(LAST_READS).await;
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.abort();
        let _ = reader.await;
    }

    latency.refresh_timeout(Duration::from_millis(500));
    delivery.refresh_timeout(Duration::from_millis(500));
    let failed = failure.lock().unwrap().take();
    if let Some(error) = &failed {
        note(format!("append failed: {error}"));
    }
    emit(
        &args,
        protocol.as_str(),
        &latency,
        &delivery,
        &write,
        &read,
        elapsed,
    );

    if !args.keep {
        setup(&clients, &names, Setup::Delete).await?;
    }

    Ok(if failed.is_some() { 1 } else { 0 })
}

#[allow(clippy::too_many_arguments)]
async fn writer(
    client: Arc<Client>,
    names: Vec<String>,
    payload: Arc<Payload>,
    mut latency: Recorder<u64>,
    write: Arc<Counters>,
    sent_bytes: Arc<AtomicU64>,
    failure: Arc<std::sync::Mutex<Option<ClientError>>>,
    schedule: Schedule,
) {
    let request_bytes: u64 = payload.records.iter().map(|r| r.len() as u64).sum();

    for name in names.iter().cycle() {
        if Instant::now() >= schedule.deadline || failure.lock().unwrap().is_some() {
            return;
        }

        let sent = sent_bytes.fetch_add(request_bytes, Ordering::Relaxed) + request_bytes;
        if schedule.target_bytes_per_sec > 0.0 {
            let expected = Duration::from_secs_f64(sent as f64 / schedule.target_bytes_per_sec);
            let elapsed = schedule.started.elapsed();
            if expected > elapsed {
                tokio::time::sleep(expected - elapsed).await;
            }
        }

        let records = payload.sent_records();
        let start = Instant::now();
        let result = loop {
            let result = match client.as_ref() {
                Client::Pico(client) => {
                    client
                        .append(name, None, &records, payload.content_type)
                        .await
                }
                Client::Ds(client) => {
                    client
                        .append(name, None, &records, payload.content_type)
                        .await
                }
            };
            match result {
                Err(error) if error.status == 503 && Instant::now() < schedule.deadline => {
                    write.add_unavailable();
                    tokio::time::sleep(UNAVAILABLE_BACKOFF).await;
                }
                result => break result,
            }
        };
        match result {
            Ok(_) => {
                let micros = start.elapsed().as_micros().max(1) as u64;
                let _ = latency.record(micros);
                write.add(
                    payload.record_bytes * payload.record_count,
                    payload.record_count,
                );
            }
            Err(error) => {
                let mut slot = failure.lock().unwrap();
                if slot.is_none() {
                    *slot = Some(error);
                }
                return;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn producer_writer(
    client: Arc<Client>,
    name: String,
    payload: Arc<Payload>,
    mut latency: Recorder<u64>,
    write: Arc<Counters>,
    failure: Arc<std::sync::Mutex<Option<ClientError>>>,
    schedule: Schedule,
    batch: usize,
    in_flight: usize,
) {
    let Client::Pico(pico) = client.as_ref() else {
        let mut slot = failure.lock().unwrap();
        if slot.is_none() {
            *slot = Some(ClientError::unsupported(
                "--producer needs producer sequences, which only the Pico protocol has",
            ));
        }
        return;
    };
    let producer = Producer::new(
        Arc::new(pico.clone()),
        &name,
        &format!("bench-{name}"),
        ProducerConfig {
            max_batch_records: batch,
            ..Default::default()
        },
    );

    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel(in_flight.max(1) * batch.max(1));
    let record_bytes = payload.record_bytes;
    let collector = tokio::spawn(async move {
        while let Some((sent, pending)) = done_rx.recv().await {
            match Pending::durable(pending).await {
                Ok(_) => {
                    let micros = Instant::now().duration_since(sent).as_micros().max(1) as u64;
                    let _ = latency.record(micros);
                    write.add(record_bytes, 1);
                }
                Err(error) => return Some(error),
            }
        }
        None
    });

    let body = payload.records[0].clone();
    while Instant::now() < schedule.deadline {
        if failure.lock().unwrap().is_some() {
            break;
        }
        let sent = Instant::now();
        match producer.send(body.clone()).await {
            Ok(pending) => {
                if done_tx.send((sent, pending)).await.is_err() {
                    break;
                }
            }
            Err(error) => {
                let mut slot = failure.lock().unwrap();
                if slot.is_none() {
                    *slot = Some(error);
                }
                break;
            }
        }
    }
    drop(done_tx);
    if let Ok(Some(error)) = collector.await {
        let mut slot = failure.lock().unwrap();
        if slot.is_none() {
            *slot = Some(error);
        }
    }
    let _ = producer.close().await;
}

async fn reader(
    client: Arc<Client>,
    names: Vec<String>,
    read: Arc<Counters>,
    mut delivery: Recorder<u64>,
    stop: Arc<AtomicBool>,
) {
    let api = client.api();
    let mut positions: Vec<_> = names.iter().map(|_| api.beginning()).collect();
    let live = match names.len() {
        1 => Live::LongPoll,
        _ => Live::Off,
    };

    while !stop.load(Ordering::Relaxed) {
        let mut idle = true;
        for (name, next) in names.iter().zip(positions.iter_mut()) {
            if stop.load(Ordering::Relaxed) {
                return;
            }

            match api
                .read(name, None, next, live, ReadLimits::bytes(READ_BYTES))
                .await
            {
                Ok(page) => {
                    let now = now_micros();
                    let mut bytes = 0u64;
                    for body in page.records.iter().filter_map(|r| r.body.as_ref()) {
                        bytes += body.len() as u64;
                        if let Some(sent) = sent_micros(body) {
                            let _ = delivery.record(now.saturating_sub(sent).max(1));
                        }
                    }
                    read.add(bytes, page.records.len() as u64);
                    idle &= page.records.is_empty();
                    *next = page.next;
                }
                Err(error) => {
                    if !stop.load(Ordering::Relaxed) {
                        note(format!("read failed: {error}"));
                    }
                    return;
                }
            }
        }

        if idle && live == Live::Off {
            tokio::time::sleep(READ_IDLE_BACKOFF).await;
        }
    }
}
