# Tuning

The mental model for all tuning: append latency is bounded below by one WAL write, and object store cost is roughly proportional to how many `PUT`s are made. Every knob in this page moves along that line, trading latency against request count, or memory against object store reads.

## Append latency

- **Disk WAL.** There is no batch timer to tune. Each bulk is written as soon as the previous write completes, see [Write-ahead log](/docs/design/wal#disk-wal).
- **Object WAL.** A batch is sealed at the size cap or when the batch interval lapses, so a lone append on a quiet stream pays up to that interval on top of the write itself. The interval is a parameter on the WAL URI.

| Parameter | Default | Effect |
| --- | --- | --- |
| `batchInterval` | `250` ms | The most a lone append waits before its bulk is written |
| `maxBytesInBatch` | `8` MiB | Seals the bulk early on busy streams |

```bash
--wal '0@s3://picomq?region=us-east-1&batchInterval=5'
```

A `5` ms interval gives near-floor latency, tens of milliseconds on S3 and single digits on S3 Express, at the price of one `PUT` per flush. Busy streams are insensitive to this setting because size seals the batch first, and group commit keeps the per-record cost low either way. The remaining URI parameters, `maxUnflushedBytes` and `maxInflightUploadCount`, rarely need to move.

## Producer throughput

Throughput comes from keeping many records in flight, not from faster individual appends.

Batch appends are the first lever, many records in one request and one durability wait. Pipelining is the second: requests on the same stream are ordered by the server, so a producer can send the next append before the previous acknowledgement arrives. HTTP/2 (`--http2` on the CLI) makes deep pipelines practical over one connection. `pico bench` reports what a given combination achieves against a real endpoint.

Spreading load across streams is the third lever, since every stream is an independent pipeline and placement spreads them across nodes.

## Engine memory

| Flag | Default | What it holds |
| --- | --- | --- |
| `--wal-cache-size` | `200` MiB | Records not yet packed into committed objects. Readers up to this far behind the tail read from memory. |
| `--block-cache-size` | `100` MiB | Pages of committed objects for cold reads, with readahead. |
| `--wal-upload-threshold` | `100` MiB | How much WAL accumulates before being packed into committed objects. Clamped to `2/5` of the WAL cache, so `80` MiB with the defaults. |
| `--wal-upload-interval-ms` | `10000` on a disk WAL, `0` (off) on an object WAL | Packs buffered WAL periodically even below the threshold. |

The WAL cache is the one to grow on nodes with many consumers slightly behind their producers, since a consumer that falls out of it drops to the block cache and, past that, to object store reads. The block cache matters for replay-heavy workloads, where a larger cache and its readahead keep sequential replays at object store throughput without repeated fetches.

A larger upload threshold produces fewer, larger committed objects, which reads and compaction both prefer. The cost is a longer WAL, which is replayed after a crash, by the restarted node or by failover, so recovery time grows with it. On low-traffic nodes the threshold may take a long time to fill, and enabling the upload interval keeps the WAL short and recovery fast anyway.

## Failover

`--heartbeat-interval-sec` and `--node-timeout-sec` decide how fast a dead node's streams move, see [Failover](/docs/design/failover).

| Shorter timeout | Longer timeout |
| --- | --- |
| A crashed node's streams move sooner | A long GC pause, network blip, or slow disk never fences a healthy node |
| A node that stalls briefly may be fenced, and restarts | Partitions on a dead node are unavailable for longer |
| A disk WAL node may be [released](/docs/design/failover#release) sooner | A disk WAL node keeps acknowledging through longer metadata outages |

The defaults, `5` and `30` seconds, favour staying up through stalls. A clean shutdown is unaffected by either, since the node hands off on its own. Every heartbeat is one metadata command, so a shorter interval adds load on the metadata database in proportion to the node count.

## Object store spend

Request count, not bytes, dominates the bill on most object stores. The two levers that matter are the WAL batch interval, one `PUT` per flush, and the upload threshold, which sets how often WAL data is rewritten into committed objects. Relaxing latency on quiet streams and letting batches fill is the single most effective cost change. Compaction and garbage collection add a steady background of requests proportional to churn, not to traffic.

## Read behavior

Long poll and SSE limits are `25` and `55` seconds, covered in [Configuration](/docs/operations/configuration). They are proxy-compatibility settings rather than performance ones. Delivery latency for waiting readers is the append durability latency, since the write path wakes waiters directly, so tightening the WAL batch interval improves end-to-end delivery for live consumers as a side effect.
