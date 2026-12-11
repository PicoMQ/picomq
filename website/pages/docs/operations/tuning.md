# Tuning

The mental model for all tuning: append latency is bounded below by one write to object storage, and object store cost is roughly proportional to how many `PUT`s are made. Most settings on this page move along that line, trading latency against request count, or memory against object store reads.

## Append latency

On the default `wal` [write path](/docs/design/writes#two-write-paths), a lone append on a quiet node waits for the flush interval on top of the write itself. The flush interval is the dominant latency setting for low-throughput nodes.

| Flag | Effect |
| --- | --- |
| `--wal-flush-interval-ms` | The most a lone append waits before its flush |
| `--wal-flush-bytes` | Flushes early on a busy node |
| `--wal-min-flush-interval-ms` | Caps the flushes a busy node makes, at `20` a second with the default |

The defaults are in [Configuration](/docs/operations/configuration#write-ahead-log).

```bash
pico serve --wal-flush-interval-ms 5
```

- **A short interval** brings an append close to the object store's own write latency, at the price of one `PUT` per flush.
- **Direct appends** do not follow these flags, see [Writes](/docs/design/writes#the-auto-policy).
- **Busy nodes** are insensitive to the interval, because the byte trigger flushes first, and group commit keeps the per-record cost low either way.

## Producer throughput

Throughput comes from keeping many records in flight, not from faster individual appends. `pico bench` reports what a given combination achieves against a real endpoint.

| Lever | Why it helps |
| --- | --- |
| Batch appends | Many records in one request and one durability wait |
| Pipelining | Requests on the same stream are ordered by the server, so a producer can send the next append before the previous acknowledgement arrives. HTTP/2 (`--http2` on the CLI) makes deep pipelines practical over one connection |
| More streams | Streams are spread over shards and shards over nodes, so load on many streams uses every node |

## Write path

`direct` makes one write for each shard with records in every flush window, so on a workload spread over many shards it multiplies the request count. The rule `auto` uses is in [Writes](/docs/design/writes#the-auto-policy).

| Workload | `--write-path` |
| --- | --- |
| Many streams, each written a little | `wal`, the default. One write covers every shard |
| A few shards written heavily, the rest lightly | `auto`. The heavy shards skip the WAL and their bytes go out once |
| Every shard written heavily | `direct` |

## Memory

A node sizes every cache and buffer from `--memory`, see [Memory and backpressure](/docs/design/memory#shares). The shares suit a mixed workload, and a flag moves one of them when the workload leans one way.

| The workload has | Raise | Why |
| --- | --- | --- |
| Many consumers slightly behind their producers | `--wal-cache-size` | A consumer that falls out of the log cache drops to the block cache and, past that, to object store reads |
| Heavy replay of history | `--block-cache-size` | A larger cache and its readahead keep sequential replays at object store throughput without repeated fetches |
| Many partitions written by idempotent producers | `--log-memory-bytes` | A partition dropped from log memory reads its producer state from the log again |
| Many idle clients | `--max-connections` | The node closes the idle connection used least recently once it is at the limit |

## Uploads

The upload threshold trades object size against recovery time. On a node that takes few writes it may take a long time to fill, and `--wal-upload-interval-ms` uploads on a timer as well, which keeps the WAL short and recovery fast there.

| `--wal-upload-threshold` | Effect |
| --- | --- |
| Larger | Fewer, larger data objects, which reads and compaction both prefer. A longer WAL, which is replayed after a crash |
| Smaller | A shorter WAL and faster recovery, at more `PUT`s |

## Failover and joining

`--heartbeat-interval-sec` and `--node-timeout-sec` decide how fast a dead node's shards are recovered, see [Failover](/docs/design/failover#liveness).

| Shorter timeout | Longer timeout |
| --- | --- |
| A crashed node's shards are recovered sooner | A long pause, network blip, or slow disk never fences a healthy node |
| A node that stalls briefly may be fenced, and restarts | Partitions on a dead node are unavailable for longer |

- **The defaults**, `5` and `30` seconds, favour staying up through stalls.
- **A clean stop** is unaffected by either, since the node frees its shards on its own.
- **Cost.** Every heartbeat is one metadata command, so a shorter interval adds load on the metadata database in proportion to the node count.

`--join-timeout-sec` is the longest a starting node waits for its advertised addresses to reach it, see [Nodes](/docs/design/nodes#joining).

| Deployment | `--join-timeout-sec` |
| --- | --- |
| Behind a load balancer the node can reach itself through | The default `30`, or longer than the balancer needs to pass its health checks |
| No load balancer, and addresses the node can reach | Any value. The first probe comes back and the node joins at once |
| Addresses the node cannot reach from itself, such as host ports of a container | `0`. A single node needs nothing, since a node joins at once while no other node is active |

## Shards

`--shards` is set once, by the first node of a cluster, and cannot be changed later.

| More shards | Fewer shards |
| --- | --- |
| A move or a recovery carries fewer streams | A move or a recovery carries more streams |
| Load is balanced in finer steps | Load is balanced in coarser steps |
| An upload writes more objects when writes are spread wide, one for each shard with records | An upload writes fewer objects |

## Object store spend

Request count, not bytes, dominates the bill on most object stores.

| Setting | Requests it drives |
| --- | --- |
| `--wal-flush-interval-ms` | One `PUT` per flush on the `wal` path |
| `--wal-upload-threshold` | How often buffered records are written as data objects, one object for each shard with records |
| `--write-path direct` | One `PUT` for each shard with records per flush, and no WAL writes |

- **The most effective change** is to relax latency on quiet nodes and let flushes fill.
- **Background work.** Compaction and garbage collection add requests in proportion to churn, not to traffic.

## Read behavior

Long poll and SSE limits are `25` and `55` seconds, covered in [Configuration](/docs/operations/configuration#behavior). They are proxy-compatibility settings and not performance ones.

Delivery latency for waiting readers is the append durability latency, since the write path wakes waiters directly. A shorter flush interval therefore improves end-to-end delivery for live consumers as a side effect.
