# Configuration

A node is configured entirely through `pico serve` flags, and there is no server config file. Every flag has a `PICO_*` environment variable, so container deployments can configure everything through the environment, and a flag always wins over its variable.

```bash
pico serve \
    --node-id 2 \
    --listen 0.0.0.0:4437 --http-address http://node2.internal:4437 \
    --meta-url postgres://user:pass@pg:5432/picomq \
    --storage=-2@s3://bucket?region=us-east-1
```

## Identity

The node id is the one value worth care. Each start registers the id at a higher epoch, which fences the process before it, so two machines sharing an id take turns and never serve together.

| Flag | Default | Purpose |
| --- | --- | --- |
| `--node-id` | `1` | The node's id, unique in the cluster. A number, or `auto` for an id the cluster gives, see [Nodes](/docs/design/nodes#identity) |
| `--cluster-id` | `picomq` | Names the cluster in the keys of every WAL object, so it must be the same on every node and must never change. It keeps clusters that share a bucket apart, and the admin API reports it |
| `--slots` | `1` | The node's share of the shards, see [Who serves a shard](/docs/design/ownership#who-serves-a-shard). `0` drains it |
| `--shards` | `256` | How many shards the cluster's streams are spread over. Only the first node to start a cluster sets it, and it stays for the cluster's life, see [Ownership and routing](/docs/design/ownership#shards) |

## Listeners

`--http-address` and `--kafka-advertise` matter in any multi-node deployment. Both are registered in the metadata and handed to clients verbatim, in redirects for HTTP and in metadata responses for Kafka, so they must be addresses clients can reach, not bind addresses.

| Flag | Default | Purpose |
| --- | --- | --- |
| `--listen` | `127.0.0.1:4437` | The HTTP stream protocol listener |
| `--admin-listen` | `127.0.0.1:9090` | The [admin API](/docs/operations/admin), metrics, and [console](/docs/operations/console) |
| `--no-admin` | off | Disables the admin listener entirely |
| `--http-address` | `http://{listen}`, `https://` with TLS | The public URL other nodes redirect clients to |
| `--admin-address` | `http://{admin-listen}`, `https://` with TLS | The admin URL other nodes forward admin requests to, see [Any node answers](/docs/operations/admin#any-node-answers) |
| `--kafka-listen` | `127.0.0.1:9092` | The Kafka listener |
| `--kafka-advertise` | `{kafka-listen}` | The Kafka address registered in metadata and returned to clients |
| `--backlog` | `1024` | Listener accept queue depth |
| `--shutdown-drain-sec` | `0` | How long to fail readiness on shutdown before ending live reads and handing off, see [Nodes](/docs/design/nodes#clean-stop) |
| `--shutdown-timeout-sec` | `10` | How long to wait for open connections once the listeners stop accepting. After that the node stops waiting and hands off |

- **Protocol.** `--protocol` is a global flag, not a serve flag. It selects the HTTP protocol the stream listener speaks, `pico` or `ds`. Kafka is a separate listener that is always on, covered on the [Kafka protocol](/docs/kafka) page.
- **Unauthenticated binds.** Binding an unauthenticated listener to anything but loopback fails startup unless `--insecure-allow-remote` opts out for deployments that bring their own network boundary. `--auth required` is the authenticated alternative, see [Authentication](/docs/operations/auth).

## Liveness and joining

| Flag | Default | Purpose |
| --- | --- | --- |
| `--heartbeat-interval-sec` | `5` | How often the node heartbeats through the metadata store |
| `--node-timeout-sec` | `30` | How long a node may stay silent before it is fenced and its shards are recovered, see [Failover](/docs/design/failover#liveness) |
| `--join-timeout-sec` | `30` | The longest a starting node waits for its advertised addresses to reach it before it takes shards anyway. `0` skips the wait, see [Nodes](/docs/design/nodes#joining) |

- **The timeout** must be greater than the heartbeat interval, and startup refuses anything else.
- **Choosing values** is in [Tuning](/docs/operations/tuning#failover-and-joining).

## Metadata

`--meta-url` points at the SQL database holding the cluster metadata. Three forms are accepted.

```bash
--meta-url sqlite::memory:                        # tests, throwaway
--meta-url sqlite:./data/meta.db                  # single node, the default
--meta-url postgres://user:pass@host:5432/picomq  # cluster, postgresql:// works too
```

SQLite is a file, so it works for exactly one node. Every multi-node cluster needs Postgres, and all nodes must point at the same database, which is what makes them one cluster.

## Storage

`--storage` is the data bucket in the form `bucket-id@uri`, `-2@file://./objects` by default. The bucket id is the engine's internal identifier and any stable value works, and the URI selects the backend.

```bash
--storage=-2@file://./objects                # local filesystem
--storage=-2@s3://bucket?region=us-east-1    # S3 and compatible stores
```

S3 credentials come from the standard `AWS_*` environment variables. Compatible stores such as MinIO or RustFS take `endpoint` and `pathStyle` parameters on the URI:

```bash
--storage=-2@s3://picomq?region=us-east-1&endpoint=http://rustfs:9000&pathStyle=true
```

### Write-ahead log

`--wal` selects where the write-ahead log lives.

- **Reachable.** Every node keeps its WAL in object storage the other nodes can reach, since another node replays it when the node dies.
- **`file://`** can only be taken over on the same host, so it suits a single node, see [Write-ahead log](/docs/design/wal#takeover).
- **Flush settings** can also be parameters on the `--wal` location, by the rules in [Write-ahead log](/docs/design/wal#flush).

| `--wal` | WAL location |
| --- | --- |
| absent | The data bucket, under the next bucket id |
| `id@s3://...` | Its own bucket, for a different storage class or lifecycle rules |

| Flag | Default | Purpose |
| --- | --- | --- |
| `--write-path` | `wal` | How appends are made durable: `wal`, `direct`, or `auto`, see [Writes](/docs/design/writes#two-write-paths) |
| `--wal-flush-interval-ms` | `250` | How long an append that arrives alone waits for the flush that makes it durable |
| `--wal-flush-bytes` | `4 MiB` | Flush early once this many bytes wait |
| `--wal-min-flush-interval-ms` | `50` | The least time between two flushes that the byte trigger starts |
| `--wal-upload-threshold` | A quarter of the log cache's share of `--memory`, between `16 MiB` and `256 MiB` | Upload buffered records as data objects once this many bytes wait |
| `--wal-upload-interval-ms` | `0`, off | Upload buffered records this often even below the threshold |

### S3 Express One Zone for the WAL

The WAL bucket can be an [S3 Express One Zone](https://aws.amazon.com/s3/storage-classes/express-one-zone/) directory bucket while the data bucket stays on standard S3. Express PUTs are faster than standard S3 PUTs, so this cuts append acknowledgment latency without changing the data bucket's economics.

A directory bucket is detected automatically from AWS's reserved name suffix (`{base}--{zone-id}--x-s3`), which switches the client to Express session authentication. The `s3Express=true` URI parameter forces it explicitly.

```bash
--storage=-2@s3://picomq-data?region=us-east-1 \
--wal=-4@s3://picomq-wal--use1-az4--x-s3?region=us-east-1 \
--wal-flush-interval-ms 15
```

Three things make this setup effective:

- **Lower the flush interval.** The default `250` ms window exists to amortize standard S3 request costs. Express PUTs are faster and cheaper, so a `10` to `25` ms window turns the latency gain into client-visible acknowledgment latency.
- **Run the node in the bucket's availability zone.** The zone is encoded in the bucket name. Cross-zone access works but gives most of the latency win back.
- **Keep the Express residency short.** `--wal-upload-threshold` and `--wal-upload-interval-ms` control how quickly WAL data moves out to the data bucket. Express is single-zone storage, so acknowledged records carry that exposure until they land in the standard bucket.

## Memory and connections

A node sizes itself from one number, and each holder below takes a share of it unless its flag is set. The shares, and what each holder does when it is full, are in [Memory and backpressure](/docs/design/memory#shares).

| Flag | Default | Purpose |
| --- | --- | --- |
| `--memory` | The container's limit, or half of the machine's memory without one | Bytes of memory this node may use |
| `--wal-cache-size` | Its share | The log cache |
| `--log-memory-bytes` | Its share | Log memory |
| `--block-cache-size` | Its share | The block cache |
| `--index-cache-size` | Its share | The index cache |
| `--request-memory-bytes` | Its share | Request bodies and read responses held at once |
| `--max-open-streams` | Its share in handles, `1024` at least | Stream handles kept open |
| `--max-connections` | Its share in connections, and under the open-file limit | Client connections kept open, HTTP and Kafka together |
| `--connection-idle-timeout-sec` | `600` | How long a connection may have nothing in flight before the node closes it |

## Auth

A different token under an already-stored bootstrap id fails startup and never silently rotates a live credential. Bootstrap, token issuance, and client credentials are covered in [Authentication](/docs/operations/auth).

| Flag | Default | Purpose |
| --- | --- | --- |
| `--auth` | `off` | `required` gates every request on the stream and admin listeners and every Kafka connection. `off` allows loopback binds only |
| `--insecure-allow-remote` | off | Permit non-loopback binds with auth off, when something else guards the network |
| `--auth-bootstrap-token` | none | Root token in wire form, seeded at startup. Idempotent across restarts |
| `--auth-bootstrap-token-file` | none | Read the bootstrap token from a file instead, keeping it out of process listings. Not with `--auth-bootstrap-token` |

## TLS

Certificate names, rotation, and client trust are covered in [TLS](/docs/operations/tls).

| Flag | Default | Purpose |
| --- | --- | --- |
| `--tls-certificate` | none | PEM certificate chain for every listener. Turns on TLS. Needs `--tls-key` |
| `--tls-key` | none | PEM private key for the certificate |
| `--tls-ca-certificate` | none | PEM file of CA certificates this node trusts, on top of the system's, when it calls another node's admin listener. Needed when node certificates come from a private CA |
| `--tls-handshake-timeout-sec` | `10` | How long a client has to finish its TLS handshake |

## Behavior

The two read timeouts default below common proxy idle limits. Raise them only if every intermediary between clients and nodes is known to allow longer idle connections.

| Flag | Default | Purpose |
| --- | --- | --- |
| `--routing` | `redirect` | `redirect` sends clients to the owner with `307`. `local` serves everything locally, for single-node setups or a routing proxy in front |
| `--long-poll-timeout-sec` | `25` | How long a waiting read parks before returning empty |
| `--sse-max-duration-sec` | `55` | Connection cap for SSE, after which the client reconnects |
| `--max-chunk-size` | `65536` | Response chunk size for streamed reads |
| `--max-request-size` | `33554432` | Cap on a single request body. Oversized bodies get `413` |
| `--max-groups` | `10000` | Consumer groups held in memory at once. Groups without members are unloaded first |
