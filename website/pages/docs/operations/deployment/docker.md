# Docker

A PicoMQ cluster is defined by two shared resources: every node points at the same Postgres database and the same object storage bucket. There is no seed list and no quorum to size.

A node that starts with the right `--meta-url` and `--storage` registers itself, checks that its advertised addresses reach it, and joins.

This page covers running nodes yourself, from a bare binary to Docker Compose.

## Single node

One node with SQLite and a local directory is a complete deployment, suitable for development and small single-machine workloads.

```bash
pico serve --meta-url sqlite:./data/meta.db --storage=-2@file://./objects
```

Durability follows the storage. With `file://` the data is as durable as that disk, and pointing the same single node at S3 gives object store durability without running Postgres.

## Cluster

Each node needs its own `--node-id`, the shared Postgres URL, the shared bucket, and addresses that clients and other nodes can reach.

```bash
pico serve --node-id 1 --listen 0.0.0.0:4437 \
    --http-address http://node1.internal:4437 \
    --kafka-listen 0.0.0.0:9092 --kafka-advertise node1.internal:9092 \
    --auth required --auth-bootstrap-token-file /run/secrets/pico-root \
    --meta-url postgres://user:pass@pg:5432/picomq \
    --storage=-2@s3://picomq?region=us-east-1
```

| Concern | What to set |
| --- | --- |
| Identity | A fixed `--node-id` for each node, or `auto` where nodes are replaced and never restarted, see [Nodes](/docs/design/nodes#identity) |
| Auth | Binding beyond loopback requires `--auth required` or an explicit `--insecure-allow-remote`. The shared bootstrap token is idempotent across nodes and restarts, see [Authentication](/docs/operations/auth) |
| Kafka | The Kafka listener authenticates with the same tokens over SASL and needs its own advertised address |
| WAL | Every node keeps its WAL in the bucket, so any node can replay a dead node's WAL, see [Configuration](/docs/operations/configuration#write-ahead-log) |
| Routing | Clients are redirected to a partition's owner at its advertised address, so they must reach every node directly. A load balancer works as the entry point, but it should not be the only reachable address |
| Joining | A node waits for its advertised addresses to reach it before it takes shards. Where a node cannot reach those addresses from inside its own container, such as host ports, set `--join-timeout-sec 0`, see [Nodes](/docs/design/nodes#joining) |

## Images and compose

One image is published to GitHub Container Registry for every release.

| Image | Tags | Contents |
| --- | --- | --- |
| `ghcr.io/picomq/picomq` | `latest`, version, major.minor, commit SHA | The `pico` binary with the console embedded |

The repository has two compose harnesses.

| Harness | Starts | Auth |
| --- | --- | --- |
| `harness/aio` | Postgres and RustFS alongside one or two nodes | Off by default. `PICO_AUTH=required` in `.env` turns it on with a known dev bootstrap token |
| `harness/byo` | Nodes against an existing Postgres and object store, configured through `.env` | Required. It refuses to start without a bootstrap token |

- **Join timeout.** The files that advertise host ports, which a node cannot reach from inside its container, set `PICO_JOIN_TIMEOUT_SEC` to `0`.

```bash
cd harness/aio && cp .env.example .env
docker compose up --build                            # 1 node
docker compose -f compose.lite.yml up --build        # 1 node, SQLite and local files, no Postgres or RustFS
docker compose -f compose.cluster.yml up --build     # 2 nodes
PICO_CERTS=./certs docker compose -f compose.cluster.yml -f compose.tls.yml up --build   # 2 nodes with TLS
```

The TLS layer mounts `certificate.pem` and `key.pem` from `PICO_CERTS` into both nodes and serves `https://localhost:4437`, `https://localhost:4438`, and Kafka over TLS on `9092` and `9093`, see [TLS](/docs/operations/tls).

## Health and readiness

| Probe | Answers | Use as |
| --- | --- | --- |
| `/health` | Whenever the process is up | A liveness check |
| `/ready` | Ready when the node is serving, registered, and not fenced. A joining node is ready | The signal to route traffic to the node |

- **Drain.** `--shutdown-drain-sec` makes the node fail `/ready` for that long while still serving, which gives a load balancer time to move traffic before the node hands off.
- **Stop timeout.** The orchestrator's stop timeout must cover `--shutdown-drain-sec`, `--shutdown-timeout-sec`, and a few seconds for the upload and the commit. Otherwise the node is killed first and its shards wait for the node timeout. Docker's default of `10` seconds is as long as the default shutdown timeout alone.

## Restarts and upgrades

Restarting a node is safe at any moment, since acknowledged data is durable in object storage and the new process registers at a higher epoch. What the cluster does in each case is in [Nodes](/docs/design/nodes#stopping) and [Failover](/docs/design/failover).

| The node | Its shards | Clients see |
| --- | --- | --- |
| Gets `SIGTERM` | Are freed after the drain, and the other nodes take them on the next request | Live reads end with `503`, other requests are redirected |
| Crashes or loses its network | Are recovered after `--node-timeout-sec`, once its WAL is replayed | Retryable errors until then |
| Is fenced while still running | Are recovered as for a crash. The node exits with code `1` | The same |
| Restarts under the same id before it was recovered | Are taken back by the node, which replays its own WAL | Retryable errors until it serves again |

- **Upgrades** are rolling restarts, one node at a time. Wait for the restarted node to show as `active` in `pico admin nodes` before the next one.
- **Exit code `1`.** A node that exits with it should be restarted by the orchestrator.
- **Metadata outage.** Nodes keep serving and nobody is fenced, see [Metadata outages](/docs/design/failover#metadata-outages).

## Growing the cluster

| Change | How | What follows |
| --- | --- | --- |
| Add a node | Start one with a new id against the same database and bucket | It joins, and the [balancer](/docs/design/transfers#balancing) hands it its share of the shards |
| Drain a node | `pico admin set-slots 1 --slots 0` | Every shard is moved off it |
| Remove a node | Stop it | It frees its shards, and its row is removed |
| Shift load | Change a node's slots | Shards move until the shares match |
