# Overview

A PicoMQ deployment has three components:

| Component | Holds | Options |
| --- | --- | --- |
| Node | Caches | `pico serve` process |
| Object store | Data objects and the write-ahead log | S3 and compatible stores, local filesystem |
| SQL database | Cluster metadata and the maintenance lease | Postgres, SQLite for a single node |

## Anatomy of a node

Each node runs the same stack: three listeners, and the same layers behind them.

- **HTTP listener.** Speaks the Pico protocol or Durable Streams.
- **Kafka listener.** Serves Kafka clients.
- **Admin listener.** Serves the [admin API](/docs/operations/admin) and the [console](/docs/operations/console).
- **Ownership router.** Decides whether this node serves a partition or redirects, see [Ownership and routing](/docs/design/ownership).
- **Topic layer.** Maps names to topics, partitions, and logs, see [Topics and streams](/docs/design/streams).
- **Group coordinator.** Runs [consumer groups](/docs/design/groups).
- **Engine.** `s3stream` moves records to and from storage.

<div class="pico-diagram">
<svg viewBox="0 0 559 434" width="559" role="img" aria-label="A node runs listeners, routing, topics and groups, and the engine, which writes to object storage while topics and groups commit commands to the SQL metadata.">
  <defs>
    <marker id="arr2" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <g transform="translate(34 6)">
    <rect x="-14" y="14" width="519" height="288" class="edge-soft"/>
<text x="-4" y="30" class="sub">pico node</text>
    <rect x="0" y="40" width="216" height="56" class="box"/>
<text x="108" y="64" text-anchor="middle" class="label">protocol listener</text>
<text x="108" y="82" text-anchor="middle" class="sub">Pico, Durable Streams, Kafka</text>
    <rect x="276" y="40" width="216" height="56" class="box"/>
<text x="383" y="64" text-anchor="middle" class="label">admin listener</text>
<text x="383" y="82" text-anchor="middle" class="sub">API, console</text>
    <rect x="0" y="136" width="216" height="56" class="box"/>
<text x="108" y="160" text-anchor="middle" class="label">ownership router</text>
<text x="108" y="178" text-anchor="middle" class="sub">serve here or 307</text>
    <rect x="276" y="136" width="216" height="56" class="box"/>
<text x="383" y="160" text-anchor="middle" class="label">topics and groups</text>
<text x="383" y="178" text-anchor="middle" class="sub">partitions, logs, offsets</text>
    <rect x="0" y="232" width="216" height="56" class="box-accent"/>
<text x="108" y="256" text-anchor="middle" class="label">s3stream engine</text>
<text x="108" y="274" text-anchor="middle" class="sub">WAL, objects, caches</text>
    <rect x="276" y="352" width="216" height="56" class="box"/>
<text x="383" y="376" text-anchor="middle" class="label">SQL database</text>
<text x="383" y="394" text-anchor="middle" class="sub">metadata, lease</text>
    <rect x="0" y="352" width="216" height="56" class="box"/>
<text x="108" y="376" text-anchor="middle" class="label">object storage</text>
<text x="108" y="394" text-anchor="middle" class="sub">data objects, WAL</text>
    <path d="M108 96 L108 132" class="edge" marker-end="url(#arr2)"/>
    <path d="M216 164 L272 164" class="edge" marker-end="url(#arr2)"/>
    <path d="M306 192 L306 260 L220 260" class="edge" marker-end="url(#arr2)"/>
    <path d="M108 288 L108 348" class="edge" marker-end="url(#arr2)"/>
    <path d="M383 192 L383 348" class="edge" marker-end="url(#arr2)"/>
    <text x="116" y="331" text-anchor="start" class="sub">records</text>
    <text x="391" y="331" text-anchor="start" class="sub">metadata commands</text>
    <text x="246" y="156" text-anchor="middle" class="sub">owner</text>
  </g>
</svg>
</div>

The engine is the only writer of record data. It makes each append durable in object storage before it is acknowledged, packs records into larger data objects in the background, and serves reads from caches when it can, see [Writes](/docs/design/writes) and [Reads](/docs/design/reads).

## Streams, shards, and nodes

A topic is one row, a partition has no row of its own, and a stream takes no memory while it is idle. So the number of streams does not set the size of a node's memory, see [Memory and backpressure](/docs/design/memory).

| Unit | What it is | Detail |
| --- | --- | --- |
| Stream | The log of one partition | [Topics and streams](/docs/design/streams) |
| Shard | A fixed group of streams. A node serves whole shards, and a shard is what moves between nodes | [Ownership and routing](/docs/design/ownership#shards) |
| Node | A process that serves its share of the shards | [Nodes](/docs/design/nodes) |

## Metadata

All cluster state changes are commands, such as registering a node, taking a shard, committing objects, or fencing a dead node. A node applies a batch of commands inside one SQL transaction and writes the rows they change at the next cluster version.

- **Ordering.** The database provides the ordering, which is the property a consensus protocol would otherwise supply. The current version is the metadata version seen in the admin API.
- **What a node holds.** Every node keeps the node and shard rows in memory, which is all that routing needs, and reads topics, groups, and tokens through a cache.
- **No node talks to another** to agree on state. The details are in [Metadata](/docs/design/metadata).

## Request routing

Any node accepts any request, and a request for a partition served elsewhere gets a `307` redirect to its owner over HTTP, or `NOT_LEADER_OR_FOLLOWER` over Kafka. Fencing backs this up, so a stale view can cost a hop but never produce two writers, see [Ownership and routing](/docs/design/ownership#routing).

## Background work

A few loops run outside the request path, some on every node and the rest only on the node holding the SQL [lease](/docs/design/leases). None of them is a special role: whichever node holds the lease does that work, and losing it moves the work elsewhere.

| Loop | Runs on | Does |
| --- | --- | --- |
| Catch-up | Every node | Reads the rows other nodes committed, see [Metadata](/docs/design/metadata#catching-up) |
| Heartbeat | Every node | Shows the node is alive, see [Failover](/docs/design/failover#liveness), and stops it once it is fenced, see [Nodes](/docs/design/nodes#stopping) |
| Upload | Every node | Writes buffered records to data objects, see [Writes](/docs/design/writes#from-the-log-cache-to-data-objects) |
| Compaction | Every node | Merges and rewrites the objects of the shards it serves, see [Garbage collection](/docs/design/gc#compaction) |
| Balancer | Every node | Hands a shard to a node below its share, see [Transfers](/docs/design/transfers#balancing) |
| Failover | Lease holder | Fences silent nodes, recovers their shards, and removes their rows, see [Failover](/docs/design/failover) |
| Sweep | Lease holder | Deletes the files of dropped objects and of uploads that never committed, see [Garbage collection](/docs/design/gc#two-phase-deletion) |
| TTL sweep | Lease holder | Deletes topics whose TTL lapsed |
| Token expiry | Lease holder | Removes expired tokens |
| Purge | Lease holder | Deletes old tombstones, see [Metadata](/docs/design/metadata#purge) |
