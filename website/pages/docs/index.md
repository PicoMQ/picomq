# Introduction

PicoMQ is a durable stream server. Clients create named streams, append records, and read them back over HTTP or the Kafka protocol.

Records are stored on S3-compatible object storage and cluster coordination goes through a SQL database. A node is a single binary with no local state worth backing up.

<div class="pico-diagram">
<svg viewBox="0 0 720 300" width="720" role="img" aria-label="Clients talk HTTP or Kafka to pico nodes, which write records to object storage and coordinate through SQL metadata.">
  <defs>
    <marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="114" width="130" height="72" class="box"/>
  <text x="85" y="146" text-anchor="middle" class="label">clients</text>
  <text x="85" y="164" text-anchor="middle" class="sub">HTTP or Kafka</text>
  <rect x="270" y="42" width="160" height="72" class="box-accent"/>
  <text x="350" y="74" text-anchor="middle" class="label">pico node 1</text>
  <text x="350" y="92" text-anchor="middle" class="sub">serve + admin</text>
  <rect x="270" y="186" width="160" height="72" class="box-accent"/>
  <text x="350" y="218" text-anchor="middle" class="label">pico node 2</text>
  <text x="350" y="236" text-anchor="middle" class="sub">serve + admin</text>
  <rect x="540" y="42" width="160" height="72" class="box"/>
  <text x="620" y="68" text-anchor="middle" class="label">SQL metadata</text>
  <text x="620" y="86" text-anchor="middle" class="sub">Postgres or SQLite</text>
  <text x="620" y="101" text-anchor="middle" class="sub">who owns what</text>
  <rect x="540" y="186" width="160" height="72" class="box"/>
  <text x="620" y="212" text-anchor="middle" class="label">object storage</text>
  <text x="620" y="230" text-anchor="middle" class="sub">S3 compatible</text>
  <text x="620" y="245" text-anchor="middle" class="sub">every record</text>
  <path d="M150 138 L262 90" class="edge" marker-end="url(#arr)"/>
  <path d="M150 162 L262 210" class="edge" marker-end="url(#arr)"/>
  <path d="M430 78 L532 78" class="edge" marker-end="url(#arr)"/>
  <path d="M430 222 L532 222" class="edge" marker-end="url(#arr)"/>
  <path d="M430 100 L532 200" class="edge" marker-end="url(#arr)"/>
  <path d="M430 200 L532 100" class="edge" marker-end="url(#arr)"/>
</svg>
</div>

## Vision

PicoMQ treats a stream as a small, disposable unit. Streams are named like URL paths, created with one request, and cost nothing while idle.

A deployment can hold ten streams or millions, one per order, per session, per device, or per job.

Object storage is what makes that granularity economical.

- **Durability never depends on a node.** Every record ends up in object storage, and the write-ahead log sits there too.
- **An idle stream costs its objects and one row.** A topic is one row in the database, a partition has no row of its own, and an idle stream takes no memory on a node.
- **Coordination goes through a SQL database.** There is no consensus protocol and no broker disks.

The structure follows from that.

- **Replaceable nodes.** A node can be stopped and replaced at any time because it holds no unique state.
- **Capacity.** Adding it is starting another process, which takes its share of the load.
- **No data moves.** A stopping node frees what it serves for the others, and a crashed one has it recovered after a timeout.

## Features

- **Zero-disk nodes.** Records are stored on S3-compatible storage. The write-ahead log goes there too. A node keeps caches, nothing more.
- **SQL as the control plane.** Cluster metadata lives in versioned tables in Postgres, or SQLite for a single node. A node keeps in memory only what routing needs, see [Metadata](/docs/design/metadata).
- **Sized from the node.** Every cache and buffer takes a share of the node's memory, and requests wait when it is full, see [Memory and backpressure](/docs/design/memory).
- **Three wire protocols.** The native Pico protocol, the Durable Streams open protocol, and the Kafka wire protocol for standard Kafka clients. Same engine underneath.
- **HTTP or Kafka, your choice.** Create with `PUT`, append with `POST`, read with `GET`, tail with long polling or SSE. Or point any Kafka producer or consumer at the node. Both see the same streams.
- **Partitions and consumer groups.** Topics can have many partitions, and one group coordinator serves Kafka and HTTP consumer groups.
- **Automatic failover.** A dead node is detected and fenced, its buffered records are recovered, and the active nodes serve its streams. See [Failover](/docs/design/failover).
- **Automatic balancing.** Streams are grouped into shards, and shards move between nodes without losing writes as nodes join, leave, or change their share. See [Transfers](/docs/design/transfers).
- **Fencing everywhere.** Node epochs, shard epochs, and WAL reservations keep zombie processes from corrupting anything.
- **One binary.** `pico` is the server, the client, the admin CLI, and the benchmark tool. The admin [console](/docs/operations/console) is embedded in it.

## Use cases

PicoMQ suits anything modeled as many ordered, resumable streams: a stream per user session or chat, per device, per workflow run, or per agent conversation. Readers resume from any position, so it also serves audit trails, per-entity event history, and real-time delivery to many concurrent readers.

An append costs one write to the write-ahead log in object storage, so its latency is the store's write latency, see [Write-ahead log](/docs/design/wal).