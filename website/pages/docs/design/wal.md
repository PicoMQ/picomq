# Write-ahead log

An append is acknowledged when its record is in the WAL. Each node has one WAL, either in object storage or on a disk of its own, and caches, committed objects, and compaction sit behind it.

## Contract

The engine drives the WAL through four operations.

| Operation | When | Contract |
| --- | --- | --- |
| Append | Every write | Store a framed batch, acknowledge in submission order |
| Read | Recovery | Return records from an offset forward |
| Trim | After a commit to data objects | Release everything below the committed offset |
| Reset | After recovery is uploaded | Start a new session from an empty log |

Both kinds store the same bulks: a header carrying the offset, the length, and the node's epoch, then records framed with a CRC32 each.

## Object WAL or disk WAL

| | Object WAL | Disk WAL |
| --- | --- | --- |
| Location | A bucket, the data bucket by default | `0@disk:///dev/...`, one per node |
| A bulk becomes | One object, every `batchInterval` | One device write, as soon as the previous one completes |
| Append latency | Tens of ms on S3, single digits on S3 Express | One synchronous device write |
| Fencing | A reservation object | An exclusive open of a disk no other node uses |
| When its node dies | The lease holder takes it over | It waits for the node to return, or for a [release](/docs/design/failover#release) |
| Records reach data objects | At the upload threshold | Also every `10` seconds by default, see [Tuning](/docs/operations/tuning#engine-memory) |

- **Object WAL** when every acknowledged record must survive losing the node, its disk, or its zone without an operator.
- **Disk WAL** when acknowledgement latency matters and a node's disk outlives the node, as a network volume does. Losing the disk itself gives up the records it held that were not yet in data objects.

## Object WAL

| | |
| --- | --- |
| Unit of write | One object per bulk, pipelined, acknowledged in order, see [Writes](/docs/design/writes#the-wal) |
| Key | `{prefix}{epoch}/wal/{start}-{end}`, under the node's prefix and the epoch it writes at |
| Reservation | `reservation/_kafka_{cluster}/{node}`, a small object naming the node and epoch that may write |
| Trim | The covered objects are deleted |

<div class="pico-diagram">
<svg viewBox="0 0 720 300" width="720" role="img" aria-label="The engine hands a framed batch to the WAL. It becomes one PUT under the node's epoch prefix. Before the batch is acknowledged the writer reads its reservation back, and the acknowledgement is released in order.">
  <defs>
    <marker id="arrwal" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="270" y="20" width="180" height="56" class="box"/>
  <text x="360" y="44" text-anchor="middle" class="label">framed batch</text>
  <text x="360" y="62" text-anchor="middle" class="sub">header, crc, records</text>
  <rect x="60" y="130" width="600" height="150" class="edge-soft"/>
  <text x="70" y="148" class="sub">object store</text>
  <rect x="90" y="170" width="260" height="56" class="box-accent"/>
  <text x="220" y="194" text-anchor="middle" class="label">PUT</text>
  <text x="220" y="212" text-anchor="middle" class="sub">{prefix}{epoch}/wal/{start}-{end}</text>
  <rect x="380" y="170" width="250" height="56" class="box"/>
  <text x="505" y="194" text-anchor="middle" class="label">reservation</text>
  <text x="505" y="212" text-anchor="middle" class="sub">read back before each ack</text>
  <text x="360" y="262" text-anchor="middle" class="sub">acknowledged in order, deleted on trim</text>
  <path d="M330 76 L220 162" class="edge" marker-end="url(#arrwal)"/>
  <path d="M350 198 L372 198" class="edge" marker-end="url(#arrwal)"/>
</svg>
</div>

### Fencing

- Starting the WAL writes the reservation for the node's epoch.
- After each completed bulk, and before acknowledging it, the writer reads the reservation back. If it names anyone else, or cannot be read, the writer is fenced and every later append fails.
- A takeover rewrites the reservation for the dead node before reading anything, so the dead writer can never acknowledge again.

### Parameters

| Parameter | Default | Effect |
| --- | --- | --- |
| `batchInterval` | `250` ms | How long records accumulate before a bulk is written |
| `maxBytesInBatch` | `8 MiB` | Size that closes a bulk early |
| `maxUnflushedBytes` | `1 GiB` | Bytes acknowledged but not yet uploaded to data objects before appends wait |
| `maxInflightUploadCount` | `50` | Bulks in flight at once |

Parameters go on the `--wal` URI, see [Configuration](/docs/operations/configuration#storage) and [Tuning](/docs/operations/tuning#append-latency).

### Takeover

Each node registers where its WAL lives. When a node is fenced, the lease holder opens that WAL as the dead node, in recovery mode, see [Failover](/docs/design/failover#taking-over). The takeover claim fences the dead node's writer before anything is read.

| The dead node's WAL is in | The lease holder can take it over if |
| --- | --- |
| An object store bucket | It can reach the bucket and sees the dead node's reservation at that epoch. The bucket may differ from its own |
| `file://` | It runs on the same host, which makes `file://` a single host setup |

A takeover that is refused is retried on each failover tick, and the dead node's open streams stay where they are until it succeeds or the node restarts.

## Disk WAL

The disk is a raw block device or a regular file, written with direct, synchronous writes, so a completed write is on stable storage. There is no batch timer: whatever arrives while one write is in flight forms the next bulk.

<div class="pico-diagram">
<svg viewBox="0 0 720 210" width="720" role="img" aria-label="The device starts with two header slots, written alternately. The rest is a ring of block aligned bulks that wraps from the end of the device back to the start of the ring.">
  <defs>
    <marker id="arrdisk" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="30" y="50" width="660" height="70" class="edge-soft"/>
  <rect x="40" y="60" width="80" height="50" class="box-accent"/>
  <text x="80" y="84" text-anchor="middle" class="label">slot 0</text>
  <text x="80" y="100" text-anchor="middle" class="sub">header</text>
  <rect x="126" y="60" width="80" height="50" class="box-accent"/>
  <text x="166" y="84" text-anchor="middle" class="label">slot 1</text>
  <text x="166" y="100" text-anchor="middle" class="sub">header</text>
  <rect x="222" y="60" width="96" height="50" class="box"/>
  <text x="270" y="90" text-anchor="middle" class="sub">bulk</text>
  <rect x="324" y="60" width="140" height="50" class="box"/>
  <text x="394" y="90" text-anchor="middle" class="sub">bulk</text>
  <rect x="470" y="60" width="70" height="50" class="box"/>
  <text x="505" y="90" text-anchor="middle" class="sub">bulk</text>
  <rect x="546" y="60" width="134" height="50" fill="none" class="edge-soft" stroke-dasharray="4 4"/>
  <text x="613" y="90" text-anchor="middle" class="sub">free</text>
  <text x="123" y="36" text-anchor="middle" class="sub">two 4 KiB slots, newest valid wins</text>
  <text x="451" y="36" text-anchor="middle" class="sub">ring of 4 KiB aligned bulks</text>
  <path d="M680 132 L680 160 L222 160 L222 122" fill="none" class="edge" marker-end="url(#arrdisk)"/>
  <text x="451" y="186" text-anchor="middle" class="sub">a bulk that reaches the end continues at the start of the ring</text>
</svg>
</div>

- **Header.** Each slot names the cluster, the node, the epoch of the last opening, and where the log starts. Slots are written alternately, so a crash during a header write leaves the other one intact.
- **Ring.** Offsets only grow, and a position is overwritten only after a trim that freed it is recorded in the header.
- **Format.** A node formats its disk when it starts and holds no open streams. A disk formatted for another cluster or node is refused.
- **Missing path.** With a `capacity`, a path that does not exist is created as a file of that size. This needs a file system that supports unnamed files, such as ext4, xfs, or btrfs.

### Parameters

| Parameter | Default | Effect |
| --- | --- | --- |
| `capacity` | The device size | Bytes of the device to use, and the size of a file that is created |
| `maxBulkBytes` | `256 KiB` | Largest bulk holding more than one record |
| `maxUnflushedBytes` | `256 MiB` | Bytes submitted but not yet written before appends wait |

The ring must hold what accumulates between two uploads. When it fills, appends wait for a forced upload, which trims it.

### Single writer

| Threat | What rules it out |
| --- | --- |
| A second process on the same host | The exclusive open, which fails while another process holds the disk |
| An earlier process of the same node | The same open, which succeeds only after that process has exited |
| Another node's disk at this path | The header names the cluster and the node |
| An opening at a stale epoch | The header holds the epoch of the last opening |
| A node that was fenced but still runs | It stops acknowledging once it has gone one node timeout without a heartbeat, see [Failover](/docs/design/failover#metadata-outages) |

The disk must be attached to one host at a time.

## Recovery

A node recovers its own WAL when it starts. The records past the last committed offset are uploaded to data objects, and the streams they belong to are closed.

| | Object WAL | Disk WAL |
| --- | --- | --- |
| Reads | The node's WAL objects past the last committed offset | The ring from the header's start offset |
| Stops at | The last object | The first bulk that fails its CRC, offset, node, or epoch check |
| After a node dies | The lease holder recovers it by taking it over | The node recovers it when it returns |

Acknowledged records are recovered because acknowledgement required the write to complete. Records in flight but never acknowledged may be absent.

## Durability

| Event | Object WAL | Disk WAL |
| --- | --- | --- |
| Node crash or restart | Nothing lost | Nothing lost |
| Host lost, disk kept | Nothing lost | Nothing lost once the node starts again on that disk |
| Disk lost, or the node released | Nothing lost, the WAL is in the bucket | Records not yet in data objects are given up |
| Zone lost | Depends on the bucket's storage class | As for a lost disk, when the disk lives in that zone |
