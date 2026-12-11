# Writes

An append is acknowledged only once it is durable in object storage. There is no node-local disk in the write path, so a node that dies loses nothing that was acknowledged.

The cost of that guarantee is one round trip to object storage, and the write path is shaped around paying it once for many records instead of once per record.

## The append path

An append arrives at the node that serves the partition, as an HTTP `POST` or a Kafka `Produce`.

1. The request reserves its size from the node's request memory before its body is read, see [Memory and backpressure](/docs/design/memory#requests).
2. The node checks the producer's epoch and sequence against the partition's [producer state](/docs/design/streams#producers) and assigns the next offsets.
3. It submits the records to the engine under a per-stream lock, so the order of offsets is fixed.
4. The caller waits for durability outside the lock. Requests sent ahead on the same stream share the same write.

Inside the engine the records go into the log cache, which serves tail reads, and are made durable on one of two paths.

## Two write paths

<div class="pico-diagram">
<svg viewBox="0 0 690 232" width="690" role="img" aria-label="On the wal path the appends of all shards go into one WAL object and are acknowledged once it is stored, while on the direct path the appends of one shard go straight into its data object and are acknowledged once that is committed.">
  <defs>
    <marker id="arrw" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <text x="20" y="22" class="sub">wal: one write for the node per flush</text>
  <rect x="20" y="34" width="140" height="52" class="box"/>
  <text x="90" y="57" text-anchor="middle" class="label">appends</text>
  <text x="90" y="74" text-anchor="middle" class="sub">of every shard</text>
  <rect x="200" y="34" width="140" height="52" class="box-accent"/>
  <text x="270" y="57" text-anchor="middle" class="label">WAL object</text>
  <text x="270" y="74" text-anchor="middle" class="sub">one PUT</text>
  <rect x="380" y="34" width="130" height="52" class="box"/>
  <text x="445" y="57" text-anchor="middle" class="label">acknowledged</text>
  <text x="445" y="74" text-anchor="middle" class="sub">once it is stored</text>
  <rect x="550" y="34" width="120" height="52" class="box"/>
  <text x="610" y="57" text-anchor="middle" class="label">data objects</text>
  <text x="610" y="74" text-anchor="middle" class="sub">uploaded later</text>
  <text x="20" y="134" class="sub">direct: one write for each shard with records</text>
  <rect x="20" y="146" width="140" height="52" class="box"/>
  <text x="90" y="169" text-anchor="middle" class="label">appends</text>
  <text x="90" y="186" text-anchor="middle" class="sub">of one shard</text>
  <rect x="200" y="146" width="140" height="52" class="box-accent"/>
  <text x="270" y="169" text-anchor="middle" class="label">data object</text>
  <text x="270" y="186" text-anchor="middle" class="sub">one PUT</text>
  <rect x="380" y="146" width="130" height="52" class="box"/>
  <text x="445" y="169" text-anchor="middle" class="label">commit</text>
  <text x="445" y="186" text-anchor="middle" class="sub">in SQL</text>
  <rect x="550" y="146" width="120" height="52" class="box"/>
  <text x="610" y="169" text-anchor="middle" class="label">acknowledged</text>
  <text x="610" y="186" text-anchor="middle" class="sub">once committed</text>
  <path d="M160 60 L192 60" class="edge" marker-end="url(#arrw)"/>
  <path d="M340 60 L372 60" class="edge" marker-end="url(#arrw)"/>
  <path d="M510 60 L542 60" class="edge-soft" marker-end="url(#arrw)"/>
  <path d="M160 172 L192 172" class="edge" marker-end="url(#arrw)"/>
  <path d="M340 172 L372 172" class="edge" marker-end="url(#arrw)"/>
  <path d="M510 172 L542 172" class="edge" marker-end="url(#arrw)"/>
</svg>
</div>

Both paths use the same log cache, data objects, object list, and reads. `--write-path` picks the policy for the node, `wal`, `direct`, or `auto`, and the default is `wal`.

| | `wal` | `direct` |
| --- | --- | --- |
| Where an append goes | The node's [write-ahead log](/docs/design/wal), then the log cache | Straight into the log cache, no WAL |
| Acknowledged when | The WAL write is done | The shard's data object is committed |
| Writes to object storage per flush | One for the node, whatever the number of shards | One for each shard with records |
| Bytes written | Twice, WAL then data object | Once |
| After a node dies | Its WAL is replayed | Nothing to replay |

### The `auto` policy

`auto` looks at each flush window and sets every shard's path for the next one.

- **The flush window** is `250` ms. A direct flush also goes early once `8 MiB` wait.
- **The WAL flush flags do not apply to direct appends.** `--wal-flush-interval-ms` and the other two move the WAL only.

| What the shard wrote in the last window | Path | Why |
| --- | --- | --- |
| `8 MiB` or more | Direct | It fills WAL objects on its own, so the WAL saves it no write, and the bytes go out once |
| Less, or nothing | WAL | One write covers all such shards, and they are acknowledged sooner than an upload and a commit would allow |

- **One path at a time.** A shard has appends pending on one path. An append for the other path waits until those are durable, and waiting appends go through in the order they came.
- **Switching.** A shard that goes from the WAL to direct takes what it still had waiting with it, in its first direct object.
- **A prefix, always.** What is acknowledged is a prefix of each stream, across a switch in either direction.

## Group commit

On the `wal` path, incoming records of all shards accumulate into a bulk, and each bulk becomes one `PUT`. A record is acknowledged only when its bulk and every bulk before it are stored.

- **Cost.** One write contains every record that arrived while the previous write was in flight, so per-record cost drops as concurrency rises.
- **Latency.** A single append on an idle node waits for the flush interval and one write to the object store, see [Write-ahead log](/docs/design/wal).
- **Settings.** When a bulk is written is set by the [flush settings](/docs/design/wal#flush).

## From the log cache to data objects

A background upload drains the log cache into data objects and commits them. On the `wal` path this is what lets the WAL be trimmed.

| Step | Detail |
| --- | --- |
| When | Once `--wal-upload-threshold` bytes wait, or every `--wal-upload-interval-ms` when that is set |
| What is written | One data object for each shard with records |
| Object ids | Prepared in SQL ahead of the upload, `16` uploads' worth in one commit, see [Garbage collection](/docs/design/gc#prepared-ids) |
| Commit | One commit adds the objects of every shard in the upload, each at its shard's current [epoch](/docs/design/ownership#the-epoch-is-the-fence). Readers see none of an object or all of it |
| After the commit | The WAL objects the upload covers hold no unique data and are deleted, which keeps the WAL short and recovery fast |

## When storage fails

| Failure | What the node does |
| --- | --- |
| A WAL write fails | The append fails with the durability error. The node drops what it kept in memory for that partition, so the next request reads the log's state again and a failed append is never half applied |
| The log cache is full | Appends wait until an upload frees it, see [Shares](/docs/design/memory#shares) |
| The WAL has too many bytes waiting to become durable | Appends wait. No upload is started, since it would free nothing and add writes to the storage the WAL is waiting on |
| The WAL has no space left | The node uploads the log cache at once, which lets the WAL be trimmed |
| An upload cannot be committed | The engine stops uploading, keeps the WAL, and the node stops itself as [failed](/docs/design/nodes#stopping). Its WAL is replayed by the lease holder |
| A producer retries a batch whose first attempt is still in flight | The retry is answered as a duplicate once the first attempt is durable, never before |

## Recovery

- **WAL appends** are replayed from the WAL, see [Recovery](/docs/design/wal#recovery).
- **Direct appends** need no replay. They were acknowledged only after their data object was committed.
