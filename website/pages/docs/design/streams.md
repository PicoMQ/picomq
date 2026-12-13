# Topics and streams

Clients name a **topic**, which has one or more **partitions**, numbered from `0`. Each partition is a **log**, and each log is one **stream** in the engine.

Consumer groups have logs too, see [Consumer groups](/docs/design/groups).

<div class="pico-diagram">
<svg viewBox="0 0 690 224" width="690" role="img" aria-label="The topic orders has first stream 7340032, so its partitions 0, 1 and 2 are the streams 7340032, 7340033 and 7340034, in shards 7, 8 and 9.">
  <defs>
    <marker id="arrs" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="10" y="86" width="110" height="52" class="box"/>
  <text x="65" y="109" text-anchor="middle" class="label">/orders</text>
  <text x="65" y="126" text-anchor="middle" class="sub">topic name</text>
  <rect x="160" y="86" width="140" height="52" class="box-accent"/>
  <text x="230" y="109" text-anchor="middle" class="label">topic row</text>
  <text x="230" y="126" text-anchor="middle" class="sub">first stream 7340032</text>
  <rect x="340" y="20" width="160" height="44" class="box"/>
  <text x="420" y="39" text-anchor="middle" class="label">partition 0</text>
  <text x="420" y="55" text-anchor="middle" class="sub">stream 7340032</text>
  <rect x="340" y="90" width="160" height="44" class="box"/>
  <text x="420" y="109" text-anchor="middle" class="label">partition 1</text>
  <text x="420" y="125" text-anchor="middle" class="sub">stream 7340033</text>
  <rect x="340" y="160" width="160" height="44" class="box"/>
  <text x="420" y="179" text-anchor="middle" class="label">partition 2</text>
  <text x="420" y="195" text-anchor="middle" class="sub">stream 7340034</text>
  <rect x="540" y="20" width="130" height="44" class="box"/>
  <text x="605" y="39" text-anchor="middle" class="label">shard 7</text>
  <text x="605" y="55" text-anchor="middle" class="sub">(7 + 0) % 256</text>
  <rect x="540" y="90" width="130" height="44" class="box"/>
  <text x="605" y="109" text-anchor="middle" class="label">shard 8</text>
  <text x="605" y="125" text-anchor="middle" class="sub">(7 + 1) % 256</text>
  <rect x="540" y="160" width="130" height="44" class="box"/>
  <text x="605" y="179" text-anchor="middle" class="label">shard 9</text>
  <text x="605" y="195" text-anchor="middle" class="sub">(7 + 2) % 256</text>
  <path d="M120 112 L152 112" class="edge" marker-end="url(#arrs)"/>
  <path d="M300 104 L332 46" class="edge" marker-end="url(#arrs)"/>
  <path d="M300 112 L332 112" class="edge" marker-end="url(#arrs)"/>
  <path d="M300 120 L332 178" class="edge" marker-end="url(#arrs)"/>
  <path d="M500 42 L532 42" class="edge" marker-end="url(#arrs)"/>
  <path d="M500 112 L532 112" class="edge" marker-end="url(#arrs)"/>
  <path d="M500 182 L532 182" class="edge" marker-end="url(#arrs)"/>
</svg>
</div>

## Names

- **Paths.** Topic names are paths, such as `/logs/api`.
- **One separator.** Slashes and dots are the same separator: `/logs/api`, `/logs.api`, and `logs.api` all name one topic, whose canonical form is `logs.api`. A topic remembers the spelling it was created with and answers to every spelling.
- **Kafka name.** The canonical form is also the topic's Kafka name, when it is a legal Kafka name: at most `249` characters from letters, digits, `.`, `_`, and `-`. A topic whose canonical form is not legal in Kafka exists only over HTTP.
- **Reserved.** The first segment may not start with `_`. That namespace belongs to PicoMQ's own routes, `/_streams` and `/_groups`, and a name in it is refused on every protocol: `400` over HTTP, `INVALID_TOPIC_EXCEPTION` over Kafka.

## What is stored

A topic is one row in `pico_topics`, described in [Metadata](/docs/design/metadata#tables). Nothing is stored per partition.

| In the row | Holds |
| --- | --- |
| Name | The canonical name, and the spelling the topic was created with |
| Id | The topic id, which a deleted and recreated name does not share |
| Settings | Partition count, content type, TTL or expiry, retention, closed |
| First stream | The first of the stream ids the topic was given. Divided by `1048576` it is the topic's log number |
| Chosen shards | The shard of each partition that was put on a chosen node |

- **Streams.** A topic is given a run of `1048576` stream ids in the commit that creates it. Partition `i` is the stream `first stream + i`, so a topic has at most `1048576` partitions and no partition needs a row.
- **Shards.** A stream sits in a [shard](/docs/design/ownership#shards), which is what a node serves and what moves between nodes.
- **Groups.** A consumer group's log gets its stream the same way, in `pico_groups`.

## Creating a topic

Creating a topic is one commit: the row is written and its run of stream ids is taken, only if the name is still free.

| Create | Result |
| --- | --- |
| A new name | The topic, ready at once |
| A name that exists with the same settings | The existing topic |
| A name that exists with different settings | A conflict |
| Two nodes creating one name at once | Both get the topic of the commit that landed first |

A create that carries records goes through one more state, so no request sees a topic whose first records are not written yet.

| State | Becomes ready | Is removed |
| --- | --- | --- |
| Creating, by node `n` | By node `n`, once the records are durable | By node `n` when the write fails, or by any node once `n` is gone |
| Ready | On any change to it | By any node |

- **First records.** Partition `0` of such a topic is put in a shard the creating node serves, so the records are written there.
- **Growing.** Partitions can be added later, never removed, up to `10000` in one step, through Kafka's `CreatePartitions` or the HTTP [topic config](/docs/api#topic-config). Growing changes only the partition count in the row.

## Offsets

Records in a partition occupy consecutive offsets starting at `0`, and two numbers bound the readable range.

- **Stable.** Offsets are assigned at append time by the node that serves the partition and never change, across restarts, transfers, failover, and compaction.
- **Resumable.** A reader can store an offset and resume from it at any time.

| Offset | Moves when |
| --- | --- |
| Start | The partition is trimmed, or retention drops its oldest records. Offsets below it are gone |
| End | An append becomes durable |

## Lifecycle

| Event | What happens |
| --- | --- |
| Seal | The topic is marked closed. Appends are refused, reads continue to the end. Only a topic with one partition can be sealed |
| Trim | The partition's start moves forward at once, and the records below it are dropped by the next [compaction](/docs/design/gc#compaction) of their objects |
| Retention | Old data is dropped from each partition and the topic stays, see [Retention](#retention) |
| TTL | A topic with a TTL expires when nothing appends to it or reads it for that long. One with an expiry time expires at that time. The lease holder deletes expired topics |
| Delete | The row is removed in one commit, so the name is reusable at once. The records are dropped when their objects are next compacted, see [Garbage collection](/docs/design/gc) |

## Retention

A topic can limit how much each partition keeps, by age, by size, or both. Unset means unlimited, which is the default.

| Limit | Keeps |
| --- | --- |
| `retention.ms` | Data written within that many milliseconds |
| `retention.bytes` | At least the newest that many bytes |

- **By write time.** Age is when PicoMQ wrote the data, not the timestamps producers put on records. Backfilled data is kept for the full period after it arrives.
- **Whole objects by age.** A partition's records in a data object expire once the latest write that object holds is older than the limit.
- **Gone for readers first.** The node that serves a shard works out, at each [retention pass](/docs/design/gc#the-retention-pass), where each partition's kept records begin. The partition starts there from then on, whether or not the older records are still in storage.
- **Removed from storage later.** The records are dropped when their object is rewritten, see [Compaction](/docs/design/gc#compaction).
- **The last block stays.** Retention never drops the newest block of a partition, so an idle partition keeps its end offset and its last producer's state.
- **Readers behind the start.** A Kafka consumer gets `OFFSET_OUT_OF_RANGE`. An HTTP read from below the start is answered `410`, and `HEAD` reports the start as `Pico-Start-Seq`.

## Producers

A retried append is never written twice. The producer state of a partition lives in its log, so it writes nothing to SQL and a node that takes over a partition reads the state from the records.

| | HTTP producers | Kafka producers |
| --- | --- | --- |
| Identity | `Pico-Producer-Id` and `Pico-Producer-Epoch`, or `Producer-Id` and `Producer-Epoch` on Durable Streams | Producer id and epoch from `InitProducerId` |
| In the log | A control record in front of the batches of each append, naming the producer and its sequence | The producer id, epoch, and base sequence in the batch header, as the client sent them |
| Deduplication | A sequence at or below the last accepted is acknowledged without writing, a new epoch starts at `0` | The last `5` batches per producer, as in Kafka |

- **Control records.** They take no offsets and no client sees them.
- **Checkpoints.** An append that crosses a multiple of `4096` offsets carries a checkpoint of the whole state, so the state is read from at most that many offsets below the end.
- **Read when needed.** A node reads the state on the first request that carries a producer or a `Stream-Seq`, or that crosses a checkpoint, and keeps it in its [log memory](/docs/design/memory#shares). Appends without those change nothing in it.
- **Limits.** An append from a producer at a stale epoch is rejected. Producers idle for `24` hours are forgotten, and a partition tracks at most `1024`.
- **Unknown producers.** A Kafka producer id the log has no state for is accepted at any first sequence, as a Kafka broker does once a producer's records have expired.
- **`Stream-Seq`.** A Durable Streams writer that sends `Stream-Seq` gets a stronger promise: a sequence that regresses is refused across restarts and transfers too. The accepted value travels in a control record like the rest of the state.

A trim or retention can remove the records the state is read from.

| Records removed by | Producer state on a node that reads it afterwards |
| --- | --- |
| An explicit trim | Kept. Before the trim, the node saves the state to `pico_producers`, one row per stream |
| Retention, one producer on the partition | Kept, from the last block, which retention never drops |
| Retention, several producers | Kept for the producers with a record left. One whose records all expired starts a new epoch |
