# Reads

Reads are served by the node that serves the partition's [shard](/docs/design/ownership#shards) and answered from the fastest tier that holds the data.

A consumer following the tail almost never touches the object store, and a consumer replaying history streams out of it through a readahead cache.

Every read is bounded by the stream's confirm offset, the highest offset that is durable. A record becomes readable at the same moment it becomes durable, never before, so a reader cannot observe data that a crash could take back.

## The tiers

A read at offset `n` walks down until something answers.

<div class="pico-diagram">
<svg viewBox="0 22 720 262" width="720" role="img" aria-label="A read checks the tail cache, then the log cache, then the block cache, and finally fetches from the object store with readahead.">
  <defs>
    <marker id="arrr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="40" width="190" height="56" class="box"/>
  <text x="115" y="64" text-anchor="middle" class="label">read at n</text>
  <text x="115" y="82" text-anchor="middle" class="sub">bounded by confirm offset</text>
  <rect x="270" y="40" width="200" height="56" class="box"/>
  <text x="370" y="64" text-anchor="middle" class="label">tail cache</text>
  <text x="370" y="82" text-anchor="middle" class="sub">recent records, per stream</text>
  <rect x="270" y="130" width="200" height="56" class="box"/>
  <text x="370" y="154" text-anchor="middle" class="label">log cache</text>
  <text x="370" y="172" text-anchor="middle" class="sub">not yet uploaded blocks</text>
  <rect x="270" y="220" width="200" height="56" class="box"/>
  <text x="370" y="244" text-anchor="middle" class="label">block cache</text>
  <text x="370" y="262" text-anchor="middle" class="sub">pages of committed objects</text>
  <rect x="530" y="220" width="170" height="56" class="box-accent"/>
  <text x="615" y="244" text-anchor="middle" class="label">object store</text>
  <text x="615" y="262" text-anchor="middle" class="sub">GET with readahead</text>
  <path d="M210 68 L262 68" class="edge" marker-end="url(#arrr)"/>
  <path d="M370 96 L370 122" class="edge" marker-end="url(#arrr)"/>
  <path d="M370 186 L370 212" class="edge" marker-end="url(#arrr)"/>
  <path d="M470 248 L522 248" class="edge" marker-end="url(#arrr)"/>
  <text x="380" y="115" class="sub">miss</text>
  <text x="380" y="205" class="sub">miss</text>
  <text x="480" y="240" class="sub">miss</text>
</svg>
</div>

| Tier | Holds | Filled by |
| --- | --- | --- |
| Tail | The most recent records of each partition, up to `4096` records or `4 MiB` | Appends |
| Log cache | Every record that is not in a data object yet | Appends |
| Block cache | Blocks of data objects, evicted by LRU, with a readahead window that grows as a sequential reader keeps reading | Reads |
| Object store | Everything | Uploads |

- **One copy.** The tail holds views into the records the log cache stores, not copies.
- **Bounded.** The tails and producer state of all partitions share the node's log memory, and each cache has its own share, see [Memory and backpressure](/docs/design/memory#shares).
- **One fetch per block.** A block is fetched with one `GET` however many readers wait on it.
- **No listing.** The node that serves a shard holds the shard's object list from `pico_objects`. Each object's index block says which offsets of which streams it holds, and index blocks are cached.

## Waiting at the tail

A consumer that has read everything should not busy-poll. A read that arrives at the confirm offset returns immediately with an empty body and an up-to-date marker, and the client can instead ask to wait.

| Way to wait | Behaviour |
| --- | --- |
| Long poll | The request parks on a per-stream waiter until new data is durable, the stream closes, or the timeout lapses, `25` seconds by default |
| SSE | A client that accepts `text/event-stream` gets each new record as an event on a held-open response. The connection is recycled after `55` seconds, and the client reconnects from its last offset |
| Kafka fetch with a wait time | Parks on the same waiter |

- **Latency.** The waiter is woken at the moment an append becomes durable, so delivery latency is the durability latency and nothing more.
- **Proxies.** Both timeouts sit below common proxy idle limits, so intermediaries never see an idle connection they might kill.
- **Connections.** A waiting read counts as a request in flight, so its connection is never closed as idle, see [Memory and backpressure](/docs/design/memory#connections).
- **Shutdown.** A node that stops ends every waiting read, see [Clean stop](/docs/design/nodes#clean-stop).

## Response memory

The bytes of a read response are reserved from the node's request memory before the records are copied into it, so many reads at once cannot build more than the node can hold. What a read gets when there is no room is in [Memory and backpressure](/docs/design/memory#requests).

## Reading through a move

A read reaching a node that does not serve the partition follows the rules in [Ownership and routing](/docs/design/ownership#routing).

- **Offsets are stable.** When a shard moves, through a transfer or failover, a consumer resumes on the new owner from exactly where it left off.
- **Caches start cold.** The first reads after a move pay object store latency until the tail warms up again.
