# Ownership and routing

Each stream is served by exactly one node at a time. Single ownership is what keeps the rest of the design simple: offsets are assigned in one place, caches are coherent because only one node writes, and appends never coordinate across nodes.

Streams are not owned one by one. They are grouped into shards, and a node serves whole shards.

## Shards

| | |
| --- | --- |
| Count | `--shards`, `256` by default. The first node to start a cluster sets it, and it stays for the cluster's life |
| Stream to shard | `(log number + partition) % shard count`, with the log number from the topic's first stream, see [Topics and streams](/docs/design/streams#what-is-stored) |
| Chosen shard | A partition that has to be on a named node is put in a shard that node owns, kept in the topic's row. Kafka `CreateTopics` and `CreatePartitions` with replica assignments do this, and so does a create that carries records |
| Row | `pico_shards` holds the node that has the shard, and the shard's epoch |
| Holder | The node whose [write-ahead log](/docs/design/wal) has the shard's records that are not in a data object yet |
| Contents | The shard's data objects and trims, in `pico_objects` and `pico_trims`. A node that takes a shard reads those rows and nothing from object storage |

- **No row per stream.** A stream has no owner, no epoch, and no row of its own, so the number of streams costs the shards nothing.
- **Whole shards move.** Taking, freeing, transferring, and recovering work on shards, and one commit can change many of them.

## The epoch is the fence

Every change of who holds a shard raises the shard's epoch, and a commit of data objects lands only at the current one. A node that lost a shard cannot commit to it again, even if it keeps running.

A node asks for one of four changes, and the answer depends on who holds the shard.

| The shard is | Take | Raise the epoch | Free | Transfer |
| --- | --- | --- | --- | --- |
| Free | Goes to the node that asks | Refused | Refused | Refused |
| Held by the node that asks | Refused | Kept | Becomes free | Goes to an active node |
| Held by another node that is not fenced | Fenced | Fenced | Fenced | Fenced |
| Held by a fenced node | Refused | Kept | Becomes free | Refused |

- **Fenced** means the request named an epoch that is no longer current, or a shard that is someone else's. The node drops what it believed about the shard.
- **A fenced node's shard** stays in that node's name while its WAL is replayed. The node replaying it raises the epoch to write to the shard, then frees it, see [Failover](/docs/design/failover#taking-over).

## Who serves a shard

A free shard has an owner before anyone takes it. Active nodes share the shards in proportion to their slots, and every node works out the same owner from the same node rows.

- **Slots.** A capacity weight, `1` by default, so a node with `4` slots serves four times the shards of a node with `1`.
- **At runtime.** Slots can be changed through the [admin API](/docs/operations/admin#cluster-and-nodes).

<div class="pico-diagram">
<svg viewBox="0 0 680 124" width="680" role="img" aria-label="With 1 slot on node 1 and 3 slots on node 2, shards 0 and 4 go to node 1 and shards 1, 2, 3, 5, 6 and 7 go to node 2.">
  <text x="340" y="24" text-anchor="middle" class="sub">node 1 has 1 slot, node 2 has 3: shard id % 4 picks the node</text>
  <rect x="20" y="48" width="72" height="48" class="box-accent"/>
  <text x="56" y="69" text-anchor="middle" class="label">shard 0</text>
  <text x="56" y="85" text-anchor="middle" class="sub">node 1</text>
  <rect x="100" y="48" width="72" height="48" class="box"/>
  <text x="136" y="69" text-anchor="middle" class="label">shard 1</text>
  <text x="136" y="85" text-anchor="middle" class="sub">node 2</text>
  <rect x="180" y="48" width="72" height="48" class="box"/>
  <text x="216" y="69" text-anchor="middle" class="label">shard 2</text>
  <text x="216" y="85" text-anchor="middle" class="sub">node 2</text>
  <rect x="260" y="48" width="72" height="48" class="box"/>
  <text x="296" y="69" text-anchor="middle" class="label">shard 3</text>
  <text x="296" y="85" text-anchor="middle" class="sub">node 2</text>
  <rect x="340" y="48" width="72" height="48" class="box-accent"/>
  <text x="376" y="69" text-anchor="middle" class="label">shard 4</text>
  <text x="376" y="85" text-anchor="middle" class="sub">node 1</text>
  <rect x="420" y="48" width="72" height="48" class="box"/>
  <text x="456" y="69" text-anchor="middle" class="label">shard 5</text>
  <text x="456" y="85" text-anchor="middle" class="sub">node 2</text>
  <rect x="500" y="48" width="72" height="48" class="box"/>
  <text x="536" y="69" text-anchor="middle" class="label">shard 6</text>
  <text x="536" y="85" text-anchor="middle" class="sub">node 2</text>
  <rect x="580" y="48" width="72" height="48" class="box"/>
  <text x="616" y="69" text-anchor="middle" class="label">shard 7</text>
  <text x="616" y="85" text-anchor="middle" class="sub">node 2</text>
</svg>
</div>

| Case | What happens |
| --- | --- |
| Free shard | Only its owner takes it, on the first request for a stream in it |
| Manual move | A [transfer](/docs/design/transfers#moving-a-partition) hands a partition's shard to a named node |

Who holds a shard also changes when nodes come and go. Each case has its owner page.

| Case | Owner |
| --- | --- |
| A node joins, or its slots change | [Balancing](/docs/design/transfers#balancing) |
| A node starts, restarts, or stops | [Nodes](/docs/design/nodes#starting) |
| A node dies | [Failover](/docs/design/failover) |

## Routing

Any node accepts any request. The receiving node finds the partition's stream and shard, and reads the shard's owner from the node and shard rows it holds in memory.

<div class="pico-diagram">
<svg viewBox="0 0 690 224" width="690" role="img" aria-label="A request for a partition is mapped to its shard and then served here, sent to the node that owns the shard, or refused with a retryable error while the shard has no owner.">
  <defs>
    <marker id="arro" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="10" y="86" width="150" height="52" class="box"/>
  <text x="85" y="109" text-anchor="middle" class="label">request</text>
  <text x="85" y="126" text-anchor="middle" class="sub">/orders, partition 1</text>
  <rect x="200" y="86" width="130" height="52" class="box-accent"/>
  <text x="265" y="109" text-anchor="middle" class="label">shard 8</text>
  <text x="265" y="126" text-anchor="middle" class="sub">who owns it</text>
  <rect x="390" y="20" width="280" height="44" class="box"/>
  <text x="530" y="39" text-anchor="middle" class="label">this node</text>
  <text x="530" y="55" text-anchor="middle" class="sub">served here</text>
  <rect x="390" y="90" width="280" height="44" class="box"/>
  <text x="530" y="109" text-anchor="middle" class="label">another node</text>
  <text x="530" y="125" text-anchor="middle" class="sub">307, or NOT_LEADER_OR_FOLLOWER</text>
  <rect x="390" y="160" width="280" height="44" class="box"/>
  <text x="530" y="179" text-anchor="middle" class="label">no owner yet</text>
  <text x="530" y="195" text-anchor="middle" class="sub">503, or NOT_LEADER_OR_FOLLOWER</text>
  <path d="M160 112 L192 112" class="edge" marker-end="url(#arro)"/>
  <path d="M330 104 L382 46" class="edge" marker-end="url(#arro)"/>
  <path d="M330 112 L382 112" class="edge" marker-end="url(#arro)"/>
  <path d="M330 120 L382 178" class="edge" marker-end="url(#arro)"/>
</svg>
</div>

| The partition | The request |
| --- | --- |
| Belongs to a topic that does not exist yet | Is served here, which is how a create starts |
| Is in a shard this node owns | Is served here. A free shard is taken first |
| Is in a shard another node owns | Redirects to that node with a `307` to its advertised address |
| Is in a shard without an owner | Is refused with a retryable error. A fenced node's shard has no owner until its WAL is replayed |

- **Kafka.** Kafka has no redirects. A client asks for metadata, which names each partition's owner as its leader, and sends requests there.
- **Kafka, wrong node.** A request for a partition this node does not serve answers `NOT_LEADER_OR_FOLLOWER`, whether another node owns the shard or none does, and the client refreshes its metadata.
- **Kafka, no owner.** Metadata lists a partition without an owner with no leader and `LEADER_NOT_AVAILABLE`.
- **A shard that just left.** A write that reaches a node whose shard was transferred a moment ago is routed again and redirected to the new owner.

## Why a stale view is safe

Routing reads the node's copy of the node and shard rows, which can lag the database by a moment. That is fine because routing is only a performance decision.

- **One writer.** Taking a shard raises its epoch in the database, and only a commit at the current epoch lands. Two nodes that both believe they own a shard cannot both commit to it.
- **Worst case.** A stale copy costs an extra redirect while the node catches up. It can misdirect a request, it cannot produce two writers.
