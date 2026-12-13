# Metadata

Every change to cluster state is a command, applied inside one SQL transaction. The database holds the state the commands produce, and a node keeps in memory only the part of it that routing needs.

## Commands

Nothing writes cluster state any other way, so the command set is the complete list of things that can happen to a cluster.

| Area | Commands |
| --- | --- |
| Nodes | `RegisterNode`, `JoinNode`, `Heartbeat`, `FenceNode`, `RemoveNode`, `SetNodeSlots` |
| Shards | `SetShards`, `AssignShards` |
| Objects | `PrepareObjects`, `CommitShards`, `DeleteObjects` |
| Topics, groups, and tokens | `CreateLog`, `PutCatalog`, `DeleteCatalog` |
| Producers | `PutProducers`, `AllocateProducerIds` |

## Tables

Commands are not stored. What the database holds is one table per kind of row. Each of the first ten is read in one of three ways, and the last two have their own.

| Table | Rows | A node reads it |
| --- | --- | --- |
| `pico_nodes` | Registered nodes: epoch, addresses, slots, WAL location, heartbeat count, [membership](/docs/design/nodes#membership) | From memory |
| `pico_shards` | The node that holds each [shard](/docs/design/ownership#shards), and the shard's epoch | From memory |
| `pico_topics` | Topics: name, id, partitions, settings, and the first of the topic's streams | Through the cache |
| `pico_groups` | Consumer groups: the stream of the group's log | Through the cache |
| `pico_tokens` | Access tokens: verifier, scope, expiry | Through the cache |
| `pico_objects` | The data objects of each shard | From the store |
| `pico_trims` | The offset each trimmed stream starts at | From the store |
| `pico_prepared` | Object ids prepared for uploads, each with a deadline | From the store |
| `pico_destroyed` | Objects waiting to be deleted from storage | From the store |
| `pico_producers` | A stream's producer state, saved before a trim removes the records that carry it | From the store |
| `pico_meta` | One row: the cluster version, the purged version, the id counters, the shard count, and the last version that changed each table | With every commit |
| `pico_lease` | The [maintenance lease](/docs/design/leases) | To take or renew the lease |

| Read | What a node holds | Told of changes |
| --- | --- | --- |
| From memory | Every row of the table. Nodes and shards stay small whatever the number of streams | Yes |
| Through the cache | The rows it used recently, in a cache held to `5` % of the node's [memory](/docs/design/memory). A miss reads the row from the store | Yes, and a changed row leaves the cache |
| From the store | Nothing. Only the node that serves a shard reads that shard's rows, and it made the last change to them | No |

- **Versions.** Every row carries the version that last wrote it.
- **Removals.** A removed row of a table nodes are told about stays as a tombstone at the new version, so a node that is behind learns of the removal the way it learns of a change. A removed row of a table read from the store is deleted at once.
- **No row per record.** No table grows with records or appends. Producer state and offsets live in the log, see [Topics and streams](/docs/design/streams#producers).

## Committing

A flusher task drains the propose queue and commits up to `256` commands in one transaction.

1. Lock the `pico_meta` row (`FOR UPDATE` on Postgres, `BEGIN IMMEDIATE` on SQLite). Writers serialize here.
2. Read the rows the commands name.
3. Apply each command to those rows and collect what changed.
4. Write the changed rows at the next version, advance `pico_meta`, and on Postgres send a notification with the new version.
5. Commit, install the changes in this node's memory, then answer each proposer.

<div class="pico-diagram">
<svg viewBox="0 22 690 248" width="690" role="img" aria-label="A proposed command is queued, committed with others in one SQL transaction at the next version, installed on the node that proposed it, and read by the other nodes as changed rows.">
  <defs>
    <marker id="arrm" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="40" width="130" height="52" class="box"/>
  <text x="85" y="63" text-anchor="middle" class="label">propose</text>
  <text x="85" y="80" text-anchor="middle" class="sub">one command</text>
  <rect x="210" y="40" width="140" height="52" class="box"/>
  <text x="280" y="63" text-anchor="middle" class="label">flusher</text>
  <text x="280" y="80" text-anchor="middle" class="sub">up to 256 commands</text>
  <rect x="410" y="40" width="250" height="52" class="box-accent"/>
  <text x="535" y="63" text-anchor="middle" class="label">transaction</text>
  <text x="535" y="80" text-anchor="middle" class="sub">read named rows, write at version n</text>
  <rect x="410" y="180" width="250" height="52" class="box"/>
  <text x="535" y="203" text-anchor="middle" class="label">other nodes</text>
  <text x="535" y="220" text-anchor="middle" class="sub">read changed rows they follow</text>
  <rect x="210" y="180" width="140" height="52" class="box"/>
  <text x="280" y="203" text-anchor="middle" class="label">this node</text>
  <text x="280" y="220" text-anchor="middle" class="sub">at version n</text>
  <rect x="20" y="180" width="130" height="52" class="box"/>
  <text x="85" y="203" text-anchor="middle" class="label">result</text>
  <text x="85" y="220" text-anchor="middle" class="sub">back to proposer</text>
  <path d="M150 66 L202 66" class="edge" marker-end="url(#arrm)"/>
  <path d="M350 66 L402 66" class="edge" marker-end="url(#arrm)"/>
  <path d="M560 92 L560 172" class="edge-soft" marker-end="url(#arrm)"/>
  <path d="M440 92 L330 172" class="edge" marker-end="url(#arrm)"/>
  <path d="M210 206 L158 206" class="edge" marker-end="url(#arrm)"/>
  <text x="569" y="136" class="sub">notify or poll</text>
  <text x="185" y="250" text-anchor="middle" class="sub">install first, then deliver</text>
</svg>
</div>

- **Own writes.** The changes are installed before the result is delivered, so a caller that gets an answer finds its own write in the node's memory.
- **No change.** A batch that changes nothing commits without a new version.
- **Cost.** A commit reads and writes only the rows its commands name, so its size follows the batch, not the cluster.
- **Waiting.** Code that needs to observe a future write waits for the node to reach a target version instead of polling the database.

## Applying commands

Apply is where the rules are enforced. Each command validates against the rows it read and either changes them or returns an error to its proposer.

- **Proposer.** Every command except `RegisterNode` names the node id and epoch that sent it. An unregistered node, a fenced node, or a node at an old epoch changes nothing, so a restarted node's new epoch invalidates everything still in flight from its predecessor.
- **Registration.** `RegisterNode` gives the node its epoch, and its id when it asked for one, see [Nodes](/docs/design/nodes#identity).
- **Shards.** A change to a shard lands only at the shard's current epoch, see [Ownership and routing](/docs/design/ownership#the-epoch-is-the-fence).
- **Retries.** Duplicate work is answered with a distinct redundant result, which makes retries safe.
- **Time.** Commands carry their own timestamps, so apply never reads a clock.

## What a request reads

A request never waits on the commit path of another request.

| Question | Answered from |
| --- | --- |
| Which node serves this shard, and is that node fenced | The node and shard rows in memory |
| Does this topic, group, or token exist, and what are its settings | The cache, or one keyed read on a miss |
| Which objects hold this stream's records | The object list of the shard, held by the node that serves it |

## Store failures

- **Unavailable.** The database could not be reached. The proposal fails as unavailable and may or may not have landed. What each caller does about it is in [Failover](/docs/design/failover#metadata-outages).
- **Invalid data.** A row that does not decode, or a write the database rejects as a constraint violation. Proposals fail without a retry, and the node keeps serving what it holds.

## Catching up

Each node follows the committed version.

| Store | How a node learns of a commit |
| --- | --- |
| Postgres | `LISTEN` on the version notification, with a check every second as a fallback |
| SQLite | A version check every `10` ms |

- **Changed rows only.** Catching up reads the rows past the node's version from the tables nodes are told about, tombstones included. Node and shard rows replace the copies in memory, and a changed topic, group, or token row leaves the cache.
- **Starting.** A starting node reads the node and shard rows and nothing else. There is no log to replay, and start-up does not grow with topics or streams.

## Purge

Tombstones would otherwise accumulate, so the lease holder purges them every `60` seconds. Each pass deletes tombstones up to the version it saw on the previous pass and records that version as purged.

| A node's version is | It catches up by |
| --- | --- |
| At or past the purged version | Reading changes |
| Behind the purged version | Reading the node and shard rows again and emptying its cache, since the removals it missed are gone |

## Growth bounds

| Table | What bounds it |
| --- | --- |
| `pico_nodes` | One row per node. A fenced node's row is removed once its shards are recovered, see [Nodes](/docs/design/nodes#membership) |
| `pico_shards` | The shard count, fixed when the cluster starts |
| `pico_topics`, `pico_groups`, `pico_tokens` | One row each |
| `pico_objects` | [Compaction](/docs/design/gc#compaction) merges a shard's objects |
| `pico_trims` | One row per trimmed stream, removed once compaction has dropped the records below it |
| `pico_prepared` | An id is used by a commit or swept after its deadline, see [Garbage collection](/docs/design/gc#prepared-ids) |
| `pico_destroyed` | The lease holder drains it. `/admin/cluster` reports the backlog depth and head sequence, and a head that does not advance while the depth grows means the cleaner is stuck |
| `pico_producers` | One row per stream that was trimmed past its last checkpoint, removed with its topic |
