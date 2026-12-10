# Metadata

Every change to cluster state is a command. Nothing writes cluster state any other way, so the command set is the complete list of things that can happen to a cluster.

| Area | Commands |
| --- | --- |
| Nodes | `RegisterNode`, `Heartbeat`, `FenceNode`, `SetNodeSlots` |
| Streams | `CreateStream`, `CreateStreams`, `PlaceStream`, `OpenStream`, `TrimStream`, `CloseStream`, `DeleteStream` |
| Transfers | `TransferStream`, `CompleteTransfer` |
| Objects | `PrepareObject`, `CommitStreamSetObject`, `CompactStreamObject`, `ExpirePreparedObjects`, `CleanDestroyedObjects` |
| KV | `PutKv`, `PutKvIfAbsent`, `PutKvIfMatches`, `DeleteKv`, `DeleteKvIfMatches` |
| Producers | `AllocateProducerIds` |

## Tables

Commands are not stored. What the database holds is the state they produce, one table per kind of row:

| Table | Rows |
| --- | --- |
| `meta_streams` | Streams: epoch, offsets, state, owner |
| `meta_nodes` | Registered nodes: epoch, addresses, slots, WAL location, fencing |
| `meta_transfers` | Pending stream transfers |
| `meta_epochs` | The first offset of each stream epoch |
| `meta_prepared` | Object ids leased for uploads in flight |
| `meta_stream_set_objects`, `meta_stream_objects` | Committed data objects |
| `meta_destroyed` | Objects waiting for deletion |
| `meta_kv` | Topics, tokens, and the stream behind each partition and group log |
| `meta_state` | The cluster version, id counters, and the last version that changed each table |
| `meta_lease` | The [maintenance lease](/docs/design/leases) |

Every data row carries the version that last wrote it and a `deleted` flag. A removal keeps the row as a tombstone at the new version, so a node that is behind learns about the removal the same way it learns about a change.

## Committing

A flusher task drains the propose queue and commits up to `256` commands in one transaction:

1. Lock the `meta_state` row (`FOR UPDATE` on Postgres, `BEGIN IMMEDIATE` on SQLite). Writers serialize here.
2. Catch up on anything another node committed since this node's version.
3. Apply each command to the in-memory state and collect the rows that changed.
4. Write those rows at the next version, advance `meta_state`, and on Postgres send a notification with the new version.
5. Commit, publish the new view, then answer each proposer.

<div class="pico-diagram">
<svg viewBox="0 22 650 248" width="650" role="img" aria-label="A proposed command goes through a queue to the flusher, which commits a batch in one SQL transaction at the next version. The node publishes the new view and then delivers the result. Other nodes read the changed rows past their version.">
  <defs>
    <marker id="arrm" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="40" width="130" height="52" class="box"/>
  <text x="85" y="63" text-anchor="middle" class="label">propose</text>
  <text x="85" y="80" text-anchor="middle" class="sub">one command</text>
  <rect x="210" y="40" width="130" height="52" class="box"/>
  <text x="275" y="63" text-anchor="middle" class="label">flusher</text>
  <text x="275" y="80" text-anchor="middle" class="sub">up to 256 commands</text>
  <rect x="400" y="40" width="150" height="52" class="box-accent"/>
  <text x="475" y="63" text-anchor="middle" class="label">transaction</text>
  <text x="475" y="80" text-anchor="middle" class="sub">changed rows at version n</text>
  <rect x="400" y="180" width="150" height="52" class="box"/>
  <text x="475" y="203" text-anchor="middle" class="label">other nodes</text>
  <text x="475" y="220" text-anchor="middle" class="sub">read rows past their version</text>
  <rect x="210" y="180" width="130" height="52" class="box"/>
  <text x="275" y="203" text-anchor="middle" class="label">view</text>
  <text x="275" y="220" text-anchor="middle" class="sub">version n</text>
  <rect x="20" y="180" width="130" height="52" class="box"/>
  <text x="85" y="203" text-anchor="middle" class="label">result</text>
  <text x="85" y="220" text-anchor="middle" class="sub">back to proposer</text>
  <path d="M150 66 L202 66" class="edge" marker-end="url(#arrm)"/>
  <path d="M340 66 L392 66" class="edge" marker-end="url(#arrm)"/>
  <path d="M475 92 L475 172" class="edge-soft" marker-end="url(#arrm)"/>
  <path d="M420 92 L320 172" class="edge" marker-end="url(#arrm)"/>
  <path d="M210 206 L158 206" class="edge" marker-end="url(#arrm)"/>
  <text x="484" y="136" class="sub">notify or poll</text>
  <text x="185" y="250" text-anchor="middle" class="sub">publish first, then deliver</text>
</svg>
</div>

Because the view is published before the result is delivered, a caller that gets an answer sees its own write in the next view load. A batch that changes nothing commits without a new version.

## Applying commands

Apply is where the rules are enforced. Each command validates against the current state and either changes it or returns an error to its proposer. Duplicate work is answered with a distinct redundant result, which makes retries safe. Commands carry their own timestamps, so apply never reads a clock.

Every command except `RegisterNode` names its proposer, the node id and epoch that sent it. Apply checks the proposer before anything else:

- An unregistered node, a fenced node, or a node at an old epoch changes nothing. A restarted node's new epoch therefore invalidates everything still in flight from its predecessor.
- Only a stream's owner may close, trim, or delete it, unless the owner is fenced, which is how [failover](/docs/design/failover) recovers a dead node's streams.
- `RegisterNode` is never rejected. It assigns the epoch, see [Ownership and routing](/docs/design/ownership).

The state is built from persistent maps. Cloning it for a published view is cheap structural sharing, not a copy, so publishing a view per commit costs little even with large state.

## Views

Readers never query SQL. Each node holds one immutable view, the state at a version, swapped atomically on every commit or catch-up. Anything answering requests loads the current view without locks. Code that needs to observe a future write waits for the view to reach a target version instead of polling the database.

This is what makes a slow metadata database tolerable. Reads keep their latency regardless of the database, and only new commands wait. How the store's failures reach callers:

- **Unavailable.** The database could not be reached. The proposal fails as unavailable and may or may not have landed. What each caller does about it is in [Failover](/docs/design/failover#metadata-outages).
- **Invalid data.** A row that does not decode, or a write the database rejects as a constraint violation. Proposals fail without a retry, and the node keeps serving its last view.

## Catching up

Each node follows the committed version and installs what changed since its own:

| Store | How a node learns of a commit |
| --- | --- |
| Postgres | `LISTEN` on the version notification, with a check every second as a fallback |
| SQLite | A version check every `10` ms |

Catching up reads only the tables whose last change is past the node's version, and only their rows past it, tombstones included. A starting node loads every live row in one read. There is no log to replay, so start-up time follows the size of the state, not the history behind it.

## Purge

Tombstones would otherwise accumulate, so the lease holder purges them every `60` seconds. Each pass deletes tombstones up to the version it saw on the previous pass and records that version as purged. A node at least that recent still catches up by reading changes. A node further behind loads every live row instead, since the removals it missed are gone.

## Growth bounds

Purge bounds the tombstones. Two more mechanisms bound the state itself.

Each node pages through the object catalog in the background and triggers a compaction pass for any stream holding more than `64` live objects. Streams open on another node are ignored by the engine, so no ownership tracking is needed. The catalog stays proportional to live streams, not to write history.

Deleted and compacted objects queue in a FIFO until the maintenance lease holder removes them from object storage. `/admin/cluster` reports the backlog depth and head sequence. A head that does not advance while the depth grows means the cleaner is stuck.
