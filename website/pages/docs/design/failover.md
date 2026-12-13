# Failover

A node that stops serving, by crashing, hanging, or losing its network, must not hold its shards hostage. Failover detects such a node, fences it so it can never write again, recovers what it had buffered, and frees its shards for the live nodes.

The lease holder runs it, see [Leases](/docs/design/leases), and every step is a metadata command. A node that stops on purpose does not need failover, see [Nodes](/docs/design/nodes#clean-stop).

## Liveness

- **Heartbeats.** Every node proposes a heartbeat command every `--heartbeat-interval-sec` (default `5`), and applying it increments a counter on the node's row.
- **The check.** The lease holder looks at the rows once a second.
- **The clock** is not the wall clock. It is the holder's own heartbeat count, as applied in the database.
- **Dead.** A node is dead once the holder has heartbeated `ceil(node timeout / heartbeat interval)` times without seeing a heartbeat from it. With the defaults, `30` and `5` seconds, that is `6` heartbeats.

| Situation | Result |
| --- | --- |
| A node stops heartbeating | Fenced after the timeout |
| The lease holder is paused or cut off from the database | Its own heartbeats stop, so its clock stops. Nobody is fenced |
| The metadata store is down | No heartbeats land, including the holder's. Nobody is fenced |
| A node restarts | It registers at a new epoch, which restarts its clock |
| The lease holder is itself fenced | It skips failover until it has registered again |

- **Only what was seen.** A node is judged against heartbeats the holder saw land. Time the holder could not observe never counts against anyone.
- **The two settings.** The node timeout must be greater than the heartbeat interval, and startup refuses any other combination.

## Fencing

Fencing a node is the `FenceNode` command.

- **Conditional.** It names the node, its epoch, and the heartbeat count the proposer saw, and it applies only if the row still matches: same epoch, same count, not yet fenced.
- **A node that is alive is safe.** A node that heartbeated or registered again in the meantime is left alone, so a holder acting on old rows cannot fence a node that is alive.

Once a node is fenced:

- Every command it proposes is rejected, see [Metadata](/docs/design/metadata#applying-commands).
- Its shards have no owner until they are recovered, and requests for them are refused with a retryable error, see [Ownership and routing](/docs/design/ownership#routing).
- `/ready` and `/admin/nodes` report its [membership](/docs/design/nodes#membership) as `fenced`.
- The node notices the fence and stops.

## Taking over

A fenced node may have acknowledged records that exist only in its WAL. On each tick the holder recovers every fenced node.

<div class="pico-diagram">
<svg viewBox="0 0 690 212" width="690" role="img" aria-label="The lease holder fences node 3 after it was silent for the timeout, raises the epoch of each of its shards in one commit, takes over its WAL by rewriting the reservation, replays the records that are not in data objects yet, frees the shards in one commit, and removes the node's row.">
  <defs>
    <marker id="arrf" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="30" width="190" height="52" class="box"/>
  <text x="115" y="53" text-anchor="middle" class="label">fence node 3</text>
  <text x="115" y="70" text-anchor="middle" class="sub">silent for the timeout</text>
  <rect x="250" y="30" width="190" height="52" class="box-accent"/>
  <text x="345" y="53" text-anchor="middle" class="label">raise the epochs</text>
  <text x="345" y="70" text-anchor="middle" class="sub">its shards, one commit</text>
  <rect x="480" y="30" width="190" height="52" class="box"/>
  <text x="575" y="53" text-anchor="middle" class="label">take over its WAL</text>
  <text x="575" y="70" text-anchor="middle" class="sub">reservation rewritten</text>
  <rect x="480" y="130" width="190" height="52" class="box"/>
  <text x="575" y="153" text-anchor="middle" class="label">replay</text>
  <text x="575" y="170" text-anchor="middle" class="sub">records not in objects yet</text>
  <rect x="250" y="130" width="190" height="52" class="box-accent"/>
  <text x="345" y="153" text-anchor="middle" class="label">free the shards</text>
  <text x="345" y="170" text-anchor="middle" class="sub">one commit</text>
  <rect x="20" y="130" width="190" height="52" class="box"/>
  <text x="115" y="153" text-anchor="middle" class="label">remove the row</text>
  <text x="115" y="170" text-anchor="middle" class="sub">no shard names node 3</text>
  <path d="M210 56 L242 56" class="edge" marker-end="url(#arrf)"/>
  <path d="M440 56 L472 56" class="edge" marker-end="url(#arrf)"/>
  <path d="M575 82 L575 122" class="edge" marker-end="url(#arrf)"/>
  <path d="M480 156 L448 156" class="edge" marker-end="url(#arrf)"/>
  <path d="M250 156 L218 156" class="edge" marker-end="url(#arrf)"/>
</svg>
</div>

1. It raises the epoch of every shard in the fenced node's name, in one commit. From here the fenced node cannot commit to them.
2. It opens the fenced node's WAL, which fences that node's writer. How the WAL does that is in [Write-ahead log](/docs/design/wal#fencing).
3. It replays the WAL into the shards and uploads the records that were not in data objects yet.
4. It frees the shards in one commit. The active nodes take them by the [share rule](/docs/design/ownership#who-serves-a-shard), each on the first request for a stream in it.
5. It removes the node's row, see [Nodes](/docs/design/nodes#membership).

- **All or nothing.** The replay runs only once every one of the node's shards can be written by the holder, so it never skips the records of a shard it could not reach.
- **Until step 4**, requests for those shards get the retryable answer of a shard without an owner, see [Routing](/docs/design/ownership#routing).
- **Retried.** A takeover that fails is tried again on the next tick, and the shards stay in the fenced node's name until it succeeds or the node restarts and replays its own WAL.

## A node back from a fence

| The node | What happens |
| --- | --- |
| Restarts before its recovery finished | It registers at a new epoch, takes back the shards still in its name, and replays its own WAL |
| Restarts after its row was removed | It registers as a new row and is handed its share by the [balancer](/docs/design/transfers#balancing) |
| Was paused, and wakes up fenced | Its commands are rejected and its WAL writes fail, so it stops. Its supervisor restarts it |

## Metadata outages

If the metadata store is unreachable, nodes keep serving the shards they hold.

| Work | During the outage |
| --- | --- |
| Appends | Acknowledged from the WAL as before. Commits of data objects retry with backoff until the store is back, and appends wait once the memory for records that are not uploaded yet is full |
| Changes to metadata, such as creating a topic or issuing a token | Fail with `503 unavailable`, or Kafka `NOT_LEADER_OR_FOLLOWER`, and the client retries |
| Fencing | Nobody is fenced, because no heartbeats land, the lease holder's included |

## Why it is safe

The lease decides who runs failover, not whether failover is correct. Two overlapping holders, stale rows, or a node that comes back from a long pause cannot produce two writers.

- `FenceNode` applies only if the node is exactly as the proposer saw it.
- A fenced node's commands are rejected by apply.
- A shard's epoch is raised before its WAL is replayed, and a commit lands only at the current epoch.
- A taken over WAL rejects its original writer, which then stops.
- A holder that is fenced itself does not run failover.
