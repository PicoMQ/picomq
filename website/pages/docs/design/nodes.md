# Nodes

A node is one `pico serve` process with a row in `pico_nodes`. What happens to a node that goes silent is in [Failover](/docs/design/failover).

## Identity

| | |
| --- | --- |
| Id | `--node-id` takes a number, or `auto` for an id the cluster gives |
| Epoch | Given by the cluster at each registration, higher than any epoch any node was given before |
| Addresses | The HTTP, Kafka, and admin addresses the node advertises to clients and to other nodes |
| Slots | The node's share of the [shards](/docs/design/ownership#who-serves-a-shard) |
| WAL | Where the node's [write-ahead log](/docs/design/wal) lives, so another node can replay it |

- **Epochs fence.** Every command a node proposes carries its id and epoch, and a registration fences the incarnations before it. A replaced process that is still running finds its commands rejected and stops, and two processes claiming one id resolve to whichever registered last.
- **Epochs outlive rows.** The last epoch given is a counter in `pico_meta`, so epochs keep rising after a node's row is removed.

| `--node-id` | The node's id | When it restarts |
| --- | --- | --- |
| A number | That number, below `1048576` | It takes back the shards that name it and replays its own WAL |
| `auto` | The next id from `1048576` up, never given twice | It comes back as a new node. After a clean stop nothing is left to take back. After a crash, what it held is recovered once the [node timeout](/docs/design/failover#liveness) has passed |

## Membership

A node row has one of three memberships.

| Membership | The node |
| --- | --- |
| Joining | Is registered, and its advertised addresses are not known to reach it yet. It keeps the shards that already name it, so a restart still replays its own WAL, and it is given no other |
| Active | Takes shards and takes part in [balancing](/docs/design/transfers#balancing) |
| Fenced | Takes no shard and proposes nothing. Its shards are recovered, and then its row is removed |

| Membership | Register | Join | Fence | Remove |
| --- | --- | --- | --- | --- |
| No row | Joining or active | Refused | Refused | Refused |
| Joining | Joining or active | Active | Fenced | Refused |
| Active | Joining or active | Active | Fenced | Refused |
| Fenced | Joining or active | Refused | Refused | No row |

- **Register** always starts a new epoch, whatever came before it.
- **Remove** is proposed by the lease holder, once the node is fenced and no shard names it. The WAL of a node with an `auto` id goes with the row, see [Removal](/docs/design/wal#removal).

## Joining

A node that took shards before clients could reach it would refuse their requests, while the other active nodes could still have served them. So a starting node registers as joining, and joins once both addresses it advertises reach it.

<div class="pico-diagram">
<svg viewBox="0 0 690 176" width="690" role="img" aria-label="A joining node probes its own advertised addresses every 500 milliseconds and joins once the probes come back to the same node at the same epoch.">
  <defs>
    <marker id="arrn" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="60" width="180" height="56" class="box-accent"/>
  <text x="110" y="84" text-anchor="middle" class="label">node 2, epoch 41</text>
  <text x="110" y="102" text-anchor="middle" class="sub">joining</text>
  <rect x="270" y="60" width="210" height="56" class="box"/>
  <text x="375" y="84" text-anchor="middle" class="label">advertised address</text>
  <text x="375" y="102" text-anchor="middle" class="sub">load balancer, or the node</text>
  <rect x="540" y="60" width="130" height="56" class="box"/>
  <text x="605" y="84" text-anchor="middle" class="label">another node</text>
  <text x="605" y="102" text-anchor="middle" class="sub">or nothing yet</text>
  <path d="M200 76 L262 76" class="edge" marker-end="url(#arrn)"/>
  <path d="M270 100 L208 100" class="edge" marker-end="url(#arrn)"/>
  <path d="M480 88 L532 88" class="edge-soft" marker-end="url(#arrn)"/>
  <text x="235" y="46" text-anchor="middle" class="sub">probe every 500 ms</text>
  <text x="235" y="142" text-anchor="middle" class="sub">came back to node 2, epoch 41: join</text>
  <text x="570" y="142" text-anchor="middle" class="sub">went elsewhere: try again</text>
</svg>
</div>

| Address | The probe | Counts when |
| --- | --- | --- |
| HTTP | `GET /_node` | The answer carries this node's id and epoch |
| Kafka | An `ApiVersions` request whose client id names this node and epoch | The request arrives at this node. No Kafka answer names the node that gave it |

- **No other active node.** The wait protects nothing then, since no node serves the shards meanwhile. So the first node of a cluster, and a single node, join at once without probing.
- **Without a load balancer** the first probe comes back, and the node is active before it serves its first request.
- **Behind a load balancer** the probes come back once the balancer routes to the node. A joining node reports ready, since the balancer's health check is what makes that happen.
- **The limit.** `--join-timeout-sec`, `30` by default, is the longest a node waits. After that it joins anyway and logs which address did not reach it. `0` registers the node as active at once.
- **A node that cannot reach itself.** Some networks do not route a connection from a node back to that node through its own balancer. Such a node waits out the limit at every start, so set the limit low or to `0` there.
- **Trust.** The probes carry no credential and do not verify the TLS certificate. A forged answer could only make the node join sooner, which the limit would do anyway.

## Starting

1. The node registers and gets its epoch, and its id when it asked for one.
2. It starts heartbeating, so a slow recovery never looks like a silent node.
3. It opens its WAL at the new epoch, takes back the shards that name it, and replays the WAL into them.
4. Its listeners start.
5. It probes its addresses and joins, see [Joining](#joining).

## Stopping

What a node does on its way out follows from the state it stops in. A fenced or failed node exits so a supervisor can restart it, with the exit codes in [CLI](/docs/operations/cli#serving).

| State | It is fenced | Its storage fails | On its way out it |
| --- | --- | --- | --- |
| Running | Fenced | Failed | Hands off, see [Clean stop](#clean-stop) |
| Fenced | Stays fenced | Stays fenced | Does nothing more. The cluster replays its WAL |
| Failed | Fenced | Stays failed | Fences itself, so its WAL is replayed at once and not after the node timeout |

- **Fenced** means its row was fenced, or replaced by a newer registration, or its WAL was taken over.
- **Its storage fails** when it can no longer make records durable, see [Writes](/docs/design/writes#when-storage-fails).
- **A running node stops** on `SIGTERM` or `Ctrl-C`.

### Clean stop

A clean stop hands off without waiting for the node timeout.

1. Readiness fails, so load balancers stop sending traffic.
2. The node waits `--shutdown-drain-sec`.
3. Live reads end. Long polls, SSE subscriptions, and Kafka fetches waiting for data answer `503 unavailable`, or Kafka `NOT_LEADER_OR_FOLLOWER`, and their clients reconnect elsewhere.
4. Both listeners stop accepting, and in-flight HTTP requests get up to `--shutdown-timeout-sec` to finish. After that the node stops waiting, so a stalled client cannot hold up the handoff.
5. The node gives up its slots, so no shard comes back to it while it stops.
6. It uploads what it buffered and frees every shard in its name with one commit. The other nodes take them on their next request.
7. It gives back the object ids it prepared and did not use, then fences itself.

| | Clean stop | Crash or partition |
| --- | --- | --- |
| Detected by | The node freeing its shards | Missed heartbeats |
| Shards are free after | The drain, up to `--shutdown-timeout-sec` for open requests, one upload, and one commit | The node timeout, then WAL recovery |
| Buffered records | Uploaded by the node | Recovered from its WAL by the lease holder |
