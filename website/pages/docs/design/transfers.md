# Transfers

A transfer hands a [shard](/docs/design/ownership#shards) from the node that serves it to another node. No record data moves, since everything durable is already in the object store.

Stopping a node does not need a transfer: a clean stop frees every shard at once, see [Nodes](/docs/design/nodes#clean-stop).

## The handoff

There is no node-to-node call. The source finishes its part and names the target in the shard's row, and the target finds everything it needs in SQL.

<div class="pico-diagram">
<svg viewBox="0 0 690 232" width="690" role="img" aria-label="Node 1 stops taking appends for shard 8, uploads what it buffered, and commits the shard row with node 2 as the holder at the next epoch, after which node 2 reads the shard from SQL and serves it.">
  <defs>
    <marker id="arrt" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <text x="20" y="22" class="sub">node 1, the source</text>
  <rect x="20" y="34" width="170" height="52" class="box"/>
  <text x="105" y="57" text-anchor="middle" class="label">stop appends</text>
  <text x="105" y="74" text-anchor="middle" class="sub">shard 8 stops serving</text>
  <rect x="230" y="34" width="150" height="52" class="box"/>
  <text x="305" y="57" text-anchor="middle" class="label">upload</text>
  <text x="305" y="74" text-anchor="middle" class="sub">what is buffered</text>
  <rect x="420" y="34" width="250" height="52" class="box-accent"/>
  <text x="545" y="57" text-anchor="middle" class="label">commit</text>
  <text x="545" y="74" text-anchor="middle" class="sub">shard 8: node 2, next epoch</text>
  <text x="420" y="138" class="sub">node 2, the target</text>
  <rect x="420" y="150" width="250" height="52" class="box"/>
  <text x="545" y="173" text-anchor="middle" class="label">serves shard 8</text>
  <text x="545" y="190" text-anchor="middle" class="sub">reads its objects and trims from SQL</text>
  <rect x="20" y="150" width="360" height="52" class="box"/>
  <text x="200" y="173" text-anchor="middle" class="label">requests meanwhile</text>
  <text x="200" y="190" text-anchor="middle" class="sub">routed again, then redirected to node 2</text>
  <path d="M190 60 L222 60" class="edge" marker-end="url(#arrt)"/>
  <path d="M380 60 L412 60" class="edge" marker-end="url(#arrt)"/>
  <path d="M620 86 L620 142" class="edge" marker-end="url(#arrt)"/>
  <path d="M105 86 L105 142" class="edge-soft" marker-end="url(#arrt)"/>
</svg>
</div>

1. The source stops starting requests on the shard, so nothing new is buffered.
2. It uploads what the shard still has in memory as data objects.
3. It commits the shard's row with the target as holder, which raises the epoch.
4. The target serves the shard on the next request for it. It reads the shard's objects and trims from `pico_objects` and `pico_trims`, and nothing from the source.

Every stream in the shard moves with it. Offsets do not change.

## Balancing

Every node runs the balancer once a second. It keeps each active node at its share of the shards, which is in proportion to its slots.

| Step | Rule |
| --- | --- |
| Who acts | The active node furthest above its share, and only that node. A joining or fenced node is left out |
| What it moves | One of its shards, to the active node furthest below its share |
| When it stops | When no move would bring the two nodes closer to their shares |
| A move that fails | The shard is skipped until another move succeeds or none is left, then tried again |

| Event | Effect |
| --- | --- |
| A node [joins](/docs/design/nodes#joining) | It is handed one shard a second until it has its share |
| A node's slots are set to `0` | Every shard is moved off it |
| A node's slots change | Shards move until the shares match again |

## Moving a partition

A partition can be moved to a chosen node through the [admin API](/docs/operations/admin#cluster-and-nodes), the console, or the CLI.

- **The whole shard moves.** The move hands the partition's shard to the target, with every stream in it.
- **The target** has to be an active node with slots.
- **The answer** comes once the move is done, with the shard and the two nodes.
- **The move stays.** When it leaves the target above its share, the balancer evens the count with one of the target's own shards, not the one that was moved.
- **Lasting changes.** Slots are the way to shift load for good, since they set each node's share.

## During a transfer

The shard is unavailable for one upload and one commit. A request that cannot be served meanwhile gets the transferring error, which is retryable: HTTP `503`, or Kafka `NOT_LEADER_OR_FOLLOWER`.

| A request for a stream in the shard | Gets |
| --- | --- |
| On the source, after step 1 | Routed again. It is redirected to the target once the row names it, and refused as transferring until then |
| On any other node, before the commit | A redirect to the source |
| On any node, after the commit | A redirect to the target, or service there |

## Failures

The epoch ties each step to one holder. A commit from a node that no longer holds the shard is refused, so a late or repeated step changes nothing.

| Failure | Result |
| --- | --- |
| The upload fails | The source serves the shard again at the same epoch, and the transfer is reported as failed |
| The source dies before the commit | The shard is still its own, and [failover](/docs/design/failover) recovers it |
| The commit lands and the answer is lost | The source sees the row name the target and drops the shard |
| The target dies after the commit | The shard is the target's, and failover frees it. Nothing was written there yet |
