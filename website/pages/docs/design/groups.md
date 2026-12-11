# Consumer groups

A consumer group shares the work of reading a set of topics among its members and remembers how far it got. One coordinator serves groups for both protocols: Kafka clients use the standard group APIs, and HTTP clients use the `/_groups` routes in the [HTTP API](/docs/api).

## The group log

Each group has a log of its own, one stream like a topic partition's but invisible to clients. The log holds the group's committed offsets, and membership is not stored in it.

| State | Where it lives | Survives a coordinator move |
| --- | --- | --- |
| Committed offsets | The group log | Yes |
| Members, generation, assignment | The coordinator's memory | No, members rejoin |

- **Deltas.** Offset commits append small delta records.
- **Snapshots.** Every `64` commits the coordinator appends a snapshot of the full offset table and trims the log below it, so loading a group replays at most one snapshot and `64` deltas.
- **Deleted topics.** A snapshot leaves out their offsets.

## The coordinator

The coordinator of a group is the node that serves the [shard](/docs/design/ownership#shards) of the group's log.

| The group | Its coordinator |
| --- | --- |
| Exists | The owner of the shard its log is in, kept in the group's row |
| Does not exist yet | The owner of the shard worked out from the group's name, so every node names the same one |
| Is in a shard without an owner | None yet. The request is refused as retryable until the shard is recovered |

| Protocol | A request sent to another node | No coordinator yet |
| --- | --- | --- |
| Kafka | `FindCoordinator` returns the coordinator, and a request sent elsewhere answers `NOT_COORDINATOR` | `COORDINATOR_NOT_AVAILABLE` |
| HTTP | Redirected to the coordinator with a `307`, like a stream request | `503 coordinator_unavailable` |

- **A coordinator that stops or dies.** Its shard is freed like any other, see [Ownership and routing](/docs/design/ownership#who-serves-a-shard).
- **The new coordinator** rebuilds the offsets from the log.
- **Members** find the new coordinator, see their member id is unknown, and rejoin.

## Members

A group runs in one of two modes, fixed by its first member. A member of the other kind is refused with `inconsistent protocol`.

| | Kafka members | HTTP members |
| --- | --- | --- |
| Assignment | The group leader assigns partitions, as in Kafka | The coordinator assigns whole topics |
| Topics | Any number of partitions | Single partition topics only |
| Protocol | JoinGroup, SyncGroup, Heartbeat, LeaveGroup | Join, heartbeat, leave routes |

- **HTTP assignment.** HTTP members subscribe to a list of topics. The coordinator gives each topic to exactly one member, assigning the topics with the fewest subscribers first, each to the member that holds the fewest so far.
- **Rebalances.** Every join, leave, or expiry starts a rebalance and bumps the group's generation.
- **Sessions.** A member that misses heartbeats for its session timeout, between `1` and `300` seconds, is removed.
- **Member commits.** A commit made as a member is checked against its member id and generation, so a member that was removed or missed a rebalance cannot overwrite the group's progress.
- **Other commits.** Commits made without joining, as Kafka standalone consumers and offset tools make them, are accepted only while the group has no members, as in Kafka.

## Listing and deleting

- **List:** HTTP `GET /_groups` returns the group ids the token may describe in [pages](/docs/api#lists), read from `pico_groups`. The [admin API](/docs/operations/admin#consumer-groups) adds each group's state from its coordinator. Kafka `ListGroups` answers per broker, as Kafka does, with the groups that node coordinates and that have members.
- **Describe:** state, generation, and members, from the coordinator.
- **Delete:** only a group without members can be deleted. Deleting removes its log and its offsets.

## Limits

| Limit | Value |
| --- | --- |
| Groups loaded on one coordinator | `--max-groups`, `10000` by default. Idle groups are unloaded after `5` minutes and reload from their log |
| Members per group | `10000` |
| Topics or partitions per group | `10000` each |
| Group id | `255` bytes |
