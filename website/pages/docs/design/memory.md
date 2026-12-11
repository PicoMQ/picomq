# Memory and backpressure

A node has one memory number, and everything that holds memory takes a share of it.

Nothing grows with the number of streams, connections, or requests past its share. What cannot fit waits, or is refused with a retryable answer.

## The node's memory

The number comes from the first of these that applies. A node logs at start what it is sized for and where the number came from.

| Source | The number |
| --- | --- |
| `--memory` | The bytes given |
| A container limit | That limit, read at every cgroup level above the process, and the machine's memory at most |
| No container limit | Half of the machine's memory |
| The machine's memory cannot be read | `2048 MiB` |

## Shares

| Holder | Share | What it holds | When it is full |
| --- | --- | --- | --- |
| Log cache | `20` % | Recent records: those not in a data object yet, and uploaded ones kept for readers at the tail | Uploaded records go first, from nine tenths full. Appends wait while everything left waits for its upload |
| Log memory | `15` % | Each partition's recent records and producer state | Recent records go first, then whole partitions, least recently used first, never one a request holds |
| Block cache | `10` % | Blocks read back from data objects | The least recently used blocks go |
| WAL | `5` % | Records the WAL has taken and not made durable | Appends wait |
| Requests | `5` % | Request bodies and read responses | See [Requests](#requests) |
| Open streams | `5` % | Stream handles in the engine, counted at `1.5 KiB` each | Idle handles are closed and opened again when next used |
| Index cache | `5` % | Index blocks of data objects | The least recently used blocks go |
| Metadata cache | `5` % | Topic, group, and token rows, see [Metadata](/docs/design/metadata#tables) | The least recently used rows go and are read again when needed |
| Connections | `5` % | Open client connections, counted at `32 KiB` each | See [Connections](#connections) |

- **The rest.** The shares add up to `75` %. The remaining quarter is for what no limit counts, such as uploads in flight and the allocator's own overhead.
- **A flag wins.** A holder whose flag is set uses that value in place of its share. The flags are in [Configuration](/docs/operations/configuration#memory-and-connections).
- **Gauges.** Each holder reports what it uses and its limit, see [Metrics](/docs/operations/admin#metrics).

## Requests

A request reserves its size from the request memory before its body is read, and gives it back when it is answered.

| Protocol | When there is no room |
| --- | --- |
| Kafka | The connection is not read until there is room, which holds the client back. A produce that waited reports the wait as `throttle_time_ms`, one second at most |
| HTTP | The request waits up to one second. Then it is answered `503` with `Retry-After: 1`, and its body is never read |

- **Larger than the limit.** A request larger than the whole request memory takes all of it and is served alone.
- **Before authentication.** A caller is authenticated before anything is reserved for it, so one without a credential cannot take what the others need.
- **No length.** An HTTP body that does not say its length reserves each frame as it arrives.
- **Per connection.** A Kafka connection has at most `4 MiB` of requests in the node at a time, in up to `1024` requests.

### Read responses

Read responses are held to the same memory. Their bytes are reserved before the records are copied.

| Read | When there is no room |
| --- | --- |
| Kafka fetch | It waits for room for up to one second, within its wait time. Then the response carries no records and a `throttle_time_ms` of one second |
| HTTP read | It waits up to one second and is then answered `503` with `Retry-After: 1` |
| Event stream | It waits for room before each chunk |

- **Size of one fetch.** The client's `max_bytes`, and half of the request memory at most. `partition_max_bytes` is honoured, and the first batch is always returned, as Kafka does.
- **Larger than the limit.** A first batch larger than the request memory takes what is left of it and is served alone, like a request.
- **Half at most.** An HTTP read response and a chunk of an event stream count for half of the request memory at most, so two of them never wait for each other.
- **Event streams.** One chunk at most waits for the reader to take it, and the stream holds nothing else meanwhile.
- **Nothing found.** A read that finds no records reserves nothing.

### When the peer stops

What a request reserved comes back whatever the peer does.

| The peer | What happens |
| --- | --- |
| Stops sending a body or a frame, or stops reading a response | Each step of the transfer has `30` seconds to move a byte. After that the connection is closed, which gives back what it held |
| Closes its connection | Requests that wait on it, such as a fetch on a quiet partition, end within `5` seconds. A produce request that was read is still appended |
| Vanishes | TCP keepalive on every accepted connection, after `30` seconds idle and `10` seconds between probes |

## Connections

The HTTP and Kafka listeners of a node share one set of client connections with a limit. The admin listener is outside it.

| | |
| --- | --- |
| Limit | The connections share at `32 KiB` a connection, and under the process's open-file limit. `--max-connections` sets it |
| Example | `5` % of `2 GiB` at `32 KiB` is `3276` connections |
| Idle timeout | `--connection-idle-timeout-sec`, `600` by default |
| Read buffer | An HTTP connection's read buffer is held to `64 KiB` |

### Busy and idle

A connection is idle while nothing is in flight on it. A long poll, an event stream, a waiting fetch, and a TLS handshake are in flight.

| The connection is | A request starts | A request ends | Told to close |
| --- | --- | --- | --- |
| Idle | Busy with `1` | Stays idle | Closing |
| Busy with `1` | Busy with `2` | Idle, from now | Stays busy |
| Busy with `n` | Busy with `n + 1` | Busy with `n - 1` | Stays busy |
| Closing | Stays closing | Stays closing | Stays closing |

### At the limit

| Situation | What the node does |
| --- | --- |
| A connection has been idle for the timeout | Tells it to close |
| A new connection arrives at the limit | It waits for a place, and the idle connection that was used least recently is told to close. The listener accepts no other meanwhile, so the rest stay in the kernel's queue of `--backlog` |
| Every connection is busy | The next one to go idle is told to close |

- **One for one.** One connection is told to close for each new connection that waits, so the two listeners never wait on the same place.
- **Only idle connections are told to close.** A closing connection is gone within `5` seconds, whatever its peer does.
- **A request at that moment.** A Kafka connection stops being read, so a request that arrives as it closes is not started and the client sends it again. An HTTP connection is shut down gracefully, so the request is answered if it ends within the `5` seconds.

## Utilization

A node reports how busy it is as one percentage, the highest of three shares.

| Share | Of |
| --- | --- |
| The CPU time the process used over the last `10` seconds | The cores it may run on |
| The WAL bytes not yet durable | The WAL's memory |
| The request memory in use | Its limit |

- **Caches are left out.** They fill up and stay full on a node that does nothing.
- **What it paces.** Work that can wait is done only while the node is under `50` %, see [Compaction](/docs/design/gc#compaction).
- **Gauge.** `pico_utilization`, see [Metrics](/docs/operations/admin#metrics).
