# Protocols

PicoMQ speaks three client protocols.

- **Pico protocol.** The native HTTP API, with all custom headers under the `Pico-*` prefix.
- **Durable Streams.** An open HTTP protocol implemented on its exact wire vocabulary, with `Stream-*` and `Producer-*` headers.
- **[Kafka wire protocol](/docs/kafka).** Serves standard Kafka clients over TCP.

A node serves one of the two HTTP protocols on its stream listener, chosen in its configuration, and Kafka on a second listener that is always on. Each frontend is a thin translation over the same topic layer, documented in [Protocol facades](/docs/extending), and nothing in the storage or metadata layers knows which protocol a record arrived through.

This page covers the resource model and the stored record format. The Kafka frontend's own surface has [its own page](/docs/kafka).

## The resource model

- **A stream is a URL.** The standard methods keep their usual meaning: `PUT` creates, `POST` appends, `GET` reads, `DELETE` removes. The exact endpoints and status codes are in the [API reference](/docs/api).
- **No session.** There is no handshake and no client library required, so anything that can issue an HTTP request is a full client.
- **Position travels in headers.** A response carries the next offset, whether the reader is at the tail, and a cursor for resuming. The server keeps nothing about its consumers, so a reader can disappear for a week, come back with its last offset, and continue.
- **Any node can answer** from just the request, which is what makes reads through redirects and transfers safe.

## Records

Every stream is a log of Kafka **RecordBatch v2** batches.

<div class="pico-diagram">
<svg viewBox="0 30 680 150" width="680" role="img" aria-label="A RecordBatch v2 is a header with base offset, CRC32C, attributes, timestamps, producer identity and record count, followed by records that each carry an offset delta, a timestamp delta, an optional key, a value and headers.">
  <rect x="20" y="70" width="330" height="52" class="box"/>
  <text x="185" y="93" text-anchor="middle" class="label">batch header</text>
  <text x="185" y="110" text-anchor="middle" class="sub">base offset, CRC32C, attributes, timestamps, producer id, count</text>
  <rect x="350" y="70" width="310" height="52" class="box-accent"/>
  <text x="505" y="93" text-anchor="middle" class="label">records</text>
  <text x="505" y="110" text-anchor="middle" class="sub">offset delta, timestamp delta, key, value, headers</text>
  <text x="340" y="52" text-anchor="middle" class="sub">one append, one batch</text>
  <text x="340" y="152" text-anchor="middle" class="sub">Kafka RecordBatch v2, byte for byte</text>
</svg>
</div>

A record has an optional key, a value, ordered headers, and a timestamp.

| Path | Encoding |
| --- | --- |
| HTTP append | Encoded by the serving node with a per-stream monotonic `LogAppendTime` |
| Kafka produce | The client's batch, with its `CreateTime` |
| Kafka fetch | The stored bytes, after the same base-offset patch a Kafka broker writes |
| HTTP read | The stored batches, decoded |

| Protocol | A record is |
| --- | --- |
| Pico | A Kafka record. One written over Kafka with a key and headers reads over Pico with them intact |
| Durable Streams | A value. A Kafka record reads over Durable Streams as its value |

- **Pico appends** come in three shapes: a single body, optionally keyed through `Pico-Key`, a JSON batch, and a binary batch. Reads return JSON, the binary batch, or the raw concatenated values.
- **Durable Streams appends** are one body per request, and on a JSON stream a top-level array is one record per element.
- **Batches.** Records in a batch occupy consecutive offsets and are acknowledged once the whole batch is durable.

## Topic names

All three protocols address the same topics, and `/orders/eu` over HTTP is `orders.eu` over Kafka. The rules, and the names Kafka cannot reach, are in [Topics and streams](/docs/design/streams#names).

## Producers

Exactly-once appends over HTTP need the server to remember, because a client that times out cannot know whether its write landed.

- **One mechanism.** HTTP producers and Kafka's idempotent producer are deduplicated the same way, from state kept in the log, see [Topics and streams](/docs/design/streams#producers).
- **Mismatches.** A mismatch response includes what the server expected next to what it received, so a producer can tell a lost acknowledgement from a real gap.

## Routing at the edge

All frontends share one routing step in front of every handler, so the protocol code never thinks about ownership.

- **Creates** are handled by the node that receives them.
- **Everything else** follows the decision table in [Ownership and routing](/docs/design/ownership#routing), redirecting to the owner when the partition is served elsewhere. A routing failure returns an error and never a guess.
- **Proxies.** SSE connections are capped at `55` seconds and long polls at `25` by default, both below common proxy idle timeouts. Clients resume from their last offset or cursor and lose nothing across reconnects.

## Errors

Every frontend maps the same internal error kinds onto its own vocabulary.

- **Shapes.** Pico answers with a JSON body carrying a code, Durable Streams with a plain text body as its specification requires, and Kafka with an error code.
- **Retryable.** Transferring, no owner yet, no room, unavailable, and timeout resolve once routing or the cluster settles, and the clients retry them.

| Kind | Pico | Durable Streams | Kafka |
| --- | --- | --- | --- |
| Unauthenticated, no valid credential | `401 unauthenticated` | `401` | `SASL_AUTHENTICATION_FAILED`, then the connection closes |
| Permission denied, the scope is insufficient | `403 permission_denied` | `403` | `TOPIC_AUTHORIZATION_FAILED`, `GROUP_AUTHORIZATION_FAILED`, `CLUSTER_AUTHORIZATION_FAILED` |
| Not found | `404 not_found` | `404` | `UNKNOWN_TOPIC_OR_PARTITION` |
| Bad request, corrupt batch | `400 bad_request` | `400` | `INVALID_REQUEST`, `CORRUPT_MESSAGE` |
| Offset out of range, a read from below the start | `410 offset_out_of_range` | `410` | `OFFSET_OUT_OF_RANGE` |
| Producer fenced | `403 fenced` | `403` | `INVALID_PRODUCER_EPOCH` |
| Sequence gap | `409 sequence_gap` | `409` | `OUT_OF_ORDER_SEQUENCE_NUMBER` |
| Match failed | `412 match_failed` | `400` | `INVALID_REQUEST` |
| Conflict | `409 conflict` | `409` | `TOPIC_ALREADY_EXISTS` |
| Transferring, the partition's shard is changing hands | `503 unavailable` | `503` | `NOT_LEADER_OR_FOLLOWER` |
| No owner yet, the shard is being recovered | `503 unavailable` | `503` | `NOT_LEADER_OR_FOLLOWER`, or `COORDINATOR_NOT_AVAILABLE` for a group. Metadata lists the partition with `LEADER_NOT_AVAILABLE` |
| No room in the [request memory](/docs/design/memory#requests) | `503` with `Retry-After` | `503` with `Retry-After` | A produce waits and its answer carries the wait as `throttle_time_ms`. A fetch answers without records and with a `throttle_time_ms` of one second |
| Closed | `409 closed` | `409` | `POLICY_VIOLATION` |
| Unavailable, the node is stopping or metadata is unreachable | `503 unavailable` | `503` | `NOT_LEADER_OR_FOLLOWER` |
| Timeout | `504 timeout` | `504` | `REQUEST_TIMED_OUT` |
| Durability, the WAL write failed | `500 durability` | `500` | `KAFKA_STORAGE_ERROR` |
| Internal | `500 internal` | `500` | `UNKNOWN_SERVER_ERROR` |
