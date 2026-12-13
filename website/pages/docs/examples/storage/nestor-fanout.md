# Replay fan-out with Nestor

[Nestor](https://nestor.picomq.com/) is a read-through block cache with an S3 API, so PicoMQ uses it as the endpoint for the data bucket. It serves reads from RAM and disk, forwards writes to the origin and caches each `PUT` body up to `populate_max`.

Source: [`examples/storage/nestor-fanout`](https://github.com/PicoMQ/picomq/tree/main/examples/storage/nestor-fanout).

## Architecture

<div class="pico-diagram">
<svg viewBox="0 0 873 548" width="873" role="img" aria-label="A replay misses the tail and log caches, then the 1 MiB block cache, and leaves the node as a ranged GET to Nestor. Nestor checks RAM, then disk, then fetches the block from RustFS once. The WAL is written to RustFS directly.">
  <defs>
    <marker id="nfa" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <g transform="translate(0 6)">
    <rect x="176" y="14" width="210" height="508" class="edge-soft"/>
<text x="186" y="30" class="sub">pico</text>
    <rect x="482" y="170" width="178" height="252" class="edge-soft"/>
<text x="492" y="186" class="sub">nestor :9000</text>
    <rect x="20" y="196" width="142" height="56" class="box"/>
<text x="91" y="220" text-anchor="middle" class="label">consumers</text>
<text x="91" y="238" text-anchor="middle" class="sub">replay from seq=0</text>
    <rect x="190" y="40" width="182" height="56" class="box"/>
<text x="281" y="64" text-anchor="middle" class="label">tail cache</text>
<text x="281" y="82" text-anchor="middle" class="sub">recent records</text>
    <rect x="190" y="118" width="182" height="56" class="box"/>
<text x="281" y="142" text-anchor="middle" class="label">log cache</text>
<text x="281" y="160" text-anchor="middle" class="sub">8 MiB, not yet uploaded</text>
    <rect x="190" y="196" width="182" height="56" class="box"/>
<text x="281" y="220" text-anchor="middle" class="label">block cache</text>
<text x="281" y="238" text-anchor="middle" class="sub">1 MiB, object pages</text>
    <rect x="190" y="452" width="182" height="56" class="box"/>
<text x="281" y="476" text-anchor="middle" class="label">wal</text>
<text x="281" y="494" text-anchor="middle" class="sub">batch 5ms, upload 2 MiB</text>
    <rect x="496" y="196" width="150" height="56" class="box-accent"/>
<text x="571" y="220" text-anchor="middle" class="label">RAM</text>
<text x="571" y="238" text-anchor="middle" class="sub">256 MiB</text>
    <rect x="496" y="274" width="150" height="56" class="box-accent"/>
<text x="571" y="298" text-anchor="middle" class="label">disk</text>
<text x="571" y="316" text-anchor="middle" class="sub">2 GiB</text>
    <rect x="496" y="352" width="150" height="56" class="box-accent"/>
<text x="571" y="376" text-anchor="middle" class="label">fetch</text>
<text x="571" y="394" text-anchor="middle" class="sub">one per block</text>
    <rect x="730" y="352" width="123" height="56" class="box"/>
<text x="792" y="376" text-anchor="middle" class="label">rustfs :9000</text>
<text x="792" y="394" text-anchor="middle" class="sub">origin</text>
    <path d="M162 224 L186 224" class="edge" marker-end="url(#nfa)"/>
    <path d="M281 196 L281 178" class="edge" marker-end="url(#nfa)"/>
    <path d="M281 118 L281 100" class="edge" marker-end="url(#nfa)"/>
    <path d="M372 224 L492 224" class="edge" marker-end="url(#nfa)"/>
    <path d="M571 252 L571 270" class="edge" marker-end="url(#nfa)"/>
    <path d="M571 330 L571 348" class="edge" marker-end="url(#nfa)"/>
    <path d="M646 380 L726 380" class="edge" marker-end="url(#nfa)"/>
    <path d="M372 480 L792 480 L792 412" class="edge-soft" marker-end="url(#nfa)"/>
    <text x="291" y="189" text-anchor="start" class="sub">miss</text>
    <text x="291" y="111" text-anchor="start" class="sub">miss</text>
    <text x="427" y="216" text-anchor="middle" class="sub">GET range</text>
    <text x="581" y="267" text-anchor="start" class="sub">miss</text>
    <text x="581" y="345" text-anchor="start" class="sub">miss</text>
    <text x="695" y="372" text-anchor="middle" class="sub">once</text>
    <text x="474" y="472" text-anchor="middle" class="sub">WAL, direct to origin</text>
  </g>
</svg>
</div>

| Path | Endpoint | Why |
| --- | --- | --- |
| `--storage` | Nestor | Committed objects are read many times. Immutable keys, at most one origin fetch per block. |
| `--wal` | Object store | Written once, read on recovery. Nothing to cache. |

PicoMQ's own block cache is per node and per process. Nestor is shared by every node and survives PicoMQ restarts and stream transfers.

## Configuration

PicoMQ:

```bash
--storage='-2@s3://picomq?region=us-east-1&endpoint=http://nestor:9000&pathStyle=true'
--wal='0@s3://picomq?region=us-east-1&endpoint=http://s3:9000&pathStyle=true'
```

`nestor.toml`:

```toml
[origin]
endpoint = "http://s3:9000"
credentials = { source = "static", access_key = "...", secret_key = "..." }

[auth]
mode = "static"
access_key = "..."
secret_key = "..."

[buckets]
consistency = { mode = "immutable" }   # PicoMQ never reuses an object key
readahead = 0                          # PicoMQ prefetches for itself
```

PicoMQ signs with the `[auth]` keys through the usual `AWS_*` variables.

## The example

32 consumers replay one 32 MiB stream. PicoMQ's caches are set to 8 MiB WAL and 1 MiB block so the reads leave the node.

<div class="pico-diagram">
<svg viewBox="0 0 771 196" width="771" role="img" aria-label="PicoMQ writes each object to Nestor, which forwards it to RustFS and caches it, and 32 consumers replay through ranged GETs that Nestor serves, fetching a block it does not hold from RustFS at most once.">
  <defs>
    <marker id="nfb" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <g transform="translate(0 -10)">
    <rect x="20" y="40" width="130" height="36" class="box"/>
<text x="85" y="63" text-anchor="middle" class="label">consumer 1</text>
    <rect x="20" y="90" width="130" height="36" class="box"/>
<text x="85" y="113" text-anchor="middle" class="label">consumer 2</text>
    <rect x="20" y="140" width="130" height="36" class="box"/>
<text x="85" y="163" text-anchor="middle" class="label">consumer 32</text>
    <rect x="200" y="80" width="128" height="56" class="box"/>
<text x="264" y="104" text-anchor="middle" class="label">pico</text>
<text x="264" y="122" text-anchor="middle" class="sub">/replay, 32 MiB</text>
    <rect x="418" y="80" width="130" height="56" class="box-accent"/>
<text x="483" y="104" text-anchor="middle" class="label">nestor</text>
<text x="483" y="122" text-anchor="middle" class="sub">caches PUT bodies</text>
    <rect x="629" y="80" width="122" height="56" class="box"/>
<text x="690" y="104" text-anchor="middle" class="label">rustfs</text>
<text x="690" y="122" text-anchor="middle" class="sub">origin</text>
    <path d="M150 58 L174 58" class="edge"/>
<path d="M150 108 L174 108" class="edge"/>
<path d="M150 158 L174 158" class="edge"/>
<path d="M174 58 L174 158" class="edge"/>
<path d="M174 108 L196 108" class="edge" marker-end="url(#nfb)"/>
    <path d="M328 92 L414 92" class="edge" marker-end="url(#nfb)"/>
    <path d="M328 124 L414 124" class="edge" marker-end="url(#nfb)"/>
    <path d="M548 92 L625 92" class="edge" marker-end="url(#nfb)"/>
    <path d="M548 124 L625 124" class="edge-soft" marker-end="url(#nfb)"/>
    <text x="374" y="84" text-anchor="middle" class="sub">PUT object</text>
    <text x="374" y="146" text-anchor="middle" class="sub">ranged GET</text>
    <text x="587" y="84" text-anchor="middle" class="sub">forwarded</text>
    <text x="587" y="146" text-anchor="middle" class="sub">miss, once</text>
  </g>
</svg>
</div>

```bash
cd examples/storage/nestor-fanout
docker compose up -d
./seed.sh
./verify.sh
```

`verify.sh` replays twice and checks the reads went through Nestor:

| Pass | Reads served by |
| --- | --- |
| Right after the writes | Nestor, from the `PUT` bodies it cached |
| After PicoMQ restarts with empty caches | Nestor, which the restart does not clear |
| A block Nestor does not hold | RustFS, once, however many readers ask |

| Service | Port | Purpose |
| --- | --- | --- |
| `pico` | `4437`, `9090`, `9092` | Pico HTTP, admin, Kafka |
| `nestor` | `9000`, `9100` | S3 endpoint, Prometheus metrics |
| `rustfs` | `19000` | Origin |

Metrics to watch at `:9100/metrics`: `nestor_origin_requests_total`, `nestor_blocks_hit_total`, `nestor_blocks_miss_total`.
