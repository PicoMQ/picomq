# Replay fan-out through Nestor

[Nestor](https://github.com/picomq/nestor) as the S3 endpoint for PicoMQ. 32 consumers replay one stream, and the origin serves each block at most once.

![Consumers replay through PicoMQ, PicoMQ reads objects through Nestor, Nestor fetches from RustFS once](diagram.svg)

## Run

```bash
cd examples/storage/nestor-fanout
docker compose up -d
./seed.sh    # 32 MiB into /replay
./verify.sh  # 32 parallel replays, restart, one more
```

| | Host | Auth |
| --- | --- | --- |
| PicoMQ | `http://localhost:9090` | |
| Nestor S3 | `http://localhost:9000` | `picomq` / `picomqpicomq` |
| Nestor metrics | `http://localhost:9100/metrics` | |
| RustFS | `http://localhost:19000` | `picomq` / `picomqpicomq` |

`verify.sh` replays twice and checks the reads went through Nestor:

| Pass | Reads served by |
| --- | --- |
| Right after the writes | Nestor, from the `PUT` bodies it cached |
| After `docker compose restart pico` | Nestor, which the restart does not clear |
| A block Nestor does not hold | RustFS, once, however many readers ask |

## Config

| Where | Setting | Why |
| --- | --- | --- |
| `compose.yml` | `PICO_STORAGE=…endpoint=http://nestor:9000` | Objects through Nestor |
| `compose.yml` | `PICO_WAL=…endpoint=http://rustfs:9000` | WAL is write once, skips the cache |
| `compose.yml` | `--wal-cache-size 8388608 --block-cache-size 1048576` | Small in-process caches so replays leave the node. Defaults are in [Configuration](https://picomq.com/docs/operations/configuration) |
| `nestor.toml` | `consistency = { mode = "immutable" }` | PicoMQ never reuses an object key |
| `nestor.toml` | `readahead = 0` | PicoMQ prefetches for itself |

## Bigger

```bash
RECORDS=4096 ./seed.sh     # 256 MiB, spills to Nestor's disk tier
READERS=128 ./verify.sh
```
