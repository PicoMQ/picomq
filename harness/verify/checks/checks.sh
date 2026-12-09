#!/bin/bash
set -uo pipefail

: "${PICO_ENDPOINT:?}" "${PICO_ADMIN_ENDPOINT:?}" "${PICO_KAFKA:?}" "${PICO_NODE_INSTANCES:?}" "${PICO_TOKEN:?}"

BASE=$PICO_ENDPOINT
ADMIN=$PICO_ADMIN_ENDPOINT

now() { date +%s.%N | cut -c1-14; }

node_ids() { tr ',' '\n' <<< "$PICO_NODE_INSTANCES" | cut -d= -f1; }
instance_of() { tr ',' '\n' <<< "$PICO_NODE_INSTANCES" | sed -n "s/^$1=//p"; }

nodes() {
  curl -s -m 10 -H "Authorization: Bearer $PICO_TOKEN" "$ADMIN/admin/nodes" | python3 -c '
import json, sys
for n in json.load(sys.stdin)["items"]:
    print(n["nodeId"], "epoch", n["nodeEpoch"], "fenced" if n["fenced"] else "live", n["walKind"])'
}

live() { nodes 2>/dev/null | awk -v id="$1" '$1 == id && $4 == "live"' | grep -q .; }

wait_live() {
  local deadline=$(( $(date +%s) + $2 ))
  until live "$1"; do
    [ "$(date +%s)" -lt "$deadline" ] || return 1
    sleep 5
  done
}

owner() {
  curl -s -m 5 -H "Authorization: Bearer $PICO_TOKEN" "$ADMIN/admin/topics/$1/partitions/0" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin).get("ownerNodeId"))'
}

create() {
  curl -s -o /dev/null -m 10 --location-trusted -X PUT -H "Authorization: Bearer $PICO_TOKEN" \
    -H "Content-Type: text/plain" "$BASE/$1"
}

create_on() {
  local name
  for i in $(seq 1 32); do
    name="$2-$(date +%s)-$i"
    create "$name"
    if [ "$(owner "$name")" = "$1" ]; then
      echo "$name"
      return 0
    fi
  done
  return 1
}

append() {
  curl -s -o /dev/null -m 5 -w "%{http_code}" --location-trusted -X POST -H "Authorization: Bearer $PICO_TOKEN" \
    -H "Content-Type: text/plain" --data "$2" "$BASE/$1"
}

readall() {
  python3 - "$BASE" "$1" "$PICO_TOKEN" <<'READ'
import json, subprocess, sys
base, stream, token = sys.argv[1:4]
bodies, seq = [], 0
while True:
    out = subprocess.run(["curl", "-s", "-m", "30", "--location-trusted", "-H", "Authorization: Bearer " + token,
                          "%s/%s?seq=%d" % (base, stream, seq)], capture_output=True, text=True).stdout
    try:
        page = json.loads(out)
    except ValueError:
        sys.exit("read failed at seq %d: %s" % (seq, out[:200]))
    if not isinstance(page, list) or not page:
        break
    bodies += [record.get("body") for record in page]
    seq = page[-1]["seq"] + 1
json.dump(bodies, open("/tmp/read.json", "w"))
READ
}

remote() {
  local command status parameters
  parameters=$(python3 -c 'import json, sys; print(json.dumps({"commands": [sys.argv[1]]}))' "$2")
  command=$(aws ssm send-command --instance-ids "$1" --document-name AWS-RunShellScript --timeout-seconds 60 \
    --parameters "$parameters" --query Command.CommandId --output text) || return 1
  while :; do
    status=$(aws ssm get-command-invocation --command-id "$command" --instance-id "$1" --query Status --output text 2>/dev/null || echo Pending)
    case "$status" in
      Pending | InProgress | Delayed) sleep 2 ;;
      *) break ;;
    esac
  done
  aws ssm get-command-invocation --command-id "$command" --instance-id "$1" --query StandardOutputContent --output text
  [ "$status" = Success ]
}

load_start() {
  : > /tmp/load.log
  (
    while [ "$(date +%s)" -lt "$1" ]; do
      pico --endpoint "$PICO_KAFKA" --protocol kafka bench -b 1024 -w 5 -n 256 --connections 4 --streams 4 \
        -t 40 -d $(( $1 - $(date +%s) )) --interval 60 --no-read >> /tmp/load.log 2>&1
      echo "load: bench exited" >> /tmp/load.log
      sleep 1
    done
  ) &
  load=$!
  echo "load: 40 MiB/s over Kafka in the background"
}

load_stop() {
  pkill -P "$load" 2>/dev/null
  kill "$load" 2>/dev/null
  wait "$load" 2>/dev/null
  grep -oE 'write +[0-9.]+' /tmp/load.log | awk '{print $2}' | python3 -c '
import sys
rates = [float(line) for line in sys.stdin if line.strip()]
if rates:
    print("load: %d intervals, %d at zero, min %.1f, mean %.1f, max %.1f MiB/s" % (
        len(rates), sum(1 for r in rates if r == 0), min(rates), sum(rates) / len(rates), max(rates)))'
  echo "load: bench exits $(grep -c 'bench exited' /tmp/load.log)"
}

write_until() {
  local i=0 code
  while [ "$(date +%s)" -lt "$1" ]; do
    i=$((i + 1))
    code=$(append "$2" "$3-$i")
    echo "$(now) $3-$i $code" >> /tmp/writes.log
    sleep 0.05
  done
}

ready() {
  local expected deadline
  expected=$(node_ids | wc -l)
  deadline=$(( $(date +%s) + 900 ))
  until [ "$(nodes 2>/dev/null | grep -c ' live ')" -eq "$expected" ]; do
    if [ "$(date +%s)" -ge "$deadline" ]; then
      nodes
      echo "ready: the nodes did not all come up in 15 minutes"
      return 1
    fi
    sleep 5
  done
  nodes
  echo "ready: $expected of $expected nodes live"
}

cluster() {
  local failed=0 headers code served stream read
  for id in $(node_ids); do
    headers=$(curl -s -m 10 -D - -o /dev/null -H "Authorization: Bearer $PICO_TOKEN" "$ADMIN/admin/nodes/$id/metrics")
    code=$(head -1 <<< "$headers" | awk '{print $2}')
    served=$(grep -i '^pico-node-id' <<< "$headers" | tr -d '\r' | awk '{print $2}')
    echo "cluster: metrics of node $id asked through the first node: status $code, served by node $served"
    [ "$code" = 200 ] && [ "$served" = "$id" ] || failed=1
  done

  stream="cluster-$(date +%s)"
  pico create "$stream" --content-type text/plain >/dev/null || failed=1
  printf 'one\ntwo\nthree\n' | pico append "$stream" >/dev/null || failed=1
  read=$(pico read "$stream" 2>/dev/null | cut -f2 | tr '\n' ' ')
  echo "cluster: the client read back: $read"
  [ "$read" = "one two three " ] || failed=1

  return $failed
}

bench() {
  local label=$1 status
  shift
  echo "ingest: $label"
  pico "$@" --warmup 10 -d 60 --interval 0 > /tmp/bench.log 2>&1
  status=$?
  sed 's/^/  /' /tmp/bench.log
  [ "$status" = 0 ] || echo "ingest: $label failed with exit $status"
  return $status
}

ingest() {
  local failed=0
  bench "HTTP, one writer, 1 KiB records" --endpoint "$BASE" bench -b 1024 -w 1 --no-read || failed=1
  bench "HTTP, 64 in flight over 16 streams, with readers" --endpoint "$BASE" bench -b 1024 -w 64 --streams 16 --connections 4 || failed=1
  bench "HTTP, batches of 100 over 16 streams" --endpoint "$BASE" bench -b 1024 -n 100 -w 16 --streams 16 --connections 4 --no-read || failed=1
  bench "Kafka, 64 in flight over 16 topics of 3 partitions" --endpoint "$PICO_KAFKA" --protocol kafka bench -b 1024 -w 64 --streams 16 --partitions 3 --connections 4 --no-read || failed=1
  return $failed
}

faults() {
  local status
  load_start $(( $(date +%s) + 3600 ))
  chaos --ignored --test-threads=1 --nocapture > /tmp/chaos.log 2>&1
  status=$?
  load_stop
  cat /tmp/chaos.log
  grep -E '^test |^test result' /tmp/chaos.log
  return $status
}

loss() {
  local stream refused kept code acked=0 failed=0
  if [ "${PICO_WAL:-}" != disk ]; then
    echo "loss: the session runs an object WAL, so there is no disk to lose"
    return 0
  fi

  stream=$(create_on 2 loss) || { echo "loss: no stream was placed on node 2"; return 1; }
  for i in $(seq 1 30); do
    [ "$(append "$stream" "uploaded-$i")" = 200 ] && acked=$((acked + 1))
  done
  sleep 15
  for i in $(seq 1 20); do append "$stream" "disk-only-$i" >/dev/null; done
  echo "loss: $acked of 30 records acknowledged on node 2, then 15 s past the 10 s upload interval, then 20 more"
  [ "$acked" = 30 ] || failed=1

  refused=$(remote "$(instance_of 2)" 'device=$(docker inspect picomq --format "{{range .HostConfig.Devices}}{{.PathOnHost}}{{end}}")
[ -b "$device" ] || { echo 0; exit 0; }
docker kill picomq >/dev/null 2>&1
systemctl stop picomq
dd if=/dev/zero of="$device" bs=1M count=64 oflag=direct status=none
systemctl start picomq
sleep 40
journalctl -u picomq --since "-60s" --no-pager | grep -c "not formatted" || true')
  echo "loss: wiped the WAL device of node 2, start refusals in the next 40 s: $refused"
  [ "${refused:-0}" -gt 0 ] || failed=1

  remote "$(instance_of 1)" 'url=$(sed -n "s/^PICO_META_URL=//p" /run/picomq.env)
image=$(docker ps --filter name=picomq --format "{{.Image}}" | head -1)
docker run --rm --network host "$image" admin release 2 --yes --meta-url "$url" 2>&1 | tail -3' || failed=1

  wait_live 2 180 || failed=1
  readall "$stream" || failed=1
  kept=$(python3 -c 'import json; print(sum(1 for b in json.load(open("/tmp/read.json")) if b.startswith("uploaded")))')
  code=$(append "$stream" after-release)
  echo "loss: uploaded records kept $kept of 30, an append after the release answered $code"
  echo "loss: node 2 is now: $(nodes | awk '$1 == 2')"
  [ "$kept" = 30 ] && [ "$code" = 200 ] || failed=1

  return $failed
}

repeat() {
  local test=$1 times=$2 failed=0
  for round in $(seq 1 "$times"); do
    if chaos --ignored --exact "$test" --nocapture > /tmp/repeat.log 2>&1; then
      echo "repeat: round $round passed"
    else
      failed=$((failed + 1))
      echo "repeat: round $round failed"
      cat /tmp/repeat.log
    fi
  done
  echo "repeat: $test failed $failed of $times"
  [ "$failed" = 0 ]
}

soak() {
  local minutes=$1 end stream rounds=0 failed=0 writers=()
  end=$(( $(date +%s) + minutes * 60 ))
  load_start "$end"

  stream="soak-$(date +%s)"
  create "$stream"
  : > /tmp/writes.log
  for writer in 1 2; do
    write_until "$end" "$stream" "w$writer" &
    writers+=($!)
  done
  echo "soak: $minutes minutes, two writers on $stream, fault rounds while at least 7 minutes remain"

  while [ $(( $(date +%s) + 420 )) -lt "$end" ]; do
    rounds=$((rounds + 1))
    if chaos --ignored --test-threads=1 --skip that_is_released > /tmp/round.log 2>&1; then
      echo "soak: round $rounds passed, $(grep '^test result' /tmp/round.log)"
    else
      failed=1
      echo "soak: round $rounds failed, $(grep '^test result' /tmp/round.log)"
      grep -E '^test .* FAILED|panicked' /tmp/round.log
    fi
  done

  wait "${writers[@]}"
  load_stop
  readall "$stream" || return 1
  python3 - <<'REPORT' || failed=1
import json, sys
acked = [line.split()[1] for line in open("/tmp/writes.log") if line.split()[2:] == ["200"]]
bodies = json.load(open("/tmp/read.json"))
present = set(bodies)
lost = [name for name in acked if name not in present]
print("soak: acknowledged %d, kept %d, lost %d, read twice %d" % (
    len(acked), len(acked) - len(lost), len(lost), len(bodies) - len(present)))
sys.exit(1 if lost or len(bodies) != len(present) else 0)
REPORT
  [ "$rounds" -gt 0 ] || failed=1

  return $failed
}

case "${1:-}" in
  ready | cluster | ingest | faults | loss) "$1" ;;
  soak) soak "${2:?soak needs its length in minutes}" ;;
  repeat) repeat "${2:?repeat needs a test name}" "${3:?repeat needs a count}" ;;
  *)
    echo "usage: checks ready | cluster | ingest | faults | loss | soak <minutes>" >&2
    exit 2
    ;;
esac
