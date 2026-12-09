#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: faults.sh <action> <node-N>... | faults.sh <action> metadata | faults.sh supports <action> <node|metadata>" >&2
  exit 2
}

CUT=$(cat <<'SCRIPT'
set -euo pipefail
url=$(sed -n 's/^PICO_META_URL=//p' /run/picomq.env)
authority=${url#*://}
authority=${authority#*@}
authority=${authority%%[/?]*}
host=${authority%%:*}
port=5432
if [ "$host" != "$authority" ]; then
  port=${authority##*:}
fi
addresses=$(getent ahostsv4 "$host" | awk '{print $1}' | sort -u)
[ -n "$addresses" ]
if iptables -S picomq-fault >/dev/null 2>&1; then
  iptables -D OUTPUT -j picomq-fault
  iptables -F picomq-fault
  iptables -X picomq-fault
fi
iptables -N picomq-fault
for address in $addresses; do
  iptables -A picomq-fault -d "$address" -p tcp --dport "$port" -j DROP
done
iptables -I OUTPUT -j picomq-fault
SCRIPT
)

RESTORE=$(cat <<'SCRIPT'
if iptables -S picomq-fault >/dev/null 2>&1; then
  iptables -D OUTPUT -j picomq-fault
  iptables -F picomq-fault
  iptables -X picomq-fault
fi
SCRIPT
)

on_nodes() {
  local parameters command id status deadline
  parameters=$(python3 -c 'import json, sys; print(json.dumps({"commands": [sys.argv[1]]}))' "$1")
  command=$(aws ssm send-command --instance-ids "${instances[@]}" --document-name AWS-RunShellScript \
    --timeout-seconds 60 --parameters "$parameters" --query Command.CommandId --output text)
  deadline=$((SECONDS + 120))

  for id in "${instances[@]}"; do
    while :; do
      if ! status=$(aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
        --query Status --output text 2>&1); then
        case "$status" in
          *InvocationDoesNotExist*) status=Pending ;;
          *) echo "faults.sh: $status" >&2; exit 1 ;;
        esac
      fi

      case "$status" in
        Success) break ;;
        Pending | InProgress | Delayed)
          if [ "$SECONDS" -ge "$deadline" ]; then
            echo "faults.sh: the fault did not finish on $id" >&2
            exit 1
          fi
          sleep 1
          ;;
        *)
          aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
            --query StandardErrorContent --output text >&2
          echo "faults.sh: the fault ended $status on $id" >&2
          exit 1
          ;;
      esac
    done
  done
}

node_pause() { on_nodes "docker pause picomq"; }
node_resume() { on_nodes "docker unpause picomq"; }
node_stop() { on_nodes "systemctl stop picomq"; }
node_start() { on_nodes "systemctl start picomq"; }
node_kill() { on_nodes "docker kill --signal KILL picomq"; }
node_cut_metadata() { on_nodes "$CUT"; }
node_restore_metadata() { on_nodes "$RESTORE"; }

node_power_off() {
  aws ec2 stop-instances --force --instance-ids "${instances[@]}" >/dev/null
  aws ec2 wait instance-stopped --instance-ids "${instances[@]}"
}

node_power_on() {
  aws ec2 start-instances --instance-ids "${instances[@]}" >/dev/null
  aws ec2 wait instance-running --instance-ids "${instances[@]}"
}

metadata_pause() { on_nodes "$CUT"; }
metadata_resume() { on_nodes "$RESTORE"; }

handler() {
  echo "${1}_${2//-/_}"
}

if [ "${1:-}" = supports ]; then
  [ $# -eq 3 ] || usage
  [ -n "${PICO_NODE_INSTANCES:-}" ] || exit 1
  declare -F "$(handler "$3" "$2")" >/dev/null || exit 1
  exit 0
fi

[ $# -ge 2 ] || usage
action="$1"
shift

: "${PICO_NODE_INSTANCES:?set PICO_NODE_INSTANCES to the node instances, as 1=i-...,2=i-...}"
scope="${1%%-*}"
instances=()
for target in "$@"; do
  [ "${target%%-*}" = "$scope" ] || usage
  for pair in ${PICO_NODE_INSTANCES//,/ }; do
    case "$target" in
      metadata | "node-${pair%%=*}") instances+=("${pair#*=}") ;;
    esac
  done
done
if [ ${#instances[@]} -eq 0 ]; then
  echo "faults.sh: PICO_NODE_INSTANCES names no instance for $*" >&2
  exit 2
fi

fault="$(handler "$scope" "$action")"
declare -F "$fault" >/dev/null || usage

"$fault"
