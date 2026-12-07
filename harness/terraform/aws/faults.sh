#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: faults.sh <action> <node-N>... | faults.sh <action> metadata | faults.sh supports <action> <node|metadata>" >&2
  exit 2
}

on_nodes() {
  local command id status deadline
  command=$(aws ssm send-command --instance-ids "${instances[@]}" --document-name AWS-RunShellScript \
    --timeout-seconds 60 --parameters "commands=[\"/usr/local/bin/picomq-fault $1\"]" \
    --query Command.CommandId --output text)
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
            echo "faults.sh: $1 did not finish on $id" >&2
            exit 1
          fi
          sleep 1
          ;;
        *)
          aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
            --query StandardErrorContent --output text >&2
          echo "faults.sh: $1 ended $status on $id" >&2
          exit 1
          ;;
      esac
    done
  done
}

node_pause() { on_nodes pause; }
node_resume() { on_nodes resume; }
node_stop() { on_nodes stop; }
node_start() { on_nodes start; }
node_kill() { on_nodes kill; }
node_cut_metadata() { on_nodes cut-metadata; }
node_restore_metadata() { on_nodes restore-metadata; }

node_power_off() {
  aws ec2 stop-instances --force --instance-ids "${instances[@]}" >/dev/null
  aws ec2 wait instance-stopped --instance-ids "${instances[@]}"
}

node_power_on() {
  aws ec2 start-instances --instance-ids "${instances[@]}" >/dev/null
  aws ec2 wait instance-running --instance-ids "${instances[@]}"
}

metadata_pause() { on_nodes cut-metadata; }
metadata_resume() { on_nodes restore-metadata; }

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
