#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: faults.sh <action> <node-N>... | faults.sh <action> metadata | faults.sh supports <action> <node|metadata>" >&2
  exit 2
}

read -r -a compose <<<"${PICO_COMPOSE:?set PICO_COMPOSE to the docker compose command of the cluster}"

node_pause() { "${compose[@]}" pause "$@"; }
node_resume() { "${compose[@]}" unpause "$@"; }
node_stop() { "${compose[@]}" stop "$@"; }
node_start() { "${compose[@]}" start "$@"; }

node_kill() {
  "${compose[@]}" kill --signal KILL "$@"
  "${compose[@]}" start "$@"
}

metadata_pause() { "${compose[@]}" pause postgres; }
metadata_resume() { "${compose[@]}" unpause postgres; }

handler() {
  echo "${1}_${2//-/_}"
}

if [ "${1:-}" = supports ]; then
  [ $# -eq 3 ] || usage
  declare -F "$(handler "$3" "$2")" >/dev/null || exit 1
  exit 0
fi

[ $# -ge 2 ] || usage
action="$1"
shift

scope="${1%%-*}"
services=()
for target in "$@"; do
  [ "${target%%-*}" = "$scope" ] || usage
  if [ "$scope" = node ]; then
    services+=("pico${target#node-}")
  fi
done

fault="$(handler "$scope" "$action")"
declare -F "$fault" >/dev/null || usage

"$fault" ${services[@]+"${services[@]}"}
