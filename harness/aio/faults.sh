#!/usr/bin/env bash
set -euo pipefail

action="${1:?usage: faults.sh <action> <target>}"
target="${2:?usage: faults.sh <action> <target>}"

if [ "$action" = supports ]; then
  case "$target" in
    pause | resume | stop | start | kill) exit 0 ;;
    *) exit 1 ;;
  esac
fi

compose() {
  docker compose -f "$(dirname "${BASH_SOURCE[0]}")/compose.cluster.yml" "$@"
}

case "$target" in
  node-*) service="pico${target#node-}" ;;
  metadata) service=postgres ;;
  *) echo "faults.sh: unknown target $target" >&2; exit 2 ;;
esac

case "$action" in
  pause) compose pause "$service" ;;
  resume) compose unpause "$service" ;;
  stop) compose stop "$service" ;;
  start) compose start "$service" ;;
  kill) compose kill --signal KILL "$service" && compose start "$service" ;;
  *) echo "faults.sh: the compose cluster cannot $action" >&2; exit 2 ;;
esac
