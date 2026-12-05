#!/usr/bin/env bash
set -euo pipefail

action="${1:?usage: faults.sh <action> <target>}"
target="${2:?usage: faults.sh <action> <target>}"

if [ "$action" = supports ]; then
  case "$target" in
    pause | resume | stop | start | kill | power-off | power-on | cut-metadata | restore-metadata) exit 0 ;;
    *) exit 1 ;;
  esac
fi

ids=()
for pair in ${PICO_NODE_INSTANCES//,/ }; do
  case "$target" in
    metadata | "node-${pair%%=*}") ids+=("${pair#*=}") ;;
  esac
done
if [ ${#ids[@]} -eq 0 ]; then
  echo "faults.sh: PICO_NODE_INSTANCES has no instance for $target" >&2
  exit 2
fi

on_hosts() {
  local command id status
  command=$(aws ssm send-command --instance-ids "${ids[@]}" --document-name AWS-RunShellScript \
    --parameters "$(python3 -c 'import json, sys; print(json.dumps({"commands": [sys.argv[1]]}))' "$1")" \
    --query Command.CommandId --output text)

  for id in "${ids[@]}"; do
    while :; do
      status=$(aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
        --query Status --output text 2>/dev/null || echo Pending)
      case "$status" in
        Pending | InProgress | Delayed) sleep 1 ;;
        Success) break ;;
        *) echo "faults.sh: $action $target ended $status on $id" >&2; exit 1 ;;
      esac
    done
  done
}

power_off() {
  aws ec2 stop-instances --force --instance-ids "${ids[@]}" >/dev/null
  aws ec2 wait instance-stopped --instance-ids "${ids[@]}"
}

power_on() {
  aws ec2 start-instances --instance-ids "${ids[@]}" >/dev/null
  aws ec2 wait instance-running --instance-ids "${ids[@]}"
}

cut_metadata() {
  cat <<'SCRIPT'
host=$(sed -n 's|^PICO_META_URL=postgres://[^@]*@\([^:/]*\).*|\1|p' /run/picomq.env)
for address in $(getent ahostsv4 "$host" | awk '{print $1}' | sort -u); do
  iptables -I OUTPUT -d "$address" -p tcp --dport 5432 -m comment --comment picomq-metadata -j DROP
done
SCRIPT
}

restore_metadata() {
  cat <<'SCRIPT'
iptables -S OUTPUT | grep -- '--comment picomq-metadata' | sed 's/^-A/-D/' | while read -r rule; do
  iptables $rule
done
SCRIPT
}

case "$action $target" in
  "pause metadata" | "cut-metadata "*) on_hosts "$(cut_metadata)" ;;
  "resume metadata" | "restore-metadata "*) on_hosts "$(restore_metadata)" ;;
  "pause "*) on_hosts 'docker pause picomq' ;;
  "resume "*) on_hosts 'docker unpause picomq' ;;
  "stop "*) on_hosts 'systemctl stop picomq' ;;
  "start "*) on_hosts 'systemctl start picomq' ;;
  "kill "*) on_hosts 'docker kill --signal KILL picomq' ;;
  "power-off "*) power_off ;;
  "power-on "*) power_on ;;
  *) echo "faults.sh: unknown action $action" >&2; exit 2 ;;
esac
