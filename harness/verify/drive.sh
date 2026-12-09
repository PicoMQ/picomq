#!/bin/bash
set -euo pipefail

: "${TESTER:?set TESTER to the tester instance}" "${BUCKET:?set BUCKET to the session bucket}"
[ $# -ge 1 ] || { echo "usage: drive.sh <check> [arguments]" >&2; exit 2; }

deadline=$((SECONDS + 900))
until aws ssm describe-instance-information --filters "Key=InstanceIds,Values=$TESTER" \
  --query 'InstanceInformationList[0].PingStatus' --output text | grep -q Online; do
  [ "$SECONDS" -lt "$deadline" ] || { echo "the tester did not reach Session Manager in 15 minutes" >&2; exit 1; }
  sleep 10
done

parameters=$(jq -n --arg command "cloud-init status --wait >/dev/null; /usr/local/bin/verify $*" \
  '{commands: [$command], executionTimeout: ["7200"]}')
command=$(aws ssm send-command --instance-ids "$TESTER" --document-name AWS-RunShellScript \
  --timeout-seconds 600 --output-s3-bucket-name "$BUCKET" --output-s3-key-prefix "verify/$1" \
  --parameters "$parameters" --query Command.CommandId --output text)

while :; do
  status=$(aws ssm get-command-invocation --command-id "$command" --instance-id "$TESTER" \
    --query Status --output text 2>/dev/null || echo Pending)
  case "$status" in
    Pending | InProgress | Delayed) sleep 10 ;;
    *) break ;;
  esac
done

output="s3://$BUCKET/verify/$1/$command/$TESTER/awsrunShellScript/0.awsrunShellScript/stdout"
for _ in 1 2 3 4 5 6; do
  aws s3 cp --quiet "$output" "verify-$1.txt" 2>/dev/null && break
  sleep 5
done
[ -f "verify-$1.txt" ] || aws ssm get-command-invocation --command-id "$command" --instance-id "$TESTER" \
  --query StandardOutputContent --output text > "verify-$1.txt"
cat "verify-$1.txt"
aws ssm get-command-invocation --command-id "$command" --instance-id "$TESTER" \
  --query StandardErrorContent --output text | tail -20 >&2
echo "$1: $status"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### $1: $status"
    echo '```'
    grep -E "^($1|load):|^test result|^test .* FAILED" "verify-$1.txt" || true
    echo '```'
  } >> "$GITHUB_STEP_SUMMARY"
fi

[ "$status" = Success ]
