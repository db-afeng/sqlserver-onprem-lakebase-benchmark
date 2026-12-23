#!/usr/bin/env bash
set -euo pipefail

STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUT="$STATE/outputs/arch-x2.json"
PROFILE="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
REGION="${AWS_REGION_BENCH:-us-west-2}"

if [ ! -f "$OUT" ]; then
  echo "missing $OUT; apply infra/stacks/arch-x2 first" >&2
  exit 1
fi

jq_out() {
  jq -r "$1.value" "$OUT"
}

CLUSTER="$(jq_out .cluster_name)"
SERVICE="$(jq_out .service_name)"

service_json() {
  aws ecs describe-services \
    --profile "$PROFILE" \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --services "$SERVICE" \
    --output json
}

wait_stable() {
  aws ecs wait services-stable \
    --profile "$PROFILE" \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --services "$SERVICE"
}

case "${1:-status}" in
  start)
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 1 >/dev/null
    wait_stable
    ;;
  stop)
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 0 >/dev/null
    wait_stable
    ;;
  status)
    if ! service_json | jq -e '.services[0]' >/tmp/x2-service.json 2>/dev/null; then
      jq -nc --arg arch x2 '{arch: $arch, state: "error", error: "ecs describe-services failed"}'
      exit 1
    fi
    jq -c --arg arch x2 '. | {
      arch: $arch,
      state: (if .desiredCount == 0 and .runningCount == 0 and .pendingCount == 0 then "stopped"
              elif .runningCount == .desiredCount and .pendingCount == 0 then "running"
              else "transitioning" end),
      cluster: .clusterArn,
      service: .serviceName,
      status: .status,
      desiredCount: .desiredCount,
      runningCount: .runningCount,
      pendingCount: .pendingCount,
      taskDefinition: .taskDefinition,
      deployments: [.deployments[] | {status, desiredCount, runningCount, pendingCount, rolloutState}]
    }' /tmp/x2-service.json
    ;;
  *)
    echo "usage: $0 {start|stop|status}" >&2
    exit 2
    ;;
esac
