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

case "${1:-status}" in
  start)
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 1 >/dev/null
    aws ecs wait services-stable \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --services "$SERVICE"
    ;;
  stop)
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 0 >/dev/null
    aws ecs wait services-stable \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --services "$SERVICE"
    ;;
  status)
    service_json | jq -c --arg arch x2 '.services[0] | {
      arch: $arch,
      cluster: .clusterArn,
      service: .serviceName,
      status: .status,
      desiredCount: .desiredCount,
      runningCount: .runningCount,
      pendingCount: .pendingCount,
      taskDefinition: .taskDefinition,
      deployments: [.deployments[] | {status, desiredCount, runningCount, pendingCount, rolloutState}]
    }'
    ;;
  *)
    echo "usage: $0 {start|stop|status}" >&2
    exit 2
    ;;
esac
