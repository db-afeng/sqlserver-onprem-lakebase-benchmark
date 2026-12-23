#!/usr/bin/env bash
set -euo pipefail

STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUT="$STATE/outputs/arch-x2.json"
PROFILE="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
REGION="${AWS_REGION_BENCH:-us-west-2}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_HARNESS="$HERE/harness.yaml"
HARNESS="$STATE/archs/X2/harness.yaml"

if [ ! -f "$OUT" ]; then
  echo "missing $OUT; apply infra/stacks/arch-x2 first" >&2
  exit 1
fi

jq_out() {
  jq -r "$1.value" "$OUT"
}

CLUSTER="$(jq_out .cluster_name)"
SERVICE="$(jq_out .service_name)"
LOG_GROUP="$(jq_out .log_group)"

timeout_s() {
  local key="$1" fallback="$2"
  python3 -I - "$key" "$fallback" "$HARNESS" "$REPO_HARNESS" <<'PY'
import pathlib, re, sys
key = sys.argv[1]
fallback = sys.argv[2]
for candidate in sys.argv[3:]:
    path = pathlib.Path(candidate)
    if not path.exists():
        continue
    match = re.search(rf"(?m)^\s*{re.escape(key)}:\s*(\d+)\s*$", path.read_text())
    if match:
        print(match.group(1))
        raise SystemExit
print(fallback)
PY
}

start_timeout_s() {
  timeout_s start_timeout_s 1800
}

stop_timeout_s() {
  timeout_s stop_timeout_s 900
}

service_json() {
  aws ecs describe-services \
    --profile "$PROFILE" \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --services "$SERVICE" \
    --output json
}

service_rollout_failed() {
  local svc
  if ! svc="$(service_json 2>/dev/null)"; then
    return 1
  fi
  echo "$svc" | jq -e '.services[0].deployments[]? | select(.rolloutState == "FAILED")' >/dev/null
}

wait_stable() {
  local mode="${1:-start}" timeout deadline now svc desired running pending failed_reason describe_errors
  if [ "$mode" = "stop" ]; then
    timeout="$(stop_timeout_s)"
  else
    timeout="$(start_timeout_s)"
  fi
  deadline=$(( $(date +%s) + timeout - 30 ))
  describe_errors=0
  while :; do
    if ! svc="$(service_json 2>/dev/null)"; then
      describe_errors=$((describe_errors + 1))
      if [ "$describe_errors" -ge 6 ]; then
        echo "timed out after repeated ECS describe-services errors while waiting for X2 $mode" >&2
        return 1
      fi
      sleep 5
      continue
    fi
    describe_errors=0
    if [ "$mode" != "stop" ]; then
      if echo "$svc" | jq -e '.services[0].deployments[]? | select(.rolloutState == "FAILED")' >/dev/null; then
        failed_reason="$(echo "$svc" | jq -r 'first(.services[0].deployments[]? | select(.rolloutState == "FAILED") | .rolloutStateReason // "deployment failed")')"
        echo "X2 ECS deployment failed: $failed_reason" >&2
        return 1
      fi
    fi
    desired="$(echo "$svc" | jq -r '.services[0].desiredCount')"
    running="$(echo "$svc" | jq -r '.services[0].runningCount')"
    pending="$(echo "$svc" | jq -r '.services[0].pendingCount')"
    if [ "$mode" = "stop" ] && [ "$running" = "0" ] && [ "$pending" = "0" ]; then
      return 0
    fi
    if [ "$mode" != "stop" ] && [ "$desired" = "$running" ] && [ "$pending" = "0" ]; then
      return 0
    fi
    now="$(date +%s)"
    if [ "$now" -ge "$deadline" ]; then
      echo "timed out waiting for X2 ECS service $mode before ${timeout}s timeout" >&2
      return 1
    fi
    sleep 5
  done
}

running_task_arns() {
  aws ecs list-tasks \
    --profile "$PROFILE" \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --service-name "$SERVICE" \
    --desired-status RUNNING \
    --query 'taskArns' \
    --output text
}

first_running_task_arn() {
  running_task_arns | awk '{print $1}'
}

task_id_from_arn() {
  local arn="$1"
  printf '%s\n' "${arn##*/}"
}

task_health_status() {
  local task_arns="$1"
  if [ -z "$task_arns" ] || [ "$task_arns" = "None" ]; then
    echo "NONE"
    return
  fi
  aws ecs describe-tasks \
    --profile "$PROFILE" \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --tasks $task_arns \
    --query 'tasks[0].healthStatus' \
    --output text
}

streaming_log_seen() {
  local task_id="$1"
  aws logs filter-log-events \
    --profile "$PROFILE" \
    --region "$REGION" \
    --log-group-name "$LOG_GROUP" \
    --log-stream-names "debezium/debezium-server/$task_id" \
    --filter-pattern '"Starting streaming"' \
    --max-items 1 \
    --query 'events[0].message' \
    --output text 2>/dev/null | grep -q 'Starting streaming'
}

wait_streaming() {
  local start_epoch="$1" timeout now task_arn task_id health no_task_polls
  timeout="$(start_timeout_s)"
  timeout=$((timeout - 30))
  if [ "$timeout" -lt 60 ]; then
    timeout=60
  fi
  no_task_polls=0
  while :; do
    if service_rollout_failed; then
      echo "X2 ECS deployment rolloutState=FAILED while waiting for streaming" >&2
      return 1
    fi
    if ! task_arn="$(first_running_task_arn 2>/dev/null)"; then
      task_arn=""
    fi
    if [ -z "$task_arn" ] || [ "$task_arn" = "None" ]; then
      no_task_polls=$((no_task_polls + 1))
      if [ "$no_task_polls" -ge 6 ]; then
        echo "no RUNNING X2 task found after ${no_task_polls} polls" >&2
        return 1
      fi
      health="NONE"
    else
      no_task_polls=0
      task_id="$(task_id_from_arn "$task_arn")"
      if streaming_log_seen "$task_id"; then
        return 0
      fi
      if ! health="$(task_health_status "$task_arn" 2>/dev/null)"; then
        health="UNKNOWN"
      fi
    fi
    now="$(date +%s)"
    if [ $((now - start_epoch)) -ge "$timeout" ]; then
      echo "timed out waiting ${timeout}s for X2 Debezium to be streaming (last task=${task_id:-none} healthStatus=$health)" >&2
      return 1
    fi
    sleep 5
  done
}

case "${1:-status}" in
  start)
    start_epoch="$(date +%s)"
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 1 >/dev/null
    wait_stable start
    wait_streaming "$start_epoch"
    ;;
  stop)
    aws ecs update-service \
      --profile "$PROFILE" \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --service "$SERVICE" \
      --desired-count 0 >/dev/null
    wait_stable stop
    ;;
  status)
    service_tmp="$(mktemp)"
    trap 'rm -f "$service_tmp"' EXIT
    if ! service_json | jq -e '.services[0]' >"$service_tmp" 2>/dev/null; then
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
    }' "$service_tmp"
    ;;
  *)
    echo "usage: $0 {start|stop|status}" >&2
    exit 2
    ;;
esac
