#!/usr/bin/env bash
set -euo pipefail

ARCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$ARCH_DIR/../.." && pwd)"
STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUTPUTS_JSON="$STATE_DIR/outputs/arch-x3.json"
AWS_PROFILE_BENCH="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
AWS_REGION_BENCH="${AWS_REGION_BENCH:-us-west-2}"
VARIANT="${X3_VARIANT:-${TUNED_VARIANT:-lowlat}}"
DMS_HOURLY_USD="${DMS_HOURLY_USD:-0.176}"

aws_dms() {
  aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" dms "$@"
}

task_arn() {
  case "$VARIANT" in
    lowlat|batch) ;;
    *) echo "unknown X3_VARIANT=$VARIANT (expected lowlat or batch)" >&2; return 2 ;;
  esac
  jq -r --arg variant "$VARIANT" '.replication_task_arns.value[$variant]' "$OUTPUTS_JSON"
}

task_status() {
  local arn="$1"
  aws_dms describe-replication-tasks \
    --filters "Name=replication-task-arn,Values=$arn" \
    --query 'ReplicationTasks[0].Status' \
    --output text
}

start_task() {
  local arn status start_type
  arn="$(task_arn)"
  status="$(task_status "$arn")"

  case "$status" in
    running|starting)
      return 0
      ;;
    ready|creating|modifying|failed)
      start_type="start-replication"
      ;;
    stopped)
      start_type="resume-processing"
      ;;
    *)
      echo "cannot start task in status $status" >&2
      return 1
      ;;
  esac

  aws_dms start-replication-task \
    --replication-task-arn "$arn" \
    --start-replication-task-type "$start_type" >/dev/null
}

stop_task() {
  local arn status
  arn="$(task_arn)"
  status="$(task_status "$arn")"

  case "$status" in
    running|starting|modifying)
      aws_dms stop-replication-task --replication-task-arn "$arn" >/dev/null
      ;;
  esac
}

status_json() {
  local instance_id tasks
  instance_id="$(jq -r '.replication_instance_id.value' "$OUTPUTS_JSON")"
  tasks="$(aws_dms describe-replication-tasks \
    --filters "Name=replication-instance-arn,Values=$(jq -r '.replication_instance_arn.value' "$OUTPUTS_JSON")" \
    --query 'ReplicationTasks[].{id:ReplicationTaskIdentifier,status:Status,stop_reason:StopReason,task_arn:ReplicationTaskArn}' \
    --output json)"

  jq -n \
    --arg arch x3 \
    --arg selected_variant "$VARIANT" \
    --arg instance_id "$instance_id" \
    --arg instance_status "$(aws_dms describe-replication-instances --filters "Name=replication-instance-id,Values=$instance_id" --query 'ReplicationInstances[0].ReplicationInstanceStatus' --output text)" \
    --argjson dms_hourly_usd "$DMS_HOURLY_USD" \
    --arg note "DMS instance-based replication instances cannot be stopped; stop only halts replication tasks." \
    --argjson tasks "$tasks" \
    '{arch:$arch, selected_variant:$selected_variant, instance:{id:$instance_id,status:$instance_status,hourly_usd_estimate:$dms_hourly_usd}, tasks:$tasks, stopped_cost_note:$note}'
}

case "${1:-status}" in
  start) start_task ;;
  stop) stop_task ;;
  status) status_json ;;
  *) echo "usage: $0 {start|stop|status}" >&2; exit 2 ;;
esac
