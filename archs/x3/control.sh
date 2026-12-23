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
SOURCE_STATE_JSON="$STATE_DIR/archs/X3/source-state.json"
LAST_STOP_JSON="$STATE_DIR/archs/X3/last-stop.json"
LOCK_DIR="$STATE_DIR/archs/X3/stop.lock"
STOP_DEADLINE_SECONDS="${X3_STOP_DEADLINE_SECONDS:-900}"
STOP_DEADLINE_EPOCH=0
STOP_LOCK_HELD=0

aws_dms() {
  aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" dms "$@"
}

task_arn_for() {
  local variant="$1"
  case "$variant" in
    lowlat|batch) ;;
    *) echo "unknown X3_VARIANT=$variant (expected lowlat or batch)" >&2; return 2 ;;
  esac
  jq -r --arg variant "$variant" '.replication_task_arns.value[$variant]' "$OUTPUTS_JSON"
}

task_status_for_arn() {
  local arn="$1"
  aws_dms describe-replication-tasks \
    --filters "Name=replication-task-arn,Values=$arn" \
    --query 'ReplicationTasks[0].Status' \
    --output text
}

task_status_for() {
  task_status_for_arn "$(task_arn_for "$1")"
}

check_stop_deadline() {
  if [ "$STOP_DEADLINE_EPOCH" -gt 0 ] && [ "$(date +%s)" -ge "$STOP_DEADLINE_EPOCH" ]; then
    echo "X3 stop deadline exceeded" >&2
    return 1
  fi
}

acquire_stop_lock() {
  mkdir -p "$STATE_DIR/archs/X3"
  while ! mkdir "$LOCK_DIR" 2>/dev/null; do
    local holder
    holder="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
    if [ -n "$holder" ] && ! kill -0 "$holder" 2>/dev/null; then
      if pgrep -f 'scripts/x3-source.sh|scripts/x3-restore-cdc.sh' >/dev/null 2>&1; then
        check_stop_deadline || return 1
        sleep 2
        continue
      fi
      local stale_lock
      stale_lock="$LOCK_DIR.stale.$$"
      if mv "$LOCK_DIR" "$stale_lock" 2>/dev/null; then
        if mkdir "$LOCK_DIR" 2>/dev/null; then
          rm -rf "$stale_lock"
          break
        fi
        mv "$stale_lock" "$LOCK_DIR" 2>/dev/null || rm -rf "$stale_lock"
      fi
      continue
    fi
    check_stop_deadline || return 1
    sleep 2
  done
  printf '%s\n' "$$" >"$LOCK_DIR/pid"
  ps -o pgid= -p "$$" | tr -d ' ' >"$LOCK_DIR/pgid" 2>/dev/null || true
  STOP_LOCK_HELD=1
}

release_stop_lock() {
  if [ "$STOP_LOCK_HELD" = "1" ]; then
    rm -rf "$LOCK_DIR"
    STOP_LOCK_HELD=0
  fi
}

cleanup_lock() {
  release_stop_lock
}
on_int() {
  release_stop_lock
  exit 130
}
on_term() {
  release_stop_lock
  exit 143
}
trap cleanup_lock EXIT
trap on_int INT
trap on_term TERM

wait_task_not_running() {
  local variant="$1" status _ arn
  arn="$(task_arn_for "$variant")"
  for _ in $(seq 1 300); do
    check_stop_deadline || return 1
    status="$(task_status_for_arn "$arn")"
    case "$status" in
      ready|stopped|failed) return 0 ;;
    esac
    sleep 2
  done
  echo "task $variant did not stop; status=$status" >&2
  return 1
}

task_confirmed_stopped() {
  local variant="$1" status
  status="$(task_status_for "$variant")"
  case "$status" in
    ready|stopped|failed) return 0 ;;
  esac
  echo "task $variant is not stopped; status=$status" >&2
  return 1
}

wait_task_running() {
  local variant="$1" status _ arn
  arn="$(task_arn_for "$variant")"
  for _ in $(seq 1 300); do
    status="$(task_status_for_arn "$arn")"
    [ "$status" = "running" ] && return 0
    [ "$status" = "failed" ] && { echo "task $variant failed while starting" >&2; return 1; }
    sleep 2
  done
  echo "task $variant did not reach running; status=$status" >&2
  return 1
}

start_task() {
  local variant="${1:-$VARIANT}" arn status start_type
  arn="$(task_arn_for "$variant")"
  status="$(task_status_for_arn "$arn")"

  case "$status" in
    running|starting)
      return 0
      ;;
    ready)
      start_type="start-replication"
      ;;
    stopped|failed)
      start_type="resume-processing"
      ;;
    creating|modifying)
      wait_task_not_running "$variant" || return 1
      start_task "$variant" || return 1
      return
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

start_task_fresh() {
  local variant="${1:-$VARIANT}" arn status cdc_start_time
  arn="$(task_arn_for "$variant")"
  status="$(task_status_for_arn "$arn")"

  case "$status" in
    running|starting)
      return 0
      ;;
    creating|modifying)
      wait_task_not_running "$variant" || return 1
      start_task_fresh "$variant"
      return
      ;;
  esac

  cdc_start_time="$(date -u +%FT%TZ)"
  aws_dms start-replication-task \
    --replication-task-arn "$arn" \
    --start-replication-task-type start-replication \
    --cdc-start-time "$cdc_start_time" >/dev/null
}

task_metric_dimension() {
  local arn="$1"
  awk -F: '{print $NF}' <<<"$arn"
}

utc_minutes_ago() {
  local minutes="$1"
  date -u -v-"${minutes}"M +%FT%TZ 2>/dev/null || date -u -d "$minutes minutes ago" +%FT%TZ
}

wait_cdc_catchup() {
  local variant="$1" arn task_dim instance_id start_time end_time value deadline
  arn="$(task_arn_for "$variant")"
  task_dim="$(task_metric_dimension "$arn")"
  instance_id="$(jq -r '.replication_instance_id.value' "$OUTPUTS_JSON")"
  deadline=$(($(date +%s) + ${X3_CDC_CATCHUP_DEADLINE_SECONDS:-300}))
  while true; do
    end_time="$(date -u +%FT%TZ)"
    start_time="$(utc_minutes_ago 5)"
    value="$(
      aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" cloudwatch get-metric-statistics \
        --namespace AWS/DMS \
        --metric-name CDCLatencySource \
        --dimensions Name=ReplicationInstanceIdentifier,Value="$instance_id" Name=ReplicationTaskIdentifier,Value="$task_dim" \
        --start-time "$start_time" \
        --end-time "$end_time" \
        --period 60 \
        --statistics Maximum \
        --query 'Datapoints | sort_by(@,&Timestamp)[-1].Maximum' \
        --output text
    )"
    if [ "$value" != "None" ] && awk "BEGIN {exit !($value <= ${X3_CDC_CATCHUP_MAX_SECONDS:-10})}"; then
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "CDCLatencySource did not catch up for $variant; last=$value" >&2
      return 1
    fi
    sleep 10
  done
}

stop_task() {
  local variant="${1:-$VARIANT}" arn status
  arn="$(task_arn_for "$variant")"
  status="$(task_status_for_arn "$arn")"

  case "$status" in
    running|starting|modifying)
      aws_dms stop-replication-task --replication-task-arn "$arn" >/dev/null
      ;;
  esac
}

current_capture_polling_interval() {
  (
    cd "$REPO_ROOT"
    # shellcheck source=../../scripts/lib/env.sh
    . scripts/lib/env.sh
    # shellcheck source=../../scripts/lib/mssql.sh
    . scripts/lib/mssql.sh
    mssql_load_secrets
    sql_val sa master "SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID('bench_cdc') AND job_type = 'capture';"
  )
}

prepare_task() {
  local previous_polling_interval status
  status="$(task_status_for "$VARIANT")"
  if [ "$status" = "running" ] && [ -f "$SOURCE_STATE_JSON" ]; then
    return 0
  fi

  if [ "${X3_BUILD_SMOKE:-0}" != "1" ]; then
    if [ ! -f "$STATE_DIR/RUN_IN_PROGRESS" ] || ! grep -Eqi '(^|[^[:alnum:]])x3([^[:alnum:]]|$)' "$STATE_DIR/RUN_IN_PROGRESS"; then
      echo "refusing to prepare X3 outside an X3 run; set X3_BUILD_SMOKE=1 for build smoke" >&2
      return 1
    fi
  fi
  previous_polling_interval="$(current_capture_polling_interval)"
  if [ -z "$previous_polling_interval" ]; then
    echo "CDC capture job missing for bench_cdc" >&2
    return 1
  fi

  # Only one X3 task may run at a time.
  for other in lowlat batch; do
    [ "$other" = "$VARIANT" ] && continue
    stop_task "$other"
    wait_task_not_running "$other" || return 1
  done

  if ! (cd "$REPO_ROOT" && X3_ALLOW_SOURCE_ENABLE=1 scripts/x3-source.sh enable >/dev/null); then
    return 1
  fi
  if ! start_task_fresh "$VARIANT" || ! wait_task_running "$VARIANT" || ! wait_cdc_catchup "$VARIANT"; then
    stop_and_restore
    return 1
  fi
}

restore_capture() {
  local attempt
  for attempt in 1 2; do
    check_stop_deadline || return 1
    if [ "$attempt" -eq 1 ]; then
      if (cd "$REPO_ROOT" && X3_STOP_DEADLINE_EPOCH="$STOP_DEADLINE_EPOCH" scripts/x3-source.sh disable >/dev/null); then
        return 0
      fi
    elif (cd "$REPO_ROOT" && X3_STOP_DEADLINE_EPOCH="$STOP_DEADLINE_EPOCH" X3_NO_STALE_SHORTCUT=1 scripts/x3-source.sh disable >/dev/null); then
      return 0
    fi
    echo "restore attempt $attempt failed; retrying" >&2
    sleep 5
  done
  return 1
}

mark_stop_started() {
  mkdir -p "$(dirname "$LAST_STOP_JSON")"
  jq -n \
    --arg started_utc "$(date -u +%FT%TZ)" \
    --arg variant "$VARIANT" \
    '{started_utc:$started_utc, variant:$variant}' \
    >"$LAST_STOP_JSON"
}

stop_and_restore() {
  STOP_DEADLINE_EPOCH=$(($(date +%s) + STOP_DEADLINE_SECONDS))
  acquire_stop_lock || return 1
  for variant in lowlat batch; do
    stop_task "$variant" || return 1
  done
  for variant in lowlat batch; do
    wait_task_not_running "$variant" || return 1
  done
  local dirty_rc
  set +e
  (cd "$REPO_ROOT" && scripts/x3-source.sh is-dirty)
  dirty_rc=$?
  set -e
  if [ "$dirty_rc" -eq 0 ]; then
    # DMS can briefly report stopped before surfacing a running state again.
    # Take one final bounded stop/wait pass immediately before the restore gate.
    for variant in lowlat batch; do
      stop_task "$variant" || return 1
    done
    for variant in lowlat batch; do
      wait_task_not_running "$variant" || return 1
    done
    for variant in lowlat batch; do
      task_confirmed_stopped "$variant" || return 1
    done
    mark_stop_started || return 1
    restore_capture || return 1
    # DMS task state can lag the source teardown. Do not return success until
    # both tasks are still stopped after the restore completes.
    for variant in lowlat batch; do
      stop_task "$variant" || return 1
    done
    for variant in lowlat batch; do
      wait_task_not_running "$variant" || return 1
      task_confirmed_stopped "$variant" || return 1
    done
  elif [ "$dirty_rc" -eq 10 ]; then
    return 0
  else
    echo "failed to determine X3 source dirty state" >&2
    return "$dirty_rc"
  fi
}

pause_task() {
  stop_task "$VARIANT" || return 1
  wait_task_not_running "$VARIANT" || return 1
}

resume_task() {
  if [ ! -f "$SOURCE_STATE_JSON" ]; then
    echo "refusing to resume X3 without prepared source state" >&2
    return 1
  fi
  if [ "${X3_BUILD_SMOKE:-0}" != "1" ]; then
    if [ ! -f "$STATE_DIR/RUN_IN_PROGRESS" ] || ! grep -Eqi '(^|[^[:alnum:]])x3([^[:alnum:]]|$)' "$STATE_DIR/RUN_IN_PROGRESS"; then
      echo "refusing to resume X3 outside an X3 run; set X3_BUILD_SMOKE=1 for build smoke" >&2
      return 1
    fi
  fi
  start_task "$VARIANT" || return 1
  wait_task_running "$VARIANT" || return 1
}

status_json() {
  local instance_id tasks
  instance_id="$(jq -r '.replication_instance_id.value' "$OUTPUTS_JSON")"
  tasks="$(aws_dms describe-replication-tasks \
    --filters "Name=replication-instance-arn,Values=$(jq -r '.replication_instance_arn.value' "$OUTPUTS_JSON")" \
    --query 'ReplicationTasks[].{id:ReplicationTaskIdentifier,status:Status,stop_reason:StopReason,task_arn:ReplicationTaskArn}' \
    --output json)"

  jq -cn \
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
  prepare | start) prepare_task || { jq -cn --arg e "prepare failed" '{arch:"x3",error:$e}'; exit 1; } ;;
  pause) pause_task || { jq -cn --arg e "pause failed" '{arch:"x3",error:$e}'; exit 1; } ;;
  resume) resume_task || { jq -cn --arg e "resume failed" '{arch:"x3",error:$e}'; exit 1; } ;;
  stop) stop_and_restore || { jq -cn --arg e "stop/restore failed" '{arch:"x3",error:$e}'; exit 1; } ;;
  status) status_json || { jq -cn --arg e "status failed" '{arch:"x3",error:$e}'; exit 1; } ;;
  *) echo "usage: $0 {prepare|start|pause|resume|stop|status}" >&2; exit 2 ;;
esac
