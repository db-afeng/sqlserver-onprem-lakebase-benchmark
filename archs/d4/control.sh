#!/usr/bin/env bash
# D4 apply engine: Databricks jobs compute running a Spark Structured Streaming
# micro-batch job. The harness owns shared capture startup; D4 only checks it.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUT="$STATE_DIR/outputs/arch-d4.json"
CAPTURE_OUT="$STATE_DIR/outputs/capture-msk.json"
LB_OUT="$STATE_DIR/outputs/lakebase-d4.json"
ACCESS_OUT="$STATE_DIR/outputs/spark-msk-access.json"
CAPTURE_CONTROL="${CAPTURE_CONTROL:-$STATE_DIR/archs/CAPTURE-MSK/control.sh}"
DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
DBX=(--profile "$DBX_PROFILE")
WORKSPACE_DIR="${D4_WORKSPACE_DIR:-/Shared/sqllb-bench/d4}"
HEARTBEAT_DBFS="dbfs:/Volumes/lakebase_sqlserver_catalog/sqllb_d4/checkpoints/status/heartbeat.json"
LAST_BATCH_DBFS="dbfs:/Volumes/lakebase_sqlserver_catalog/sqllb_d4/checkpoints/status/last_batch.json"
PAUSE_DBFS="dbfs:/Volumes/lakebase_sqlserver_catalog/sqllb_d4/checkpoints/control/pause"
START_TIMEOUT_S="${START_TIMEOUT_S:-1500}"
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-840}"
CAPTURE_WAIT_S="${D4_CAPTURE_WAIT_S:-120}"
SPARK_VERSION="${D4_SPARK_VERSION:-18.x-scala2.13}"
DRIVER_NODE_TYPE="${D4_DRIVER_NODE_TYPE:-m6i.xlarge}"
WORKER_NODE_TYPE="${D4_WORKER_NODE_TYPE:-c6i.xlarge}"
NUM_WORKERS="${D4_NUM_WORKERS:-1}"
# Jobs Compute (classic) list price and on-demand EC2, us-west-2 (see runbook "Cost"): 0.2 USD/DBU x
# (m6i.xlarge 0.69 + c6i.xlarge 0.61 DBU/h) + EC2 (0.192 + 0.170 USD/h). Estimate; billing tables replace it.
RUNNING_USD_H="${D4_RUNNING_USD_H:-0.622}"
PG_IDLE_CLOSE_S="${D4_PG_IDLE_CLOSE_S:-45}"
CLUSTER_LOG_DESTINATION="${D4_CLUSTER_LOG_DESTINATION:-/Volumes/lakebase_sqlserver_catalog/sqllb_d4/cluster_logs}"
FALLBACK_CLUSTER_LOG_DESTINATION="${D4_FALLBACK_CLUSTER_LOG_DESTINATION:-dbfs:/cluster-logs/sqllb-d4}"

log() { printf '%s d4 control: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() { log "$*"; exit 1; }
json_file() { local d; d="$(umask 077 && mktemp -d)"; cat >"$d/in.json"; echo "$d/in.json"; }
now_ms() { python3 - <<'PY'
import time
print(int(time.time() * 1000))
PY
}

driver_extra_java_options() {
  python3 - <<'PY'
import os
import shlex
import sys

required = [
    "-XX:ReservedCodeCacheSize=512m",
    "-XX:+UseCodeCacheFlushing",
    "-XX:-UseParallelGC",
    "-XX:+UseG1GC",
    "-XX:+ExplicitGCInvokesConcurrent",
]
raw = os.environ.get("D4_DRIVER_JAVA_OPTS") or os.environ.get("D4_DRIVER_EXTRA_JAVA_OPTIONS", "")
try:
    parsed = shlex.split(raw)
except ValueError as exc:
    print(f"WARNING: could not parse D4 driver Java opts ({exc}); using required D4 flags only", file=sys.stderr)
    parsed = []

tokens = [token for token in parsed if token not in required]
print(shlex.join(tokens + required))
PY
}

validate_driver_java_options() {
  python3 - <<'PY'
import os
import shlex
import sys

raw = os.environ.get("D4_DRIVER_JAVA_OPTS") or os.environ.get("D4_DRIVER_EXTRA_JAVA_OPTIONS", "")
try:
    parsed = shlex.split(raw)
except ValueError:
    sys.exit(0)

unsupported_collectors = sorted(
    token
    for token in parsed
    if token.startswith("-XX:+Use")
    and token.endswith("GC")
    and token not in {"-XX:+UseG1GC", "-XX:+UseCodeCacheFlushing"}
)
if unsupported_collectors:
    raise SystemExit(
        "unsupported D4 driver garbage collector option(s): "
        + " ".join(unsupported_collectors)
        + "; D4 requires G1 via -XX:-UseParallelGC -XX:+UseG1GC"
    )
PY
}

wait_for_access() {
  [ -s "$ACCESS_OUT" ] || die "missing $ACCESS_OUT; D3/shared Spark MSK access must exist before D4 starts"
}

record() {
  local run="${1:-}" cluster="${2:-}" cold="${3:-}" trigger="${4:-}" status="${5:-apply_stopped}" existing_cold existing_logs record_logs driver_opts
  existing_cold="$( [ -f "$OUT" ] && jq -r '.last_cluster_cold_start_s.value // empty' "$OUT" 2>/dev/null || true )"
  existing_logs="$( [ -f "$OUT" ] && jq -r '.cluster.value.cluster_log_destination // empty' "$OUT" 2>/dev/null || true )"
  [ -n "$cold" ] || cold="$existing_cold"
  record_logs="$CLUSTER_LOG_DESTINATION"
  if [ "$status" != starting ] && [ -n "$existing_logs" ]; then
    record_logs="$existing_logs"
  fi
  driver_opts="$(driver_extra_java_options)"
  mkdir -p "$(dirname "$OUT")"
  jq -n --arg run "$run" --arg cluster "$cluster" --arg cold "$cold" --arg trigger "$trigger" \
    --arg status "$status" --arg sv "$SPARK_VERSION" --arg driver "$DRIVER_NODE_TYPE" --arg worker "$WORKER_NODE_TYPE" \
    --argjson workers "$NUM_WORKERS" --arg ts "$(date -u +%FT%TZ)" --arg usd "$RUNNING_USD_H" \
    --arg driver_opts "$driver_opts" --arg logs "$record_logs" '{
      run_id: {sensitive: false, type: "string", value: (if $run == "" then null else $run end)},
      cluster_id: {sensitive: false, type: "string", value: (if $cluster == "" then null else $cluster end)},
      apply_status: {sensitive: false, type: "string", value: $status},
      trigger: {sensitive: false, type: "string", value: (if $trigger == "" then null else $trigger end)},
      cluster: {sensitive: false, type: "object", value: {compute: "jobs compute", spark_version: $sv, driver_node_type: $driver, worker_node_type: $worker, num_workers: $workers, driver_extra_java_options: $driver_opts, cluster_log_destination: $logs}},
      last_cluster_cold_start_s: {sensitive: false, type: "number", value: (if $cold == "" then null else ($cold | tonumber) end)},
      running_usd_h_estimate: {sensitive: false, type: "number", value: ($usd | tonumber)},
      recorded_utc: {sensitive: false, type: "string", value: $ts}
    }' >"$OUT"
}

active_run_id() {
  [ -f "$OUT" ] && jq -r '.run_id.value // empty' "$OUT" 2>/dev/null || true
}

run_json() {
  local run="$1" attempt
  [ -n "$run" ] || return 1
  for attempt in 1 2 3; do
    databricks jobs get-run "$run" "${DBX[@]}" -o json 2>/dev/null && return 0
    sleep 2
  done
  return 1
}

run_state() {
  local run="$1" j
  j="$(run_json "$run")" || return 1
  jq -r '.state.life_cycle_state // .status.state // empty' <<<"$j"
}

run_cluster_id() {
  local run="$1" j
  j="$(run_json "$run")" || return 0
  jq -r '.cluster_instance.cluster_id // .tasks[0].cluster_instance.cluster_id // empty' <<<"$j"
}

run_trigger() {
  local run="$1" j
  j="$(run_json "$run")" || return 0
  jq -r '.tasks[0].spark_python_task.parameters[1] // empty' <<<"$j"
}

json_from_dbfs() {
  local path="$1" raw
  raw="$(databricks fs cat "$path" "${DBX[@]}" 2>/dev/null || true)"
  if [ -z "$raw" ]; then
    echo '{}'
  elif jq -e . >/dev/null 2>&1 <<<"$raw"; then
    jq -c . <<<"$raw"
  else
    echo '{}'
  fi
}

heartbeat_json() { json_from_dbfs "$HEARTBEAT_DBFS"; }
last_batch_json() { json_from_dbfs "$LAST_BATCH_DBFS"; }

heartbeat_fresh() {
  local started_ms="$1" max_age_ms="${2:-30000}" st hb active warm now
  st="$(heartbeat_json)"
  hb="$(jq -r '.heartbeat_epoch_ms // 0' <<<"$st")"
  active="$(jq -r '.isActive // false' <<<"$st")"
  warm="$(jq -r '.warm // false' <<<"$st")"
  now="$(now_ms)"
  [ "$active" = true ] && [ "$warm" = true ] && [ "$hb" -ge "$started_ms" ] && [ $((now - hb)) -le "$max_age_ms" ]
}

heartbeat_paused() {
  local st hb active paused now
  st="$(heartbeat_json)"
  hb="$(jq -r '.heartbeat_epoch_ms // 0' <<<"$st")"
  active="$(jq -r '.isActive // false' <<<"$st")"
  paused="$(jq -r '.paused // false' <<<"$st")"
  now="$(now_ms)"
  [ "$active" = false ] && [ "$paused" = true ] && [ $((now - hb)) -le 30000 ]
}

upload_code() {
  databricks workspace mkdirs "$WORKSPACE_DIR" "${DBX[@]}" >/dev/null
  databricks workspace delete "$WORKSPACE_DIR/d4_logic.py" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks workspace delete "$WORKSPACE_DIR/pg_connection.py" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks workspace delete "$WORKSPACE_DIR/streaming_job.py" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks workspace import "$WORKSPACE_DIR/d4_logic.py" --file "$HERE/d4_logic.py" --format RAW --overwrite "${DBX[@]}" >/dev/null
  databricks workspace import "$WORKSPACE_DIR/pg_connection.py" --file "$HERE/pg_connection.py" --format RAW --overwrite "${DBX[@]}" >/dev/null
  databricks workspace import "$WORKSPACE_DIR/streaming_job.py" --file "$HERE/streaming_job.py" --format RAW --overwrite "${DBX[@]}" >/dev/null
}

ensure_cluster_log_destination() {
  case "$CLUSTER_LOG_DESTINATION" in
    /Volumes/lakebase_sqlserver_catalog/sqllb_d4/cluster_logs)
      if databricks volumes read lakebase_sqlserver_catalog.sqllb_d4.cluster_logs "${DBX[@]}" >/dev/null 2>&1; then
        return 0
      fi
      if databricks volumes create lakebase_sqlserver_catalog sqllb_d4 cluster_logs MANAGED \
          --comment "D4 job cluster logs for sqllb-bench" "${DBX[@]}" >/dev/null 2>&1; then
        return 0
      fi
      log "warning: UC volume cluster log destination is unavailable; falling back to $FALLBACK_CLUSTER_LOG_DESTINATION"
      CLUSTER_LOG_DESTINATION="$FALLBACK_CLUSTER_LOG_DESTINATION"
      databricks fs mkdir "$CLUSTER_LOG_DESTINATION" "${DBX[@]}" >/dev/null 2>&1 || true
      ;;
    /Volumes/*)
      databricks fs mkdir "dbfs:$CLUSTER_LOG_DESTINATION" "${DBX[@]}" >/dev/null 2>&1 || true
      ;;
    dbfs:*)
      databricks fs mkdir "$CLUSTER_LOG_DESTINATION" "${DBX[@]}" >/dev/null 2>&1 || true
      ;;
  esac
}

cluster_log_conf_json() {
  case "$CLUSTER_LOG_DESTINATION" in
    /Volumes/*)
      jq -nc --arg dest "$CLUSTER_LOG_DESTINATION" '{volumes: {destination: $dest}}'
      ;;
    dbfs:*)
      jq -nc --arg dest "$CLUSTER_LOG_DESTINATION" '{dbfs: {destination: $dest}}'
      ;;
    *)
      die "unsupported D4 cluster log destination: $CLUSTER_LOG_DESTINATION"
      ;;
  esac
}

ensure_capture() {
  local deadline status
  [ -x "$CAPTURE_CONTROL" ] || die "missing $CAPTURE_CONTROL"
  deadline=$(($(date +%s) + CAPTURE_WAIT_S))
  while :; do
    if status="$($CAPTURE_CONTROL status 2>/dev/null)" && jq -e '.state == "running"' >/dev/null 2>&1 <<<"$status"; then
      return 0
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "CAPTURE-MSK is not running; start it through the harness or $CAPTURE_CONTROL start before D4"
    sleep 5
  done
}

submit_stream() {
  local trigger="$1" capture bootstrap topics access arn payload file run driver_opts log_conf
  capture="$(cat "$CAPTURE_OUT")"
  bootstrap="$(jq -r '.bootstrap_brokers_iam.value' <<<"$capture")"
  topics="$(jq -r '[.topics.value.probe.name, .topics.value.orders.name] | join(",")' <<<"$capture")"
  access="$(cat "$ACCESS_OUT")"
  arn="$(jq -r '.instance_profile_arn.value // .instance_profile_arn // .databricks_instance_profile_arn.value // .databricks_instance_profile_arn' <<<"$access")"
  [ -n "$arn" ] && [ "$arn" != null ] || die "missing instance profile ARN in $ACCESS_OUT"
  validate_driver_java_options
  driver_opts="$(driver_extra_java_options)"
  log_conf="$(cluster_log_conf_json)"
  payload="$(jq -nc --arg sv "$SPARK_VERSION" --arg driver "$DRIVER_NODE_TYPE" --arg worker "$WORKER_NODE_TYPE" \
    --argjson workers "$NUM_WORKERS" --arg arn "$arn" --arg py "$WORKSPACE_DIR/streaming_job.py" --arg trig "$trigger" \
    --arg boot "$bootstrap" --arg topics "$topics" --arg driver_opts "$driver_opts" --arg idle_close "$PG_IDLE_CLOSE_S" \
    --argjson log_conf "$log_conf" '{
      run_name: "sqllb-d4-stream",
      tasks: [{
        task_key: "stream",
        new_cluster: {
          spark_version: $sv, node_type_id: $worker, driver_node_type_id: $driver, num_workers: $workers,
          data_security_mode: "SINGLE_USER", enable_elastic_disk: true,
          aws_attributes: {availability: "ON_DEMAND", instance_profile_arn: $arn},
          custom_tags: {project: "sqllb-bench", architecture: "d4"},
          cluster_log_conf: $log_conf,
          spark_conf: {
            "spark.databricks.delta.schema.autoMerge.enabled": "true",
            "spark.databricks.delta.autoCompact.enabled": "false",
            "spark.databricks.delta.optimizeWrite.enabled": "false",
            "spark.driver.extraJavaOptions": $driver_opts
          },
          spark_env_vars: {"D4_PG_IDLE_CLOSE_S": $idle_close}
        },
        spark_python_task: {python_file: $py, source: "WORKSPACE", parameters: ["--trigger", $trig, "--bootstrap", $boot, "--topics", $topics, "--max-query-restarts", "3"]},
        timeout_seconds: 86400,
        libraries: [{pypi: {package: "psycopg[binary]==3.2.13"}}]
      }]
    }')"
  file="$(json_file <<<"$payload")"
  run="$(databricks jobs submit "${DBX[@]}" --no-wait --json @"$file" -o json | jq -r '.run_id')"
  rm -rf "$(dirname "$file")"
  [ -n "$run" ] && [ "$run" != null ] || die "databricks jobs submit did not return a run_id"
  printf '%s' "$run"
}

wait_heartbeat() {
  local run="$1" started_ms="$2" deadline state hb cluster trigger
  deadline=$(($(date +%s) + START_TIMEOUT_S))
  while :; do
    state="$(run_state "$run" || echo GET_RUN_FAILED)"
    case "$state" in
      TERMINATED|SKIPPED|INTERNAL_ERROR)
        die "stream run $run ended before heartbeat (state=$state)" ;;
      GET_RUN_FAILED)
        log "warning: get-run failed for $run; keeping run id and retrying" ;;
    esac
    if heartbeat_fresh "$started_ms"; then
      cluster="$(run_cluster_id "$run")"
      trigger="$(run_trigger "$run")"
      [ -n "$trigger" ] || trigger="${D4_TRIGGER:-1 second}"
      record "$run" "$cluster" "" "$trigger" running
      log "stream heartbeat active for run $run"
      return 0
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for active stream heartbeat for run $run"
    sleep 5
  done
}

start_apply() {
  local current state started_ms started_s run trigger cluster current_trigger cold_s
  [ -f "$CAPTURE_OUT" ] || die "missing $CAPTURE_OUT"
  [ -f "$LB_OUT" ] || die "missing $LB_OUT (run archs/d4/lakebase.sh setup)"
  wait_for_access
  pause_file_rm
  trigger="${D4_TRIGGER:-1 second}"
  current="$(active_run_id)"
  if [ -n "$current" ]; then
    current_trigger="$( [ -f "$OUT" ] && jq -r '.trigger.value // empty' "$OUT" 2>/dev/null || true )"
    state="$(run_state "$current" || true)"
    case "$state" in
      RUNNING|PENDING|QUEUED)
        if [ -n "$current_trigger" ] && [ "$current_trigger" != "$trigger" ]; then
          log "recorded trigger $current_trigger differs from requested $trigger; restarting stream"
          stop_apply
        fi
        ;;
    esac
    if [ "$(active_run_id)" != "$current" ]; then
      state=""
    fi
    case "$state" in
      RUNNING)
        if heartbeat_fresh 0; then
          log "stream already running as run $current; no-op start"
          return 0
        fi
        if [ "$(active_run_id)" = "$current" ]; then
          log "run $current is RUNNING without fresh warm heartbeat; waiting instead of submitting a second run"
          wait_heartbeat "$current" "$(now_ms)"
          return 0
        fi
        ;;
      PENDING|QUEUED)
        log "run $current is $state; waiting instead of submitting a second run"
        wait_heartbeat "$current" "$(now_ms)"
        return 0
        ;;
    esac
  fi
  ensure_capture
  upload_code
  ensure_cluster_log_destination
  started_ms="$(now_ms)"
  started_s="$(date +%s)"
  run="$(submit_stream "$trigger")"
  record "$run" "" "" "$trigger" starting
  wait_heartbeat "$run" "$started_ms"
  cluster="$(run_cluster_id "$run")"
  cold_s=$(($(date +%s) - started_s))
  record "$run" "$cluster" "$cold_s" "$trigger" running
  log "stream running as run $run (trigger=$trigger)"
}

pause_file_put() {
  local d
  d="$(umask 077 && mktemp -d)"
  printf 'pause %s\n' "$(date -u +%FT%TZ)" >"$d/pause"
  databricks fs cp "$d/pause" "$PAUSE_DBFS" --overwrite "${DBX[@]}" >/dev/null
  rm -rf "$d"
}

pause_file_rm() {
  databricks fs rm "$PAUSE_DBFS" "${DBX[@]}" >/dev/null 2>&1 || true
}

outage_start_apply() {
  local run deadline
  run="$(active_run_id)"
  [ -n "$run" ] || return 0
  pause_file_put
  deadline=$(($(date +%s) + STOP_TIMEOUT_S))
  while :; do
    if heartbeat_paused; then
      log "stream paused for outage; run $run remains active"
      return 0
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for stream pause heartbeat"
    sleep 5
  done
}

outage_end_apply() {
  local run started
  run="$(active_run_id)"
  [ -n "$run" ] || die "no active D4 run id for outage-end"
  started="$(now_ms)"
  pause_file_rm
  wait_heartbeat "$run" "$started"
}

stop_apply() {
  local run deadline state cluster trigger
  pause_file_rm
  run="$(active_run_id)"
  trigger="$( [ -f "$OUT" ] && jq -r '.trigger.value // empty' "$OUT" 2>/dev/null || true )"
  if [ -n "$run" ]; then
    state="$(run_state "$run" || echo GET_RUN_FAILED)"
    if [ "$state" = GET_RUN_FAILED ]; then
      log "warning: get-run failed for $run while stopping; preserving run id to avoid orphaning"
      record "$run" "" "" "$trigger" apply_stopped
      return 1
    fi
    case "$state" in
      RUNNING|PENDING|QUEUED|BLOCKED|TERMINATING|WAITING_FOR_RETRY)
        log "cancelling stream run $run"
        databricks jobs cancel-run "$run" "${DBX[@]}" --no-wait >/dev/null || true
        deadline=$(($(date +%s) + STOP_TIMEOUT_S))
        while :; do
          state="$(run_state "$run" || echo GET_RUN_FAILED)"
          case "$state" in TERMINATED|SKIPPED|INTERNAL_ERROR) break ;; GET_RUN_FAILED) log "warning: get-run failed for $run while stopping" ;; esac
          [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for run $run to stop (state=$state)"
          sleep 5
        done
        ;;
    esac
    cluster="$(run_cluster_id "$run")"
    record "" "$cluster" "" "$trigger" apply_stopped
  else
    record "" "" "" "$trigger" apply_stopped
  fi
}

status() {
  local run state apply cluster st lb=unknown running=0 rc=3 trigger
  run="$(active_run_id)"
  trigger="$( [ -f "$OUT" ] && jq -r '.trigger.value // empty' "$OUT" 2>/dev/null || true )"
  state="$(run_state "$run" 2>/dev/null || true)"
  cluster="$(run_cluster_id "$run" 2>/dev/null || true)"
  st="$(heartbeat_json)"
  last="$(last_batch_json)"
  [ -f "$LB_OUT" ] && lb="$(databricks postgres get-endpoint "projects/sqllb-d4/branches/production/endpoints/primary" "${DBX[@]}" -o json 2>/dev/null | jq -r '.status.current_state // "unknown"' || echo unknown)"
  if heartbeat_paused; then
    apply=apply_stopped; running="$RUNNING_USD_H"; rc=3
  elif [ "$state" = PENDING ] || [ "$state" = QUEUED ]; then
    apply=starting; running="$RUNNING_USD_H"; rc=1
  elif [ "$state" = RUNNING ] && heartbeat_fresh 0; then
    if jq -e '.apply_retry.in_retry == true' >/dev/null 2>&1 <<<"$st"; then
      apply=apply_retrying
    else
      apply=running
    fi
    running="$RUNNING_USD_H"; rc=0
  elif [ "$state" = RUNNING ]; then
    apply=starting; running="$RUNNING_USD_H"; rc=1
  elif [ -n "$run" ]; then
    apply=apply_stopped; rc=3
  else
    apply=stopped; rc=3
  fi
  jq -nc --arg apply "$apply" --arg run "$run" --arg rstate "$state" --arg cluster "$cluster" --arg lb "$lb" --arg trigger "$trigger" \
    --argjson st "$st" --argjson last "$last" --argjson usd "$running" '{arch: "D4", component: "Spark Structured Streaming foreachBatch", state: $apply,
      run_id: (if $run == "" then null else $run end), run_state: (if $rstate == "" then null else $rstate end),
      cluster_id: (if $cluster == "" then null else $cluster end), trigger: (if $trigger == "" then null else $trigger end),
      heartbeat: $st, last_batch: $last, lakebase_state: $lb, running_usd_h_estimate: $usd, bills_while_stopped_usd_h: 0,
      note: "D4 uses jobs compute; stop cancels the run and its job cluster terminates"}'
  return "$rc"
}

case "${1:-}" in
  start) start_apply ;;
  stop) stop_apply ;;
  outage-start) outage_start_apply ;;
  outage-end) outage_end_apply ;;
  status) status ;;
  *) echo "usage: $0 {start|stop|outage-start|outage-end|status}" >&2; exit 64 ;;
esac
