#!/usr/bin/env bash
# D4 apply engine: Databricks classic dedicated DBR 18 cluster running a Spark
# Structured Streaming micro-batch job. stop terminates the stream and cluster;
# outage-start/outage-end only stop/start the stream and keep the cluster.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

ARCH=d4
STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUT="$STATE_DIR/outputs/arch-d4.json"
CAPTURE_OUT="$STATE_DIR/outputs/capture-msk.json"
LB_OUT="$STATE_DIR/outputs/lakebase-d4.json"
ACCESS_OUT="$STATE_DIR/outputs/spark-msk-access.json"
CAPTURE_CONTROL="${CAPTURE_CONTROL:-$STATE_DIR/archs/CAPTURE-MSK/control.sh}"
DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
DBX=(--profile "$DBX_PROFILE")
CLUSTER_NAME="${D4_CLUSTER_NAME:-sqllb-bench-d4-microbatch}"
WORKSPACE_DIR="${D4_WORKSPACE_DIR:-/Shared/sqllb-bench/d4}"
STATUS_DBFS="dbfs:/Volumes/lakebase_sqlserver_catalog/sqllb_d4/checkpoints/status/status.json"
START_TIMEOUT_S="${START_TIMEOUT_S:-1800}"
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-900}"
NODE_TYPE="${D4_NODE_TYPE:-i3.xlarge}"
SPARK_VERSION="${D4_SPARK_VERSION:-18.x-scala2.13}"
RUNNING_USD_H="${D4_RUNNING_USD_H:-1.12}"

log() { printf '%s d4 control: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() { log "$*"; exit 1; }
json_file() { local d; d="$(umask 077 && mktemp -d)"; cat >"$d/in.json"; echo "$d/in.json"; }

wait_for_access() {
  local deadline
  deadline=$(($(date +%s) + 14400))
  while [ ! -s "$ACCESS_OUT" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || die "timed out waiting for $ACCESS_OUT"
    log "waiting for D3-created Spark MSK access output: $ACCESS_OUT"
    sleep 300
  done
}

cluster_id_from_output() {
  [ -f "$OUT" ] && jq -r '.cluster_id.value // empty' "$OUT" 2>/dev/null || true
}

cluster_id_by_name() {
  databricks clusters list "${DBX[@]}" -o json \
    | jq -r --arg n "$CLUSTER_NAME" '.[] | select(.cluster_name == $n) | .cluster_id' | tail -n 1
}

cluster_id() {
  local id
  id="$(cluster_id_from_output)"
  if [ -n "$id" ] && databricks clusters get "$id" "${DBX[@]}" -o json >/dev/null 2>&1; then
    printf '%s' "$id"; return
  fi
  cluster_id_by_name
}

record() {
  local id="$1" run="${2:-}" cold="${3:-}"
  mkdir -p "$(dirname "$OUT")"
  jq -n --arg id "$id" --arg run "$run" --arg cold "$cold" --arg node "$NODE_TYPE" --arg sv "$SPARK_VERSION" \
    --arg ts "$(date -u +%FT%TZ)" --arg usd "$RUNNING_USD_H" '{
      cluster_id: {sensitive: false, type: "string", value: $id},
      run_id: {sensitive: false, type: "string", value: (if $run == "" then null else $run end)},
      cluster_name: {sensitive: false, type: "string", value: "sqllb-bench-d4-microbatch"},
      spark_version: {sensitive: false, type: "string", value: $sv},
      node_type: {sensitive: false, type: "string", value: $node},
      last_cluster_cold_start_s: {sensitive: false, type: "number", value: (if $cold == "" then null else ($cold | tonumber) end)},
      running_usd_h_estimate: {sensitive: false, type: "number", value: ($usd | tonumber)},
      recorded_utc: {sensitive: false, type: "string", value: $ts}
    }' >"$OUT"
}

create_cluster() {
  local access arn user spec id file
  wait_for_access
  access="$(cat "$ACCESS_OUT")"
  arn="$(jq -r '.instance_profile_arn.value // .instance_profile_arn // .databricks_instance_profile_arn.value // .databricks_instance_profile_arn' <<<"$access")"
  [ -n "$arn" ] && [ "$arn" != null ] || die "missing instance profile ARN in $ACCESS_OUT"
  user="$(databricks current-user me "${DBX[@]}" -o json | jq -r .userName)"
  spec="$(jq -nc --arg n "$CLUSTER_NAME" --arg sv "$SPARK_VERSION" --arg nt "$NODE_TYPE" --arg arn "$arn" --arg user "$user" '{
    cluster_name: $n,
    spark_version: $sv,
    node_type_id: $nt,
    driver_node_type_id: $nt,
    num_workers: 1,
    autotermination_minutes: 0,
    data_security_mode: "SINGLE_USER",
    single_user_name: $user,
    aws_attributes: {availability: "ON_DEMAND", instance_profile_arn: $arn},
    custom_tags: {project: "sqllb-bench", architecture: "d4"},
    spark_conf: {"spark.databricks.delta.schema.autoMerge.enabled": "true"}
  }')"
  file="$(json_file <<<"$spec")"
  id="$(databricks clusters create "${DBX[@]}" --json @"$file" -o json | jq -r '.cluster_id')"
  rm -rf "$(dirname "$file")"
  record "$id"
  printf '%s' "$id"
}

ensure_cluster() {
  local id
  id="$(cluster_id)"
  [ -n "$id" ] || id="$(create_cluster)"
  printf '%s' "$id"
}

start_cluster() {
  local id="$1" state t0 deadline
  state="$(databricks clusters get "$id" "${DBX[@]}" -o json | jq -r .state)"
  if [ "$state" = TERMINATED ]; then
    log "starting cluster $id"
    t0=$(date +%s)
    databricks clusters start "$id" "${DBX[@]}" >/dev/null
  else
    t0=$(date +%s)
  fi
  deadline=$((t0 + START_TIMEOUT_S))
  while :; do
    state="$(databricks clusters get "$id" "${DBX[@]}" -o json | jq -r .state)"
    [ "$state" = RUNNING ] && break
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for cluster $id to run (state=$state)"
    sleep 10
  done
  echo "$(($(date +%s) - t0))"
}

upload_code() {
  databricks workspace mkdirs "$WORKSPACE_DIR" "${DBX[@]}" >/dev/null
  databricks workspace delete "$WORKSPACE_DIR/d4_logic.py" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks workspace delete "$WORKSPACE_DIR/streaming_job.py" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks workspace import "$WORKSPACE_DIR/d4_logic.py" --file "$HERE/d4_logic.py" --format RAW --overwrite "${DBX[@]}" >/dev/null
  databricks workspace import "$WORKSPACE_DIR/streaming_job.py" --file "$HERE/streaming_job.py" --format RAW --overwrite "${DBX[@]}" >/dev/null
}

active_run_id() {
  [ -f "$OUT" ] && jq -r '.run_id.value // empty' "$OUT" 2>/dev/null || true
}

run_state() {
  local run="$1"
  [ -n "$run" ] || return 1
  databricks jobs get-run "$run" "${DBX[@]}" -o json 2>/dev/null | jq -r '.state.life_cycle_state // empty'
}

submit_stream() {
  local id="$1" trigger="$2" capture topics bootstrap payload file run
  capture="$(cat "$CAPTURE_OUT")"
  bootstrap="$(jq -r '.bootstrap_brokers_iam.value' <<<"$capture")"
  topics="$(jq -r '[.topics.value.probe.name, .topics.value.orders.name] | join(",")' <<<"$capture")"
  payload="$(jq -nc --arg cid "$id" --arg py "$WORKSPACE_DIR/streaming_job.py" --arg trig "$trigger" \
    --arg boot "$bootstrap" --arg topics "$topics" '{
      run_name: "sqllb-d4-stream",
      tasks: [{
        task_key: "stream",
        existing_cluster_id: $cid,
        spark_python_task: {
          python_file: $py,
          source: "WORKSPACE",
          parameters: ["--trigger", $trig, "--bootstrap", $boot, "--topics", $topics]
        },
        libraries: [{pypi: {package: "psycopg[binary]==3.2.13"}}]
      }]
    }')"
  file="$(json_file <<<"$payload")"
  run="$(databricks jobs submit "${DBX[@]}" --no-wait --json @"$file" -o json | jq -r '.run_id')"
  rm -rf "$(dirname "$file")"
  printf '%s' "$run"
}

wait_first_batch() {
  local started_ms="$1" deadline status updated
  deadline=$(($(date +%s) + START_TIMEOUT_S))
  while :; do
    status="$(databricks fs cat "$STATUS_DBFS" "${DBX[@]}" 2>/dev/null || true)"
    updated="$(jq -r '.updated_epoch_ms // 0' <<<"${status:-{}}" 2>/dev/null | awk 'NF {v=$0} END {print v+0}')"
    if [ "$updated" -ge "$started_ms" ]; then
      log "first micro-batch completed: $(jq -c '{batch_id, raw_rows, deduped_rows, counts}' <<<"$status")"
      return 0
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for first micro-batch status"
    sleep 5
  done
}

ensure_capture() {
  [ -x "$CAPTURE_CONTROL" ] || die "missing $CAPTURE_CONTROL"
  if "$CAPTURE_CONTROL" status >/dev/null 2>&1; then
    return 0
  fi
  log "shared capture is not running; starting it"
  "$CAPTURE_CONTROL" start
}

start_apply() {
  local id cold trigger run started_ms
  [ -f "$CAPTURE_OUT" ] || die "missing $CAPTURE_OUT"
  [ -f "$LB_OUT" ] || die "missing $LB_OUT (run archs/d4/lakebase.sh setup)"
  wait_for_access
  id="$(ensure_cluster)"
  cold="$(start_cluster "$id")"
  ensure_capture
  upload_code
  trigger="${D4_TRIGGER:-1 second}"
  started_ms="$(($(date +%s) * 1000))"
  run="$(submit_stream "$id" "$trigger")"
  record "$id" "$run" "$cold"
  wait_first_batch "$started_ms"
  log "stream running as run $run (trigger=$trigger, cluster_cold_start_s=$cold)"
}

stop_apply() {
  local run deadline state
  run="$(active_run_id)"
  if [ -n "$run" ]; then
    state="$(run_state "$run" || true)"
    case "$state" in
      RUNNING|PENDING|BLOCKED|TERMINATING)
        log "cancelling stream run $run"
        databricks jobs cancel-run "$run" "${DBX[@]}" >/dev/null || true
        deadline=$(($(date +%s) + STOP_TIMEOUT_S))
        while :; do
          state="$(run_state "$run" || true)"
          case "$state" in TERMINATED|SKIPPED|INTERNAL_ERROR|"") break ;; esac
          [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for run $run to stop (state=$state)"
          sleep 5
        done
        ;;
    esac
  fi
  if [ -f "$OUT" ]; then
    jq '.run_id.value = null' "$OUT" >"$OUT.tmp" && mv "$OUT.tmp" "$OUT"
  fi
}

terminate_cluster() {
  local id state deadline
  id="$(cluster_id)"
  [ -n "$id" ] || return 0
  state="$(databricks clusters get "$id" "${DBX[@]}" -o json | jq -r .state)"
  if [ "$state" != TERMINATED ]; then
    log "terminating cluster $id"
    databricks clusters delete "$id" "${DBX[@]}" >/dev/null || true
  fi
  deadline=$(($(date +%s) + STOP_TIMEOUT_S))
  while :; do
    state="$(databricks clusters get "$id" "${DBX[@]}" -o json | jq -r .state)"
    [ "$state" = TERMINATED ] && break
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for cluster $id to terminate (state=$state)"
    sleep 10
  done
}

status() {
  local id run cstate rstate status_json state lb=unknown rc=1 running
  id="$(cluster_id)"
  run="$(active_run_id)"
  cstate=missing
  [ -n "$id" ] && cstate="$(databricks clusters get "$id" "${DBX[@]}" -o json 2>/dev/null | jq -r '.state // "missing"' || echo missing)"
  rstate="$(run_state "$run" 2>/dev/null || true)"
  status_json="$(databricks fs cat "$STATUS_DBFS" "${DBX[@]}" 2>/dev/null || echo '{}')"
  if [ -f "$LB_OUT" ]; then
    lb="$(databricks postgres get-endpoint "projects/sqllb-d4/branches/production/endpoints/primary" "${DBX[@]}" -o json 2>/dev/null | jq -r '.status.current_state // "unknown"' || echo unknown)"
  fi
  if jq -e . >/dev/null 2>&1 <<<"${status_json:-{}}"; then
    status_json="$(jq -c . <<<"$status_json")"
  else
    status_json='{}'
  fi
  if [ "$cstate" = TERMINATED ] || [ "$cstate" = missing ]; then
    state=stopped; rc=3; running=0
  elif [ "$rstate" = RUNNING ]; then
    state=running; rc=0; running="$RUNNING_USD_H"
  else
    state=starting; rc=1; running="$RUNNING_USD_H"
  fi
  jq -nc --arg state "$state" --arg id "$id" --arg c "$cstate" --arg run "$run" --arg r "$rstate" \
    --arg lb "$lb" --argjson st "$status_json" --argjson usd "$running" \
    '{arch: "D4", component: "Spark Structured Streaming foreachBatch", state: $state,
      cluster_id: (if $id == "" then null else $id end), cluster_state: $c,
      run_id: (if $run == "" then null else $run end), run_state: (if $r == "" then null else $r end),
      last_batch: $st, lakebase_state: $lb, running_usd_h_estimate: $usd,
      bills_while_stopped_usd_h: 0,
      note: "D4 stop cancels the stream and terminates the cluster; Lakebase bills only while active and suspends after 300 s"}'
  return "$rc"
}

case "${1:-}" in
  start) start_apply ;;
  stop) stop_apply; terminate_cluster ;;
  outage-start) stop_apply ;;
  outage-end) start_apply ;;
  status) status ;;
  *) echo "usage: $0 {start|stop|outage-start|outage-end|status}" >&2; exit 64 ;;
esac

