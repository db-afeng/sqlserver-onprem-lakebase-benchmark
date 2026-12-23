#!/usr/bin/env bash
# X1 apply engine: Debezium JDBC sink on self-managed Kafka Connect (ECS Fargate service
# sqllb-bench-x1-sink), MSK -> Lakebase sqllb-x1.
#
#   control.sh start         make sure the shared capture source is running (CAPTURE-MSK
#                            control.sh start; a no-op when it already runs, never a restart),
#                            then scale the sink to 1 and wait until it is RUNNING
#   control.sh stop          scale ONLY the X1 sink to 0 (the shared capture keeps running:
#                            D3/D4 read the same topics)
#   control.sh outage-start  = stop                (profile 6: cut only the apply engine)
#   control.sh outage-end    = start of the sink only
#   control.sh status        one JSON line; exit 0 running, 3 stopped, 1 error/transitional
#   control.sh logs [MINUTES]
#
# The sink's consumer group (connect-sqllb-x1-jdbc-sink) keeps its committed offsets while
# stopped, so it resumes where it stopped: nothing is skipped, and anything applied but
# not yet committed is applied again (at-least-once; upserts and key deletes are idempotent).
# The connector state comes from the container's "SQLLB_STATUS {...}" log lines.
# Self-contained on purpose (aws + jq; databricks CLI optional): a copy lives in <state>/archs/X1/.
set -euo pipefail

STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUTS="$STATE_DIR/outputs/arch-x1.json"
CAPTURE_CONTROL="${CAPTURE_CONTROL:-$STATE_DIR/archs/CAPTURE-MSK/control.sh}"
A=(--profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" --region "${AWS_REGION_BENCH:-us-west-2}")
DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
START_TIMEOUT_S="${START_TIMEOUT_S:-900}"
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-600}"
# Fargate ARM us-west-2 (AWS price list, 2026-12): 2 vCPU x $0.03238 + 4 GB x $0.00356.
RUNNING_USD_H=0.0790

log() { printf '%s x1 control: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() { log "$*"; exit 1; }

[ -f "$OUTS" ] || die "missing $OUTS (run terraform output -json in infra/stacks/arch-x1)"
CLUSTER="$(jq -er '.ecs_cluster_name.value' "$OUTS")"
SERVICE="$(jq -er '.sink_service_name.value' "$OUTS")"
LOG_GROUP="$(jq -er '.sink_log_group.value' "$OUTS")"
NAME="$(jq -er '.sink_connector_name.value' "$OUTS")"
EP_NAME="$(jq -er '.lakebase.value.endpoint_name' "$OUTS")"
STREAM_PREFIX=sink/connect

svc() { aws ecs describe-services "${A[@]}" --cluster "$CLUSTER" --services "$SERVICE" --output json | jq -c '.services[0] | {desired: .desiredCount, running: .runningCount, pending: .pendingCount}'; }
task_ids() { aws ecs list-tasks "${A[@]}" --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING --query 'taskArns[]' --output text | tr '\t' '\n' | sed 's#.*/##' | grep -v '^$' || true; }

connector_status() {
  local since
  since=$((($(date +%s) - 180) * 1000))
  aws logs filter-log-events "${A[@]}" --log-group-name "$LOG_GROUP" --log-stream-names "$STREAM_PREFIX/$1" \
    --filter-pattern '"SQLLB_STATUS"' --start-time "$since" --output json 2>/dev/null \
    | jq -c '[.events[].message] | last // "" | sub("^SQLLB_STATUS "; "") | (fromjson? // {})' 2>/dev/null || echo '{}'
}

is_running() { jq -e '.connector == "RUNNING" and ((.tasks // []) | length > 0) and all(.tasks[]; .state == "RUNNING")' >/dev/null 2>&1 <<<"$1"; }

record() {
  local tmp
  tmp="$(mktemp "$OUTS.XXXXXX")"
  jq --arg t "${1:-}" --arg s "${2:-}" '.sink_runtime = {sensitive: false, type: "object",
      value: {task_id: (if $t == "" then null else $t end), connector_state: (if $s == "" then null else $s end)}}' "$OUTS" >"$tmp"
  chmod 0644 "$tmp"
  mv "$tmp" "$OUTS"
}

ensure_capture() {
  [ "${X1_SKIP_CAPTURE:-0}" = 1 ] && return 0
  [ -x "$CAPTURE_CONTROL" ] || die "missing $CAPTURE_CONTROL (shared capture control script)"
  if "$CAPTURE_CONTROL" status >/dev/null 2>&1; then
    return 0
  fi
  log "shared capture source is not running; starting it ($CAPTURE_CONTROL start)"
  "$CAPTURE_CONTROL" start
}

start_sink() {
  local t0 deadline tid st
  t0=$(date +%s)
  deadline=$((t0 + START_TIMEOUT_S))
  if [ "$(svc | jq -r .desired)" != 1 ]; then
    log "scaling $SERVICE to 1"
    aws ecs update-service "${A[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 1 >/dev/null
  fi
  while :; do
    tid="$(task_ids | head -1)"
    if [ -n "$tid" ]; then
      st="$(connector_status "$tid")"
      if is_running "$st"; then
        record "$tid" RUNNING
        log "sink running after $(($(date +%s) - t0)) s: task $tid $(jq -c '{connector, tasks: [.tasks[] | {id, state}]}' <<<"$st")"
        return 0
      fi
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout: service $(svc), task ${tid:-none}, connector ${st:-unknown}; see: $0 logs"
    sleep 10
  done
}

stop_sink() {
  local t0 deadline
  t0=$(date +%s)
  deadline=$((t0 + STOP_TIMEOUT_S))
  if [ "$(svc | jq -r .desired)" != 0 ]; then
    log "scaling $SERVICE to 0 (consumer group connect-$NAME keeps the offsets)"
    aws ecs update-service "${A[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 0 >/dev/null
  fi
  while [ "$(svc | jq -r '.running + .pending')" != 0 ] || [ -n "$(task_ids)" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout waiting for the sink task to stop: $(svc)"
    sleep 5
  done
  record "" ""
  log "sink stopped after $(($(date +%s) - t0)) s"
}

status() {
  local s tid="" st='{}' state rc lb=unknown cap=unknown
  s="$(svc)" || { echo '{"arch":"X1","state":"error"}'; return 1; }
  tid="$(task_ids | head -1)"
  [ -n "$tid" ] && st="$(connector_status "$tid")"
  if [ "$(jq -r .desired <<<"$s")" = 0 ] && [ -z "$tid" ]; then
    state=stopped; rc=3
  elif is_running "$st"; then
    state=running; rc=0
  elif jq -e '.connector == "FAILED" or any(.tasks[]?; .state == "FAILED")' >/dev/null 2>&1 <<<"$st"; then
    state=failed; rc=1
  else
    state=starting; rc=1
  fi
  if command -v databricks >/dev/null 2>&1; then
    lb="$(databricks postgres get-endpoint "$EP_NAME" --profile "$DBX_PROFILE" -o json 2>/dev/null | jq -r '.status.current_state // "unknown"' || echo unknown)"
  fi
  if [ -x "$CAPTURE_CONTROL" ]; then
    cap="$("$CAPTURE_CONTROL" status 2>/dev/null || true)"
    cap="$(jq -r '.state // "unknown"' <<<"${cap:-{\}}" 2>/dev/null || echo unknown)"
  fi
  jq -nc --arg s "$state" --argjson svc "$s" --arg tid "$tid" --argjson cs "$st" --arg n "$NAME" \
    --arg lb "$lb" --arg cap "$cap" --argjson run "$RUNNING_USD_H" \
    '{arch: "X1", component: "debezium-jdbc-sink (Kafka Connect on ECS Fargate)", state: $s, connector: $n,
      connector_state: ($cs.connector // null), tasks: ($cs.tasks // [] | map({id, state})), ecs: $svc,
      task_id: (if $tid == "" then null else $tid end), capture_state: $cap, lakebase_state: $lb,
      running_usd_h: (if $s == "stopped" then 0 else $run end), bills_while_stopped_usd_h: 0,
      note: "Lakebase sqllb-x1 bills only while its compute is up (scale-to-zero, 300 s); shared MSK bills under CAPTURE-MSK"}'
  return "$rc"
}

logs() {
  aws logs tail "${A[@]}" "$LOG_GROUP" --since "${1:-10}m" --format short
}

case "${1:-}" in
  start) ensure_capture; start_sink ;;
  stop) stop_sink ;;
  outage-start) stop_sink ;;
  outage-end) start_sink ;;
  status) status ;;
  logs) logs "${2:-10}" ;;
  *) echo "usage: $0 {start|stop|outage-start|outage-end|status|logs [MINUTES]}" >&2; exit 64 ;;
esac
