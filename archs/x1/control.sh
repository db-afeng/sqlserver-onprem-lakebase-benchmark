#!/usr/bin/env bash
# X1 apply engine: Debezium JDBC sink on self-managed Kafka Connect (ECS Fargate service
# sqllb-bench-x1-sink), MSK -> Lakebase sqllb-x1.
#
#   control.sh start         make sure the shared capture source is running (CAPTURE-MSK
#                            control.sh start; a no-op when it already runs, never a restart),
#                            then scale the sink to 1 and wait until it is RUNNING. Fails fast
#                            if the sink's ECS deployment reports rolloutState=FAILED.
#   control.sh stop          scale ONLY the X1 sink to 0 and wait until running + pending == 0
#                            (rollout state ignored; the shared capture keeps running: D3/D4
#                            read the same topics)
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
#
# Other architectures' harness runs call `stop` here with check=True, so the wait loops ride
# out transient AWS API errors: up to API_MAX_FAILS consecutive describe-services /
# update-service failures, 5 s apart (X2-style). AWS calls are bounded (connect 10 s, read
# 30 s). `start` has ONE budget (START_TIMEOUT_S, default 1500 s) for the capture start plus
# the sink start, and stop has 600 s. Both stay inside harness.yaml control.start_timeout_s /
# stop_timeout_s (1800 / 900 s) minus 30 s, so this script fails first, with a diagnostic.
set -euo pipefail

STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUTS="$STATE_DIR/outputs/arch-x1.json"
CAPTURE_CONTROL="${CAPTURE_CONTROL:-$STATE_DIR/archs/CAPTURE-MSK/control.sh}"
A=(--profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" --region "${AWS_REGION_BENCH:-us-west-2}"
  --cli-connect-timeout 10 --cli-read-timeout 30)
DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
START_TIMEOUT_S="${START_TIMEOUT_S:-1500}" # capture (if stopped, <= 900 s) + sink; measured 55-135 s each
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-600}"    # measured: 5-12 s
[ "$START_TIMEOUT_S" -le 1770 ] 2>/dev/null || START_TIMEOUT_S=1770 # harness start_timeout_s 1800 - 30
[ "$STOP_TIMEOUT_S" -le 870 ] 2>/dev/null || STOP_TIMEOUT_S=870     # harness stop_timeout_s 900 - 30
CAPTURE_START_MAX_S=900 # the capture start's share of START_TIMEOUT_S ...
SINK_RESERVE_S=300      # ... always leaving at least this much for the sink
API_MAX_FAILS=6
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

# svc -> {desired, running, pending, failed_rollout}; non-zero if the call or the parse fails
svc() {
  aws ecs describe-services "${A[@]}" --cluster "$CLUSTER" --services "$SERVICE" --output json \
    | jq -ce '(.services[0] // error("service not found")) | {desired: .desiredCount, running: .runningCount,
        pending: .pendingCount, failed_rollout: (first(.deployments[]? | select(.rolloutState == "FAILED")
        | .rolloutStateReason // "deployment failed") // null)}'
}
scale() { aws ecs update-service "${A[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count "$1" >/dev/null; }
task_ids() { aws ecs list-tasks "${A[@]}" --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING --query 'taskArns[]' --output text | tr '\t' '\n' | sed 's#.*/##' | grep -v '^$' || true; }

connector_status() {
  local since
  since=$((($(date +%s) - 180) * 1000))
  aws logs filter-log-events "${A[@]}" --log-group-name "$LOG_GROUP" --log-stream-names "$STREAM_PREFIX/$1" \
    --filter-pattern '"SQLLB_STATUS"' --start-time "$since" --output json 2>/dev/null \
    | jq -c '[.events[].message] | last // "" | sub("^SQLLB_STATUS "; "") | (fromjson? // {})' 2>/dev/null || echo '{}'
}

# retry DEADLINE WHAT CMD...: run CMD until it succeeds; give up after API_MAX_FAILS consecutive
# failures (5 s apart) or once DEADLINE (epoch s) has passed. CMD's stdout passes through.
retry() {
  local deadline=$1 what=$2 n=0
  shift 2
  until "$@"; do
    n=$((n + 1))
    [ "$n" -lt "$API_MAX_FAILS" ] || die "$what failed $n times in a row; giving up"
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout: $what still failing at the deadline"
    log "$what failed ($n/$API_MAX_FAILS); retrying in 5 s"
    sleep 5
  done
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

ensure_capture() { # ensure_capture DEADLINE
  local budget
  [ "${X1_SKIP_CAPTURE:-0}" = 1 ] && return 0
  [ -x "$CAPTURE_CONTROL" ] || die "missing $CAPTURE_CONTROL (shared capture control script)"
  if "$CAPTURE_CONTROL" status >/dev/null 2>&1; then
    return 0
  fi
  budget=$(($1 - $(date +%s) - SINK_RESERVE_S))
  [ "$budget" -le "$CAPTURE_START_MAX_S" ] || budget=$CAPTURE_START_MAX_S
  [ "$budget" -ge 60 ] || die "START_TIMEOUT_S=$START_TIMEOUT_S leaves no time to start the shared capture"
  log "shared capture source is not running; starting it ($CAPTURE_CONTROL start, up to $budget s)"
  START_TIMEOUT_S="$budget" "$CAPTURE_CONTROL" start
}

start_sink() { # start_sink DEADLINE
  local t0 deadline=$1 s reason tid="" st=""
  t0=$(date +%s)
  s="$(retry "$deadline" describe-services svc)"
  if [ "$(jq -r .desired <<<"$s")" != 1 ]; then
    log "scaling $SERVICE to 1"
    retry "$deadline" update-service scale 1
  fi
  while :; do
    s="$(retry "$deadline" describe-services svc)"
    reason="$(jq -r '.failed_rollout // empty' <<<"$s")"
    [ -z "$reason" ] || die "ECS deployment rolloutState=FAILED ($reason): service $s; see: $0 logs"
    tid="$(task_ids | head -1)"
    if [ -n "$tid" ]; then
      st="$(connector_status "$tid")"
      if is_running "$st"; then
        record "$tid" RUNNING
        log "sink running after $(($(date +%s) - t0)) s: task $tid $(jq -c '{connector, tasks: [.tasks[] | {id, state}]}' <<<"$st")"
        return 0
      fi
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout (start budget ${START_TIMEOUT_S} s): service $s, task ${tid:-none}, connector ${st:-unknown}; see: $0 logs"
    sleep 10
  done
}

stop_sink() {
  local t0 deadline s
  t0=$(date +%s)
  deadline=$((t0 + STOP_TIMEOUT_S))
  s="$(retry "$deadline" describe-services svc)"
  if [ "$(jq -r .desired <<<"$s")" != 0 ]; then
    log "scaling $SERVICE to 0 (consumer group connect-$NAME keeps the offsets)"
    retry "$deadline" update-service scale 0
  fi
  while :; do # rollout state is deliberately ignored here: only the task counts matter
    s="$(retry "$deadline" describe-services svc)"
    [ "$(jq -r '.running + .pending' <<<"$s")" != 0 ] || break
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout after ${STOP_TIMEOUT_S} s waiting for the sink task to stop: $s"
    sleep 5
  done
  record "" ""
  log "sink stopped after $(($(date +%s) - t0)) s"
}

status() {
  local s tid="" st='{}' state rc lb=unknown cap=unknown
  s="$(retry $(($(date +%s) + 15)) describe-services svc)" || { echo '{"arch":"X1","state":"error"}'; return 1; }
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
  start)
    T_END=$(($(date +%s) + START_TIMEOUT_S))
    ensure_capture "$T_END"
    start_sink "$T_END"
    ;;
  stop) stop_sink ;;
  outage-start) stop_sink ;;
  outage-end) start_sink $(($(date +%s) + START_TIMEOUT_S)) ;;
  status) status ;;
  logs) logs "${2:-10}" ;;
  *) echo "usage: $0 {start|stop|outage-start|outage-end|status|logs [MINUTES]}" >&2; exit 64 ;;
esac
