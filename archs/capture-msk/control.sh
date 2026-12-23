#!/usr/bin/env bash
# Shared capture for G1 (D3, D4, X1): Debezium SQL Server source on self-managed Kafka
# Connect (ECS Fargate service sqllb-bench-capture-source) reading bench_cdc into MSK.
#
#   control.sh start    scale the service to 1, wait until the connector and its task are RUNNING
#                       (fails fast if the ECS deployment reports rolloutState=FAILED)
#   control.sh stop     scale the service to 0, wait until running + pending tasks == 0
#                       (rollout state is ignored; a no-op when already stopped)
#   control.sh status   one JSON line; exit 0 running, 3 stopped, 1 error/transitional
#   control.sh logs [MINUTES]   recent worker/connector logs (default 10)
#
# Stopping keeps everything that matters in Kafka: the connector config, its offsets
# (topic __sqllb_capture_connect_offsets, keyed by the connector name) and the schema
# history. Starting again resumes streaming from the stored LSN (no re-snapshot). ECS
# sends SIGTERM first, so the worker commits offsets before it exits.
#
# The connector's state comes from the container itself: its entrypoint logs
# "SQLLB_STATUS {...}" to CloudWatch (the Connect REST port isn't reachable from here).
# MSK Provisioned can't be stopped, only deleted, so the brokers keep billing.
#
# Every other architecture's harness run calls `stop` here with check=True, so the wait
# loops ride out transient AWS API errors: up to API_MAX_FAILS consecutive failures of a
# describe-services / update-service call, 5 s apart, before giving up (X2-style). Each AWS
# call is bounded (connect 10 s, read 30 s) and the deadlines stay inside the harness's
# control.start_timeout_s / stop_timeout_s (1800 / 900 s) minus 30 s, so this script
# always fails first, with a diagnostic.
# Self-contained on purpose (aws + jq only): a copy lives in <state>/archs/CAPTURE-MSK/.
set -euo pipefail

STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUTS="$STATE_DIR/outputs/capture-msk.json"
A=(--profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" --region "${AWS_REGION_BENCH:-us-west-2}"
  --cli-connect-timeout 10 --cli-read-timeout 30)
START_TIMEOUT_S="${START_TIMEOUT_S:-900}" # measured cold starts: 55-135 s
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-600}"   # measured: 12-18 s
[ "$START_TIMEOUT_S" -le 1770 ] 2>/dev/null || START_TIMEOUT_S=1770 # harness start_timeout_s 1800 - 30
[ "$STOP_TIMEOUT_S" -le 870 ] 2>/dev/null || STOP_TIMEOUT_S=870     # harness stop_timeout_s 900 - 30
API_MAX_FAILS=6
# us-west-2 list prices (AWS price list, 2026-12): kafka.m7g.large $0.204/h x 3; gp2 broker
# storage $0.10/GB-month x 300 GB; Fargate ARM $0.03238/vCPU-h + $0.00356/GB-h (1 vCPU, 4 GB).
BILLS_WHILE_STOPPED='{"msk_brokers_3x_kafka.m7g.large_usd_h":0.612,"msk_storage_300gb_usd_h":0.0411,"total_usd_h":0.6531}'
RUNNING_EXTRA_USD_H=0.0466

log() { printf '%s capture-msk control: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() { log "$*"; exit 1; }

[ -f "$OUTS" ] || die "missing $OUTS (run terraform output -json in infra/stacks/capture-msk)"
CLUSTER="$(jq -er '.ecs_cluster_name.value' "$OUTS")"
SERVICE="$(jq -er '.source_service_name.value' "$OUTS")"
LOG_GROUP="$(jq -er '.connect_log_group.value' "$OUTS")"
NAME="$(jq -er '.source_connector_name.value' "$OUTS")"
MSK_ARN="$(jq -er '.msk_cluster_arn.value' "$OUTS")"
STREAM_PREFIX=source/connect

# svc -> {desired, running, pending, failed_rollout}; non-zero if the call or the parse fails
svc() {
  aws ecs describe-services "${A[@]}" --cluster "$CLUSTER" --services "$SERVICE" --output json \
    | jq -ce '(.services[0] // error("service not found")) | {desired: .desiredCount, running: .runningCount,
        pending: .pendingCount, failed_rollout: (first(.deployments[]? | select(.rolloutState == "FAILED")
        | .rolloutStateReason // "deployment failed") // null)}'
}
scale() { aws ecs update-service "${A[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count "$1" >/dev/null; }
task_ids() { aws ecs list-tasks "${A[@]}" --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING --query 'taskArns[]' --output text | tr '\t' '\n' | sed 's#.*/##' | grep -v '^$' || true; }

# connector_status TASK_ID -> latest SQLLB_STATUS JSON from that task's log stream (or {})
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

record() { # merge the live task id / connector state into the outputs file
  local tmp
  tmp="$(mktemp "$OUTS.XXXXXX")"
  jq --arg t "${1:-}" --arg s "${2:-}" '.source_runtime = {sensitive: false, type: "object",
      value: {task_id: (if $t == "" then null else $t end), connector_state: (if $s == "" then null else $s end)}}' "$OUTS" >"$tmp"
  chmod 0644 "$tmp"
  mv "$tmp" "$OUTS"
}

start() {
  local t0 deadline s reason tid="" st=""
  t0=$(date +%s)
  deadline=$((t0 + START_TIMEOUT_S))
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
        log "running after $(($(date +%s) - t0)) s: task $tid $st"
        return 0
      fi
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout after ${START_TIMEOUT_S} s: service $s, task ${tid:-none}, connector ${st:-unknown}; see: $0 logs"
    sleep 10
  done
}

stop() {
  local t0 deadline s
  t0=$(date +%s)
  deadline=$((t0 + STOP_TIMEOUT_S))
  s="$(retry "$deadline" describe-services svc)"
  if [ "$(jq -r .desired <<<"$s")" != 0 ]; then
    log "scaling $SERVICE to 0 (offsets stay in __sqllb_capture_connect_offsets)"
    retry "$deadline" update-service scale 0
  fi
  while :; do # rollout state is deliberately ignored here: only the task counts matter
    s="$(retry "$deadline" describe-services svc)"
    [ "$(jq -r '.running + .pending' <<<"$s")" != 0 ] || break
    [ "$(date +%s)" -lt "$deadline" ] || die "timeout after ${STOP_TIMEOUT_S} s waiting for tasks to stop: $s"
    sleep 5
  done
  record "" ""
  log "stopped after $(($(date +%s) - t0)) s"
}

status() {
  local s tid="" st='{}' state rc cl
  s="$(retry $(($(date +%s) + 15)) describe-services svc)" || { echo '{"arch":"CAPTURE-MSK","state":"error"}'; return 1; }
  tid="$(task_ids | head -1)"
  [ -n "$tid" ] && st="$(connector_status "$tid")"
  cl="$(aws kafka describe-cluster-v2 "${A[@]}" --cluster-arn "$MSK_ARN" --query ClusterInfo.State --output text 2>/dev/null || echo UNKNOWN)"
  if [ "$(jq -r .desired <<<"$s")" = 0 ] && [ -z "$tid" ]; then
    state=stopped; rc=3
  elif is_running "$st"; then
    state=running; rc=0
  elif jq -e '.connector == "FAILED" or any(.tasks[]?; .state == "FAILED")' >/dev/null 2>&1 <<<"$st"; then
    state=failed; rc=1
  else
    state=starting; rc=1
  fi
  jq -nc --arg s "$state" --argjson svc "$s" --arg tid "$tid" --argjson cs "$st" --arg n "$NAME" --arg cl "$cl" \
    --argjson bills "$BILLS_WHILE_STOPPED" --argjson run "$RUNNING_EXTRA_USD_H" \
    '{arch: "CAPTURE-MSK", component: "debezium-sqlserver-source (Kafka Connect on ECS Fargate)", state: $s,
      connector: $n, connector_state: ($cs.connector // null), tasks: ($cs.tasks // [] | map({id, state})),
      ecs: $svc, task_id: (if $tid == "" then null else $tid end), msk_cluster_state: $cl,
      running_extra_usd_h: (if $s == "stopped" then 0 else $run end), bills_while_stopped: $bills}'
  return "$rc"
}

logs() {
  aws logs tail "${A[@]}" "$LOG_GROUP" --since "${1:-10}m" --format short
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs) logs "${2:-10}" ;;
  *) echo "usage: $0 {start|stop|status|logs [MINUTES]}" >&2; exit 64 ;;
esac
