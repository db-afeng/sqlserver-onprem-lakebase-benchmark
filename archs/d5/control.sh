#!/usr/bin/env bash
# Architecture D5 control: Debezium Server (ECS) -> Zerobus -> SDP AUTO CDC -> Continuous synced tables -> Lakebase.
# Self-contained (only aws, databricks, jq), so the copy in <state>/archs/D5/ works without the repo.
#
#   control.sh start          SDP pipeline + synced-table pipeline running, then ECS desired 1; returns once
#                             Debezium is streaming. Resumes from the EFS offsets: no snapshot, no data loss.
#   control.sh stop           ECS desired 0, stop the SDP pipeline and the synced-table pipeline. Idempotent.
#   control.sh status         one JSON line; exit 0 running, 3 stopped, 1 partial/error
#   control.sh outage-start   stop only the Databricks apply side (SDP + sync). Debezium keeps landing
#                             changes in Zerobus/Delta, which buffers them durably (harness profile 6)
#   control.sh outage-end     restart the apply side
#   control.sh capture-stop | capture-start   stop/start only Debezium Server (ECS)
#   control.sh schema-change  add orders.loyalty_tier to the Zerobus landing table (Zerobus never evolves a table)
#   control.sh redeploy       force a new ECS deployment (after a terraform apply with a new image_digest)
#
# Environment from the harness (optional): SQLLB_ARCH, SQLLB_STATE_DIR, SQLLB_RUN_ID. Never prints secrets.
set -euo pipefail

AWS_ARGS=(--profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" --region "${AWS_REGION_BENCH:-us-west-2}")
DBX_ARGS=(--profile "${DBX_PROFILE:-sqlserver-lakebase}")
CLUSTER="sqllb-bench-d5"
SERVICE="sqllb-bench-d5-debezium"
LOG_GROUP="/sqllb-bench/d5/debezium-server"
SDP_NAME="sqllb-bench-d5-auto-cdc"
SYNCED_PROBE="sqllb_d5_lakebase.bench.probe"
SYNCED_ORDERS="sqllb_d5_lakebase.bench.orders"
LB_ENDPOINT="projects/sqllb-d5/branches/production/endpoints/primary"
LANDING_ORDERS="lakebase_sqlserver_catalog.sqllb_d5.landing_orders"
WAREHOUSE_ID="${WAREHOUSE_ID:-6aeda13d215a8cce}"
START_TIMEOUT_S="${START_TIMEOUT_S:-1200}"

log() { printf '%s control.sh d5: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }

sdp_id() {
  databricks pipelines list-pipelines "${DBX_ARGS[@]}" -o json --filter "name LIKE '$SDP_NAME'" |
    jq -r --arg n "$SDP_NAME" '[.[] | select(.name == $n)][0].pipeline_id // empty'
}
sync_id() {
  databricks postgres get-synced-table "synced_tables/$SYNCED_PROBE" "${DBX_ARGS[@]}" -o json | jq -r '.status.pipeline_id // empty'
}

# pipe_state ID -> "RUNNING" if the pipeline has an active update, else its state (IDLE, FAILED, ...)
pipe_state() {
  databricks pipelines get "$1" "${DBX_ARGS[@]}" -o json |
    jq -r 'if (.latest_updates // [] | map(select(.state | IN("QUEUED","CREATED","WAITING_FOR_RESOURCES","INITIALIZING","RESETTING","SETTING_UP_TABLES","RUNNING","STOPPING"))) | length) > 0
           then (.latest_updates[0].state) else (.state // "UNKNOWN") end'
}

# pipe_start ID LABEL -> start a (continuous) update unless one is active, then wait until it is RUNNING
pipe_start() {
  local id="$1" label="$2" st deadline
  st="$(pipe_state "$id")"
  case "$st" in
    QUEUED | CREATED | WAITING_FOR_RESOURCES | INITIALIZING | RESETTING | SETTING_UP_TABLES | RUNNING) log "$label already active ($st)" ;;
    STOPPING) log "$label is stopping; waiting for IDLE before restarting"
      databricks pipelines stop "$id" "${DBX_ARGS[@]}" >/dev/null 2>&1 || true
      databricks pipelines start-update "$id" "${DBX_ARGS[@]}" >/dev/null ;;
    *) log "starting $label ($id)"; databricks pipelines start-update "$id" "${DBX_ARGS[@]}" >/dev/null ;;
  esac
  deadline=$(($(date +%s) + START_TIMEOUT_S))
  until [ "$(databricks pipelines get "$id" "${DBX_ARGS[@]}" -o json | jq -r '.latest_updates[0].state')" = RUNNING ]; do
    [ "$(date +%s)" -lt "$deadline" ] || { log "$label did not reach RUNNING within ${START_TIMEOUT_S}s"; return 1; }
    sleep 10
  done
  log "$label RUNNING"
}

pipe_stop() {
  local id="$1" label="$2"
  log "stopping $label ($id)"
  databricks pipelines stop "$id" "${DBX_ARGS[@]}" --timeout 20m >/dev/null
}

ecs_counts() {
  aws ecs describe-services "${AWS_ARGS[@]}" --cluster "$CLUSTER" --services "$SERVICE" \
    --query 'services[0].{desired:desiredCount,running:runningCount,pending:pendingCount}' --output json
}

capture_start() {
  local since deadline
  since=$(($(date +%s) * 1000))
  if [ "$(ecs_counts | jq -r .running)" = 1 ]; then
    log "Debezium Server already running"
    return 0
  fi
  log "ECS $SERVICE desired 1"
  aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 1 >/dev/null
  aws ecs wait services-stable "${AWS_ARGS[@]}" --cluster "$CLUSTER" --services "$SERVICE"
  # Return once the connector is streaming (log line from the SQL Server streaming source).
  deadline=$(($(date +%s) + 300))
  until [[ "$(aws logs filter-log-events "${AWS_ARGS[@]}" --log-group-name "$LOG_GROUP" --start-time "$since" \
    --filter-pattern '"Starting streaming"' --query 'events[0].message' --output text 2>/dev/null || true)" == *Starting* ]]; do
    [ "$(date +%s)" -lt "$deadline" ] || { log "no 'Starting streaming' log line within 300 s (check $LOG_GROUP)"; return 1; }
    sleep 5
  done
  log "Debezium Server streaming"
}

capture_stop() {
  log "ECS $SERVICE desired 0"
  aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 0 >/dev/null
  aws ecs wait services-stable "${AWS_ARGS[@]}" --cluster "$CLUSTER" --services "$SERVICE"
}

apply_start() {
  pipe_start "$(sdp_id)" "SDP pipeline $SDP_NAME"
  pipe_start "$(sync_id)" "synced-table pipeline"
}

apply_stop() {
  pipe_stop "$(sdp_id)" "SDP pipeline $SDP_NAME"
  pipe_stop "$(sync_id)" "synced-table pipeline"
}

start() {
  log "start"
  apply_start
  capture_start
}

stop() {
  log "stop"
  capture_stop
  apply_stop
}

status() {
  local ecs sdp sync lb sdp_st sync_st orders_st rc
  ecs="$(ecs_counts 2>/dev/null || echo '{"desired":null,"running":null,"pending":null}')"
  sdp="$(sdp_id)"
  sync="$(sync_id)"
  sdp_st="$(pipe_state "$sdp" 2>/dev/null || echo ERROR)"
  sync_st="$(pipe_state "$sync" 2>/dev/null || echo ERROR)"
  orders_st="$(databricks postgres get-synced-table "synced_tables/$SYNCED_ORDERS" "${DBX_ARGS[@]}" -o json 2>/dev/null | jq -r '.status.detailed_state // "UNKNOWN"')"
  lb="$(databricks postgres get-endpoint "$LB_ENDPOINT" "${DBX_ARGS[@]}" -o json 2>/dev/null | jq -r '.status.current_state // "UNKNOWN"')"
  rc=1
  if [ "$(jq -r .running <<<"$ecs")" = 1 ] && [ "$sdp_st" = RUNNING ] && [ "$sync_st" = RUNNING ]; then
    rc=0
  elif [ "$(jq -r .desired <<<"$ecs")" = 0 ] && [ "$(jq -r .running <<<"$ecs")" = 0 ] &&
    [ "$sdp_st" != RUNNING ] && [ "$sync_st" != RUNNING ] && [ "$sdp_st" != ERROR ] && [ "$sync_st" != ERROR ]; then
    rc=3
  fi
  jq -nc --argjson ecs "$ecs" --arg sdp "$sdp" --arg sdp_st "$sdp_st" --arg sync "$sync" --arg sync_st "$sync_st" \
    --arg lb "$lb" --arg orders_st "$orders_st" --argjson rc "$rc" \
    '{arch: "d5", state: (if $rc == 0 then "running" elif $rc == 3 then "stopped" else "partial" end),
      ecs: ($ecs + {cluster: "sqllb-bench-d5", service: "sqllb-bench-d5-debezium"}),
      sdp_pipeline: {id: $sdp, state: $sdp_st}, synced_pipeline: {id: $sync, state: $sync_st, orders_table: $orders_st},
      lakebase_endpoint: {project: "sqllb-d5", state: $lb}}'
  return "$rc"
}

schema_change() {
  local body
  log "adding loyalty_tier STRING to $LANDING_ORDERS (Zerobus rejects records with unknown columns)"
  body="$(jq -nc --arg w "$WAREHOUSE_ID" --arg t "$LANDING_ORDERS" \
    '{warehouse_id: $w, wait_timeout: "50s", statement: ("ALTER TABLE " + $t + " ADD COLUMNS IF NOT EXISTS (loyalty_tier STRING)")}')"
  databricks api post /api/2.0/sql/statements "${DBX_ARGS[@]}" --json "$body" | jq -e '.status.state == "SUCCEEDED"' >/dev/null ||
    { log "ALTER TABLE failed"; return 1; }
}

redeploy() {
  aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --force-new-deployment >/dev/null
  aws ecs wait services-stable "${AWS_ARGS[@]}" --cluster "$CLUSTER" --services "$SERVICE"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  outage-start) apply_stop ;;
  outage-end) apply_start ;;
  capture-start) capture_start ;;
  capture-stop) capture_stop ;;
  schema-change) schema_change ;;
  redeploy) redeploy ;;
  *) echo "usage: $0 {start|stop|status|outage-start|outage-end|capture-start|capture-stop|schema-change|redeploy}" >&2; exit 64 ;;
esac
