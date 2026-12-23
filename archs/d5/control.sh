#!/usr/bin/env bash
# Architecture D5 control: Debezium Server (ECS) -> Zerobus -> SDP AUTO CDC -> Continuous synced tables -> Lakebase.
# Self-contained (only aws, databricks, jq), so the copy in <state>/archs/D5/ works without the repo.
#
#   control.sh start          SDP pipeline + synced-table pipeline RUNNING and Debezium Server streaming (ECS
#                             desired 1). Resumes from the EFS offsets: no snapshot, no data loss. No-op if running.
#   control.sh stop           ECS desired 0 (done when running = pending = 0), both pipelines IDLE. No-op if stopped.
#   control.sh status         one JSON line; exit 0 running, 3 stopped, 1 partial/error. Never wakes Lakebase.
#   control.sh outage-start   stop only the Databricks apply side (SDP + sync). Debezium keeps landing
#                             changes in Zerobus/Delta, which buffers them durably (harness profile 6)
#   control.sh outage-end     restart the apply side
#   control.sh capture-stop | capture-start   stop/start only Debezium Server (ECS)
#   control.sh schema-change  add orders.loyalty_tier to the Zerobus landing table (Zerobus never evolves a table)
#   control.sh redeploy       force a new ECS deployment (after a terraform apply with a new image_digest)
#
# Time budget: every verb has ONE deadline and every CLI call inside it is bounded by the time left, so the script
# returns (or fails) before the harness kills it:
#   stop / outage-start / capture-stop       D5_STOP_BUDGET_S,  default and hard cap 870 s (the harness's
#                                            stop-others uses the LEAD arch's stop_timeout_s, often 900)
#   start / outage-end / capture-start / redeploy   D5_START_BUDGET_S, default 840 s (harness.yaml start_timeout_s 900)
#   status 60 s, schema-change 120 s.
# The pipelines are stopped/started with --no-wait and polled here; nothing relies on CLI default waits (20 min).
#
# Lakebase: nothing here calls `databricks postgres get-synced-table` (it connects to the Lakebase compute and
# wakes a suspended endpoint, verified 2026-12-23). The synced-table pipeline is found by name instead, and
# `postgres get-endpoint` is a control-plane read that does not wake it.
#
# Environment from the harness (optional): SQLLB_ARCH, SQLLB_STATE_DIR, SQLLB_RUN_ID. Never prints secrets.
set -euo pipefail

AWS_ARGS=(--profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" --region "${AWS_REGION_BENCH:-us-west-2}"
  --cli-connect-timeout 10 --cli-read-timeout 30)
DBX_ARGS=(--profile "${DBX_PROFILE:-sqlserver-lakebase}")
CLUSTER="sqllb-bench-d5"
SERVICE="sqllb-bench-d5-debezium"
LOG_GROUP="/sqllb-bench/d5/debezium-server"
LOG_STREAM_PREFIX="d5/debezium-server" # awslogs stream = <prefix>/<container>/<task id>
SDP_NAME="sqllb-bench-d5-auto-cdc"
# One managed pipeline serves both synced tables (orders joined it via existing_pipeline_id). Its name is
# "Synced table: sqllb_d5_lakebase.bench.probe <suffix>".
SYNC_NAME_PREFIX="Synced table: sqllb_d5_lakebase.bench.probe"
LB_ENDPOINT="projects/sqllb-d5/branches/production/endpoints/primary"
LANDING_ORDERS="lakebase_sqlserver_catalog.sqllb_d5.landing_orders"
WAREHOUSE_ID="${WAREHOUSE_ID:-6aeda13d215a8cce}"

STOP_CAP_S=870
STOP_BUDGET_S="${D5_STOP_BUDGET_S:-$STOP_CAP_S}"
[ "$STOP_BUDGET_S" -le "$STOP_CAP_S" ] 2>/dev/null || STOP_BUDGET_S=$STOP_CAP_S
START_BUDGET_S="${D5_START_BUDGET_S:-840}"
CALL_MAX_S=60    # upper bound for one CLI call (the SDKs retry internally for minutes otherwise)
POLL_S=5
RETRY_GRACE_S=20 # after an update FAILED/CANCELED: how long to look for a visible retry before failing
ACTIVE_UPDATE='^(QUEUED|CREATED|WAITING_FOR_RESOURCES|INITIALIZING|RESETTING|SETTING_UP_TABLES|RUNNING|STOPPING)$'
DEADLINE=0

log() { printf '%s control.sh d5: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() {
  log "ERROR: $*"
  exit 1
}
set_deadline() { DEADLINE=$(($(date +%s) + $1)); }
remaining() { echo $((DEADLINE - $(date +%s))); }
out_of_time() { [ "$(remaining)" -le 0 ]; }

# run_bounded SECS CMD... -> run CMD, killing it after SECS (macOS has no timeout(1)). Exit 124 on timeout.
run_bounded() {
  local secs="$1" pid watchdog rc=0
  shift
  "$@" &
  pid=$!
  (
    sleep "$secs"
    kill -TERM "$pid" 2>/dev/null
  ) >/dev/null 2>&1 &
  watchdog=$!
  wait "$pid" || rc=$?
  kill "$watchdog" 2>/dev/null || true
  wait "$watchdog" 2>/dev/null || true
  [ "$rc" -ne 143 ] || rc=124
  return "$rc"
}

# call [-1] CMD... -> stdout of CMD. Each attempt is bounded by min(CALL_MAX_S, time left); idempotent calls are
# retried up to 3 times on any failure (transient API / network errors). -1 = single attempt (non-idempotent).
call() {
  local tries=3 i=1 left per out rc
  if [ "${1:-}" = "-1" ]; then
    tries=1
    shift
  fi
  while :; do
    left="$(remaining)"
    [ "$left" -gt 1 ] || return 124
    per=$((left < CALL_MAX_S ? left : CALL_MAX_S))
    rc=0
    out="$(run_bounded "$per" "$@")" || rc=$?
    if [ "$rc" -eq 0 ]; then
      printf '%s\n' "$out"
      return 0
    fi
    [ "$i" -lt "$tries" ] || return "$rc"
    i=$((i + 1))
    sleep 2
  done
}

# ---------------------------------------------------------------------------------------------------------------
# Pipelines (SDP AUTO CDC + the synced-table pipeline)

# pipeline_by_name EXPR -> id of the first pipeline whose name matches the LIKE pattern, or empty
pipeline_by_name() {
  local j
  j="$(call databricks pipelines list-pipelines "${DBX_ARGS[@]}" -o json --filter "name LIKE '$1'")" || return 1
  jq -r '[.[]? | .pipeline_id][0] // empty' <<<"$j"
}
sdp_id() { pipeline_by_name "$SDP_NAME"; }
sync_id() { pipeline_by_name "$SYNC_NAME_PREFIX%"; }

pipe_json() { call databricks pipelines get "$1" "${DBX_ARGS[@]}" -o json; }

# latest PIPE_JSON -> "<update id> <state>" of the newest update ("- NONE" if there is none)
latest() { jq -r '(.latest_updates // [])[0] // {} | "\(.update_id // "-") \(.state // "NONE")"' <<<"$1"; }

# update_state PIPE_JSON UPDATE_ID -> state of that update if it is in latest_updates, else empty
update_state() { jq -r --arg u "$2" '[(.latest_updates // [])[] | select(.update_id == $u) | .state][0] // empty' <<<"$1"; }

# pipe_is_idle PIPE_JSON -> true if no update is active and the pipeline itself is not running/stopping
pipe_is_idle() {
  local st
  st="$(latest "$1")"
  st="${st#* }"
  [[ ! "$st" =~ $ACTIVE_UPDATE ]] &&
    [[ ! "$(jq -r '.state // ""' <<<"$1")" =~ ^(RUNNING|STOPPING|STARTING|DEPLOYING|RECOVERING|RESETTING)$ ]]
}

# pipe_state ID -> RUNNING if the newest update is RUNNING, the update state if one is active, else the pipeline state
pipe_state() {
  local j st
  j="$(pipe_json "$1")" || return 1
  st="$(latest "$j")"
  st="${st#* }"
  if [[ "$st" =~ $ACTIVE_UPDATE ]]; then echo "$st"; else jq -r '.state // "UNKNOWN"' <<<"$j"; fi
}

# update_reason ID UPDATE_ID -> first ERROR event message of that update (one line, <= 300 chars)
update_reason() {
  local ev
  ev="$(call databricks pipelines list-pipeline-events "$1" "${DBX_ARGS[@]}" --limit 25 --filter "level='ERROR'" -o json 2>/dev/null)" ||
    { echo "(could not read pipeline events)"; return 0; }
  jq -r --arg u "$2" '[.[]? | select(.origin.update_id == $u) | (.error.exceptions[0].message // .message)][0] // "(no ERROR event for this update)"
    | gsub("\\s+"; " ") | .[0:300]' <<<"$ev"
}

# pipe_wait_idle ID LABEL -> poll until the pipeline is idle; fails at the deadline
pipe_wait_idle() {
  local id="$1" label="$2" j
  while :; do
    if j="$(pipe_json "$id")" && pipe_is_idle "$j"; then
      log "$label IDLE"
      return 0
    fi
    out_of_time && die "$label not IDLE before the deadline (last: $([ -n "${j:-}" ] && latest "$j"))"
    sleep "$POLL_S"
  done
}

# pipe_stop_kick ID LABEL -> request a stop (no wait). Empty ID or already idle = nothing to do.
pipe_stop_kick() {
  local id="$1" label="$2" j
  if [ -z "$id" ]; then
    log "$label not found; nothing to stop"
    return 0
  fi
  j="$(pipe_json "$id")" || die "cannot read $label ($id)"
  if pipe_is_idle "$j"; then
    log "$label already idle ($(jq -r '.state // "?"' <<<"$j"), update $(latest "$j"))"
    return 0
  fi
  log "stopping $label ($id, update $(latest "$j"))"
  call databricks pipelines stop "$id" --no-wait "${DBX_ARGS[@]}" >/dev/null || die "pipelines stop $label failed"
}

# pipe_stop_wait ID LABEL
pipe_stop_wait() {
  [ -n "$1" ] || return 0
  pipe_wait_idle "$1" "$2"
}

# pipe_start_kick ID LABEL -> prints the update id to follow. RUNNING or starting = reuse it; STOPPING = wait for
# IDLE first; otherwise start a new (continuous) update.
pipe_start_kick() {
  local id="$1" label="$2" j upd st out
  [ -n "$id" ] || die "$label not found (create it with archs/d5/setup-databricks.sh)"
  j="$(pipe_json "$id")" || die "cannot read $label ($id)"
  read -r upd st <<<"$(latest "$j")"
  case "$st" in
    RUNNING)
      log "$label already RUNNING (update $upd)"
      echo "$upd"
      return 0
      ;;
    QUEUED | CREATED | WAITING_FOR_RESOURCES | INITIALIZING | RESETTING | SETTING_UP_TABLES)
      log "$label update $upd already starting ($st)"
      echo "$upd"
      return 0
      ;;
    STOPPING)
      log "$label update $upd is STOPPING; waiting for IDLE before starting"
      pipe_wait_idle "$id" "$label"
      ;;
  esac
  log "starting $label ($id)"
  if out="$(call -1 databricks pipelines start-update "$id" "${DBX_ARGS[@]}" -o json)"; then
    jq -r '.update_id' <<<"$out"
    return 0
  fi
  # The request may have failed after the update was created (or someone else started one): reuse an active one.
  j="$(pipe_json "$id")" || die "start-update $label failed and the pipeline cannot be read"
  read -r upd st <<<"$(latest "$j")"
  [[ "$st" =~ $ACTIVE_UPDATE ]] && [ "$st" != STOPPING ] || die "start-update $label failed (latest update $upd $st)"
  log "$label start-update errored but update $upd is $st; following it"
  echo "$upd"
}

# pipe_start_wait ID UPDATE_ID LABEL -> wait until the update is RUNNING. Fails fast (update id + reason) when it
# ends FAILED/CANCELED/COMPLETED, unless a newer update visibly retries it.
pipe_start_wait() {
  local id="$1" upd="$2" label="$3" j st nupd nst ended_at=0
  while :; do
    if j="$(pipe_json "$id")"; then
      read -r nupd nst <<<"$(latest "$j")"
      if [ "$nupd" != "$upd" ] && [[ "$nst" =~ $ACTIVE_UPDATE ]] && [ "$nst" != STOPPING ]; then
        log "$label: newer update $nupd ($nst) replaces $upd; following it"
        upd="$nupd"
        ended_at=0
      fi
      st="$(update_state "$j" "$upd")"
      [ -n "$st" ] || st="$(call databricks pipelines get-update "$id" "$upd" "${DBX_ARGS[@]}" -o json | jq -r '.update.state // "UNKNOWN"')" || st=UNKNOWN
      case "$st" in
        RUNNING)
          log "$label RUNNING (update $upd)"
          return 0
          ;;
        FAILED | CANCELED | COMPLETED)
          [ "$ended_at" -gt 0 ] || ended_at="$(date +%s)"
          if [ $(($(date +%s) - ended_at)) -ge "$RETRY_GRACE_S" ]; then
            die "$label update $upd ended $st without a retry: $(update_reason "$id" "$upd")"
          fi
          ;;
      esac
    fi
    out_of_time && die "$label update $upd not RUNNING before the deadline (state ${st:-unknown})"
    sleep "$POLL_S"
  done
}

# ---------------------------------------------------------------------------------------------------------------
# ECS (Debezium Server)

svc_json() { call aws ecs describe-services "${AWS_ARGS[@]}" --cluster "$CLUSTER" --services "$SERVICE" --output json; }
counts() { jq -r '.services[0] | "\(.desiredCount) \(.runningCount) \(.pendingCount)"' <<<"$1"; }

# crashed_tasks -> "ARN<TAB>stopCode<TAB>reason" for the service's stopped tasks that failed (not scale-downs)
crashed_tasks() {
  local arns
  arns="$(call aws ecs list-tasks "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status STOPPED \
    --query 'taskArns' --output json)" || return 0
  [ "$(jq 'length' <<<"$arns")" -gt 0 ] || return 0
  # shellcheck disable=SC2046 # word splitting of the ARN list is intended
  call aws ecs describe-tasks "${AWS_ARGS[@]}" --cluster "$CLUSTER" --tasks $(jq -r '.[]' <<<"$arns") --output json |
    jq -r '.tasks[] | select(.stopCode == "TaskFailedToStart" or .stopCode == "EssentialContainerExited")
      | [.taskArn, .stopCode, (.stoppedReason // "" | .[0:200])] | @tsv' || true
}

running_task_id() {
  call aws ecs list-tasks "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING \
    --query 'taskArns[0]' --output text | sed -e 's#.*/##' -e 's/^None$//'
}

# task_streaming TASK_ID -> true once that task's own log stream has the connector's "Starting streaming" line
task_streaming() {
  [[ "$(call aws logs filter-log-events "${AWS_ARGS[@]}" --log-group-name "$LOG_GROUP" \
    --log-stream-names "$LOG_STREAM_PREFIX/$1" --filter-pattern '"Starting streaming"' --max-items 1 \
    --query 'events[0].message' --output text 2>/dev/null)" == *Starting* ]]
}

capture_stop_kick() {
  local svc d r p
  svc="$(svc_json)" || die "cannot describe ECS service $SERVICE"
  read -r d r p <<<"$(counts "$svc")"
  if [ "$d" = 0 ] && [ "$r" = 0 ] && [ "$p" = 0 ]; then
    log "ECS $SERVICE already stopped (desired 0, running 0, pending 0)"
    return 0
  fi
  if [ "$d" != 0 ]; then
    log "ECS $SERVICE desired 0 (was desired $d running $r pending $p)"
    call aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 0 >/dev/null ||
      die "update-service desired 0 failed"
  fi
}

# Done when running = pending = 0, whatever the deployments' rolloutState (a FAILED rollout must not fail stop).
capture_stop_wait() {
  local svc d r p errs=0
  while :; do
    if svc="$(svc_json)"; then
      errs=0
      read -r d r p <<<"$(counts "$svc")"
      if [ "$r" = 0 ] && [ "$p" = 0 ]; then
        log "ECS $SERVICE stopped (running 0, pending 0)"
        return 0
      fi
    else
      errs=$((errs + 1))
      [ "$errs" -lt 6 ] || die "repeated ECS describe-services errors while stopping"
    fi
    out_of_time && die "ECS $SERVICE still running ${r:-?} / pending ${p:-?} at the deadline"
    sleep "$POLL_S"
  done
}

CRASHED_BEFORE=""
OLD_TASK="" # redeploy: the task being replaced (its stream already says "Starting streaming")
capture_start_kick() {
  local svc d r p
  svc="$(svc_json)" || die "cannot describe ECS service $SERVICE"
  read -r d r p <<<"$(counts "$svc")"
  CRASHED_BEFORE="$(crashed_tasks | cut -f1)"
  if [ "$d" -ge 1 ]; then
    log "ECS $SERVICE already desired $d (running $r, pending $p)"
    return 0
  fi
  log "ECS $SERVICE desired 1"
  call aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --desired-count 1 >/dev/null ||
    die "update-service desired 1 failed"
}

# Wait until a task is RUNNING and its connector logged "Starting streaming" (no new data needed). Fails fast on a
# FAILED rollout or on two new task crashes (bad image, secrets, config).
capture_start_wait() {
  local svc d r p errs=0 task="" new reason
  while :; do
    if svc="$(svc_json)"; then
      errs=0
      reason="$(jq -r 'first(.services[0].deployments[]? | select(.rolloutState == "FAILED") | (.rolloutStateReason // "rollout FAILED")) // empty' <<<"$svc")"
      [ -z "$reason" ] || die "ECS deployment failed: $reason"
      read -r d r p <<<"$(counts "$svc")"
      [ "$d" -ge 1 ] || die "ECS $SERVICE desired count is $d (stopped by someone else?)"
      new="$(crashed_tasks | grep -v -F -f <(printf '%s\n' "${CRASHED_BEFORE:-none}") || true)"
      if [ "$(grep -c . <<<"$new" || true)" -ge 2 ]; then
        die "Debezium Server task failed twice: $(head -1 <<<"$new" | cut -f2-)"
      fi
      if [ "$r" -ge 1 ]; then
        task="$(running_task_id)" || task=""
        if [ -n "$task" ] && [ "$task" != "$OLD_TASK" ] && task_streaming "$task"; then
          log "Debezium Server streaming (task $task)"
          return 0
        fi
      fi
    else
      errs=$((errs + 1))
      [ "$errs" -lt 6 ] || die "repeated ECS describe-services errors while starting"
    fi
    out_of_time && die "Debezium Server not streaming before the deadline (running ${r:-?}, task ${task:-none}; see $LOG_GROUP)"
    sleep "$POLL_S"
  done
}

# ---------------------------------------------------------------------------------------------------------------
# Verbs

resolve_ids() {
  SDP="$(sdp_id)" || die "cannot list pipelines (SDP lookup)"
  SYNC="$(sync_id)" || die "cannot list pipelines (synced-table lookup)"
}

apply_start() {
  local u_sdp u_sync
  resolve_ids
  u_sdp="$(pipe_start_kick "$SDP" "SDP pipeline")"
  u_sync="$(pipe_start_kick "$SYNC" "synced-table pipeline")"
  pipe_start_wait "$SDP" "$u_sdp" "SDP pipeline"
  pipe_start_wait "$SYNC" "$u_sync" "synced-table pipeline"
}

apply_stop() {
  resolve_ids
  pipe_stop_kick "$SDP" "SDP pipeline"
  pipe_stop_kick "$SYNC" "synced-table pipeline"
  pipe_stop_wait "$SDP" "SDP pipeline"
  pipe_stop_wait "$SYNC" "synced-table pipeline"
}

# start: both pipelines and ECS are kicked first and then awaited, so the waits overlap (one deadline).
start() {
  local t0 u_sdp u_sync
  t0="$(date +%s)"
  log "start (budget ${START_BUDGET_S}s)"
  resolve_ids
  u_sdp="$(pipe_start_kick "$SDP" "SDP pipeline")"
  u_sync="$(pipe_start_kick "$SYNC" "synced-table pipeline")"
  capture_start_kick
  pipe_start_wait "$SDP" "$u_sdp" "SDP pipeline"
  pipe_start_wait "$SYNC" "$u_sync" "synced-table pipeline"
  capture_start_wait
  log "start done in $(($(date +%s) - t0))s"
}

stop() {
  local t0
  t0="$(date +%s)"
  log "stop (budget ${STOP_BUDGET_S}s)"
  capture_stop_kick
  resolve_ids
  pipe_stop_kick "$SDP" "SDP pipeline"
  pipe_stop_kick "$SYNC" "synced-table pipeline"
  capture_stop_wait
  pipe_stop_wait "$SDP" "SDP pipeline"
  pipe_stop_wait "$SYNC" "synced-table pipeline"
  log "stop done in $(($(date +%s) - t0))s"
}

status() {
  local ecs sdp="" sync="" lb sdp_st=MISSING sync_st=MISSING rc=1 d r p
  if ecs="$(svc_json 2>/dev/null)"; then
    ecs="$(jq -c '.services[0] | {desired: .desiredCount, running: .runningCount, pending: .pendingCount,
      rollout: [.deployments[]? | .rolloutState]}' <<<"$ecs")"
  else
    ecs='{"desired":null,"running":null,"pending":null}'
  fi
  sdp="$(sdp_id 2>/dev/null)" || sdp=""
  sync="$(sync_id 2>/dev/null)" || sync=""
  [ -z "$sdp" ] || sdp_st="$(pipe_state "$sdp" 2>/dev/null)" || sdp_st=ERROR
  [ -z "$sync" ] || sync_st="$(pipe_state "$sync" 2>/dev/null)" || sync_st=ERROR
  # Control-plane read only (does not wake a suspended endpoint).
  lb="$(call databricks postgres get-endpoint "$LB_ENDPOINT" "${DBX_ARGS[@]}" -o json 2>/dev/null | jq -r '.status.current_state // "UNKNOWN"')" || lb=UNKNOWN
  read -r d r p <<<"$(jq -r '"\(.desired) \(.running) \(.pending)"' <<<"$ecs")"
  if [ "$r" = 1 ] && [ "$sdp_st" = RUNNING ] && [ "$sync_st" = RUNNING ]; then
    rc=0
  elif [ "$d" = 0 ] && [ "$r" = 0 ] && [ "$p" = 0 ] && [[ "$sdp_st" =~ ^(IDLE|FAILED)$ ]] && [[ "$sync_st" =~ ^(IDLE|FAILED)$ ]]; then
    rc=3
  fi
  jq -nc --argjson ecs "$ecs" --arg sdp "$sdp" --arg sdp_st "$sdp_st" --arg sync "$sync" --arg sync_st "$sync_st" \
    --arg lb "$lb" --argjson rc "$rc" \
    '{arch: "d5", state: (if $rc == 0 then "running" elif $rc == 3 then "stopped" else "partial" end),
      ecs: ($ecs + {cluster: "sqllb-bench-d5", service: "sqllb-bench-d5-debezium"}),
      sdp_pipeline: {id: $sdp, state: $sdp_st}, synced_pipeline: {id: $sync, state: $sync_st},
      lakebase_endpoint: {project: "sqllb-d5", state: $lb}}'
  return "$rc"
}

schema_change() {
  local body
  log "adding loyalty_tier STRING to $LANDING_ORDERS (Zerobus rejects records with unknown columns)"
  body="$(jq -nc --arg w "$WAREHOUSE_ID" --arg t "$LANDING_ORDERS" \
    '{warehouse_id: $w, wait_timeout: "50s", statement: ("ALTER TABLE " + $t + " ADD COLUMNS IF NOT EXISTS (loyalty_tier STRING)")}')"
  call -1 databricks api post /api/2.0/sql/statements "${DBX_ARGS[@]}" --json "$body" | jq -e '.status.state == "SUCCEEDED"' >/dev/null ||
    die "ALTER TABLE failed"
}

redeploy() {
  OLD_TASK="$(running_task_id)" || OLD_TASK=""
  CRASHED_BEFORE="$(crashed_tasks | cut -f1)"
  log "ECS $SERVICE force-new-deployment (replacing task ${OLD_TASK:-none})"
  call aws ecs update-service "${AWS_ARGS[@]}" --cluster "$CLUSTER" --service "$SERVICE" --force-new-deployment >/dev/null ||
    die "update-service --force-new-deployment failed"
  capture_start_wait
}

case "${1:-}" in
  start) set_deadline "$START_BUDGET_S"; start ;;
  stop) set_deadline "$STOP_BUDGET_S"; stop ;;
  status) set_deadline 60; status ;;
  outage-start) set_deadline "$STOP_BUDGET_S"; apply_stop ;;
  outage-end) set_deadline "$START_BUDGET_S"; apply_start ;;
  capture-start) set_deadline "$START_BUDGET_S"; capture_start_kick; capture_start_wait ;;
  capture-stop) set_deadline "$STOP_BUDGET_S"; capture_stop_kick; capture_stop_wait ;;
  schema-change) set_deadline 120; schema_change ;;
  redeploy) set_deadline "$START_BUDGET_S"; redeploy ;;
  *) echo "usage: $0 {start|stop|status|outage-start|outage-end|capture-start|capture-stop|schema-change|redeploy}" >&2; exit 64 ;;
esac
