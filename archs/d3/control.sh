#!/usr/bin/env bash
# D3 apply engine: Spark Real-Time Mode job "sqllb-bench-d3-rtm" (job cluster: classic jobs compute,
# dedicated access mode, DBR 18 LTS, 1 x c6i.xlarge worker + m6i.xlarge driver, runs as sqllb-bench-sp)
# reading the shared MSK capture topics and writing Lakebase sqllb-d3.
#
#   control.sh start         check that the shared capture source runs (it never starts it: the G1 harness starts
#                            shared CAPTURE-MSK first; waits up to CAPTURE_WAIT_S=120 s, then fails with
#                            "CAPTURE-MSK not running"; D3_ALLOW_CAPTURE_START=1 starts it, for solo smoke tests
#                            only), then start the job (creates the cluster) or resume a paused run, and return
#                            once both RTM queries are processing (all Kafka partitions have a running task).
#                            Records the cold start in <state>/outputs/arch-d3-runtime.json
#   control.sh stop          stop the queries gracefully (desired=stop), wait for the run to end (cancel after
#                            STOP_GRACE_S) and for the job cluster to be TERMINATED. The capture keeps running.
#   control.sh outage-start  profile 6: stop ONLY the queries (desired=pause); the cluster stays up
#   control.sh outage-end    restart the queries in the running job (desired=run) and wait until processing;
#                            they resume from their checkpoints
#   control.sh status        one JSON line; exit 0 running, 3 stopped (or paused), 1 error/transitional
#   control.sh logs          print the job's last status.json and the run URL
#
# The running notebook polls <control_dir>/desired every second and writes <control_dir>/status.json (UC volume
# lakebase_sqlserver_catalog.sqllb_d3.ops). Checkpoints are in lakebase_sqlserver_catalog.sqllb_d3.checkpoints, so
# stop/start and pause/resume continue from the last committed offsets (at-least-once; upserts/deletes are idempotent).
# Self-contained on purpose (databricks + jq; aws only via the capture script): a copy lives in <state>/archs/D3/.
set -euo pipefail

STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
OUTS="$STATE_DIR/outputs/arch-d3.json"
RUNTIME="$STATE_DIR/outputs/arch-d3-runtime.json"
CAPTURE_CONTROL="${CAPTURE_CONTROL:-$STATE_DIR/archs/CAPTURE-MSK/control.sh}"
DBX=(--profile "${DBX_PROFILE:-sqlserver-lakebase}")
# START_TIMEOUT_S bounds the whole start (capture check + cluster cold start + query start; measured 391-744 s).
# It stays below the harness's control.start_timeout_s (1800 s in harness.yaml) on purpose: control.sh fails
# first, with a diagnostic (run state, last status), before the harness gives up on it.
START_TIMEOUT_S="${START_TIMEOUT_S:-1500}"
CAPTURE_WAIT_S="${CAPTURE_WAIT_S:-120}"
STOP_TIMEOUT_S="${STOP_TIMEOUT_S:-900}"
STOP_GRACE_S="${STOP_GRACE_S:-120}"
STATUS_MAX_AGE_S="${STATUS_MAX_AGE_S:-30}"
# Jobs Compute (classic) list price and on-demand EC2, us-west-2 (see runbook "Cost"): 0.2 USD/DBU x
# (m6i.xlarge 0.69 + c6i.xlarge 0.61 DBU/h) + EC2 (0.192 + 0.17 USD/h) = 0.26 + 0.362. Estimate: the DBU/h
# per node type (0.69 for m6i.xlarge) is not confirmed in system.billing, which lags hours. (m6i.large driver
# until 2026-12-24: 0.456.)
RUNNING_USD_H=0.622

log() { printf '%s d3 control: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die() { log "$*"; exit 1; }

[ -f "$OUTS" ] || die "missing $OUTS (run terraform output -json in infra/stacks/arch-d3)"
JOB_ID="$(jq -er '.job_id.value' "$OUTS")"
CONTROL_DIR="$(jq -er '.control_dir.value' "$OUTS")"
EP_NAME="$(jq -er '.lakebase.value.endpoint_name' "$OUTS")"

now_s() { date +%s; }
iso_ms() { jq -rn --argjson t "$1" '($t / 1000 | floor | todate)'; }

active_run() { # -> {run_id, life, cluster_id} of the newest active run, or empty
  local ar run
  ar="$(databricks jobs list-runs --job-id "$JOB_ID" --active-only "${DBX[@]}" -o json 2>/dev/null \
    | jq -c 'if type == "array" then . else (.runs // []) end | sort_by(.start_time) | last
             | select(. != null) | {run_id, life: .state.life_cycle_state}')"
  [ -n "$ar" ] || return 0
  # list-runs omits cluster_instance for job-cluster tasks: take it from get-run.
  run="$(jq -r .run_id <<<"$ar")"
  jq -c --arg c "$(run_info "$run" | jq -r '.cluster_id // empty')" '. + {cluster_id: (if $c == "" then null else $c end)}' <<<"$ar"
}

run_info() { # RUN_ID -> {life, result, cluster_id, url, start_time}
  databricks jobs get-run "$1" "${DBX[@]}" -o json \
    | jq -c '{life: .state.life_cycle_state, result: .state.result_state, msg: .state.state_message, url: .run_page_url, start_time,
              cluster_id: (.cluster_instance.cluster_id // (.tasks // [] | map(.cluster_instance.cluster_id // empty) | first) // null)}'
}

cluster_state() { [ -n "${1:-}" ] && [ "$1" != null ] && databricks clusters get "$1" "${DBX[@]}" -o json 2>/dev/null | jq -r '.state // "UNKNOWN"' || echo NONE; }

set_desired() {
  local tmp
  tmp="$(mktemp)"
  printf '%s\n' "$1" >"$tmp"
  databricks fs mkdir "dbfs:$CONTROL_DIR" "${DBX[@]}" >/dev/null 2>&1 || true
  databricks fs cp "$tmp" "dbfs:$CONTROL_DIR/desired" --overwrite "${DBX[@]}" >/dev/null
  rm -f "$tmp"
}

# The notebook rewrites status.json in place every second, so a read can catch it mid-write: retry.
read_status() {
  local s i
  for i in 1 2 3; do
    s="$(databricks fs cat "dbfs:$CONTROL_DIR/status.json" "${DBX[@]}" 2>/dev/null || true)"
    if jq -e 'type == "object"' >/dev/null 2>&1 <<<"$s"; then printf '%s\n' "$s"; return 0; fi
    [ "$i" = 3 ] || sleep 1
  done
  echo '{}'
}

# status_for RUN_ID -> status.json if it belongs to RUN_ID and is fresh, else {}
status_for() {
  local s
  s="$(read_status)"
  jq -c --arg r "$1" --argjson max "$STATUS_MAX_AGE_S" '
    if ((.context.multitaskParentRunId // .context.jobRunId // "") | tostring) == $r
       and ((now - ((.ts_utc // "1970-01-01T00:00:00Z") | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601)) <= $max)
    then . else {} end' <<<"$s" 2>/dev/null || echo '{}'
}

# The shared capture belongs to the G1 run: the harness starts shared [CAPTURE-MSK] before the members,
# so D3 only checks it. Its status comes from the connector's SQLLB_STATUS log lines (180 s CloudWatch
# lookback), so a capture that was just (re)started can take a while to report "running": poll for up to
# CAPTURE_WAIT_S, then fail. D3_ALLOW_CAPTURE_START=1 (solo smoke tests only, never in a G1 run) starts it
# instead. D3_SKIP_CAPTURE=1 skips the check entirely.
ensure_capture() {
  [ "${D3_SKIP_CAPTURE:-0}" = 1 ] && return 0
  [ -x "$CAPTURE_CONTROL" ] || die "missing $CAPTURE_CONTROL (shared capture control script)"
  if "$CAPTURE_CONTROL" status >/dev/null 2>&1; then return 0; fi
  if [ "${D3_ALLOW_CAPTURE_START:-0}" = 1 ]; then
    log "shared capture source is not running; D3_ALLOW_CAPTURE_START=1, so starting it ($CAPTURE_CONTROL start)"
    "$CAPTURE_CONTROL" start
    return 0
  fi
  local deadline=$(($(now_s) + CAPTURE_WAIT_S))
  log "shared capture source is not running yet; waiting up to ${CAPTURE_WAIT_S}s (D3 never starts it unless D3_ALLOW_CAPTURE_START=1)"
  while [ "$(now_s)" -lt "$deadline" ]; do
    sleep 10
    if "$CAPTURE_CONTROL" status >/dev/null 2>&1; then
      log "shared capture source is running"
      return 0
    fi
  done
  die "CAPTURE-MSK not running (start it first: $CAPTURE_CONTROL start; the G1 harness does this; solo smoke: D3_ALLOW_CAPTURE_START=1)"
}

record_start() { # run_id cluster_id t_request t_cluster_running status_json
  local tmp entry
  entry="$(jq -nc --arg r "$1" --arg c "$2" --argjson t0 "$3" --argjson tc "$4" --argjson s "$5" '{
      run_id: $r, cluster_id: $c, requested_utc: ($t0 | todate),
      cluster_running_utc: (if $tc > 0 then ($tc | todate) else null end),
      notebook_started_utc: $s.notebook_started_utc, processing_since_utc: $s.processing_since_utc,
      cluster_cold_start_s: (if $tc > 0 then $tc - $t0 else null end),
      start_to_processing_s: ((($s.processing_since_utc // "") | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601? // null) as $p
                              | if $p then $p - $t0 else null end)}')"
  tmp="$(mktemp "$RUNTIME.XXXXXX")"
  if [ -f "$RUNTIME" ]; then jq --argjson e "$entry" '.last_start = $e | .starts = ((.starts // []) + [$e])[-20:]' "$RUNTIME" >"$tmp"
  else jq -n --argjson e "$entry" '{last_start: $e, starts: [$e]}' >"$tmp"; fi
  chmod 0644 "$tmp"
  mv "$tmp" "$RUNTIME"
  log "start timing: $entry"
}

wait_processing() { # RUN_ID T0 -> waits until the run's status says processing
  local run="$1" t0="$2" deadline tc=0 info life cid cst st
  deadline=$((t0 + START_TIMEOUT_S))
  while :; do
    info="$(run_info "$run")"
    life="$(jq -r .life <<<"$info")"
    cid="$(jq -r '.cluster_id // empty' <<<"$info")"
    case "$life" in TERMINATED | TERMINATING | INTERNAL_ERROR | SKIPPED)
      die "run $run ended before processing: $(jq -c '{life, result, msg, url}' <<<"$info")" ;;
    esac
    if [ "$tc" = 0 ] && [ -n "$cid" ]; then
      cst="$(cluster_state "$cid")"
      [ "$cst" = RUNNING ] && tc="$(now_s)" && log "cluster $cid RUNNING after $((tc - t0)) s"
    fi
    st="$(status_for "$run")"
    if jq -e '.processing == true' >/dev/null <<<"$st"; then
      [ "$tc" = 0 ] && tc="$(now_s)"
      record_start "$run" "$cid" "$t0" "$tc" "$st"
      log "processing after $(($(now_s) - t0)) s: $(jq -c '{state, active_tasks, queries: [.queries[] | {table, active, message}]}' <<<"$st")"
      return 0
    fi
    [ "$(now_s)" -lt "$deadline" ] || die "timeout: run $run $(jq -c '{life, msg}' <<<"$info"), status $(jq -c '{state, active_tasks}' <<<"$st")"
    sleep 5
  done
}

start() {
  local t0 ar run params
  t0="$(now_s)"
  ensure_capture
  ar="$(active_run)"
  if [ -n "$ar" ]; then
    run="$(jq -r .run_id <<<"$ar")"
    log "run $run is already active ($(jq -r .life <<<"$ar")); setting desired=run"
    set_desired run
    wait_processing "$run" "$t0"
    return 0
  fi
  set_desired run
  params='{}'
  [ -n "${D3_SINK_MODE:-}" ] && params="$(jq -nc --arg m "$D3_SINK_MODE" '{sink_mode: $m}')"
  [ -n "${D3_LOG_HOPS:-}" ] && params="$(jq -c --arg h "$D3_LOG_HOPS" '. + {log_hops: $h}' <<<"$params")"
  run="$(databricks jobs run-now --no-wait "${DBX[@]}" -o json \
    --json "$(jq -nc --argjson j "$JOB_ID" --argjson p "$params" '{job_id: $j} + (if $p == {} then {} else {job_parameters: $p} end)')" | jq -r .run_id)"
  log "started run $run of job $JOB_ID (job parameters override: $params)"
  wait_processing "$run" "$t0"
}

stop() {
  local t0 ar run cid deadline life
  t0="$(now_s)"
  ar="$(active_run)"
  if [ -z "$ar" ]; then
    log "no active run"
  else
    run="$(jq -r .run_id <<<"$ar")"
    cid="$(jq -r '.cluster_id // empty' <<<"$ar")"
    log "stopping run $run (desired=stop, cancel after ${STOP_GRACE_S}s)"
    set_desired stop
    deadline=$((t0 + STOP_GRACE_S))
    while :; do
      life="$(run_info "$run" | jq -r .life)"
      case "$life" in TERMINATED | INTERNAL_ERROR | SKIPPED) break ;; esac
      if [ "$(now_s)" -ge "$deadline" ]; then
        log "run $run still $life after ${STOP_GRACE_S}s: cancelling"
        databricks jobs cancel-run "$run" "${DBX[@]}" >/dev/null || true
        deadline=$((t0 + STOP_TIMEOUT_S))
      fi
      [ "$(now_s)" -lt $((t0 + STOP_TIMEOUT_S)) ] || die "timeout waiting for run $run to end"
      sleep 5
    done
    [ -n "$cid" ] || cid="$(run_info "$run" | jq -r '.cluster_id // empty')"
    log "run $run ended after $(($(now_s) - t0)) s: $(run_info "$run" | jq -c '{life, result, msg}')"
    if [ -n "$cid" ]; then
      while [ "$(cluster_state "$cid")" != TERMINATED ]; do
        [ "$(now_s)" -lt $((t0 + STOP_TIMEOUT_S)) ] || die "timeout waiting for cluster $cid to terminate"
        sleep 5
      done
      log "cluster $cid TERMINATED after $(($(now_s) - t0)) s"
    fi
  fi
  # Leave "run" so that a manual run from the Jobs UI starts processing; nothing is running now.
  set_desired run
}

outage_start() {
  local t0 ar run st
  t0="$(now_s)"
  ar="$(active_run)"
  [ -n "$ar" ] || die "no active run (outage-start pauses the queries of a running job)"
  run="$(jq -r .run_id <<<"$ar")"
  set_desired pause
  while :; do
    st="$(status_for "$run")"
    if jq -e '.state == "paused"' >/dev/null <<<"$st"; then
      log "queries stopped after $(($(now_s) - t0)) s; cluster stays up (run $run)"
      return 0
    fi
    [ "$(now_s)" -lt $((t0 + STOP_TIMEOUT_S)) ] || die "timeout waiting for the queries to stop: $(jq -c '{state}' <<<"$st")"
    sleep 2
  done
}

outage_end() {
  local t0 ar run
  t0="$(now_s)"
  ar="$(active_run)"
  [ -n "$ar" ] || die "no active run (use start)"
  run="$(jq -r .run_id <<<"$ar")"
  set_desired run
  # status_for only accepts a fresh status; wait for the notebook to restart the queries.
  local st deadline=$((t0 + START_TIMEOUT_S))
  while :; do
    st="$(status_for "$run")"
    if jq -e '.state == "running" and .processing == true' >/dev/null <<<"$st"; then
      log "queries processing again after $(($(now_s) - t0)) s (run $run)"
      return 0
    fi
    [ "$(now_s)" -lt "$deadline" ] || die "timeout waiting for the queries to restart: $(jq -c '{state, active_tasks}' <<<"$st")"
    sleep 2
  done
}

status() {
  local ar run="" life="" cid="" cst=NONE st='{}' state rc lb=unknown cap=unknown
  ar="$(active_run)" || { echo '{"arch":"D3","state":"error"}'; return 1; }
  if [ -n "$ar" ]; then
    run="$(jq -r .run_id <<<"$ar")"
    life="$(jq -r .life <<<"$ar")"
    cid="$(jq -r '.cluster_id // empty' <<<"$ar")"
    cst="$(cluster_state "$cid")"
    st="$(status_for "$run")"
  fi
  if [ -z "$ar" ]; then
    state=stopped; rc=3
  elif jq -e '.state == "running" and ((.queries // []) | length > 0) and all(.queries[]; .active == true)' >/dev/null <<<"$st"; then
    # "processing" (all partitions have a running task) dips for ~1-5 s at every 5-minute RTM batch boundary
    state=running; rc=0
  elif jq -e '.state == "paused"' >/dev/null <<<"$st"; then
    state=paused; rc=3
  elif jq -e '.state == "failed"' >/dev/null <<<"$st"; then
    state=failed; rc=1
  else
    state=starting; rc=1
  fi
  if command -v databricks >/dev/null 2>&1; then
    lb="$(databricks postgres get-endpoint "$EP_NAME" "${DBX[@]}" -o json 2>/dev/null | jq -r '.status.current_state // "unknown"' || echo unknown)"
  fi
  if [ -x "$CAPTURE_CONTROL" ]; then
    cap="$("$CAPTURE_CONTROL" status 2>/dev/null || true)"
    cap="$(jq -r '.state // "unknown"' <<<"${cap:-{\}}" 2>/dev/null || echo unknown)"
  fi
  jq -nc --arg s "$state" --arg run "$run" --arg life "$life" --arg cid "$cid" --arg cst "$cst" --argjson st "$st" \
    --arg lb "$lb" --arg cap "$cap" --argjson usd "$RUNNING_USD_H" --arg job "$JOB_ID" '{
      arch: "D3", component: "spark-rtm job sqllb-bench-d3-rtm (jobs compute, DBR 18 LTS)", state: $s,
      job_id: $job, run_id: (if $run == "" then null else $run end), run_state: (if $life == "" then null else $life end),
      cluster_id: (if $cid == "" then null else $cid end), cluster_state: $cst,
      sink_mode: ($st.sink_mode // null), desired: ($st.desired // null), processing: ($st.processing // false),
      active_tasks: ($st.active_tasks // null), expected_tasks: ($st.expected_tasks // null),
      queries: ($st.queries // [] | map({table, active, message, restarts})), status_ts: ($st.ts_utc // null),
      capture_state: $cap, lakebase_state: $lb,
      running_usd_h: (if $cst == "RUNNING" then $usd else 0 end), bills_while_stopped_usd_h: 0,
      note: "the job cluster bills only while a run is active (also while paused); Lakebase sqllb-d3 bills while its compute is up (scale-to-zero, 300 s); shared MSK bills under CAPTURE-MSK"}'
  return "$rc"
}

logs() {
  local ar
  ar="$(active_run)"
  [ -n "$ar" ] && run_info "$(jq -r .run_id <<<"$ar")" | jq -c '{life, url}'
  read_status | jq .
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  outage-start) outage_start ;;
  outage-end) outage_end ;;
  status) status ;;
  logs) logs ;;
  *) echo "usage: $0 {start|stop|outage-start|outage-end|status|logs}" >&2; exit 64 ;;
esac
