#!/usr/bin/env bash
# Arch D2 control (idempotent). Harness contract: harness/templates/control.sh.
#
#   control.sh start           start the LFC pipeline and the synced-table pipeline (incremental, never a full
#                              refresh); returns once both pipelines' flows for probe and orders are RUNNING.
#                              A pipeline that was already running is checked from its latest update instead.
#   control.sh stop            stop both pipelines (Lakebase then suspends on its own after 300 s idle)
#   control.sh status          one JSON line; exit 0 running, 3 stopped, 1 error. Uses only the pipelines API
#                              and `postgres get-endpoint`, so it never wakes a suspended Lakebase
#   control.sh status --tables also synced-table states (get-synced-table WAKES a suspended Lakebase; manual use only)
#   control.sh stop-apply      stop only the synced-table pipeline (the Lakebase writer; LFC keeps landing Delta)
#   control.sh start-apply     start only the synced-table pipeline        (aliases: outage-start / outage-end)
#   control.sh stop-capture    stop only the LFC pipeline (SQL Server CT backlog accumulates)
#   control.sh start-capture   start only the LFC pipeline
#   control.sh runmode [default|speed]   show or set the LFC continuous run mode (tuned variant = speed)
#   control.sh preflight       NCC rule ESTABLISHED, NLB target healthy, CT intact on bench_ct (read-only)
#
# "start" uses start-update with full_refresh=false: both pipelines resume from
# their checkpoints (LFC from the stored CT version, the sync from the last
# processed Delta commit version), so nothing is re-snapshotted.
#
# Nothing here except `status --tables` calls `databricks postgres
# get-synced-table`: it connects to the Lakebase compute and wakes a suspended
# endpoint. start, stop, stop-/start-apply, outage-*, stop-/start-capture,
# runmode, preflight and plain status use the pipelines API (sync pipeline id
# from <state>/archs/D2/ids.json, the setup outputs or the pipeline list by name)
# and `postgres get-endpoint`. tests/test-control-no-wake.sh checks this.
set -euo pipefail

# Runs from the repo (archs/d2/) or from its copy in <state>/archs/D2/. The copy
# finds the repo through D2_REPO or the "repo" file written next to it by
# `archs/d2/setup.sh install-state` (one checkout path per line, first match wins).
here="$(cd "$(dirname "$0")" && pwd)"
d2_lib="$here/lib.sh"
if [ ! -f "$d2_lib" ]; then
  d2_lib=""
  while IFS= read -r repo; do
    if [ -n "$repo" ] && [ -f "$repo/archs/d2/lib.sh" ]; then d2_lib="$repo/archs/d2/lib.sh"; break; fi
  done < <(printf '%s\n' "${D2_REPO:-}"; cat "$here/repo" 2>/dev/null || true)
  [ -n "$d2_lib" ] || { echo "control.sh: can't find archs/d2/lib.sh (set D2_REPO to a checkout)" >&2; exit 1; }
fi
# shellcheck source=lib.sh
. "$d2_lib"

WAIT_S="${D2_WAIT_S:-900}"
POLL_S="${D2_POLL_S:-5}"
# A pipeline found already RUNNING whose update is at least this old (and not
# UNHEALTHY) counts as applying without reading events: flows reach RUNNING
# about 1.5-2 min after an update is created.
START_GRACE_S="${D2_START_GRACE_S:-300}"
# Flows that carry changes for probe and orders, per pipeline (regex on the
# event's origin.flow_name), e.g.
#   lakebase_sqlserver_catalog.sqllb_d2.applier_lakebase_sqlserver_catalog_sqllb_d2_probe_cdc_flow
#   databricks_postgres_bench_probe_5de46d5f_72a2_47b8_8be9_276d558e97e2
LFC_FLOW_RE='applier_.*_(probe|orders)_cdc_flow$'
SYNC_FLOW_RE="^databricks_postgres_${LB_SCHEMA}_(probe|orders)_"

pipeline_state() { dbx pipelines get "$1" -o json | jq -r '.state // "UNKNOWN"'; }

# Latest update of pipeline $1 straight from `pipelines get` (latest_updates[0]):
# "<update_id> <state> <creation_time> <age_s> <health>", one line.
latest_update() {
  dbx pipelines get "$1" -o json | jq -r '((.latest_updates // [])[0] // {}) as $u
    | ($u.creation_time // "") as $c
    | [($u.update_id // "-"), ($u.state // "-"), (if $c == "" then "-" else $c end),
       (if $c == "" then 0 else (now - ($c | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601)) | floor end),
       (.health // "-")] | join(" ")'
}

# Pipeline ids, without ever calling get-synced-table (lib.sh: sync_pipeline_id).
resolve_ids() {
  LFC_ID="$(ids_get lfc_pipeline_id)"
  [ -n "$LFC_ID" ] || { LFC_ID="$(lfc_pipeline_id)"; [ -z "$LFC_ID" ] || ids_set lfc_pipeline_id "$LFC_ID"; }
  SYNC_ID="$(sync_pipeline_id)"
  [ -z "$SYNC_ID" ] || [ -n "$(ids_get sync_pipeline_id)" ] || ids_set sync_pipeline_id "$SYNC_ID"
}

stop_pipeline() {
  local id="$1" label="$2" st i
  [ -n "$id" ] || { log "$label: pipeline id unknown, nothing to stop"; return 0; }
  st="$(pipeline_state "$id")"
  if [ "$st" = IDLE ]; then log "$label $id already IDLE"; return 0; fi
  log "$label $id: $st -> stopping"
  dbx pipelines stop "$id" --no-wait -o json >/dev/null 2>&1 || dbx pipelines stop "$id" -o json >/dev/null
  for i in $(seq 1 $((WAIT_S / 5))); do
    st="$(pipeline_state "$id")"
    [ "$st" = IDLE ] && { log "$label $id IDLE"; return 0; }
    [ "$i" -gt 0 ] && sleep 5
  done
  die "$label $id still $st after ${WAIT_S}s"
}

# Number of tables (probe, orders) whose newest flow message in update $2 of
# pipeline $1 says RUNNING ($3: flow-name regex). Reads only events since the
# update was created ($4), newest first, at most 1000: used for an update this
# call started or one still inside START_GRACE_S, so its flow transitions are
# well within that window whatever the pipeline's history.
flows_running() {
  dbx pipelines list-pipeline-events "$1" --filter "timestamp >= '$4'" --max-results 250 --limit 1000 -o json 2>/dev/null |
    jq --arg u "$2" --arg re "$3" '[.[] | select(.origin.update_id == $u and .event_type == "flow_progress")
      | select((.origin.flow_name // "") | test($re))
      | {t: (.origin.flow_name | capture("_(?<t>probe|orders)_").t), running: (.message | test(" is RUNNING"))}]
      | reduce .[] as $e ({}; if has($e.t) then . else . + {($e.t): $e.running} end)
      | [.[] | select(.)] | length' || echo 0
}

# Start a continuous pipeline update without full refresh, then wait until its
# probe and orders flows are RUNNING (= applying changes), not just the update.
# Already running: latest_updates[0] RUNNING, at least START_GRACE_S old and the
# pipeline not UNHEALTHY is enough (no event scan, so a long-running update
# whose flow-start events are hours back still returns at once). A younger or
# UNHEALTHY update falls through to the event check.
start_pipeline() {
  local id="$1" label="$2" re="$3" st uid="" up="" created age health n i started=false
  [ -n "$id" ] || die "$label: pipeline id unknown (run archs/d2/setup.sh first)"
  st="$(pipeline_state "$id")"
  if [ "$st" = IDLE ]; then
    log "$label $id: starting (full_refresh=false)"
    dbx pipelines start-update "$id" --json '{"full_refresh": false, "cause": "API_CALL"}' -o json |
      jq -c '{update_id}' >&2 || dbx pipelines start-update "$id" --json '{"full_refresh": false}' -o json | jq -c '{update_id}' >&2
    started=true
  fi
  for i in $(seq 1 $((WAIT_S / POLL_S))); do
    read -r uid up created age health < <(latest_update "$id") || true
    case "$up" in
      RUNNING)
        if [ "$started" = false ] && [ "$health" != UNHEALTHY ] && [ "$age" -ge "$START_GRACE_S" ]; then
          log "$label $id already running: update ${uid:0:8} RUNNING since $created (${age}s), health $health"
          return 0
        fi
        n="$(flows_running "$id" "$uid" "$re" "$created")"
        if [ "$n" -ge 2 ]; then log "$label $id update ${uid:0:8} RUNNING, probe+orders flows RUNNING"; return 0; fi
        ;;
      FAILED | CANCELED) log "$label $id update ${uid:0:8} $up (continuous pipelines retry on failure)" ;;
    esac
    [ "$i" -gt 0 ] && sleep "$POLL_S"
  done
  die "$label $id not applying after ${WAIT_S}s (update ${uid:-?} ${up:-?})"
}

# Prints one JSON line; sets STATUS_RUNNING (true if either pipeline is RUNNING).
STATUS_RUNNING=false
cmd_status() {
  resolve_ids
  local lfc='{"pipeline_id": null, "state": "UNKNOWN"}' sync='{"pipeline_id": null, "state": "UNKNOWN"}' ep lbj probe orders
  if [ -n "$LFC_ID" ]; then
    lfc="$(dbx pipelines get "$LFC_ID" -o json | jq -c --arg k 'pipelines.managedIngestion.continuous.runMode' '{
      pipeline_id, state, health,
      run_mode: (if (.spec.configuration // {})[$k] == "SPEED" then "speed" else "default" end),
      update: ((.latest_updates // [])[0] // {} | {update_id, state})}')"
  fi
  if [ -n "$SYNC_ID" ]; then
    sync="$(dbx pipelines get "$SYNC_ID" -o json | jq -c '{pipeline_id, state, update: ((.latest_updates // [])[0] // {} | {update_id, state})}')"
  fi
  # get-synced-table connects to the Lakebase compute and wakes a suspended
  # endpoint (IDLE -> ACTIVE in 3-10 s, seen in D2 and D5), so table states are
  # read only with --tables, which is for manual use; the harness never passes it.
  probe=null orders=null
  if [ "${1:-}" = --tables ]; then
    probe="$(dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.probe" -o json 2>/dev/null |
      jq -c '{state: .status.detailed_state, last_sync_time: .status.last_sync_time, version: .status.last_processed_commit_version}' || echo null)"
    orders="$(dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.orders" -o json 2>/dev/null |
      jq -c '{state: .status.detailed_state, last_sync_time: .status.last_sync_time, version: .status.last_processed_commit_version}' || echo null)"
  fi
  # Lakebase state from get-endpoint (control plane; doesn't wake the compute).
  ep="$(lb_endpoint_name)"
  lbj="$(dbx postgres get-endpoint "$ep" -o json 2>/dev/null | jq -c '{endpoint: .name, state: .status.current_state,
    min_cu: .status.autoscaling_limit_min_cu, max_cu: .status.autoscaling_limit_max_cu, suspend: .status.suspend_timeout_duration}' || echo null)"
  local line
  line="$(jq -nc --argjson lfc "$lfc" --argjson sync "$sync" --argjson probe "${probe:-null}" --argjson orders "${orders:-null}" \
    --argjson lb "${lbj:-null}" '{arch: "D2", ts: (now | todate),
      running: (($lfc.state // "") == "RUNNING" or ($sync.state // "") == "RUNNING"),
      applying: (($lfc.state // "") == "RUNNING" and ($sync.state // "") == "RUNNING"),
      lfc: $lfc, sync: ($sync + {tables: {probe: $probe, orders: $orders}}), lakebase: $lb}')"
  echo "$line"
  STATUS_RUNNING="$(jq -r .running <<<"$line")"
}

cmd_runmode() {
  resolve_ids
  local want="${1:-}" cur
  cur="$(python3 -I "$D2_DIR/d2ctl.py" run-mode)"
  if [ -z "$want" ]; then echo "$cur"; return 0; fi
  case "$want" in default | speed) ;; *) die "run mode must be default or speed" ;; esac
  if [ "$cur" = "$want" ]; then log "LFC run mode already $want"; return 0; fi
  local was
  was="$(pipeline_state "$LFC_ID")"
  # Stop first so the edit applies cleanly, then resume only if it was running.
  stop_pipeline "$LFC_ID" "LFC"
  python3 -I "$D2_DIR/d2ctl.py" pipeline-apply --run-mode "$want" >/dev/null
  log "LFC run mode $cur -> $want"
  # Editing a continuous pipeline starts an update by itself (seen 2026-12-23):
  # wait for it if the pipeline was running, otherwise stop it again.
  if [ "$was" = RUNNING ]; then start_pipeline "$LFC_ID" "LFC" "$LFC_FLOW_RE"; else sleep 10; stop_pipeline "$LFC_ID" "LFC"; fi
}

# Read-only checks of the shared path and the source (no Lakebase access).
cmd_preflight() {
  local ok=true ncc rule nlb tg ct
  ncc="$(jq -r '.ncc_id.value // empty' "$SQLLB_STATE_DIR/outputs/arch-d2.json" 2>/dev/null || true)"
  rule="$(jq -r '.private_endpoint_rule_id.value // empty' "$SQLLB_STATE_DIR/outputs/arch-d2.json" 2>/dev/null || true)"
  rule="$( [ -n "$ncc" ] && [ -n "$rule" ] && dbx_account account network-connectivity get-private-endpoint-rule "$ncc" "$rule" -o json 2>/dev/null |
    jq -r '.connection_state // "UNKNOWN"' || echo UNKNOWN)"
  [ "$rule" = ESTABLISHED ] || ok=false
  tg="$(awsb elbv2 describe-target-groups --names sqllb-bench-sqlserver --query 'TargetGroups[0].TargetGroupArn' --output text 2>/dev/null || true)"
  nlb="$( [ -n "$tg" ] && awsb elbv2 describe-target-health --target-group-arn "$tg" --query 'TargetHealthDescriptions[0].TargetHealth.State' --output text 2>/dev/null || echo unknown)"
  [ "$nlb" = healthy ] || ok=false
  mssql_load_secrets
  ct="$(d2_sql_sa "$SRC_DB" -h -1 -W -s '|' -Q "SET NOCOUNT ON;
    SELECT CONCAT(retention_period, ' ', retention_period_units_desc, '|', is_auto_cleanup_on, '|',
      (SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id IN (OBJECT_ID('dbo.probe'), OBJECT_ID('dbo.orders'))))
    FROM sys.change_tracking_databases WHERE database_id = DB_ID();" </dev/null 2>/dev/null | head -1 | tr -d '\r' || true)"
  case "$ct" in "2 DAYS|1|2") ;; *) ok=false ;; esac
  jq -nc --arg rule "$rule" --arg nlb "$nlb" --arg ct "$ct" --argjson ok "$ok" \
    '{arch: "D2", preflight_ok: $ok, ncc_rule: $rule, nlb_target: $nlb,
      bench_ct_change_tracking: ($ct | split("|") | {retention: .[0], auto_cleanup: (.[1] == "1"), tracked_tables: (.[2] // "0" | tonumber? // 0)})}'
  [ "$ok" = true ]
}

case "${1:-}" in
  start) resolve_ids; start_pipeline "$LFC_ID" "LFC" "$LFC_FLOW_RE"; start_pipeline "$SYNC_ID" "sync" "$SYNC_FLOW_RE"; cmd_status ;;
  stop) resolve_ids; stop_pipeline "$SYNC_ID" "sync"; stop_pipeline "$LFC_ID" "LFC"; cmd_status ;;
  status) cmd_status "${2:-}"; [ "$STATUS_RUNNING" = true ] || exit 3 ;;
  stop-apply | outage-start) resolve_ids; stop_pipeline "$SYNC_ID" "sync" ;;
  start-apply | outage-end) resolve_ids; start_pipeline "$SYNC_ID" "sync" "$SYNC_FLOW_RE" ;;
  stop-capture) resolve_ids; stop_pipeline "$LFC_ID" "LFC" ;;
  start-capture) resolve_ids; start_pipeline "$LFC_ID" "LFC" "$LFC_FLOW_RE" ;;
  runmode) cmd_runmode "${2:-}" ;;
  preflight) cmd_preflight ;;
  *) sed -n '2,20p' "$0" >&2; exit 64 ;;
esac
