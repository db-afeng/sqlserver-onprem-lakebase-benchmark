#!/usr/bin/env bash
# Arch D2 control (idempotent).
#
#   control.sh start           start the LFC pipeline and the synced-table pipeline (incremental, never a full refresh)
#   control.sh stop            stop both pipelines (Lakebase then suspends on its own after 300 s idle)
#   control.sh status          one JSON line (pipeline + endpoint APIs only; never wakes Lakebase)
#   control.sh status --tables also synced-table states (get-synced-table WAKES a suspended Lakebase)
#   control.sh stop-apply      stop only the synced-table pipeline (the Lakebase writer; LFC keeps landing Delta)
#   control.sh start-apply     start only the synced-table pipeline
#   control.sh stop-capture    stop only the LFC pipeline (SQL Server CT backlog accumulates)
#   control.sh start-capture   start only the LFC pipeline
#   control.sh runmode [default|speed]   show or set the LFC continuous run mode (tuned variant = speed)
#
# "start" uses start-update with full_refresh=false: both pipelines resume from
# their checkpoints (LFC from the stored CT version, the sync from the last
# processed Delta commit version), so nothing is re-snapshotted.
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

pipeline_state() { dbx pipelines get "$1" -o json | jq -r '.state // "UNKNOWN"'; }

latest_update() {
  dbx pipelines get "$1" -o json | jq -c '(.latest_updates // [])[0] // {} | {update_id, state}'
}

# Pipeline ids: discovered (by name / synced table) and cached.
resolve_ids() {
  LFC_ID="$(ids_get lfc_pipeline_id)"
  [ -n "$LFC_ID" ] || { LFC_ID="$(lfc_pipeline_id)"; [ -z "$LFC_ID" ] || ids_set lfc_pipeline_id "$LFC_ID"; }
  SYNC_ID="$(ids_get sync_pipeline_id)"
  [ -n "$SYNC_ID" ] || { SYNC_ID="$(sync_pipeline_id)"; [ -z "$SYNC_ID" ] || ids_set sync_pipeline_id "$SYNC_ID"; }
}

stop_pipeline() {
  local id="$1" label="$2" st i
  [ -n "$id" ] || { log "$label: no pipeline"; return 0; }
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

# Start a continuous pipeline update without full refresh, then wait until the
# update reaches RUNNING (or the pipeline is RUNNING with an active update).
start_pipeline() {
  local id="$1" label="$2" st up i
  [ -n "$id" ] || die "$label: no pipeline (run archs/d2/setup.sh first)"
  st="$(pipeline_state "$id")"
  up="$(latest_update "$id" | jq -r '.state // ""')"
  if [ "$st" = RUNNING ] && [ "$up" = RUNNING ]; then log "$label $id already RUNNING"; return 0; fi
  if [ "$st" = IDLE ]; then
    log "$label $id: starting (full_refresh=false)"
    dbx pipelines start-update "$id" --json '{"full_refresh": false, "cause": "API_CALL"}' -o json |
      jq -c '{update_id}' >&2 || dbx pipelines start-update "$id" --json '{"full_refresh": false}' -o json | jq -c '{update_id}' >&2
  fi
  for i in $(seq 1 $((WAIT_S / 5))); do
    up="$(latest_update "$id" | jq -r '.state // ""')"
    case "$up" in
      RUNNING) log "$label $id update RUNNING"; return 0 ;;
      FAILED | CANCELED) log "$label $id update $up (continuous pipelines retry on failure)" ;;
    esac
    [ "$i" -gt 0 ] && sleep 5
  done
  die "$label $id update not RUNNING after ${WAIT_S}s (last: $up)"
}

cmd_status() {
  resolve_ids
  local lfc='{}' sync='{}' ep lbj probe orders
  if [ -n "$LFC_ID" ]; then
    lfc="$(dbx pipelines get "$LFC_ID" -o json | jq -c --arg k 'pipelines.managedIngestion.continuous.runMode' '{
      pipeline_id, state, health,
      run_mode: (if (.spec.configuration // {})[$k] == "SPEED" then "speed" else "default" end),
      update: ((.latest_updates // [])[0] // {} | {update_id, state})}')"
  fi
  if [ -n "$SYNC_ID" ]; then
    sync="$(dbx pipelines get "$SYNC_ID" -o json | jq -c '{pipeline_id, state, update: ((.latest_updates // [])[0] // {} | {update_id, state})}')"
  fi
  # get-synced-table wakes a suspended Lakebase endpoint (IDLE -> ACTIVE within
  # 10 s, seen 2026-12-23), so table states are only read with --tables.
  probe=null orders=null
  if [ "${1:-}" = --tables ]; then
    probe="$(dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.probe" -o json 2>/dev/null |
      jq -c '{state: .status.detailed_state, last_sync_time: .status.last_sync_time, version: .status.last_processed_commit_version}' || echo null)"
    orders="$(dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.orders" -o json 2>/dev/null |
      jq -c '{state: .status.detailed_state, last_sync_time: .status.last_sync_time, version: .status.last_processed_commit_version}' || echo null)"
  fi
  ep="$(lb_endpoint_name)"
  lbj="$(dbx postgres get-endpoint "$ep" -o json 2>/dev/null | jq -c '{endpoint: .name, state: .status.current_state,
    min_cu: .status.autoscaling_limit_min_cu, max_cu: .status.autoscaling_limit_max_cu, suspend: .status.suspend_timeout_duration}' || echo null)"
  jq -nc --argjson lfc "$lfc" --argjson sync "$sync" --argjson probe "${probe:-null}" --argjson orders "${orders:-null}" \
    --argjson lb "${lbj:-null}" '{arch: "D2", ts: (now | todate),
      running: (($lfc.state // "") == "RUNNING" or ($sync.state // "") == "RUNNING"),
      lfc: $lfc, sync: ($sync + {tables: {probe: $probe, orders: $orders}}), lakebase: $lb}'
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
  if [ "$was" = RUNNING ]; then start_pipeline "$LFC_ID" "LFC"; else sleep 10; stop_pipeline "$LFC_ID" "LFC"; fi
}

case "${1:-}" in
  start) resolve_ids; start_pipeline "$LFC_ID" "LFC"; start_pipeline "$SYNC_ID" "sync"; cmd_status ;;
  stop) resolve_ids; stop_pipeline "$SYNC_ID" "sync"; stop_pipeline "$LFC_ID" "LFC"; cmd_status ;;
  status) cmd_status "${2:-}" ;;
  stop-apply) resolve_ids; stop_pipeline "$SYNC_ID" "sync" ;;
  start-apply) resolve_ids; start_pipeline "$SYNC_ID" "sync" ;;
  stop-capture) resolve_ids; stop_pipeline "$LFC_ID" "LFC" ;;
  start-capture) resolve_ids; start_pipeline "$LFC_ID" "LFC" ;;
  runmode) cmd_runmode "${2:-}" ;;
  *) sed -n '2,16p' "$0" >&2; exit 2 ;;
esac
