#!/usr/bin/env bash
# Prove that `control.sh stop` + `control.sh start` resumes D2 without a full re-snapshot.
#
#   archs/d2/restart-proof.sh   (2 source writes; result in <state>/archs/D2/restart-proof-<ts>.json)
#
# Checks, before vs after a stop/start cycle with two source writes in between:
#   lfc_start_not_full_refresh  the LFC start update has full_refresh=false and no table selection
#   no_new_lfc_snapshot         no new snapshot directory in the LFC staging volume
#                               (<staging>/snapshot/<table>/<snapshot id>), and no extractor
#                               *_snapshot_flow ran in the start update. (The applier's snapshot
#                               flow restarts on every update, but it re-lists the original
#                               snapshot directory and finds nothing new.)
#   delta_incremental_only      Delta commits after the stop are only MERGE / OPTIMIZE / DLT SETUP
#                               (metadata), touching no more rows than were written
#   sync_not_full_refresh       the sync pipeline start update has full_refresh=false
#   postgres_partitions_same    the hidden Postgres partitions behind bench.probe / bench.orders keep
#                               their OIDs (a full load swaps in a new partition)
#   sync_version_advanced       the synced tables' last processed Delta version moved forward
#   stopped_window_arrived      the two writes made while stopped arrive after start
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

[ ! -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] || die "RUN_IN_PROGRESS exists"
mssql_load_secrets
out="$D2_STATE_DIR/restart-proof-$(date -u +%Y%m%dT%H%M%SZ).json"
LFC_ID="$(lfc_pipeline_id)"
SYNC_ID="$(sync_pipeline_id)"
EP="$(lb_endpoint_name)"
HOST="$(dbx postgres get-endpoint "$EP" -o json | jq -r .status.hosts.host)"
ME="$(dbx current-user me -o json | jq -r .userName)"
STAGING="dbfs:/Volumes/$UC_CATALOG/$UC_STAGING_SCHEMA/__databricks_ingestion_gateway_staging_data-$LFC_ID/$LFC_ID/snapshot"

pg() {
  PGPASSWORD="$(dbx postgres generate-database-credential "$EP" -o json | jq -r .token)" \
    psql "host=$HOST dbname=$LB_DATABASE user=$ME sslmode=require" -At -F '|' -c "$1"
}
partitions() {
  pg "SELECT p.relname || ':' || ch.oid || ':' || n2.nspname || '.' || ch.relname FROM pg_inherits i
      JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace n ON n.oid = p.relnamespace
      JOIN pg_class ch ON ch.oid = i.inhrelid JOIN pg_namespace n2 ON n2.oid = ch.relnamespace
      WHERE n.nspname = 'bench' ORDER BY 1" | jq -R . | jq -sc .
}
snapshot_dirs() {
  local t
  for t in $(dbx fs ls "$STAGING" -o json | jq -r '.[].name'); do
    dbx fs ls "$STAGING/$t" -o json | jq -r --arg t "$t" '.[].name | select(. != "qbc_checkpoint") | "\($t)/\(.)"'
  done | jq -R . | jq -sc 'sort'
}
# Delta commits with version > $2 as [{v, op, ts, metrics}]
delta_commits() {
  dbx_sql "DESCRIBE HISTORY $UC_CATALOG.$UC_SCHEMA.$1 LIMIT 50" | jq -c --argjson after "$2" '
    .columns as $c | [.rows[] | [$c, .] | transpose | map({(.[0]): .[1]}) | add
      | {v: (.version | tonumber), op: .operation, ts: .timestamp,
         metrics: ((.operationMetrics // "{}") | fromjson? // {}
                   | with_entries(select(.key | test("numTarget|numOutputRows|numSourceRows|numDeleted|numUpdated")))) }
      | select(.v > $after)] | sort_by(.v)'
}
delta_version() { dbx_sql "DESCRIBE HISTORY $UC_CATALOG.$UC_SCHEMA.$1 LIMIT 1" | jq -r '.rows[0][0]'; }
# Proof script only (run by hand, not by the harness): get-synced-table connects
# to the Lakebase compute and wakes a suspended endpoint.
sync_version() {
  dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.$1" -o json | jq -r '.status.last_processed_commit_version // 0'
}
update_json() {
  dbx pipelines get-update "$1" "$2" -o json |
    jq -c '.update | {update_id, state, cause, full_refresh, full_refresh_selection, refresh_selection}'
}

log "before: recording state"
before="$(jq -n --argjson parts "$(partitions)" --argjson snaps "$(snapshot_dirs)" \
  --argjson dp "$(delta_version probe)" --argjson dor "$(delta_version orders)" \
  --argjson sp "$(sync_version probe)" --argjson so "$(sync_version orders)" \
  '{recorded_utc: (now | todate), partitions: $parts, lfc_snapshot_dirs: $snaps,
    delta_version: {probe: $dp, orders: $dor}, sync_processed_version: {probe: $sp, orders: $so}}')"
printf '%s\n' "$before" >"${out%.json}.before.json"
log "before: $(jq -c . <<<"$before")"

log "stop"
"$D2_DIR/control.sh" stop >/dev/null
stopped_at="$(date -u +%FT%TZ)"

pid=$((9000000000000 + ($(date +%s) % 10000000) * 100 + 99))
log "writes while stopped: insert probe $pid, update orders 9100000002"
sqlcmd_as bench_writer "$SRC_DB" -Q "SET NOCOUNT ON;
  INSERT dbo.probe(probe_id,run_id,op_seq,client_sent_utc,db_commit_utc,payload)
    VALUES ($pid,'d2-restart-proof',0,SYSUTCDATETIME(),SYSUTCDATETIME(),'written while D2 stopped');
  UPDATE dbo.orders SET version = version + 1, status = 'restarted', updated_utc = SYSUTCDATETIME() WHERE order_id = 9100000002;" </dev/null
written_at="$(date -u +%FT%TZ)"
order_version="$(sql_val bench_writer "$SRC_DB" "SELECT version FROM dbo.orders WHERE order_id = 9100000002")"
sleep 30 # nothing can arrive while both pipelines are stopped
seen_stopped="$(pg "SELECT count(*) FROM bench.probe WHERE probe_id = $pid")"

log "start"
start_t=$(date +%s)
"$D2_DIR/control.sh" start >/dev/null
lfc_update="$(dbx pipelines get "$LFC_ID" -o json | jq -r '.latest_updates[0].update_id')"
sync_update="$(dbx pipelines get "$SYNC_ID" -o json | jq -r '.latest_updates[0].update_id')"

log "waiting for the stopped-window writes in Lakebase"
arrived="" got=""
for _ in $(seq 1 120); do
  got="$(pg "SELECT (SELECT count(*) FROM bench.probe WHERE probe_id = $pid) || ':' ||
             (SELECT version FROM bench.orders WHERE order_id = 9100000002)")"
  if [ "$got" = "1:$order_version" ]; then arrived="$(date -u +%FT%TZ)"; break; fi
  sleep 5
done
[ -n "$arrived" ] || die "stopped-window writes not visible after 10 min ($got)"
catchup_s=$(($(date +%s) - start_t))
sleep 20 # let the sync pipeline record its processed version

log "after: collecting evidence"
lfc_events="$(dbx pipelines list-pipeline-events "$LFC_ID" --max-results 250 -o json |
  jq -c --arg u "$lfc_update" '[.[] | select(.origin.update_id == $u)]')"
extractor_snapshot_events="$(jq '[.[] | select((.origin.flow_name // "") | test("^extractor_.*snapshot"))] | length' <<<"$lfc_events")"
extractor_msgs="$(jq -c '[.[] | select(.message | test("snapshots are pending|Snapshot|snapshot has"))] | map(.message) | unique' <<<"$lfc_events")"
after="$(jq -n --argjson parts "$(partitions)" --argjson snaps "$(snapshot_dirs)" \
  --argjson sp "$(sync_version probe)" --argjson so "$(sync_version orders)" \
  '{recorded_utc: (now | todate), partitions: $parts, lfc_snapshot_dirs: $snaps,
    sync_processed_version: {probe: $sp, orders: $so}}')"

jq -n --argjson before "$before" --argjson after "$after" --arg stopped "$stopped_at" --arg written "$written_at" \
  --arg arrived "$arrived" --argjson catchup "$catchup_s" --argjson seen "$seen_stopped" --argjson pid "$pid" \
  --argjson lfc "$(update_json "$LFC_ID" "$lfc_update")" --argjson sync "$(update_json "$SYNC_ID" "$sync_update")" \
  --argjson xsnap "$extractor_snapshot_events" --argjson xmsgs "$extractor_msgs" \
  --argjson hp "$(delta_commits probe "$(jq .delta_version.probe <<<"$before")")" \
  --argjson ho "$(delta_commits orders "$(jq .delta_version.orders <<<"$before")")" '
  ($hp + $ho) as $commits
  | {stopped_utc: $stopped, writes_while_stopped_utc: $written, writes: ["insert probe \($pid)", "update orders 9100000002"],
     visible_while_stopped: $seen, arrived_after_start_utc: $arrived, start_to_visible_s: $catchup,
     lfc_start_update: $lfc, sync_start_update: $sync,
     extractor_snapshot_flow_events_in_start_update: $xsnap, extractor_messages: $xmsgs,
     delta_commits_after_stop: {probe: $hp, orders: $ho}, before: $before, after: $after}
  | .verdict = {
      lfc_start_not_full_refresh: ((($lfc.full_refresh // false) | not) and (($lfc.full_refresh_selection // []) | length == 0)),
      no_new_lfc_snapshot: ($before.lfc_snapshot_dirs == $after.lfc_snapshot_dirs and $xsnap == 0),
      delta_incremental_only: (($commits | all(.op as $o | ["MERGE", "OPTIMIZE", "DLT SETUP"] | index($o)))
        and (([$commits[] | select(.op == "MERGE") | (.metrics.numTargetRowsInserted // "0" | tonumber) + (.metrics.numTargetRowsUpdated // "0" | tonumber)] | add // 0) <= 2)),
      sync_not_full_refresh: (($sync.full_refresh // false) | not),
      postgres_partitions_same: ($before.partitions == $after.partitions),
      sync_version_advanced: (($after.sync_processed_version.probe > $before.sync_processed_version.probe)
                              and ($after.sync_processed_version.orders > $before.sync_processed_version.orders)),
      stopped_window_arrived: ($seen == 0)}
  | .verdict.pass = (.verdict | to_entries | all(.value))' >"$out"
jq -c '{verdict, start_to_visible_s, arrived_after_start_utc}' "$out"
log "wrote $out"
