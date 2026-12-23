#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
. scripts/lib/mssql.sh

mssql_load_secrets

STATE_FILE="$SQLLB_STATE_DIR/archs/X3/source-state.json"
RESTORE_EVIDENCE="$SQLLB_STATE_DIR/outputs/onprem-capture-restored.json"
PASS1_EVIDENCE="$SQLLB_STATE_DIR/outputs/onprem-capture-restored-pass1.json"
LAST_STOP_FILE="$SQLLB_STATE_DIR/archs/X3/last-stop.json"

check_deadline() {
  if [ "${X3_STOP_DEADLINE_EPOCH:-0}" -gt 0 ] && [ "$(date +%s)" -ge "$X3_STOP_DEADLINE_EPOCH" ]; then
    echo "X3 source restore deadline exceeded" >&2
    return 1
  fi
}

require_deadline_budget() {
  local seconds="$1"
  if [ "${X3_STOP_DEADLINE_EPOCH:-0}" -gt 0 ] && [ "$(($(date +%s) + seconds))" -ge "$X3_STOP_DEADLINE_EPOCH" ]; then
    echo "not enough X3 stop budget remaining for another restore pass" >&2
    return 1
  fi
}

source_status_json() {
  SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
    "$SQLCMD" -C -S localhost -U sa -d master -b -I -y 0 -Y 0 <<'SQL' |
SET NOCOUNT ON;
DECLARE @json nvarchar(max);
SELECT @json = (
  SELECT
    CASE WHEN EXISTS (SELECT 1 FROM sys.databases WHERE name = N'bench_cdc' AND is_published = 1) THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS is_published,
    CASE WHEN DB_ID(N'distribution') IS NOT NULL THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS distribution_db_exists,
    CASE WHEN EXISTS (SELECT 1 FROM sys.servers WHERE is_distributor = 1) THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS distributor_exists,
    CASE WHEN EXISTS (
      SELECT 1
      FROM bench_cdc.sys.objects o
      JOIN bench_cdc.sys.schemas s ON s.schema_id = o.schema_id
      WHERE s.name = N'dbo' AND o.name = N'awsdms_truncation_safeguard' AND o.type = N'U'
    ) THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS safeguard_exists,
    CASE WHEN EXISTS (
      SELECT 1
      FROM bench_cdc.sys.objects o
      JOIN bench_cdc.sys.schemas s ON s.schema_id = o.schema_id
      WHERE s.name = N'dbo' AND o.name = N'syspublications' AND o.type = N'U'
    ) THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS dms_publication_exists
  FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
SELECT @json;
SQL
    python3 -c 'import sys; print("".join(line.strip() for line in sys.stdin if line.strip().startswith("{")))'
}

source_dirty() {
  local live
  if [ -f "$STATE_FILE" ]; then
    return 0
  fi
  live="$(source_status_json)"
  LIVE_JSON="$live" STATE_FILE="$STATE_FILE" python3 - <<'PY'
import json
import os
import sys

live = json.loads(os.environ["LIVE_JSON"])
dirty = os.path.exists(os.environ["STATE_FILE"]) or any(bool(live.get(k)) for k in [
    "is_published",
    "distribution_db_exists",
    "distributor_exists",
    "safeguard_exists",
    "dms_publication_exists",
])
sys.exit(0 if dirty else 10)
PY
}

capture_settings_json() {
  SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
    "$SQLCMD" -C -S localhost -U sa -d master -b -I -y 0 -Y 0 <<'SQL' |
SET NOCOUNT ON;
SELECT (
  SELECT pollinginterval, maxtrans, maxscans, continuous
  FROM msdb.dbo.cdc_jobs
  WHERE database_id = DB_ID(N'bench_cdc')
    AND job_type = N'capture'
  FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
SQL
    python3 -c 'import sys; print("".join(line.strip() for line in sys.stdin if line.strip().startswith("{")))'
}

save_capture_settings() {
  mkdir -p "$(dirname "$STATE_FILE")"
  if [ -f "$STATE_FILE" ]; then
    echo "source state already exists: $STATE_FILE" >&2
    return 0
  fi
  local raw
  raw="$(
    SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
      "$SQLCMD" -C -S localhost -U sa -d master -b -I -y 0 -Y 0 <<'SQL' |
SET NOCOUNT ON;
SELECT (
  SELECT SYSUTCDATETIME() AS saved_utc,
         pollinginterval,
         maxtrans,
         maxscans,
         continuous
  FROM msdb.dbo.cdc_jobs
  WHERE database_id = DB_ID(N'bench_cdc')
    AND job_type = N'capture'
  FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
SQL
      python3 -c 'import sys; print("".join(line.strip() for line in sys.stdin if line.strip().startswith("{")))'
  )"
  [ -n "$raw" ] || { echo "no capture job settings to save" >&2; return 1; }
  printf '%s\n' "$raw" >"$STATE_FILE"
}

check_run_window_cdc_errors() {
  local saved_utc="$1" restore_started_utc="$2" new_cdc_errors
  if [ -z "$saved_utc" ]; then
    return 0
  fi
  new_cdc_errors="$(
    SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
      "$SQLCMD" -C -S localhost -U sa -d bench_cdc -b -I -W -h -1 <<SQL | tr -d '[:space:]'
SET NOCOUNT ON;
DECLARE @saved_utc datetime2(7) = CONVERT(datetime2(7), N'$saved_utc', 127);
DECLARE @restore_started_utc datetime2(7) = CONVERT(datetime2(7), N'$restore_started_utc', 127);
SELECT COUNT(*)
FROM sys.dm_cdc_errors
WHERE entry_time >= @saved_utc
  AND entry_time < @restore_started_utc
  AND error_number <> 18752;
SQL
  )"
  if [ "$new_cdc_errors" != "0" ]; then
    echo "CDC errors recorded during X3 run window: $new_cdc_errors" >&2
    return 1
  fi
}

require_restore_scan_advanced() {
  local evidence_file="$1"
  if [ "$(jq -r '.log_scan_sessions_advanced' "$evidence_file")" != "true" ]; then
    echo "CDC log scan sessions did not advance after capture job restore" >&2
    return 1
  fi
}

wait_x3_dms_sessions_gone() {
  local deadline count
  deadline=$(($(date +%s) + ${X3_DMS_SESSION_DRAIN_DEADLINE_SECONDS:-120}))
  while true; do
    count="$(
      SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
        "$SQLCMD" -C -S localhost -U sa -d master -b -I -W -h -1 <<'SQL' | tr -d '[:space:]'
SET NOCOUNT ON;
SELECT COUNT(*)
FROM sys.dm_exec_sessions
WHERE login_name = N'x3_dms';
SQL
    )"
    [ "$count" = "0" ] && return 0
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "timed out waiting for x3_dms SQL Server sessions to drain; remaining=$count" >&2
      return 1
    fi
    sleep 5
    check_deadline || return 1
  done
}

enable_source() {
  if [ "${X3_ALLOW_SOURCE_ENABLE:-0}" != "1" ]; then
    echo "refusing direct x3-source enable; use archs/x3/control.sh prepare" >&2
    return 1
  fi
  save_capture_settings
  scripts/x3-setup-distributor.sh
}

disable_source() {
  local polling maxtrans maxscans continuous has_saved_state saved_utc restore_started_utc live dirty_rc current_settings
  polling=""
  maxtrans=500
  maxscans=10
  continuous=1
  has_saved_state=0
  saved_utc=""
  if [ -f "$STATE_FILE" ]; then
    has_saved_state=1
    saved_utc="$(jq -r '.saved_utc // empty' "$STATE_FILE")"
    polling="$(jq -r '.pollinginterval // 5' "$STATE_FILE")"
    maxtrans="$(jq -r '.maxtrans // 500' "$STATE_FILE")"
    maxscans="$(jq -r '.maxscans // 10' "$STATE_FILE")"
    continuous="$(jq -r 'if .continuous == false then 0 else 1 end' "$STATE_FILE")"
  fi

  set +e
  source_dirty
  dirty_rc=$?
  set -e
  if [ "$dirty_rc" -eq 10 ]; then
    jq -cn '{source:"x3", noop:true, reason:"not prepared and no X3 source artifacts present"}'
    return 0
  fi
  if [ "$dirty_rc" -ne 0 ]; then
    echo "could not determine X3 source dirty state" >&2
    return "$dirty_rc"
  fi

  live="$(source_status_json)"
  if [ "$has_saved_state" -eq 1 ] && [ "${X3_NO_STALE_SHORTCUT:-0}" != "1" ]; then
    current_settings="$(capture_settings_json)"
    if LIVE_JSON="$live" CURRENT_SETTINGS="$current_settings" STATE_FILE="$STATE_FILE" python3 - <<'PY'
import json
import os
import sys

live = json.loads(os.environ["LIVE_JSON"])
clean_live = not any(bool(live.get(k)) for k in [
    "is_published",
    "distribution_db_exists",
    "distributor_exists",
    "safeguard_exists",
    "dms_publication_exists",
])
current = json.loads(os.environ["CURRENT_SETTINGS"] or "{}")
saved = json.load(open(os.environ["STATE_FILE"], encoding="utf-8"))
matches = all(current.get(k) == saved.get(k) for k in ["pollinginterval", "maxtrans", "maxscans", "continuous"])
sys.exit(0 if clean_live and matches else 1)
PY
    then
      restore_started_utc="$(date -u +%FT%TZ)"
      require_deadline_budget 120 || return 1
      X3_STOP_DEADLINE_EPOCH="${X3_STOP_DEADLINE_EPOCH:-0}" X3_RESTORE_LOG_BACKUP=1 scripts/x3-restore-cdc.sh "$RESTORE_EVIDENCE" >/dev/null
      require_restore_scan_advanced "$RESTORE_EVIDENCE"
      check_run_window_cdc_errors "$saved_utc" "$restore_started_utc"
      rm -f "$STATE_FILE"
      jq -cn '{source:"x3", noop:true, reason:"stale state file verified and cleared after live settings matched saved settings"}'
      return 0
    elif LIVE_JSON="$live" python3 - <<'PY'
import json, os, sys
live = json.loads(os.environ["LIVE_JSON"])
sys.exit(0 if not any(bool(live.get(k)) for k in ["is_published","distribution_db_exists","distributor_exists","safeguard_exists","dms_publication_exists"]) else 1)
PY
    then
      echo "stale X3 state file exists but live capture settings do not match saved settings; refusing to change shared source" >&2
      return 20
    fi
  fi

  restore_started_utc="$(date -u +%FT%TZ)"

  if [ "$has_saved_state" -eq 1 ]; then
    require_deadline_budget 240 || return 1
    wait_x3_dms_sessions_gone || return 1
    # First make the source clean; the final call below writes the handoff
    # evidence after saved capture settings are restored.
    X3_STOP_DEADLINE_EPOCH="${X3_STOP_DEADLINE_EPOCH:-0}" X3_RESTORE_LOG_BACKUP=0 scripts/x3-restore-cdc.sh "$PASS1_EVIDENCE" >/dev/null || return 1
    # SQL Server can keep the replication log reader connection briefly after
    # the DMS task reports stopped; poll instead of using a fixed sleep.
    wait_x3_dms_sessions_gone || return 1
    check_deadline || return 1
    SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
      "$SQLCMD" -C -S localhost -U sa -d bench_cdc -b -I <<SQL >/dev/null
SET NOCOUNT ON;
EXEC sys.sp_cdc_change_job
  @job_type = N'capture',
  @maxtrans = $maxtrans,
  @maxscans = $maxscans,
  @continuous = $continuous,
  @pollinginterval = $polling;
BEGIN TRY EXEC sys.sp_cdc_stop_job @job_type = N'capture'; END TRY BEGIN CATCH END CATCH;
WAITFOR DELAY '00:00:03';
EXEC sys.sp_cdc_start_job @job_type = N'capture';
SQL
    require_deadline_budget 120 || return 1
    X3_STOP_DEADLINE_EPOCH="${X3_STOP_DEADLINE_EPOCH:-0}" X3_RESTORE_LOG_BACKUP=1 scripts/x3-restore-cdc.sh "$RESTORE_EVIDENCE" >/dev/null || return 1
    current_settings="$(capture_settings_json)"
    CURRENT_SETTINGS="$current_settings" STATE_FILE="$STATE_FILE" python3 - <<'PY'
import json
import os
import sys

current = json.loads(os.environ["CURRENT_SETTINGS"] or "{}")
saved = json.load(open(os.environ["STATE_FILE"], encoding="utf-8"))
bad = [k for k in ["pollinginterval", "maxtrans", "maxscans", "continuous"] if current.get(k) != saved.get(k)]
if bad:
    print(f"restored capture settings mismatch: {bad}", file=sys.stderr)
    sys.exit(1)
PY
    require_restore_scan_advanced "$RESTORE_EVIDENCE"
  else
    require_deadline_budget 120 || return 1
    X3_STOP_DEADLINE_EPOCH="${X3_STOP_DEADLINE_EPOCH:-0}" X3_RESTORE_LOG_BACKUP=0 scripts/x3-restore-cdc.sh "$RESTORE_EVIDENCE" >/dev/null || return 1
  fi
  check_run_window_cdc_errors "$saved_utc" "$restore_started_utc"
  rm -f "$STATE_FILE"
}

status_source() {
  local live last_stop_started
  live="$(source_status_json)"
  last_stop_started=""
  if [ -f "$LAST_STOP_FILE" ]; then
    last_stop_started="$(jq -r '.started_utc // empty' "$LAST_STOP_FILE")"
  fi
  if [ -f "$RESTORE_EVIDENCE" ]; then
    jq -c \
      --argjson live "$live" \
      --argjson state_exists "$([ -f "$STATE_FILE" ] && echo true || echo false)" \
      --arg last_stop_started_utc "$last_stop_started" \
      '{source:"x3", source_state_exists:$state_exists, live:$live, restored_ok:.ok, bench_cdc, cdc_jobs, capture_job, log_scan_sessions_advanced, leftover_non_cdc_repl_logreader_jobs,
        evidence_measured_utc:(.measured_utc // null),
        last_stop_started_utc:(if $last_stop_started_utc == "" then null else $last_stop_started_utc end),
        evidence_stale_after_last_stop:(($last_stop_started_utc != "") and ((.measured_utc // "") < ($last_stop_started_utc | sub("Z$"; ""))))}' "$RESTORE_EVIDENCE"
  else
    jq -cn --argjson live "$live" --argjson state_exists "$([ -f "$STATE_FILE" ] && echo true || echo false)" --arg last_stop_started_utc "$last_stop_started" \
      '{source:"x3", source_state_exists:$state_exists, live:$live, restored_ok:null, last_stop_started_utc:(if $last_stop_started_utc == "" then null else $last_stop_started_utc end), evidence_stale_after_last_stop:($last_stop_started_utc != ""), error:"restore evidence not found"}'
  fi
}

case "${1:-status}" in
  enable) enable_source ;;
  disable) disable_source ;;
  is-dirty) source_dirty ;;
  status) status_source ;;
  *) echo "usage: $0 {enable|disable|is-dirty|status}" >&2; exit 2 ;;
esac
