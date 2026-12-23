#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
. scripts/lib/mssql.sh

mssql_load_secrets

STATE_FILE="$SQLLB_STATE_DIR/archs/X3/source-state.json"
RESTORE_EVIDENCE="$SQLLB_STATE_DIR/outputs/onprem-capture-restored.json"

save_capture_settings() {
  mkdir -p "$(dirname "$STATE_FILE")"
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

enable_source() {
  save_capture_settings
  scripts/x3-setup-distributor.sh
}

disable_source() {
  local polling maxtrans maxscans continuous has_saved_state saved_utc new_cdc_errors
  polling="${X3_RESTORE_POLLING_INTERVAL:-5}"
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

  X3_RESTORE_POLLING_INTERVAL="$polling" scripts/x3-restore-cdc.sh "$RESTORE_EVIDENCE"

  if [ "$has_saved_state" -eq 0 ]; then
    return 0
  fi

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

  X3_RESTORE_POLLING_INTERVAL="$polling" scripts/x3-restore-cdc.sh "$RESTORE_EVIDENCE" >/dev/null
  if [ -n "$saved_utc" ]; then
    new_cdc_errors="$(
      SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
        "$SQLCMD" -C -S localhost -U sa -d bench_cdc -b -I -W -h -1 <<SQL | tr -d '[:space:]'
SET NOCOUNT ON;
DECLARE @saved_utc datetime2(7) = CONVERT(datetime2(7), N'$saved_utc', 127);
SELECT COUNT(*) FROM sys.dm_cdc_errors WHERE entry_time >= @saved_utc;
SQL
    )"
    if [ "$new_cdc_errors" != "0" ]; then
      echo "CDC errors recorded during X3 run window: $new_cdc_errors" >&2
      return 1
    fi
  fi
  rm -f "$STATE_FILE"
}

status_source() {
  if [ -f "$RESTORE_EVIDENCE" ]; then
    jq -c '{source:"x3", restored_ok:.ok, bench_cdc, cdc_jobs, capture_job, log_scan_sessions_advanced, leftover_non_cdc_repl_logreader_jobs}' "$RESTORE_EVIDENCE"
  else
    jq -cn '{source:"x3", restored_ok:null, error:"restore evidence not found"}'
  fi
}

case "${1:-status}" in
  enable) enable_source ;;
  disable) disable_source ;;
  status) status_source ;;
  *) echo "usage: $0 {enable|disable|status}" >&2; exit 2 ;;
esac
