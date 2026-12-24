#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
. scripts/lib/mssql.sh

mssql_load_secrets

OUT="${1:-$SQLLB_STATE_DIR/outputs/onprem-capture-restored.json}"
RUN_LOG_BACKUP="${X3_RESTORE_LOG_BACKUP:-1}"
mkdir -p "$(dirname "$OUT")"
LOG_DIR="$SQLLB_STATE_DIR/logs"
mkdir -p "$LOG_DIR"

check_deadline() {
  if [ "${X3_STOP_DEADLINE_EPOCH:-0}" -gt 0 ] && [ "$(date +%s)" -ge "$X3_STOP_DEADLINE_EPOCH" ]; then
    echo "X3 restore deadline exceeded" >&2
    return 1
  fi
}

restore_sql="$(mktemp)"
restore_output="$(mktemp)"
evidence_sql=""
cleanup_tmp() {
  rm -f "$restore_sql" "$restore_output"
  [ -z "$evidence_sql" ] || rm -f "$evidence_sql"
}
trap cleanup_tmp EXIT
chmod 600 "$restore_sql"
chmod 600 "$restore_output"
cat >"$restore_sql" <<'SQL'
SET NOCOUNT ON;

DECLARE @expected TABLE (capture_instance sysname PRIMARY KEY);
INSERT INTO @expected VALUES (N'dbo_probe'), (N'dbo_orders');

DECLARE @missing nvarchar(max);

DECLARE @check nvarchar(64) = N'precheck';
IF DB_ID(N'bench_cdc') IS NULL
  THROW 51000, 'bench_cdc missing', 1;
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc') <> 1
  THROW 51000, 'bench_cdc CDC is not enabled', 1;
SELECT @missing = STRING_AGG(e.capture_instance, N',')
FROM @expected e
WHERE NOT EXISTS (
  SELECT 1
  FROM bench_cdc.cdc.change_tables ct
  WHERE ct.capture_instance = e.capture_instance
);
IF @missing IS NOT NULL
  THROW 51000, 'CDC capture instances missing before restore', 1;

DECLARE @job_name sysname;
DECLARE logreader_jobs CURSOR LOCAL FAST_FORWARD FOR
  SELECT j.name
  FROM msdb.dbo.sysjobs j
  JOIN msdb.dbo.syscategories c ON c.category_id = j.category_id
  JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
  WHERE c.name = N'REPL-LogReader'
    AND j.name <> N'cdc.bench_cdc_capture'
    AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
    AND ja.start_execution_date IS NOT NULL
    AND ja.stop_execution_date IS NULL;
OPEN logreader_jobs;
FETCH NEXT FROM logreader_jobs INTO @job_name;
WHILE @@FETCH_STATUS = 0
BEGIN
  EXEC msdb.dbo.sp_stop_job @job_name = @job_name;
  FETCH NEXT FROM logreader_jobs INTO @job_name;
END
CLOSE logreader_jobs;
DEALLOCATE logreader_jobs;

DECLARE @waits int = 0;
WHILE EXISTS (
  SELECT 1
  FROM msdb.dbo.sysjobs j
  JOIN msdb.dbo.syscategories c ON c.category_id = j.category_id
  JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
  WHERE c.name = N'REPL-LogReader'
    AND j.name <> N'cdc.bench_cdc_capture'
    AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
    AND ja.start_execution_date IS NOT NULL
    AND ja.stop_execution_date IS NULL
)
BEGIN
  IF @waits >= 60
    THROW 51000, 'timed out waiting for DMS Log Reader Agent job to stop', 1;
  WAITFOR DELAY '00:00:01';
  SET @waits += 1;
END

USE bench_cdc;

IF OBJECT_ID(N'dbo.awsdms_truncation_safeguard', N'U') IS NOT NULL
BEGIN
  DROP TABLE dbo.awsdms_truncation_safeguard;
END

DECLARE @publication sysname;
DECLARE @publications TABLE (name sysname PRIMARY KEY);
IF OBJECT_ID(N'dbo.syspublications', N'U') IS NOT NULL
BEGIN
  INSERT INTO @publications (name)
  SELECT name FROM dbo.syspublications WHERE name LIKE N'AR_PUBLICATION_%';
END

DECLARE publication_cursor CURSOR LOCAL FAST_FORWARD FOR
  SELECT name FROM @publications;
OPEN publication_cursor;
FETCH NEXT FROM publication_cursor INTO @publication;
WHILE @@FETCH_STATUS = 0
BEGIN
  EXEC sys.sp_droppublication @publication = @publication;
  FETCH NEXT FROM publication_cursor INTO @publication;
END
CLOSE publication_cursor;
DEALLOCATE publication_cursor;

USE master;
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc') <> 1
  THROW 51000, 'bench_cdc CDC disabled after dropping publications', 1;
SELECT @missing = STRING_AGG(e.capture_instance, N',')
FROM @expected e
WHERE NOT EXISTS (
  SELECT 1
  FROM bench_cdc.cdc.change_tables ct
  WHERE ct.capture_instance = e.capture_instance
);
IF @missing IS NOT NULL
  THROW 51000, 'CDC capture instances missing after dropping publications', 1;

BEGIN TRY
  EXEC sys.sp_replicationdboption @dbname = N'bench_cdc', @optname = N'publish', @value = N'false';
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() NOT IN (14013, 14050, 20030)
    THROW;
END CATCH;

IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc') <> 1
  THROW 51000, 'bench_cdc CDC disabled after unpublishing', 1;
SELECT @missing = STRING_AGG(e.capture_instance, N',')
FROM @expected e
WHERE NOT EXISTS (
  SELECT 1
  FROM bench_cdc.cdc.change_tables ct
  WHERE ct.capture_instance = e.capture_instance
);
IF @missing IS NOT NULL
  THROW 51000, 'CDC capture instances missing after unpublishing', 1;

IF DB_ID(N'distribution') IS NOT NULL
BEGIN
  EXEC sys.sp_dropdistpublisher @publisher = @@SERVERNAME;

  EXEC sys.sp_dropdistributiondb @database = N'distribution';
END

BEGIN TRY
  EXEC sys.sp_dropdistributor @no_checks = 1, @ignore_distributor = 1;
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() NOT IN (21043)
    THROW;
END CATCH;

IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc') <> 1
  THROW 51000, 'bench_cdc CDC disabled after distributor cleanup', 1;
SELECT @missing = STRING_AGG(e.capture_instance, N',')
FROM @expected e
WHERE NOT EXISTS (
  SELECT 1
  FROM bench_cdc.cdc.change_tables ct
  WHERE ct.capture_instance = e.capture_instance
);
IF @missing IS NOT NULL
  THROW 51000, 'CDC capture instances missing after distributor cleanup', 1;

USE bench_cdc;
IF NOT EXISTS (
  SELECT 1
  FROM msdb.dbo.cdc_jobs
  WHERE database_id = DB_ID(N'bench_cdc')
    AND job_type = N'capture'
)
BEGIN
  EXEC sys.sp_cdc_add_job @job_type = N'capture';
END
GO
SQL

restore_ok=0
restore_log_prefix="$LOG_DIR/x3-restore-$(date -u +%Y%m%dT%H%M%SZ)-$$"
for restore_attempt in $(seq 1 6); do
  check_deadline || exit 1
  if sql_sa master <"$restore_sql" >"$restore_output" 2>&1; then
    restore_ok=1
    break
  fi
  attempt_log="${restore_log_prefix}-attempt-${restore_attempt}.log"
  cp "$restore_output" "$attempt_log"
  echo "x3-restore-cdc cleanup attempt $restore_attempt failed; log: $attempt_log" >&2
  cat "$restore_output" >&2
  sleep 10
done
cat "$restore_output"
if [ "$restore_ok" != "1" ]; then
  exit 1
fi

before_session="$(sql_val sa bench_cdc "SELECT ISNULL(MAX(session_id), 0) FROM sys.dm_cdc_log_scan_sessions;")"
before_scan_time="$(sql_val sa bench_cdc "SELECT ISNULL(CONVERT(varchar(33), MAX(COALESCE(end_time, start_time)), 127), '') FROM sys.dm_cdc_log_scan_sessions;")"
for _ in $(seq 1 12); do
  check_deadline || exit 1
  python3 - <<'PY'
import time
time.sleep(5)
PY
  after_session="$(sql_val sa bench_cdc "SELECT ISNULL(MAX(session_id), 0) FROM sys.dm_cdc_log_scan_sessions;")"
  after_scan_time="$(sql_val sa bench_cdc "SELECT ISNULL(CONVERT(varchar(33), MAX(COALESCE(end_time, start_time)), 127), '') FROM sys.dm_cdc_log_scan_sessions;")"
  if [ "$after_session" -gt "$before_session" ] || { [ -n "$after_scan_time" ] && [ "$after_scan_time" \> "$before_scan_time" ]; }; then
    break
  fi
done
after_session="$(sql_val sa bench_cdc "SELECT ISNULL(MAX(session_id), 0) FROM sys.dm_cdc_log_scan_sessions;")"
after_scan_time="$(sql_val sa bench_cdc "SELECT ISNULL(CONVERT(varchar(33), MAX(COALESCE(end_time, start_time)), 127), '') FROM sys.dm_cdc_log_scan_sessions;")"

if [ "$RUN_LOG_BACKUP" = "1" ]; then
  scripts/onprem.sh logbackup >/dev/null
fi

evidence_sql="$(mktemp)"
chmod 600 "$evidence_sql"
cat >"$evidence_sql" <<'SQL'
SET NOCOUNT ON;
USE bench_cdc;
DECLARE @json nvarchar(max);
DECLARE @syspublications TABLE (name sysname);
IF OBJECT_ID(N'dbo.syspublications', N'U') IS NOT NULL
BEGIN
  INSERT INTO @syspublications (name) SELECT name FROM dbo.syspublications;
END
SELECT @json = (
  SELECT
    SYSUTCDATETIME() AS measured_utc,
    (SELECT is_cdc_enabled, is_published, log_reuse_wait_desc
     FROM sys.databases
     WHERE name = N'bench_cdc'
     FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS bench_cdc,
    (SELECT capture_instance,
            OBJECT_SCHEMA_NAME(source_object_id, DB_ID(N'bench_cdc')) AS source_schema,
            OBJECT_NAME(source_object_id, DB_ID(N'bench_cdc')) AS source_table,
            supports_net_changes
     FROM bench_cdc.cdc.change_tables
     ORDER BY capture_instance
     FOR JSON PATH) AS change_tables,
    (SELECT job_type, pollinginterval, maxtrans, maxscans, continuous
     FROM msdb.dbo.cdc_jobs
     WHERE database_id = DB_ID(N'bench_cdc')
     ORDER BY job_type
     FOR JSON PATH) AS cdc_jobs,
    (SELECT CASE WHEN EXISTS (
       SELECT 1
       FROM msdb.dbo.sysjobs j
       JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
       WHERE j.name = N'cdc.bench_cdc_capture'
         AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
         AND ja.start_execution_date IS NOT NULL
         AND ja.stop_execution_date IS NULL
     ) THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS running
     FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS capture_job,
    (SELECT TOP (5) session_id, start_time, end_time, latency, error_count
     FROM sys.dm_cdc_log_scan_sessions
     ORDER BY session_id DESC
     FOR JSON PATH) AS recent_log_scan_sessions,
    (SELECT j.name, c.name AS category
     FROM msdb.dbo.sysjobs j
     LEFT JOIN msdb.dbo.syscategories c ON c.category_id = j.category_id
     WHERE (c.name = N'REPL-LogReader' OR j.name LIKE N'%LogReader%')
     ORDER BY j.name
     FOR JSON PATH) AS repl_logreader_jobs,
    (SELECT name FROM sys.databases WHERE name = N'distribution' FOR JSON PATH) AS distribution_databases,
    (SELECT name, is_distributor FROM sys.servers WHERE is_distributor = 1 FOR JSON PATH) AS distributors,
    (SELECT name FROM @syspublications FOR JSON PATH) AS syspublications,
    (SELECT CASE WHEN OBJECT_ID(N'dbo.awsdms_truncation_safeguard', N'U') IS NOT NULL THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS exists_flag FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS safeguard_table
  FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
SELECT @json;
SQL

raw_json="$(
  SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i -e SQLCMDPASSWORD "$MSSQL_CONTAINER" \
    "$SQLCMD" -C -S localhost -U sa -d master -b -I -y 0 -Y 0 <"$evidence_sql" |
    python3 -c 'import sys; print("".join(line.strip() for line in sys.stdin if line.strip().startswith("{")))'
)"

RAW_JSON="$raw_json" BEFORE_SESSION="$before_session" AFTER_SESSION="$after_session" BEFORE_SCAN_TIME="$before_scan_time" AFTER_SCAN_TIME="$after_scan_time" python3 - "$OUT" <<'PY'
import json
import os
import sys

out = sys.argv[1]
data = json.loads(os.environ["RAW_JSON"])
for key in ["bench_cdc", "change_tables", "cdc_jobs", "capture_job", "recent_log_scan_sessions", "repl_logreader_jobs", "distribution_databases", "distributors", "syspublications", "safeguard_table"]:
    value = data.get(key)
    if isinstance(value, str) and value:
        data[key] = json.loads(value)
    elif value is None:
        data[key] = [] if key.endswith("s") or key in {"change_tables", "cdc_jobs"} else {}
data["log_scan_session_before_wait"] = int(os.environ["BEFORE_SESSION"] or 0)
data["log_scan_session_after_wait"] = int(os.environ["AFTER_SESSION"] or 0)
data["log_scan_time_before_wait"] = os.environ.get("BEFORE_SCAN_TIME", "")
data["log_scan_time_after_wait"] = os.environ.get("AFTER_SCAN_TIME", "")
data["log_scan_sessions_advanced"] = (
    data["log_scan_session_after_wait"] > data["log_scan_session_before_wait"]
    or (
        bool(data["log_scan_time_after_wait"])
        and data["log_scan_time_after_wait"] > data["log_scan_time_before_wait"]
    )
)

errors = []
bench = data.get("bench_cdc") or {}
if bench.get("is_cdc_enabled") != True:
    errors.append("bench_cdc is_cdc_enabled is not 1")
if bench.get("is_published") != False:
    errors.append("bench_cdc is still published")
if bench.get("log_reuse_wait_desc") == "REPLICATION":
    errors.append("log_reuse_wait_desc is still REPLICATION")
captures = {(ct.get("capture_instance"), ct.get("source_schema"), ct.get("source_table")) for ct in data.get("change_tables", [])}
if ("dbo_probe", "dbo", "probe") not in captures:
    errors.append("dbo_probe capture instance missing")
if ("dbo_orders", "dbo", "orders") not in captures:
    errors.append("dbo_orders capture instance missing")
capture_jobs = [j for j in data.get("cdc_jobs", []) if j.get("job_type") == "capture"]
if len(capture_jobs) != 1:
    errors.append("expected one capture cdc_jobs row")
if not (data.get("capture_job") or {}).get("running"):
    errors.append("capture job is not running")
leftover_repl = [
    job for job in data.get("repl_logreader_jobs", [])
    if job.get("name") != "cdc.bench_cdc_capture"
]
data["leftover_non_cdc_repl_logreader_jobs"] = leftover_repl
if leftover_repl:
    errors.append("leftover non-CDC REPL-LogReader jobs exist")
if data.get("distribution_databases"):
    errors.append("distribution database still exists")
if data.get("distributors"):
    errors.append("distributor server still exists")
if data.get("syspublications"):
    errors.append("syspublications still exist")
if (data.get("safeguard_table") or {}).get("exists_flag"):
    errors.append("dbo.awsdms_truncation_safeguard still exists")

data["ok"] = not errors
data["errors"] = errors
with open(out, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2, default=str)
    f.write("\n")
print(json.dumps({"ok": data["ok"], "errors": errors, "out": out}, indent=2))
if errors:
    sys.exit(1)
PY
