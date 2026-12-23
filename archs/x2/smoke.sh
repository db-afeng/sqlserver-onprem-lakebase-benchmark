#!/usr/bin/env bash
# Bounded X2 smoke test: jittered I/U/D samples on both tables, then restart/offset proof.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$REPO_ROOT/scripts/lib/env.sh"
# shellcheck source=../../scripts/lib/mssql.sh
. "$REPO_ROOT/scripts/lib/mssql.sh"
mssql_load_secrets
env_load LAKEBASE_X2_HOST LAKEBASE_X2_PROBE_USER LAKEBASE_X2_PROBE_PASSWORD
env_require LAKEBASE_X2_HOST LAKEBASE_X2_PROBE_USER LAKEBASE_X2_PROBE_PASSWORD

STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
RTT="$STATE/outputs/rtt-baseline.json"
RESTORE="$STATE/outputs/onprem-capture-restored.json"
RUN_ID="smoke-$(date -u +%Y%m%dT%H%M%SZ)"
OUT_DIR="$STATE/results/X2/smoke/$RUN_ID"
mkdir -p "$OUT_DIR"

cleanup() {
  local rc=$?
  "$HERE/control.sh" stop >/dev/null 2>&1 || true
  if [ -n "${PSQL_PID:-}" ]; then
    exec 3>&- 2>/dev/null || true
    kill "$PSQL_PID" 2>/dev/null || true
  fi
  exit "$rc"
}

if ! jq -e '.rtt_ms != null' "$RTT" >/dev/null; then
  echo "rtt_ms is still null in $RTT; refusing to start X2 against SQL Server" >&2
  exit 1
fi
if ! jq -e '.ok == true' "$RESTORE" >/dev/null; then
  echo "capture restore evidence missing or not ok in $RESTORE" >&2
  exit 1
fi

if [ -e "$STATE/RUN_IN_PROGRESS" ]; then
  echo "RUN_IN_PROGRESS exists; refusing to run bounded X2 smoke" >&2
  exit 1
fi
SAMPLES=5

PGURI="host=$LAKEBASE_X2_HOST user=$LAKEBASE_X2_PROBE_USER dbname=databricks_postgres sslmode=require connect_timeout=15"

now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
utc_now() { python3 -c 'from datetime import datetime, timezone; print(datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))'; }
jitter() { python3 -c 'import random,time; time.sleep(random.uniform(0,5))'; }

start_psql() {
  PSQL_IN="$OUT_DIR/psql.in"
  PSQL_OUT="$OUT_DIR/psql.out"
  mkfifo "$PSQL_IN" "$PSQL_OUT"
  PGPASSWORD="$LAKEBASE_X2_PROBE_PASSWORD" psql "$PGURI" --set=ON_ERROR_STOP=1 --tuples-only --no-align --quiet <"$PSQL_IN" >"$PSQL_OUT" &
  PSQL_PID=$!
  exec 3>"$PSQL_IN"
  exec 4<"$PSQL_OUT"
}

pg_scalar() {
  local sql="$1" marker out line
  marker="__x2_done_${RANDOM}_${RANDOM}__"
  printf '%s;\n\\echo %s\n' "$sql" "$marker" >&3
  out=""
  while IFS= read -r line <&4; do
    [ "$line" = "$marker" ] && break
    [ -n "$line" ] && out="$line"
  done
  printf '%s' "$out"
}

wait_pg() {
  local sql="$1" want="$2" start got elapsed
  start="$(now_ms)"
  while :; do
    got="$(pg_scalar "$sql" | tr -d '[:space:]')"
    if [ "$got" = "$want" ]; then
      VISIBLE_MS="$(now_ms)"
      VISIBLE_UTC="$(utc_now)"
      LATENCY_MS=$((VISIBLE_MS - COMMIT_END_MS))
      return 0
    fi
    elapsed=$(( $(now_ms) - start ))
    if [ "$elapsed" -gt 180000 ]; then
      echo "timeout waiting for target condition: $sql (last=$got want=$want)" >&2
      return 1
    fi
    sleep 0.10
  done
}

write_and_wait() {
  local table="$1" op="$2" id="$3" sql="$4" wait_sql="$5" want="$6" jitter_start jitter_end jitter_ms
  jitter_start="$(now_ms)"
  jitter
  jitter_end="$(now_ms)"
  jitter_ms=$((jitter_end - jitter_start))
  COMMIT_START_UTC="$(utc_now)"
  COMMIT_START_MS="$(now_ms)"
  sqlcmd_as bench_writer bench_cdc -Q "$sql" </dev/null >/dev/null
  COMMIT_END_MS="$(now_ms)"
  COMMIT_END_UTC="$(utc_now)"
  wait_pg "$wait_sql" "$want"
  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
    "$table" "$op" "$id" "$jitter_ms" "$COMMIT_START_UTC" "$COMMIT_END_UTC" "$VISIBLE_UTC" "$LATENCY_MS" "$RUN_ID" >>"$csv"
}

capture_json="$OUT_DIR/capture.json"
is_published="$(sql_val sa master "SELECT CAST(is_published AS int) FROM sys.databases WHERE name = N'bench_cdc';")"
pollinginterval="$(sql_val sa msdb "SELECT pollinginterval FROM dbo.cdc_jobs WHERE database_id = DB_ID(N'bench_cdc') AND job_type = N'capture';")"
capture_running="$(sql_val sa msdb "SELECT CASE WHEN EXISTS (SELECT 1 FROM dbo.sysjobs WHERE name = N'cdc.bench_cdc_capture') THEN 1 ELSE 0 END;")"
jq -n \
  --argjson is_published "$is_published" \
  --argjson pollinginterval "$pollinginterval" \
  --argjson capture_running "$capture_running" \
  --arg restored_utc "$(jq -r '.measured_utc' "$RESTORE")" \
  '{
    database: "bench_cdc",
    capture_agent: (if $is_published == 1 then "log_reader_agent" else "cdc_capture_job" end),
    is_published: ($is_published == 1),
    pollinginterval_s: $pollinginterval,
    capture_job_present: ($capture_running == 1),
    restored_evidence_utc: $restored_utc
  }' >"$capture_json"

csv="$OUT_DIR/latencies.csv"
notes="$OUT_DIR/notes.md"
printf 'table,op,id,jitter_ms,commit_start_utc,commit_end_utc,visible_utc,latency_ms,run_id\n' >"$csv"

trap cleanup EXIT
"$HERE/control.sh" start
start_psql

BASE=$(( $(date +%s) * 1000 ))
probe_ids=()
order_ids=()

for i in $(seq 1 "$SAMPLES"); do
  pid=$((BASE + i))
  probe_ids+=("$pid")
  write_and_wait probe insert "$pid" "SET NOCOUNT ON;
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ($pid, '$RUN_ID', 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'x2 smoke insert');" \
    "SELECT count(*) FROM bench.probe WHERE probe_id = $pid AND op_seq = 0" "1"
  write_and_wait probe update "$pid" "SET NOCOUNT ON;
    UPDATE dbo.probe SET op_seq = 1, payload = 'x2 smoke update', db_commit_utc = SYSUTCDATETIME()
    WHERE probe_id = $pid;" \
    "SELECT count(*) FROM bench.probe WHERE probe_id = $pid AND op_seq = 1 AND payload = 'x2 smoke update'" "1"
done

for i in $(seq 1 "$SAMPLES"); do
  oid=$((BASE + 100 + i))
  order_ids+=("$oid")
  write_and_wait orders insert "$oid" "SET NOCOUNT ON;
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ($oid, 42, 'NEW', 12.34, N'x2 smoke insert', 1, SYSUTCDATETIME());" \
    "SELECT count(*) FROM bench.orders WHERE order_id = $oid AND status = 'NEW'" "1"
  write_and_wait orders update "$oid" "SET NOCOUNT ON;
    UPDATE dbo.orders SET status = 'PAID', amount = 23.45, version = 2, updated_utc = SYSUTCDATETIME()
    WHERE order_id = $oid;" \
    "SELECT count(*) FROM bench.orders WHERE order_id = $oid AND status = 'PAID' AND version = 2" "1"
done

for pid in "${probe_ids[@]}"; do
  write_and_wait probe delete "$pid" "SET NOCOUNT ON; DELETE FROM dbo.probe WHERE probe_id = $pid;" \
    "SELECT count(*) FROM bench.probe WHERE probe_id = $pid" "0"
done

for oid in "${order_ids[@]}"; do
  write_and_wait orders delete "$oid" "SET NOCOUNT ON; DELETE FROM dbo.orders WHERE order_id = $oid;" \
    "SELECT count(*) FROM bench.orders WHERE order_id = $oid" "0"
done

"$HERE/control.sh" stop
restart_started_utc="$(utc_now)"
"$HERE/control.sh" start
rid=$((BASE + 999))
write_and_wait probe restart-insert "$rid" "SET NOCOUNT ON;
  INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
  VALUES ($rid, '$RUN_ID-restart', 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'x2 restart proof');" \
  "SELECT count(*) FROM bench.probe WHERE probe_id = $rid AND payload = 'x2 restart proof'" "1"
write_and_wait probe restart-delete "$rid" "SET NOCOUNT ON; DELETE FROM dbo.probe WHERE probe_id = $rid;" \
  "SELECT count(*) FROM bench.probe WHERE probe_id = $rid" "0"

all_logs="$OUT_DIR/restart-all-logs.txt"
excerpt="$OUT_DIR/restart-offset-log.txt"
aws logs tail /ecs/sqllb-bench/x2 \
  --profile "${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}" \
  --region "${AWS_REGION_BENCH:-us-west-2}" \
  --since 20m \
  --format short >"$all_logs" || true
python3 - "$all_logs" "$excerpt" <<'PY'
import sys
needles = (
    "Found previous partition offset",
    "SnapshotResult [status=SKIPPED]",
    "A previous offset indicating a completed snapshot",
    "Starting streaming",
    "Last position recorded in offsets",
)
rows = [line for line in open(sys.argv[1], encoding="utf-8", errors="replace") if any(n in line for n in needles)]
open(sys.argv[2], "w", encoding="utf-8").writelines(rows[-80:])
PY

"$HERE/control.sh" stop

summary="$OUT_DIR/summary.json"
python3 - "$csv" "$capture_json" "$RTT" "$restart_started_utc" "$excerpt" >"$summary" <<'PY'
import csv, json, re, statistics, sys
from datetime import datetime, timezone

def parse_utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)

rows = list(csv.DictReader(open(sys.argv[1], newline="")))
capture = json.load(open(sys.argv[2]))
rtt = json.load(open(sys.argv[3])).get("rtt_ms")
streaming_times = []
for line in open(sys.argv[5], encoding="utf-8", errors="replace"):
    if "Starting streaming" not in line:
        continue
    try:
        payload = json.loads(line[line.index("{"):])
        streaming_times.append(parse_utc(payload["timestamp"]))
        continue
    except Exception:
        pass
    match = re.search(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", line)
    if match:
        streaming_times.append(parse_utc(match.group(1) + "Z"))

startup = []
groups = {}
for r in rows:
    latency = int(r["latency_ms"])
    commit_end = parse_utc(r["commit_end_utc"])
    visible = parse_utc(r["visible_utc"])
    startup_stream = next((t for t in streaming_times if commit_end < t <= visible), None)
    if startup_stream:
        startup.append({
            "sample": f"{r['table']}.{r['op']}",
            "id": r["id"],
            "latency_ms": latency,
            "commit_end_utc": r["commit_end_utc"],
            "streaming_log_utc": startup_stream.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "reason": "commit completed before this task logged Starting streaming",
        })
        continue
    groups.setdefault((r["table"], r["op"]), []).append(int(r["latency_ms"]))
out = {
    "arch": "x2",
    "kind": "smoke",
    "run_id": rows[0]["run_id"] if rows else None,
    "capture": "cdc",
    "capture_agent": capture["capture_agent"],
    "pollinginterval_s": capture["pollinginterval_s"],
    "lakebase_project": "sqllb-x2",
    "samples": len(rows),
    "source_writes": len(rows),
    "restart_started_utc": sys.argv[4],
    "rtt_ms": rtt,
    "startup_latency_ms": startup,
    "latency_ms": {},
}
for (table, op), vals in sorted(groups.items()):
    out["latency_ms"][f"{table}.{op}"] = {
        "n": len(vals),
        "p50": statistics.median(vals),
        "max": max(vals),
        "values": vals,
    }
print(json.dumps(out, indent=2))
PY

{
  echo "# X2 smoke"
  echo
  echo "- Result directory: $OUT_DIR"
  echo "- Source writes: $(($(wc -l <"$csv") - 1)) row operations"
  echo "- Capture metadata: $(jq -c . "$capture_json")"
  echo "- Random jitter: 0-5 seconds before every source write"
  echo "- Postgres polling: one persistent psql connection"
  echo "- Delete verification: target rows reached count 0 for both tables"
  echo "- Restart proof: service stopped and started; restart log excerpt is in restart-offset-log.txt"
  echo "- Startup-bound samples are labeled in summary.json by commit/Starting streaming timestamps and excluded from steady-state p50/max."
} >"$notes"

cat "$summary"
