#!/usr/bin/env bash
# Bounded X2 smoke test: 5 insert/update/delete samples on both tables, then restart proof.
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
OUT_DIR="$STATE/results/X2/smoke-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT_DIR"

if ! jq -e '.rtt_ms != null' "$RTT" >/dev/null; then
  echo "rtt_ms is still null in $RTT; refusing to start X2 against SQL Server" >&2
  exit 1
fi

if [ -e "$STATE/RUN_IN_PROGRESS" ]; then
  echo "RUN_IN_PROGRESS exists; smoke is limited to 10 source row writes" >&2
  SAMPLES=1
else
  SAMPLES=5
fi

PGURI="host=$LAKEBASE_X2_HOST user=$LAKEBASE_X2_PROBE_USER dbname=databricks_postgres sslmode=require connect_timeout=15"
pg_scalar() {
  PGPASSWORD="$LAKEBASE_X2_PROBE_PASSWORD" psql "$PGURI" --set=ON_ERROR_STOP=1 --tuples-only --no-align --quiet -c "$1"
}

now_ms() {
  python3 -c 'import time; print(int(time.time()*1000))'
}

wait_pg() {
  local sql="$1" want="$2" start elapsed got
  start="$(now_ms)"
  while :; do
    got="$(pg_scalar "$sql" | tr -d '[:space:]')"
    if [ "$got" = "$want" ]; then
      elapsed=$(( $(now_ms) - start ))
      printf '%s' "$elapsed"
      return 0
    fi
    elapsed=$(( $(now_ms) - start ))
    if [ "$elapsed" -gt 120000 ]; then
      echo "timeout waiting for target condition: $sql (last=$got want=$want)" >&2
      return 1
    fi
    sleep 0.25
  done
}

csv="$OUT_DIR/latencies.csv"
notes="$OUT_DIR/notes.md"
printf 'table,op,id,latency_ms\n' >"$csv"

"$HERE/control.sh" start

BASE=$(( $(date +%s) * 1000 ))
probe_ids=()
order_ids=()

for i in $(seq 1 "$SAMPLES"); do
  pid=$((BASE + i))
  probe_ids+=("$pid")
  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON;
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ($pid, 'x2-smoke', 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'x2 smoke insert');" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.probe WHERE probe_id = $pid AND op_seq = 0" "1")"
  printf 'probe,insert,%s,%s\n' "$pid" "$ms" >>"$csv"

  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON;
    UPDATE dbo.probe SET op_seq = 1, payload = 'x2 smoke update', db_commit_utc = SYSUTCDATETIME()
    WHERE probe_id = $pid;" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.probe WHERE probe_id = $pid AND op_seq = 1 AND payload = 'x2 smoke update'" "1")"
  printf 'probe,update,%s,%s\n' "$pid" "$ms" >>"$csv"
done

for i in $(seq 1 "$SAMPLES"); do
  oid=$((BASE + 100 + i))
  order_ids+=("$oid")
  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON;
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ($oid, 42, 'NEW', 12.34, N'x2 smoke insert', 1, SYSUTCDATETIME());" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.orders WHERE order_id = $oid AND status = 'NEW'" "1")"
  printf 'orders,insert,%s,%s\n' "$oid" "$ms" >>"$csv"

  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON;
    UPDATE dbo.orders SET status = 'PAID', amount = 23.45, version = 2, updated_utc = SYSUTCDATETIME()
    WHERE order_id = $oid;" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.orders WHERE order_id = $oid AND status = 'PAID' AND version = 2" "1")"
  printf 'orders,update,%s,%s\n' "$oid" "$ms" >>"$csv"
done

for pid in "${probe_ids[@]}"; do
  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON; DELETE FROM dbo.probe WHERE probe_id = $pid;" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.probe WHERE probe_id = $pid" "0")"
  printf 'probe,delete,%s,%s\n' "$pid" "$ms" >>"$csv"
done

for oid in "${order_ids[@]}"; do
  sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON; DELETE FROM dbo.orders WHERE order_id = $oid;" </dev/null >/dev/null
  ms="$(wait_pg "SELECT count(*) FROM bench.orders WHERE order_id = $oid" "0")"
  printf 'orders,delete,%s,%s\n' "$oid" "$ms" >>"$csv"
done

"$HERE/control.sh" stop
"$HERE/control.sh" start
rid=$((BASE + 999))
sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON;
  INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
  VALUES ($rid, 'x2-restart', 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'x2 restart proof');" </dev/null >/dev/null
restart_ms="$(wait_pg "SELECT count(*) FROM bench.probe WHERE probe_id = $rid AND payload = 'x2 restart proof'" "1")"
printf 'probe,restart-insert,%s,%s\n' "$rid" "$restart_ms" >>"$csv"
sqlcmd_as bench_writer bench_cdc -Q "SET NOCOUNT ON; DELETE FROM dbo.probe WHERE probe_id = $rid;" </dev/null >/dev/null
delete_ms="$(wait_pg "SELECT count(*) FROM bench.probe WHERE probe_id = $rid" "0")"
printf 'probe,restart-delete,%s,%s\n' "$rid" "$delete_ms" >>"$csv"

"$HERE/control.sh" stop

summary="$OUT_DIR/summary.json"
python3 - "$csv" >"$summary" <<'PY'
import csv, json, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1], newline="")))
groups = {}
for r in rows:
    groups.setdefault((r["table"], r["op"]), []).append(int(r["latency_ms"]))
out = {"arch": "x2", "kind": "smoke", "samples": len(rows), "latency_ms": {}}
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
  echo "- Source writes: $((SAMPLES * 6 + 2)) row operations"
  echo "- Delete verification: target rows reached count 0 for both tables"
  echo "- Restart proof: service stopped and started, then a new probe propagated from the EFS-backed offset state"
} >"$notes"

cat "$summary"
