#!/usr/bin/env bash
# Capture proof for the on-prem SQL Server (Rosetta): write N rows to dbo.orders
# (and 10 to dbo.probe) in bench_cdc and bench_ct as bench_writer, then confirm
# as bench_reader that they appear in the CDC change tables and in CHANGETABLE.
# Deletes the rows afterwards and checks the deletes are captured too.
# Writes <state>/outputs/onprem-capture-proof.json and prints it.
#   scripts/onprem-proof.sh [N]   (default 1000)
# Refuses to run while another run owns <state>/RUN_IN_PROGRESS (docs/02 §7).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/env.sh
. "$HERE/lib/env.sh"
# shellcheck source=lib/mssql.sh
. "$HERE/lib/mssql.sh"
mssql_load_secrets

N="${1:-1000}"
[[ "$N" =~ ^[0-9]+$ ]] || { echo "N must be an integer" >&2; exit 1; }
if [ -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] && [ "$N" -gt 10 ]; then
  echo "RUN_IN_PROGRESS exists: smoke checks are limited to 10 rows" >&2; exit 1
fi
OUT="$SQLLB_STATE_DIR/outputs/onprem-capture-proof.json"
TIMEOUT_S="${PROOF_TIMEOUT_S:-120}"
BASE=$(( $(date +%s) * 10000 ))      # proof-only id range, far above workload ids
LO=$((BASE + 1)); HI=$((BASE + N))
PLO=$((BASE + 1)); PHI=$((BASE + 10))
now_ms() { python3 -I -c 'import time; print(int(time.time()*1000))'; }

# ------------------------------------------------------------- CT baseline ---
ct_base="$(sql_val bench_reader bench_ct "SELECT CHANGE_TRACKING_CURRENT_VERSION();")"

# ------------------------------------------------------------------ insert ---
insert_sql="SET NOCOUNT ON;
WITH n AS (SELECT TOP ($N) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
           FROM sys.all_objects a CROSS JOIN sys.all_objects b)
INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
SELECT $BASE + i, CAST(i % 5000 AS INT), 'NEW', CAST((i % 10000) / 100.0 AS DECIMAL(12,2)),
       N'capture proof', 1, SYSUTCDATETIME() FROM n;
WITH n AS (SELECT TOP (10) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects)
INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
SELECT $BASE + i, 'capture-proof-$BASE', 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'proof' FROM n;"
t_ins_cdc=$(now_ms); sqlcmd_as bench_writer bench_cdc -Q "$insert_sql" </dev/null
t_ins_cdc_done=$(now_ms)
sqlcmd_as bench_writer bench_ct -Q "$insert_sql" </dev/null

# ------------------------------------------------- wait for CDC to capture ---
cdc_count_q="SELECT COUNT(*) FROM cdc.dbo_orders_CT WHERE __\$operation = OPNUM AND order_id BETWEEN $LO AND $HI;"
probe_count_q="SELECT COUNT(*) FROM cdc.dbo_probe_CT WHERE __\$operation = OPNUM AND probe_id BETWEEN $PLO AND $PHI;"
wait_cdc() { # op expected_orders t0_ms -> sets CDC_SEEN, CDC_PROBES, CDC_MS (from t0)
  local op="$1" want="$2" t0="$3" seen=0 probes=0
  while :; do
    seen="$(sql_val bench_reader bench_cdc "${cdc_count_q//OPNUM/$op}")"
    probes="$(sql_val bench_reader bench_cdc "${probe_count_q//OPNUM/$op}")"
    if [ "$seen" -ge "$want" ] && [ "$probes" -ge 10 ]; then break; fi
    if [ $(( $(now_ms) - t0 )) -gt $((TIMEOUT_S * 1000)) ]; then break; fi
    sleep 0.25
  done
  CDC_SEEN="$seen"; CDC_PROBES="$probes"; CDC_MS=$(( $(now_ms) - t0 ))
}
wait_cdc 2 "$N" "$t_ins_cdc_done"
cdc_ins_seen="$CDC_SEEN"; cdc_ins_probes="$CDC_PROBES"; cdc_ins_ms="$CDC_MS"
ct_ins="$(sql_val bench_reader bench_ct "SELECT COUNT(*) FROM CHANGETABLE(CHANGES dbo.orders, $ct_base) AS c
  WHERE c.order_id BETWEEN $LO AND $HI AND c.SYS_CHANGE_OPERATION = 'I';")"
ct_ins_probe="$(sql_val bench_reader bench_ct "SELECT COUNT(*) FROM CHANGETABLE(CHANGES dbo.probe, $ct_base) AS c
  WHERE c.probe_id BETWEEN $PLO AND $PHI AND c.SYS_CHANGE_OPERATION = 'I';")"

# ---------------------------------------------- clean up, prove deletes too ---
ct_base2="$(sql_val bench_reader bench_ct "SELECT CHANGE_TRACKING_CURRENT_VERSION();")"
delete_sql="SET NOCOUNT ON; DELETE FROM dbo.orders WHERE order_id BETWEEN $LO AND $HI;
  DELETE FROM dbo.probe WHERE probe_id BETWEEN $PLO AND $PHI;"
sqlcmd_as bench_writer bench_cdc -Q "$delete_sql" </dev/null
t_del_done=$(now_ms)
sqlcmd_as bench_writer bench_ct -Q "$delete_sql" </dev/null
wait_cdc 1 "$N" "$t_del_done"
cdc_del_seen="$CDC_SEEN"; cdc_del_ms="$CDC_MS"
ct_del="$(sql_val bench_reader bench_ct "SELECT COUNT(*) FROM CHANGETABLE(CHANGES dbo.orders, $ct_base2) AS c
  WHERE c.order_id BETWEEN $LO AND $HI AND c.SYS_CHANGE_OPERATION = 'D';")"
left="$(sql_val bench_writer bench_cdc "SELECT COUNT(*) FROM dbo.orders WHERE order_id BETWEEN $LO AND $HI;")"

pi="$(sql_val sa master "SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID('bench_cdc') AND job_type = 'capture';")"
ok=false
[ "$cdc_ins_seen" -eq "$N" ] && [ "$cdc_ins_probes" -eq 10 ] && [ "$ct_ins" -eq "$N" ] && [ "$ct_ins_probe" -eq 10 ] \
  && [ "$cdc_del_seen" -eq "$N" ] && [ "$ct_del" -eq "$N" ] && [ "$left" -eq 0 ] && ok=true

jq -n --arg ts "$(date -u +%FT%TZ)" --argjson n "$N" --argjson pi "$pi" --argjson ok "$ok" \
  --argjson cdc_ins "$cdc_ins_seen" --argjson cdc_probes "$cdc_ins_probes" --argjson cdc_ins_ms "$cdc_ins_ms" \
  --argjson cdc_del "$cdc_del_seen" --argjson cdc_del_ms "$cdc_del_ms" \
  --argjson ct_ins "$ct_ins" --argjson ct_probe "$ct_ins_probe" --argjson ct_del "$ct_del" \
  --argjson insert_ms "$((t_ins_cdc_done - t_ins_cdc))" --arg range "$LO-$HI" '{
  measured_utc: $ts, ok: $ok, rows: $n, order_id_range: $range, pollinginterval_s: $pi,
  writer: "bench_writer", reader: "bench_reader",
  bench_cdc: {insert_txn_ms: $insert_ms,
              inserts_in_change_table: $cdc_ins, probe_inserts_in_change_table: $cdc_probes,
              insert_visible_in_change_table_after_ms: $cdc_ins_ms,
              deletes_in_change_table: $cdc_del, delete_visible_after_ms: $cdc_del_ms},
  bench_ct: {inserts_in_changetable: $ct_ins, probe_inserts_in_changetable: $ct_probe,
             deletes_in_changetable: $ct_del},
  note: "visible_after_ms is wall clock from the commit returning to the first bench_reader poll (250 ms) that saw all rows; CT is synchronous with the commit."
}' | tee "$OUT"
$ok
