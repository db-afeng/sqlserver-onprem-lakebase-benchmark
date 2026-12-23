#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
env_load LAKEBASE_X3_HOST LAKEBASE_X3_DATABASE LAKEBASE_X3_USER LAKEBASE_X3_PASSWORD MSSQL_BENCH_WRITER_PASSWORD
env_require LAKEBASE_X3_HOST LAKEBASE_X3_DATABASE LAKEBASE_X3_USER LAKEBASE_X3_PASSWORD MSSQL_BENCH_WRITER_PASSWORD

run_id="x3-smoke-$(date -u +%Y%m%dT%H%M%SZ)"
results_dir="results/X3/smoke/$run_id"
state_results_dir="$SQLLB_STATE_DIR/results/X3/smoke/$run_id"
mkdir -p "$results_dir" "$state_results_dir"

export RUN_ID="$run_id"
export RESULTS_DIR="$results_dir"
export STATE_RESULTS_DIR="$state_results_dir"
export X3_VARIANT="${X3_VARIANT:-lowlat}"
export X3_BUILD_SMOKE=1

archs/x3/control.sh prepare
export X3_SAVED_POLLING_INTERVAL="$(jq -r '.pollinginterval' "$SQLLB_STATE_DIR/archs/X3/source-state.json")"

cleanup() {
  archs/x3/control.sh stop >/dev/null || true
}
trap cleanup EXIT

python3 - <<'PY'
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

RUN_ID = os.environ["RUN_ID"]
RESULTS_DIR = os.environ["RESULTS_DIR"]
STATE_RESULTS_DIR = os.environ["STATE_RESULTS_DIR"]
PGHOST = os.environ["LAKEBASE_X3_HOST"]
PGDATABASE = os.environ["LAKEBASE_X3_DATABASE"]
PGUSER = os.environ["LAKEBASE_X3_USER"]
PGPASSWORD = os.environ["LAKEBASE_X3_PASSWORD"]
MSSQL_WRITER_PASSWORD = os.environ["MSSQL_BENCH_WRITER_PASSWORD"]
X3_VARIANT = os.environ.get("X3_VARIANT", "lowlat")
X3_SAVED_POLLING_INTERVAL = int(os.environ["X3_SAVED_POLLING_INTERVAL"])
TASK_ID = {"lowlat": "x3-lowlat", "batch": "x3-batch"}[X3_VARIANT]

AWS = [
    "aws",
    "--profile",
    "aws-sandbox-field-eng_databricks-sandbox-admin",
    "--region",
    "us-west-2",
    "dms",
]


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def run(cmd, *, env=None, input_text=None, check=True):
    return subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        env=env,
        check=check,
    )


def dms_task_status() -> str:
    out = run(
        AWS
        + [
            "describe-replication-tasks",
            "--filters",
            f"Name=replication-task-id,Values={TASK_ID}",
            "--query",
            "ReplicationTasks[0].Status",
            "--output",
            "text",
        ]
    ).stdout.strip()
    return out


def wait_task(wanted: set[str], timeout_s: int = 180) -> str:
    deadline = time.time() + timeout_s
    last = ""
    while time.time() < deadline:
        last = dms_task_status()
        if last in wanted:
            return last
        time.sleep(2)
    raise TimeoutError(f"DMS task status stayed {last}, wanted {sorted(wanted)}")


def sqlserver(sql: str):
    env = os.environ.copy()
    env["SQLCMDPASSWORD"] = MSSQL_WRITER_PASSWORD
    cmd = [
        "docker",
        "exec",
        "-i",
        "-e",
        "SQLCMDPASSWORD",
        "sqllb-sqlserver",
        "/opt/mssql-tools18/bin/sqlcmd",
        "-C",
        "-S",
        "localhost",
        "-U",
        "bench_writer",
        "-d",
        "bench_cdc",
        "-b",
        "-I",
        "-W",
        "-h",
        "-1",
    ]
    run(cmd, env=env, input_text=f"SET NOCOUNT ON;\n{sql}\n")


def pg_scalar(sql: str) -> str:
    env = os.environ.copy()
    env["PGPASSWORD"] = PGPASSWORD
    cmd = [
        "psql",
        f"host={PGHOST} user={PGUSER} dbname={PGDATABASE} sslmode=require",
        "-At",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        sql,
    ]
    return run(cmd, env=env).stdout.strip()


def sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def wait_pg(label: str, sql: str, expected: str, commit_mid_ms: int, timeout_s: int = 180):
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        last = pg_scalar(sql)
        if last == expected:
            visible_ms = now_ms()
            return {
                "label": label,
                "commit_est_utc": datetime.fromtimestamp(commit_mid_ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z"),
                "visible_utc": datetime.fromtimestamp(visible_ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z"),
                "latency_ms": visible_ms - commit_mid_ms,
            }
        time.sleep(0.25)
    raise TimeoutError(f"{label} did not reach {expected!r}; last={last!r}")


def timed_write(sql: str) -> int:
    before = now_ms()
    sqlserver(sql)
    after = now_ms()
    return (before + after) // 2


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    index = min(len(values) - 1, max(0, round((p / 100) * (len(values) - 1))))
    return values[index]


started = iso_now()
wait_task({"running", "ready"})
if dms_task_status() != "running":
    wait_task({"running"})

base = int(time.time()) * 1000
latencies = []
row_ops = 0

# Warm up DMS startup/publication latency, then exclude it from the summary.
warmup_probe_id = base
commit = timed_write(
    f"""
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ({warmup_probe_id}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'warmup');
    """
)
row_ops += 1
wait_pg("warmup probe insert", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {warmup_probe_id}", "0", commit, timeout_s=600)
commit = timed_write(f"DELETE FROM dbo.probe WHERE probe_id = {warmup_probe_id};")
row_ops += 1
wait_pg("warmup probe delete", f"SELECT count(*)::text FROM bench.probe WHERE probe_id = {warmup_probe_id}", "0", commit, timeout_s=600)

# INSERT/UPDATE/DELETE on probe and orders. Five rows per table gives at least
# five measured samples for each operation group; warm-up is excluded.
probe_ids = [base + i for i in range(1, 6)]
for i, probe_id in enumerate(probe_ids, 1):
    commit = timed_write(
        f"""
        INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
        VALUES ({probe_id}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), {sql_quote('insert-' + str(i))});
        """
    )
    row_ops += 1
    latencies.append(wait_pg(f"probe insert {probe_id}", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {probe_id}", "0", commit))

for i, probe_id in enumerate(probe_ids, 1):
    commit = timed_write(f"UPDATE dbo.probe SET op_seq = 1, payload = {sql_quote('update-' + str(i))} WHERE probe_id = {probe_id};")
    row_ops += 1
    latencies.append(wait_pg(f"probe update {probe_id}", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {probe_id}", "1", commit))

for probe_id in probe_ids:
    commit = timed_write(f"DELETE FROM dbo.probe WHERE probe_id = {probe_id};")
    row_ops += 1
    latencies.append(wait_pg(f"probe delete {probe_id}", f"SELECT count(*)::text FROM bench.probe WHERE probe_id = {probe_id}", "0", commit))

# INSERT/UPDATE/DELETE on orders.
order_ids = [base + 100 + i for i in range(1, 6)]
for i, order_id in enumerate(order_ids, 1):
    commit = timed_write(
        f"""
        INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
        VALUES ({order_id}, {1000 + i}, 'NEW', {10 + i}.00, {sql_quote('insert-' + str(i))}, 1, SYSUTCDATETIME());
        """
    )
    row_ops += 1
    latencies.append(wait_pg(f"orders insert {order_id}", f"SELECT status FROM bench.orders WHERE order_id = {order_id}", "NEW", commit))

for i, order_id in enumerate(order_ids, 1):
    commit = timed_write(f"UPDATE dbo.orders SET status = 'PAID', version = 2, updated_utc = SYSUTCDATETIME() WHERE order_id = {order_id};")
    row_ops += 1
    latencies.append(wait_pg(f"orders update {order_id}", f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {order_id}", "PAID:2", commit))

for order_id in order_ids:
    commit = timed_write(f"DELETE FROM dbo.orders WHERE order_id = {order_id};")
    row_ops += 1
    latencies.append(wait_pg(f"orders delete {order_id}", f"SELECT count(*)::text FROM bench.orders WHERE order_id = {order_id}", "0", commit))

pre_pause_probe_id = base + 8001
pre_pause_order_id = base + 8101
commit = timed_write(
    f"""
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ({pre_pause_probe_id}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'pre-pause');
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ({pre_pause_order_id}, 8888, 'NEW', 88.00, 'pre-pause', 1, SYSUTCDATETIME());
    """
)
row_ops += 2
wait_pg(f"pre-pause probe insert {pre_pause_probe_id}", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {pre_pause_probe_id}", "0", commit)
wait_pg(f"pre-pause orders insert {pre_pause_order_id}", f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {pre_pause_order_id}", "NEW:1", commit)

run(["archs/x3/control.sh", "pause"])
wait_task({"stopped", "ready"})
pause_delete_probe_id = base + 9001
pause_delete_order_id = base + 9101
pause_keep_probe_id = base + 9002
pause_keep_order_id = base + 9102
timed_write(
    f"""
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ({pause_delete_probe_id}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'pause-delete-insert');
    UPDATE dbo.probe SET op_seq = 1, payload = 'pause-delete-update' WHERE probe_id = {pause_delete_probe_id};
    DELETE FROM dbo.probe WHERE probe_id = {pause_delete_probe_id};
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ({pause_keep_probe_id}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'pause-keep-insert');
    UPDATE dbo.probe SET op_seq = 2, payload = 'pause-keep-update' WHERE probe_id = {pause_keep_probe_id};
    UPDATE dbo.probe SET op_seq = 3, payload = 'pre-pause-update' WHERE probe_id = {pre_pause_probe_id};
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ({pause_delete_order_id}, 9999, 'NEW', 99.00, 'pause-delete-insert', 1, SYSUTCDATETIME());
    UPDATE dbo.orders SET status = 'PAID', version = 2, updated_utc = SYSUTCDATETIME() WHERE order_id = {pause_delete_order_id};
    DELETE FROM dbo.orders WHERE order_id = {pause_delete_order_id};
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ({pause_keep_order_id}, 9998, 'NEW', 98.00, 'pause-keep-insert', 1, SYSUTCDATETIME());
    UPDATE dbo.orders SET status = 'PAID', version = 2, updated_utc = SYSUTCDATETIME() WHERE order_id = {pause_keep_order_id};
    UPDATE dbo.orders SET status = 'SHIPPED', version = 3, updated_utc = SYSUTCDATETIME() WHERE order_id = {pre_pause_order_id};
    """
)
row_ops += 12
run(["archs/x3/control.sh", "resume"])
wait_task({"running"})
pause_resume = {
    "probe_deleted_count": int(wait_pg(f"pause probe delete {pause_delete_probe_id}", f"SELECT count(*)::text FROM bench.probe WHERE probe_id = {pause_delete_probe_id}", "0", now_ms())["latency_ms"] >= 0 and pg_scalar(f"SELECT count(*)::text FROM bench.probe WHERE probe_id = {pause_delete_probe_id}")),
    "orders_deleted_count": int(wait_pg(f"pause orders delete {pause_delete_order_id}", f"SELECT count(*)::text FROM bench.orders WHERE order_id = {pause_delete_order_id}", "0", now_ms())["latency_ms"] >= 0 and pg_scalar(f"SELECT count(*)::text FROM bench.orders WHERE order_id = {pause_delete_order_id}")),
    "probe_keep_op_seq": wait_pg(f"pause probe keep update {pause_keep_probe_id}", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {pause_keep_probe_id}", "2", now_ms()) and pg_scalar(f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {pause_keep_probe_id}"),
    "probe_existing_op_seq": wait_pg(f"pause probe existing update {pre_pause_probe_id}", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {pre_pause_probe_id}", "3", now_ms()) and pg_scalar(f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {pre_pause_probe_id}"),
    "orders_keep_status_version": wait_pg(f"pause orders keep update {pause_keep_order_id}", f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {pause_keep_order_id}", "PAID:2", now_ms()) and pg_scalar(f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {pause_keep_order_id}"),
    "orders_existing_status_version": wait_pg(f"pause orders existing update {pre_pause_order_id}", f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {pre_pause_order_id}", "SHIPPED:3", now_ms()) and pg_scalar(f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {pre_pause_order_id}"),
}
commit = timed_write(
    f"""
    DELETE FROM dbo.probe WHERE probe_id IN ({pre_pause_probe_id}, {pause_keep_probe_id});
    DELETE FROM dbo.orders WHERE order_id IN ({pre_pause_order_id}, {pause_keep_order_id});
    """
)
row_ops += 4
wait_pg("pause cleanup probe pre", f"SELECT count(*)::text FROM bench.probe WHERE probe_id IN ({pre_pause_probe_id}, {pause_keep_probe_id})", "0", commit)
wait_pg("pause cleanup orders pre", f"SELECT count(*)::text FROM bench.orders WHERE order_id IN ({pre_pause_order_id}, {pause_keep_order_id})", "0", commit)

run(["archs/x3/control.sh", "stop"])
wait_task({"stopped"})
ended = iso_now()

by_group = {}
for item in latencies:
    key = item["label"].split()[0] + "_" + item["label"].split()[1]
    by_group.setdefault(key, []).append(item["latency_ms"])

summary = {
    "arch": "x3",
    "kind": "smoke",
    "run_id": RUN_ID,
    "started_utc": started,
    "ended_utc": ended,
    "capture": "cdc",
    "capture_agent": "log_reader_agent",
    "pollinginterval_s": X3_SAVED_POLLING_INTERVAL,
    "lakebase_project": "sqllb-x3",
    "variant": f"x3-{X3_VARIANT}",
    "row_operations": row_ops,
    "warmup_excluded": True,
    "latency_samples": latencies,
    "latency_summary_ms": {
        key: {
            "n": len(vals),
            "min": min(vals),
            "p50": statistics.median(vals),
            "p95": pct(vals, 95),
            "max": max(vals),
        }
        for key, vals in by_group.items()
    },
    "delete_verification": {
        "probe_deleted_count": int(pg_scalar(f"SELECT count(*)::text FROM bench.probe WHERE probe_id = ANY(ARRAY{probe_ids})")),
        "orders_deleted_count": int(pg_scalar(f"SELECT count(*)::text FROM bench.orders WHERE order_id = ANY(ARRAY{order_ids})")),
    },
    "pause_resume_verification": pause_resume,
    "dms_apply_exceptions_count": int(pg_scalar("SELECT CASE WHEN to_regclass('bench.awsdms_apply_exceptions') IS NULL THEN '0' ELSE (SELECT count(*)::text FROM bench.awsdms_apply_exceptions) END") or "0"),
    "task_status_after_stop": dms_task_status(),
    "source_state_removed": not os.path.exists(os.path.join(os.environ.get("SQLLB_STATE_DIR", ""), "archs/X3/source-state.json")),
}

for directory in [RESULTS_DIR, STATE_RESULTS_DIR]:
    with open(os.path.join(directory, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")
    with open(os.path.join(directory, "latencies.csv"), "w", encoding="utf-8") as f:
        f.write("label,commit_est_utc,visible_utc,latency_ms\n")
        for item in latencies:
            f.write(f"{item['label']},{item['commit_est_utc']},{item['visible_utc']},{item['latency_ms']}\n")

print(json.dumps({
    "run_id": RUN_ID,
    "row_operations": row_ops,
    "latency_summary_ms": summary["latency_summary_ms"],
    "task_status_after_stop": summary["task_status_after_stop"],
    "results_dir": RESULTS_DIR,
}, indent=2))
PY
