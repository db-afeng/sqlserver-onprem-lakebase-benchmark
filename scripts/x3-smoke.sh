#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
env_load LAKEBASE_X3_HOST LAKEBASE_X3_DATABASE LAKEBASE_X3_USER LAKEBASE_X3_PASSWORD MSSQL_BENCH_WRITER_PASSWORD
env_require LAKEBASE_X3_HOST LAKEBASE_X3_DATABASE LAKEBASE_X3_USER LAKEBASE_X3_PASSWORD MSSQL_BENCH_WRITER_PASSWORD

run_id="x3-smoke-$(date -u +%Y%m%dT%H%M%SZ)"
results_dir="results/X3/$run_id"
state_results_dir="$SQLLB_STATE_DIR/results/X3/$run_id"
mkdir -p "$results_dir" "$state_results_dir"

export RUN_ID="$run_id"
export RESULTS_DIR="$results_dir"
export STATE_RESULTS_DIR="$state_results_dir"
export X3_VARIANT=lowlat

archs/x3/control.sh start

cleanup() {
  X3_VARIANT=lowlat archs/x3/control.sh stop >/dev/null || true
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
            "Name=replication-task-id,Values=x3-lowlat",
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

# INSERT/UPDATE/DELETE on probe.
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

# Stop/resume checkpoint check. Write while stopped, then resume.
run(["archs/x3/control.sh", "stop"])
wait_task({"stopped"})
checkpoint_probe_keep = base + 1000
checkpoint_probe_delete = base + 1001
checkpoint_order_keep = base + 1100
checkpoint_order_delete = base + 1101

timed_write(
    f"""
    INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
    VALUES ({checkpoint_probe_keep}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'checkpoint-keep'),
           ({checkpoint_probe_delete}, {sql_quote(RUN_ID)}, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), 'checkpoint-delete');
    UPDATE dbo.probe SET op_seq = 2, payload = 'checkpoint-updated' WHERE probe_id = {checkpoint_probe_keep};
    DELETE FROM dbo.probe WHERE probe_id = {checkpoint_probe_delete};
    INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc)
    VALUES ({checkpoint_order_keep}, 2001, 'NEW', 20.00, 'checkpoint-keep', 1, SYSUTCDATETIME()),
           ({checkpoint_order_delete}, 2002, 'NEW', 21.00, 'checkpoint-delete', 1, SYSUTCDATETIME());
    UPDATE dbo.orders SET status = 'PAID', version = 2, updated_utc = SYSUTCDATETIME() WHERE order_id = {checkpoint_order_keep};
    DELETE FROM dbo.orders WHERE order_id = {checkpoint_order_delete};
    """
)
row_ops += 8

run(["archs/x3/control.sh", "start"])
wait_task({"running"})
checkpoint = {
    "probe_keep": wait_pg("checkpoint probe keep", f"SELECT op_seq::text FROM bench.probe WHERE probe_id = {checkpoint_probe_keep}", "2", now_ms()),
    "probe_delete": wait_pg("checkpoint probe delete", f"SELECT count(*)::text FROM bench.probe WHERE probe_id = {checkpoint_probe_delete}", "0", now_ms()),
    "order_keep": wait_pg("checkpoint order keep", f"SELECT status || ':' || version::text FROM bench.orders WHERE order_id = {checkpoint_order_keep}", "PAID:2", now_ms()),
    "order_delete": wait_pg("checkpoint order delete", f"SELECT count(*)::text FROM bench.orders WHERE order_id = {checkpoint_order_delete}", "0", now_ms()),
}

run(["archs/x3/control.sh", "stop"])
wait_task({"stopped"})
ended = iso_now()

by_group = {}
for item in latencies:
    key = item["label"].split()[0] + "_" + item["label"].split()[1]
    by_group.setdefault(key, []).append(item["latency_ms"])

summary = {
    "arch": "x3",
    "run_id": RUN_ID,
    "started_utc": started,
    "ended_utc": ended,
    "variant": "lowlat",
    "row_operations": row_ops,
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
    "checkpoint_resume": checkpoint,
    "delete_verification": {
        "probe_deleted_count": pg_scalar(f"SELECT count(*)::text FROM bench.probe WHERE probe_id = ANY(ARRAY{probe_ids + [checkpoint_probe_delete]})"),
        "orders_deleted_count": pg_scalar(f"SELECT count(*)::text FROM bench.orders WHERE order_id = ANY(ARRAY{order_ids + [checkpoint_order_delete]})"),
    },
    "task_status_after_stop": dms_task_status(),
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
