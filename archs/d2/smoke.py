#!/usr/bin/env python3
"""Arch D2 smoke test: INSERT / UPDATE / DELETE on bench_ct dbo.probe and dbo.orders,
timed from source commit to Delta visibility (CDF _commit_timestamp) to Lakebase visibility.

Run through archs/d2/smoke.sh (sources lib.sh for names, runs with psycopg via uv):
    archs/d2/smoke.sh [--probes 5] [--orders 3] [--label default]

Timing (all wall clocks NTP-synced; the Mac is the "on-prem" host):
  commit_est     midpoint of send and ack of the sqlcmd statement (Mac clock)
  db_commit_utc  SYSUTCDATETIME() inside the statement (SQL Server clock, cross-check)
  delta_ts       _commit_timestamp of the matching row in table_changes() on the LFC
                 destination table (Databricks clock) = "Delta visible"
  lakebase_ts    first poll (every --poll-ms) of Lakebase that sees the change (Mac clock),
                 recorded when the poll returns; precision ~ poll interval + one RTT

Writes per run: (probes + orders) x 3 statements, one row each.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

import psycopg

D2_DIR = Path(__file__).resolve().parent
UTC = dt.UTC


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"smoke: {name} is not set (run via archs/d2/smoke.sh)")
    return value


def read_env_file(path: str, key: str) -> str:
    """Read one key from .env without executing it (same rules as scripts/lib/env.sh)."""
    for line in Path(path).read_text().splitlines():
        if line.startswith(key + "="):
            val = line[len(key) + 1 :].rstrip("\r")
            if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                val = val[1:-1]
            return val
    sys.exit(f"smoke: {key} missing from {path}")


def iso(ts: float) -> str:
    return (
        dt.datetime.fromtimestamp(ts, UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def dbx_json(*args: str):
    cmd = ["databricks", "--profile", env("DBX_PROFILE"), *args, "-o", "json"]
    child = {k: v for k, v in os.environ.items() if k != "DATABRICKS_WORKSPACE_ID"}
    return json.loads(
        subprocess.run(
            cmd, check=True, capture_output=True, text=True, env=child
        ).stdout
    )


def warehouse_sql(statement: str) -> list[list]:
    out = subprocess.run(
        [sys.executable, "-I", str(D2_DIR / "d2ctl.py"), "sql", statement],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)["rows"]


class Source:
    """bench_ct writes as bench_writer through docker exec + sqlcmd (password via env)."""

    def __init__(self, password: str):
        self.env = {**os.environ, "SQLCMDPASSWORD": password}

    def run(self, statement: str) -> tuple[float, float, str]:
        cmd = [
            "docker", "exec", "-i", "-e", "SQLCMDPASSWORD", os.environ.get("MSSQL_CONTAINER", "sqllb-sqlserver"),
            "/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "bench_writer", "-d", "bench_ct",
            "-b", "-I", "-W", "-h", "-1", "-s", "|", "-Q", "SET NOCOUNT ON; " + statement,
        ]  # fmt: skip
        t_send = time.time()
        res = subprocess.run(
            cmd, check=False, capture_output=True, text=True, env=self.env
        )
        t_ack = time.time()
        if res.returncode != 0:
            raise SystemExit(f"smoke: sqlcmd failed: {res.stdout}{res.stderr}")
        return (
            t_send,
            t_ack,
            res.stdout.strip().splitlines()[-1].strip() if res.stdout.strip() else "",
        )


class Lakebase:
    def __init__(self):
        self.endpoint = env("LB_ENDPOINT")
        self.host = dbx_json("postgres", "get-endpoint", self.endpoint)["status"][
            "hosts"
        ]["host"]
        self.user = dbx_json("current-user", "me")["userName"]
        self.conn = None
        self.token_time = 0.0

    def connect(self):
        token = dbx_json("postgres", "generate-database-credential", self.endpoint)[
            "token"
        ]
        self.conn = psycopg.connect(
            host=self.host, dbname=env("LB_DATABASE"), user=self.user, password=token,
            sslmode="require", autocommit=True, connect_timeout=30,
        )  # fmt: skip
        self.token_time = time.time()

    def query(self, sql: str, params) -> list[tuple]:
        for attempt in range(3):
            try:
                if (
                    self.conn is None
                    or self.conn.closed
                    or time.time() - self.token_time > 2400
                ):
                    self.connect()
                with self.conn.cursor() as cur:
                    cur.execute(sql, params)
                    return cur.fetchall()
            except (
                psycopg.OperationalError
            ) as exc:  # suspended compute waking, token expiry
                print(
                    f"smoke: lakebase reconnect after: {exc}".strip(), file=sys.stderr
                )
                self.conn = None
                time.sleep(1 + attempt)
        raise SystemExit("smoke: Lakebase unreachable")


def probe_sql(op: str, pid: int, run_id: str, sent: str) -> str:
    if op == "insert":
        return (
            "INSERT dbo.probe(probe_id,run_id,op_seq,client_sent_utc,db_commit_utc,payload) "
            f"OUTPUT inserted.db_commit_utc VALUES ({pid},'{run_id}',0,'{sent}',SYSUTCDATETIME(),'d2-smoke');"
        )
    if op == "update":
        return (
            f"UPDATE dbo.probe SET op_seq=1, client_sent_utc='{sent}', db_commit_utc=SYSUTCDATETIME() "
            f"OUTPUT inserted.db_commit_utc WHERE probe_id={pid};"
        )
    return f"DELETE dbo.probe OUTPUT SYSUTCDATETIME() WHERE probe_id={pid};"


def orders_sql(op: str, oid: int) -> str:
    if op == "insert":
        return (
            "INSERT dbo.orders(order_id,customer_id,status,amount,note,version,updated_utc) "
            f"OUTPUT inserted.updated_utc VALUES ({oid},7,'new',10.50,N'd2 smoke ü',1,SYSUTCDATETIME());"
        )
    if op == "update":
        return (
            "UPDATE dbo.orders SET status='shipped', amount=11.25, note=N'updated ✓', version=2, "
            f"updated_utc=SYSUTCDATETIME() OUTPUT inserted.updated_utc WHERE order_id={oid};"
        )
    return f"DELETE dbo.orders OUTPUT SYSUTCDATETIME() WHERE order_id={oid};"


def visible(op: str, table: str, row) -> bool:
    """Is the change for `op` visible, given the Lakebase row (None = absent)?"""
    if op == "delete":
        return row is None
    if row is None:
        return False
    if table == "probe":
        return row[1] == (0 if op == "insert" else 1)
    return row[1] == (1 if op == "insert" else 2)


def check_orders_row(row) -> list[str]:
    """Value check after the update (types/encoding through LFC + synced table)."""
    problems = []
    _, version, status, amount, note, updated = row
    if (version, status, str(amount), note) != (2, "shipped", "11.25", "updated ✓"):
        problems.append(f"orders row values {row[1:5]!r}")
    if updated is None:
        problems.append("orders.updated_utc is NULL")
    return problems


def delta_version(table: str) -> int:
    rows = warehouse_sql(f"DESCRIBE HISTORY {table} LIMIT 1")
    return int(rows[0][0])


def stats(values: list[float]) -> dict:
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        "min": round(min(values), 2),
        "p50": round(statistics.median(values), 2),
        "max": round(max(values), 2),
        "mean": round(statistics.fmean(values), 2),
    }


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--probes", type=int, default=5)
    ap.add_argument("--orders", type=int, default=3)
    ap.add_argument("--label", default="default")
    ap.add_argument(
        "--spacing", type=float, default=3.0, help="seconds between writes in a phase"
    )
    ap.add_argument("--poll-ms", type=int, default=250)
    ap.add_argument(
        "--timeout", type=float, default=1200, help="per-phase visibility timeout (s)"
    )
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    if args.probes + args.orders > 16:
        sys.exit("smoke: keep smoke writes small (contract: <= 50 rows in total)")
    if (
        Path(env("SQLLB_STATE_DIR"), "RUN_IN_PROGRESS").exists()
        and (args.probes + args.orders) * 3 > 10
    ):
        sys.exit("smoke: RUN_IN_PROGRESS exists; at most 10 source writes allowed")

    cat, sch = env("UC_CATALOG"), env("UC_SCHEMA")
    delta = {"probe": f"{cat}.{sch}.probe", "orders": f"{cat}.{sch}.orders"}
    src = Source(read_env_file(env("ENV_FILE"), "MSSQL_BENCH_WRITER_PASSWORD"))
    lb = Lakebase()
    lb.query("SELECT 1", None)

    epoch = int(time.time())
    run_id = f"d2-smoke-{args.label}-{epoch}"
    probe_ids = [
        9_000_000_000_000 + (epoch % 10_000_000) * 100 + i for i in range(args.probes)
    ]
    order_ids = [
        9_200_000_000_000 + (epoch % 10_000_000) * 100 + i for i in range(args.orders)
    ]
    v0 = {t: delta_version(n) for t, n in delta.items()}
    print(f"smoke: run {run_id}; delta start versions {v0}", file=sys.stderr)

    samples: list[dict] = []
    problems: list[str] = []
    started = time.time()
    for op in ("insert", "update", "delete"):
        pending: dict[tuple[str, int], dict] = {}
        work = [("probe", i) for i in probe_ids] + [("orders", i) for i in order_ids]
        for table, key in work:
            sent = dt.datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
            stmt = (
                probe_sql(op, key, run_id, sent)
                if table == "probe"
                else orders_sql(op, key)
            )
            t_send, t_ack, db_ts = src.run(stmt)
            s = {
                "table": table, "key": key, "op": op, "t_send": t_send, "t_ack": t_ack,
                "commit_est": (t_send + t_ack) / 2, "db_commit_utc": db_ts, "lakebase_ts": None,
            }  # fmt: skip
            samples.append(s)
            pending[(table, key)] = s
            time.sleep(args.spacing)
        deadline = time.time() + args.timeout
        while pending and time.time() < deadline:
            for table, col, cols in (
                ("probe", "probe_id", "probe_id, op_seq"),
                (
                    "orders",
                    "order_id",
                    "order_id, version, status, amount, note, updated_utc",
                ),
            ):
                keys = [k for (t, k) in pending if t == table]
                if not keys:
                    continue
                rows = {
                    r[0]: r
                    for r in lb.query(
                        f"SELECT {cols} FROM bench.{table} WHERE {col} = ANY(%s)",
                        (keys,),
                    )
                }
                now = time.time()
                for k in keys:
                    if visible(op, table, rows.get(k)):
                        s = pending.pop((table, k))
                        s["lakebase_ts"] = now
                        if table == "orders" and op == "update":
                            problems += check_orders_row(rows[k])
            time.sleep(args.poll_ms / 1000)
        for (table, k), s in pending.items():
            problems.append(
                f"{op} {table} {k} not visible in Lakebase after {args.timeout}s"
            )
        done = [s for s in samples if s["op"] == op and s["lakebase_ts"]]
        lat = [s["lakebase_ts"] - s["commit_est"] for s in done]
        print(
            f"smoke: {op}: {len(done)} visible, end-to-end {stats(lat)}",
            file=sys.stderr,
        )

    # Delta hop: the CDF row that carries each change (SCD type 1 destination).
    want = {
        "insert": ("insert",),
        "update": ("update_postimage", "insert"),
        "delete": ("delete",),
    }
    for table, keycol, opcol in (
        ("probe", "probe_id", "op_seq"),
        ("orders", "order_id", "version"),
    ):
        keys = [s["key"] for s in samples if s["table"] == table]
        if not keys:
            continue
        rows = warehouse_sql(
            f"SELECT {keycol}, {opcol}, _change_type, _commit_version, CAST(_commit_timestamp AS STRING) "
            f"FROM table_changes('{delta[table]}', {v0[table] + 1}) WHERE {keycol} IN ({','.join(map(str, keys))}) "
            f"ORDER BY _commit_version"
        )
        for s in (x for x in samples if x["table"] == table):
            first = (0, 1) if table == "probe" else (1, 2)
            expect_val = {"insert": first[0], "update": first[1], "delete": None}[
                s["op"]
            ]
            for key, val, ctype, ver, ts in rows:
                if (
                    int(key) == s["key"]
                    and ctype in want[s["op"]]
                    and (expect_val is None or int(val) == expect_val)
                ):
                    s["delta_version"] = int(ver)
                    s["delta_ts"] = (
                        dt.datetime.fromisoformat(ts.replace(" ", "T"))
                        .replace(tzinfo=UTC)
                        .timestamp()
                    )
                    break

    for s in samples:
        if s.get("lakebase_ts"):
            s["e2e_s"] = round(s["lakebase_ts"] - s["commit_est"], 3)
        if s.get("delta_ts"):
            s["source_to_delta_s"] = round(s["delta_ts"] - s["commit_est"], 3)
            if s.get("lakebase_ts"):
                s["delta_to_lakebase_s"] = round(s["lakebase_ts"] - s["delta_ts"], 3)
        for k in ("t_send", "t_ack", "commit_est", "lakebase_ts", "delta_ts"):
            if s.get(k):
                s[k] = iso(s[k])

    summary = {}
    for table in ("probe", "orders"):
        for op in ("insert", "update", "delete"):
            rows = [s for s in samples if s["table"] == table and s["op"] == op]
            if rows:
                summary[f"{table}.{op}"] = {
                    "e2e_s": stats([s["e2e_s"] for s in rows if "e2e_s" in s]),
                    "source_to_delta_s": stats(
                        [
                            s["source_to_delta_s"]
                            for s in rows
                            if "source_to_delta_s" in s
                        ]
                    ),
                    "delta_to_lakebase_s": stats(
                        [
                            s["delta_to_lakebase_s"]
                            for s in rows
                            if "delta_to_lakebase_s" in s
                        ]
                    ),
                }
    result = {
        "arch": "D2",
        "label": args.label,
        "run_id": run_id,
        "started_utc": iso(started),
        "ended_utc": iso(time.time()),
        "run_mode": os.environ.get("D2_RUN_MODE", ""),
        "source_writes": len(samples),
        "delta_start_versions": v0,
        "lakebase": {
            "endpoint": lb.endpoint,
            "host": lb.host,
            "tables": ["bench.probe", "bench.orders"],
        },
        "problems": problems,
        "summary": summary,
        "samples": samples,
    }
    out = args.out or str(Path(env("D2_STATE_DIR"), f"smoke-{args.label}-{epoch}.json"))
    Path(out).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"out": out, "problems": problems, "summary": summary}, indent=1))
    if problems:
        sys.exit(1)


if __name__ == "__main__":
    main()
