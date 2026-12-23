#!/usr/bin/env python3
"""D4 build smoke: I/U/D on probe and orders, then Lakebase visibility checks."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import statistics
import subprocess
import sys
import time
from decimal import Decimal

import psycopg
import pymssql


UTC = dt.UTC
METHOD = "Mac clock smoke with persistent SQL Server and Lakebase connections; harness measures official latency from AWS."


def now() -> float:
    return time.time()


def iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_us(t: float) -> dt.datetime:
    return dt.datetime.fromtimestamp(round(t, 6), UTC).replace(tzinfo=None)


def summarize(xs: list[float]) -> dict:
    return {"n": len(xs), "min": round(min(xs)), "median": round(statistics.median(xs)), "max": round(max(xs))} if xs else {}


class Src:
    def __init__(self) -> None:
        self.c = pymssql.connect(
            server=os.environ.get("MSSQL_HOST", "127.0.0.1"),
            port=int(os.environ.get("MSSQL_PORT", "1433")),
            user="bench_writer",
            password=os.environ["MSSQL_BENCH_WRITER_PASSWORD"],
            database="bench_cdc",
            autocommit=False,
            login_timeout=15,
        )

    def exec(self, sql: str, params: tuple) -> tuple[float, float]:
        if os.environ.get("D4_SMOKE_NO_JITTER") != "1":
            time.sleep(random.uniform(0, 5))
        cur = self.c.cursor()
        t0 = now()
        cur.execute(sql, params)
        self.c.commit()
        t1 = now()
        if cur.rowcount != 1:
            raise RuntimeError(f"expected one row, got {cur.rowcount}")
        return t0, t1

    def capture_agent(self) -> dict:
        conn = self.c
        if os.environ.get("MSSQL_SA_PASSWORD"):
            conn = pymssql.connect(
                server=os.environ.get("MSSQL_HOST", "127.0.0.1"),
                port=int(os.environ.get("MSSQL_PORT", "1433")),
                user="sa",
                password=os.environ["MSSQL_SA_PASSWORD"],
                database="bench_cdc",
                autocommit=False,
                login_timeout=15,
            )
        cur = conn.cursor()
        cur.execute("SELECT is_published FROM sys.databases WHERE name = N'bench_cdc'")
        published = bool(cur.fetchone()[0])
        cur.execute("SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(N'bench_cdc') AND job_type = N'capture'")
        row = cur.fetchone()
        conn.commit()
        if conn is not self.c:
            conn.close()
        return {
            "capture_agent": "log-reader-agent (bench_cdc is published)" if published else "cdc-capture-job",
            "pollinginterval_s": None if published or row is None else int(row[0]),
        }

    def row(self, table: str, key: str, kid: int) -> dict | None:
        cur = self.c.cursor(as_dict=True)
        cur.execute(f"SELECT * FROM dbo.{table} WHERE {key} = %d", (kid,))
        row = cur.fetchone()
        self.c.commit()
        return row


class Dst:
    def __init__(self) -> None:
        self.c = psycopg.connect(
            host=os.environ["LAKEBASE_D4_HOST"],
            port=5432,
            dbname="databricks_postgres",
            user=os.environ.get("LAKEBASE_D4_PROBE_USER", "bench_probe"),
            password=os.environ["LAKEBASE_D4_PROBE_PASSWORD"],
            sslmode="require",
            autocommit=True,
            application_name="sqllb-d4-smoke",
            connect_timeout=60,
        )

    def row(self, table: str, key: str, kid: int) -> dict | None:
        with self.c.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(f"SELECT * FROM bench.{table} WHERE {key} = %s", (kid,))
            return cur.fetchone()

    def wait(self, table: str, key: str, kid: int, pred, timeout_s: float) -> tuple[float, dict | None, int]:
        deadline = now() + timeout_s
        polls = 0
        while True:
            p0 = now()
            row = self.row(table, key, kid)
            p1 = now()
            polls += 1
            if pred(row):
                return (p0 + p1) / 2, row, polls
            if p1 > deadline:
                raise TimeoutError(f"{table} {kid}: condition not met after {timeout_s}s")


def bronze_count(ids: list[int]) -> dict:
    if os.environ.get("D4_SKIP_BRONZE_CHECK") == "1":
        return {"skipped": True}
    pattern = "|".join(str(i) for i in ids)
    sql = (
        "SELECT count(*) AS n FROM lakebase_sqlserver_catalog.sqllb_d4.bronze_events "
        f"WHERE regexp_like(coalesce(value_json, '') || coalesce(key_json, ''), '{pattern}')"
    )
    try:
        out = subprocess.check_output(
            ["databricks", "experimental", "aitools", "tools", "query", sql, "--profile", os.environ.get("DBX_PROFILE", "sqlserver-lakebase")],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=120,
        )
        return {"query": sql, "raw": out.strip()}
    except Exception as exc:  # noqa: BLE001
        return {"query": sql, "error": str(exc)}


def run_iud(args) -> dict:
    src, dst = Src(), Dst()
    base = int(now())
    run_id = f"d4-smoke-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}-{args.trigger_label}"
    probe_ids = [9_400_000_000_000_000 + base * 100 + i for i in range(args.n)]
    order_ids = [9_500_000_000_000_000 + base * 100 + i for i in range(args.n)]
    samples = []

    def record(table: str, op: str, kid: int, t0: float, t1: float, vis: float, polls: int) -> None:
        lat = (vis - (t0 + t1) / 2) * 1000
        samples.append({"table": table, "op": op, "id": kid, "commit_est_utc": iso((t0 + t1) / 2), "visible_utc": iso(vis), "latency_ms": round(lat), "polls": polls})
        print(f"  {table:6} {op} {kid}: {lat:7.0f} ms polls={polls}", file=sys.stderr)

    agent_before = src.capture_agent()
    for kid in probe_ids:
        sent = now()
        t0, t1 = src.exec("INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)", (kid, run_id, utc_us(sent), "d4 smoke insert"))
        vis, _row, polls = dst.wait("probe", "probe_id", kid, lambda r: r is not None, args.timeout)
        record("probe", "I", kid, t0, t1, vis, polls)
    for kid in probe_ids:
        t0, t1 = src.exec("UPDATE dbo.probe SET op_seq = op_seq + 1, client_sent_utc = %s, payload = %s WHERE probe_id = %d", (utc_us(now()), "d4 smoke update", kid))
        vis, _row, polls = dst.wait("probe", "probe_id", kid, lambda r: r is not None and r["op_seq"] == 1, args.timeout)
        record("probe", "U", kid, t0, t1, vis, polls)
    for kid in probe_ids:
        t0, t1 = src.exec("DELETE FROM dbo.probe WHERE probe_id = %d", (kid,))
        vis, _row, polls = dst.wait("probe", "probe_id", kid, lambda r: r is None, args.timeout)
        record("probe", "D", kid, t0, t1, vis, polls)
    for i, kid in enumerate(order_ids):
        t0, t1 = src.exec("INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc) VALUES (%d, %d, %s, %s, %s, 1, SYSUTCDATETIME())", (kid, 5200 + i, "new", Decimal("123.45"), "d4 smoke",))
        vis, _row, polls = dst.wait("orders", "order_id", kid, lambda r: r is not None, args.timeout)
        record("orders", "I", kid, t0, t1, vis, polls)
    for kid in order_ids:
        t0, t1 = src.exec("UPDATE dbo.orders SET status = %s, amount = amount + 0.01, note = NULL, version = version + 1, updated_utc = SYSUTCDATETIME() WHERE order_id = %d", ("paid", kid))
        vis, _row, polls = dst.wait("orders", "order_id", kid, lambda r: r is not None and r["version"] == 2, args.timeout)
        record("orders", "U", kid, t0, t1, vis, polls)
    for kid in order_ids:
        t0, t1 = src.exec("DELETE FROM dbo.orders WHERE order_id = %d", (kid,))
        vis, _row, polls = dst.wait("orders", "order_id", kid, lambda r: r is None, args.timeout)
        record("orders", "D", kid, t0, t1, vis, polls)

    by = {}
    for sample in samples:
        by.setdefault(f"{sample['table']}.{sample['op']}", []).append(sample["latency_ms"])
    ids = probe_ids + order_ids
    return {
        "kind": "smoke",
        "arch": "d4",
        "test": "iud",
        "trigger": args.trigger_label,
        "run_id": run_id,
        **agent_before,
        "capture_agent_after": src.capture_agent()["capture_agent"],
        "started_utc": samples[0]["commit_est_utc"],
        "ended_utc": samples[-1]["visible_utc"],
        "source_rows": {"probe": len(probe_ids), "orders": len(order_ids), "total": len(ids)},
        "source_write_operations": len(samples),
        "latency_ms": {k: summarize(v) for k, v in by.items()},
        "latency_ms_all": summarize([s["latency_ms"] for s in samples]),
        "target_rows_left_after_deletes": {"probe": sum(dst.row("probe", "probe_id", k) is not None for k in probe_ids), "orders": sum(dst.row("orders", "order_id", k) is not None for k in order_ids)},
        "bronze": {"expected_min_records_for_ids": len(samples) + len(ids), "observed": bronze_count(ids)},
        "method": METHOD,
        "samples": samples,
    }


def run_write(args) -> dict:
    src = Src()
    base = int(now())
    run_id = f"d4-restart-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    ids = [9_600_000_000_000_000 + base * 100 + i for i in range(args.n)]
    rows = []
    for kid in ids:
        t0, t1 = src.exec(
            "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)",
            (kid, run_id, utc_us(now()), "d4 restart proof"),
        )
        rows.append({"probe_id": kid, "commit_est_utc": iso((t0 + t1) / 2), "commit_est": (t0 + t1) / 2})
    out = {"kind": "smoke", "arch": "d4", "test": "restart-write", "run_id": run_id, **src.capture_agent(), "rows": rows}
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    return out


def run_verify(args) -> dict:
    with open(args.file, encoding="utf-8") as f:
        written = json.load(f)
    src, dst = Src(), Dst()
    arrived = []
    for row in written["rows"]:
        vis, got, polls = dst.wait("probe", "probe_id", row["probe_id"], lambda r: r is not None and r["op_seq"] == 0, args.timeout)
        arrived.append({"probe_id": row["probe_id"], "visible_utc": iso(vis), "commit_to_visible_s": round(vis - row["commit_est"], 1), "polls": polls, "target_run_id": got["run_id"]})
    deleted = []
    for row in written["rows"]:
        t0, t1 = src.exec("DELETE FROM dbo.probe WHERE probe_id = %d", (row["probe_id"],))
        vis, _got, polls = dst.wait("probe", "probe_id", row["probe_id"], lambda r: r is None, args.timeout)
        deleted.append({"probe_id": row["probe_id"], "delete_latency_ms": round((vis - (t0 + t1) / 2) * 1000), "polls": polls})
    ids = [r["probe_id"] for r in written["rows"]]
    return {
        "kind": "smoke",
        "arch": "d4",
        "test": "restart-verify",
        "source_file": args.file,
        **src.capture_agent(),
        "arrived": arrived,
        "deleted": deleted,
        "bronze": {"expected_min_records_for_ids": len(ids) * 3, "observed": bronze_count(ids)},
        "ok": len(arrived) == len(ids) and len(deleted) == len(ids),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    iud = sub.add_parser("iud")
    iud.add_argument("--n", type=int, default=5)
    iud.add_argument("--timeout", type=float, default=600)
    iud.add_argument("--trigger-label", default=os.environ.get("D4_TRIGGER", "1s"))
    write = sub.add_parser("write")
    write.add_argument("--n", type=int, default=2)
    write.add_argument("--out", required=True)
    verify = sub.add_parser("verify")
    verify.add_argument("file")
    verify.add_argument("--timeout", type=float, default=900)
    args = ap.parse_args()
    fn = {"iud": run_iud, "write": run_write, "verify": run_verify}[args.cmd]
    print(json.dumps(fn(args), default=str))


if __name__ == "__main__":
    main()

