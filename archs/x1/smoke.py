#!/usr/bin/env python3
"""X1 smoke test: INSERT / UPDATE / DELETE on bench_cdc dbo.probe and dbo.orders
must reach Lakebase sqllb-x1 bench.probe / bench.orders, with rough latencies.

Run through archs/x1/smoke.sh (loads credentials from .env into the environment;
nothing is printed or passed on argv):

  smoke.sh iud [--n 5]              N inserts, N updates, N deletes per table (3N writes per table)
  smoke.sh write --n 2 --out F      insert N probe rows (for restart proofs), ids -> F
  smoke.sh verify F [--timeout S]   wait until F's rows are in Lakebase, then delete them at the
                                    source and wait until they are gone
  smoke.sh reconcile                read-only: all rows of both tables, source vs target

Latency (Mac clock): commit_est = midpoint of execute+commit on a persistent local
connection to SQL Server (~1 ms); visible = midpoint of the first Lakebase poll that
sees the change (back-to-back polls over the ~150-200 ms Mac <-> us-west-2 path), so
each sample carries about +/- half a Lakebase RTT of error. The harness in AWS
measures this properly; this is a smoke check.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import statistics
import sys
import time
from decimal import Decimal

import psycopg
import pymssql

UTC = dt.UTC
METHOD = (
    "Mac clock. commit_est = midpoint of execute+commit on a persistent local connection to SQL Server; "
    "visible = midpoint of the first Lakebase poll (back-to-back, Mac <-> us-west-2) that sees the change. "
    "Each sample carries about +/- half a Lakebase RTT of error."
)


def now() -> float:
    return time.time()


def utc_us(t: float) -> dt.datetime:
    """Naive UTC datetime, microsecond-clean (survives DATETIME2(7) -> timestamp(6))."""
    return dt.datetime.fromtimestamp(round(t, 6), UTC).replace(tzinfo=None)


def iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _int_or_none(v: str | None) -> int | None:
    try:
        return int(v) if v not in (None, "") else None
    except ValueError:
        return None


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
        cur = self.c.cursor()
        t0 = now()
        cur.execute(sql, params)
        self.c.commit()
        t1 = now()
        if cur.rowcount != 1:
            raise RuntimeError(f"expected 1 row, got {cur.rowcount}: {sql}")
        return t0, t1

    def capture_agent(self) -> dict:
        """Which process fills the CDC change tables right now (contract §9: record it with every smoke)."""
        cur = self.c.cursor()
        cur.execute("SELECT is_published FROM sys.databases WHERE name = N'bench_cdc'")
        published = bool(cur.fetchone()[0])
        self.c.commit()
        return {
            "capture_agent": "log-reader-agent (bench_cdc is published)" if published else "cdc-capture-job",
            "pollinginterval_s": None if published else _int_or_none(os.environ.get("SMOKE_POLLINGINTERVAL_S")),
            "pollinginterval_source": os.environ.get("SMOKE_POLLINGINTERVAL_SOURCE", "unknown"),
        }

    def row(self, table: str, key: str, kid: int) -> dict | None:
        cur = self.c.cursor(as_dict=True)
        cur.execute(f"SELECT * FROM dbo.{table} WHERE {key} = %d", (kid,))
        r = cur.fetchone()
        self.c.commit()
        return r


class Dst:
    def __init__(self) -> None:
        self.c = psycopg.connect(
            host=os.environ["LAKEBASE_X1_HOST"],
            port=5432,
            dbname="databricks_postgres",
            user=os.environ.get("LAKEBASE_X1_PROBE_USER", "bench_probe"),
            password=os.environ["LAKEBASE_X1_PROBE_PASSWORD"],
            sslmode="require",
            autocommit=True,
            application_name="sqllb-x1-smoke",
            connect_timeout=60,
        )

    def row(self, table: str, key: str, kid: int) -> dict | None:
        with self.c.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(f"SELECT * FROM bench.{table} WHERE {key} = %s", (kid,))
            return cur.fetchone()

    def rtt_ms(self, n: int = 5) -> list[float]:
        out = []
        for _ in range(n):
            t0 = now()
            self.c.execute("SELECT 1")
            out.append((now() - t0) * 1000)
        return out

    def wait(self, table: str, key: str, kid: int, pred, timeout_s: float) -> tuple[float, dict | None, int]:
        deadline = now() + timeout_s
        polls = 0
        while True:
            p0 = now()
            r = self.row(table, key, kid)
            p1 = now()
            polls += 1
            if pred(r):
                return (p0 + p1) / 2, r, polls
            if p1 > deadline:
                raise TimeoutError(f"{table} {key}={kid}: condition not met after {timeout_s}s")


def same(src: dict | None, dst: dict | None, cols: list[str]) -> list[str]:
    """Columns whose values differ (timestamps compared at microsecond precision)."""
    if src is None or dst is None:
        return ["<row missing>"]
    bad = []
    for c in cols:
        a, b = src[c], dst[c]
        if isinstance(a, dt.datetime) and isinstance(b, dt.datetime):
            if abs((a - b).total_seconds()) > 1e-6:
                bad.append(c)
        elif isinstance(a, Decimal) or isinstance(b, Decimal):
            if Decimal(str(a)) != Decimal(str(b)):
                bad.append(c)
        elif a != b:
            bad.append(c)
    return bad


PROBE_COLS = ["probe_id", "run_id", "op_seq", "client_sent_utc", "db_commit_utc", "payload"]
ORDER_COLS = ["order_id", "customer_id", "status", "amount", "note", "version", "updated_utc"]


def summarize(xs: list[float]) -> dict:
    if not xs:
        return {}
    return {
        "n": len(xs),
        "min": round(min(xs)),
        "median": round(statistics.median(xs)),
        "max": round(max(xs)),
        "mean": round(statistics.fmean(xs)),
    }


def run_iud(args) -> dict:
    src, dst = Src(), Dst()
    base_s = int(now())
    run_id = f"x1-smoke-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    # Unique, run-scoped ids far away from the harness/workload ranges.
    probe_ids = [9_100_000_000_000_000_000 // 1000 + base_s * 100 + i for i in range(args.n)]
    order_ids = [9_200_000_000_000_000_000 // 1000 + base_s * 100 + i for i in range(args.n)]
    lb_rtt = dst.rtt_ms()
    agent_before = src.capture_agent()
    samples: list[dict] = []

    def record(table, op, kid, t0, t1, vis, polls, diff):
        lat = (vis - (t0 + t1) / 2) * 1000
        samples.append(
            {
                "table": table,
                "op": op,
                "id": kid,
                "commit_est_utc": iso((t0 + t1) / 2),
                "visible_utc": iso(vis),
                "latency_ms": round(lat),
                "polls": polls,
                "mismatch": diff,
            }
        )
        print(
            f"  {table:6} {op} {kid}: {lat:7.0f} ms  polls={polls} {'OK' if not diff else 'MISMATCH ' + str(diff)}",
            file=sys.stderr,
        )

    # ---------------------------------------------------------------- probe ---
    for kid in probe_ids:
        sent = now()
        t0, t1 = src.exec(
            "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)",
            (kid, run_id, utc_us(sent), "x1 smoke insert"),
        )
        vis, r, polls = dst.wait("probe", "probe_id", kid, lambda r: r is not None, args.timeout)
        record("probe", "I", kid, t0, t1, vis, polls, same(src.row("probe", "probe_id", kid), r, PROBE_COLS))
    for kid in probe_ids:
        t0, t1 = src.exec(
            "UPDATE dbo.probe SET op_seq = op_seq + 1, client_sent_utc = %s, payload = %s WHERE probe_id = %d",
            (utc_us(now()), "x1 smoke update", kid),
        )
        vis, r, polls = dst.wait("probe", "probe_id", kid, lambda r: r is not None and r["op_seq"] == 1, args.timeout)
        record("probe", "U", kid, t0, t1, vis, polls, same(src.row("probe", "probe_id", kid), r, PROBE_COLS))
    for kid in probe_ids:
        t0, t1 = src.exec("DELETE FROM dbo.probe WHERE probe_id = %d", (kid,))
        vis, r, polls = dst.wait("probe", "probe_id", kid, lambda r: r is None, args.timeout)
        record("probe", "D", kid, t0, t1, vis, polls, [] if r is None else ["<row still present>"])

    # --------------------------------------------------------------- orders ---
    for i, kid in enumerate(order_ids):
        t0, t1 = src.exec(
            "INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc) "
            "VALUES (%d, %d, %s, %s, %s, 1, SYSUTCDATETIME())",
            (kid, 4200 + i, "new", Decimal("1234567890.12") if i == 0 else Decimal("-12.34"), "smoke ✓ ünïcödé"),
        )
        vis, r, polls = dst.wait("orders", "order_id", kid, lambda r: r is not None, args.timeout)
        record("orders", "I", kid, t0, t1, vis, polls, same(src.row("orders", "order_id", kid), r, ORDER_COLS))
    for kid in order_ids:
        t0, t1 = src.exec(
            "UPDATE dbo.orders SET status = %s, amount = amount + 0.01, note = NULL, version = version + 1, "
            "updated_utc = SYSUTCDATETIME() WHERE order_id = %d",
            ("paid", kid),
        )
        vis, r, polls = dst.wait("orders", "order_id", kid, lambda r: r is not None and r["version"] == 2, args.timeout)
        record("orders", "U", kid, t0, t1, vis, polls, same(src.row("orders", "order_id", kid), r, ORDER_COLS))
    for kid in order_ids:
        t0, t1 = src.exec("DELETE FROM dbo.orders WHERE order_id = %d", (kid,))
        vis, r, polls = dst.wait("orders", "order_id", kid, lambda r: r is None, args.timeout)
        record("orders", "D", kid, t0, t1, vis, polls, [] if r is None else ["<row still present>"])

    leftovers = {
        "probe": sum(dst.row("probe", "probe_id", k) is not None for k in probe_ids),
        "orders": sum(dst.row("orders", "order_id", k) is not None for k in order_ids),
    }
    by = {}
    for s in samples:
        by.setdefault(f"{s['table']}.{s['op']}", []).append(s["latency_ms"])
    return {
        "kind": "smoke",
        "test": "iud",
        "arch": "x1",
        "run_id": run_id,
        **agent_before,
        "capture_agent_after": src.capture_agent()["capture_agent"],
        "started_utc": samples[0]["commit_est_utc"],
        "ended_utc": samples[-1]["visible_utc"],
        "rows_written_source": len(samples),
        "lakebase_select1_rtt_ms_from_mac": summarize(lb_rtt),
        "latency_ms": {k: summarize(v) for k, v in by.items()},
        "latency_ms_all": summarize([s["latency_ms"] for s in samples]),
        "mismatches": [s for s in samples if s["mismatch"]],
        "target_rows_left_after_deletes": leftovers,
        "ok": not any(s["mismatch"] for s in samples) and not any(leftovers.values()),
        "method": METHOD,
        "samples": samples,
    }


def run_write(args) -> dict:
    src = Src()
    base_s = int(now())
    run_id = f"x1-restart-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    ids = [9_300_000_000_000_000_000 // 1000 + base_s * 100 + i for i in range(args.n)]
    rows = []
    for kid in ids:
        t0, t1 = src.exec(
            "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)",
            (kid, run_id, utc_us(now()), f"x1 restart proof ({args.tag})"),
        )
        rows.append({"probe_id": kid, "commit_est_utc": iso((t0 + t1) / 2), "commit_est": (t0 + t1) / 2})
    out = {
        "kind": "smoke",
        "test": "restart-write",
        "arch": "x1",
        "tag": args.tag,
        "run_id": run_id,
        **src.capture_agent(),
        "rows": rows,
    }
    with open(args.out, "w") as f:
        json.dump(out, f, indent=2)
    return out


def run_verify(args) -> dict:
    with open(args.file) as f:
        w = json.load(f)
    src, dst = Src(), Dst()
    t_start = now()
    arrived = []
    for r in w["rows"]:
        vis, row, _polls = dst.wait("probe", "probe_id", r["probe_id"], lambda x: x is not None, args.timeout)
        diff = same(src.row("probe", "probe_id", r["probe_id"]), row, PROBE_COLS)
        arrived.append(
            {
                "probe_id": r["probe_id"],
                "commit_est_utc": r["commit_est_utc"],
                "visible_utc": iso(vis),
                "commit_to_visible_s": round(vis - r["commit_est"], 1),
                "mismatch": diff,
            }
        )
    deleted = []
    for r in w["rows"]:
        t0, t1 = src.exec("DELETE FROM dbo.probe WHERE probe_id = %d", (r["probe_id"],))
        vis, _row, _polls = dst.wait("probe", "probe_id", r["probe_id"], lambda x: x is None, args.timeout)
        deleted.append({"probe_id": r["probe_id"], "delete_latency_ms": round((vis - (t0 + t1) / 2) * 1000)})
    return {
        "kind": "smoke",
        "test": "restart-verify",
        "arch": "x1",
        "tag": w["tag"],
        **src.capture_agent(),
        "verify_started_utc": iso(t_start),
        "arrived": arrived,
        "deleted": deleted,
        "ok": all(not a["mismatch"] for a in arrived),
    }


def run_reconcile(args) -> dict:
    """Read-only: every row of probe/orders in bench_cdc vs Lakebase bench.* (values compared per column)."""
    src, dst = Src(), Dst()
    out = {
        "kind": "smoke",
        "test": "reconcile",
        "arch": "x1",
        "at_utc": iso(now()),
        **src.capture_agent(),
        "tables": {},
    }
    for table, key, cols in (("probe", "probe_id", PROBE_COLS), ("orders", "order_id", ORDER_COLS)):
        cur = src.c.cursor(as_dict=True)
        cur.execute(f"SELECT * FROM dbo.{table}")
        s_rows = {r[key]: r for r in cur.fetchall()}
        src.c.commit()
        with dst.c.cursor(row_factory=psycopg.rows.dict_row) as dcur:
            dcur.execute(f"SELECT * FROM bench.{table}")
            d_rows = {r[key]: r for r in dcur.fetchall()}
        different = {k: same(s_rows[k], d_rows[k], cols) for k in s_rows.keys() & d_rows.keys()}
        out["tables"][table] = {
            "source_rows": len(s_rows),
            "target_rows": len(d_rows),
            "missing": sorted(s_rows.keys() - d_rows.keys()),
            "extra": sorted(d_rows.keys() - s_rows.keys()),
            "different": {k: v for k, v in different.items() if v},
        }
    out["ok"] = all(not (t["missing"] or t["extra"] or t["different"]) for t in out["tables"].values())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("iud")
    a.add_argument("--n", type=int, default=5)
    a.add_argument("--timeout", type=float, default=300)
    b = sub.add_parser("write")
    b.add_argument("--n", type=int, default=2)
    b.add_argument("--tag", default="restart")
    b.add_argument("--out", required=True)
    c = sub.add_parser("verify")
    c.add_argument("file")
    c.add_argument("--timeout", type=float, default=1800)
    sub.add_parser("reconcile")
    args = ap.parse_args()
    res = {"iud": run_iud, "write": run_write, "verify": run_verify, "reconcile": run_reconcile}[args.cmd](args)
    print(json.dumps(res, default=str))


if __name__ == "__main__":
    main()
