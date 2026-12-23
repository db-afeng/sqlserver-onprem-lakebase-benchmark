#!/usr/bin/env python3
"""D3 smoke test: INSERT / UPDATE / DELETE on bench_cdc dbo.probe and dbo.orders must reach Lakebase
sqllb-d3 bench.probe / bench.orders through Debezium -> MSK -> Spark RTM (foreach writer).

Run through archs/d3/smoke.sh (loads credentials from .env into the environment; nothing is printed or
passed on argv):

  smoke.sh iud [--n 5] [--jitter 5] [--compare-native]
                                    N inserts, N updates, N deletes per table (6N source row writes).
                                    --compare-native also polls scratch.<table>, written from the same
                                    topics by the native format("postgresql") sink (sink_mode=native)
  smoke.sh write --n 2 --out F      insert N probe rows and 1 orders row (restart proof), ids -> F
  smoke.sh verify F [--timeout S]   wait until F's rows are in Lakebase (values compared), then delete them
                                    at the source and wait until they are gone
  smoke.sh reconcile                read-only: every row of both tables, source vs target
  smoke.sh hops RESULT LOGDIR       merge "SQLLB_D3_HOP {...}" executor log lines (commit time and Kafka record
                                    timestamp per change) into RESULT: Kafka -> Lakebase hop per sample

Latency (Mac clock, UTC): commit_est = midpoint of execute+commit on a persistent local connection to SQL
Server (~1 ms); visible = midpoint of the first poll (persistent connection, back-to-back, Mac <-> us-west-2)
that sees the change, so each sample carries about +/- half a Lakebase RTT of error. Each write waits a
random 0..jitter s first, so samples spread over the CDC capture job's scan cycle. The probe harness in
AWS measures this properly; this is a smoke check.
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import random
import statistics
import sys
import time
from decimal import Decimal

import psycopg
import pymssql
from psycopg.rows import dict_row

UTC = dt.UTC
METHOD = (
    "Mac clock (UTC). commit_est = midpoint of execute+commit on a persistent local connection to SQL Server; "
    "visible = midpoint of the first poll (one persistent connection, back-to-back, Mac <-> us-west-2) that sees "
    "the change. Each sample carries about +/- half a Lakebase RTT of error. A random 0..jitter s pause precedes "
    "every write."
)
PROBE_COLS = ["probe_id", "run_id", "op_seq", "client_sent_utc", "db_commit_utc", "payload"]
ORDER_COLS = ["order_id", "customer_id", "status", "amount", "note", "version", "updated_utc"]
KEYS = {"probe": "probe_id", "orders": "order_id"}
COLS = {"probe": PROBE_COLS, "orders": ORDER_COLS}
# Source select lists: DATETIME2(7) read as CAST(... AS datetime2(6)), the precision the harness reconciles at
# (pymssql would otherwise truncate the 7th digit, while D3 rounds like SQL Server's CAST).
DT2 = {"client_sent_utc", "db_commit_utc", "updated_utc"}
SRC_SELECT = {
    t: ", ".join(f"CAST({c} AS datetime2(6)) AS {c}" if c in DT2 else c for c in cols) for t, cols in COLS.items()
}


def now() -> float:
    return time.time()


def utc_us(t: float) -> dt.datetime:
    """Naive UTC datetime, microsecond-clean (survives DATETIME2(7) -> timestamp(6))."""
    return dt.datetime.fromtimestamp(round(t, 6), UTC).replace(tzinfo=None)


def iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def mssql(user: str, password: str, database: str) -> pymssql.Connection:
    return pymssql.connect(
        server=os.environ.get("MSSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MSSQL_PORT", "1433")),
        user=user,
        password=password,
        database=database,
        autocommit=False,
        login_timeout=15,
    )


class Src:
    def __init__(self) -> None:
        self.c = mssql("bench_writer", os.environ["MSSQL_BENCH_WRITER_PASSWORD"], "bench_cdc")

    def exec(self, sql: str, params: tuple) -> tuple[float, float]:
        cur = self.c.cursor()
        t0 = now()
        cur.execute(sql, params)
        self.c.commit()
        t1 = now()
        if cur.rowcount != 1:
            raise RuntimeError(f"expected 1 row, got {cur.rowcount}: {sql}")
        return t0, t1

    def row(self, table: str, kid: int) -> dict | None:
        cur = self.c.cursor(as_dict=True)
        cur.execute(f"SELECT {SRC_SELECT[table]} FROM dbo.{table} WHERE {KEYS[table]} = %d", (kid,))
        r = cur.fetchone()
        self.c.commit()
        return r


def capture_state() -> dict:
    """Who fills the CDC change tables right now, read live (contract §9): msdb.dbo.cdc_jobs as sa (read-only)."""
    out: dict = {"read_utc": iso(now())}
    try:
        c = mssql("sa", os.environ["MSSQL_SA_PASSWORD"], "master")
        cur = c.cursor(as_dict=True)
        cur.execute("SELECT is_published, is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc'")
        db = cur.fetchone()
        cur.execute(
            "SELECT j.job_type, j.pollinginterval, j.maxtrans, j.maxscans, j.continuous, s.name AS job_name, "
            "CASE WHEN a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL THEN 1 ELSE 0 END "
            "AS running FROM msdb.dbo.cdc_jobs j JOIN msdb.dbo.sysjobs s ON s.job_id = j.job_id "
            "OUTER APPLY (SELECT TOP 1 start_execution_date, stop_execution_date FROM msdb.dbo.sysjobactivity "
            "WHERE job_id = j.job_id ORDER BY session_id DESC) a WHERE j.database_id = DB_ID(N'bench_cdc')"
        )
        jobs = cur.fetchall()
        c.close()
        cap = next((j for j in jobs if j["job_type"] == "capture"), None)
        out.update(
            {
                "bench_cdc_is_published": bool(db["is_published"]),
                "cdc_jobs": jobs,
                "capture_agent": (
                    "log_reader_agent (bench_cdc is published)"
                    if db["is_published"]
                    else ("cdc_capture_job" if cap else "none (no capture job!)")
                ),
                "pollinginterval_s": None if (db["is_published"] or not cap) else cap["pollinginterval"],
                "capture_job_running": bool(cap and cap["running"]),
            }
        )
    except Exception as e:  # noqa: BLE001 - recorded, not fatal for a smoke
        out["error"] = f"{type(e).__name__}: {e}"
    return out


class Dst:
    """One persistent connection for all polling (bench_probe, read-only)."""

    def __init__(self) -> None:
        self.c = psycopg.connect(
            host=os.environ["LAKEBASE_D3_HOST"],
            port=5432,
            dbname="databricks_postgres",
            user=os.environ.get("LAKEBASE_D3_PROBE_USER", "bench_probe"),
            password=os.environ["LAKEBASE_D3_PROBE_PASSWORD"],
            sslmode="require",
            autocommit=True,
            application_name="sqllb-d3-smoke",
            connect_timeout=60,
        )

    def rows(self, table: str, kid: int, native: bool) -> tuple[dict | None, dict | None]:
        k = KEYS[table]
        with self.c.cursor(row_factory=dict_row) as cur:
            if native:
                cur.execute(
                    f"SELECT (SELECT row_to_json(b) FROM bench.{table} b WHERE {k} = %s) AS b, "
                    f"(SELECT row_to_json(s) FROM scratch.{table} s WHERE {k} = %s) AS s",
                    (kid, kid),
                )
            else:
                cur.execute(
                    f"SELECT (SELECT row_to_json(b) FROM bench.{table} b WHERE {k} = %s) AS b, NULL AS s", (kid,)
                )
            r = cur.fetchone()
        return r["b"], r["s"]

    def rtt_ms(self, n: int = 5) -> list[float]:
        out = []
        for _ in range(n):
            t0 = now()
            self.c.execute("SELECT 1")
            out.append((now() - t0) * 1000)
        return out

    def wait(self, table: str, kid: int, pred, timeout_s: float, native: bool, native_grace_s: float) -> dict:
        """Poll until pred(bench row); with native, keep polling scratch until pred(scratch row) or grace expires."""
        deadline = now() + timeout_s
        res: dict = {"polls": 0, "visible": None, "row": None, "native_visible": None, "native_row": None}
        native_deadline = None
        while True:
            p0 = now()
            b, s = self.rows(table, kid, native)
            p1 = now()
            res["polls"] += 1
            mid = (p0 + p1) / 2
            if res["visible"] is None and pred(b):
                res["visible"], res["row"] = mid, b
                native_deadline = p1 + native_grace_s
            if native and res["native_visible"] is None:
                res["native_row"] = s
                if pred(s):
                    res["native_visible"] = mid
            done_b = res["visible"] is not None
            done_n = (not native) or res["native_visible"] is not None or (native_deadline and p1 > native_deadline)
            if done_b and done_n:
                return res
            if p1 > deadline:
                if not done_b:
                    raise TimeoutError(f"{table} {KEYS[table]}={kid}: condition not met after {timeout_s}s")
                return res


def norm(v):
    if isinstance(v, dt.datetime):
        return v.replace(tzinfo=None).isoformat(timespec="microseconds")
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, str) and len(v) >= 19 and v[4] == "-" and v[10] == "T":  # row_to_json timestamp
        return dt.datetime.fromisoformat(v).isoformat(timespec="microseconds")
    if isinstance(v, float):
        return str(Decimal(str(v)))
    return v


ROUNDING = "~1us"  # suffix for a DATETIME2(7) -> timestamp(6) rounding difference (non-fatal)


def same(src: dict | None, dst: dict | None, cols: list[str]) -> list[str]:
    """Columns whose values differ. Source DATETIME2 values are read CAST(... AS datetime2(6)) (see SRC_SELECT);
    a datetime difference of at most 1 us is the DATETIME2(7) -> timestamp(6) rounding (D3 rounds like SQL
    Server's CAST, a client that truncates sees 1 us) and is reported as "<col>~1us", which is not fatal."""
    if src is None or dst is None:
        return ["<row missing>"]
    bad = []
    for c in cols:
        a, b = src[c], dst[c]
        if isinstance(a, dt.datetime):
            a = a.replace(tzinfo=None)
            bb = dt.datetime.fromisoformat(b).replace(tzinfo=None) if isinstance(b, str) else b
            if isinstance(bb, dt.datetime):
                d = abs((a - bb.replace(tzinfo=None)).total_seconds())
                if d > 1.0000001e-6:
                    bad.append(c)
                elif d > 0:
                    bad.append(c + ROUNDING)
                continue
        if isinstance(a, Decimal) or isinstance(b, (float, Decimal)):
            if Decimal(str(a)) != Decimal(str(b)):
                bad.append(c)
        elif norm(a) != norm(b):
            bad.append(c)
    return bad


def fatal(diff: list[str]) -> list[str]:
    """The differences that count against `ok` (everything except DATETIME2 rounding)."""
    return [d for d in diff if not d.endswith(ROUNDING)]


def summarize(xs: list[float]) -> dict:
    """Percentile rule (nearest rank on the sorted samples, no interpolation): p50 = xs[n // 2],
    p95 = xs[int(0.95 * (n - 1))]. `median` is statistics.median (mean of the two middle values for even n)."""
    if not xs:
        return {}
    ys = sorted(xs)
    n = len(ys)
    return {
        "n": n,
        "min": round(ys[0]),
        "p50": round(ys[n // 2]),
        "p95": round(ys[int(0.95 * (n - 1))]),
        "median": round(statistics.median(ys)),
        "max": round(ys[-1]),
        "mean": round(statistics.fmean(ys)),
    }


def ids(prefix: int, base_s: int, n: int) -> list[int]:
    # Unique, run-scoped ids far from the harness/workload ranges (X1 uses 9.1e15-9.3e15).
    return [prefix * 10**15 + base_s * 100 + i for i in range(n)]


def run_iud(args) -> dict:
    src, dst = Src(), Dst()
    rnd = random.Random()
    base_s = int(now())
    run_id = f"d3-smoke-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    probe_ids, order_ids = ids(94, base_s, args.n), ids(95, base_s, args.n)
    lb_rtt = dst.rtt_ms()
    cap_before = capture_state()
    samples: list[dict] = []

    def jitter() -> None:
        time.sleep(rnd.uniform(0, args.jitter))

    def record(table, op, kid, t0, t1, w, diff):
        commit = (t0 + t1) / 2
        lat = (w["visible"] - commit) * 1000
        s = {
            "table": table,
            "op": op,
            "id": kid,
            "commit_est_utc": iso(commit),
            "commit_est": commit,
            "visible_utc": iso(w["visible"]),
            "latency_ms": round(lat),
            "polls": w["polls"],
            "mismatch": diff,
        }
        if args.compare_native:
            nv = w["native_visible"]
            s["native_sink"] = {
                "visible_utc": iso(nv) if nv else None,
                "latency_ms": round((nv - commit) * 1000) if nv else None,
                "outcome": "applied" if nv else ("row still present (delete not applied)" if op == "D" else "not seen"),
            }
        samples.append(s)
        extra = ""
        if args.compare_native:
            ns = s["native_sink"]
            extra = f"  native: {ns['latency_ms']} ms" if ns["latency_ms"] is not None else f"  native: {ns['outcome']}"
        print(
            f"  {table:6} {op} {kid}: {lat:7.0f} ms  polls={w['polls']} "
            f"{'OK' if not fatal(diff) else 'MISMATCH ' + str(diff)}{extra}",
            file=sys.stderr,
        )

    def wait(table, kid, pred):
        return dst.wait(table, kid, pred, args.timeout, args.compare_native, args.native_grace)

    gone = lambda r: r is None
    # ---------------------------------------------------------------- probe ---
    for kid in probe_ids:
        jitter()
        t0, t1 = src.exec(
            "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)",
            (kid, run_id, utc_us(now()), "d3 smoke insert"),
        )
        w = wait("probe", kid, lambda r: r is not None)
        record("probe", "I", kid, t0, t1, w, same(src.row("probe", kid), w["row"], PROBE_COLS))
    for kid in probe_ids:
        jitter()
        t0, t1 = src.exec(
            "UPDATE dbo.probe SET op_seq = op_seq + 1, client_sent_utc = %s, payload = %s WHERE probe_id = %d",
            (utc_us(now()), "d3 smoke update", kid),
        )
        w = wait("probe", kid, lambda r: r is not None and r["op_seq"] == 1)
        record("probe", "U", kid, t0, t1, w, same(src.row("probe", kid), w["row"], PROBE_COLS))
    for kid in probe_ids:
        jitter()
        t0, t1 = src.exec("DELETE FROM dbo.probe WHERE probe_id = %d", (kid,))
        w = wait("probe", kid, gone)
        record("probe", "D", kid, t0, t1, w, [] if w["row"] is None else ["<row still present>"])

    # --------------------------------------------------------------- orders ---
    for i, kid in enumerate(order_ids):
        jitter()
        t0, t1 = src.exec(
            "INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc) "
            "VALUES (%d, %d, %s, %s, %s, 1, SYSUTCDATETIME())",
            (kid, 4300 + i, "new", Decimal("1234567890.12") if i == 0 else Decimal("-12.34"), "d3 smoke ✓ ünïcödé"),
        )
        w = wait("orders", kid, lambda r: r is not None)
        record("orders", "I", kid, t0, t1, w, same(src.row("orders", kid), w["row"], ORDER_COLS))
    for kid in order_ids:
        jitter()
        t0, t1 = src.exec(
            "UPDATE dbo.orders SET status = %s, amount = amount + 0.01, note = NULL, version = version + 1, "
            "updated_utc = SYSUTCDATETIME() WHERE order_id = %d",
            ("paid", kid),
        )
        w = wait("orders", kid, lambda r: r is not None and r["version"] == 2)
        record("orders", "U", kid, t0, t1, w, same(src.row("orders", kid), w["row"], ORDER_COLS))
    for kid in order_ids:
        jitter()
        t0, t1 = src.exec("DELETE FROM dbo.orders WHERE order_id = %d", (kid,))
        w = wait("orders", kid, gone)
        record("orders", "D", kid, t0, t1, w, [] if w["row"] is None else ["<row still present>"])

    leftovers = {
        "probe": sum(dst.rows("probe", k, False)[0] is not None for k in probe_ids),
        "orders": sum(dst.rows("orders", k, False)[0] is not None for k in order_ids),
    }
    by: dict[str, list[int]] = {}
    for s in samples:
        by.setdefault(f"{s['table']}.{s['op']}", []).append(s["latency_ms"])
    out = {
        "kind": "smoke",
        "test": "iud",
        "arch": "d3",
        "sink": "rtm-foreach (Scala ForeachWriter, bench_apply)",
        "run_id": run_id,
        "capture_before": cap_before,
        "capture_agent": cap_before.get("capture_agent"),
        "pollinginterval_s": cap_before.get("pollinginterval_s"),
        "started_utc": samples[0]["commit_est_utc"],
        "ended_utc": samples[-1]["visible_utc"],
        "rows_written_source": len(samples),
        "jitter_s": [0, args.jitter],
        "lakebase_select1_rtt_ms_from_mac": summarize(lb_rtt),
        "latency_ms": {k: summarize(v) for k, v in by.items()},
        "latency_ms_all": summarize([s["latency_ms"] for s in samples]),
        "mismatches": [s for s in samples if fatal(s["mismatch"])],
        "rounding_only": [s for s in samples if s["mismatch"] and not fatal(s["mismatch"])],
        "target_rows_left_after_deletes": leftovers,
        "delete_semantics": "op=d -> DELETE FROM bench.<t> WHERE <pk> = ? (rows gone)"
        if not any(leftovers.values())
        else "deleted rows still present",
        "ok": not any(fatal(s["mismatch"]) for s in samples) and not any(leftovers.values()),
        "method": METHOD,
        "samples": samples,
    }
    if args.compare_native:
        nby: dict[str, list[int]] = {}
        for s in samples:
            if s["native_sink"]["latency_ms"] is not None:
                nby.setdefault(f"{s['table']}.{s['op']}", []).append(s["native_sink"]["latency_ms"])
        out["native_sink_comparison"] = {
            "what": "same source writes, read from scratch.<table>, written by sink_mode=native (format postgresql, "
            "OAuth as the dev-cluster user) on an identical dev cluster",
            "latency_ms": {k: summarize(v) for k, v in nby.items()},
            "deletes": [s["native_sink"]["outcome"] for s in samples if s["op"] == "D"],
        }
    out["capture_after"] = capture_state()
    return out


def run_write(args) -> dict:
    src = Src()
    base_s = int(now())
    run_id = f"d3-restart-{dt.datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    rows = []
    for kid in ids(96, base_s, args.n):
        t0, t1 = src.exec(
            "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) VALUES (%d, %s, 0, %s, %s)",
            (kid, run_id, utc_us(now()), f"d3 restart proof ({args.tag})"),
        )
        rows.append({"table": "probe", "id": kid, "commit_est_utc": iso((t0 + t1) / 2), "commit_est": (t0 + t1) / 2})
    kid = ids(97, base_s, 1)[0]
    t0, t1 = src.exec(
        "INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version, updated_utc) "
        "VALUES (%d, 4399, %s, %s, %s, 1, SYSUTCDATETIME())",
        (kid, "new", Decimal("77.70"), f"d3 restart proof ({args.tag})"),
    )
    rows.append({"table": "orders", "id": kid, "commit_est_utc": iso((t0 + t1) / 2), "commit_est": (t0 + t1) / 2})
    out = {"kind": "smoke", "test": "restart-write", "arch": "d3", "tag": args.tag, "run_id": run_id}
    out.update({"capture": capture_state(), "rows": rows})
    with open(args.out, "w") as f:
        json.dump(out, f, indent=2, default=str)
    return out


def run_verify(args) -> dict:
    with open(args.file) as f:
        w = json.load(f)
    src, dst = Src(), Dst()
    t_start = now()
    arrived, deleted = [], []
    for r in w["rows"]:
        res = dst.wait(r["table"], r["id"], lambda x: x is not None, args.timeout, False, 0)
        diff = same(src.row(r["table"], r["id"]), res["row"], COLS[r["table"]])
        arrived.append(
            {
                "table": r["table"],
                "id": r["id"],
                "commit_est_utc": r["commit_est_utc"],
                "visible_utc": iso(res["visible"]),
                "commit_to_visible_s": round(res["visible"] - r["commit_est"], 1),
                "visible_after_verify_start_s": round(res["visible"] - t_start, 1),
                "mismatch": diff,
            }
        )
    for r in w["rows"]:
        t0, t1 = src.exec(f"DELETE FROM dbo.{r['table']} WHERE {KEYS[r['table']]} = %d", (r["id"],))
        res = dst.wait(r["table"], r["id"], lambda x: x is None, args.timeout, False, 0)
        deleted.append(
            {"table": r["table"], "id": r["id"], "delete_latency_ms": round((res["visible"] - (t0 + t1) / 2) * 1000)}
        )
    return {
        "kind": "smoke",
        "test": "restart-verify",
        "arch": "d3",
        "tag": w["tag"],
        "capture": capture_state(),
        "verify_started_utc": iso(t_start),
        "arrived": arrived,
        "deleted": deleted,
        "ok": all(not fatal(a["mismatch"]) for a in arrived),
    }


def run_reconcile(_args) -> dict:
    """Read-only: every row of probe/orders in bench_cdc vs Lakebase bench.* (values compared per column)."""
    src, dst = Src(), Dst()
    out = {
        "kind": "smoke",
        "test": "reconcile",
        "arch": "d3",
        "at_utc": iso(now()),
        "capture": capture_state(),
        "tables": {},
    }
    for table, key in KEYS.items():
        cur = src.c.cursor(as_dict=True)
        cur.execute(f"SELECT {SRC_SELECT[table]} FROM dbo.{table}")
        s_rows = {r[key]: r for r in cur.fetchall()}
        src.c.commit()
        with dst.c.cursor(row_factory=dict_row) as dcur:
            dcur.execute(f"SELECT * FROM bench.{table}")
            d_rows = {r[key]: r for r in dcur.fetchall()}
        different = {k: same(s_rows[k], d_rows[k], COLS[table]) for k in s_rows.keys() & d_rows.keys()}
        out["tables"][table] = {
            "source_rows": len(s_rows),
            "target_rows": len(d_rows),
            "missing": sorted(s_rows.keys() - d_rows.keys()),
            "extra": sorted(d_rows.keys() - s_rows.keys()),
            "different": {k: v for k, v in different.items() if v},
        }
    out["ok"] = all(
        not (t["missing"] or t["extra"] or any(fatal(v) for v in t["different"].values()))
        for t in out["tables"].values()
    )
    return out


def run_hops(args) -> dict:
    """Merge executor SQLLB_D3_HOP lines (Kafka record timestamp + Lakebase commit time per change)."""
    with open(args.result) as f:
        res = json.load(f)
    hops: dict[tuple[str, str], list[dict]] = {}
    files = [p for p in glob.glob(os.path.join(args.logdir, "**", "*"), recursive=True) if os.path.isfile(p)]
    for p in files:
        with open(p, errors="replace") as f:
            for line in f:
                i = line.find("SQLLB_D3_HOP ")
                if i >= 0:
                    try:
                        h = json.loads(line[i + len("SQLLB_D3_HOP ") :])
                    except json.JSONDecodeError:
                        continue
                    hops.setdefault((h["table"].split(".")[-1], str(h["key"])), []).append(h)
    op_map = {"I": ("c",), "U": ("u",), "D": ("d",)}
    kafka_to_commit, kafka_to_visible = [], []
    for s in res.get("samples", []):
        cands = [h for h in hops.get((s["table"], str(s["id"])), []) if h["op"] in op_map[s["op"]]]
        if not cands:
            continue
        h = min(cands, key=lambda x: abs(x["commit_ms"] / 1000 - s["commit_est"] - s["latency_ms"] / 1000))
        s["kafka_ts_utc"] = iso(h["kafka_ts_ms"] / 1000)
        s["lakebase_commit_utc"] = iso(h["commit_ms"] / 1000)
        s["kafka_to_lakebase_commit_ms"] = h["hop_ms"]
        s["kafka_to_visible_ms"] = round(s["latency_ms"] - (h["kafka_ts_ms"] / 1000 - s["commit_est"]) * 1000)
        s["commit_to_kafka_ms"] = round((h["kafka_ts_ms"] / 1000 - s["commit_est"]) * 1000)
        s["writer_batch"] = h["batch"]
        kafka_to_commit.append(h["hop_ms"])
        kafka_to_visible.append(s["kafka_to_visible_ms"])
    res["kafka_hop"] = {
        "matched_samples": len(kafka_to_commit),
        "log_files": len(files),
        "kafka_ts_to_lakebase_commit_ms": summarize(kafka_to_commit),
        "kafka_ts_to_visible_from_mac_ms": summarize(kafka_to_visible),
        "commit_to_kafka_ms": summarize(
            [s["commit_to_kafka_ms"] for s in res.get("samples", []) if "commit_to_kafka_ms" in s]
        ),
        "method": "Executor stdout SQLLB_D3_HOP lines (log_hops=true): kafka_ts = Kafka record timestamp (CreateTime, set "
        "by the capture's Connect worker), commit = System.currentTimeMillis after the Lakebase commit on the executor. "
        "kafka_to_visible = visible (Mac poll) - kafka_ts.",
    }
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("iud")
    a.add_argument("--n", type=int, default=5)
    a.add_argument("--jitter", type=float, default=5.0)
    a.add_argument("--timeout", type=float, default=300)
    a.add_argument("--compare-native", action="store_true")
    a.add_argument("--native-grace", type=float, default=20.0, help="s to keep polling scratch after bench is done")
    b = sub.add_parser("write")
    b.add_argument("--n", type=int, default=2)
    b.add_argument("--tag", default="restart")
    b.add_argument("--out", required=True)
    c = sub.add_parser("verify")
    c.add_argument("file")
    c.add_argument("--timeout", type=float, default=1800)
    sub.add_parser("reconcile")
    h = sub.add_parser("hops")
    h.add_argument("result")
    h.add_argument("logdir")
    args = ap.parse_args()
    fn = {"iud": run_iud, "write": run_write, "verify": run_verify, "reconcile": run_reconcile, "hops": run_hops}
    print(json.dumps(fn[args.cmd](args), default=str))


if __name__ == "__main__":
    main()
