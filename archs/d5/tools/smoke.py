"""D5 smoke test with a per-hop timing breakdown.

  smoke.py source    [--n 5] [--out DIR]   INSERT/UPDATE/DELETE on bench_cdc dbo.probe and dbo.orders
                                           (as bench_writer, via 127.0.0.1:1433 on the Mac), wait for
                                           each change in Lakebase, then fetch per-hop timestamps
  smoke.py synthetic [--n 3] [--out DIR]   same, but the change events are written straight to the
                                           Zerobus landing tables (no SQL Server, no Debezium)
  smoke.py reconcile                       compare source and Lakebase row sets for both tables

Output: <state>/results/D5/smoke/<run_id>.json with "kind": "smoke" and the capture agent +
pollinginterval in effect before and after the run (docs/02 §9).

Hops (all UTC, epoch ms):
  commit      SQL Server SYSUTCDATETIME() read in the same autocommit batch right after the DML
              (the container clock; the Mac's VM clock)
  cdc_src     source.ts_ms: commit time from cdc.lsn_time_mapping (ms precision)
  debezium    ts_ms: when Debezium Server processed the event (ECS clock)
  landing     _commit_timestamp of the Zerobus landing row (Delta CDF, in-commit timestamps)
  target      _commit_timestamp of the AUTO CDC target change (Delta CDF)
  lakebase    first time the expected state was visible in Lakebase (Mac clock, polled every 100 ms)

Secrets come from the environment only (MSSQL_BENCH_WRITER_PASSWORD, LAKEBASE_D5_HOST,
LAKEBASE_D5_PROBE_USER, LAKEBASE_D5_PROBE_PASSWORD, DATABRICKS_SP_CLIENT_*), never argv/stdout.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))

CATALOG = "lakebase_sqlserver_catalog.sqllb_d5"
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "6aeda13d215a8cce")
DBX_PROFILE = os.environ.get("DBX_PROFILE", "sqlserver-lakebase")
TABLES = {
    "probe": {
        "key": "probe_id",
        "landing": f"{CATALOG}.landing_probe",
        "target": f"{CATALOG}.probe",
        "pg": "bench.probe",
        "ver": "op_seq",
    },
    "orders": {
        "key": "order_id",
        "landing": f"{CATALOG}.landing_orders",
        "target": f"{CATALOG}.orders",
        "pg": "bench.orders",
        "ver": "version",
    },
}
CDC_OP = {"insert": "c", "update": "u", "delete": "d"}
TARGET_CHANGE = {"insert": "insert", "update": "update_postimage", "delete": "delete"}


def now_ms() -> int:
    return int(time.time() * 1000)


def iso(ms: int | None) -> str | None:
    return None if ms is None else datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat(timespec="milliseconds")


# ------------------------------------------------------------------ sources ---


class SqlServer:
    """Writes as bench_writer over one persistent TDS connection (autocommit)."""

    def __init__(self) -> None:
        import pymssql

        self.conn = pymssql.connect(
            server="127.0.0.1",
            port=1433,
            user="bench_writer",
            password=os.environ["MSSQL_BENCH_WRITER_PASSWORD"],
            database="bench_cdc",
            autocommit=True,
            login_timeout=10,
        )
        self.cur = self.conn.cursor()

    def _exec(self, sql: str, params: tuple) -> int:
        self.cur.execute(sql + "; SELECT DATEDIFF_BIG(MILLISECOND, '1970-01-01', SYSUTCDATETIME())", params)
        return int(self.cur.fetchone()[0])

    def apply(self, table: str, op: str, key: int, run_id: str) -> int:
        if table == "probe":
            if op == "insert":
                return self._exec(
                    "INSERT INTO dbo.probe (probe_id, run_id, op_seq, client_sent_utc, payload) "
                    "VALUES (%s, %s, 0, SYSUTCDATETIME(), 'd5 smoke')",
                    (key, run_id),
                )
            if op == "update":
                return self._exec(
                    "UPDATE dbo.probe SET op_seq = op_seq + 1, client_sent_utc = SYSUTCDATETIME(), "
                    "db_commit_utc = SYSUTCDATETIME() WHERE probe_id = %s",
                    (key,),
                )
            return self._exec("DELETE FROM dbo.probe WHERE probe_id = %s", (key,))
        if op == "insert":
            return self._exec(
                "INSERT INTO dbo.orders (order_id, customer_id, status, amount, note, version) "
                "VALUES (%s, 42, 'NEW', 12.34, N'd5 smoke ü', 1)",
                (key,),
            )
        if op == "update":
            return self._exec(
                "UPDATE dbo.orders SET status = 'PAID', amount = amount + 1, version = version + 1, "
                "updated_utc = SYSUTCDATETIME() WHERE order_id = %s",
                (key,),
            )
        return self._exec("DELETE FROM dbo.orders WHERE order_id = %s", (key,))

    def rows(self, table: str) -> dict[int, tuple]:
        if table == "probe":
            self.cur.execute(
                "SELECT probe_id, run_id, op_seq, CONVERT(varchar(26), client_sent_utc, 126), "
                "CONVERT(varchar(26), db_commit_utc, 126), payload FROM dbo.probe"
            )
        else:
            self.cur.execute(
                "SELECT order_id, customer_id, status, CONVERT(varchar(20), amount), note, version, "
                "CONVERT(varchar(26), updated_utc, 126) FROM dbo.orders"
            )
        return {int(r[0]): tuple(r) for r in self.cur.fetchall()}


class Synthetic:
    """Writes Debezium-shaped change events straight to the Zerobus landing tables."""

    def __init__(self) -> None:
        import zerobus_synthetic as zs
        from zerobus.sdk.sync import ZerobusSdk

        self.zs = zs
        self.sdk = ZerobusSdk(zs.ENDPOINT, zs.WORKSPACE_URL)

    def apply(self, table: str, op: str, key: int, run_id: str) -> int:
        row = (self.zs.probe_row if table == "probe" else self.zs.order_row)(CDC_OP[op], key)
        res = self.zs.send(self.sdk, TABLES[table]["landing"], [row])
        if res["errors"]:
            raise RuntimeError(f"zerobus errors: {res['errors']}")
        return int(row["cdc_source_ts_ms"])


def capture_info() -> dict:
    """Capture agent + pollinginterval in effect on bench_cdc (docs/02 §9), read as bench_reader (db_owner)."""
    try:
        import pymssql

        conn = pymssql.connect(
            server="127.0.0.1",
            port=1433,
            user="bench_reader",
            password=os.environ["MSSQL_BENCH_READER_PASSWORD"],
            database="bench_cdc",
            autocommit=True,
            login_timeout=10,
        )
        cur = conn.cursor(as_dict=True)
        cur.execute("SELECT is_published, is_cdc_enabled FROM sys.databases WHERE name = 'bench_cdc'")
        db = cur.fetchone()
        cur.execute("EXEC sys.sp_cdc_help_jobs")
        jobs = {r["job_type"]: r for r in cur.fetchall()}
        cap = jobs.get("capture")
        agent = "log_reader_agent" if db["is_published"] else ("cdc_capture_job" if cap else "unknown")
        return {
            "measured_utc": iso(now_ms()),
            "capture_agent": agent,
            "pollinginterval_s": int(cap["pollinginterval"]) if cap else None,
            "is_published": bool(db["is_published"]),
            "is_cdc_enabled": bool(db["is_cdc_enabled"]),
        }
    except Exception as e:  # noqa: BLE001  (best effort: never fail a smoke run on this)
        return {"measured_utc": iso(now_ms()), "capture_agent": "unknown", "error": type(e).__name__}


# ---------------------------------------------------------------- lakebase ---


def lakebase() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["LAKEBASE_D5_HOST"],
        user=os.environ["LAKEBASE_D5_PROBE_USER"],
        password=os.environ["LAKEBASE_D5_PROBE_PASSWORD"],
        dbname="databricks_postgres",
        sslmode="require",
        autocommit=True,
        connect_timeout=30,
    )


def expected(op: str, table: str, row) -> bool:
    """row = (key, version_col) or None."""
    if op == "delete":
        return row is None
    if row is None:
        return False
    return (row[1] == 0 or row[1] == 1) if op == "insert" else (row[1] >= (1 if table == "probe" else 2))


def wait_visible(pg: psycopg.Connection, samples: list[dict], timeout_s: int) -> None:
    pending = {i for i, s in enumerate(samples)}
    deadline = time.time() + timeout_s
    while pending and time.time() < deadline:
        for table, t in TABLES.items():
            keys = [samples[i]["key"] for i in pending if samples[i]["table"] == table]
            if not keys:
                continue
            cur = pg.execute(f"SELECT {t['key']}, {t['ver']} FROM {t['pg']} WHERE {t['key']} = ANY(%s)", (keys,))
            seen = {r[0]: r for r in cur.fetchall()}
            ts = now_ms()
            for i in list(pending):
                s = samples[i]
                if s["table"] == table and expected(s["op"], table, seen.get(s["key"])):
                    s["lakebase_ms"] = ts
                    pending.discard(i)
        time.sleep(0.1)
    for i in pending:
        samples[i]["lakebase_ms"] = None


# --------------------------------------------------------- databricks hops ---


def dbsql(w, sql: str) -> list[list]:
    from databricks.sdk.service.sql import StatementState

    r = w.statement_execution.execute_statement(statement=sql, warehouse_id=WAREHOUSE_ID, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL failed: {r.status.error}")
    return r.result.data_array or [] if r.result else []


def ts_ms(v: str | None) -> int | None:
    if v is None:
        return None
    return int(datetime.fromisoformat(v).timestamp() * 1000)


def fetch_hops(samples: list[dict], since_utc: str) -> None:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=DBX_PROFILE)
    for table, t in TABLES.items():
        keys = sorted({s["key"] for s in samples if s["table"] == table})
        if not keys:
            continue
        klist = ",".join(str(k) for k in keys)
        landing = dbsql(
            w,
            f"SELECT {t['key']}, cdc_op, cdc_source_ts_ms, cdc_ts_ms, _commit_timestamp "
            f"FROM table_changes('{t['landing']}', '{since_utc}') "
            f"WHERE {t['key']} IN ({klist}) AND _change_type = 'insert'",
        )
        target = dbsql(
            w,
            f"SELECT {t['key']}, _change_type, _commit_timestamp "
            f"FROM table_changes('{t['target']}', '{since_utc}') WHERE {t['key']} IN ({klist})",
        )
        for s in (x for x in samples if x["table"] == table):
            lrows = [r for r in landing if int(r[0]) == s["key"] and r[1] == CDC_OP[s["op"]]]
            if lrows:
                first = min(lrows, key=lambda r: ts_ms(r[4]))
                s["cdc_src_ms"] = int(first[2]) if first[2] is not None else None
                s["debezium_ms"] = int(first[3]) if first[3] is not None else None
                s["landing_ms"] = ts_ms(first[4])
                s["landing_copies"] = len(lrows)
            trows = [r for r in target if int(r[0]) == s["key"] and r[1] == TARGET_CHANGE[s["op"]]]
            if trows:
                s["target_ms"] = min(ts_ms(r[2]) for r in trows)


# ------------------------------------------------------------------- report ---

HOPS = [
    ("commit_ms", "cdc_src_ms"),
    ("cdc_src_ms", "debezium_ms"),
    ("debezium_ms", "landing_ms"),
    ("landing_ms", "target_ms"),
    ("target_ms", "lakebase_ms"),
]


def summarize(samples: list[dict]) -> dict:
    out: dict = {}
    for table in TABLES:
        for op in CDC_OP:
            ss = [s for s in samples if s["table"] == table and s["op"] == op]
            if not ss:
                continue
            e2e = [s["lakebase_ms"] - s["commit_ms"] for s in ss if s.get("lakebase_ms")]
            hops = {}
            for a, b in HOPS:
                vals = [s[b] - s[a] for s in ss if s.get(a) is not None and s.get(b) is not None]
                if vals:
                    hops[f"{a[:-3]}->{b[:-3]}"] = int(statistics.median(vals))
            out[f"{table}.{op}"] = {
                "n": len(ss),
                "visible": len(e2e),
                "e2e_ms": {"min": min(e2e), "p50": int(statistics.median(e2e)), "max": max(e2e)} if e2e else None,
                "hop_median_ms": hops,
            }
    return out


def run(mode: str, n: int, out_dir: Path, timeout_s: int) -> int:
    run_id = f"d5-smoke-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    since = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    src = SqlServer() if mode == "source" else Synthetic()
    capture_before = capture_info() if mode == "source" else {"capture_agent": "none (synthetic Zerobus events)"}
    base = (int(time.time()) % 100_000_000) * 100 if mode == "source" else 1000
    keys = [base + i for i in range(1, n + 1)]
    pg = lakebase()
    samples: list[dict] = []
    for op in ("insert", "update", "delete"):
        phase: list[dict] = []
        for k in keys:
            for table in TABLES:
                commit = src.apply(table, op, k if mode == "source" else -k, run_id)
                phase.append({"table": table, "op": op, "key": k if mode == "source" else -k, "commit_ms": commit})
            time.sleep(1.0)
        wait_visible(pg, phase, timeout_s)
        samples.extend(phase)
        print(json.dumps({"phase": op, "visible": sum(1 for s in phase if s["lakebase_ms"]), "of": len(phase)}), flush=True)
    time.sleep(5)
    fetch_hops(samples, since)
    for s in samples:
        s["e2e_ms"] = s["lakebase_ms"] - s["commit_ms"] if s.get("lakebase_ms") else None
        for k in [k for k in s if k.endswith("_ms") and k != "e2e_ms"]:
            s[k.replace("_ms", "_utc")] = iso(s[k])
    capture_after = capture_info() if mode == "source" else capture_before
    summary = {
        "kind": "smoke",
        "arch": "d5",
        "run_id": run_id,
        "mode": mode,
        "capture": {"before": capture_before, "after": capture_after},
        "n_per_op_per_table": n,
        "since_utc": since,
        "summary": summarize(samples),
        "samples": samples,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{run_id}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps({"run_id": run_id, "file": str(out_dir / f"{run_id}.json"), "summary": summary["summary"]}, indent=2))
    return 0 if all(s.get("lakebase_ms") for s in samples) else 1


def reconcile() -> int:
    src = SqlServer()
    pg = lakebase()
    result = {}
    for table in TABLES:
        s_rows = src.rows(table)
        if table == "probe":
            q = (
                "SELECT probe_id, run_id, op_seq, to_char(client_sent_utc, 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), "
                "to_char(db_commit_utc, 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), payload FROM bench.probe"
            )
        else:
            q = (
                "SELECT order_id, customer_id, status, amount::text, note, version, "
                "to_char(updated_utc, 'YYYY-MM-DD\"T\"HH24:MI:SS.US') FROM bench.orders"
            )
        t_rows = {int(r[0]): tuple(r) for r in pg.execute(q).fetchall() if int(r[0]) > 0}  # skip synthetic keys

        def norm(r):  # SQL Server keeps 7 fractional digits, Postgres 6
            return tuple(x[:26] if isinstance(x, str) and len(x) >= 26 and x[10:11] == "T" else str(x) for x in r)

        missing = sorted(set(s_rows) - set(t_rows))
        extra = sorted(set(t_rows) - set(s_rows))
        different = sorted(k for k in set(s_rows) & set(t_rows) if norm(s_rows[k]) != norm(t_rows[k]))
        result[table] = {
            "source_rows": len(s_rows),
            "target_rows": len(t_rows),
            "missing": missing,
            "extra": extra,
            "different": different,
        }
    print(json.dumps(result))
    return 0 if all(not (v["missing"] or v["extra"] or v["different"]) for v in result.values()) else 1


def resume_write(state_file: Path) -> int:
    """While D5 is stopped: write a few changes to the source and record what Lakebase must show later."""
    src = SqlServer()
    base = (int(time.time()) % 100_000_000) * 100 + 50
    k = [base + i for i in range(1, 4)]
    ops = []
    for key in k:  # 3 new orders
        ops.append({"table": "orders", "op": "insert", "key": key, "commit_ms": src.apply("orders", "insert", key, "")})
    ops.append({"table": "orders", "op": "update", "key": k[0], "commit_ms": src.apply("orders", "update", k[0], "")})
    ops.append({"table": "orders", "op": "delete", "key": k[1], "commit_ms": src.apply("orders", "delete", k[1], "")})
    ops.append({"table": "probe", "op": "insert", "key": k[2], "commit_ms": src.apply("probe", "insert", k[2], "d5-resume")})
    pg = lakebase()
    present = pg.execute("SELECT count(*) FROM bench.orders WHERE order_id = ANY(%s)", (k,)).fetchone()[0]
    expect = {"orders": {str(k[0]): 2, str(k[1]): None, str(k[2]): 1}, "probe": {str(k[2]): 0}}
    state_file.write_text(json.dumps({"written_utc": iso(now_ms()), "ops": ops, "expect": expect}))
    print(json.dumps({"written": len(ops), "rows": 4, "keys": k, "visible_in_lakebase_while_stopped": present}))
    return 0


def resume_verify(state_file: Path, timeout_s: int) -> int:
    st = json.loads(state_file.read_text())
    pg = lakebase()
    t0 = now_ms()
    deadline = time.time() + timeout_s
    ok = False
    while time.time() < deadline:
        got = {}
        for table, exp in st["expect"].items():
            t = TABLES[table]
            rows = dict(
                pg.execute(
                    f"SELECT {t['key']}, {t['ver']} FROM {t['pg']} WHERE {t['key']} = ANY(%s)", ([int(x) for x in exp],)
                ).fetchall()
            )
            got[table] = {str(key): rows.get(int(key)) for key in exp}
        if got == st["expect"]:
            ok = True
            break
        time.sleep(0.5)
    print(
        json.dumps(
            {
                "caught_up": ok,
                "verify_wait_ms": now_ms() - t0,
                "expected": st["expect"],
                "lakebase": got,
                "written_utc": st["written_utc"],
                "verified_utc": iso(now_ms()),
            }
        )
    )
    return 0 if ok else 1


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["source", "synthetic", "reconcile", "resume-write", "resume-verify"])
    ap.add_argument(
        "--state-file", type=Path, default=Path(os.environ.get("SQLLB_STATE_DIR", ".")) / "results" / "D5" / "resume-proof.json"
    )
    ap.add_argument("--n", type=int, default=5)
    ap.add_argument("--timeout", type=int, default=300)
    ap.add_argument("--out", type=Path, default=Path(os.environ.get("SQLLB_STATE_DIR", ".")) / "results" / "D5" / "smoke")
    a = ap.parse_args()
    if a.mode == "reconcile":
        return reconcile()
    if a.mode == "resume-write":
        a.state_file.parent.mkdir(parents=True, exist_ok=True)
        return resume_write(a.state_file)
    if a.mode == "resume-verify":
        return resume_verify(a.state_file, a.timeout)
    return run(a.mode, a.n, a.out, a.timeout)


if __name__ == "__main__":
    sys.exit(main())
