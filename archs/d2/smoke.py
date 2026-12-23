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

Results (contract §9 "Smoke results"): <state>/results/D2/smoke/<run_id>/ and, with
--repo-results, <repo>/results/D2/smoke/<run_id>/ : summary.json ("kind": "smoke", capture
agent change_tracking read by Lakeflow Connect, LFC run mode in effect, capture state
before/after), latencies.csv, notes.md.

The per-hop split is APPROXIMATE: it subtracts a Databricks-clock Delta _commit_timestamp
(whole seconds here) from Mac-clock times, so each hop is good to about +-1 s.
End-to-end latency uses the Mac clock on both ends. Build-time smoke runs have 1-5
samples per (table, op): they show the path works and its order of magnitude, nothing more.

    archs/d2/smoke.sh --convert <legacy smoke JSON> --variant default|speed
re-emits a run recorded before this layout existed (no source writes).
"""

from __future__ import annotations

import argparse
import csv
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
    ap.add_argument(
        "--variant",
        choices=["default", "speed"],
        default=None,
        help="harness variant name (default: the LFC run mode in effect)",
    )
    ap.add_argument(
        "--repo-results", default="", help="also write under <dir>/D2/smoke/<run_id>/"
    )
    ap.add_argument(
        "--convert",
        default="",
        help="re-emit a legacy smoke JSON in the §9 layout (no writes)",
    )
    ap.add_argument(
        "--measured-with",
        default="",
        help="with --convert: git SHA of smoke.py that took the measurements",
    )
    args = ap.parse_args()
    if args.variant is None:
        args.variant = os.environ.get("D2_RUN_MODE") or "default"
    if args.convert:
        convert(args.convert, args.variant, args.repo_results, args.measured_with)
        return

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
    capture_before = capture_state()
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

    capture_after = capture_state()
    meta = {
        "run_id": f"d2-smoke-{args.variant}-{dt.datetime.fromtimestamp(started, UTC):%Y%m%dT%H%M%SZ}",
        "variant": args.variant,
        "started_utc": iso(started),
        "ended_utc": iso(time.time()),
        "run_mode": os.environ.get("D2_RUN_MODE", ""),
        "delta_start_versions": v0,
        "lakebase": {
            "endpoint": lb.endpoint,
            "host": lb.host,
            "tables": ["bench.probe", "bench.orders"],
        },
        "capture_state": {"before": capture_before, "after": capture_after},
        "legacy_label": run_id,
    }
    emit(meta, samples, problems, args.repo_results)


# ------------------------------------------------------------------ results ---
def capture_state() -> dict:
    """Read-only snapshot of what captures bench_ct (contract §9: record the capture agent)."""
    sql = (
        "SET NOCOUNT ON; SELECT CONCAT(ctd.retention_period, ' ', ctd.retention_period_units_desc), "
        "ctd.is_auto_cleanup_on, (SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id IN "
        "(OBJECT_ID('dbo.probe'), OBJECT_ID('dbo.orders'))), d.is_cdc_enabled, d.is_published, "
        "d.is_merge_published, dbo.lakeflowUtilityVersion() FROM sys.databases d "
        "LEFT JOIN sys.change_tracking_databases ctd ON ctd.database_id = d.database_id "
        "WHERE d.name = DB_NAME();"
    )
    cmd = [
        "docker", "exec", "-i", "-e", "SQLCMDPASSWORD", os.environ.get("MSSQL_CONTAINER", "sqllb-sqlserver"),
        "/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "sa", "-d", "bench_ct",
        "-b", "-I", "-W", "-h", "-1", "-s", "|", "-Q", sql,
    ]  # fmt: skip
    child = {
        **os.environ,
        "SQLCMDPASSWORD": read_env_file(env("ENV_FILE"), "MSSQL_SA_PASSWORD"),
    }
    res = subprocess.run(cmd, check=False, capture_output=True, text=True, env=child)
    out = {"measured_utc": iso(time.time()), "capture_agent": "change_tracking"}
    line = (
        res.stdout.strip().splitlines()[-1]
        if res.returncode == 0 and res.stdout.strip()
        else ""
    )
    parts = line.split("|")
    if len(parts) == 7:
        out.update(
            ct_retention=parts[0], ct_auto_cleanup=parts[1] == "1", ct_tracked_tables=int(parts[2]),
            is_cdc_enabled=parts[3] == "1", is_published=parts[4] == "1", is_merge_published=parts[5] == "1",
            lakeflow_utility_version=parts[6],
        )  # fmt: skip
    else:
        out["error"] = (res.stderr or res.stdout).strip()[-300:]
    return out


def _ms(sample: dict, key: str):
    return "" if sample.get(key) is None else round(sample[key] * 1000)


def git_sha() -> str:
    res = subprocess.run(
        ["git", "-C", str(D2_DIR), "rev-parse", "HEAD"],
        check=False,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


def emit(
    meta: dict, samples: list[dict], problems: list[str], repo_results: str
) -> None:
    """Write summary.json, latencies.csv and notes.md for one smoke run (contract §9)."""
    for s in samples:  # approximate hop fields carry an _approx suffix
        for k in ("source_to_delta_s", "delta_to_lakebase_s"):
            if k in s:
                s[f"{k}_approx"] = s.pop(k)
    summary = {}
    for table in ("probe", "orders"):
        for op in ("insert", "update", "delete"):
            rows = [s for s in samples if s["table"] == table and s["op"] == op]
            if rows:
                summary[f"{table}.{op}"] = {
                    k: stats([s[k] for s in rows if k in s])
                    for k in (
                        "e2e_s",
                        "source_to_delta_s_approx",
                        "delta_to_lakebase_s_approx",
                    )
                }
    rtt = {}
    try:
        base = json.loads(
            Path(env("SQLLB_STATE_DIR"), "outputs", "rtt-baseline.json").read_text()
        )
        rtt = {
            "rtt_ms": base.get("rtt_ms"),
            "measured_utc": base.get("measured_utc"),
            "source": "outputs/rtt-baseline.json",
        }
    except (OSError, ValueError):
        pass
    result = {
        "kind": "smoke",
        "arch": "D2",
        "run_id": meta["run_id"],
        "variant": meta["variant"],
        "started_utc": meta["started_utc"],
        "ended_utc": meta["ended_utc"],
        "capture": "ct",
        "capture_agent": "change_tracking",
        "capture_reader": "lakeflow_connect_integrated_cdc",
        "pollinginterval_s": None,
        "pollinginterval_note": "Not applicable: D2 reads Change Tracking on bench_ct; the bench_cdc CDC capture "
        "job's pollinginterval does not affect it.",
        "lfc": {
            "pipeline_id": os.environ.get("D2_LFC_PIPELINE_ID", ""),
            "run_mode": meta["run_mode"] or meta["variant"],
            "run_mode_config": "pipelines.managedIngestion.continuous.runMode=SPEED"
            if (meta["run_mode"] or meta["variant"]) == "speed"
            else "(unset: scale-optimized)",
            "continuous": True,
            "channel": "PREVIEW",
        },
        "capture_state": meta["capture_state"],
        "lakebase_project": "sqllb-d2",
        "lakebase": meta["lakebase"],
        "tool": "archs/d2/smoke.py",
        "tool_version": git_sha(),
        "rtt_reference": rtt,
        "source_writes": len(samples),
        "delta_start_versions": meta["delta_start_versions"],
        "timing": {
            "e2e": "visible in Lakebase (Mac clock, 250 ms polls) minus commit_est (midpoint of the sqlcmd send/ack, Mac clock)",
            "hop_split": "APPROXIMATE (+-1 s): Delta _commit_timestamp (Databricks clock, whole seconds) minus Mac-clock times",
        },
        "disclaimer": "Build-time smoke test with 1-5 samples per (table, op). It shows the path works and the order "
        "of magnitude only. It is not a performance result; the orchestrated run (contract §4-§6) is.",
        "problems": problems,
        "summary": summary,
    }
    if meta.get("legacy_label"):
        result["legacy_label"] = meta["legacy_label"]
    if meta.get("converted_from"):
        result["converted_from"] = meta["converted_from"]
        result["measured_with_tool_version"] = (
            meta.get("measured_with_tool_version") or "unknown"
        )
        result["tool_version_note"] = (
            "tool_version is the commit that re-emitted this run in the §9 layout"
        )
    out_dirs = [Path(env("SQLLB_STATE_DIR"), "results", "D2", "smoke", meta["run_id"])]
    if repo_results:
        out_dirs.append(Path(repo_results, "D2", "smoke", meta["run_id"]))
    for d in out_dirs:
        d.mkdir(parents=True, exist_ok=True)
        (d / "summary.json").write_text(
            json.dumps(result, indent=2, ensure_ascii=False) + "\n"
        )
        with (d / "latencies.csv").open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow([
                "probe_id", "profile", "op", "commit_est_utc", "visible_utc", "latency_ms", "table", "key",
                "db_commit_utc", "delta_commit_utc", "delta_version", "source_to_delta_ms_approx",
                "delta_to_lakebase_ms_approx",
            ])  # fmt: skip
            for s in samples:
                w.writerow([
                    s["key"] if s["table"] == "probe" else "", "smoke", s["op"], s.get("commit_est", ""),
                    s.get("lakebase_ts") or "", _ms(s, "e2e_s"), s["table"], s["key"], s.get("db_commit_utc", ""),
                    s.get("delta_ts") or "", s.get("delta_version", ""), _ms(s, "source_to_delta_s_approx"),
                    _ms(s, "delta_to_lakebase_s_approx"),
                ])  # fmt: skip
        (d / "notes.md").write_text(notes_md(result))
    print(
        json.dumps(
            {
                "out": [str(d) for d in out_dirs],
                "problems": problems,
                "summary": summary,
            },
            indent=1,
        )
    )
    if problems:
        sys.exit(1)


def notes_md(r: dict) -> str:
    lines = [
        f"# {r['run_id']} (kind: smoke)",
        "",
        f"- Variant / LFC run mode: **{r['lfc']['run_mode']}** ({r['lfc']['run_mode_config']}), continuous, channel PREVIEW.",
        (
            "- Capture: Change Tracking on `bench_ct`, read by the Lakeflow Connect integrated CDC pipeline "
            "(`capture_agent: change_tracking`). pollinginterval: not applicable."
        ),
        f"- Source writes: {r['source_writes']}. {r['disclaimer']}",
        f"- Hop split: {r['timing']['hop_split']}.",
        "",
        "| table.op | n | e2e p50 s [min-max] | source->Delta p50 s (approx) | Delta->Lakebase p50 s (approx) |",
        "|---|---|---|---|---|",
    ]
    for k, v in r["summary"].items():
        e, a, b = (
            v["e2e_s"],
            v["source_to_delta_s_approx"],
            v["delta_to_lakebase_s_approx"],
        )
        lines.append(
            f"| {k} | {e.get('n', 0)} | {e.get('p50', '-')} [{e.get('min', '-')}-{e.get('max', '-')}] | "
            f"~{a.get('p50', '-')} | ~{b.get('p50', '-')} |"
        )
    if r.get("converted_from"):
        note = (
            f"Re-emitted from `{r['converted_from']}` (recorded before the §9 layout); "
            "capture state is from the build verification and a read-only check at conversion time."
        )
        lines += ["", note]
    if r["problems"]:
        lines += ["", "Problems:", *[f"- {p}" for p in r["problems"]]]
    return "\n".join(lines) + "\n"


def convert(
    path: str, variant: str, repo_results: str, measured_with: str = ""
) -> None:
    """Re-emit a smoke JSON recorded before the §9 layout (no source writes)."""
    old = json.loads(Path(path).read_text())
    samples = old["samples"]
    for s in samples:  # iso strings -> epoch seconds where emit() expects numbers
        for k in ("source_to_delta_s", "delta_to_lakebase_s", "e2e_s"):
            if k in s and s[k] is not None:
                s[k] = float(s[k])
    started = dt.datetime.fromisoformat(old["started_utc"])
    meta = {
        "run_id": f"d2-smoke-{variant}-{started:%Y%m%dT%H%M%SZ}",
        "variant": variant,
        "started_utc": old["started_utc"],
        "ended_utc": old["ended_utc"],
        "run_mode": old.get("run_mode") or variant,
        "delta_start_versions": old.get("delta_start_versions", {}),
        "lakebase": old.get("lakebase", {}),
        "capture_state": {
            "at_build_verification": {
                "measured_utc": "2026-12-23T03:52:30Z",
                "source": "archs/d2/evidence/sqlserver-verify.txt",
                "capture_agent": "change_tracking",
                "ct_retention": "2 DAYS",
                "ct_auto_cleanup": True,
                "ct_tracked_tables": 2,
            },
            "at_conversion": capture_state(),
        },
        "legacy_label": old.get("run_id"),
        "converted_from": Path(path).name,
        "measured_with_tool_version": measured_with,
    }
    emit(meta, samples, old.get("problems", []), repo_results)


if __name__ == "__main__":
    main()
