"""Integration: probe agent, RTT sampler, workload generator, reconcile, polling interval and a short end-to-end
``run`` against a throwaway SQL Server 2022 + postgres:16 with a local apply shim."""

from __future__ import annotations

import json
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from sqllb_bench.config import ProbeConfig, load_config
from sqllb_bench.creds import Resolver
from sqllb_bench.db import mssql_connect, pg_connect
from sqllb_bench.marker import RunMarker
from sqllb_bench.polling import _job_running, get_polling_interval, set_polling_interval
from sqllb_bench.reconcile import Reconciler, RunScope, mssql_hash_sql, python_hash
from sqllb_bench.results import read_csv
from sqllb_bench.run import RunOptions, RunOrchestrator
from sqllb_bench.runner import LocalProbeRunner
from sqllb_bench.schema import ORDERS_COLUMNS
from sqllb_bench.session import AgentSpec, LocalStore, SessionHandle, SourceConn, TargetConn
from sqllb_bench.workload import SourceWriters, Workload, WorkloadLog

from .conftest import MSSQL_PORT, PG_PORT, ApplyShim, Stack

pytestmark = pytest.mark.integration

RESOLVER = Resolver(env_file=None, use_secrets_manager=False)


def _spec(run_id: str, base: int, **probe: object) -> AgentSpec:
    return AgentSpec(
        run_id=run_id,
        arch="itest",
        probe_id_base=base,
        probe=ProbeConfig(
            rate_per_s=5, poll_interval_ms=10, timeout_s=60, drain_timeout_s=30, rtt_interval_ms=200, **probe
        ),  # type: ignore[arg-type]
        source=SourceConn(
            host="127.0.0.1",
            port=MSSQL_PORT,
            database="bench_cdc",
            user={"value": "bench_writer"},
            password={"env": "SQLLB_TEST_WRITER_PASSWORD"},
        ),
        target=TargetConn(
            host="127.0.0.1",
            port=PG_PORT,
            database="databricks_postgres",
            user={"value": "bench_probe"},
            password={"env": "SQLLB_TEST_PROBE_PASSWORD"},
            sslmode="disable",
        ),
        flush_interval_s=1,
        control_poll_s=0.1,
        heartbeat_s=0.2,
    )


def test_probe_agent_latencies_rtt_reconnect(stack: Stack, tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "session")
    h = SessionHandle(store)
    h.write_spec(_spec("itest-probe", int(time.time()) * 1_000_000))
    h.set(phase="itest", probing=True)
    runner = LocalProbeRunner(RESOLVER)
    with ApplyShim(stack):
        runner.start(store.uri)
        h.wait_state({"READY", "RUNNING"}, timeout_s=60, poll_s=0.2)
        time.sleep(4)
        # Drop the agent's Lakebase-side connections: the poller must log it, reconnect and carry on.
        killed = stack.pg_exec(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE usename = 'bench_probe' AND application_name = 'sqllb-probe'"
        )
        assert killed, "expected at least one probe connection to terminate"
        time.sleep(4)
        cid = h.command("raw_coldstart", timeout_s=30)
        raw = h.wait_result(cid, timeout_s=60, poll_s=0.2)
        h.set(stop=True, probing=False)
        h.wait_state({"DONE"}, timeout_s=90, poll_s=0.2)
        assert runner.wait_exit(30) == 0
    assert raw["ok"] and raw["total_ms"] > 0 and raw["attempts"] >= 1

    rows = read_csv(store.get_text("latencies.csv"))
    assert len(rows) >= 25
    assert {r["status"] for r in rows} == {"ok"}, [r for r in rows if r["status"] != "ok"][:3]
    assert {r["op"] for r in rows} == {"insert", "update", "delete"}
    for r in rows:
        lat = float(r["latency_ms"])
        assert 0 < lat < 10_000
        assert r["send_utc"] <= r["commit_est_utc"] <= r["ack_utc"] <= r["visible_utc"]
        assert r["db_commit_utc"] and r["profile"] == "itest"
    events = store.get_text("events.csv") or ""
    assert ",target,error," in events and ",target,reconnect," in events
    rtt = read_csv(store.get_text("rtt.csv"))
    assert len(rtt) >= 20 and all(r["ok"] == "1" for r in rtt)
    status = h.status() or {}
    assert status["state"] == "DONE" and status["reconnects_target"] >= 1


def test_cross_engine_hash_equality_and_mismatch_report(stack: Stack) -> None:
    rows = [
        (1, 1, "new", Decimal("0.10"), None, 1, "2026-12-23 01:02:03.123456"),
        (2, 2, "paid", Decimal("-5.00"), "", 2, "2026-12-23 01:02:03.000000"),
        (3, 3, "packed", Decimal("9999999999.99"), "n", 3, "2026-12-23 23:59:59.999999"),
        (4, 4, "shipped", Decimal("12.30"), "emoji 😀 東京 Größe", 4, "2026-01-01 00:00:00.000001"),
        (5, 5, "cancelled", Decimal("1.00"), "O'Brien's order", 5, "2026-06-30 12:00:00.500000"),
    ]
    stack.mssql_exec("bench_cdc", "DELETE FROM hashcheck.orders")
    stack.pg_exec("DELETE FROM hashcheck.orders")
    for r in rows:
        stack.mssql_exec(
            "bench_cdc", "INSERT INTO hashcheck.orders VALUES (%d, %d, %s, %s, %s, %d, CAST(%s AS datetime2(7)))", r
        )
        stack.pg_exec("INSERT INTO hashcheck.orders VALUES (%s, %s, %s, %s, %s, %s, %s)", r)
    # a 7-digit datetime2 on SQL Server vs the rounded timestamp(6) an engine would write
    stack.mssql_exec(
        "bench_cdc",
        "INSERT INTO hashcheck.orders VALUES (6, 6, 'new', 1.00, NULL, 1, "
        "CAST('2026-12-23 01:02:03.1234567' AS datetime2(7)))",
    )
    stack.pg_exec("INSERT INTO hashcheck.orders VALUES (6, 6, 'new', 1.00, NULL, 1, '2026-12-23 01:02:03.123457')")

    # SQL Server HASHBYTES == Postgres md5 == Python reference, per row
    ms = {
        int(r[0]): r[1]
        for r in stack.mssql_exec("bench_cdc", mssql_hash_sql("hashcheck", "orders", ORDERS_COLUMNS, "order_id"))
    }
    from sqllb_bench.reconcile import pg_hash_sql

    pg = {int(r[0]): r[1] for r in stack.pg_exec(pg_hash_sql("hashcheck", "orders", ORDERS_COLUMNS, "order_id"))}
    assert ms == pg and len(ms) == 6
    for r in rows:
        d = dict(zip([c.name for c in ORDERS_COLUMNS], r, strict=True))
        d["updated_utc"] = datetime.fromisoformat(str(d["updated_utc"]))
        assert python_hash(d, ORDERS_COLUMNS) == ms[r[0]]

    rec = Reconciler(
        lambda: mssql_connect(stack.writer("bench_cdc")),
        lambda: pg_connect(stack.pg("bench_probe", stack.probe_password)),
        source_schema="hashcheck",
        target_schema="hashcheck",
        table_names={"orders": ("orders", "orders")},
    )
    clean = rec.reconcile(["orders"])[0]
    assert clean.clean and clean.source_rows == clean.target_rows == 6

    stack.pg_exec("DELETE FROM hashcheck.orders WHERE order_id = 1")
    stack.pg_exec("UPDATE hashcheck.orders SET note = 'tampered' WHERE order_id = 4")
    stack.pg_exec("INSERT INTO hashcheck.orders VALUES (99, 9, 'new', 1.00, NULL, 1, '2026-12-23 00:00:00')")
    d = rec.reconcile(["orders"])[0]
    assert d.missing == [1] and d.extra == [99] and d.different == [4]
    assert d.different_samples == [{"pk": 4, "columns": ["note"]}]

    # row facts from the real engines: last write per side and, with a run scope, pre-existing vs this run's rows
    rec.scope = RunScope(run_id="itest", orders_floor=4)
    facts = {(f["kind"], f["pk"]): f for f in rec.reconcile(["orders"])[0].rows}
    assert set(facts) == {("missing", 1), ("extra", 99), ("different", 4)}
    assert facts[("missing", 1)]["source_last_write_utc"] == "2026-12-23T01:02:03.123456Z"
    assert facts[("missing", 1)]["target_last_write_utc"] is None
    assert facts[("extra", 99)]["target_last_write_utc"] == "2026-12-23T00:00:00.000000Z"
    assert facts[("extra", 99)]["source_last_write_utc"] is None
    assert facts[("different", 4)]["source_last_write_utc"] == "2026-01-01T00:00:00.000001Z"
    assert facts[("different", 4)]["target_last_write_utc"] == "2026-01-01T00:00:00.000001Z"
    assert [facts[k]["written_by_run"] for k in sorted(facts)] == [True, True, False]  # different, extra, missing


def test_workload_identical_dbs_and_reconcile(stack: Stack, tmp_path: Path) -> None:
    writers = SourceWriters({db: (lambda d=db: mssql_connect(stack.writer(d))) for db in ("bench_cdc", "bench_ct")})
    log = WorkloadLog(tmp_path / "workload.log")
    wl = Workload(writers, batch_interval_ms=50, seed=7, log=log)
    rec = Reconciler(
        lambda: mssql_connect(stack.writer("bench_cdc")),
        lambda: pg_connect(stack.pg("bench_probe", stack.probe_password)),
    )
    with ApplyShim(stack) as shim:
        wl.init_state()
        st = wl.run_rate("itest", 200, 3.0)
        b = wl.burst(500)
        lo, hi = wl.reserve_ids(5)
        wl.ensure_rows(list(range(lo, hi + 1)))
        wl.run_rate("itest_hot", 100, 1.0, hot_ids=list(range(lo, hi + 1)))
        assert abs(st.achieved_rate - 200) / 200 < 0.1, st.summary()
        assert b["rows"] == 500
        # identical operations in both source DBs
        h1 = stack.mssql_exec("bench_cdc", mssql_hash_sql("dbo", "orders", ORDERS_COLUMNS, "order_id"))
        h2 = stack.mssql_exec("bench_ct", mssql_hash_sql("dbo", "orders", ORDERS_COLUMNS, "order_id"))
        assert dict(h1) == dict(h2) and len(h1) > 500
        shim.wait_caught_up()
        res = rec.settle_and_reconcile(settle_timeout_s=60, poll_s=1)
        assert res.settled, res.correctness()
        corr = res.correctness()
        assert corr["missing"] == corr["extra"] == corr["different"] == 0
        assert corr["source_rows"] == corr["target_rows"] > 500
        shim.paused.set()
        time.sleep(0.5)
        victim, changed = (
            int(x[0]) for x in stack.pg_exec("SELECT order_id FROM bench.orders ORDER BY order_id LIMIT 2")
        )
        stack.pg_exec("DELETE FROM bench.orders WHERE order_id = %s", (victim,))
        stack.pg_exec("UPDATE bench.orders SET amount = amount + 1 WHERE order_id = %s", (changed,))
        stack.pg_exec("INSERT INTO bench.orders VALUES (999999999, 1, 'new', 1, NULL, 1, '2026-12-23')")
        bad = rec.settle_and_reconcile(settle_timeout_s=0, poll_s=1)
        assert not bad.settled
        c = bad.correctness()
        assert (c["missing"], c["extra"], c["different"]) == (1, 1, 1)
        orders = next(t for t in c["tables"] if t["table"] == "orders")
        assert orders["missing_sample"] == [victim] and orders["extra_sample"] == [999999999]
        assert orders["different_detail"] == [{"pk": changed, "columns": ["amount"]}]
        shim.paused.clear()
        shim.wait_caught_up()
        assert rec.settle_and_reconcile(settle_timeout_s=30, poll_s=1).settled
    writers.close()
    text = (tmp_path / "workload.log").read_text()
    assert "phase-end label=itest" in text and "rate_accuracy_pct=" in text and "burst rows=500" in text


def test_set_polling_interval(stack: Stack) -> None:
    conn = mssql_connect(stack.mssql("master"))
    try:
        assert get_polling_interval(conn) == 5
        assert set_polling_interval(conn, 1) == 1
        assert _job_running(conn, "bench_cdc")
        assert set_polling_interval(conn, 5) == 5
        assert _job_running(conn, "bench_cdc")
    finally:
        conn.close()


def _write_control(path: Path, pause_file: Path, log: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/usr/bin/env bash\nset -euo pipefail\n"
        f'echo "$1" >> {log}\n'
        'case "$1" in\n'
        f"  start) rm -f {pause_file} ;;\n"
        f"  stop) touch {pause_file} ;;\n"
        f"  status) [ -f {pause_file} ] && echo stopped || echo running ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


CLOUDFLARE_PASS = {"ok": True, "measured_utc": "2026-12-23T12:00:00Z", "billing": "free", "checks": []}


def _write_cloudflare_ok(state: Path) -> None:
    """A passing stand-in for <state>/tools/cloudflare/status.sh (the real one never runs in tests)."""
    p = state / "tools" / "cloudflare" / "status.sh"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(f"#!/usr/bin/env bash\necho '{json.dumps(CLOUDFLARE_PASS)}'\n", encoding="utf-8")
    p.chmod(0o755)


def _member_cfg(arch: str, target_db: str) -> dict[str, object]:
    return {
        "arch": arch,
        "capture": "cdc",
        "aws_profile": None,
        "caveats": [f"integration-test member {arch}"],
        "group": {"name": "GT", "members": ["itesta", "itestb"], "shared": ["CAPTURE"]},
        "variants": {"pi5": {"pollinginterval_s": 5, "description": "single variant, so profile 7 runs"}},
        "pre_run": [["pre"]],
        "post_run": [["post"]],
        "source": {
            "host": "127.0.0.1",
            "port": MSSQL_PORT,
            "local_host": "127.0.0.1",
            "local_port": MSSQL_PORT,
            "user": {"value": "bench_writer"},
            "password": {"env": "SQLLB_TEST_WRITER_PASSWORD"},
            "admin_user": {"value": "sa"},
            "admin_password": {"env": "SQLLB_TEST_SA_PASSWORD"},
        },
        "target": {
            "kind": "postgres",
            "host": "127.0.0.1",
            "port": PG_PORT,
            "sslmode": "disable",
            "database": target_db,
            "user": {"value": "bench_probe"},
            "password": {"env": "SQLLB_TEST_PROBE_PASSWORD"},
        },
        "probe": {"rate_per_s": 2, "timeout_s": 120, "drain_timeout_s": 30, "rtt_interval_ms": 500},
        "warmup": {"rows": 2, "interval_s": 1, "timeout_s": 120},
        "profiles": {
            "idle": {"duration_s": 3},
            "steady": {"phases": [{"rate": 50, "duration_s": 3}, {"rate": 200, "duration_s": 3}]},
            "burst": {"rows": 2000, "drain_timeout_s": 120, "post_s": 1},
            "hot_row": {"rate": 100, "rows": 10, "duration_s": 3},
            "deletes": {"rows": 500, "batch": 100, "drain_timeout_s": 120},
            "outage": {"rate": 50, "warmup_s": 2, "outage_s": 5, "post_restore_s": 4},
            "schema_change": {"rate": 50, "pre_s": 2, "post_s": 8},
        },
        "reconcile": {"settle_timeout_s": 60, "settle_poll_s": 1},
        "cost": {"enabled": False},
        "runner": {"kind": "local"},
    }


def test_group_run_end_to_end_local(stack: Stack, tmp_path: Path) -> None:
    """Two members measured together (one workload, one probe agent each), a shared component, all 8 profiles,
    the harness-owned schema change with capture instance dbo_orders_v2 and its restore."""
    state = tmp_path / "state"
    logs = {a: tmp_path / f"{a}.log" for a in ("ITESTA", "ITESTB", "CAPTURE", "OTHER")}
    pauses = {a: tmp_path / f"{a}.paused" for a in logs}
    for a, log_path in logs.items():
        _write_control(state / "archs" / a / "control.sh", pauses[a], log_path)
    _write_cloudflare_ok(state)
    cfgs = []
    for arch, db in (("itesta", "databricks_postgres"), ("itestb", "target_b")):
        path = state / "archs" / arch.upper() / "harness.yaml"
        path.write_text(yaml.safe_dump(_member_cfg(arch, db)), encoding="utf-8")
        from sqllb_bench.validate import validate_file

        assert validate_file(path)["ok"], validate_file(path)["errors"]
        cfgs.append(load_config(path))
    orch = RunOrchestrator(
        cfgs,
        RunOptions(
            profiles=["idle", "steady", "burst", "hot_row", "deletes", "outage", "schema_change", "coldstart"],
            agent_title="integration test",
            run_id="itest-run",
        ),
        state=state,
        resolver=RESOLVER,
        echo=None,
    )
    with (
        ApplyShim(stack, pause_file=pauses["ITESTA"]),
        ApplyShim(stack, pause_file=pauses["ITESTB"], target_db="target_b", propagate_new_columns=True),
    ):
        rc = orch.execute()
    dirs = {a: state / "results" / a / "itest-run" for a in ("ITESTA", "ITESTB")}
    failed = [(d / "FAILED.md").read_text() for d in dirs.values() if (d / "FAILED.md").exists()]
    assert rc == 0, failed
    assert not RunMarker(state).path.exists()
    assert logs["OTHER"].read_text().splitlines() == ["stop"]
    assert logs["CAPTURE"].read_text().splitlines() == ["start", "stop"]  # shared component kept for the group
    for a in ("ITESTA", "ITESTB"):
        # pre_run, start, outage cut + restore (profile 6), final stop, post_run
        assert logs[a].read_text().splitlines() == ["pre", "start", "stop", "start", "stop", "post"], a

    # the source is back to its pre-run capture state
    inst = stack.mssql_exec(
        "bench_cdc", "SELECT capture_instance FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('dbo.orders')"
    )
    assert [r[0] for r in inst] == ["dbo_orders"]
    assert not stack.mssql_exec(
        "bench_cdc", "SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('dbo.orders') AND name = 'loyalty_tier'"
    )

    outcomes = {}
    for a, d in dirs.items():
        for f in ("summary.json", "latencies.csv", "rtt.csv", "cu_timeline.csv", "workload.log", "notes.md"):
            assert (d / f).exists(), (a, f)
        s = json.loads((d / "summary.json").read_text())
        for k in (
            "arch",
            "run_id",
            "started_utc",
            "ended_utc",
            "capture",
            "pollinginterval_s",
            "lakebase_project",
            "harness_version",
            "rtt_ms",
            "host",
            "profiles",
            "cost",
            "variant",
            "capture_state",
            "group",
        ):
            assert k in s, (a, k)
        assert s["status"] == "complete" and s["pollinginterval_s"] == 5 and s["variant"] == "pi5"
        assert s["captured_by"] == "cdc_capture_job" and s["capture_agent"] == "cdc_capture_job"
        assert s["capture_state"]["log_reader_jobs"] == []  # the CDC capture job is not a replication log reader
        assert [j["name"] for j in s["capture_state"]["capture_job"]] == ["cdc.bench_cdc_capture"]
        assert s["capture_state_end"]["captured_by"] == "cdc_capture_job"
        # the real-SQL side of the gate: no Distributor / distribution DB / publication, capture job running
        assert s["capture_state"]["replication"] == {"distribution_db_exists": 0, "distributor_exists": 0}
        assert s["capture_state"]["publications"] == [] and "publications_error" not in s["capture_state"]
        assert s["capture_state"]["capture_job"][0]["running"] == 1
        assert s["shared_source_lock"]["windows_seen"] == []
        assert all(p["captured_by"] == "cdc_capture_job" and p["capture_checked_utc"] for p in s["profiles"])
        assert s["group"]["name"] == "GT" and s["caveats"] == [f"integration-test member {a.lower()}"]
        assert s["preflight"]["cloudflare"]["billing"] == "free" and s["cloudflare_end"]["ok"] is True
        assert json.loads((d / "cloudflare_plan.json").read_text()) == CLOUDFLARE_PASS
        assert json.loads((d / "cloudflare_plan_end.json").read_text()) == CLOUDFLARE_PASS
        assert set(s["rtt_ms"]) == {"p50", "p95", "p99"} and s["rtt_ms"]["p50"] is not None
        prof = {p["name"]: p for p in s["profiles"]}
        # profile 7 is moved to the end, after the cold-start profile
        assert list(prof) == ["idle", "steady", "burst", "hot_row", "deletes", "outage", "coldstart", "schema_change"]
        for name, p in prof.items():
            assert {"name", "n", "latency_ms", "throughput_rows_s", "notes"} <= set(p), (a, name)
            if name != "coldstart":
                c = p["correctness"]
                assert c["missing"] == c["extra"] == c["different"] == 0, (a, name, c)
                assert p["n"] > 0 and p["latency_ms"]["p50"] is not None, (a, name)
        assert prof["burst"]["burst"]["time_to_last_visible_s"] is not None
        assert prof["deletes"]["deletes"]["time_to_last_delete_s"] is not None
        o = prof["outage"]["outage"]
        assert o["catchup_s"] is not None and o["data_lost"] is False
        assert o["catchup_from_restore_done_s"] is not None and o["data_lost_basis"]["probes_written"] > 0
        assert o["backlog"]["outage_start_to_restore"]["workload_ops"] > 0
        assert o["backlog"]["outage_start_to_restore"]["probes"] > 0
        # postgres targets: the pre-profile warm check records why it did nothing; coldstart is never warmed
        assert prof["idle"]["pre_profile_state"]["action"] == "none"
        assert prof["coldstart"]["pre_profile_state"]["action"] == "skipped"
        assert s["preflight"]["aws_session"]["verdict"] == "unchecked"
        assert s["derived"]["via"] == "run" and s["latencies_csv"]["duplicate_rows_dropped"] == 0
        assert prof["outage"]["latency_ms"]["max"] > 3000
        sc = prof["schema_change"]["schema_change"]
        assert sc["capture_instance_v2"] == "dbo_orders_v2" and sc["mirrored_from"]["capture_instance"] == "dbo_orders"
        assert sc["restore"]["verify"]["ok"] is True, sc["restore"]
        assert [x["step"] for x in sc["restore"]["steps"]] == [
            "add_column",
            "enable_capture_instance",
            "disable_capture_instance",
            "drop_column",
            "verify",
        ]
        outcomes[a] = sc["outcome"]
        assert prof["coldstart"]["coldstart"]["status"] == "n/a"
        lat = read_csv((d / "latencies.csv").read_text())
        assert {r["profile"] for r in lat} >= {"idle", "steady_50", "steady_200", "burst", "outage", "schema_change"}
        # warm-up: 2 real probe rows through the shim, before profile 1, excluded from stats and changes
        warm = [r for r in lat if r["warmup"] == "1"]
        assert [(r["profile"], r["status"]) for r in warm] == [("warmup", "ok")] * 2, a
        assert max(r["commit_est_utc"] for r in warm) < min(r["commit_est_utc"] for r in lat if r["warmup"] == "0")
        w = s["warmup"]
        assert w["complete"] and w["rows"] == 2 and 0 < w["first_visible_ms"] <= w["max_visible_ms"], w
        assert s["changes_breakdown"]["warmup_probe_writes_excluded"] == {"itesta": 2, "itestb": 2}
        measured_ok = [r for r in lat if r["warmup"] == "0" and r["status"] == "ok"]
        assert sum(p["n"] for p in s["profiles"]) == len(measured_ok)
        assert "rate_accuracy_pct" in (d / "workload.log").read_text()
    assert outcomes == {"ITESTA": "not_propagated_pipeline_ok", "ITESTB": "propagated_automatically"}
    # `sqllb-bench summarize` re-derives exactly what the live run wrote (same code, same files)
    from sqllb_bench.report import summarize_dir

    for d in dirs.values():
        live = json.loads((d / "summary.json").read_text())
        again = summarize_dir(d, harness="test")
        for x in (live, again):
            x.pop("derived")
        assert again == live, d
    tables = {
        t["table"]: t
        for t in json.loads((dirs["ITESTA"] / "summary.json").read_text())["profiles"][-1]["correctness"]["tables"]
    }
    assert tables["orders"]["columns_missing_in_target"] == ["loyalty_tier"]
    # the two members measured the same workload at the same time with their own probes
    a_ids = {r["probe_id"] for r in read_csv((dirs["ITESTA"] / "latencies.csv").read_text())}
    b_ids = {r["probe_id"] for r in read_csv((dirs["ITESTB"] / "latencies.csv").read_text())}
    assert a_ids and b_ids and not (a_ids & b_ids)
