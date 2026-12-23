"""Live check of the Lakebase manager against ONE throwaway project, sqllb-harness-test, always purged at the end.

Run explicitly:  uv run pytest -m live tests/live -s
Writes a non-secret report to $SQLLB_LIVE_REPORT (default: the test's tmp dir) and prints it.
Credentials go to a temporary env file (not the main checkout's .env) and to Secrets Manager
sqllb-bench/lakebase/harness-test, which is force-deleted with the project.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

from sqllb_bench.clock import fmt_utc, utcnow
from sqllb_bench.creds import CredentialRef, Resolver, parse_dotenv
from sqllb_bench.db import PgParams, pg_connect
from sqllb_bench.lakebase import CuTimeline, LakebaseManager, delete_secret, project_id_for, wait_for_state

pytestmark = pytest.mark.live

AWS = "aws-sandbox-field-eng_databricks-sandbox-admin"
ARCH = "harness-test"
SECRET = f"sqllb-bench/lakebase/{ARCH}"


def test_lakebase_manager_live(tmp_path: Path) -> None:
    mgr = LakebaseManager("sqlserver-lakebase")
    pid = project_id_for(ARCH)
    assert pid == "sqllb-harness-test"
    ep = f"projects/{pid}/branches/production/endpoints/primary"
    report: dict[str, Any] = {"project": pid, "started_utc": fmt_utc(utcnow())}
    env_file = tmp_path / "live.env"
    try:
        assert not mgr.project_exists(pid), "throwaway project already exists; delete it first"
        t0 = time.monotonic()
        proj = mgr.create_project(pid, ARCH)
        report["create_s"] = round(time.monotonic() - t0, 1)
        report["project_status_keys"] = sorted((proj.get("status") or {}).keys())
        report["custom_tags"] = (proj.get("status") or {}).get("custom_tags")
        report["native_login"] = mgr.ensure_native_login(pid)
        assert report["native_login"] is True

        before = mgr.check_endpoint(ep)
        report["endpoint_after_create"] = before.__dict__
        enf = mgr.enforce_endpoint(ep)
        report["endpoint_after_enforce"] = enf.__dict__
        assert enf.ok, enf.detail
        raw = mgr.raw(ep)
        report["endpoint_status_keys"] = sorted((raw.get("status") or {}).keys())
        report["endpoint_spec"] = raw.get("spec")

        meta = mgr.setup_target(
            pid,
            ARCH,
            secret_name=SECRET,
            env_file=env_file,
            aws_profile=AWS,
            log=lambda m: report.setdefault("setup_log", []).append(m),
        )
        report["setup"] = meta
        assert {
            f"LAKEBASE_HARNESS_TEST_{k}"
            for k in ("HOST", "APPLY_USER", "APPLY_PASSWORD", "PROBE_USER", "PROBE_PASSWORD")
        } <= set(parse_dotenv(env_file))

        res = Resolver(env_file=None, aws_profile=AWS)
        host = meta["host"]

        def login(user_key: str, pw_key: str) -> psycopg.Connection[Any]:
            return pg_connect(
                PgParams(
                    host=host,
                    port=5432,
                    dbname=meta["database"],
                    user=res.resolve_str(CredentialRef(secret=SECRET, key=user_key)),
                    password=res.resolve(CredentialRef(secret=SECRET, key=pw_key)),
                )
            )

        with login("username", "password") as c, c.cursor() as cur:  # apply role: native password login + DML
            cur.execute("INSERT INTO bench.probe VALUES (1, 'live', 0, now(), now(), 'x') ON CONFLICT DO NOTHING")
            cur.execute("SELECT current_user, (SELECT count(*) FROM bench.probe)")
            report["apply_login"] = list(cur.fetchone() or [])
        with login("probe_username", "probe_password") as c, c.cursor() as cur:  # probe role: read-only
            cur.execute("SELECT count(*) FROM bench.probe")
            report["probe_read_rows"] = (cur.fetchone() or [None])[0]
            try:
                cur.execute("DELETE FROM bench.probe")
                report["probe_can_write"] = True
            except psycopg.errors.InsufficientPrivilege:
                report["probe_can_write"] = False
        assert report["probe_can_write"] is False

        tl = CuTimeline(mgr, ep, interval_s=5)
        tl.start()
        # Nothing is connected now: measure suspendability (5 min timeout) and one raw cold start from the Mac.
        if os.environ.get("SQLLB_LIVE_SKIP_COLDSTART") != "1":
            states: list[str] = []
            ok, waited, last = wait_for_state(
                lambda: str(mgr.endpoint_state(ep).get("current_state")),
                {"IDLE"},
                timeout_s=900,
                poll_s=10,
                on_sample=states.append,
            )
            report["suspend"] = {
                "suspended": ok,
                "after_s": round(waited, 1),
                "last_state": last,
                "states": sorted(set(states)),
            }
            if ok:
                t1 = time.monotonic()
                with login("probe_username", "probe_password") as c, c.cursor() as cur:
                    t_conn = time.monotonic()
                    cur.execute("SELECT 1")
                    cur.fetchone()
                report["raw_cold_start_from_mac"] = {
                    "connect_ms": round((t_conn - t1) * 1000, 1),
                    "total_ms": round((time.monotonic() - t1) * 1000, 1),
                    "note": "includes Mac -> us-west-2 RTT; the run measures this from ECS",
                }
                time.sleep(5)
                report["state_after_wake"] = mgr.endpoint_state(ep).get("current_state")
        else:
            time.sleep(15)
        tl.stop()
        rows = tl.rows()
        report["timeline_samples"] = len(rows)
        report["timeline_states"] = sorted({str(r.get("current_state")) for r in rows})
        report["timeline_cu_fields"] = sorted({str(r.get("cu_fields")) for r in rows})
        report["timeline_head"] = rows[:2]
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        t2 = time.monotonic()
        try:
            if mgr.project_exists(pid):
                mgr.delete_project(pid, purge=True)
        except Exception as exc:
            report["delete_error"] = f"{type(exc).__name__}: {exc}"
        try:
            delete_secret(SECRET, aws_profile=AWS, region="us-west-2")
        except Exception as exc:
            report["secret_delete_error"] = f"{type(exc).__name__}: {exc}"
        report["delete_s"] = round(time.monotonic() - t2, 1)
        report["exists_after_delete"] = mgr.project_exists(pid)
        report["ended_utc"] = fmt_utc(utcnow())
        out = Path(os.environ.get("SQLLB_LIVE_REPORT", str(tmp_path / "lakebase-live.json")))
        out.write_text(json.dumps(report, indent=2, default=str))
        print(json.dumps(report, indent=2, default=str))
    assert report["exists_after_delete"] is False
