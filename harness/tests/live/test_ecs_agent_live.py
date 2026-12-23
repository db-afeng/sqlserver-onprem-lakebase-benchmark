"""Live check of the ECS probe-agent path: RunTask in the benchmark VPC, S3 session, task-role secrets,
Lakebase polling + raw cold start measured from AWS. Uses the throwaway project sqllb-harness-test (purged at
the end). Probing stays OFF, so nothing is written to the shared SQL Server (only SELECT 1 for RTT).

Run explicitly:  uv run pytest -m live tests/live/test_ecs_agent_live.py -s
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import pytest

from sqllb_bench.clock import fmt_utc, utcnow
from sqllb_bench.config import ProbeConfig, state_dir
from sqllb_bench.creds import CredentialRef, Resolver
from sqllb_bench.db import PgParams, pg_connect
from sqllb_bench.lakebase import LakebaseManager, delete_secret, project_id_for, wait_for_state
from sqllb_bench.runner import EcsProbeRunner, HarnessOutputs
from sqllb_bench.session import AgentSpec, SessionHandle, SourceConn, TargetConn, open_store

pytestmark = pytest.mark.live

AWS = "aws-sandbox-field-eng_databricks-sandbox-admin"
ARCH = "harness-test"
SECRET = f"sqllb-bench/lakebase/{ARCH}"


def test_ecs_agent_session_live(tmp_path: Path) -> None:
    outputs_path = state_dir() / "outputs" / "harness.json"
    if not outputs_path.exists():
        pytest.skip("harness stack not deployed")
    outputs = HarnessOutputs.load(outputs_path)
    mgr = LakebaseManager("sqlserver-lakebase")
    pid = project_id_for(ARCH)
    ep = f"projects/{pid}/branches/production/endpoints/primary"
    run_id = "ecs-check-" + utcnow().strftime("%Y%m%dT%H%M%SZ")
    report: dict[str, Any] = {"project": pid, "run_id": run_id, "started_utc": fmt_utc(utcnow())}
    runner: EcsProbeRunner | None = None
    try:
        assert not mgr.project_exists(pid), "throwaway project already exists; delete it first"
        mgr.create_project(pid, ARCH)
        assert mgr.enforce_endpoint(ep).ok
        meta = mgr.setup_target(pid, ARCH, secret_name=SECRET, env_file=tmp_path / "live.env", aws_profile=AWS)
        res = Resolver(env_file=None, aws_profile=AWS)
        with (
            pg_connect(
                PgParams(
                    host=meta["host"],
                    port=5432,
                    dbname=meta["database"],
                    user=res.resolve_str(CredentialRef(secret=SECRET, key="username")),
                    password=res.resolve(CredentialRef(secret=SECRET, key="password")),
                )
            ) as c,
            c.cursor() as cur,
        ):
            cur.execute(
                "INSERT INTO bench.probe SELECT g, 'ecs-check', 0, now(), now(), 'x' FROM generate_series(1, 5) g"
            )
        store = open_store(
            f"s3://{outputs.results_bucket}/sessions/HARNESS-TEST/{run_id}/", region=outputs.region, profile=AWS
        )
        h = SessionHandle(store)
        h.write_spec(
            AgentSpec(
                run_id=run_id,
                arch=ARCH,
                probe_id_base=int(time.time()) * 1_000_000,
                region=outputs.region,
                probe=ProbeConfig(rate_per_s=1, rtt_interval_ms=1000, drain_timeout_s=30),
                source=SourceConn(
                    host="172.28.0.10",
                    port=1433,
                    database="bench_cdc",
                    user={"value": "bench_writer"},
                    password={"secret": "sqllb-bench/sqlserver/bench-writer", "key": "password"},
                ),
                target=TargetConn(
                    host=meta["host"],
                    port=5432,
                    database=meta["database"],
                    user={"secret": SECRET, "key": "probe_username"},
                    password={"secret": SECRET, "key": "probe_password"},
                ),
            )
        )
        h.set(phase="ecs-check", probing=False, lakebase_connected=True)
        runner = EcsProbeRunner(outputs, aws_profile=AWS, arch=ARCH, run_id=run_id)
        t0 = time.monotonic()
        report["task_arn"] = runner.start(store.uri)
        runner.wait_running(600)
        report["task_running_s"] = round(time.monotonic() - t0, 1)
        st = h.wait_state({"READY", "RUNNING"}, timeout_s=300, alive=runner.alive)
        report["ready_s"] = round(time.monotonic() - t0, 1)
        time.sleep(8)
        st = h.status() or st
        report["status_ready"] = {
            k: st.get(k)
            for k in (
                "state",
                "rtt_samples_ok",
                "rtt_last_ms",
                "harness_version",
                "clock_drift_ms",
                "lakebase_connected",
            )
        }
        assert (st.get("rtt_samples_ok") or 0) >= 3
        cid = h.command("watch_count", table="probe", lo=1, hi=5, expect=5, mode="eq", timeout_s=60, interval_ms=100)
        report["watch"] = h.wait_result(cid, 180, alive=runner.alive)
        assert report["watch"]["satisfied"] is True
        # cold start measured from AWS: disconnect, wait for suspend, then a fresh connection + SELECT 1
        h.set(lakebase_connected=False)
        ok, waited, last = wait_for_state(
            lambda: str(mgr.endpoint_state(ep).get("current_state")), {"IDLE"}, timeout_s=900, poll_s=10
        )
        report["suspend"] = {"suspended": ok, "after_s": round(waited, 1), "last_state": last}
        if ok:
            cid = h.command("raw_coldstart", timeout_s=180)
            report["raw_coldstart_from_ecs"] = h.wait_result(cid, 300, alive=runner.alive)
        h.set(stop=True)
        final = h.wait_state({"DONE"}, timeout_s=300, alive=None)
        report["exit_code"] = runner.wait_exit(300)
        report["status_final"] = {
            k: final.get(k)
            for k in ("state", "rtt_samples_ok", "rtt_samples_err", "issued", "errors_target", "reconnects_target")
        }
        rtt = [float(x.split(",")[1]) for x in (store.get_text("rtt.csv") or "").splitlines()[1:] if ",1," in x]
        report["rtt_from_ecs_ms"] = {
            "n": len(rtt),
            "min": min(rtt) if rtt else None,
            "max": max(rtt) if rtt else None,
            "median": sorted(rtt)[len(rtt) // 2] if rtt else None,
        }
        assert report["exit_code"] == 0
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        if runner is not None:
            try:
                runner.stop("ecs-check cleanup")
            except Exception as exc:
                report["stop_error"] = str(exc)
        try:
            if mgr.project_exists(pid):
                mgr.delete_project(pid, purge=True)
        except Exception as exc:
            report["delete_error"] = f"{type(exc).__name__}: {exc}"
        delete_secret(SECRET, aws_profile=AWS, region="us-west-2")
        report["exists_after_delete"] = mgr.project_exists(pid)
        report["ended_utc"] = fmt_utc(utcnow())
        out = Path(os.environ.get("SQLLB_LIVE_REPORT", str(tmp_path / "ecs-live.json")))
        out.write_text(json.dumps(report, indent=2, default=str))
        print(json.dumps(report, indent=2, default=str))
    assert report["exists_after_delete"] is False
