"""B1: no probe writes while the reconciler waits for the target to settle, and every write is counted. Also the
contract §9 capture-state gate that runs right before every profile.

Runs the real probe agent (local runner) and the real SubRun capture gate -> profile -> quiesce -> reconcile loop,
with fake SQL Server / Postgres drivers that record each probe write with a timestamp.
"""

from __future__ import annotations

import csv
import io
import json
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

import pytest

from sqllb_bench import run as runmod
from sqllb_bench.agent import ProbeAgent
from sqllb_bench.config import ArchConfig
from sqllb_bench.creds import Resolver
from sqllb_bench.reconcile import ReconcileResult
from sqllb_bench.run import RunOptions, RunOrchestrator


class FakeDB:
    """Source writes + a target that sees them ``delay_s`` later (None = never: a stuck pipeline)."""

    def __init__(self, delay_s: float | None) -> None:
        self.delay_s = delay_s
        self.lock = threading.Lock()
        self.events: list[tuple[float, int, int | None]] = []  # (t, probe_id, op_seq or None=deleted)
        self.writes: list[tuple[float, str, int]] = []

    def write(self, kind: str, pid: int, op_seq: int | None) -> None:
        with self.lock:
            now = time.monotonic()
            self.writes.append((now, kind, pid))
            self.events.append((now, pid, op_seq))

    def snapshot(self, ids: list[int]) -> list[tuple[int, int]]:
        if self.delay_s is None:
            return []
        horizon = time.monotonic() - self.delay_s
        state: dict[int, int | None] = {}
        with self.lock:
            for t, pid, seq in self.events:
                if t <= horizon:
                    state[pid] = seq
        return [(pid, seq) for pid, seq in state.items() if seq is not None and pid in set(ids)]

    def writes_between(self, a: float, b: float) -> int:
        with self.lock:
            return sum(1 for t, _k, _p in self.writes if a <= t <= b)


class FakeSrcCursor:
    def __init__(self, db: FakeDB) -> None:
        self.db = db
        self.result: list[list[Any]] = []

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        now = [[datetime.now(UTC).replace(tzinfo=None)]]
        if "INSERT INTO" in sql:
            self.db.write("insert", int(params[0]), int(params[2]))
            self.result = now
        elif "UPDATE" in sql:
            self.db.write("update", int(params[2]), int(params[0]))
            self.result = now
        elif "DELETE" in sql:
            self.db.write("delete", int(params[0]), None)
            self.result = now
        else:  # SELECT 1 (RTT)
            self.result = [[1]]

    def fetchall(self) -> list[list[Any]]:
        return self.result

    def nextset(self) -> None:
        return None


class FakeSrcConn:
    def __init__(self, db: FakeDB) -> None:
        self.db = db

    def cursor(self) -> FakeSrcCursor:
        return FakeSrcCursor(self.db)

    def close(self) -> None:
        pass


class FakeTgtCursor:
    def __init__(self, db: FakeDB) -> None:
        self.db = db
        self.rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> FakeTgtCursor:
        return self

    def __exit__(self, *a: object) -> None:
        pass

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.rows = self.db.snapshot(list(params[0])) if "ANY" in sql else [(1,)]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


class FakeTgtConn:
    def __init__(self, db: FakeDB) -> None:
        self.db = db

    def cursor(self) -> FakeTgtCursor:
        return FakeTgtCursor(self.db)

    def close(self) -> None:
        pass


class FakeReconciler:
    """Records probe writes during settle_and_reconcile and the agent's probing flag at that time."""

    windows: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, db: FakeDB, member: runmod.Member) -> None:
        self.db = db
        self.m = member

    def settle_and_reconcile(self, settle_timeout_s: float, poll_s: float = 10.0) -> ReconcileResult:
        a = time.monotonic()
        control = json.loads(self.m.session.store.get_text("control.json") or "{}")  # type: ignore[union-attr]
        time.sleep(0.8)  # long enough for several probe writes at 20/s if probing were still on
        b = time.monotonic()
        FakeReconciler.windows.append(
            {"phase": control.get("phase"), "probing": control.get("probing"), "writes": self.db.writes_between(a, b)}
        )
        return ReconcileResult(tables=[], settled=True, elapsed_s=b - a, attempts=1)


class _NullConn:
    def close(self) -> None:
        pass


def _capture_state(published: bool = False) -> dict[str, Any]:
    return {
        "checked_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "databases": [{"name": "bench_cdc", "is_published": published}],
        "cdc_jobs": [{"job_type": "capture", "pollinginterval": 5}],
        "capture_job": [{"name": "cdc.bench_cdc_capture", "running": 1}],
        "capture_instances": [{"capture_instance": "dbo_orders"}],
        "columns": {"bench_cdc": ["order_id"], "bench_ct": ["order_id"]},
        "change_tracking": [{"name": "bench_ct"}],
        "replication": {"distributor_exists": int(published), "distribution_db_exists": int(published)},
        "publications": ["bench_cdc_pub"] if published else [],
        "captured_by": "log_reader_agent" if published else "cdc_capture_job",
    }


def _profile(label: str) -> Any:
    def run(sr: runmod.SubRun) -> dict[str, dict[str, Any]]:
        sr.phase(label)
        t0 = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        time.sleep(0.7)
        return runmod._same(
            sr,
            {
                "name": label,
                "started_utc": t0,
                "ended_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "throughput_rows_s": 0.0,
                "notes": "",
                "labels": [label],
            },
        )

    return run


@pytest.fixture
def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_cloudflare: Any) -> Iterator[Any]:
    fake_cloudflare(tmp_path)  # passing Cloudflare Free-plan preflight

    def make(
        delay_s: float | None, drain_timeout_s: float, gates: list[dict[str, Any]] | None = None
    ) -> tuple[RunOrchestrator, FakeDB, Path]:
        db = FakeDB(delay_s)
        states = gates or [_capture_state()]

        def read_state(conn: Any, *a: Any, **kw: Any) -> dict[str, Any]:  # one per gate, then the end-of-run read
            return states.pop(0) if len(states) > 1 else states[0]

        monkeypatch.setattr(runmod, "read_capture_state", read_state)
        monkeypatch.setattr(runmod.RunOrchestrator, "_admin_connect", lambda self: _NullConn)
        monkeypatch.setattr(ProbeAgent, "_resolve", lambda self: None)
        monkeypatch.setattr(ProbeAgent, "connect_source", lambda self: FakeSrcConn(db))
        monkeypatch.setattr(ProbeAgent, "connect_target", lambda self: FakeTgtConn(db))
        monkeypatch.setattr(runmod, "PROFILES", {"idle": _profile("idle"), "steady": _profile("steady")})
        monkeypatch.setattr(runmod.Member, "reconciler", lambda self: FakeReconciler(db, self))

        def setup(self: runmod.SubRun) -> None:  # no SQL Server / Lakebase: targets + agents only
            for m in self.members:
                self._setup_target(m)
                self._start_agent(m)
            self.each(self._preflight)

        monkeypatch.setattr(runmod.SubRun, "setup", setup)
        script = tmp_path / "archs" / "X2" / "control.sh"
        script.parent.mkdir(parents=True)
        script.write_text("#!/usr/bin/env bash\nexit 0\n")
        script.chmod(0o755)
        cfg = ArchConfig.model_validate(
            {
                "arch": "x2",
                "capture": "cdc",
                "aws_profile": None,
                "variants": {"pi5": {}},
                "target": {"kind": "postgres", "host": "fake", "user": {"value": "u"}, "password": {"value": "p"}},
                "source": {"user": {"value": "u"}, "password": {"value": "p"}},
                "probe": {
                    "rate_per_s": 20,
                    "poll_interval_ms": 10,
                    "rtt_interval_ms": 50,
                    "timeout_s": 600,
                    "drain_timeout_s": drain_timeout_s,
                },
                "cost": {"enabled": False},
                "runner": {"kind": "local"},
            }
        )
        FakeReconciler.windows = []
        orch = RunOrchestrator(
            cfg,
            RunOptions(profiles=["idle", "steady"], run_id="q", agent_title="unit"),
            state=tmp_path,
            resolver=Resolver(env_file=None, use_secrets_manager=False),
            echo=None,
        )
        return orch, db, tmp_path / "results" / "X2" / "q"

    yield make


def _rows(d: Path) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO((d / "latencies.csv").read_text())))


def test_no_probe_writes_during_reconcile_and_all_writes_counted(harness: Any) -> None:
    orch, db, d = harness(delay_s=0.05, drain_timeout_s=10)
    assert orch.execute() == 0, (d / "FAILED.md").read_text() if (d / "FAILED.md").exists() else ""
    wins = FakeReconciler.windows
    assert [w["phase"] for w in wins] == ["idle:settle", "steady:settle"]
    assert all(w["probing"] is False for w in wins), wins
    assert all(w["writes"] == 0 for w in wins), wins  # nothing written to the source while settling
    rows = _rows(d)
    assert len(db.writes) > 10 and len(rows) == len(db.writes)  # every write is in latencies.csv ...
    assert {r["profile"] for r in rows} <= {"idle", "steady"}  # ... attributed to the profile that issued it
    assert {r["status"] for r in rows} == {"ok"}  # drained before reconcile, nothing left in flight
    s = json.loads((d / "summary.json").read_text())
    assert s["changes"] == len(db.writes)  # cost normalisation sees every write (no workload here)
    assert s["shared_source_lock"]["windows_seen"] == [] and s["shared_source_lock"]["released_and_retried"] == 0
    assert s["changes_breakdown"]["probe_writes"] == {"x2": len(db.writes)}
    assert sum(p["n"] for p in s["profiles"]) == len(db.writes)
    for p in s["profiles"]:
        assert p["quiesce"]["expired"] == 0 and p["quiesce"]["probe_writes_so_far"] <= len(db.writes)
        assert p["captured_by"] == "cdc_capture_job" and p["capture_checked_utc"]  # gate re-checked per profile
    # Cloudflare Free-plan preflight through the real SubRun: archived next to the results, billing in preflight
    assert s["preflight"]["cloudflare"]["billing"] == "free" and s["preflight"]["cloudflare"]["ok"] is True
    assert s["preflight"]["agent_state"] in ("READY", "RUNNING")  # the probe-agent preflight is still there
    assert json.loads((d / "cloudflare_plan.json").read_text())["billing"] == "free"
    assert s["cloudflare_end"]["ok"] is True and (d / "cloudflare_plan_end.json").exists()
    assert not any("Cloudflare" in c for c in s["caveats"])


def test_stuck_probes_are_expired_recorded_and_counted(harness: Any) -> None:
    orch, db, d = harness(delay_s=None, drain_timeout_s=1)  # target never shows anything
    assert orch.execute() == 0
    assert all(w["writes"] == 0 and w["probing"] is False for w in FakeReconciler.windows)
    rows = _rows(d)
    assert len(rows) == len(db.writes) > 5
    assert {r["status"] for r in rows} == {"timeout"}  # recorded, not silently dropped
    s = json.loads((d / "summary.json").read_text())
    assert s["changes"] == len(db.writes)
    assert sum(p["quiesce"]["expired"] for p in s["profiles"]) == len(db.writes)
    assert sum(p["timeouts"] for p in s["profiles"]) == len(db.writes)


def test_capture_gate_rechecked_before_every_profile(harness: Any) -> None:
    # setup is fine and profile 1 runs; then X3 publishes bench_cdc before profile 2
    orch, _, d = harness(delay_s=0.05, drain_timeout_s=10, gates=[_capture_state(), _capture_state(published=True)])
    assert orch.execute() == 1
    assert [w["phase"] for w in FakeReconciler.windows] == ["idle:settle"]  # steady never started
    failed = (d / "FAILED.md").read_text()
    assert "Stage: capture-gate:steady" in failed and "capture-state gate (before steady)" in failed
    assert "bench_cdc is published" in failed and "Distributor is configured" in failed
    s = json.loads((d / "summary.json").read_text())
    assert s["status"] == "failed"
    assert [(p["name"], p["captured_by"]) for p in s["profiles"]] == [("idle", "cdc_capture_job")]
    assert s["capture_state_end"]["captured_by"] == "log_reader_agent"
