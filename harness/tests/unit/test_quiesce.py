"""B1: no probe writes while the reconciler waits for the target to settle, and every write is counted. Also the
contract §9 capture-state gate that runs right before every profile, and the per-variant warm-up.

Runs the real probe agent (local runner) and the real SubRun capture gate -> profile -> quiesce -> reconcile loop,
with fake SQL Server / Postgres drivers that record each probe write with a timestamp.
"""

from __future__ import annotations

import csv
import io
import itertools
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
    """Source writes + a target that sees them ``delay_s`` later (None = never: a stuck pipeline). ``cold_s``: a
    pipeline with a one-off warm-up, so nothing is visible until ``cold_s`` after the first write."""

    def __init__(self, delay_s: float | None, cold_s: float = 0.0) -> None:
        self.delay_s = delay_s
        self.cold_s = cold_s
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
        now = time.monotonic()
        horizon = now - self.delay_s
        state: dict[int, int | None] = {}
        with self.lock:
            if self.events and now < self.events[0][0] + self.cold_s:
                return []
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

    def settle_and_reconcile(self, settle_timeout_s: float, poll_s: float = 10.0, **kw: Any) -> ReconcileResult:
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
        delay_s: float | None,
        drain_timeout_s: float,
        gates: list[dict[str, Any]] | None = None,
        warmup: dict[str, Any] | None = None,
        cold_s: float = 0.0,
        target: dict[str, Any] | None = None,
        manager: Any = None,
        profiles: dict[str, Any] | None = None,
    ) -> tuple[RunOrchestrator, FakeDB, Path]:
        db = FakeDB(delay_s, cold_s)
        states = gates or [_capture_state()]

        def read_state(conn: Any, *a: Any, **kw: Any) -> dict[str, Any]:  # one per gate, then the end-of-run read
            return states.pop(0) if len(states) > 1 else states[0]

        monkeypatch.setattr(runmod, "read_capture_state", read_state)
        monkeypatch.setattr(runmod.RunOrchestrator, "_admin_connect", lambda self: _NullConn)
        monkeypatch.setattr(ProbeAgent, "_resolve", lambda self: None)
        monkeypatch.setattr(ProbeAgent, "connect_source", lambda self: FakeSrcConn(db))
        monkeypatch.setattr(ProbeAgent, "connect_target", lambda self: FakeTgtConn(db))
        monkeypatch.setattr(runmod, "PROFILES", profiles or {"idle": _profile("idle"), "steady": _profile("steady")})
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
                "target": target
                or {"kind": "postgres", "host": "fake", "user": {"value": "u"}, "password": {"value": "p"}},
                "source": {"user": {"value": "u"}, "password": {"value": "p"}},
                "probe": {
                    "rate_per_s": 20,
                    "poll_interval_ms": 10,
                    "rtt_interval_ms": 50,
                    "timeout_s": 600,
                    "drain_timeout_s": drain_timeout_s,
                },
                # The B1 / gate tests count every write, so they run without a warm-up unless they ask for one.
                "warmup": warmup if warmup is not None else {"enabled": False},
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
            manager_factory=(lambda: manager) if manager is not None else None,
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


# --------------------------------------------------------------------------------------------- warm-up ---

FAST_WARMUP = {"rows": 3, "interval_s": 0.2, "timeout_s": 10}


def _summary(d: Path) -> dict[str, Any]:
    return dict(json.loads((d / "summary.json").read_text()))


def test_warmup_rows_excluded_from_stats_and_changes(harness: Any) -> None:
    # a pipeline whose first change takes ~0.8 s to show up, then ~50 ms
    orch, db, d = harness(delay_s=0.05, drain_timeout_s=10, warmup=FAST_WARMUP, cold_s=0.8)
    assert orch.execute() == 0, (d / "FAILED.md").read_text() if (d / "FAILED.md").exists() else ""
    rows = _rows(d)
    warm = [r for r in rows if r["warmup"] == "1"]
    measured = [r for r in rows if r["warmup"] == "0"]
    # exactly the configured rows, through the normal probe path (in db.writes), labelled and flagged
    assert len(warm) == 3 and {(r["profile"], r["op"], r["status"]) for r in warm} == {("warmup", "insert", "ok")}
    assert len(rows) == len(db.writes) and len(measured) == len(db.writes) - 3 > 10
    assert {r["profile"] for r in measured} <= {"idle", "steady"}
    # written before profile 1 started, while probing was off, and each only after the previous was visible
    first_profile_write = min(r["commit_est_utc"] for r in measured)
    assert max(r["commit_est_utc"] for r in warm) < first_profile_write
    by_id = sorted(warm, key=lambda r: int(r["probe_id"]))
    for a, b in itertools.pairwise(by_id):
        assert a["visible_utc"] <= b["commit_est_utc"]
    # the measured cycle never updates / deletes a warm-up row
    assert not {r["probe_id"] for r in measured} & {r["probe_id"] for r in warm}

    s = _summary(d)
    w = s["warmup"]
    assert list(w)[:3] == ["rows", "first_visible_ms", "max_visible_ms"]
    assert w["rows"] == 3 and w["complete"] is True and w["enabled"] is True and w["rows_requested"] == 3
    lat = [float(r["latency_ms"]) for r in by_id]
    assert w["first_visible_ms"] == pytest.approx(lat[0], abs=0.01) and w["first_visible_ms"] >= 700  # the cold one
    assert w["max_visible_ms"] == pytest.approx(max(lat), abs=0.01)
    assert [p["probe_id"] for p in w["probes"]] == [int(r["probe_id"]) for r in by_id]
    # stats and counts see only the measured probes: profile 1's max does not include the cold first change
    assert sum(p["n"] for p in s["profiles"]) == len(measured)
    assert all(p["latency_ms"]["max"] < 700 for p in s["profiles"]), [p["latency_ms"] for p in s["profiles"]]
    assert s["changes"] == len(measured)
    assert s["changes_breakdown"]["probe_writes"] == {"x2": len(measured)}
    assert s["changes_breakdown"]["warmup_probe_writes_excluded"] == {"x2": 3}
    assert "Warm-up (first change after start, before profile 1): 3 of 3" in (d / "notes.md").read_text()


def test_without_warmup_the_cold_first_change_lands_in_profile_1(harness: Any) -> None:
    orch, _, d = harness(delay_s=0.05, drain_timeout_s=10, warmup={"enabled": False}, cold_s=0.8)
    assert orch.execute() == 0
    s = _summary(d)
    assert s["warmup"] == {"enabled": False}
    assert not [r for r in _rows(d) if r["warmup"] == "1"]
    assert s["profiles"][0]["name"] == "idle" and s["profiles"][0]["latency_ms"]["max"] >= 700
    assert s["changes_breakdown"]["warmup_probe_writes_excluded"] == {"x2": 0}
    assert "Warm-up: disabled" in (d / "notes.md").read_text()


def test_warmup_row_never_visible_fails_the_variant(harness: Any) -> None:
    orch, db, d = harness(delay_s=None, drain_timeout_s=1, warmup={"rows": 3, "interval_s": 0.1, "timeout_s": 1})
    t0 = time.monotonic()
    assert orch.execute() == 1
    assert time.monotonic() - t0 < 60
    assert FakeReconciler.windows == []  # no measured profile ran
    failed = (d / "FAILED.md").read_text()
    assert "- Stage: warmup" in failed and "warm-up failed" in failed and "was not visible in the target" in failed
    s = _summary(d)
    assert s["status"] == "failed" and s["profiles"] == []
    w = s["warmup"]
    assert w["complete"] is False and w["rows"] == 0 and w["first_visible_ms"] is None and w["max_visible_ms"] is None
    assert "row 1 of 3" in w["error"] and [p["status"] for p in w["probes"]] == ["timeout"]
    # the row it gave up on is recorded (not dropped), flagged warm-up; nothing else was written
    rows = _rows(d)
    assert len(db.writes) == 1 and [(r["warmup"], r["status"], r["profile"]) for r in rows] == [
        ("1", "timeout", "warmup")
    ]


class FakeLakebase:
    """LakebaseManager stand-in: get-endpoint state only (``idle`` makes the next profile start on a suspended
    compute). Any other call fails the test, e.g. a get-synced-table read."""

    def __init__(self) -> None:
        self.idle = False
        self.reads = 0

    def check_endpoint(self, ep: str) -> Any:
        from types import SimpleNamespace

        return SimpleNamespace(ok=True, endpoint=ep, min_cu=2.0, max_cu=16.0, suspend_timeout_s=300.0, detail="")

    def endpoint_state(self, ep: str) -> dict[str, Any]:
        self.reads += 1
        return {"current_state": "IDLE" if self.idle else "ACTIVE", "autoscaling_limit_min_cu": 2.0}


def test_pre_profile_warmup_only_when_the_compute_is_idle(harness: Any) -> None:
    """G1: X1's Lakebase suspended while D4 settled, so X1 started profiles cold. Before each profile the endpoint
    state is read (get-endpoint); an IDLE compute gets a 1-row warm-up, excluded from stats and changes."""
    lb = FakeLakebase()

    def idle_then_suspend(sr: runmod.SubRun) -> dict[str, dict[str, Any]]:
        out = _profile("idle")(sr)
        lb.idle = True  # the compute suspends while the reconciler settles
        return out

    def steady(sr: runmod.SubRun) -> dict[str, dict[str, Any]]:
        lb.idle = False  # the warm-up woke it
        return _profile("steady")(sr)

    target = {
        "kind": "lakebase",
        "lakebase_project": "sqllb-x2",
        "host": "fake",
        "user": {"value": "u"},
        "password": {"value": "p"},
    }
    orch, _db, d = harness(
        delay_s=0.2,
        drain_timeout_s=30,
        target=target,
        manager=lb,
        profiles={"idle": idle_then_suspend, "steady": steady},
    )
    assert orch.execute() == 0, (d / "FAILED.md").read_text() if (d / "FAILED.md").exists() else ""
    s = json.loads((d / "summary.json").read_text())
    idle, st = s["profiles"]
    assert idle["pre_profile_state"]["current_state"] == "ACTIVE" and idle["pre_profile_state"]["action"] == "none"
    pps = st["pre_profile_state"]
    assert pps["current_state"] == "IDLE" and pps["action"] == "warmup" and pps["warmup"]["complete"] is True
    assert pps["warmup"]["label"] == "prewarm_steady" and pps["warmup"]["rows"] == 1
    rows = _rows(d)
    warm = [r for r in rows if r["profile"] == "prewarm_steady"]
    assert len(warm) == 1 and warm[0]["warmup"] == "1" and warm[0]["status"] == "ok"
    assert st["n"] == sum(1 for r in rows if r["profile"] == "steady" and r["status"] == "ok")  # not counted
    assert s["changes_breakdown"]["warmup_probe_writes_excluded"] == {"x2": 1}
    assert "warm-up ran first" in (d / "notes.md").read_text()


def test_live_results_equal_summarize_of_the_same_dir(harness: Any) -> None:
    """``sqllb-bench summarize`` re-derives exactly what the live run wrote: one code path for both."""
    from sqllb_bench.report import summarize_dir

    orch, _db, d = harness(delay_s=0.2, drain_timeout_s=30)
    assert orch.execute() == 0
    live = json.loads((d / "summary.json").read_text())
    notes = (d / "notes.md").read_text()
    again = summarize_dir(d, harness="unit")
    assert live.pop("derived")["via"] == "run" and again.pop("derived")["via"] == "summarize"
    assert again == live and (d / "notes.md").read_text() == notes
