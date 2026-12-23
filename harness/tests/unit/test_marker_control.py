from __future__ import annotations

import json
import os
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from sqllb_bench.config import ArchConfig, HookCommand
from sqllb_bench.control import ControlError, ControlTimeout, registered_archs, run_control
from sqllb_bench.creds import Resolver
from sqllb_bench.marker import MarkerExists, RunMarker, SharedSourceBusy, acquire_exclusive, find_windows
from sqllb_bench.run import RunOptions, RunOrchestrator


def test_marker_acquire_refuse_release(tmp_path: Path) -> None:
    m = RunMarker(tmp_path)
    data = m.acquire("X2", "run-1", "agent title")
    on_disk = json.loads(m.path.read_text())
    assert on_disk["arch"] == "X2" and on_disk["run_id"] == "run-1" and on_disk["agent_title"] == "agent title"
    assert on_disk["start_utc"] == data["start_utc"]
    with pytest.raises(MarkerExists):
        RunMarker(tmp_path).acquire("D2", "run-2", "other")
    assert not m.release("run-2")  # not the owner
    assert m.path.exists()
    assert m.release("run-1")
    assert not m.path.exists()
    assert not m.release("run-1")  # already gone


def _script(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/usr/bin/env bash\nset -e\n" + body, encoding="utf-8")
    path.chmod(0o755)
    return path


def test_registered_archs_and_run_control(tmp_path: Path) -> None:
    log = tmp_path / "calls.log"
    _script(tmp_path / "archs" / "X2" / "control.sh", f'echo "$SQLLB_ARCH $1 $SQLLB_RUN_ID" >> {log}\n')
    _script(tmp_path / "archs" / "D2" / "control.sh", f'echo "$SQLLB_ARCH $1" >> {log}; [ "$1" != fail ]\n')
    (tmp_path / "archs" / "EMPTY").mkdir()
    archs = registered_archs(tmp_path)
    assert sorted(archs) == ["D2", "X2"]
    r = run_control(archs["X2"], ["stop"], arch="X2", timeout_s=10, env={"SQLLB_RUN_ID": "r1"})
    assert r.returncode == 0
    assert log.read_text().splitlines() == ["X2 stop r1"]
    with pytest.raises(ControlError):
        run_control(archs["D2"], ["fail"], arch="D2", timeout_s=10)
    res = run_control(archs["D2"], ["fail"], arch="D2", timeout_s=10, check=False)
    assert res.returncode != 0
    with pytest.raises(ControlError):
        run_control(tmp_path / "nope.sh", ["start"], arch="NOPE", timeout_s=5)


# ------------------------------------------------------------------- shared-source windows (*_WINDOW) ---


class _Clock:
    """Fake monotonic clock + sleep: sleeping advances time and runs a callback (e.g. remove a window file)."""

    def __init__(self, on_sleep: Callable[[int], None] | None = None) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []
        self.on_sleep = on_sleep

    def clock(self) -> float:
        return self.now

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.now += s
        if self.on_sleep:
            self.on_sleep(len(self.sleeps))


def test_find_windows_reports_contents(tmp_path: Path) -> None:
    (tmp_path / "X3_PROOF_WINDOW").write_text("owner=x3 started_utc=2026-12-23T10:00:00Z\n")
    (tmp_path / "D4_SMOKE_WINDOW").write_text("")
    (tmp_path / "RUN_IN_PROGRESS").write_text("{}")
    (tmp_path / "WINDOW_NOTES").write_text("not a window")
    wins = find_windows(tmp_path)
    assert [w["name"] for w in wins] == ["D4_SMOKE_WINDOW", "X3_PROOF_WINDOW"]
    assert wins[1]["content"] == "owner=x3 started_utc=2026-12-23T10:00:00Z" and wins[1]["mtime_utc"].endswith("Z")


def test_waits_for_windows_then_acquires(tmp_path: Path) -> None:
    w = tmp_path / "X3_PROOF_WINDOW"
    w.write_text("x3 proof run")
    logs: list[str] = []
    marker = RunMarker(tmp_path)

    def on_sleep(n: int) -> None:
        assert not marker.path.exists()  # never holds RUN_IN_PROGRESS while waiting
        if n == 2:
            w.unlink()

    c = _Clock(on_sleep)
    data, rec = acquire_exclusive(
        marker, "X2", "r1", "t", wait_s=2700, poll_s=30, log=logs.append, sleep=c.sleep, clock=c.clock
    )
    assert marker.owned_by("r1") and data["run_id"] == "r1"
    assert c.sleeps == [30, 30] and rec["waited_s"] == 60 and rec["checks"] == 3
    assert [x["name"] for x in rec["windows_seen"]] == ["X3_PROOF_WINDOW"]
    assert rec["windows_seen"][0]["content"] == "x3 proof run"
    assert any("X3_PROOF_WINDOW" in line and "x3 proof run" in line for line in logs)  # contents reported once
    assert sum("x3 proof run" in line for line in logs) == 1


def test_refuses_when_window_outlasts_the_bound(tmp_path: Path) -> None:
    (tmp_path / "D4_SMOKE_WINDOW").write_text("started_utc=2026-12-23T10:54:35Z head=abc")
    c = _Clock()
    with pytest.raises(SharedSourceBusy, match=r"D4_SMOKE_WINDOW: started_utc=2026-12-23T10:54:35Z head=abc"):
        acquire_exclusive(
            RunMarker(tmp_path), "X2", "r1", "t", wait_s=90, poll_s=30, log=lambda _: None, sleep=c.sleep, clock=c.clock
        )
    assert c.sleeps == [30, 30, 30]
    assert not (tmp_path / "RUN_IN_PROGRESS").exists()


def test_window_appearing_right_after_acquire_releases_and_waits(tmp_path: Path) -> None:
    w = tmp_path / "X3_PROOF_WINDOW"
    created: list[bool] = []

    class RacyMarker(RunMarker):
        def acquire(self, arch: str, run_id: str, agent_title: str) -> dict[str, Any]:
            data = super().acquire(arch, run_id, agent_title)
            if not created:  # another build creates its window just as we take the marker
                created.append(True)
                w.write_text("x3 raced us")
            return data

    marker = RacyMarker(tmp_path)

    def on_sleep(n: int) -> None:
        assert not marker.path.exists()  # released while waiting
        w.unlink()

    c = _Clock(on_sleep)
    logs: list[str] = []
    _, rec = acquire_exclusive(
        marker, "X2", "r1", "t", wait_s=600, poll_s=30, log=logs.append, sleep=c.sleep, clock=c.clock
    )
    assert marker.owned_by("r1")
    assert rec["released_and_retried"] == 1 and c.sleeps == [30]
    assert any("appeared right after RUN_IN_PROGRESS was created" in line for line in logs)


def test_marker_held_by_another_run_refuses_without_waiting(tmp_path: Path) -> None:
    RunMarker(tmp_path).acquire("D2", "other", "other agent")
    (tmp_path / "X3_PROOF_WINDOW").write_text("x")
    c = _Clock()
    with pytest.raises(MarkerExists) as ei:
        acquire_exclusive(RunMarker(tmp_path), "X2", "r1", "t", sleep=c.sleep, clock=c.clock, log=lambda _: None)
    assert not isinstance(ei.value, SharedSourceBusy) and c.sleeps == []
    assert RunMarker(tmp_path).owned_by("other")


# ------------------------------------------------------------------- control: process-group kill ---


def _gone(pid: int, within_s: float = 5) -> bool:
    end = time.monotonic() + within_s
    while time.monotonic() < end:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


def _spawner(tmp_path: Path, ignore_term: bool) -> tuple[Path, Path, Path]:
    """control.sh that starts a grandchild (sleep) and waits; with ignore_term both ignore SIGTERM."""
    leader, child = tmp_path / "leader.pid", tmp_path / "child.pid"
    script = _script(
        tmp_path / "archs" / "X3" / "control.sh",
        ("trap '' TERM\n" if ignore_term else "")
        + f"echo $$ > {leader}\nsleep 300 &\necho $! > {child}\necho started\nwait\n",
    )
    return script, leader, child


@pytest.mark.parametrize("ignore_term", [False, True])
def test_timeout_stops_the_whole_process_group(tmp_path: Path, ignore_term: bool) -> None:
    script, leader, child = _spawner(tmp_path, ignore_term)
    logs: list[str] = []
    t0 = time.monotonic()
    with pytest.raises(ControlTimeout) as ei:
        run_control(script, ["stop"], arch="X3", timeout_s=1, log=logs.append, kill_grace_s=0.5)
    pids = [int(leader.read_text()), int(child.read_text())]
    assert all(_gone(p) for p in pids), pids  # the grandchild is not orphaned
    assert time.monotonic() - t0 < 10
    assert "control X3 stop timed out after 1s" in str(ei.value) and "started" in ei.value.output
    want = "sent SIGKILL" if ignore_term else "every process exited"
    assert want in ei.value.killed and len(logs) == 1 and want in logs[0]  # recorded in the run log
    assert isinstance(ei.value, ControlError)  # teardown's `except ControlError` still records it


def test_interrupt_also_stops_the_process_group(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    script, _, child = _spawner(tmp_path, ignore_term=False)
    real = subprocess.Popen.communicate
    calls: list[int] = []

    def communicate(self: subprocess.Popen[str], *a: Any, **kw: Any) -> Any:
        calls.append(1)
        if len(calls) == 1:
            end = time.monotonic() + 5
            while not child.exists() and time.monotonic() < end:
                time.sleep(0.05)
            raise KeyboardInterrupt  # Ctrl-C reaches only the harness: the child is in its own session
        return real(self, *a, **kw)

    monkeypatch.setattr(subprocess.Popen, "communicate", communicate)
    logs: list[str] = []
    with pytest.raises(KeyboardInterrupt):
        run_control(script, ["stop"], arch="X3", timeout_s=60, log=logs.append, kill_grace_s=0.5)
    assert _gone(int(child.read_text()))
    assert logs and "interrupted" in logs[0]


def test_exec_hook_timeout_stops_its_process_group(tmp_path: Path) -> None:
    child = tmp_path / "child.pid"
    _script(tmp_path / "archs" / "X2" / "control.sh", "exit 0\n")
    _script(tmp_path / "archs" / "X2" / "hook.sh", f"sleep 300 &\necho $! > {child}\nwait\n")
    cfg = ArchConfig.model_validate({"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}})
    orch = RunOrchestrator(
        cfg,
        RunOptions(run_id="r"),
        state=tmp_path,
        resolver=Resolver(env_file=None, use_secrets_manager=False),
        echo=None,
    )
    logs: list[str] = []
    hook = HookCommand.model_validate({"exec": ["hook.sh"], "timeout_s": 1})
    with pytest.raises(ControlTimeout, match=r"hook X2 exec hook\.sh timed out"):
        orch.run_hook(cfg, hook, {}, logs.append)
    assert _gone(int(child.read_text())) and "SIGTERM" in logs[0]
