"""Run protocol (contract §5) marker/cleanup logic, with the heavy sub-run stubbed out."""

from __future__ import annotations

from pathlib import Path

import pytest

from sqllb_bench import run as runmod
from sqllb_bench.config import ArchConfig
from sqllb_bench.creds import Resolver
from sqllb_bench.marker import MarkerExists, RunMarker
from sqllb_bench.run import RunOptions, RunOrchestrator


def _script(path: Path, log: Path, fail_on: str = "") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$SQLLB_ARCH $1" >> {log}\n' + (f'[ "$1" = "{fail_on}" ] && exit 7\n' if fail_on else "") + "exit 0\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _cfg(capture: str = "cdc") -> ArchConfig:
    return ArchConfig.model_validate(
        {"arch": "x2", "capture": capture, "target": {"kind": "postgres", "host": "localhost"}}
    )


@pytest.fixture
def state(tmp_path: Path) -> tuple[Path, Path]:
    log = tmp_path / "calls.log"
    for a in ("X2", "D2", "X3"):
        _script(tmp_path / "archs" / a / "control.sh", log)
    return tmp_path, log


def _orch(state: Path, cfg: ArchConfig, **kw: object) -> RunOrchestrator:
    opts = RunOptions(run_id="20261223T000000Z", agent_title="unit", **kw)  # type: ignore[arg-type]
    return RunOrchestrator(
        cfg, opts, state=state, resolver=Resolver(env_file=None, use_secrets_manager=False), echo=None
    )


def test_success_order_and_marker_removed(state: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    st, log = state
    seen: list[str] = []

    def fake_execute(self: runmod.SubRun) -> None:
        assert RunMarker(st).owned_by("20261223T000000Z")  # marker held during the sub-run
        seen.append(self.run_id)

    monkeypatch.setattr(runmod.SubRun, "execute", fake_execute)
    rc = _orch(st, _cfg()).execute()
    assert rc == 0
    calls = log.read_text().splitlines()
    assert set(calls[:2]) == {"D2 stop", "X3 stop"}  # every other registered arch stopped first
    assert calls[2] == "X2 start" and calls[-1] == "X2 stop" and len(calls) == 4
    assert seen == ["20261223T000000Z-pi5", "20261223T000000Z-pi1"]  # CDC: both polling intervals
    assert not RunMarker(st).path.exists()


def test_ct_runs_once_and_explicit_interval(state: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    st, _log = state
    seen: list[tuple[str, int | None]] = []
    monkeypatch.setattr(runmod.SubRun, "execute", lambda self: seen.append((self.run_id, self.pi)))
    assert _orch(st, _cfg("ct")).execute() == 0
    assert seen == [("20261223T000000Z", None)]
    seen.clear()
    o = _orch(st, _cfg(), pollinginterval=1)
    o.base_run_id = "r2"
    assert o.execute() == 0
    assert seen == [("r2-pi1", 1)]


def test_failure_writes_failed_md_and_cleans_up(state: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    st, log = state
    cleaned: list[str] = []

    def boom(self: runmod.SubRun) -> None:
        self.stage = "profile:steady"
        raise RuntimeError("source went away")

    orig_cleanup = runmod.SubRun.cleanup

    def spy_cleanup(self: runmod.SubRun) -> None:
        cleaned.append(self.run_id)
        orig_cleanup(self)

    monkeypatch.setattr(runmod.SubRun, "execute", boom)
    monkeypatch.setattr(runmod.SubRun, "cleanup", spy_cleanup)
    rc = _orch(st, _cfg()).execute()
    assert rc == 1
    d = st / "results" / "X2" / "20261223T000000Z-pi5"
    failed = (d / "FAILED.md").read_text()
    assert "source went away" in failed and "profile:steady" in failed
    assert (d / "summary.json").exists() and '"status": "failed"' in (d / "summary.json").read_text()
    assert cleaned == ["20261223T000000Z-pi5"]
    assert log.read_text().splitlines()[-1] == "X2 stop"  # own arch stopped even on failure
    assert not RunMarker(st).path.exists()


def test_refuses_when_marker_exists(state: tuple[Path, Path]) -> None:
    st, log = state
    RunMarker(st).acquire("D2", "someone-else", "other agent")
    with pytest.raises(MarkerExists):
        _orch(st, _cfg()).execute()
    assert not log.exists()  # nothing was stopped or started
    assert RunMarker(st).owned_by("someone-else")  # the other run's marker is untouched


def test_stop_other_failure_aborts_without_starting_own(tmp_path: Path) -> None:
    log = tmp_path / "calls.log"
    _script(tmp_path / "archs" / "X2" / "control.sh", log)
    _script(tmp_path / "archs" / "D2" / "control.sh", log, fail_on="stop")
    rc = _orch(tmp_path, _cfg()).execute()
    assert rc == 1
    assert log.read_text().splitlines() == ["D2 stop"]  # X2 never started, so never stopped
    assert (tmp_path / "results" / "X2" / "20261223T000000Z" / "FAILED.md").exists()
    assert not RunMarker(tmp_path).path.exists()


def test_own_stop_failure_on_cleanup_is_recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "calls.log"
    _script(tmp_path / "archs" / "X2" / "control.sh", log, fail_on="stop")

    def boom(self: runmod.SubRun) -> None:
        raise RuntimeError("x")

    monkeypatch.setattr(runmod.SubRun, "execute", boom)
    rc = _orch(tmp_path, _cfg(), pollinginterval=5).execute()
    assert rc == 1
    failed = (tmp_path / "results" / "X2" / "20261223T000000Z-pi5" / "FAILED.md").read_text()
    assert "control.sh stop" in failed
    assert not RunMarker(tmp_path).path.exists()
