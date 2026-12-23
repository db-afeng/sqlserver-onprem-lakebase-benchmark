from __future__ import annotations

import json
from pathlib import Path

import pytest

from sqllb_bench.control import ControlError, registered_archs, run_control
from sqllb_bench.marker import MarkerExists, RunMarker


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
