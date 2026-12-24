"""Run protocol (contract §5) marker/cleanup logic, with the heavy sub-run stubbed out."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from sqllb_bench import run as runmod
from sqllb_bench.config import ArchConfig
from sqllb_bench.creds import Resolver
from sqllb_bench.marker import MarkerExists, RunMarker, SharedSourceBusy
from sqllb_bench.run import RunOptions, RunOrchestrator


def _script(path: Path, log: Path, fail_on: str = "") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$SQLLB_ARCH $1" >> {log}\n' + (f'[ "$1" = "{fail_on}" ] && exit 7\n' if fail_on else "") + "exit 0\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _cfg(capture: str = "cdc", **extra: object) -> ArchConfig:
    return ArchConfig.model_validate(
        {"arch": "x2", "capture": capture, "target": {"kind": "postgres", "host": "localhost"}, **extra}
    )


@pytest.fixture(autouse=True)
def _cloudflare_ok(tmp_path: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(tmp_path)  # a passing <state>/tools/cloudflare/status.sh (test_cloudflare_preflight.py)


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
    monkeypatch.setattr(runmod.SubRun, "execute", lambda self: seen.append((self.run_id, self.vspec.pollinginterval_s)))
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
    # whatever was collected is derived right away (as `sqllb-bench summarize` would), with a notes.md
    s = json.loads((d / "summary.json").read_text())
    assert s["derived"]["via"] == "run (after failure)" and (d / "notes.md").exists()
    assert log.read_text().splitlines()[-1] == "X2 stop"  # own arch stopped even on failure
    assert not RunMarker(st).path.exists()


def test_refuses_when_marker_exists(state: tuple[Path, Path]) -> None:
    st, log = state
    RunMarker(st).acquire("D2", "someone-else", "other agent")
    with pytest.raises(MarkerExists):
        _orch(st, _cfg()).execute()
    assert not log.exists()  # nothing was stopped or started
    assert RunMarker(st).owned_by("someone-else")  # the other run's marker is untouched


def test_refuses_when_a_window_outlasts_the_wait(state: tuple[Path, Path]) -> None:
    st, log = state
    (st / "X3_PROOF_WINDOW").write_text("x3 proof in progress")
    with pytest.raises(SharedSourceBusy, match="X3_PROOF_WINDOW: x3 proof in progress"):
        _orch(st, _cfg(), window_wait_s=0.2, window_poll_s=0.05).execute()
    assert not log.exists()  # no control.sh was run
    assert not RunMarker(st).path.exists()
    run_log = (st / "logs" / "run-X2-20261223T000000Z.log").read_text()
    assert "shared source in use" in run_log and "x3 proof in progress" in run_log  # contents reported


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


def _member(arch: str, **extra: object) -> ArchConfig:
    return ArchConfig.model_validate(
        {
            "arch": arch,
            "capture": "cdc",
            "target": {"kind": "postgres", "host": "localhost"},
            "group": {"name": "G1", "members": ["d3", "d4", "x1"], "shared": ["CAPTURE-MSK"]},
            **extra,
        }
    )


def test_group_run_keeps_members_and_shared_component(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "calls.log"
    for a in ("D3", "D4", "X1", "CAPTURE-MSK", "X2", "D2"):
        _script(tmp_path / "archs" / a / "control.sh", log)
    seen: list[tuple[str, list[str]]] = []
    monkeypatch.setattr(
        runmod.SubRun, "execute", lambda self: seen.append((self.run_id, [m.arch for m in self.members]))
    )
    cfgs = [_member("d3"), _member("d4"), _member("x1")]
    o = RunOrchestrator(
        cfgs,
        RunOptions(run_id="g", agent_title="unit"),
        state=tmp_path,
        resolver=Resolver(env_file=None, use_secrets_manager=False),
        echo=None,
    )
    assert o.label == "G1" and o.execute() == 0
    calls = log.read_text().splitlines()
    assert set(calls[:2]) == {"D2 stop", "X2 stop"}  # non-members stopped, CAPTURE-MSK is not
    assert calls[2:6] == ["CAPTURE-MSK start", "D3 start", "D4 start", "X1 start"]
    assert calls[6:] == ["X1 stop", "D4 stop", "D3 stop", "CAPTURE-MSK stop"]
    assert seen == [("g-pi5", ["d3", "d4", "x1"]), ("g-pi1", ["d3", "d4", "x1"])]  # all members together
    assert (
        json.loads((tmp_path / "RUN_IN_PROGRESS").read_text() if (tmp_path / "RUN_IN_PROGRESS").exists() else "{}")
        == {}
    )


def test_group_validation_errors() -> None:
    from sqllb_bench.config import validate_group

    with pytest.raises(ValueError, match="needs all members"):
        validate_group([_member("d3"), _member("d4")])
    assert validate_group([_member("d3"), _member("d4")], allow_partial=True) is not None
    with pytest.raises(ValueError, match="same variants"):
        validate_group([_member("d3"), _member("d4", variants={"pi5": {"pollinginterval_s": 5}}), _member("x1")])
    with pytest.raises(ValueError, match="do not declare a group"):
        validate_group([_cfg(), _cfg().model_copy(update={"arch": "x3"})])
    with pytest.raises(ValueError, match="do not include"):
        ArchConfig.model_validate(
            {
                "arch": "x2",
                "capture": "cdc",
                "target": {"kind": "postgres", "host": "h"},
                "group": {"name": "G1", "members": ["d3", "x1"]},
            }
        )


def test_hooks_order_and_post_run_on_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "calls.log"
    _script(tmp_path / "archs" / "X3" / "control.sh", log)
    (tmp_path / "archs" / "X3" / "check.sh").write_text(f'#!/usr/bin/env bash\necho "check $X3_VARIANT" >> {log}\n')
    (tmp_path / "archs" / "X3" / "check.sh").chmod(0o755)
    cfg = ArchConfig.model_validate(
        {
            "arch": "x3",
            "capture": "cdc",
            "capture_agent": "log_reader_agent",
            "target": {"kind": "postgres", "host": "localhost"},
            "variants": {
                "x3-lowlat": {"env": {"X3_VARIANT": "lowlat"}},
                "x3-batch": {"env": {"X3_VARIANT": "batch"}, "commands": [["stop"], ["prepare"], ["start"]]},
            },
            "pre_run": [["prepare"]],
            "post_run": [{"exec": ["check.sh"]}],
        }
    )

    def boom(self: runmod.SubRun) -> None:
        for m in self.members:
            for h in m.cfg.resolved_variants()[self.variant].commands:
                self.o.run_hook(m.cfg, h, m.env, m.log)
        if self.variant == "x3-batch":
            raise RuntimeError("variant 2 failed")

    monkeypatch.setattr(runmod.SubRun, "execute", boom)
    o = RunOrchestrator(
        cfg,
        RunOptions(run_id="h", agent_title="unit"),
        state=tmp_path,
        resolver=Resolver(env_file=None, use_secrets_manager=False),
        echo=None,
    )
    assert o.execute() == 1
    assert log.read_text().splitlines() == [
        "X3 prepare",
        "X3 start",  # pre_run, then start (first variant env)
        "X3 stop",
        "X3 prepare",
        "X3 start",  # x3-batch variant commands
        "X3 stop",  # teardown stop
        "check batch",  # post_run runs even though the run failed (last variant env)
    ]
    assert (tmp_path / "results" / "X3" / "h-x3-batch" / "FAILED.md").exists()
    assert not RunMarker(tmp_path).path.exists()


def test_variant_selection_and_profile7_placement() -> None:
    from sqllb_bench.config import PROFILE_ORDER, plan_profiles
    from sqllb_bench.run import select_variants

    declared = _cfg().resolved_variants()
    assert list(declared) == ["pi5", "pi1"]
    assert select_variants(declared, None, None) == ["pi5", "pi1"]
    assert select_variants(declared, None, 1) == ["pi1"]
    assert select_variants(declared, ["pi1", "pi5"], None) == ["pi5", "pi1"]  # declared order wins
    with pytest.raises(ValueError):
        select_variants(declared, ["fast"], None)
    with pytest.raises(ValueError):
        select_variants(_cfg("ct").resolved_variants(), None, 5)
    allp = list(PROFILE_ORDER)
    first, why = plan_profiles(allp, "pi5", ["pi5", "pi1"])
    assert "schema_change" not in first and "last variant (pi1)" in (why or "")
    last, why2 = plan_profiles(allp, "pi1", ["pi5", "pi1"])
    assert last[-1] == "schema_change" and last[-2] == "coldstart" and why2 is None
    assert plan_profiles(["idle"], "pi5", ["pi5", "pi1"]) == (["idle"], None)


# ------------------------------------------------------------------------------------------ SSO session guard ---


def test_run_estimate_for_g1_defaults_and_overrides() -> None:
    from sqllb_bench.config import PROFILE_ORDER
    from sqllb_bench.estimate import estimate_run

    allp = list(PROFILE_ORDER)
    est = estimate_run(_member("d3"), components=4, variants=["pi5", "pi1"], declared=["pi5", "pi1"], profiles=allp)
    v = est.breakdown["variants"]
    assert "schema_change" not in v["pi5"]["profiles_s"] and "schema_change" in v["pi1"]["profiles_s"]
    # 4 starts x 600 + pi5 9630 + pi1 10350 + teardown 900 (profile + 240 s overhead each)
    assert est.breakdown["start_s"] == 2400 and v["pi5"]["total_s"] == 9630 and v["pi1"]["total_s"] == 10350
    assert est.total_s == 23280 and est.hours == 6.47
    over = _member("d3", run_estimate={"profiles_s": {"coldstart": 600}, "start_s": 0})
    est2 = estimate_run(over, components=4, variants=["pi1"], declared=["pi5", "pi1"], profiles=["coldstart"])
    assert est2.breakdown["variants"]["pi1"]["profiles_s"] == {"coldstart": 840.0} and est2.breakdown["start_s"] == 0


def test_session_end_parsing_and_margin() -> None:
    from datetime import UTC, datetime, timedelta

    from sqllb_bench.estimate import Estimate, SessionGuardRefused, check_session, parse_session_end

    want = datetime(2026, 12, 24, 16, 0, tzinfo=UTC)
    for text in ("2026-12-24T16:00Z", "2026-12-24 16:00:00", "2026-12-25T03:00:00+11:00"):
        assert parse_session_end(text) == want, text
    with pytest.raises(ValueError, match="ISO-8601"):
        parse_session_end("tomorrow")
    now = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    est = Estimate(total_s=3600)
    with pytest.raises(SessionGuardRefused, match="leaves 29 min, and at least 30 min"):
        check_session(est, now + timedelta(minutes=89), margin_s=1800, now=now, source="--aws-session-ends")
    ok = check_session(est, now + timedelta(minutes=91), margin_s=1800, now=now, source="--aws-session-ends")
    assert ok["verdict"] == "ok" and ok["spare_s"] == 1860
    un = check_session(est, None, margin_s=1800, now=now)
    assert un["verdict"] == "unchecked" and "1-hour access token" in un["warning"]


def test_session_guard_refuses_before_anything_is_touched(state: tuple[Path, Path]) -> None:
    from datetime import UTC, datetime, timedelta

    from sqllb_bench.estimate import SessionGuardRefused

    st, log = state
    o = _orch(st, _cfg(), aws_session_ends=datetime.now(UTC) + timedelta(hours=2), aws_session_source="flag")
    with pytest.raises(SessionGuardRefused, match="AWS SSO session ends"):
        o.execute()
    assert not log.exists()  # no control.sh stop/start
    assert not RunMarker(st).path.exists()
    assert not (st / "tools" / "cloudflare" / "calls").exists()  # refused before the Cloudflare preflight


def test_session_guard_ok_or_warning(state: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime, timedelta

    st, _log = state
    monkeypatch.setattr(runmod.SubRun, "execute", lambda self: None)
    o = _orch(st, _cfg(), aws_session_ends=datetime.now(UTC) + timedelta(hours=12), aws_session_source="flag")
    assert o.execute() == 0 and o.aws_session["verdict"] == "ok"
    o2 = _orch(st, _cfg())
    o2.base_run_id = "r2"
    o2.log.path = st / "logs" / "r2.log"
    assert o2.execute() == 0 and o2.aws_session["verdict"] == "unchecked"
    text = (st / "logs" / "r2.log").read_text()
    assert "WARNING: estimated run duration" in text and "SQLLB_AWS_SESSION_ENDS" in text


def test_cli_run_refuses_on_the_session_end_flag_or_env(tmp_path: Path) -> None:
    import yaml
    from click.testing import CliRunner

    from sqllb_bench.cli import main

    log = tmp_path / "calls.log"
    _script(tmp_path / "archs" / "X2" / "control.sh", log)
    cfg_p = tmp_path / "archs" / "X2" / "harness.yaml"
    cfg_p.write_text(yaml.safe_dump({"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}}))
    base = ["run", "--config", str(cfg_p), "--state-dir", str(tmp_path), "--env-file", str(tmp_path / "none.env")]
    r = CliRunner().invoke(main, [*base, "--aws-session-ends", "2026-01-01T00:00Z"])
    assert r.exit_code == 2 and "refusing to start" in r.output and "(--aws-session-ends)" in r.output
    r = CliRunner().invoke(main, base, env={"SQLLB_AWS_SESSION_ENDS": "2026-01-01T00:00Z"})
    assert r.exit_code == 2 and "(env SQLLB_AWS_SESSION_ENDS)" in r.output
    r = CliRunner().invoke(main, [*base, "--aws-session-ends", "soon"])
    assert r.exit_code == 2 and "ISO-8601" in r.output
    assert not log.exists() and not RunMarker(tmp_path).path.exists()
