"""Cloudflare Free-plan preflight in ``sqllb-bench run`` (``<state>/tools/cloudflare/status.sh plan --json``).

The real script is on the Cloudflare plan-check branch; these tests use a fake with the same interface
(``conftest.fake_cloudflare``), and one with the foundation ``status.sh``'s argument handling (no ``plan``). Only an
explicit ``ok: false`` or a timeout refuses; anything unusable is a warning + caveat and the run goes ahead. The
sub-run is stubbed: it only writes summary.json and notes.md, the way a finished variant does.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from sqllb_bench import run as runmod
from sqllb_bench.cli import main
from sqllb_bench.cloudflare import SKIP_CAVEAT, CloudflarePlanRefused, provenance_caveat, run_plan_check
from sqllb_bench.config import ArchConfig
from sqllb_bench.creds import Resolver
from sqllb_bench.marker import RunMarker
from sqllb_bench.run import RunOptions, RunOrchestrator

from .conftest import PASS_REPORT

VIOLATION = {
    "ok": False,
    "measured_utc": "2026-12-23T12:00:00Z",
    "billing": "paid",
    "checks": [
        {"name": "plan", "ok": False, "expected": "free", "actual": "pro", "detail": "zone example.com"},
        {"name": "workers_paid", "ok": True, "expected": False, "actual": False, "detail": ""},
    ],
}


@pytest.fixture
def st(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    log = tmp_path / "control.log"
    for a in ("X2", "D2"):
        p = tmp_path / "archs" / a / "control.sh"
        p.parent.mkdir(parents=True)
        p.write_text(f'#!/usr/bin/env bash\necho "$SQLLB_ARCH $1" >> {log}\n', encoding="utf-8")
        p.chmod(0o755)
    monkeypatch.setattr(runmod, "host_info", lambda: {})

    def finished_variant(self: runmod.SubRun) -> None:
        for m in self.members:
            self.write_partial_member(m, status="complete")
            (m.dir / "notes.md").write_text(f"# Notes: {m.cfg.arch_upper} run {self.run_id}\n", encoding="utf-8")

    monkeypatch.setattr(runmod.SubRun, "execute", finished_variant)
    return tmp_path


def _cfg(**extra: Any) -> ArchConfig:
    return ArchConfig.model_validate(
        {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "localhost"}, **extra}
    )


def _orch(st: Path, cfg: ArchConfig | None = None, **opts: Any) -> RunOrchestrator:
    return RunOrchestrator(
        cfg or _cfg(),
        RunOptions(run_id="r", agent_title="unit", **opts),
        state=st,
        resolver=Resolver(env_file=None, use_secrets_manager=False),
        echo=None,
    )


def _summary(d: Path) -> dict[str, Any]:
    return json.loads((d / "summary.json").read_text())


def _calls(script: Path) -> list[str]:
    p = script.parent / "calls"
    return p.read_text().splitlines() if p.exists() else []


def _nothing_started(st: Path) -> None:
    assert not (st / "control.log").exists()  # no control.sh ran (not even "stop" for other archs)
    assert not RunMarker(st).path.exists()
    assert not (st / "results").exists()


# --------------------------------------------------------------------------------------------- the run ---


def test_pass_archives_plan_in_every_result_dir_and_records_billing(st: Path, fake_cloudflare: Any) -> None:
    held = 'if [ -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ]; then echo held; else echo free; fi >> "$dir/marker"\n'
    script = fake_cloudflare(st, prelude=held)
    assert _orch(st).execute() == 0
    assert _calls(script) == ["plan --json run=r", "plan --json run=r"]  # start + end, exact argv
    assert (script.parent / "marker").read_text().split() == ["free", "held"]  # start ran before RUN_IN_PROGRESS
    for variant in ("pi5", "pi1"):  # one result dir per variant: each gets both archives
        d = st / "results" / "X2" / f"r-{variant}"
        assert json.loads((d / "cloudflare_plan.json").read_text()) == PASS_REPORT  # stdout only, no stderr
        assert json.loads((d / "cloudflare_plan_end.json").read_text()) == PASS_REPORT
        s = _summary(d)
        cf = s["preflight"]["cloudflare"]
        assert cf["checked"] is True and cf["ok"] is True and cf["rc"] == 0 and cf["verdict"] == "pass"
        assert cf["warning"] is None and cf["tool"] == {"manifest": False}  # the fake has no MANIFEST
        assert cf["billing"] == "free" and cf["measured_utc"] == PASS_REPORT["measured_utc"]
        assert cf["archive"] == "cloudflare_plan.json" and cf["failing_checks"] == []
        assert s["cloudflare_end"]["ok"] is True and s["cloudflare_end"]["archive"] == "cloudflare_plan_end.json"
        assert s["caveats"] == []
    assert "cloudflare plan check (start): rc=0 billing=free checks=2" in (st / "logs" / "run-X2-r.log").read_text()
    assert not RunMarker(st).path.exists()


def test_violation_refuses_with_the_failing_checks(st: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(st, VIOLATION, 1)
    with pytest.raises(CloudflarePlanRefused) as ei:
        _orch(st).execute()
    msg = str(ei.value)
    assert "reported ok: false (exit 1)" in msg and "plan: expected 'free', actual 'pro' (zone example.com)" in msg
    assert "workers_paid" not in msg  # only the failing checks
    _nothing_started(st)
    assert '"actual": "pro"' in (st / "logs" / "run-X2-r.log").read_text()  # full JSON kept in the run log


def test_missing_script_warns_and_proceeds(st: Path) -> None:
    assert _orch(st, _cfg(variants={"default": {}})).execute() == 0
    d = st / "results" / "X2" / "r"
    s = _summary(d)
    cf = s["preflight"]["cloudflare"]
    assert cf["verdict"] == "unverified" and cf["checked"] is False and cf["ok"] is False and cf["rc"] is None
    assert "script not found" in cf["warning"] and "install-tools.sh" in cf["warning"]
    assert len(s["caveats"]) == 1 and "could not verify the plan at the start" in s["caveats"][0]  # once, not twice
    assert s["cloudflare_end"]["verdict"] == "unverified"
    arch = json.loads((d / "cloudflare_plan.json").read_text())
    assert arch["ok"] is None and arch["missing"] is True and arch["harness_verdict"] == "unverified"
    run_log = (st / "logs" / "run-X2-r.log").read_text()
    assert "WARNING: Cloudflare Free-plan preflight could not verify the plan" in run_log
    assert (st / "control.log").exists() and not RunMarker(st).path.exists()  # the run went ahead and finished


# The foundation status.sh (feat/foundation-network): no `plan` subcommand, usage on stderr, exit 1.
FOUNDATION_STATUS = """#!/usr/bin/env bash
case "${1:-all}" in
  connectors) echo "connectors" ;;
  --json) echo '{"tunnel": "healthy"}' ;;
  all) echo "all" ;;
  *) echo "usage: status.sh [connectors|--json]" >&2; exit 1 ;;
esac
"""


def test_status_without_plan_support_warns_and_proceeds(st: Path) -> None:
    script = st / "tools" / "cloudflare" / "status.sh"
    script.parent.mkdir(parents=True)
    script.write_text(FOUNDATION_STATUS)
    script.chmod(0o755)
    assert _orch(st, _cfg(variants={"default": {}})).execute() == 0
    s = _summary(st / "results" / "X2" / "r")
    cf = s["preflight"]["cloudflare"]
    assert cf["verdict"] == "unverified" and cf["rc"] == 1
    assert "does not support `plan --json`" in cf["warning"] and "usage: status.sh [connectors|--json]" in cf["warning"]
    assert len(s["caveats"]) == 1 and "went ahead without that check" in s["caveats"][0]


@pytest.mark.parametrize("installed", [False, True], ids=["missing", "installed-and-failing"])
def test_skip_flag_records_a_caveat_and_never_runs_the_check(st: Path, fake_cloudflare: Any, installed: bool) -> None:
    script = fake_cloudflare(st, VIOLATION, 1) if installed else st / "tools" / "cloudflare" / "status.sh"
    assert _orch(st, _cfg(caveats=["config caveat"]), skip_cloudflare_check=True).execute() == 0
    assert _calls(script) == []  # skipped means not run, at the start or at the end
    d = st / "results" / "X2" / "r-pi5"
    s = _summary(d)
    assert s["caveats"] == ["config caveat", SKIP_CAVEAT]
    assert s["preflight"]["cloudflare"] == {
        "checked": False,
        "skipped": "--skip-cloudflare-check",
        "billing": None,
        "script": str(script),
    }
    assert "cloudflare_end" not in s
    assert not (d / "cloudflare_plan.json").exists() and not (d / "cloudflare_plan_end.json").exists()


def test_billing_unknown_passes_with_a_caveat(st: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(st, {**PASS_REPORT, "billing": "unknown"}, 0)
    assert _orch(st, _cfg(caveats=["config caveat"])).execute() == 0
    s = _summary(st / "results" / "X2" / "r-pi1")
    assert s["preflight"]["cloudflare"]["billing"] == "unknown" and s["preflight"]["cloudflare"]["ok"] is True
    assert s["caveats"][0] == "config caveat" and len(s["caveats"]) == 2  # unknown at the end too: no 2nd caveat
    assert "billing status was 'unknown'" in s["caveats"][1] and "not verified" in s["caveats"][1]


def test_end_of_run_unverified_is_a_caveat(st: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(st, PASS_REPORT, 0, end=("", 1))
    assert _orch(st, _cfg(variants={"default": {}})).execute() == 0
    s = _summary(st / "results" / "X2" / "r")
    assert s["preflight"]["cloudflare"]["verdict"] == "pass" and s["cloudflare_end"]["verdict"] == "unverified"
    assert len(s["caveats"]) == 1 and "end of the run could not verify the plan" in s["caveats"][0]


def test_end_of_run_failure_is_recorded_not_fatal(st: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(st, PASS_REPORT, 0, end=(VIOLATION, 1))
    assert _orch(st, _cfg(variants={"default": {}})).execute() == 0  # non-fatal
    d = st / "results" / "X2" / "r"  # single variant: results/<ARCH>/<run_id>/
    assert json.loads((d / "cloudflare_plan.json").read_text()) == PASS_REPORT
    assert json.loads((d / "cloudflare_plan_end.json").read_text()) == VIOLATION
    s = _summary(d)
    assert s["preflight"]["cloudflare"]["ok"] is True
    end = s["cloudflare_end"]
    assert end["ok"] is False and end["rc"] == 1 and end["billing"] == "paid"
    assert end["failing_checks"] == ["plan: expected 'free', actual 'pro' (zone example.com)"]
    assert len(s["caveats"]) == 1 and "end of the run failed (not fatal)" in s["caveats"][0]
    assert "end of the run failed" in (d / "notes.md").read_text()
    assert not (d / "FAILED.md").exists()
    assert not RunMarker(st).path.exists()


def test_failed_run_still_gets_both_archives(st: Path, fake_cloudflare: Any) -> None:
    fake_cloudflare(st)
    (st / "archs" / "X2" / "control.sh").write_text('#!/usr/bin/env bash\n[ "$1" = start ] && exit 3\nexit 0\n')
    assert _orch(st).execute() == 1  # control.sh start failed before any sub-run
    d = st / "results" / "X2" / "r"  # FAILED.md's directory
    assert (d / "FAILED.md").exists()
    assert json.loads((d / "cloudflare_plan.json").read_text()) == PASS_REPORT
    assert json.loads((d / "cloudflare_plan_end.json").read_text()) == PASS_REPORT


def _gone(pid: int) -> bool:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


def test_timeout_stops_the_process_group_and_refuses(st: Path, fake_cloudflare: Any) -> None:
    script = fake_cloudflare(st, prelude='sleep 300 &\necho $! > "$dir/child.pid"\nwait\n')
    with pytest.raises(CloudflarePlanRefused, match=r"timed out after 1s; sent SIGTERM to process group"):
        _orch(st, _cfg(cloudflare={"timeout_s": 1})).execute()
    assert _gone(int((script.parent / "child.pid").read_text()))  # the grandchild was stopped too
    _nothing_started(st)


# ------------------------------------------------------------------------------------ check + config ---


def test_script_path_is_configurable_and_output_is_judged(tmp_path: Path, fake_cloudflare: Any) -> None:
    assert _cfg().cloudflare_script(tmp_path) == tmp_path / "tools" / "cloudflare" / "status.sh"
    custom = tmp_path / "elsewhere" / "cf.sh"
    cfg = _cfg(cloudflare={"script": str(custom), "timeout_s": 30})
    assert cfg.cloudflare_script(tmp_path) == custom and cfg.cloudflare.timeout_s == 30
    with pytest.raises(ValueError):
        _cfg(cloudflare={"timeout_s": 0})
    with pytest.raises(ValueError):
        _cfg(cloudflare={"scirpt": "typo"})  # unknown keys are errors, as everywhere in harness.yaml
    from sqllb_bench.validate import schema_reference

    assert "### `cloudflare`\n" in schema_reference()  # in <state>/tools/harness-config-schema.md too

    # only an explicit ok: false refuses, whatever the exit code
    fake_cloudflare(tmp_path, {**PASS_REPORT, "ok": False}, 0, path=custom)
    chk = run_plan_check(custom, timeout_s=30, when="start")
    assert chk.refused and "reported ok: false (exit 0)" in (chk.error or "")

    # anything else that is not a pass is unverified: a warning, never a refusal
    for out, rc, needle in (
        ("not json", 0, "printed no JSON object (exit 0): 'not json'"),
        ("", 1, "printed no JSON object (exit 1): 'fake status.sh: call"),  # stderr is the reason
        ({**PASS_REPORT, "ok": "yes"}, 0, "without a boolean ok (exit 0)"),
        (PASS_REPORT, 1, "reported ok: true but exited 1 (inconsistent)"),
    ):
        fake_cloudflare(tmp_path, out, rc, path=custom)
        chk = run_plan_check(custom, timeout_s=30, when="start")
        assert chk.verdict == "unverified" and not chk.refused and not chk.ok, (out, rc)
        assert needle in (chk.warning or ""), (chk.warning, needle)
        assert chk.error is None
    fake_cloudflare(tmp_path, "not json", 0, path=custom)
    arch = run_plan_check(custom, timeout_s=30, when="start").archive()
    assert arch["ok"] is None and arch["harness_verdict"] == "unverified" and arch["stdout"] == "not json"

    fake_cloudflare(tmp_path, PASS_REPORT, 0, path=custom)
    custom.chmod(0o644)  # not executable: run through bash, like control.sh
    chk = run_plan_check(custom, timeout_s=30, when="end")
    assert chk.ok and chk.billing == "free" and chk.rc == 0


def test_installed_tool_provenance_is_recorded(st: Path, fake_cloudflare: Any) -> None:
    script = fake_cloudflare(st)

    def manifest(commit: str, digest: str) -> None:
        (script.parent / "MANIFEST").write_text(
            "installed_utc: 2026-12-23T11:57:27Z\nsource: /x/cloudflare-plan-check\n"
            f"source_commit: {commit}\nmain_checkout: /x/main\n{digest}  status.sh\n{'0' * 64}  lib.sh\n"
        )

    real = hashlib.sha256(script.read_bytes()).hexdigest()
    manifest("2c408ff850647ed7de512f22c0315ea40a242ea8", real)
    assert _orch(st, _cfg(variants={"default": {}})).execute() == 0
    s = _summary(st / "results" / "X2" / "r")
    tool = s["preflight"]["cloudflare"]["tool"]
    assert tool["manifest"] is True and tool["source_commit"] == "2c408ff850647ed7de512f22c0315ea40a242ea8"
    assert tool["installed_utc"] == "2026-12-23T11:57:27Z" and tool["script_matches_manifest"] is True
    assert s["caveats"] == []
    assert "cloudflare tool: installed 2026-12-23T11:57:27Z from 2c408ff" in (st / "logs" / "run-X2-r.log").read_text()

    manifest("2c408ff850647ed7de512f22c0315ea40a242ea8", "f" * 64)
    edited = run_plan_check(script, timeout_s=30, when="start").tool
    assert edited["script_matches_manifest"] is False and "differs from the sha256" in str(provenance_caveat(edited))
    manifest("2c408ff (with uncommitted changes)", real)
    dirty = run_plan_check(script, timeout_s=30, when="start").tool
    assert dirty["uncommitted_changes"] and dirty["source_commit"] == "2c408ff"
    assert "uncommitted changes" in str(provenance_caveat(dirty))
    assert provenance_caveat({"manifest": False}) is None


def test_cli_exits_2_when_refused_and_passes_the_skip_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_cloudflare: Any
) -> None:
    fake_cloudflare(tmp_path, VIOLATION, 1)
    cfg_path = tmp_path / "archs" / "X2" / "harness.yaml"
    cfg_path.parent.mkdir(parents=True)
    cfg_path.write_text(yaml.safe_dump(_cfg().model_dump(mode="json", by_alias=True, exclude_unset=True)))
    args = ["run", "--config", str(cfg_path), "--state-dir", str(tmp_path), "--env-file", str(tmp_path / ".env")]
    res = CliRunner().invoke(main, args)
    assert res.exit_code == 2, res.output
    assert "refusing to start: Cloudflare Free-plan preflight failed" in res.output
    assert not RunMarker(tmp_path).path.exists()

    seen: list[bool] = []
    monkeypatch.setattr(RunOrchestrator, "execute", lambda self: seen.append(self.opts.skip_cloudflare_check) or 0)
    res = CliRunner().invoke(main, [*args, "--skip-cloudflare-check"])
    assert res.exit_code == 0, res.output
    assert seen == [True]
