"""Cloudflare Free-plan preflight: ``<state>/tools/cloudflare/status.sh plan --json`` (``cloudflare.script``).

The script comes from a separate PR (``scripts/cloudflare/status.sh``). The harness relies only on its interface:

* stdout is one JSON object ``{ok, measured_utc, billing: "free"|"paid"|"unknown",
  checks: [{name, ok, expected, actual, detail}]}``;
* exit 0 = pass (``billing`` may be ``"unknown"``), exit 1 = a violation or an error, exit 2 only with
  ``--require-billing`` (which the harness does not pass).

``sqllb-bench run`` runs it before taking RUN_IN_PROGRESS and refuses the run unless it passes. The script runs in
its own process group (``control.run_command_split``) with a timeout, so a hung check is stopped (SIGTERM, then
SIGKILL), not left behind. It runs again at the end of the run, where a failure is recorded but does not fail the
run.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .control import ControlTimeout, run_command_split

START_ARCHIVE = "cloudflare_plan.json"
END_ARCHIVE = "cloudflare_plan_end.json"
SKIP_FLAG = "--skip-cloudflare-check"


class CloudflarePlanRefused(RuntimeError):
    """The Cloudflare Free-plan preflight did not pass (or its script is missing); the run was not started."""


def _tail(text: str, n: int = 600) -> str:
    text = text.strip()
    return text if len(text) <= n else "..." + text[-n:]


@dataclass
class PlanCheck:
    """Outcome of one ``status.sh plan --json`` call. ``error`` is None exactly when the check passed."""

    script: str
    when: str  # "start" | "end"
    rc: int | None = None  # None: missing, timed out or could not be started
    report: dict[str, Any] | None = None  # the parsed stdout object
    stdout: str = ""
    stderr: str = ""
    elapsed_s: float = 0.0
    error: str | None = None
    missing: bool = False
    failing: list[str] = field(default_factory=list)  # "name: expected X, actual Y (detail)" per failed check

    @property
    def ok(self) -> bool:
        return self.error is None

    @property
    def billing(self) -> str | None:
        b = (self.report or {}).get("billing")
        return b if isinstance(b, str) else None

    def archive(self) -> dict[str, Any]:
        """What is written to ``cloudflare_plan[_end].json``: the script's JSON verbatim; if stdout was not a JSON
        object, a harness-made record saying so (with the raw output)."""
        if self.report is not None:
            return self.report
        return {
            "ok": False,
            "harness_error": self.error,
            "script": self.script,
            "rc": self.rc,
            "stdout": _tail(self.stdout, 4000),
            "stderr": _tail(self.stderr, 4000),
        }

    def record(self, archive_name: str) -> dict[str, Any]:
        """The summary.json entry (``preflight.cloudflare`` / ``cloudflare_end``)."""
        rep = self.report or {}
        return {
            "checked": True,
            "ok": self.ok,
            "billing": self.billing,
            "measured_utc": rep.get("measured_utc"),
            "rc": self.rc,
            "failing_checks": self.failing,
            "error": self.error,
            "script": self.script,
            "elapsed_s": round(self.elapsed_s, 2),
            "archive": archive_name,
        }

    def one_line(self) -> str:
        n = len((self.report or {}).get("checks") or [])
        verdict = "ok" if self.ok else f"FAILED: {self.error}"
        return f"rc={self.rc} billing={self.billing} checks={n} in {self.elapsed_s:.1f}s; {verdict}"


def _failing(report: dict[str, Any] | None) -> list[str]:
    out = []
    for c in (report or {}).get("checks") or []:
        if not isinstance(c, dict) or c.get("ok") is True:
            continue
        line = f"{c.get('name')}: expected {c.get('expected')!r}, actual {c.get('actual')!r}"
        if c.get("detail"):
            line += f" ({c.get('detail')})"
        out.append(line)
    return out


def _parse(stdout: str) -> dict[str, Any] | None:
    try:
        obj = json.loads(stdout)
    except ValueError:
        return None
    return obj if isinstance(obj, dict) else None


def run_plan_check(
    script: Path,
    *,
    timeout_s: float,
    when: str,
    env: dict[str, str] | None = None,
    log: Callable[[str], None] | None = None,
) -> PlanCheck:
    """Run ``<script> plan --json`` and judge it. Never raises for a failed check (see ``PlanCheck.error``); a
    KeyboardInterrupt still propagates after the script's process group has been stopped."""
    chk = PlanCheck(script=str(script), when=when)
    if not script.is_file():
        chk.missing = True
        chk.error = f"Cloudflare plan check script not found: {script}"
        return chk
    cmd = [str(script), "plan", "--json"]
    if not os.access(script, os.X_OK):
        cmd = ["/bin/bash", *cmd]
    try:
        chk.rc, chk.stdout, chk.stderr, chk.elapsed_s = run_command_split(
            cmd,
            label=f"cloudflare plan check ({when}) {script} plan --json",
            timeout_s=timeout_s,
            env={**os.environ, **(env or {})},
            cwd=str(script.parent),
            log=log,
        )
    except ControlTimeout as exc:
        chk.stdout = exc.output
        chk.error = f"{script} plan --json timed out after {timeout_s:.0f}s; {exc.killed}"
        return chk
    except OSError as exc:
        chk.error = f"could not run {script}: {type(exc).__name__}: {exc}"
        return chk
    chk.report = _parse(chk.stdout)
    chk.failing = _failing(chk.report)
    if chk.rc != 0:
        why = f"{script} plan --json exited {chk.rc}"
        if chk.failing:
            why += "; failing checks: " + "; ".join(chk.failing)
        elif chk.report is not None and chk.report.get("error"):
            why += f": {chk.report.get('error')}"
        elif chk.stderr.strip() or chk.stdout.strip():
            why += f": {_tail(chk.stderr or chk.stdout)}"
        chk.error = why
    elif chk.report is None:
        chk.error = f"{script} plan --json exited 0 but its stdout is not one JSON object: {_tail(chk.stdout, 200)!r}"
    elif chk.report.get("ok") is not True:
        chk.error = f"{script} plan --json exited 0 but reported ok={chk.report.get('ok')!r}"
        if chk.failing:
            chk.error += "; failing checks: " + "; ".join(chk.failing)
    return chk


def billing_caveat(chk: PlanCheck) -> str | None:
    """Caveat for a passing check whose billing status is not "free" ("unknown" is allowed by the script)."""
    if chk.billing == "free":
        return None
    if chk.billing == "unknown":
        return (
            f"Cloudflare billing status was 'unknown' at the preflight ({(chk.report or {}).get('measured_utc')}): "
            "the Free-plan checks passed, but whether the account has paid billing enabled was not verified."
        )
    return (
        f"Cloudflare billing status was {chk.billing!r} at the preflight, not 'free', although "
        "status.sh plan --json passed."
    )


SKIP_CAVEAT = (
    f"Cloudflare Free-plan preflight skipped ({SKIP_FLAG}): the Cloudflare plan and billing status were not "
    "verified before or after this run."
)
