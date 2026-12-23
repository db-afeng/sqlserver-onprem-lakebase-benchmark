"""Cloudflare Free-plan preflight: ``<state>/tools/cloudflare/status.sh plan --json`` (``cloudflare.script``).

The tool's committed source is ``scripts/cloudflare/`` on the Cloudflare plan-check branch (stacked on the foundation
branch). Its ``scripts/cloudflare/install-tools.sh`` copies ``status.sh``, ``lib.sh`` and the ``.env`` parser to
``<state>/tools/cloudflare/`` and writes a ``MANIFEST`` (source commit + sha256 of each file), which the harness
records. The harness relies only on the script's interface:

* stdout is one JSON object ``{ok, measured_utc, billing: "free"|"paid"|"unknown",
  checks: [{name, ok, expected, actual, detail}]}``, with ``ok`` true exactly when the exit code is 0;
* exit 0 = pass (``billing`` may be ``"unknown"``), exit 1 = a failed check (an unhealthy or a native darwin
  connector, a plan that is not Free, an API error, missing configuration), exit 2 only with ``--require-billing``
  (which the harness does not pass).

Verdicts (``PlanCheck.verdict``):

* ``refuse``: the report says ``ok: false`` explicitly (whatever the exit code), or the script timed out. The run
  is refused before RUN_IN_PROGRESS.
* ``pass``: ``ok: true`` and exit 0.
* ``unverified``: no usable report. The script is missing or cannot be run, it does not support ``plan`` (e.g. the
  foundation's ``status.sh``, which prints its usage and exits 1), its stdout is not one JSON object, it has no
  boolean ``ok``, or it says ``ok: true`` with a non-zero exit. The run goes ahead with a WARNING and a caveat.

The script runs in its own process group (``control.run_command_split``) with a timeout, so a hung check is
stopped (SIGTERM, then SIGKILL), not left behind. It runs again at the end of the run, where nothing is fatal.
"""

from __future__ import annotations

import hashlib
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
    """The Cloudflare Free-plan preflight reported ``ok: false`` or timed out; the run was not started."""


def _tail(text: str, n: int = 600) -> str:
    text = text.strip()
    return text if len(text) <= n else "..." + text[-n:]


def tool_provenance(script: Path) -> dict[str, Any]:
    """Where the installed tool came from: ``MANIFEST`` next to the script (written by install-tools.sh), and
    whether the script still has the sha256 recorded there. No MANIFEST -> ``{"manifest": False}``."""
    man = script.parent / "MANIFEST"
    if not man.is_file():
        return {"manifest": False}
    out: dict[str, Any] = {"manifest": True}
    sums: dict[str, str] = {}
    for line in man.read_text(encoding="utf-8", errors="replace").splitlines():
        key, sep, val = line.partition(": ")
        if sep and key in ("installed_utc", "source", "source_commit"):
            out[key] = val.strip()
        parts = line.split()
        if len(parts) == 2 and len(parts[0]) == 64:
            sums[parts[1]] = parts[0]
    commit = str(out.get("source_commit") or "")
    out["uncommitted_changes"] = "uncommitted" in commit
    out["source_commit"] = commit.split(maxsplit=1)[0] if commit else None
    want = sums.get(script.name)
    if want is None or not script.is_file():
        out["script_matches_manifest"] = None
    else:
        out["script_matches_manifest"] = hashlib.sha256(script.read_bytes()).hexdigest() == want
    return out


def provenance_caveat(tool: dict[str, Any] | None) -> str | None:
    """A caveat only on positive evidence that the installed tool is not a committed version."""
    if not tool or not tool.get("manifest"):
        return None
    if tool.get("script_matches_manifest") is False:
        return (
            "The installed Cloudflare status.sh differs from the sha256 in its MANIFEST (edited after "
            f"install-tools.sh installed it from {tool.get('source_commit')})."
        )
    if tool.get("uncommitted_changes"):
        return f"The installed Cloudflare tool was installed from uncommitted changes on {tool.get('source_commit')}."
    return None


@dataclass
class PlanCheck:
    """Outcome of one ``status.sh plan --json`` call (see the module docstring for the verdicts)."""

    script: str
    when: str  # "start" | "end"
    verdict: str = "unverified"  # pass | refuse | unverified
    rc: int | None = None  # None: missing, timed out or could not be started
    report: dict[str, Any] | None = None  # the parsed stdout object
    stdout: str = ""
    stderr: str = ""
    elapsed_s: float = 0.0
    error: str | None = None  # why it refuses
    warning: str | None = None  # why it could not be verified
    missing: bool = False
    failing: list[str] = field(default_factory=list)  # "name: expected X, actual Y (detail)" per failed check
    tool: dict[str, Any] = field(default_factory=dict)  # tool_provenance()

    @property
    def ok(self) -> bool:
        return self.verdict == "pass"

    @property
    def refused(self) -> bool:
        return self.verdict == "refuse"

    @property
    def billing(self) -> str | None:
        b = (self.report or {}).get("billing")
        return b if isinstance(b, str) else None

    def archive(self) -> dict[str, Any]:
        """What is written to ``cloudflare_plan[_end].json``: the script's JSON verbatim; if stdout was not a JSON
        object, a harness-made record saying why (with the raw output)."""
        if self.report is not None:
            return self.report
        return {
            "ok": None,
            "harness_verdict": self.verdict,
            "harness_error": self.error,
            "harness_warning": self.warning,
            "missing": self.missing,
            "script": self.script,
            "rc": self.rc,
            "stdout": _tail(self.stdout, 4000),
            "stderr": _tail(self.stderr, 4000),
        }

    def record(self, archive_name: str) -> dict[str, Any]:
        """The summary.json entry (``preflight.cloudflare`` / ``cloudflare_end``)."""
        rep = self.report or {}
        return {
            "checked": self.verdict != "unverified",
            "verdict": self.verdict,
            "ok": self.ok,
            "billing": self.billing,
            "measured_utc": rep.get("measured_utc"),
            "rc": self.rc,
            "failing_checks": self.failing,
            "error": self.error,
            "warning": self.warning,
            "script": self.script,
            "tool": self.tool,
            "elapsed_s": round(self.elapsed_s, 2),
            "archive": archive_name,
        }

    def one_line(self) -> str:
        n = len((self.report or {}).get("checks") or [])
        why = {"pass": "ok", "refuse": f"REFUSED: {self.error}", "unverified": f"NOT VERIFIED: {self.warning}"}
        return f"rc={self.rc} billing={self.billing} checks={n} in {self.elapsed_s:.1f}s; {why[self.verdict]}"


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


INSTALL_HINT = (
    "install the plan-capable tool with scripts/cloudflare/install-tools.sh (Cloudflare plan-check branch), "
    "or set cloudflare.script in harness.yaml"
)


def run_plan_check(
    script: Path,
    *,
    timeout_s: float,
    when: str,
    env: dict[str, str] | None = None,
    log: Callable[[str], None] | None = None,
) -> PlanCheck:
    """Run ``<script> plan --json`` and judge it. Never raises for a failed or unusable check (see
    ``PlanCheck.verdict``); a KeyboardInterrupt still propagates after the script's process group has been stopped."""
    chk = PlanCheck(script=str(script), when=when)
    if not script.is_file():
        chk.missing = True
        chk.warning = f"Cloudflare plan check script not found: {script}; {INSTALL_HINT}"
        return chk
    chk.tool = tool_provenance(script)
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
        chk.verdict = "refuse"
        chk.error = f"{script} plan --json timed out after {timeout_s:.0f}s; {exc.killed}"
        return chk
    except OSError as exc:
        chk.warning = f"could not run {script}: {type(exc).__name__}: {exc}"
        return chk
    chk.report = _parse(chk.stdout)
    chk.failing = _failing(chk.report)
    rep = chk.report
    if rep is not None and rep.get("ok") is False:
        chk.verdict = "refuse"
        why = f"{script} plan --json reported ok: false (exit {chk.rc})"
        if chk.failing:
            why += "; failing checks: " + "; ".join(chk.failing)
        elif rep.get("error"):
            why += f": {rep.get('error')}"
        chk.error = why
    elif rep is not None and rep.get("ok") is True and chk.rc == 0:
        chk.verdict = "pass"
    elif rep is None:
        said = _tail(chk.stdout if chk.stdout.strip() else chk.stderr, 300)  # what came instead of the JSON
        if "usage:" in (chk.stderr + chk.stdout).lower():
            chk.warning = (
                f"{script} does not support `plan --json` (exit {chk.rc}; it printed its usage: {said!r}); "
                f"{INSTALL_HINT}"
            )
        else:
            chk.warning = f"{script} plan --json printed no JSON object (exit {chk.rc}): {said!r}"
    elif not isinstance(rep.get("ok"), bool):
        chk.warning = f"{script} plan --json printed a JSON object without a boolean ok (exit {chk.rc})"
    else:
        chk.warning = f"{script} plan --json reported ok: true but exited {chk.rc} (inconsistent)"
    return chk


def unverified_caveat(chk: PlanCheck) -> str:
    return (
        f"Cloudflare Free-plan preflight could not verify the plan at the {chk.when} of the run, so the run went "
        f"ahead without that check: {chk.warning}."
    )


def billing_caveat(chk: PlanCheck) -> str | None:
    """Caveat for a passing check whose billing status is not "free" ("unknown" is allowed by the script)."""
    if chk.billing == "free":
        return None
    if chk.billing == "unknown":
        return (
            f"Cloudflare billing status was 'unknown' at the preflight ({(chk.report or {}).get('measured_utc')}): "
            "the Free-plan checks passed, but this API token cannot read account subscriptions (HTTP 403), so "
            "whether the account has paid billing enabled was not verified."
        )
    return (
        f"Cloudflare billing status was {chk.billing!r} at the preflight, not 'free', although "
        "status.sh plan --json passed."
    )


SKIP_CAVEAT = (
    f"Cloudflare Free-plan preflight skipped ({SKIP_FLAG}): the Cloudflare plan and billing status were not "
    "verified before or after this run."
)
