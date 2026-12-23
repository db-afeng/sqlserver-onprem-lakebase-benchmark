"""Shared unit-test fixtures."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

PASS_REPORT: dict[str, Any] = {
    "ok": True,
    "measured_utc": "2026-12-23T12:00:00Z",
    "billing": "free",
    "checks": [
        {"name": "plan", "ok": True, "expected": "free", "actual": "free", "detail": "zone plan"},
        {"name": "workers_paid", "ok": True, "expected": False, "actual": False, "detail": ""},
    ],
}

# A stand-in for <state>/tools/cloudflare/status.sh (interface: scripts/cloudflare/status.sh in a separate PR).
# Call n prints resp.<n>.out and exits resp.<n>.rc if present, else resp.default.*; every call's args go to `calls`.
# It also writes to stderr, which must not end up in the parsed JSON.
_FAKE = """#!/usr/bin/env bash
dir="$(cd "$(dirname "$0")" && pwd)"
n=$(( $(cat "$dir/calls" 2>/dev/null | wc -l) + 1 ))
echo "$* run=$SQLLB_RUN_ID" >> "$dir/calls"
f="$dir/resp.$n"; [ -f "$f.out" ] || f="$dir/resp.default"
[ -f "$f.sh" ] && . "$f.sh"
cat "$f.out"
echo "fake status.sh: call $n" >&2
exit "$(cat "$f.rc")"
"""

FakeCloudflare = Callable[..., Path]


@pytest.fixture
def fake_cloudflare() -> FakeCloudflare:
    """``fake_cloudflare(state, report, rc, end=(report, rc), path=None)`` installs the fake at
    ``<state>/tools/cloudflare/status.sh`` (or ``path``) and returns its path. ``report`` may be a dict (dumped as
    JSON) or raw stdout text; ``end`` sets the response of the second call (the end-of-run check)."""

    def install(
        state: Path,
        report: dict[str, Any] | str = PASS_REPORT,
        rc: int = 0,
        *,
        end: tuple[dict[str, Any] | str, int] | None = None,
        path: Path | None = None,
        prelude: str = "",
    ) -> Path:
        script = path or state / "tools" / "cloudflare" / "status.sh"
        script.parent.mkdir(parents=True, exist_ok=True)
        script.write_text(_FAKE, encoding="utf-8")
        script.chmod(0o755)

        def put(stem: str, rep: dict[str, Any] | str, code: int) -> None:
            out = rep if isinstance(rep, str) else json.dumps(rep)
            (script.parent / f"{stem}.out").write_text(out + "\n", encoding="utf-8")
            (script.parent / f"{stem}.rc").write_text(str(code), encoding="utf-8")

        put("resp.default", report, rc)
        if prelude:
            (script.parent / "resp.default.sh").write_text(prelude, encoding="utf-8")
        if end is not None:
            put("resp.2", *end)
        return script

    return install
