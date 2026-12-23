"""The shared-source lock (contract §1, §5): ``<state>/RUN_IN_PROGRESS`` and ``<state>/*_WINDOW``.

* ``RUN_IN_PROGRESS``: only the run that owns it may load SQL Server. Created atomically (O_EXCL).
* ``*_WINDOW`` (e.g. ``X3_PROOF_WINDOW``, ``D4_SMOKE_WINDOW``): another build is using the shared source outside a
  harness run. ``acquire_exclusive`` waits for every window file to go away (bounded), takes RUN_IN_PROGRESS, then
  checks once more; if a window appeared in between it releases the marker and waits again.
"""

from __future__ import annotations

import json
import os
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .clock import fmt_utc, utcnow

MARKER_NAME = "RUN_IN_PROGRESS"
WINDOW_GLOB = "*_WINDOW"
WINDOW_WAIT_S = 45 * 60.0
WINDOW_POLL_S = 30.0


class MarkerExists(RuntimeError):
    pass


class SharedSourceBusy(MarkerExists):
    """A ``*_WINDOW`` file was still present when the wait bound ran out."""


@dataclass
class RunMarker:
    state: Path

    @property
    def path(self) -> Path:
        return self.state / MARKER_NAME

    def read(self) -> dict[str, Any] | None:
        if not self.path.exists():
            return None
        text = self.path.read_text(encoding="utf-8")
        try:
            data = json.loads(text)
            return data if isinstance(data, dict) else {"raw": text}
        except json.JSONDecodeError:
            return {"raw": text}

    def acquire(self, arch: str, run_id: str, agent_title: str) -> dict[str, Any]:
        """Atomically create the marker; refuse if it exists (O_EXCL, so two runs cannot both win)."""
        self.state.mkdir(parents=True, exist_ok=True)
        data = {
            "arch": arch,
            "run_id": run_id,
            "start_utc": fmt_utc(utcnow()),
            "agent_title": agent_title,
            "pid": os.getpid(),
            "host": socket.gethostname(),
        }
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            raise MarkerExists(f"{self.path} exists (owner: {self.read()}); refusing to start") from None
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
            fh.write("\n")
        return data

    def owned_by(self, run_id: str) -> bool:
        cur = self.read()
        return cur is not None and cur.get("run_id") == run_id

    def release(self, run_id: str) -> bool:
        """Remove the marker only if this run owns it. Returns True if removed."""
        if self.owned_by(run_id):
            self.path.unlink(missing_ok=True)
            return True
        return False


# ------------------------------------------------------------------------------------------- windows ---


def find_windows(state: Path) -> list[dict[str, Any]]:
    """Every ``<state>/*_WINDOW`` entry, with its modification time and (truncated) contents."""
    out: list[dict[str, Any]] = []
    for p in sorted(state.glob(WINDOW_GLOB)):
        try:
            mtime = p.stat().st_mtime
            content = p.read_text(encoding="utf-8", errors="replace")[:2000].strip() if p.is_file() else "(directory)"
        except FileNotFoundError:  # removed while we looked: it is gone
            continue
        except OSError as exc:
            content = f"(unreadable: {exc})"
            mtime = 0.0
        out.append(
            {
                "name": p.name,
                "path": str(p),
                "mtime_utc": fmt_utc(datetime.fromtimestamp(mtime, UTC)),
                "content": content,
            }
        )
    return out


def acquire_exclusive(
    marker: RunMarker,
    arch: str,
    run_id: str,
    agent_title: str,
    *,
    wait_s: float = WINDOW_WAIT_S,
    poll_s: float = WINDOW_POLL_S,
    log: Callable[[str], None] = print,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Take the shared source: wait up to ``wait_s`` (checking every ``poll_s``) while any ``*_WINDOW`` file exists,
    then create RUN_IN_PROGRESS atomically and re-check the windows; a window that appeared in between makes it
    release the marker and keep waiting. Returns (marker data, lock record for summary.json).

    Raises ``MarkerExists`` at once if another run holds RUN_IN_PROGRESS, ``SharedSourceBusy`` when the bound ends."""
    owner = marker.read()
    if owner is not None:
        raise MarkerExists(f"{marker.path} exists (owner: {owner}); refusing to start")
    t0 = clock()
    deadline = t0 + wait_s
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    released = 0
    checks = 0

    def report(wins: list[dict[str, Any]]) -> None:
        for w in wins:
            key = (w["name"], w["content"])
            if key not in seen:
                seen[key] = {**w, "first_seen_utc": fmt_utc(utcnow())}
                log(f"shared source in use: {w['path']} (modified {w['mtime_utc']}): {w['content'] or '(empty)'}")

    while True:
        checks += 1
        wins = find_windows(marker.state)
        report(wins)
        if not wins:
            data = marker.acquire(arch, run_id, agent_title)  # O_EXCL; raises MarkerExists if another run won
            after = find_windows(marker.state)
            if not after:
                record = {
                    "acquired_utc": data["start_utc"],
                    "waited_s": round(clock() - t0, 1),
                    "checks": checks,
                    "released_and_retried": released,
                    "windows_seen": list(seen.values()),
                }
                if seen:
                    log(f"shared source free after {record['waited_s']:.0f}s; RUN_IN_PROGRESS acquired")
                return data, record
            report(after)
            marker.release(run_id)
            released += 1
            log(
                f"{', '.join(w['name'] for w in after)} appeared right after RUN_IN_PROGRESS was created: "
                "released it, waiting again"
            )
            wins = after
        remaining = deadline - clock()
        if remaining <= 0:
            detail = "; ".join(f"{w['name']}: {w['content'][:200]}" for w in wins)
            raise SharedSourceBusy(
                f"shared source still in use after waiting {wait_s / 60:.0f} min ({detail}); refusing to start"
            )
        log(f"waiting for {', '.join(w['name'] for w in wins)} to go away ({remaining / 60:.1f} min left)")
        sleep(min(poll_s, remaining))
