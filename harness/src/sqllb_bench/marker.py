"""``<state>/RUN_IN_PROGRESS``: only the run that owns it may load SQL Server (contract §1, §5)."""

from __future__ import annotations

import json
import os
import socket
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .clock import fmt_utc, utcnow

MARKER_NAME = "RUN_IN_PROGRESS"


class MarkerExists(RuntimeError):
    pass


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
