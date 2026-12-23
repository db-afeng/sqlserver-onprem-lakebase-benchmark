"""Host description for summary.json (Mac spec, Docker resources). Read-only; never touches containers."""

from __future__ import annotations

import json
import platform
import shutil
import subprocess
from typing import Any


def _run(cmd: list[str]) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=20, check=False).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def host_info() -> dict[str, Any]:
    info: dict[str, Any] = {"os": platform.platform(), "python": platform.python_version()}
    if platform.system() == "Darwin":
        info["model"] = _run(["sysctl", "-n", "hw.model"])
        info["cpu"] = _run(["sysctl", "-n", "machdep.cpu.brand_string"])
        info["cpu_cores"] = _run(["sysctl", "-n", "hw.ncpu"])
        mem = _run(["sysctl", "-n", "hw.memsize"])
        info["memory_gb"] = round(int(mem) / 2**30, 1) if mem.isdigit() else None
    if shutil.which("docker"):
        raw = _run(["docker", "info", "--format", "{{json .}}"])
        try:
            d = json.loads(raw) if raw else {}
            info["docker"] = {
                "server_version": d.get("ServerVersion"),
                "ncpu": d.get("NCPU"),
                "mem_gb": round(d.get("MemTotal", 0) / 2**30, 1) if d.get("MemTotal") else None,
                "os": d.get("OperatingSystem"),
                "arch": d.get("Architecture"),
            }
        except json.JSONDecodeError:
            info["docker"] = None
    return info
