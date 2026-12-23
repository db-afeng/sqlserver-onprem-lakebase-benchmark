"""Per-architecture control scripts: ``<state>/archs/<ARCH>/control.sh {start|stop|status|...}``."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path


class ControlError(RuntimeError):
    pass


@dataclass
class ControlResult:
    arch: str
    action: str
    returncode: int
    output: str
    elapsed_s: float


def registered_archs(state: Path) -> dict[str, Path]:
    """ARCH -> control.sh for every architecture that has registered a control script."""
    out: dict[str, Path] = {}
    root = state / "archs"
    if not root.is_dir():
        return out
    for d in sorted(root.iterdir()):
        script = d / "control.sh"
        if d.is_dir() and script.is_file():
            out[d.name.upper()] = script
    return out


def run_control(
    script: Path,
    args: list[str],
    *,
    arch: str,
    timeout_s: float,
    env: dict[str, str] | None = None,
    log: Callable[[str], None] | None = None,
    check: bool = True,
) -> ControlResult:
    import time  # noqa: PLC0415

    if not script.is_file():
        raise ControlError(f"{arch}: control script not found: {script}")
    full_env = {**os.environ, **(env or {}), "SQLLB_ARCH": arch}
    t0 = time.monotonic()
    cmd = [str(script), *args] if os.access(script, os.X_OK) else ["/bin/bash", str(script), *args]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            env=full_env,
            check=False,
            cwd=str(script.parent),
        )
    except subprocess.TimeoutExpired as exc:
        raise ControlError(f"{arch}: control.sh {' '.join(args)} timed out after {timeout_s:.0f}s") from exc
    out = (proc.stdout or "") + (("\n" + proc.stderr) if proc.stderr else "")
    res = ControlResult(arch, " ".join(args), proc.returncode, out[-8000:], time.monotonic() - t0)
    if log:
        log(f"control {arch} {' '.join(args)} rc={proc.returncode} in {res.elapsed_s:.1f}s")
    if check and proc.returncode != 0:
        raise ControlError(f"{arch}: control.sh {' '.join(args)} failed rc={proc.returncode}: {out[-2000:]}")
    return res
