"""Per-architecture control scripts: ``<state>/archs/<ARCH>/control.sh {start|stop|status|...}``.

Every control command and exec hook runs in its own session (``start_new_session=True``), so it leads its own
process group. On a timeout (or if the harness itself is interrupted) the whole group is stopped, not only the
direct child: SIGTERM, a short grace, then SIGKILL. A ``control.sh stop`` that restores the shared source (X3) is
therefore never left running unsupervised after the harness has given up on it, and what was done is logged.
"""

from __future__ import annotations

import os
import signal
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

KILL_GRACE_S = 10.0  # SIGTERM -> SIGKILL


class ControlError(RuntimeError):
    pass


class ControlTimeout(ControlError):
    def __init__(self, message: str, output: str, killed: str) -> None:
        super().__init__(message)
        self.output = output
        self.killed = killed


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


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # a member we cannot signal still exists
        return True
    return True


def terminate_group(proc: subprocess.Popen[str], grace_s: float = KILL_GRACE_S) -> str:
    """Stop the child's whole process group: SIGTERM, wait up to ``grace_s`` for every member, then SIGKILL.
    Returns a one-line description of what happened (for the run log)."""
    pgid = proc.pid  # start_new_session: the child is its own session and process-group leader
    t0 = time.monotonic()
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        proc.poll()
        return f"process group {pgid} had already exited"
    while time.monotonic() - t0 < grace_s:
        proc.poll()  # reap the leader so a zombie does not keep the group alive
        if not _group_alive(pgid):
            return f"sent SIGTERM to process group {pgid}; every process exited within {time.monotonic() - t0:.1f}s"
        time.sleep(0.1)
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    end = time.monotonic() + 5
    while time.monotonic() < end:
        proc.poll()
        if not _group_alive(pgid):
            break
        time.sleep(0.05)
    left = " (some processes still present)" if _group_alive(pgid) else ""
    return f"sent SIGTERM to process group {pgid}; still running after {grace_s:.0f}s grace, sent SIGKILL{left}"


def _drain(proc: subprocess.Popen[str]) -> str:
    """Collect whatever the (now stopped) group wrote; never block on a pipe held open by an escaped process."""
    try:
        out, err = proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        for f in (proc.stdout, proc.stderr):
            if f is not None:
                f.close()
        return ""
    return (out or "") + (("\n" + err) if err else "")


def run_command(
    cmd: list[str],
    *,
    label: str,
    timeout_s: float,
    env: dict[str, str],
    cwd: str | None,
    log: Callable[[str], None] | None = None,
    kill_grace_s: float = KILL_GRACE_S,
) -> tuple[int, str, float]:
    """Run ``cmd`` in a new session; return (returncode, stdout+stderr, elapsed_s). On timeout the process group is
    stopped (see ``terminate_group``), the action is logged and ``ControlTimeout`` is raised."""
    rc, out, err, elapsed = run_command_split(
        cmd, label=label, timeout_s=timeout_s, env=env, cwd=cwd, log=log, kill_grace_s=kill_grace_s
    )
    return rc, out + (("\n" + err) if err else ""), elapsed


def run_command_split(
    cmd: list[str],
    *,
    label: str,
    timeout_s: float,
    env: dict[str, str],
    cwd: str | None,
    log: Callable[[str], None] | None = None,
    kill_grace_s: float = KILL_GRACE_S,
) -> tuple[int, str, str, float]:
    """``run_command`` with stdout and stderr kept apart: (returncode, stdout, stderr, elapsed_s). For commands whose
    stdout is machine-readable (e.g. ``status.sh plan --json``)."""
    t0 = time.monotonic()
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=cwd,
        start_new_session=True,
    )
    try:
        out, err = proc.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        killed = terminate_group(proc, kill_grace_s)
        output = _drain(proc)
        msg = f"{label} timed out after {timeout_s:.0f}s; {killed}"
        if log:
            log(msg)
        raise ControlTimeout(msg, output[-8000:], killed) from None
    except BaseException:  # e.g. Ctrl-C: the new session does not get the terminal's SIGINT, so stop it here
        killed = terminate_group(proc, kill_grace_s)
        _drain(proc)
        if log:
            log(f"{label} interrupted; {killed}")
        raise
    return proc.returncode, out or "", err or "", time.monotonic() - t0


def run_control(
    script: Path,
    args: list[str],
    *,
    arch: str,
    timeout_s: float,
    env: dict[str, str] | None = None,
    log: Callable[[str], None] | None = None,
    check: bool = True,
    kill_grace_s: float = KILL_GRACE_S,
) -> ControlResult:
    if not script.is_file():
        raise ControlError(f"{arch}: control script not found: {script}")
    full_env = {**os.environ, **(env or {}), "SQLLB_ARCH": arch}
    cmd = [str(script), *args] if os.access(script, os.X_OK) else ["/bin/bash", str(script), *args]
    rc, out, elapsed = run_command(
        cmd,
        label=f"control {arch} {' '.join(args)}",
        timeout_s=timeout_s,
        env=full_env,
        cwd=str(script.parent),
        log=log,
        kill_grace_s=kill_grace_s,
    )
    res = ControlResult(arch, " ".join(args), rc, out[-8000:], elapsed)
    if log:
        log(f"control {arch} {' '.join(args)} rc={rc} in {elapsed:.1f}s")
    if check and rc != 0:
        raise ControlError(f"{arch}: control.sh {' '.join(args)} failed rc={rc}: {out[-2000:]}")
    return res
