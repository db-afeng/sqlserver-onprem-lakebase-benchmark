"""``sqllb-bench run``: the run protocol (execution contract §5, §9) and the eight profiles (§4).

0. Cloudflare Free-plan preflight (``cloudflare.script plan --json``, default ``<state>/tools/cloudflare/status.sh``,
   60 s, own process group), before anything else. A report with ``ok: false`` or a timeout refuses the run. A
   missing script, one without ``plan`` support or any other unusable output is logged as a WARNING and recorded as
   a caveat, and the run goes ahead. ``--skip-cloudflare-check`` skips it (a caveat). The output is archived as
   ``cloudflare_plan.json`` in every result dir; ``preflight.cloudflare`` records the verdict, billing and the
   installed tool's MANIFEST. It runs again at the end (``cloudflare_plan_end.json``, ``cloudflare_end``), where
   nothing is fatal.
1. Shared-source lock: wait (default up to 45 min, checking every 30 s) while any ``<state>/*_WINDOW`` file says
   another build is using the shared source, reporting their contents; then refuse if RUN_IN_PROGRESS exists,
   else create it atomically (arch or group, run_id, start time, agent title). If a window file appeared right
   after creating it, release it and wait again.
2. ``control.sh stop`` for every other registered architecture/component. A group run (G1 = D3, D4, X1) keeps
   its members and its ``shared`` components (CAPTURE-MSK) and starts the shared components first.
3. ``pre_run`` hooks, then ``control.sh start`` for each member.
4. For each selected **variant** (the tuned knob; CDC default ``pi5`` then ``pi1``): variant commands, the CDC
   capture-job pollinginterval if the variant sets one, the **capture-state gate** (msdb.dbo.cdc_jobs and the
   replication state are recorded in summary.json; every arch except X3 fails fast if bench_cdc is published or
   a Distributor / distribution DB / publication is left, or the capture job is missing; a run captured by the
   CDC capture job also needs that job running), probe agent preflight (RTT, SELECT 1 through the Mesh route, a
   Lakebase query; NLB health for D2), the profiles with reconcile after each, cost, results. The gate is
   checked again right before every profile, and each profile records ``captured_by``.
   Profile 7 runs only in the last declared variant, as its last profile (once for a whole group).
5. Teardown, always (also after a failure): ``control.sh stop`` for each member, then the shared components;
   the harness-owned schema-change restore if profile 7 ran (after the arch is stopped); ``post_run`` hooks;
   the end-of-run capture state; marker removed. A failure writes FAILED.md with the stage and cause.

A group run measures all members at the same time: one workload, one probe agent per member (each with its own
target), results per member under ``<state>/results/<ARCH>/<run_id>[-<variant>]/``.
"""

from __future__ import annotations

import copy
import json
import os
import shutil
import time
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from . import harness_version
from .capture import SchemaChange, check_capture_state, read_capture_state
from .clock import fmt_utc, parse_utc, utcnow
from .cloudflare import (
    END_ARCHIVE,
    SKIP_CAVEAT,
    SKIP_FLAG,
    START_ARCHIVE,
    CloudflarePlanRefused,
    PlanCheck,
    billing_caveat,
    provenance_caveat,
    run_plan_check,
    unverified_caveat,
)
from .config import ArchConfig, GroupConfig, HookSpec, VariantSpec, as_hook, plan_profiles, validate_group
from .control import ControlError, registered_archs, run_command, run_control
from .creds import DEFAULT_ENV_FILE, Resolver
from .db import mssql_connect, pg_connect, source_params, target_params
from .estimate import ENV_VAR as AWS_SESSION_ENV
from .estimate import WHY_NOT_AUTOMATIC, check_session, estimate_run
from .hostinfo import host_info
from .marker import WINDOW_POLL_S, WINDOW_WAIT_S, RunMarker, acquire_exclusive
from .reconcile import Reconciler, RunScope
from .report import derive_summary, load_inputs, render_notes, summarize_dir
from .results import write_json
from .runner import EcsProbeRunner, HarnessOutputs, LocalProbeRunner, ProbeRunner
from .session import AgentSpec, SessionHandle, SourceConn, TargetConn, open_store
from .workload import SourceWriters, Workload, WorkloadLog


@dataclass
class RunOptions:
    variants: list[str] | None = None  # subset of the declared variants (default: all, in declared order)
    pollinginterval: int | None = None  # select the variant(s) whose pollinginterval_s equals this
    profiles: list[str] = field(default_factory=list)
    agent_title: str = "sqllb-bench run"
    run_id: str | None = None
    runner_kind: str | None = None  # override cfg.runner.kind
    env_file: Path | None = None
    stop_others: bool = True
    partial_group: bool = False
    window_wait_s: float = WINDOW_WAIT_S  # how long to wait for <state>/*_WINDOW files to go away
    window_poll_s: float = WINDOW_POLL_S
    skip_cloudflare_check: bool = False  # --skip-cloudflare-check: no Cloudflare plan check; recorded as a caveat
    aws_session_ends: datetime | None = None  # --aws-session-ends / SQLLB_AWS_SESSION_ENDS (UTC): the SSO guard
    aws_session_source: str = ""  # where aws_session_ends came from (flag or env), for the record


class RunAborted(RuntimeError):
    pass


def new_run_id() -> str:
    return utcnow().strftime("%Y%m%dT%H%M%SZ")


class Logger:
    def __init__(self, path: Path | None = None, echo: Callable[[str], None] | None = print) -> None:
        self.path = path
        self.echo = echo

    def __call__(self, msg: str) -> None:
        line = f"{fmt_utc(utcnow())} {msg}"
        if self.echo:
            self.echo(line)
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")


def select_variants(declared: dict[str, VariantSpec], names: list[str] | None, pi: int | None) -> list[str]:
    order = list(declared)
    if names:
        unknown = [n for n in names if n not in declared]
        if unknown:
            raise ValueError(f"unknown variant(s) {unknown}; declared: {order}")
        chosen = [n for n in order if n in names]
    else:
        chosen = order
    if pi is not None:
        chosen = [n for n in chosen if declared[n].pollinginterval_s == pi]
        if not chosen:
            raise ValueError(
                f"no variant with pollinginterval_s={pi} (declared: "
                f"{ {n: v.pollinginterval_s for n, v in declared.items()} })"
            )
    return chosen


def parallel[T](items: list[T], fn: Callable[[T], Any]) -> list[Any]:
    """Run fn over items concurrently; re-raise the first failure after all have finished."""
    if len(items) == 1:
        return [fn(items[0])]
    with ThreadPoolExecutor(max_workers=len(items)) as ex:
        futs = [ex.submit(fn, it) for it in items]
        results, first_exc = [], None
        for f in futs:
            try:
                results.append(f.result())
            except BaseException as exc:
                results.append(None)
                first_exc = first_exc or exc
    if first_exc:
        raise first_exc
    return results


# ------------------------------------------------------------------------------------- orchestrator ---


class RunOrchestrator:
    def __init__(
        self,
        cfgs: ArchConfig | list[ArchConfig],
        opts: RunOptions,
        *,
        state: Path,
        resolver: Resolver | None = None,
        manager_factory: Callable[[], Any] | None = None,
        runner_factory: Callable[[str], ProbeRunner] | None = None,
        echo: Callable[[str], None] | None = print,
    ) -> None:
        self.cfgs = [cfgs] if isinstance(cfgs, ArchConfig) else list(cfgs)
        self.opts = opts
        self.group: GroupConfig | None = validate_group(self.cfgs, opts.partial_group)
        self.lead = self.cfgs[0]
        self.label = self.group.name if self.group else self.lead.arch_upper
        self.declared = list(self.lead.resolved_variants())
        self.selected = select_variants(self.lead.resolved_variants(), opts.variants, opts.pollinginterval)
        self.state = state
        self.resolver = resolver or Resolver(env_file=opts.env_file or DEFAULT_ENV_FILE)
        self.manager_factory = manager_factory
        self.runner_factory = runner_factory
        self.echo = echo
        self.base_run_id = opts.run_id or new_run_id()
        self.log = Logger(state / "logs" / f"run-{self.label}-{self.base_run_id}.log", echo)
        self.current: SubRun | None = None
        self.completed: list[Path] = []
        self.schema_change: SchemaChange | None = None  # pending harness-owned restore
        self.schema_change_dirs: list[Path] = []
        self.teardown_errors: list[str] = []
        self.lock: dict[str, Any] = {}  # how RUN_IN_PROGRESS was acquired (windows waited for), in summary.json
        self.cloudflare: dict[str, Any] = {}  # summary.json preflight.cloudflare (start-of-run plan check)
        self.cloudflare_start: PlanCheck | None = None
        self.caveats: list[str] = []  # caveats the harness adds to every result dir (after the config's own)
        self.result_dirs: list[Path] = []  # every result dir of this run, in creation order
        self.aws_session: dict[str, Any] = {}  # summary.json preflight.aws_session (the SSO guard)

    @property
    def cfg(self) -> ArchConfig:
        return self.lead

    @property
    def runner_kind(self) -> str:
        return self.opts.runner_kind or self.lead.runner.kind

    def env_for(self, cfg: ArchConfig, run_id: str, variant: str) -> dict[str, str]:
        spec = cfg.resolved_variants()[variant]
        return {
            "SQLLB_STATE_DIR": str(self.state),
            "SQLLB_RUN_ID": run_id,
            "SQLLB_ARCH": cfg.arch_upper,
            "SQLLB_VARIANT": variant,
            **spec.env,
        }

    def run_hook(self, cfg: ArchConfig, hook: HookSpec, env: dict[str, str], log: Callable[[str], None]) -> str:
        h = as_hook(hook)
        if h.control is not None:
            res = run_control(
                cfg.control_script(self.state),
                h.control,
                arch=cfg.arch_upper,
                timeout_s=h.timeout_s,
                env=env,
                log=log,
                check=h.check,
            )
            return res.output
        assert h.exec_ is not None
        argv = list(h.exec_)
        base = self.state / "archs" / cfg.arch_upper
        if not os.path.isabs(argv[0]) and (base / argv[0]).exists():
            argv[0] = str(base / argv[0])
        rc, out, _ = run_command(  # own session; on timeout the whole process group is stopped and logged
            argv,
            label=f"hook {cfg.arch_upper} exec {' '.join(h.exec_)}",
            timeout_s=h.timeout_s,
            env={**os.environ, **env},
            cwd=str(base) if base.is_dir() else None,
            log=log,
        )
        log(f"hook {cfg.arch_upper} exec {' '.join(h.exec_)} rc={rc}")
        if h.check and rc != 0:
            raise ControlError(f"{cfg.arch_upper}: hook {' '.join(h.exec_)} failed rc={rc}: {out[-2000:]}")
        return out

    def _shared_script(self, name: str) -> Path:
        return self.state / "archs" / name / "control.sh"

    def execute(self) -> int:
        # raises SessionGuardRefused / CloudflarePlanRefused before RUN_IN_PROGRESS or any control.sh is touched
        self._session_guard("preflight")
        self._cloudflare_preflight()
        marker = RunMarker(self.state)
        # raises MarkerExists (another run) or SharedSourceBusy (a *_WINDOW outlasted the wait)
        _, self.lock = acquire_exclusive(
            marker,
            self.label,
            self.base_run_id,
            self.opts.agent_title,
            wait_s=self.opts.window_wait_s,
            poll_s=self.opts.window_poll_s,
            log=self.log,
        )
        if self.lock.get("waited_s"):
            try:  # time spent waiting for *_WINDOW files came off the session: check again before starting
                self._session_guard("after the shared-source wait")
            except BaseException:
                marker.release(self.base_run_id)
                raise
        self.log(f"marker acquired: {self.label} run_id={self.base_run_id} variants={self.selected}")
        first = self.selected[0]
        started: list[ArchConfig] = []
        shared_started: list[str] = []
        pre_started = False
        rc = 0
        base_env = {"SQLLB_STATE_DIR": str(self.state), "SQLLB_RUN_ID": self.base_run_id}
        try:
            members = {c.arch_upper for c in self.cfgs}
            shared = list(self.group.shared) if self.group else []
            own_scripts = {c.control_script(self.state).resolve() for c in self.cfgs}
            if self.opts.stop_others:
                for arch, script in registered_archs(self.state).items():
                    if arch in members or arch in shared or script.resolve() in own_scripts:
                        continue
                    run_control(
                        script,
                        ["stop"],
                        arch=arch,
                        timeout_s=self.lead.control.stop_timeout_s,
                        env=base_env,
                        log=self.log,
                    )
            for name in shared:
                shared_started.append(name)
                run_control(
                    self._shared_script(name),
                    ["start"],
                    arch=name,
                    timeout_s=self.lead.control.start_timeout_s,
                    env=base_env,
                    log=self.log,
                )
            pre_started = True  # from here on post_run hooks always run
            for c in self.cfgs:
                for h in c.pre_run:
                    self.run_hook(c, h, self.env_for(c, self.base_run_id, first), self.log)
            for c in self.cfgs:
                started.append(c)  # from here on, always try to stop it
                run_control(
                    c.control_script(self.state),
                    ["start"],
                    arch=c.arch_upper,
                    timeout_s=c.control.start_timeout_s,
                    env=self.env_for(c, self.base_run_id, first),
                    log=self.log,
                )
            for vname in self.selected:
                self.current = SubRun(self, vname)
                self.current.execute()
                self.completed += [m.dir for m in self.current.members]
                self.current = None
            self.log("profiles complete")
        except BaseException as exc:
            rc = 130 if isinstance(exc, KeyboardInterrupt) else 1
            self.log(f"run FAILED: {type(exc).__name__}: {exc}")
            self._write_failed(exc)
        finally:
            self._teardown(started, shared_started, pre_started, first)
            if self.teardown_errors:
                rc = rc or 1
                for line in self.teardown_errors:
                    self._append_failed(line)
            try:
                self._cloudflare_end()  # recorded, never fatal
            finally:
                removed = marker.release(self.base_run_id)
                self.log(f"marker {'removed' if removed else 'not owned / already gone'}")
        return rc

    # -- AWS SSO session guard ---------------------------------------------------------------------------
    def _session_guard(self, when: str) -> None:
        """Estimate the run and refuse it unless it ends ``run_estimate.margin_s`` before the AWS SSO session
        (``--aws-session-ends`` / SQLLB_AWS_SESSION_ENDS). Without a session end: the estimate and a WARNING."""
        members = len(self.cfgs) + (len(self.group.shared) if self.group else 0)
        est = estimate_run(
            self.lead,
            components=members,
            variants=self.selected,
            declared=self.declared,
            profiles=self.opts.profiles or list(_all_profiles()),
        )
        rec = check_session(  # raises SessionGuardRefused
            est,
            self.opts.aws_session_ends,
            margin_s=self.lead.run_estimate.margin_s,
            source=self.opts.aws_session_source,
        )
        rec["when"] = when
        self.aws_session = rec
        if rec["verdict"] == "unchecked":
            self.log(
                f"WARNING: estimated run duration {est.hours} h (ends about {rec['estimated_end_utc']}); "
                f"--aws-session-ends / {AWS_SESSION_ENV} not given, so the AWS SSO session was not checked "
                f"({WHY_NOT_AUTOMATIC}). Run `aws sso login` right before a long run and make sure the session "
                f"outlasts the estimate by at least {self.lead.run_estimate.margin_s / 60:.0f} min."
            )
        else:
            self.log(
                f"AWS SSO session guard ({when}): estimated {est.hours} h, ends about {rec['estimated_end_utc']}; "
                f"session ends {rec['session_ends_utc']} ({rec['source']}); {rec['spare_s'] / 60:.0f} min spare: ok"
            )

    # -- Cloudflare Free-plan preflight ------------------------------------------------------------------
    def _cloudflare_env(self) -> dict[str, str]:
        return {"SQLLB_STATE_DIR": str(self.state), "SQLLB_RUN_ID": self.base_run_id, "SQLLB_ARCH": self.label}

    def _cloudflare_preflight(self) -> None:
        """``status.sh plan --json`` before the run takes RUN_IN_PROGRESS. Refuses only on an explicit ``ok: false``
        (with the failing checks) or a timeout. A missing script or an unusable report is a WARNING and a caveat;
        the run goes ahead. Not run at all with --skip-cloudflare-check."""
        script = self.lead.cloudflare_script(self.state)
        if self.opts.skip_cloudflare_check:
            self.cloudflare = {"checked": False, "skipped": SKIP_FLAG, "billing": None, "script": str(script)}
            self.caveats.append(SKIP_CAVEAT)
            self.log(f"cloudflare plan check SKIPPED ({SKIP_FLAG}); recorded as a caveat")
            return
        chk = run_plan_check(
            script, timeout_s=self.lead.cloudflare.timeout_s, when="start", env=self._cloudflare_env(), log=self.log
        )
        self.log(f"cloudflare plan check (start): {chk.one_line()}")
        if chk.stdout.strip():
            self.log(f"cloudflare plan check (start) output: {chk.stdout.strip()[-4000:]}")
        if chk.refused:
            raise CloudflarePlanRefused(f"Cloudflare Free-plan preflight failed: {chk.error}.")
        self.cloudflare_start = chk
        self.cloudflare = chk.record(START_ARCHIVE)
        if chk.verdict == "unverified":
            caveat: str | None = unverified_caveat(chk)
            self.log(f"WARNING: {caveat} (pass {SKIP_FLAG} to skip the check on purpose)")
        else:
            caveat = billing_caveat(chk)
            if caveat:
                self.log(f"caveat: {caveat}")
        for c in (caveat, provenance_caveat(chk.tool)):
            if c:
                self.caveats.append(c)
        tool = chk.tool
        if tool.get("manifest"):
            self.log(
                f"cloudflare tool: installed {tool.get('installed_utc')} from {tool.get('source_commit')} "
                f"(script matches MANIFEST: {tool.get('script_matches_manifest')})"
            )

    def register_result_dir(self, d: Path) -> None:
        """Called for every result dir as it is created: archives the start-of-run Cloudflare plan check there."""
        if d in self.result_dirs:
            return
        self.result_dirs.append(d)
        if self.cloudflare_start is not None:
            write_json(d / START_ARCHIVE, self.cloudflare_start.archive())

    def _cloudflare_end(self) -> None:
        """Run the plan check again at the end. A failure is recorded (summary.json ``cloudflare_end``, a caveat,
        notes.md, the run log), never fatal."""
        if self.cloudflare.get("skipped") or self.cloudflare_start is None:
            return  # skipped: the caveat says so already
        try:
            chk = run_plan_check(
                self.lead.cloudflare_script(self.state),
                timeout_s=self.lead.cloudflare.timeout_s,
                when="end",
                env=self._cloudflare_env(),
                log=self.log,
            )
        except Exception as exc:
            chk = PlanCheck(script=str(self.lead.cloudflare_script(self.state)), when="end")
            chk.error = f"{type(exc).__name__}: {exc}"
        self.log(f"cloudflare plan check (end): {chk.one_line()}")
        rec = chk.record(END_ARCHIVE)
        caveat = None
        start = self.cloudflare_start
        if chk.refused:
            caveat = f"Cloudflare plan check at the end of the run failed (not fatal): {chk.error}"
        elif chk.verdict == "unverified":
            if start.verdict != "unverified":  # otherwise the start caveat already says so
                caveat = f"Cloudflare plan check at the end of the run could not verify the plan: {chk.warning}"
        elif start.ok and chk.billing != self.cloudflare.get("billing"):
            caveat = (
                f"Cloudflare billing status changed during the run: {self.cloudflare.get('billing')!r} at the "
                f"preflight, {chk.billing!r} at the end."
            )
        if caveat:
            self.log(f"caveat: {caveat}")

        def patch(s: dict[str, Any]) -> None:
            s["cloudflare_end"] = rec
            if caveat:
                s["caveats"] = [*(s.get("caveats") or []), caveat]
                s["notes_extra"] = [*(s.get("notes_extra") or []), caveat]  # notes.md gets the line below

        for d in self.result_dirs:
            try:
                write_json(d / END_ARCHIVE, chk.archive())
                _patch_summary(d, patch)
                notes = d / "notes.md"
                if caveat and notes.exists():
                    with notes.open("a", encoding="utf-8") as fh:
                        fh.write(f"- {caveat}\n")
            except Exception as exc:
                self.log(f"could not record the end-of-run Cloudflare check in {d}: {exc}")

    def _teardown(self, started: list[ArchConfig], shared_started: list[str], pre_started: bool, first: str) -> None:
        if self.current is not None:
            self.current.cleanup()
            self.current.summarize_after_failure()
        for c in reversed(started):
            try:
                run_control(
                    c.control_script(self.state),
                    ["stop"],
                    arch=c.arch_upper,
                    timeout_s=c.control.stop_timeout_s,
                    env=self.env_for(c, self.base_run_id, first),
                    log=self.log,
                )
            except Exception as exc:
                self.teardown_errors.append(f"Teardown: `control.sh stop` for {c.arch_upper} failed: {exc}")
        for name in reversed(shared_started):
            try:
                run_control(
                    self._shared_script(name),
                    ["stop"],
                    arch=name,
                    timeout_s=self.lead.control.stop_timeout_s,
                    env={"SQLLB_STATE_DIR": str(self.state), "SQLLB_RUN_ID": self.base_run_id},
                    log=self.log,
                )
            except Exception as exc:
                self.teardown_errors.append(f"Teardown: `control.sh stop` for shared {name} failed: {exc}")
        self._restore_schema(first)
        if pre_started:
            for c in self.cfgs:
                for h in c.post_run:
                    try:
                        self.run_hook(c, h, self.env_for(c, self.base_run_id, self.selected[-1]), self.log)
                    except Exception as exc:
                        self.teardown_errors.append(f"Teardown: post_run hook for {c.arch_upper} failed: {exc}")
        self._record_capture_end()

    def _admin_connect(self) -> Callable[[], Any]:
        params = source_params(
            self.lead, self.resolver, side="local", database="master", admin=True, appname="sqllb-capture"
        )
        return lambda: mssql_connect(params, autocommit=True)

    def _restore_schema(self, first: str) -> None:
        sc = self.schema_change
        if sc is None or not (sc.applied or sc.v2_created):
            return
        if not self.lead.profiles.schema_change.revert:
            self.teardown_errors.append("schema_change.revert is false: the source still has the schema change")
            return
        try:
            res = sc.restore()
            self.log(f"schema change restored: {json.dumps(res.get('verify'))}")
            if not (res.get("verify") or {}).get("ok"):
                self.teardown_errors.append(f"schema-change restore verification failed: {res.get('verify')}")
            for c in self.cfgs:
                if c.control.schema_revert_hook:
                    self.run_hook(c, c.control.schema_revert_hook, self.env_for(c, self.base_run_id, first), self.log)
        except Exception as exc:
            res = {"error": f"{type(exc).__name__}: {exc}"}
            self.teardown_errors.append(f"schema-change restore failed: {exc}; run `sqllb-bench schema-restore`")
        res["steps"] = sc.log

        def patch(summary: dict[str, Any]) -> None:
            _set_profile_field(summary, "schema_change", "restore", res)

        for d in self.schema_change_dirs:
            _patch_summary(d, patch)

    def _record_capture_end(self) -> None:
        try:
            conn = self._admin_connect()()
            try:
                st = read_capture_state(conn, self.lead.source.cdc_database, self.lead.source.ct_database)
            finally:
                conn.close()
        except Exception as exc:
            st = {"error": f"{type(exc).__name__}: {exc}"}
        dirs = list(self.completed) or ([m.dir for m in self.current.members] if self.current else [])
        for d in dirs:
            _patch_summary(d, lambda s: s.__setitem__("capture_state_end", st))

    def _failed_dirs(self) -> list[Path]:
        if self.current is not None:
            return [m.dir for m in self.current.members]
        if self.completed:
            return self.completed[-len(self.cfgs) :]
        out = []
        for c in self.cfgs:
            d = self.state / "results" / c.arch_upper / self.base_run_id
            d.mkdir(parents=True, exist_ok=True)
            self.register_result_dir(d)
            out.append(d)
        return out

    def _write_failed(self, exc: BaseException) -> None:
        tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-6000:]
        stage = self.current.stage if self.current else "setup"
        done = [p.name for p in self.completed] or "none"
        text = (
            f"# FAILED: {self.label} run {self.base_run_id}\n\n"
            f"- When: {fmt_utc(utcnow())}\n- Stage: {stage}\n- Cause: `{type(exc).__name__}: {exc}`\n"
            f"- Variants selected: {self.selected}; completed result dirs: {done}\n\n"
            "Cleanup performed: probe tasks stopped, architecture(s) stopped via control.sh, schema change restored "
            "if profile 7 had started, post_run hooks run, run marker removed (see run log for cleanup errors).\n\n"
            f"```\n{tb}\n```\n"
        )
        for d in self._failed_dirs():
            (d / "FAILED.md").write_text(text, encoding="utf-8")
        if self.current is not None:
            try:
                self.current.write_partial(status="failed", error=f"{type(exc).__name__}: {exc}")
            except Exception as e2:
                self.log(f"could not write partial summary: {e2}")

    def _append_failed(self, line: str) -> None:
        for d in self._failed_dirs():
            p = d / "FAILED.md"
            if not p.exists():
                p.write_text(f"# FAILED (teardown): {self.label} run {self.base_run_id}\n", encoding="utf-8")
            with p.open("a", encoding="utf-8") as fh:
                fh.write(f"\n- {line}\n")


def _patch_summary(d: Path, fn: Callable[[dict[str, Any]], None]) -> None:
    p = d / "summary.json"
    if not p.exists():
        return
    s = json.loads(p.read_text())
    fn(s)
    write_json(p, s)


def _set_profile_field(s: dict[str, Any], profile: str, key: str, value: Any) -> None:
    for p in s.get("profiles", []):
        if p.get("name") == profile:
            p.setdefault(profile, {})[key] = value


# --------------------------------------------------------------------------------------------- members ---


class Member:
    """One architecture inside a sub-run: its own target, probe agent, CU timeline and result directory."""

    def __init__(self, sr: SubRun, cfg: ArchConfig, index: int) -> None:
        self.sr = sr
        self.cfg = cfg
        self.index = index
        self.arch = cfg.arch
        self.dir = sr.o.state / "results" / cfg.arch_upper / sr.run_id
        if self.dir.exists() and any(self.dir.iterdir()):
            raise RunAborted(f"results dir {self.dir} already exists and is not empty")
        self.dir.mkdir(parents=True, exist_ok=True)
        sr.o.register_result_dir(self.dir)  # cloudflare_plan.json
        self.log = Logger(self.dir / "run.log", sr.o.echo)
        self.env = sr.o.env_for(cfg, sr.run_id, sr.variant)
        self.manager: Any = None
        self.timeline: Any = None
        self.runner: ProbeRunner | None = None
        self.session: SessionHandle | None = None
        self.target_host: str | None = None
        self.preflight: dict[str, Any] = {}
        self.lakebase_config: dict[str, Any] = {}
        self.entries: list[dict[str, Any]] = []
        self.extra_notes: list[str] = []
        self.rtt: dict[str, Any] = {}
        self.final_status: dict[str, Any] = {}
        self.warmup: dict[str, Any] = {}  # summary.json "warmup" (this variant)
        self.ended_utc = ""

    # connections
    def tgt_connect(self) -> Callable[[], Any]:
        params = target_params(self.cfg, self.sr.o.resolver, host=self.target_host, appname="sqllb-reconcile")
        return lambda: pg_connect(params)

    def reconciler(self) -> Reconciler:
        t = self.cfg.target
        wl = self.sr.workload
        return Reconciler(
            self.sr.src_connect(self.cfg.source_database),
            self.tgt_connect(),
            source_schema=self.cfg.source.db_schema,
            target_schema=t.db_schema,
            table_names={
                "probe": (self.cfg.source.probe_table, t.probe_table),
                "orders": (self.cfg.source.orders_table, t.orders_table),
            },
            precision=self.cfg.reconcile.timestamp_precision,
            log=self.log,
            scope=RunScope(run_id=self.sr.run_id, orders_floor=wl.touch_floor if wl else None),
        )

    # agent
    def set_phase(self, label: str, *, probing: bool = True, lakebase_connected: bool = True) -> None:
        assert self.session is not None
        self.session.set(phase=label, probing=probing, lakebase_connected=lakebase_connected)
        self.log(f"phase -> {label} (probing={probing}, lakebase_connected={lakebase_connected})")

    def alive(self) -> bool:
        return self.runner is not None and self.runner.alive()

    def sync(self, timeout_s: float = 60) -> dict[str, Any]:
        assert self.session is not None
        want = self.session.control.seq
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self.session.status() or {}
            if int(st.get("control_seq") or 0) >= want:
                return st
            if st.get("state") == "FAILED":
                raise RunAborted(f"{self.arch}: probe agent failed: {st.get('error')}")
            if self.runner and not self.runner.alive():
                raise RunAborted(f"{self.arch}: probe agent exited unexpectedly")
            time.sleep(0.5)
        raise RunAborted(f"{self.arch}: probe agent did not apply control seq {want} within {timeout_s:.0f}s")

    def command(self, action: Any, **args: Any) -> str:
        assert self.session is not None
        return self.session.command(action, **args)

    def wait(self, cid: str, timeout_s: float) -> dict[str, Any]:
        assert self.session is not None
        return self.session.wait_result(cid, timeout_s, alive=self.alive)

    def control(self, args: list[str], timeout_s: float | None = None) -> str:
        res = run_control(
            self.cfg.control_script(self.sr.o.state),
            args,
            arch=self.cfg.arch_upper,
            timeout_s=timeout_s or self.cfg.control.start_timeout_s,
            env=self.env,
            log=self.log,
        )
        return res.output


# --------------------------------------------------------------------------------------------- sub-run ---


class SubRun:
    """One full pass of the selected profiles at one variant, for one arch or all members of a group."""

    def __init__(self, orch: RunOrchestrator, variant: str) -> None:
        self.o = orch
        self.lead = orch.lead
        self.variant = variant
        self.vspec = self.lead.resolved_variants()[variant]
        self.run_id = orch.base_run_id if len(orch.declared) == 1 else f"{orch.base_run_id}-{variant}"
        self.stage = "init"
        self.members = [Member(self, c, i) for i, c in enumerate(orch.cfgs)]
        requested = orch.opts.profiles or list(_all_profiles())
        self.profiles, self.skip_reason = plan_profiles(requested, variant, orch.declared)
        self.started_utc = fmt_utc(utcnow())
        self.workload: Workload | None = None
        self.writers: SourceWriters | None = None
        self.pi_actual: int | None = None
        self.capture_state: dict[str, Any] = {}
        self._cleaned = False
        self.log = (
            self.members[0].log
            if len(self.members) == 1
            else Logger(orch.state / "logs" / f"run-{orch.label}-{self.run_id}.log", orch.echo)
        )

    @property
    def cfg(self) -> ArchConfig:
        return self.lead

    def each(self, fn: Callable[[Member], Any]) -> dict[str, Any]:
        return dict(zip([m.arch for m in self.members], parallel(self.members, fn), strict=True))

    def src_connect(self, database: str, admin: bool = False) -> Callable[[], Any]:
        params = source_params(
            self.lead, self.o.resolver, side="local", database=database, admin=admin, appname="sqllb-workload"
        )
        return lambda: mssql_connect(params, autocommit=True)

    def new_writers(self) -> SourceWriters:
        dbs = [self.lead.source.cdc_database, self.lead.source.ct_database]
        return SourceWriters({db: self.src_connect(db) for db in dbs})

    def phase(self, label: str, *, probing: bool = True, lakebase_connected: bool = True) -> None:
        for m in self.members:
            m.set_phase(label, probing=probing, lakebase_connected=lakebase_connected)

    def sync(self, timeout_s: float = 60) -> None:
        for m in self.members:
            m.sync(timeout_s)

    def agent_alive(self) -> bool:
        return all(m.alive() for m in self.members)

    # -- setup ---------------------------------------------------------------------------------------
    def setup(self) -> None:
        cfg = self.lead
        self.stage = "setup:variant"
        for m in self.members:
            for h in m.cfg.resolved_variants()[self.variant].commands:
                self.o.run_hook(m.cfg, h, m.env, m.log)

        self.stage = "setup:capture"
        if self.vspec.pollinginterval_s is not None:
            from .polling import set_polling_interval  # noqa: PLC0415

            conn = self.o._admin_connect()()
            try:
                self.pi_actual = set_polling_interval(conn, self.vspec.pollinginterval_s, cfg.source.cdc_database)
            finally:
                conn.close()
            self.log(f"pollinginterval requested={self.vspec.pollinginterval_s} in effect={self.pi_actual}")
            if self.pi_actual != self.vspec.pollinginterval_s:
                raise RunAborted(f"pollinginterval is {self.pi_actual}, wanted {self.vspec.pollinginterval_s}")
        self.capture_state = self.capture_gate("setup")
        if self.pi_actual is None:
            jobs = [r for r in self.capture_state.get("cdc_jobs", []) if r.get("job_type") == "capture"]
            self.pi_actual = int(jobs[0]["pollinginterval"]) if jobs else None

        self.stage = "setup:lakebase"
        for m in self.members:
            self._setup_target(m)

        self.stage = "setup:probe-agent"
        for m in self.members:
            self._start_agent(m)
        self.stage = "setup:preflight"
        self.each(self._preflight)

        self.stage = "setup:workload"
        self.writers = self.new_writers()
        self.workload = Workload(
            self.writers,
            schema=cfg.source.db_schema,
            table=cfg.source.orders_table,
            batch_interval_ms=cfg.workload.batch_interval_ms,
            seed=cfg.workload.seed,
            note_unicode=cfg.workload.note_unicode,
            log=WorkloadLog(self.members[0].dir / "workload.log"),
        )
        self.workload.init_state()

    def capture_gate(self, when: str) -> dict[str, Any]:
        """Read the source capture state and stop the run if it is not what this arch needs (contract §9; see
        ``check_capture_state``). Called in setup and again right before every profile."""
        cfg = self.lead
        conn = self.o._admin_connect()()
        try:
            st = read_capture_state(
                conn, cfg.source.cdc_database, cfg.source.ct_database, cfg.source.db_schema, cfg.source.orders_table
            )
        finally:
            conn.close()
        problems = check_capture_state(
            st,
            cfg.effective_capture_agent,
            cfg.source.cdc_database,
            cfg.source.ct_database,
            cfg.profiles.schema_change.column,
            cfg.source.orders_table,
        )
        self.log(f"capture gate ({when}): captured_by={st.get('captured_by')} problems={problems}")
        if problems:
            raise RunAborted(f"capture-state gate ({when}): " + "; ".join(problems))
        return st

    def _setup_target(self, m: Member) -> None:
        cfg = m.cfg
        if cfg.target.kind == "lakebase":
            from .lakebase import CuTimeline, LakebaseManager  # noqa: PLC0415

            m.manager = self.o.manager_factory() if self.o.manager_factory else LakebaseManager(cfg.databricks_profile)
            chk = m.manager.check_endpoint(cfg.target.endpoint_name)
            m.lakebase_config = {
                "endpoint": chk.endpoint,
                "min_cu": chk.min_cu,
                "max_cu": chk.max_cu,
                "suspend_timeout_s": chk.suspend_timeout_s,
                "check": chk.detail,
            }
            if not chk.ok:
                m.extra_notes.append(f"Lakebase endpoint config differs from the contract: {chk.detail}")
            m.target_host = cfg.target.host or m.manager.endpoint_host(cfg.target.endpoint_name)
            m.timeline = CuTimeline(m.manager, cfg.target.endpoint_name, interval_s=5)
            m.timeline.start()
        else:
            m.target_host = cfg.target.host

    def _start_agent(self, m: Member) -> None:
        cfg = m.cfg
        kind = self.o.runner_kind
        if kind == "ecs":
            outputs: HarnessOutputs | None = HarnessOutputs.load(cfg.harness_outputs(self.o.state))
            assert outputs is not None
            uri = f"s3://{outputs.results_bucket}/sessions/{cfg.arch_upper}/{self.run_id}/"
            store = open_store(uri, region=outputs.region, profile=cfg.aws_profile)
            src_host, src_port = cfg.source.host, cfg.source.port
        else:
            outputs = None
            uri = f"file://{self.o.state / 'sessions' / cfg.arch_upper / self.run_id}"
            store = open_store(uri)
            src_host, src_port = cfg.source.local_host, cfg.source.local_port
        assert m.target_host and cfg.target.user is not None and cfg.target.password is not None
        spec = AgentSpec(
            run_id=self.run_id,
            arch=cfg.arch,
            harness_version=harness_version(),
            probe_id_base=int(time.time()) * 1_000_000 + m.index * 100_000,
            probe=cfg.probe,
            region=cfg.region,
            source=SourceConn(
                host=src_host,
                port=src_port,
                database=cfg.source_database,
                user=cfg.source.user,
                password=cfg.source.password,
                schema=cfg.source.db_schema,
                probe_table=cfg.source.probe_table,
            ),
            target=TargetConn(
                host=m.target_host,
                port=cfg.target.port,
                database=cfg.target.database,
                user=cfg.target.user,
                password=cfg.target.password,
                schema=cfg.target.db_schema,
                probe_table=cfg.target.probe_table,
                orders_table=cfg.target.orders_table,
                sslmode=cfg.target.sslmode,
            ),
            flush_interval_s=30 if kind == "ecs" else 2,
            control_poll_s=1.0 if kind == "ecs" else 0.2,
            heartbeat_s=5 if kind == "ecs" else 0.5,
        )
        m.session = SessionHandle(store)
        m.session.write_spec(spec)
        if self.o.runner_factory:
            m.runner = self.o.runner_factory(kind)
        elif kind == "ecs":
            assert outputs is not None
            m.runner = EcsProbeRunner(outputs, aws_profile=cfg.aws_profile, arch=cfg.arch, run_id=self.run_id)
        else:
            m.runner = LocalProbeRunner(self.o.resolver)
        ref = m.runner.start(uri)
        m.log(f"probe agent started ({kind}): {ref} session={uri}")

    def _preflight(self, m: Member) -> None:
        cfg = m.cfg
        assert m.session is not None and m.runner is not None
        if isinstance(m.runner, EcsProbeRunner):
            m.runner.wait_running(cfg.runner.task_start_timeout_s)
        poll = 1.0 if self.o.runner_kind == "ecs" else 0.2
        st = m.session.wait_state(
            {"READY", "RUNNING"}, timeout_s=cfg.runner.task_start_timeout_s, poll_s=poll, alive=m.alive
        )
        deadline = time.monotonic() + 120
        while (st.get("rtt_samples_ok") or 0) < 3 and time.monotonic() < deadline:
            time.sleep(1.0)
            st = m.session.status() or st
        m.preflight = {
            "agent_state": st.get("state"),
            "rtt_samples_ok": st.get("rtt_samples_ok"),
            "rtt_last_ms": st.get("rtt_last_ms"),
            "sqlserver_select1": (st.get("rtt_samples_ok") or 0) > 0,
            "lakebase_query": True,
        }
        if (st.get("rtt_samples_ok") or 0) < 1:
            raise RunAborted(f"{m.arch} preflight: no successful SELECT 1 from the probe agent: {st}")
        if cfg.check_nlb_health:
            m.preflight["nlb"] = self._nlb_health(cfg)
        m.log(f"preflight ok: {m.preflight}")

    def _nlb_health(self, cfg: ArchConfig) -> dict[str, Any]:
        """Target health of the SQL Server NLB (found by the DNS name in the shared-network outputs)."""
        import boto3  # noqa: PLC0415

        out_p = self.o.state / "outputs" / "shared-network.json"
        try:
            raw = json.loads(out_p.read_text())
            dns = (raw.get("sqlserver_nlb_dns") or {}).get("value")
            if not dns:
                return {"checked": False, "reason": "no sqlserver_nlb_dns in shared-network outputs"}
            elb = boto3.Session(profile_name=cfg.aws_profile, region_name=cfg.region).client("elbv2")
            lbs = [lb for lb in elb.describe_load_balancers()["LoadBalancers"] if lb["DNSName"] == dns]
            if not lbs:
                return {"checked": False, "reason": f"NLB {dns} not found"}
            states: list[str] = []
            for tg in elb.describe_target_groups(LoadBalancerArn=lbs[0]["LoadBalancerArn"])["TargetGroups"]:
                h = elb.describe_target_health(TargetGroupArn=tg["TargetGroupArn"])
                states += [d["TargetHealth"]["State"] for d in h["TargetHealthDescriptions"]]
            if "healthy" not in states:
                raise RunAborted(f"NLB target not healthy: {states}")
            return {"checked": True, "nlb": dns, "states": states}
        except RunAborted:
            raise
        except Exception as exc:
            return {"checked": False, "reason": f"{type(exc).__name__}: {exc}"}

    def quiesce(self, label: str) -> dict[str, dict[str, Any]]:
        """Stop probe writes, wait for the agents to acknowledge (after that no new write can start), then let
        in-flight probes land. Any still pending after ``probe.drain_timeout_s`` are recorded as timed out."""
        self.phase(label, probing=False, lakebase_connected=True)
        self.sync()

        def drain(m: Member) -> dict[str, Any]:
            assert m.session is not None
            t0 = time.monotonic()
            st = m.session.status() or {}
            pending0 = int(st.get("pending") or 0)
            deadline = t0 + m.cfg.probe.drain_timeout_s
            while int(st.get("pending") or 0) > 0 and time.monotonic() < deadline:
                if not m.alive():
                    raise RunAborted(f"{m.arch}: probe agent exited while draining")
                time.sleep(0.5 if self.o.runner_kind == "local" else 2.0)
                st = m.session.status() or st
            expired = 0
            if int(st.get("pending") or 0) > 0:
                r = m.wait(m.command("expire_pending"), 120)
                expired = int(r.get("expired") or 0)
                m.extra_notes.append(
                    f"{label}: {expired} probe(s) still in flight after "
                    f"{m.cfg.probe.drain_timeout_s:.0f}s were recorded as timed out"
                )
                st = m.sync() or st
            return {
                "drained_s": round(time.monotonic() - t0, 2),
                "pending_at_stop": pending0,
                "expired": expired,
                "probe_writes_so_far": int(st.get("issued") or 0),
            }

        return self.each(drain)

    # -- main ----------------------------------------------------------------------------------------
    def warmup(self) -> None:
        """Warm-up (per variant, after ``control.sh start`` and the variant's ``commands``, before the first measured
        profile): each member's agent writes ``warmup.rows`` probe inserts through the normal probe path and waits
        for each to be visible, so a pipeline's one-off first-change cost is not counted in profile 1. The rows are
        flagged warmup=1 in latencies.csv and left out of every stat and of ``changes``. A row that is not visible
        within ``warmup.timeout_s`` fails the variant at stage ``warmup``."""
        self.stage = "warmup"

        def run(m: Member) -> None:
            w = m.cfg.warmup
            if not w.enabled:
                m.warmup = {"enabled": False}
                m.log("warm-up disabled (warmup.enabled: false): the first change after start lands in profile 1")
                return
            m.set_phase("warmup", probing=False, lakebase_connected=True)
            cid = m.command("warmup", rows=w.rows, interval_s=w.interval_s, timeout_s=w.timeout_s, label="warmup")
            # The agent enforces timeout_s itself; this only guards against a lost command result.
            r = m.wait(cid, w.timeout_s + w.rows * w.interval_s + 180)
            m.warmup = {
                "rows": r.get("rows"),
                "first_visible_ms": r.get("first_visible_ms"),
                "max_visible_ms": r.get("max_visible_ms"),
                "enabled": True,
                "complete": bool(r.get("ok") and r.get("complete")),
                **{
                    k: r.get(k)
                    for k in (
                        "rows_requested",
                        "interval_s",
                        "timeout_s",
                        "started_utc",
                        "ended_utc",
                        "elapsed_s",
                        "write_attempts_failed",
                        "probes",
                    )
                },
            }
            if r.get("error"):
                m.warmup["error"] = r.get("error")
            m.log(
                f"warm-up: {m.warmup['rows']}/{w.rows} rows visible, first {m.warmup['first_visible_ms']} ms, "
                f"max {m.warmup['max_visible_ms']} ms in {r.get('elapsed_s')} s"
            )
            if not m.warmup["complete"]:
                raise RunAborted(f"{m.arch}: warm-up failed: {r.get('error')}")

        self.each(run)

    def pre_profile_warm(self, name: str) -> dict[str, dict[str, Any]]:
        """Right before profile ``name`` (never coldstart, never inside a profile): read each Lakebase member's
        endpoint state with get-endpoint (``LakebaseManager.endpoint_state``; never get-synced-table, which wakes the
        compute). A member whose compute is IDLE gets a ``pre_profile_warmup.rows``-row warm-up through its probe
        agent (flagged warmup=1, excluded from every stat and from ``changes``). Returns ``pre_profile_state`` per
        member; a failed warm-up is recorded and noted, not fatal."""

        def one(m: Member) -> dict[str, Any]:
            w = m.cfg.pre_profile_warmup
            rec: dict[str, Any] = {"checked_utc": fmt_utc(utcnow())}
            if name == "coldstart" or name in w.skip_profiles or not w.enabled:
                return {**rec, "action": "skipped", "reason": "coldstart" if name == "coldstart" else "config"}
            if m.cfg.target.kind != "lakebase" or m.manager is None:
                return {**rec, "current_state": None, "action": "none", "reason": "target is not a Lakebase project"}
            try:
                st = m.manager.endpoint_state(m.cfg.target.endpoint_name)
            except Exception as exc:
                return {**rec, "current_state": None, "action": "none", "error": f"{type(exc).__name__}: {exc}"}
            rec |= {"current_state": st.get("current_state"), "pending_state": st.get("pending_state") or None}
            if rec["current_state"] != "IDLE":
                return {**rec, "action": "none"}
            m.set_phase(f"prewarm_{name}", probing=False, lakebase_connected=True)
            m.sync()
            label = f"prewarm_{name}"
            cid = m.command("warmup", rows=w.rows, interval_s=0, timeout_s=w.timeout_s, label=label)
            r = m.wait(cid, w.timeout_s + 180)
            rec["action"] = "warmup"
            rec["warmup"] = {
                "label": label,
                "rows_requested": r.get("rows_requested"),
                "rows": r.get("rows"),
                "complete": bool(r.get("ok") and r.get("complete")),
                "first_visible_ms": r.get("first_visible_ms"),
                "elapsed_s": r.get("elapsed_s"),
                "error": r.get("error"),
            }
            if rec["warmup"]["complete"]:
                m.log(f"pre-profile {name}: compute was IDLE; {w.rows}-row warm-up visible in {r.get('elapsed_s')} s")
            else:
                msg = f"{name}: pre-profile warm-up (compute was IDLE) did not complete: {r.get('error')}"
                m.extra_notes.append(msg)
                m.log(msg)
            return rec

        out = self.each(one)
        self.log(f"pre-profile {name}: " + json.dumps({a: r.get("current_state") for a, r in out.items()}))
        return out

    def execute(self) -> None:
        self.setup()
        self.warmup()
        if self.skip_reason:
            self.log(f"profiles: {self.profiles} ({self.skip_reason})")
        for name in self.profiles:
            # Contract §9 gate again, right before the profile: X3 or another build may have changed the shared
            # source since setup (published bench_cdc, stopped the capture job, ...).
            self.stage = f"capture-gate:{name}"
            gate = self.capture_gate(f"before {name}")
            self.stage = f"pre-profile:{name}"
            warm = self.pre_profile_warm(name)
            self.stage = f"profile:{name}"
            self.log(f"=== profile {name} (variant {self.variant}) ===")
            by_arch = PROFILES[name](self)
            for arch, e in by_arch.items():
                e["captured_by"] = gate.get("captured_by")
                e["capture_checked_utc"] = gate.get("checked_utc")
                if arch in warm:
                    e["pre_profile_state"] = warm[arch]
            reconcile = any(e.pop("reconcile", True) for e in by_arch.values())
            # Probes stop at the end of every profile: nothing writes to the source while the reconciler waits for
            # the target to settle, and every probe write belongs to the profile that issued it.
            self.stage = f"quiesce:{name}"
            for arch, q in self.quiesce(f"{name}:settle").items():
                by_arch[arch]["quiesce"] = q
            if reconcile:
                self.stage = f"reconcile:{name}"

                def rec(m: Member) -> dict[str, Any]:
                    r = m.cfg.reconcile
                    res = m.reconciler().settle_and_reconcile(
                        settle_timeout_s=r.settle_timeout_s, poll_s=r.settle_poll_s, stable_s=r.stable_mismatch_s
                    )
                    return res.correctness()

                for arch, corr in self.each(rec).items():
                    by_arch[arch]["correctness"] = corr
            for m in self.members:
                m.entries.append(by_arch[m.arch])
                c = by_arch[m.arch].get("correctness") or {}
                m.log(f"reconcile {name}: {json.dumps({k: v for k, v in c.items() if k != 'tables'})}")
                self.write_partial_member(m, status="running")
        self.finish()
        self.stage = "variant:reset"
        for m in self.members:
            for h in m.cfg.resolved_variants()[self.variant].reset_commands:
                self.o.run_hook(m.cfg, h, m.env, m.log)

    def finish(self) -> None:
        self.stage = "collect:probe-agent"

        def stop_agent(m: Member) -> None:
            assert m.session is not None and m.runner is not None
            m.session.set(stop=True, probing=False, lakebase_connected=True)
            try:
                m.session.wait_state({"DONE", "FAILED"}, timeout_s=m.cfg.probe.drain_timeout_s + 300, alive=None)
            except TimeoutError as exc:
                m.extra_notes.append(f"Probe agent did not finish cleanly: {exc}")
            m.runner.wait_exit(300)
            self._download_outputs(m)

        self.each(stop_agent)
        ended = fmt_utc(utcnow())
        for m in self.members:
            m.ended_utc = ended
            self._stop_timeline(m)
        self.stage = "collect:results"
        self._copy_workload_log()
        for m in self.members:
            self._metrics(m)
            summary = self._summary(m, status="complete")
            # every derived value comes from the files in m.dir, by the same code as `sqllb-bench summarize`
            derive_summary(summary, load_inputs(m.dir, summary), via="run", harness=harness_version())
            self.stage = "collect:cost"
            summary["cost"], detail = self._cost(m)
            summary["notes_extra"] = self.member_notes(m)  # _cost may have added a note
            write_json(m.dir / "cost_detail.json", detail)
            write_json(m.dir / "summary.json", summary)
            (m.dir / "notes.md").write_text(render_notes(summary), encoding="utf-8")
            m.log(f"results written to {m.dir}")
        self.stage = "done"
        self._cleaned = True
        self._close_writers()

    # -- outputs -------------------------------------------------------------------------------------
    def _download_outputs(self, m: Member) -> None:
        if m.session is None:
            return
        for name in ("latencies.csv", "rtt.csv", "events.csv"):
            text = m.session.store.get_text(name)
            if text is not None:
                (m.dir / name).write_text(text, encoding="utf-8")
        status = m.session.status()
        if status:
            m.final_status = status
            write_json(m.dir / "agent_status.json", status)
        results = {}
        for cmd in m.session.control.commands:
            r = m.session.result(cmd.id)
            if r:
                results[cmd.id] = r
        if results:
            write_json(m.dir / "agent_commands.json", results)

    def _stop_timeline(self, m: Member) -> None:
        if m.timeline is not None:
            m.timeline.stop()
            (m.dir / "cu_timeline.csv").write_text(m.timeline.to_csv(), encoding="utf-8")
        elif not (m.dir / "cu_timeline.csv").exists():
            from .lakebase import cu_timeline_csv  # noqa: PLC0415

            (m.dir / "cu_timeline.csv").write_text(cu_timeline_csv([]), encoding="utf-8")

    def _copy_workload_log(self) -> None:
        """The group's one workload.log (lead member's dir) into every other member's dir."""
        shared_log = self.members[0].dir / "workload.log"
        for m in self.members[1:]:
            if shared_log.exists():
                shutil.copy2(shared_log, m.dir / "workload.log")

    def member_notes(self, m: Member) -> list[str]:
        """notes.md lines beyond the generated ones (summary.json ``notes_extra``, kept by summarize)."""
        notes = [*self.o.caveats, *m.extra_notes]
        if self.skip_reason:
            notes.append(f"Profile 7 skipped in this variant: {self.skip_reason}.")
        return notes

    def summarize_after_failure(self) -> None:
        """After a failed variant's outputs were saved (cleanup): derive its stats and notes.md from them, as
        ``sqllb-bench summarize`` would. Best-effort; never raises."""
        try:
            self._copy_workload_log()
        except Exception as exc:
            self.log(f"after failure: could not copy workload.log: {exc}")
        for m in self.members:
            try:
                summarize_dir(m.dir, harness=harness_version(), via="run (after failure)")
                m.log(f"after failure: stats and notes.md derived from {m.dir}")
            except Exception as exc:
                m.log(f"after failure: could not derive stats: {type(exc).__name__}: {exc}")

    def _metrics(self, m: Member) -> None:
        if not m.cfg.metrics.cloudwatch:
            return
        from .metrics import collect  # noqa: PLC0415

        windows = {
            e["name"]: (e["started_utc"], e["ended_utc"])
            for e in m.entries
            if e.get("started_utc") and e.get("ended_utc")
        }
        try:
            per, text, errors = collect(m.cfg.metrics.cloudwatch, windows, m.env, m.cfg.region, m.cfg.aws_profile)
        except Exception as exc:
            m.extra_notes.append(f"CloudWatch metrics not collected: {type(exc).__name__}: {exc}")
            return
        if text:
            (m.dir / "metrics.csv").write_text(text, encoding="utf-8")
        for e in m.entries:
            if e["name"] in per:
                e["metrics"] = per[e["name"]]
        m.extra_notes += [f"CloudWatch metric: {err}" for err in errors]

    def _summary(self, m: Member, status: str, error: str | None = None) -> dict[str, Any]:
        s: dict[str, Any] = {
            "arch": m.cfg.arch_upper,
            "run_id": self.run_id,
            "status": status,
            "started_utc": self.started_utc,
            "ended_utc": m.ended_utc or fmt_utc(utcnow()),
            "capture": m.cfg.capture,
            "capture_agent": m.cfg.effective_capture_agent,
            "captured_by": self.capture_state.get("captured_by"),
            "pollinginterval_s": self.pi_actual if m.cfg.capture == "cdc" else None,
            "variant": self.variant,
            "variant_spec": self.vspec.model_dump(mode="json", by_alias=True),
            "variants_declared": self.o.declared,
            "group": self.o.group.model_dump() if self.o.group else None,
            "lakebase_project": m.cfg.target.lakebase_project,
            "lakebase_config": m.lakebase_config,
            "harness_version": harness_version(),
            "probe_runner": self.o.runner_kind,
            "rtt_ms": m.rtt or {"p50": None, "p95": None, "p99": None},
            "host": host_info(),
            "preflight": {**m.preflight, "cloudflare": self.o.cloudflare, "aws_session": self.o.aws_session},
            "capture_state": self.capture_state,
            "warmup": m.warmup,
            "shared_source_lock": self.o.lock,
            "profiles": m.entries,
            "profiles_skipped": {"schema_change": self.skip_reason} if self.skip_reason else {},
            **self.change_counts(),
            "caveats": [*m.cfg.caveats, *self.o.caveats],
            "notes_extra": self.member_notes(m),
        }
        if error:
            s["error"] = error
        return s

    def _cost(self, m: Member) -> tuple[dict[str, Any], dict[str, Any]]:
        from .cost import collect_cost  # noqa: PLC0415

        cold = next((e for e in m.entries if e["name"] == "coldstart"), None)
        suspends = None
        if cold and isinstance(cold.get("coldstart"), dict):
            suspends = (cold["coldstart"].get("suspendability") or {}).get("suspended")
        changes = int(self.change_counts()["changes"])
        try:
            return collect_cost(
                m.cfg, start_utc=self.started_utc, end_utc=m.ended_utc, changes=changes, suspends=suspends
            )
        except Exception as exc:
            m.extra_notes.append(f"Cost collection failed: {type(exc).__name__}: {exc}")
            return (
                {
                    "window_hours": None,
                    "databricks_usd": None,
                    "aws_usd": None,
                    "method": f"failed: {exc}",
                    "per_hour_idle_usd": None,
                    "per_million_changes_usd": None,
                    "per_month_steady_usd": None,
                },
                {},
            )

    def change_counts(self) -> dict[str, Any]:
        """Every row change written to the source during this sub-run's measured profiles: all workload rows plus
        every committed probe write of every member's agent (all of them flow through each member's pipeline),
        regardless of whether the probe later became visible. Warm-up writes are not changes; they are reported
        separately in the breakdown."""
        workload = self.workload.total_changes if self.workload else 0
        status = {m.arch: m.final_status or (m.session.status() if m.session else None) or {} for m in self.members}
        probes = {a: int(st.get("issued") or 0) for a, st in status.items()}
        failed = {a: int(st.get("write_attempts_failed") or 0) for a, st in status.items()}
        warm = {a: int(st.get("warmup_issued") or 0) for a, st in status.items()}
        return {
            "changes": workload + sum(probes.values()),
            "changes_breakdown": {
                "workload_rows": workload,
                "probe_writes": probes,
                "probe_write_attempts_failed": failed,
                "warmup_probe_writes_excluded": warm,
            },
        }

    def write_partial_member(self, m: Member, status: str, error: str | None = None) -> None:
        write_json(m.dir / "summary.json", self._summary(m, status, error))

    def write_partial(self, status: str, error: str | None = None) -> None:
        for m in self.members:
            self.write_partial_member(m, status, error)

    # -- cleanup -------------------------------------------------------------------------------------
    def _close_writers(self) -> None:
        if self.writers is not None:
            self.writers.close()
            self.writers = None

    def cleanup(self) -> None:
        """Best-effort: stop the probe agents, stop the CU timelines, close connections, save what we have."""
        if self._cleaned:
            return
        self._cleaned = True
        for m in self.members:
            try:
                if m.session is not None:
                    m.session.set(stop=True, probing=False)
            except Exception as exc:
                m.log(f"cleanup: could not signal agent stop: {exc}")
        for m in self.members:
            if m.runner is not None:
                try:
                    if m.runner.wait_exit(60) is None:
                        m.runner.stop("sqllb-bench run aborted")
                        m.runner.wait_exit(120)
                except Exception as exc:
                    m.log(f"cleanup: could not stop probe agent: {exc}")
            try:
                self._download_outputs(m)
            except Exception as exc:
                m.log(f"cleanup: could not download agent outputs: {exc}")
            try:
                self._stop_timeline(m)
            except Exception as exc:
                m.log(f"cleanup: timeline: {exc}")
        self._close_writers()


def _all_profiles() -> list[str]:
    from .config import PROFILE_ORDER  # noqa: PLC0415

    return list(PROFILE_ORDER)


# -------------------------------------------------------------------------------------------- profiles ---


def _sleep(sr: SubRun, seconds: float) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if not sr.agent_alive():
            raise RunAborted("a probe agent exited during a profile")
        time.sleep(min(1.0, max(0.0, end - time.monotonic())))


def _ack_for_db(info: dict[str, Any], db: str) -> str:
    send = parse_utc(info["send_utc"])
    ms = float(info["txn_ms"].get(db, 0.0))
    return fmt_utc(send + timedelta(milliseconds=ms))


def _seconds_between(a: str, b: str) -> float | None:
    if not a or not b:
        return None
    return round((parse_utc(b) - parse_utc(a)).total_seconds(), 3)


def _same(sr: SubRun, entry: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m.arch: copy.deepcopy(entry) for m in sr.members}


def profile_idle(sr: SubRun) -> dict[str, dict[str, Any]]:
    p = sr.lead.profiles.idle
    sr.phase("idle")
    t0 = fmt_utc(utcnow())
    _sleep(sr, p.duration_s)
    return _same(
        sr,
        {
            "name": "idle",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": 0.0,
            "notes": f"1 probe/s for {p.duration_s:.0f}s, no workload",
        },
    )


def profile_steady(sr: SubRun) -> dict[str, dict[str, Any]]:
    assert sr.workload is not None
    p = sr.lead.profiles.steady
    t0 = fmt_utc(utcnow())
    phases = []
    total_ops, total_s = 0, 0.0
    notes: list[str] = []
    for ph in p.phases:
        label = f"steady_{int(ph.rate)}"
        sr.phase(label)
        st = sr.workload.run_rate(label, ph.rate, ph.duration_s, mix=p.mix)
        total_ops += st.ops
        total_s += st.duration_s
        phases.append(
            {
                "name": label,
                "throughput_rows_s": round(st.achieved_rate, 2),
                "workload": st.summary(),
            }
        )
        if st.target_rate and st.achieved_rate < 0.95 * st.target_rate:
            notes.append(f"{label}: workload reached only {st.achieved_rate:.1f} rows/s of {st.target_rate}")
    return _same(
        sr,
        {
            "name": "steady",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(total_ops / total_s, 2) if total_s else 0.0,
            "phases": phases,
            "notes": "; ".join([f"mixed I/U/D {p.mix.insert}/{p.mix.update}/{p.mix.delete}", *notes]),
        },
    )


def profile_burst(sr: SubRun) -> dict[str, dict[str, Any]]:
    assert sr.workload is not None
    p = sr.lead.profiles.burst
    sr.phase("burst")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    cids = {
        m.arch: m.command(
            "watch_count",
            table="orders",
            lo=lo,
            hi=hi,
            expect=p.rows,
            mode="eq",
            timeout_s=p.drain_timeout_s,
            interval_ms=100,
        )
        for m in sr.members
    }
    sr.sync()
    info = sr.workload.burst_range(lo, p.rows, tag="burst")
    res = sr.each(lambda m: m.wait(cids[m.arch], p.drain_timeout_s + 120))
    _sleep(sr, p.post_s)
    ack = _ack_for_db(info, sr.lead.source_database)
    out = {}
    for m in sr.members:
        r = res[m.arch]
        t_last = _seconds_between(ack, r.get("satisfied_utc", ""))
        t_first = _seconds_between(ack, r.get("first_change_utc", ""))
        notes = f"{p.rows} rows in one transaction per DB"
        if r.get("satisfied_on_first_poll"):
            notes += "; WARNING: rows were already visible at the first watch poll (upper bound only)"
        if not r.get("satisfied"):
            notes += f"; last row NOT visible within {p.drain_timeout_s:.0f}s (final count {r.get('final_count')})"
        out[m.arch] = {
            "name": "burst",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(p.rows / t_last, 1) if t_last else None,
            "burst": {
                "rows": p.rows,
                "order_id_range": [lo, hi],
                "commit_ack_utc": ack,
                "first_visible_utc": r.get("first_change_utc"),
                "last_visible_utc": r.get("satisfied_utc"),
                "time_to_first_visible_s": t_first,
                "time_to_last_visible_s": t_last,
                "txn_ms": info["txn_ms"],
                "watch": r,
            },
            "notes": notes,
        }
    return out


def profile_hot_row(sr: SubRun) -> dict[str, dict[str, Any]]:
    assert sr.workload is not None
    p = sr.lead.profiles.hot_row
    sr.phase("hot_row")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    ids = list(range(lo, hi + 1))
    sr.workload.ensure_rows(ids)
    st = sr.workload.run_rate("hot_row", p.rate, p.duration_s, hot_ids=ids)
    return _same(
        sr,
        {
            "name": "hot_row",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(st.achieved_rate, 2),
            "hot_row": {"rows": p.rows, "order_ids": ids, "updates": st.updates, "workload": st.summary()},
            "notes": f"{p.rate:.0f} updates/s over {p.rows} rows; final-state correctness is the key result",
        },
    )


def profile_deletes(sr: SubRun) -> dict[str, dict[str, Any]]:
    assert sr.workload is not None
    p = sr.lead.profiles.deletes
    sr.phase("deletes")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    seed = {
        m.arch: m.command(
            "watch_count",
            table="orders",
            lo=lo,
            hi=hi,
            expect=p.rows,
            mode="eq",
            timeout_s=p.drain_timeout_s,
            interval_ms=250,
        )
        for m in sr.members
    }
    sr.sync()
    sr.workload.burst_range(lo, p.rows, tag="delseed")
    seeded = sr.each(lambda m: m.wait(seed[m.arch], p.drain_timeout_s + 120))
    missing = [a for a, r in seeded.items() if not r.get("satisfied")]
    if missing:
        raise RunAborted(f"deletes: seed rows never became visible in {missing}")
    cids = {
        m.arch: m.command(
            "watch_count",
            table="orders",
            lo=lo,
            hi=hi,
            expect=0,
            mode="eq",
            timeout_s=p.drain_timeout_s,
            interval_ms=100,
        )
        for m in sr.members
    }
    sr.sync()
    info = sr.workload.delete_range(lo, hi, p.batch)
    res = sr.each(lambda m: m.wait(cids[m.arch], p.drain_timeout_s + 120))
    out = {}
    for m in sr.members:
        r = res[m.arch]
        t_last = _seconds_between(info["last_ack_utc"], r.get("satisfied_utc", ""))
        span = _seconds_between(info["first_send_utc"], r.get("satisfied_utc", "")) or 0
        out[m.arch] = {
            "name": "deletes",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(p.rows / max(1e-3, span), 1) if r.get("satisfied") else None,
            "deletes": {
                "rows": p.rows,
                "batch": p.batch,
                "order_id_range": [lo, hi],
                **info,
                "last_delete_visible_utc": r.get("satisfied_utc"),
                "time_to_last_delete_s": t_last,
                "watch": r,
            },
            "notes": f"{p.rows} deletes in {info['txns']} transactions"
            + ("" if r.get("satisfied") else f"; NOT fully applied within {p.drain_timeout_s:.0f}s"),
        }
    return out


def profile_outage(sr: SubRun) -> dict[str, dict[str, Any]]:
    assert sr.workload is not None
    p = sr.lead.profiles.outage
    sr.phase("outage")
    t0 = fmt_utc(utcnow())
    bg = sr.workload.start_background("outage", p.rate, p.warmup_s + p.outage_s + p.post_restore_s + 3600, mix=p.mix)
    cut: dict[str, Any] = {}
    restored: dict[str, Any] = {}
    try:
        _sleep(sr, p.warmup_s)

        def outage_start(m: Member) -> dict[str, str]:
            t = fmt_utc(utcnow())
            out = m.control(m.cfg.control.outage_start, timeout_s=m.cfg.control.stop_timeout_s)
            return {"outage_start_utc": t, "outage_cmd_done_utc": fmt_utc(utcnow()), "stop_output": out[-500:]}

        cut = sr.each(outage_start)
        _sleep(sr, p.outage_s)

        def outage_end(m: Member) -> dict[str, str]:
            t = fmt_utc(utcnow())
            out = m.control(m.cfg.control.outage_end, timeout_s=m.cfg.control.start_timeout_s)
            return {"restore_utc": t, "restore_cmd_done_utc": fmt_utc(utcnow()), "start_output": out[-500:]}

        restored = sr.each(outage_end)
        _sleep(sr, p.post_restore_s)
    finally:
        st = bg.stop()
    out = {}
    for m in sr.members:
        c, r = cut.get(m.arch, {}), restored.get(m.arch, {})
        out[m.arch] = {
            "name": "outage",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(st.achieved_rate, 2),
            "outage": {
                **{k: v for k, v in c.items() if k != "stop_output"},
                **{k: v for k, v in r.items() if k != "start_output"},
                "outage_s": p.outage_s,
                "control_output": {"stop": c.get("stop_output", ""), "start": r.get("start_output", "")},
                "workload": st.summary(),
            },
            "notes": f"apply path cut for {p.outage_s:.0f}s under {p.rate:.0f} rows/s; catch-up = last "
            "pre-restore probe visible minus restore start (catchup_s) or minus restore command done "
            "(catchup_from_restore_done_s)",
        }
    return out


def _target_column_state(m: Member, column: str) -> dict[str, Any]:
    t = m.cfg.target
    try:
        conn = m.tgt_connect()()
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM information_schema.columns WHERE table_schema=%s AND table_name=%s AND column_name=%s",
                (t.db_schema, t.orders_table, column),
            )
            present = cur.fetchone() is not None
            nonnull = None
            if present:
                from .sqlident import pg_ident, pg_table  # noqa: PLC0415

                cur.execute(
                    f"SELECT count(*) FROM {pg_table(t.db_schema, t.orders_table)} WHERE {pg_ident(column)} IS NOT NULL"
                )
                r = cur.fetchone()
                nonnull = int(r[0]) if r else 0
        return {"present": present, "non_null_rows": nonnull}
    finally:
        conn.close()


def profile_schema_change(sr: SubRun) -> dict[str, dict[str, Any]]:
    """Contract §9. CDC source: ADD COLUMN, capture instance dbo_orders_v2 (same role / filegroup / net changes as
    dbo_orders), rows that use the column. CT source: ADD, rows. The restore runs in the run teardown, after the
    architecture is stopped (CDC: disable dbo_orders_v2, DROP COLUMN, verify; CT: DROP after the last run)."""
    assert sr.workload is not None
    lead = sr.lead
    p = lead.profiles.schema_change
    db = lead.source_database
    sc = SchemaChange(
        connect=sr.o._admin_connect(),
        capture=lead.capture,
        database=db,
        schema=lead.source.db_schema,
        table=lead.source.orders_table,
        column=p.column,
    )
    sr.o.schema_change = sc  # registered before apply: the teardown restores whatever got applied
    sr.o.schema_change_dirs = [m.dir for m in sr.members]
    sr.phase("schema_change")
    t0 = fmt_utc(utcnow())
    bg = sr.workload.start_background("schema_change", p.rate, p.pre_s + p.post_s + 3600, mix=p.mix)
    observations: dict[str, list[dict[str, Any]]] = {m.arch: [] for m in sr.members}
    hooks: dict[str, str] = {}
    before: dict[str, dict[str, Any]] = {}
    try:
        _sleep(sr, p.pre_s)
        before = {m.arch: (m.session.status() if m.session else None) or {} for m in sr.members}
        applied = sc.apply()
        sr.workload.enable_loyalty({db})
        for m in sr.members:
            if m.cfg.control.schema_change_hook:
                hooks[m.arch] = m.control(m.cfg.control.schema_change_hook)[-500:]
        end = time.monotonic() + p.post_s
        while time.monotonic() < end:
            _sleep(sr, min(10.0, max(0.0, end - time.monotonic())))
            for m in sr.members:
                obs = {"ts_utc": fmt_utc(utcnow()), **_target_column_state(m, p.column)}
                st = (m.session.status() if m.session else None) or {}
                obs["probes_completed"] = st.get("completed")
                obs["last_visible_utc"] = st.get("last_visible_utc")
                observations[m.arch].append(obs)
    finally:
        st_w = bg.stop()
    out = {}
    for m in sr.members:
        after = (m.session.status() if m.session else None) or {}
        obs_m = observations[m.arch]
        final = obs_m[-1] if obs_m else {}
        flowing = int(after.get("completed") or 0) > int(before.get(m.arch, {}).get("completed") or 0) and bool(
            after.get("last_visible_utc") and after["last_visible_utc"] > applied["altered_utc"]
        )
        if final.get("present") and (final.get("non_null_rows") or 0) > 0:
            outcome = "propagated_with_manual_steps" if m.cfg.control.schema_change_hook else "propagated_automatically"
        elif final.get("present"):
            outcome = "column_added_no_values_yet"
        elif flowing:
            outcome = "not_propagated_pipeline_ok"
        else:
            outcome = "pipeline_broken"
        first_present = next((o["ts_utc"] for o in obs_m if o.get("present")), None)
        out[m.arch] = {
            "name": "schema_change",
            "started_utc": t0,
            "ended_utc": fmt_utc(utcnow()),
            "throughput_rows_s": round(st_w.achieved_rate, 2),
            "schema_change": {
                "column": p.column,
                "database": db,
                "capture": lead.capture,
                "outcome": outcome,
                "altered_utc": applied["altered_utc"],
                "capture_instance_v2": applied.get("capture_instance_v2"),
                "mirrored_from": applied.get("mirrored_from"),
                "column_visible_in_target_utc": first_present,
                "time_to_column_visible_s": _seconds_between(applied["altered_utc"], first_present or ""),
                "arch_hook": m.cfg.control.schema_change_hook,
                "hook_output": hooks.get(m.arch, ""),
                "restore": "pending: runs in the teardown after the architecture is stopped",
                "observations": obs_m,
                "workload": st_w.summary(),
            },
            "notes": f"outcome: {outcome}; harness hook on {db}"
            + (
                f" with capture instance {applied['capture_instance_v2']}" if applied.get("capture_instance_v2") else ""
            ),
        }
    return out


def _coldstart_member(sr: SubRun, m: Member) -> dict[str, Any]:
    p = m.cfg.profiles.coldstart
    t0 = fmt_utc(utcnow())
    if m.cfg.target.kind != "lakebase" or m.manager is None:
        return {
            "name": "coldstart",
            "started_utc": t0,
            "ended_utc": t0,
            "throughput_rows_s": None,
            "coldstart": {"status": "n/a", "reason": "target is not a Lakebase project"},
            "notes": "N/A: target is plain Postgres",
            "reconcile": False,
        }
    assert m.session is not None
    from .lakebase import wait_for_state  # noqa: PLC0415

    ep = m.cfg.target.endpoint_name
    samples: list[str] = []

    def state() -> str:
        return str(m.manager.endpoint_state(ep).get("current_state", ""))

    m.set_phase("coldstart", probing=False, lakebase_connected=True)
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and int((m.session.status() or {}).get("pending") or 0) > 0:
        time.sleep(2)
    m.set_phase("coldstart", probing=False, lakebase_connected=False)
    m.sync()
    result: dict[str, Any] = {"quiesced_utc": fmt_utc(utcnow())}
    reached, el, last = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, samples.append)
    susp: dict[str, Any] = {
        "apply_engine": "running",
        "suspended": reached,
        "after_s": round(el, 1) if reached else None,
        "last_state": last,
        "api_last_active_time": m.manager.endpoint_state(ep).get("last_active_time"),
    }
    apply_stopped = False
    if not reached:
        susp["note"] = f"compute did not suspend within {p.max_idle_wait_s:.0f}s with the apply engine running"
        if p.stop_apply_if_never_suspends:
            m.control(m.cfg.control.outage_start, timeout_s=m.cfg.control.stop_timeout_s)
            apply_stopped = True
            r2, el2, _l2 = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, samples.append)
            susp["with_apply_stopped"] = {"suspended": r2, "after_s": round(el2, 1) if r2 else None}
    result["suspendability"] = susp
    can_raw = reached or bool(susp.get("with_apply_stopped", {}).get("suspended"))
    raw: list[dict[str, Any]] = []
    if can_raw:
        for i in range(p.raw_samples):
            ok, el_w, _ = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, samples.append)
            if not ok:
                raw.append({"sample": i + 1, "skipped": "compute did not re-suspend"})
                continue
            r = m.wait(m.command("raw_coldstart", timeout_s=300), 420)
            raw.append({"sample": i + 1, "waited_for_suspend_s": round(el_w, 1), **r})
    result["raw_cold_start"] = raw if can_raw else "n/a (compute never suspended)"
    result["raw_cold_start_ms"] = [r.get("total_ms") for r in raw if r.get("ok")]
    result["raw_cold_start_apply_engine"] = "stopped" if apply_stopped else "running"
    if apply_stopped:
        m.control(m.cfg.control.outage_end, timeout_s=m.cfg.control.start_timeout_s)
    e2e: list[dict[str, Any]] = []
    if not reached:
        # It did not suspend within max_idle_wait_s with the apply engine running, so waiting that long again
        # (now with the apply engine back) only repeats the experiment. End-to-end is n/a; the raw wake-up
        # samples above are kept. report.derive_coldstart records the reason in coldstart.e2e.
        why = f"compute did not suspend within {p.max_idle_wait_s:.0f}s with the apply engine running"
        e2e = [{"sample": i + 1, "status": "n/a", "reason": why} for i in range(p.e2e_samples)]
    for i in range(p.e2e_samples if reached else 0):
        ok, el_w, last_w = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, samples.append)
        if not ok:
            e2e.append(
                {
                    "sample": i + 1,
                    "status": "n/a",
                    "reason": f"compute not suspended with apply engine running (state {last_w})",
                }
            )
            continue
        r = m.wait(m.command("e2e_coldstart", timeout_s=p.e2e_timeout_s), p.e2e_timeout_s + 120)
        e2e.append({"sample": i + 1, "waited_for_suspend_s": round(el_w, 1), **r})
    result["e2e_cold_start"] = e2e
    try:
        result["apply_engine_status_after"] = m.control(["status"], timeout_s=120)[-800:]
    except ControlError as exc:
        result["apply_engine_status_after"] = f"status failed: {exc}"
    result["states_seen"] = sorted(set(samples))
    result["status"] = "measured" if can_raw else "n/a"
    m.set_phase("coldstart:done", probing=False, lakebase_connected=True)
    return {
        "name": "coldstart",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": None,
        "coldstart": result,
        "notes": "",  # report.coldstart_note (derived from the record, also by summarize)
        "reconcile": True,
    }


def profile_coldstart(sr: SubRun) -> dict[str, dict[str, Any]]:
    """Per member, concurrently: each member's compute suspends and wakes independently."""
    return sr.each(lambda m: _coldstart_member(sr, m))


PROFILES: dict[str, Callable[[SubRun], dict[str, dict[str, Any]]]] = {
    "idle": profile_idle,
    "steady": profile_steady,
    "burst": profile_burst,
    "hot_row": profile_hot_row,
    "deletes": profile_deletes,
    "outage": profile_outage,
    "schema_change": profile_schema_change,
    "coldstart": profile_coldstart,
}
