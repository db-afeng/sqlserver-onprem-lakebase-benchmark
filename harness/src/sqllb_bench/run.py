"""``sqllb-bench run``: the run protocol (execution contract §5) and the eight profiles (§4).

1. Refuse if <state>/RUN_IN_PROGRESS exists, else create it (arch, run_id, start time, agent title).
2. control.sh stop for every other registered architecture, then control.sh start for this one.
3. Check the shared path: probe agent preflight (tunnel RTT samples, SELECT 1 through the Mesh route,
   a Lakebase query) and NLB target health when the arch reaches SQL Server through the NLB.
4. Profiles 1-8 (both polling intervals for CDC architectures unless one is given), reconciling after each.
5. Cost for the run window, results (§6), control.sh stop for this arch, remove the marker.
6. On any failure: still stop this arch, stop the probe task, remove the marker, write FAILED.md.

Each polling interval is its own result directory: ``<state>/results/<ARCH>/<run_id>-pi<N>/`` (CT archs: no
suffix), because summary.json records exactly one ``pollinginterval_s``.
"""

from __future__ import annotations

import json
import shutil
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

from . import harness_version
from .clock import fmt_utc, parse_utc, utcnow
from .config import ArchConfig
from .control import ControlError, registered_archs, run_control
from .creds import DEFAULT_ENV_FILE, Resolver
from .db import mssql_connect, pg_connect, source_params, target_params
from .hostinfo import host_info
from .marker import RunMarker
from .reconcile import Reconciler
from .results import catchup_after, latency_stats, notes_markdown, probes_after, read_csv, write_json
from .rtt import rtt_summary_from_csv
from .runner import EcsProbeRunner, HarnessOutputs, LocalProbeRunner, ProbeRunner
from .session import AgentSpec, SessionHandle, SourceConn, TargetConn, open_store
from .workload import SourceWriters, Workload, WorkloadLog


@dataclass
class RunOptions:
    pollinginterval: int | None = None  # None: CDC runs both 5 and 1; CT runs once
    profiles: list[str] = field(default_factory=list)
    agent_title: str = "sqllb-bench run"
    run_id: str | None = None
    runner_kind: str | None = None  # override cfg.runner.kind
    env_file: Path | None = None
    stop_others: bool = True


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


# ------------------------------------------------------------------------------------- orchestrator ---


class RunOrchestrator:
    def __init__(
        self,
        cfg: ArchConfig,
        opts: RunOptions,
        *,
        state: Path,
        resolver: Resolver | None = None,
        manager_factory: Callable[[], Any] | None = None,
        runner_factory: Callable[[str], ProbeRunner] | None = None,
        echo: Callable[[str], None] | None = print,
    ) -> None:
        self.cfg = cfg
        self.opts = opts
        self.state = state
        self.resolver = resolver or Resolver(env_file=opts.env_file or DEFAULT_ENV_FILE)
        self.manager_factory = manager_factory
        self.runner_factory = runner_factory
        self.echo = echo
        self.base_run_id = opts.run_id or new_run_id()
        self.log = Logger(state / "logs" / f"run-{cfg.arch_upper}-{self.base_run_id}.log", echo)
        self.current: SubRun | None = None
        self.completed: list[Path] = []

    @property
    def runner_kind(self) -> str:
        return self.opts.runner_kind or self.cfg.runner.kind

    def intervals(self) -> list[int | None]:
        if self.cfg.capture == "ct":
            return [None]
        if self.opts.pollinginterval is not None:
            return [self.opts.pollinginterval]
        return [5, 1]

    def control_env(self, run_id: str) -> dict[str, str]:
        return {"SQLLB_STATE_DIR": str(self.state), "SQLLB_RUN_ID": run_id}

    def execute(self) -> int:
        marker = RunMarker(self.state)
        marker.acquire(self.cfg.arch_upper, self.base_run_id, self.opts.agent_title)  # raises MarkerExists
        self.log(f"marker acquired: arch={self.cfg.arch_upper} run_id={self.base_run_id}")
        own = self.cfg.control_script(self.state)
        own_started = False
        rc = 0
        try:
            if self.opts.stop_others:
                for arch, script in registered_archs(self.state).items():
                    if arch == self.cfg.arch_upper or script.resolve() == own.resolve():
                        continue
                    run_control(
                        script,
                        ["stop"],
                        arch=arch,
                        timeout_s=self.cfg.control.stop_timeout_s,
                        env=self.control_env(self.base_run_id),
                        log=self.log,
                    )
            own_started = True  # from here on, always try to stop it
            run_control(
                own,
                ["start"],
                arch=self.cfg.arch_upper,
                timeout_s=self.cfg.control.start_timeout_s,
                env=self.control_env(self.base_run_id),
                log=self.log,
            )
            for pi in self.intervals():
                run_id = self.base_run_id if pi is None else f"{self.base_run_id}-pi{pi}"
                self.current = SubRun(self, run_id, pi)
                self.current.execute()
                self.completed.append(self.current.dir)
                self.current = None
            run_control(
                own,
                ["stop"],
                arch=self.cfg.arch_upper,
                timeout_s=self.cfg.control.stop_timeout_s,
                env=self.control_env(self.base_run_id),
                log=self.log,
            )
            own_started = False
            self.log("run complete")
        except BaseException as exc:
            rc = 130 if isinstance(exc, KeyboardInterrupt) else 1
            self.log(f"run FAILED: {type(exc).__name__}: {exc}")
            self._write_failed(exc)
        finally:
            if self.current is not None:
                self.current.cleanup()
            if own_started:
                try:
                    run_control(
                        own,
                        ["stop"],
                        arch=self.cfg.arch_upper,
                        timeout_s=self.cfg.control.stop_timeout_s,
                        env=self.control_env(self.base_run_id),
                        log=self.log,
                    )
                except Exception as exc:
                    self.log(f"cleanup: control.sh stop failed: {exc}")
                    self._append_failed(f"Cleanup: `control.sh stop` for {self.cfg.arch_upper} failed: {exc}")
            removed = marker.release(self.base_run_id)
            self.log(f"marker {'removed' if removed else 'not owned / already gone'}")
        return rc

    def _failed_dir(self) -> Path:
        if self.current is not None:
            return self.current.dir
        d = self.state / "results" / self.cfg.arch_upper / self.base_run_id
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _write_failed(self, exc: BaseException) -> None:
        d = self._failed_dir()
        tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-6000:]
        stage = self.current.stage if self.current else "setup"
        text = (
            f"# FAILED: {self.cfg.arch_upper} run {self.base_run_id}\n\n"
            f"- When: {fmt_utc(utcnow())}\n- Stage: {stage}\n- Cause: `{type(exc).__name__}: {exc}`\n"
            f"- Completed sub-runs: {[p.name for p in self.completed] or 'none'}\n\n"
            "Cleanup performed: probe task stopped, own architecture stopped via control.sh, run marker removed "
            "(see run log for any cleanup errors).\n\n"
            f"```\n{tb}\n```\n"
        )
        (d / "FAILED.md").write_text(text, encoding="utf-8")
        if self.current is not None:
            try:
                self.current.write_partial(status="failed", error=f"{type(exc).__name__}: {exc}")
            except Exception as e2:
                self.log(f"could not write partial summary: {e2}")

    def _append_failed(self, line: str) -> None:
        p = self._failed_dir() / "FAILED.md"
        with p.open("a", encoding="utf-8") as fh:
            fh.write(f"\n- {line}\n")


# --------------------------------------------------------------------------------------------- sub-run ---


class SubRun:
    """One full pass of the selected profiles at one polling interval."""

    def __init__(self, orch: RunOrchestrator, run_id: str, pollinginterval: int | None) -> None:
        self.o = orch
        self.cfg = orch.cfg
        self.run_id = run_id
        self.pi = pollinginterval
        self.dir = orch.state / "results" / self.cfg.arch_upper / run_id
        if self.dir.exists() and any(self.dir.iterdir()):
            raise RunAborted(f"results dir {self.dir} already exists and is not empty")
        self.dir.mkdir(parents=True, exist_ok=True)
        self.log = Logger(self.dir / "run.log", orch.echo)
        self.stage = "init"
        self.started_utc = fmt_utc(utcnow())
        self.ended_utc = ""
        self.entries: list[dict[str, Any]] = []
        self.extra_notes: list[str] = []
        self.summary: dict[str, Any] = {}
        self.manager: Any = None
        self.timeline: Any = None
        self.runner: ProbeRunner | None = None
        self.session: SessionHandle | None = None
        self.workload: Workload | None = None
        self.writers: SourceWriters | None = None
        self.pi_actual: int | None = None
        self.target_host: str | None = None
        self.preflight: dict[str, Any] = {}
        self.lakebase_config: dict[str, Any] = {}
        self._cleaned = False

    # -- connections ---------------------------------------------------------------------------------
    def src_connect(self, database: str, admin: bool = False) -> Callable[[], Any]:
        params = source_params(
            self.cfg, self.o.resolver, side="local", database=database, admin=admin, appname="sqllb-workload"
        )
        return lambda: mssql_connect(params, autocommit=True)

    def tgt_connect(self) -> Callable[[], Any]:
        params = target_params(self.cfg, self.o.resolver, host=self.target_host, appname="sqllb-reconcile")
        return lambda: pg_connect(params)

    def new_writers(self) -> SourceWriters:
        dbs = [self.cfg.source.cdc_database, self.cfg.source.ct_database]
        return SourceWriters({db: self.src_connect(db) for db in dbs})

    def reconciler(self) -> Reconciler:
        t = self.cfg.target
        return Reconciler(
            self.src_connect(self.cfg.source_database),
            self.tgt_connect(),
            source_schema=self.cfg.source.db_schema,
            target_schema=t.db_schema,
            table_names={
                "probe": (self.cfg.source.probe_table, t.probe_table),
                "orders": (self.cfg.source.orders_table, t.orders_table),
            },
            precision=self.cfg.reconcile.timestamp_precision,
            log=self.log,
        )

    # -- agent control -------------------------------------------------------------------------------
    def phase(self, label: str, *, probing: bool = True, lakebase_connected: bool = True) -> None:
        assert self.session is not None
        self.session.set(phase=label, probing=probing, lakebase_connected=lakebase_connected)
        self.log(f"phase -> {label} (probing={probing}, lakebase_connected={lakebase_connected})")

    def sync(self, timeout_s: float = 60) -> dict[str, Any]:
        """Wait until the agent has applied the latest control.json."""
        assert self.session is not None
        want = self.session.control.seq
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self.session.status() or {}
            if int(st.get("control_seq") or 0) >= want:
                return st
            if st.get("state") == "FAILED":
                raise RunAborted(f"probe agent failed: {st.get('error')}")
            if self.runner and not self.runner.alive():
                raise RunAborted("probe agent exited unexpectedly")
            time.sleep(0.5)
        raise RunAborted(f"probe agent did not apply control seq {want} within {timeout_s:.0f}s")

    def agent_alive(self) -> bool:
        return self.runner is not None and self.runner.alive()

    def control(self, args: list[str], timeout_s: float | None = None) -> str:
        res = run_control(
            self.cfg.control_script(self.o.state),
            args,
            arch=self.cfg.arch_upper,
            timeout_s=timeout_s or self.cfg.control.start_timeout_s,
            env=self.o.control_env(self.run_id),
            log=self.log,
        )
        return res.output

    # -- setup ---------------------------------------------------------------------------------------
    def setup(self) -> None:
        cfg = self.cfg
        self.stage = "setup:polling-interval"
        if cfg.capture == "cdc" and self.pi is not None:
            from .polling import set_polling_interval  # noqa: PLC0415

            conn = self.src_connect(cfg.source.cdc_database, admin=True)()
            try:
                self.pi_actual = set_polling_interval(conn, self.pi, cfg.source.cdc_database)
            finally:
                conn.close()
            self.log(f"pollinginterval requested={self.pi} in effect={self.pi_actual}")
            if self.pi_actual != self.pi:
                raise RunAborted(f"pollinginterval is {self.pi_actual}, wanted {self.pi}")

        self.stage = "setup:lakebase"
        if cfg.target.kind == "lakebase":
            from .lakebase import CuTimeline, LakebaseManager  # noqa: PLC0415

            self.manager = (
                self.o.manager_factory() if self.o.manager_factory else LakebaseManager(cfg.databricks_profile)
            )
            chk = self.manager.check_endpoint(cfg.target.endpoint_name)
            self.lakebase_config = {
                "endpoint": chk.endpoint,
                "min_cu": chk.min_cu,
                "max_cu": chk.max_cu,
                "suspend_timeout_s": chk.suspend_timeout_s,
                "check": chk.detail,
            }
            if not chk.ok:
                self.extra_notes.append(f"Lakebase endpoint config differs from the contract: {chk.detail}")
            self.target_host = cfg.target.host or self.manager.endpoint_host(cfg.target.endpoint_name)
            self.timeline = CuTimeline(self.manager, cfg.target.endpoint_name, interval_s=5)
            self.timeline.start()
        else:
            self.target_host = cfg.target.host

        self.stage = "setup:probe-agent"
        kind = self.o.runner_kind
        if kind == "ecs":
            outputs = HarnessOutputs.load(cfg.harness_outputs(self.o.state))
            uri = f"s3://{outputs.results_bucket}/sessions/{cfg.arch_upper}/{self.run_id}/"
            store = open_store(uri, region=outputs.region, profile=cfg.aws_profile)
            src_host, src_port = cfg.source.host, cfg.source.port
        else:
            outputs = None
            sess_dir = self.o.state / "sessions" / cfg.arch_upper / self.run_id
            uri = f"file://{sess_dir}"
            store = open_store(uri)
            src_host, src_port = cfg.source.local_host, cfg.source.local_port
        assert self.target_host
        assert cfg.target.user is not None and cfg.target.password is not None
        spec = AgentSpec(
            run_id=self.run_id,
            arch=cfg.arch,
            harness_version=harness_version(),
            probe_id_base=int(time.time()) * 1_000_000,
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
                host=self.target_host,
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
        self.session = SessionHandle(store)
        self.session.write_spec(spec)
        if self.o.runner_factory:
            self.runner = self.o.runner_factory(kind)
        elif kind == "ecs":
            assert outputs is not None
            self.runner = EcsProbeRunner(outputs, aws_profile=cfg.aws_profile, arch=cfg.arch, run_id=self.run_id)
        else:
            self.runner = LocalProbeRunner(self.o.resolver)
        ref = self.runner.start(uri)
        self.log(f"probe agent started ({kind}): {ref} session={uri}")
        if isinstance(self.runner, EcsProbeRunner):
            self.runner.wait_running(cfg.runner.task_start_timeout_s)

        self.stage = "setup:preflight"
        st = self.session.wait_state(
            {"READY", "RUNNING"},
            timeout_s=cfg.runner.task_start_timeout_s,
            poll_s=1.0 if kind == "ecs" else 0.2,
            alive=self.agent_alive,
        )
        deadline = time.monotonic() + 120
        while (st.get("rtt_samples_ok") or 0) < 3 and time.monotonic() < deadline:
            time.sleep(1.0)
            st = self.session.status() or st
        self.preflight = {
            "agent_state": st.get("state"),
            "rtt_samples_ok": st.get("rtt_samples_ok"),
            "rtt_last_ms": st.get("rtt_last_ms"),
            "sqlserver_select1": (st.get("rtt_samples_ok") or 0) > 0,
            "lakebase_query": True,
        }
        if (st.get("rtt_samples_ok") or 0) < 1:
            raise RunAborted(f"preflight: no successful SELECT 1 from the probe agent: {st}")
        if cfg.check_nlb_health:
            self.preflight["nlb"] = self._nlb_health()
        self.log(f"preflight ok: {self.preflight}")

        self.stage = "setup:workload"
        self.writers = self.new_writers()
        self.workload = Workload(
            self.writers,
            schema=cfg.source.db_schema,
            table=cfg.source.orders_table,
            batch_interval_ms=cfg.workload.batch_interval_ms,
            seed=cfg.workload.seed,
            note_unicode=cfg.workload.note_unicode,
            log=WorkloadLog(self.dir / "workload.log"),
        )
        self.workload.init_state()

    def _nlb_health(self) -> dict[str, Any]:
        """Target health of the SQL Server NLB (found by the DNS name in the shared-network outputs)."""
        import boto3  # noqa: PLC0415

        out_p = self.o.state / "outputs" / "shared-network.json"
        try:
            raw = json.loads(out_p.read_text())
            dns = (raw.get("sqlserver_nlb_dns") or {}).get("value")
            if not dns:
                return {"checked": False, "reason": "no sqlserver_nlb_dns in shared-network outputs"}
            elb = boto3.Session(profile_name=self.cfg.aws_profile, region_name=self.cfg.region).client("elbv2")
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

    # -- main ----------------------------------------------------------------------------------------
    def execute(self) -> None:
        self.setup()
        from .config import parse_profiles  # noqa: PLC0415

        profiles = self.o.opts.profiles or parse_profiles(None)
        for name in profiles:
            self.stage = f"profile:{name}"
            self.log(f"=== profile {name} ===")
            entry = PROFILES[name](self)
            if name != "coldstart" or entry.get("reconcile", True):
                self.stage = f"reconcile:{name}"
                self.phase(f"{name}:settle", probing=name != "coldstart")
                res = self.reconciler().settle_and_reconcile(
                    settle_timeout_s=self.cfg.reconcile.settle_timeout_s,
                    poll_s=self.cfg.reconcile.settle_poll_s,
                )
                entry["correctness"] = res.correctness()
                self.log(
                    f"reconcile {name}: {json.dumps({k: v for k, v in entry['correctness'].items() if k != 'tables'})}"
                )
            entry.pop("reconcile", None)
            if name == "schema_change":
                schema_revert(self, entry)
            self.entries.append(entry)
            self.write_partial(status="running")
        self.finish()

    def finish(self) -> None:
        self.stage = "collect:probe-agent"
        assert self.session is not None and self.runner is not None
        self.session.set(stop=True, probing=False, lakebase_connected=True)
        try:
            self.session.wait_state({"DONE", "FAILED"}, timeout_s=self.cfg.probe.drain_timeout_s + 300, alive=None)
        except TimeoutError as exc:
            self.extra_notes.append(f"Probe agent did not finish cleanly: {exc}")
        self.runner.wait_exit(300)
        self._download_outputs()
        self.ended_utc = fmt_utc(utcnow())
        self._stop_timeline()
        self.stage = "collect:cost"
        self._post_process()
        self.summary = self._summary(status="complete")
        self.summary["cost"], detail = self._cost()
        write_json(self.dir / "cost_detail.json", detail)
        write_json(self.dir / "summary.json", self.summary)
        (self.dir / "notes.md").write_text(notes_markdown(self.summary, self.extra_notes), encoding="utf-8")
        self.stage = "done"
        self._cleaned = True
        self._close_writers()
        self.log(f"results written to {self.dir}")

    # -- outputs -------------------------------------------------------------------------------------
    def _download_outputs(self) -> None:
        if self.session is None:
            return
        for name in ("latencies.csv", "rtt.csv", "events.csv"):
            text = self.session.store.get_text(name)
            if text is not None:
                (self.dir / name).write_text(text, encoding="utf-8")
        status = self.session.status()
        if status:
            write_json(self.dir / "agent_status.json", status)
        results = {}
        for cmd in self.session.control.commands:
            r = self.session.result(cmd.id)
            if r:
                results[cmd.id] = r
        if results:
            write_json(self.dir / "agent_commands.json", results)

    def _stop_timeline(self) -> None:
        if self.timeline is not None:
            self.timeline.stop()
            (self.dir / "cu_timeline.csv").write_text(self.timeline.to_csv(), encoding="utf-8")
        elif not (self.dir / "cu_timeline.csv").exists():
            from .lakebase import cu_timeline_csv  # noqa: PLC0415

            (self.dir / "cu_timeline.csv").write_text(cu_timeline_csv([]), encoding="utf-8")

    def _post_process(self) -> None:
        lat_rows = read_csv((self.dir / "latencies.csv").read_text() if (self.dir / "latencies.csv").exists() else "")
        for e in self.entries:
            labels = e.pop("labels", [e["name"]])
            ls = latency_stats(lat_rows, labels)
            e.setdefault("n", ls["n"])
            e["n"] = ls["n"]
            e["latency_ms"] = ls["latency_ms"]
            e["latency_by_op"] = ls["by_op"]
            e["timeouts"] = ls["timeouts"]
            e["write_errors"] = ls["write_errors"]
            e["db_commit_minus_commit_est_ms"] = ls["db_commit_minus_commit_est_ms"]
            for ph in e.get("phases", []):
                pl = latency_stats(lat_rows, ph.pop("labels", [ph["name"]]))
                ph["n"], ph["latency_ms"] = pl["n"], pl["latency_ms"]
            post = e.pop("_post", {})
            if post.get("kind") == "outage" and post.get("restore_utc"):
                e["outage"].update(catchup_after(lat_rows, labels, post["restore_utc"]))
                corr = e.get("correctness") or {}
                e["outage"]["data_lost"] = bool((corr.get("missing") or 0) or (corr.get("different") or 0))
            if post.get("kind") == "schema_change" and post.get("altered_utc"):
                e["schema_change"]["probes_after_change"] = probes_after(lat_rows, labels, post["altered_utc"])
            if self.timeline is not None and e.get("started_utc") and e.get("ended_utc"):
                e["cu"] = self.timeline.window(e["started_utc"], e["ended_utc"])
        rtt_text = (self.dir / "rtt.csv").read_text() if (self.dir / "rtt.csv").exists() else ""
        self.rtt = rtt_summary_from_csv(rtt_text)
        cold = next((e for e in self.entries if e["name"] == "coldstart"), None)
        if cold is not None and self.timeline is not None:
            scale: dict[str, Any] = {}
            for e in self.entries:
                if e["name"] in ("steady", "burst") and e.get("cu"):
                    scale[e["name"]] = e["cu"]
            cold.setdefault("coldstart", {})["scale_up_down"] = scale or "n/a (steady/burst not run)"

    def _summary(self, status: str, error: str | None = None) -> dict[str, Any]:
        s: dict[str, Any] = {
            "arch": self.cfg.arch_upper,
            "run_id": self.run_id,
            "status": status,
            "started_utc": self.started_utc,
            "ended_utc": self.ended_utc or fmt_utc(utcnow()),
            "capture": self.cfg.capture,
            "pollinginterval_s": self.pi_actual if self.cfg.capture == "cdc" else None,
            "pollinginterval_requested_s": self.pi,
            "lakebase_project": self.cfg.target.lakebase_project,
            "lakebase_config": self.lakebase_config,
            "harness_version": harness_version(),
            "probe_runner": self.o.runner_kind,
            "rtt_ms": getattr(self, "rtt", None) or {"p50": None, "p95": None, "p99": None},
            "host": host_info(),
            "preflight": self.preflight,
            "profiles": self.entries,
            "changes": (self.workload.total_changes if self.workload else 0),
        }
        if error:
            s["error"] = error
        return s

    def _cost(self) -> tuple[dict[str, Any], dict[str, Any]]:
        from .cost import collect_cost  # noqa: PLC0415

        cold = next((e for e in self.entries if e["name"] == "coldstart"), None)
        suspends = None
        if cold and isinstance(cold.get("coldstart"), dict):
            suspends = (cold["coldstart"].get("suspendability") or {}).get("suspended")
        probes = sum(int(e.get("n") or 0) for e in self.entries)
        changes = (self.workload.total_changes if self.workload else 0) + probes
        try:
            return collect_cost(
                self.cfg,
                start_utc=self.started_utc,
                end_utc=self.ended_utc,
                changes=changes,
                suspends=suspends,
            )
        except Exception as exc:
            self.extra_notes.append(f"Cost collection failed: {type(exc).__name__}: {exc}")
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

    def write_partial(self, status: str, error: str | None = None) -> None:
        s = self._summary(status, error)
        write_json(self.dir / "summary.json", s)

    # -- cleanup -------------------------------------------------------------------------------------
    def _close_writers(self) -> None:
        if self.writers is not None:
            self.writers.close()
            self.writers = None

    def cleanup(self) -> None:
        """Best-effort: stop the probe agent, stop the CU timeline, close connections, save what we have."""
        if self._cleaned:
            return
        self._cleaned = True
        try:
            if self.session is not None:
                self.session.set(stop=True, probing=False)
        except Exception as exc:
            self.log(f"cleanup: could not signal agent stop: {exc}")
        if self.runner is not None:
            try:
                if self.runner.wait_exit(60) is None:
                    self.runner.stop("sqllb-bench run aborted")
                    self.runner.wait_exit(120)
            except Exception as exc:
                self.log(f"cleanup: could not stop probe agent: {exc}")
        try:
            self._download_outputs()
        except Exception as exc:
            self.log(f"cleanup: could not download agent outputs: {exc}")
        try:
            self._stop_timeline()
        except Exception as exc:
            self.log(f"cleanup: timeline: {exc}")
        self._close_writers()


# -------------------------------------------------------------------------------------------- profiles ---


def _sleep(sr: SubRun, seconds: float) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if not sr.agent_alive():
            raise RunAborted("probe agent exited during a profile")
        time.sleep(min(1.0, max(0.0, end - time.monotonic())))


def _ack_for_db(info: dict[str, Any], db: str) -> str:
    send = parse_utc(info["send_utc"])
    ms = float(info["txn_ms"].get(db, 0.0))
    return fmt_utc(send + timedelta(milliseconds=ms))


def _seconds_between(a: str, b: str) -> float | None:
    if not a or not b:
        return None
    return round((parse_utc(b) - parse_utc(a)).total_seconds(), 3)


def profile_idle(sr: SubRun) -> dict[str, Any]:
    p = sr.cfg.profiles.idle
    sr.phase("idle")
    t0 = fmt_utc(utcnow())
    _sleep(sr, p.duration_s)
    return {
        "name": "idle",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": 0.0,
        "notes": f"1 probe/s for {p.duration_s:.0f}s, no workload",
        "labels": ["idle"],
    }


def profile_steady(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None
    p = sr.cfg.profiles.steady
    t0 = fmt_utc(utcnow())
    phases = []
    total_ops, total_s = 0, 0.0
    for ph in p.phases:
        label = f"steady_{int(ph.rate)}"
        sr.phase(label)
        st = sr.workload.run_rate(label, ph.rate, ph.duration_s, mix=p.mix)
        total_ops += st.ops
        total_s += st.duration_s
        phases.append(
            {
                "name": label,
                "labels": [label],
                "throughput_rows_s": round(st.achieved_rate, 2),
                "workload": st.summary(),
            }
        )
        if st.target_rate and st.achieved_rate < 0.95 * st.target_rate:
            sr.extra_notes.append(f"{label}: workload reached only {st.achieved_rate:.1f} rows/s of {st.target_rate}.")
    return {
        "name": "steady",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(total_ops / total_s, 2) if total_s else 0.0,
        "phases": phases,
        "labels": [ph["name"] for ph in phases],
        "notes": "mixed I/U/D " + f"{p.mix.insert}/{p.mix.update}/{p.mix.delete}",
    }


def profile_burst(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None and sr.session is not None
    p = sr.cfg.profiles.burst
    sr.phase("burst")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    cid = sr.session.command(
        "watch_count",
        table="orders",
        lo=lo,
        hi=hi,
        expect=p.rows,
        mode="eq",
        timeout_s=p.drain_timeout_s,
        interval_ms=100,
    )
    sr.sync()
    info = sr.workload.burst_range(lo, p.rows, tag="burst")
    res = sr.session.wait_result(cid, p.drain_timeout_s + 120, alive=sr.agent_alive)
    _sleep(sr, p.post_s)
    ack = _ack_for_db(info, sr.cfg.source_database)
    t_last = _seconds_between(ack, res.get("satisfied_utc", ""))
    t_first = _seconds_between(ack, res.get("first_change_utc", ""))
    notes = f"{p.rows} rows in one transaction per DB"
    if res.get("satisfied_on_first_poll"):
        notes += "; WARNING: rows were already visible at the first watch poll (upper bound only)"
    if not res.get("satisfied"):
        notes += f"; last row NOT visible within {p.drain_timeout_s:.0f}s (final count {res.get('final_count')})"
    return {
        "name": "burst",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(p.rows / t_last, 1) if t_last else None,
        "burst": {
            "rows": p.rows,
            "order_id_range": [lo, hi],
            "commit_ack_utc": ack,
            "first_visible_utc": res.get("first_change_utc"),
            "last_visible_utc": res.get("satisfied_utc"),
            "time_to_first_visible_s": t_first,
            "time_to_last_visible_s": t_last,
            "txn_ms": info["txn_ms"],
            "watch": res,
        },
        "notes": notes,
        "labels": ["burst"],
    }


def profile_hot_row(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None
    p = sr.cfg.profiles.hot_row
    sr.phase("hot_row")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    ids = list(range(lo, hi + 1))
    sr.workload.ensure_rows(ids)
    st = sr.workload.run_rate("hot_row", p.rate, p.duration_s, hot_ids=ids)
    return {
        "name": "hot_row",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(st.achieved_rate, 2),
        "hot_row": {"rows": p.rows, "order_ids": ids, "updates": st.updates, "workload": st.summary()},
        "notes": f"{p.rate:.0f} updates/s over {p.rows} rows; final-state correctness is the key result",
        "labels": ["hot_row"],
    }


def profile_deletes(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None and sr.session is not None
    p = sr.cfg.profiles.deletes
    sr.phase("deletes")
    t0 = fmt_utc(utcnow())
    lo, hi = sr.workload.reserve_ids(p.rows)
    seed_cid = sr.session.command(
        "watch_count",
        table="orders",
        lo=lo,
        hi=hi,
        expect=p.rows,
        mode="eq",
        timeout_s=p.drain_timeout_s,
        interval_ms=250,
    )
    sr.sync()
    sr.workload.burst_range(lo, p.rows, tag="delseed")
    seeded = sr.session.wait_result(seed_cid, p.drain_timeout_s + 120, alive=sr.agent_alive)
    if not seeded.get("satisfied"):
        raise RunAborted(f"deletes: seed rows never became visible in the target ({seeded})")
    cid = sr.session.command(
        "watch_count",
        table="orders",
        lo=lo,
        hi=hi,
        expect=0,
        mode="eq",
        timeout_s=p.drain_timeout_s,
        interval_ms=100,
    )
    sr.sync()
    info = sr.workload.delete_range(lo, hi, p.batch)
    res = sr.session.wait_result(cid, p.drain_timeout_s + 120, alive=sr.agent_alive)
    t_last = _seconds_between(info["last_ack_utc"], res.get("satisfied_utc", ""))
    return {
        "name": "deletes",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(
            p.rows / max(1e-3, _seconds_between(info["first_send_utc"], res.get("satisfied_utc", "")) or 0), 1
        )
        if res.get("satisfied")
        else None,
        "deletes": {
            "rows": p.rows,
            "batch": p.batch,
            "order_id_range": [lo, hi],
            **info,
            "last_delete_visible_utc": res.get("satisfied_utc"),
            "time_to_last_delete_s": t_last,
            "watch": res,
        },
        "notes": f"{p.rows} deletes in {info['txns']} transactions"
        + ("" if res.get("satisfied") else f"; NOT fully applied within {p.drain_timeout_s:.0f}s"),
        "labels": ["deletes"],
    }


def profile_outage(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None
    p = sr.cfg.profiles.outage
    sr.phase("outage")
    t0 = fmt_utc(utcnow())
    bg = sr.workload.start_background("outage", p.rate, p.warmup_s + p.outage_s + p.post_restore_s + 3600, mix=p.mix)
    try:
        _sleep(sr, p.warmup_s)
        t_out = fmt_utc(utcnow())
        out_stop = sr.control(sr.cfg.control.outage_start, timeout_s=sr.cfg.control.stop_timeout_s)
        t_out_done = fmt_utc(utcnow())
        _sleep(sr, p.outage_s)
        t_restore = fmt_utc(utcnow())
        out_start = sr.control(sr.cfg.control.outage_end, timeout_s=sr.cfg.control.start_timeout_s)
        t_restore_done = fmt_utc(utcnow())
        _sleep(sr, p.post_restore_s)
    finally:
        st = bg.stop()
    return {
        "name": "outage",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(st.achieved_rate, 2),
        "outage": {
            "outage_start_utc": t_out,
            "outage_cmd_done_utc": t_out_done,
            "restore_utc": t_restore,
            "restore_cmd_done_utc": t_restore_done,
            "outage_s": p.outage_s,
            "control_output": {"stop": out_stop[-500:], "start": out_start[-500:]},
            "workload": st.summary(),
        },
        "_post": {"kind": "outage", "restore_utc": t_restore},
        "notes": f"apply path stopped for {p.outage_s:.0f}s under {p.rate:.0f} rows/s; catch-up = last pre-restore "
        "probe visible minus restore time",
        "labels": ["outage"],
    }


def _target_column_state(sr: SubRun, column: str) -> dict[str, Any]:
    t = sr.cfg.target
    try:
        conn = sr.tgt_connect()()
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


def profile_schema_change(sr: SubRun) -> dict[str, Any]:
    assert sr.workload is not None and sr.session is not None
    p = sr.cfg.profiles.schema_change
    col = p.column
    notes: list[str] = []
    if sr.workload.has_column(col):
        notes.append(f"{col} already existed on the source (previous run not reverted); dropped it first")
        sr.workload.drop_column(col)
    sr.phase("schema_change")
    t0 = fmt_utc(utcnow())
    bg = sr.workload.start_background("schema_change", p.rate, p.pre_s + p.post_s + 3600, mix=p.mix)
    observations: list[dict[str, Any]] = []
    hook_out = None
    try:
        _sleep(sr, p.pre_s)
        before = sr.session.status() or {}
        ddl = sr.new_writers()
        try:
            alter = sr.workload.add_column(col, writers=ddl)
        finally:
            ddl.close()
        if sr.cfg.control.schema_change_hook:
            hook_out = sr.control(sr.cfg.control.schema_change_hook)
        end = time.monotonic() + p.post_s
        while time.monotonic() < end:
            _sleep(sr, min(10.0, max(0.0, end - time.monotonic())))
            obs = {"ts_utc": fmt_utc(utcnow()), **_target_column_state(sr, col)}
            st = sr.session.status() or {}
            obs["probes_completed"] = st.get("completed")
            obs["last_visible_utc"] = st.get("last_visible_utc")
            observations.append(obs)
    finally:
        st_w = bg.stop()
    after = sr.session.status() or {}
    final = observations[-1] if observations else {}
    flowing = int(after.get("completed") or 0) > int(before.get("completed") or 0) and bool(
        after.get("last_visible_utc") and after["last_visible_utc"] > alter["altered_utc"]
    )
    if final.get("present") and (final.get("non_null_rows") or 0) > 0:
        outcome = "propagated_with_manual_steps" if sr.cfg.control.schema_change_hook else "propagated_automatically"
    elif final.get("present"):
        outcome = "column_added_no_values_yet"
    elif flowing:
        outcome = "not_propagated_pipeline_ok"
    else:
        outcome = "pipeline_broken"
    first_present = next((o["ts_utc"] for o in observations if o.get("present")), None)
    return {
        "name": "schema_change",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": round(st_w.achieved_rate, 2),
        "schema_change": {
            "column": col,
            "outcome": outcome,
            "altered_utc": alter["altered_utc"],
            "column_visible_in_target_utc": first_present,
            "time_to_column_visible_s": _seconds_between(alter["altered_utc"], first_present or ""),
            "manual_hook": sr.cfg.control.schema_change_hook,
            "hook_output": (hook_out or "")[-500:],
            "observations": observations,
            "workload": st_w.summary(),
        },
        "_post": {"kind": "schema_change", "altered_utc": alter["altered_utc"]},
        "notes": "; ".join([f"outcome: {outcome}", *notes]),
        "labels": ["schema_change"],
    }


def schema_revert(sr: SubRun, entry: dict[str, Any]) -> None:
    p = sr.cfg.profiles.schema_change
    if not p.revert or sr.workload is None:
        return
    try:
        sr.workload.drop_column(p.column)
        if sr.cfg.control.schema_revert_hook:
            sr.control(sr.cfg.control.schema_revert_hook)
        entry["schema_change"]["reverted"] = True
    except Exception as exc:
        entry["schema_change"]["reverted"] = False
        sr.extra_notes.append(
            f"schema_change revert failed ({type(exc).__name__}: {exc}); "
            f"drop {p.column} from both source DBs before the next run"
        )


def profile_coldstart(sr: SubRun) -> dict[str, Any]:
    p = sr.cfg.profiles.coldstart
    t0 = fmt_utc(utcnow())
    if sr.cfg.target.kind != "lakebase" or sr.manager is None:
        return {
            "name": "coldstart",
            "started_utc": t0,
            "ended_utc": t0,
            "throughput_rows_s": None,
            "coldstart": {"status": "n/a", "reason": "target is not a Lakebase project"},
            "notes": "N/A: target is plain Postgres",
            "labels": ["coldstart"],
            "reconcile": False,
        }
    assert sr.session is not None
    from .lakebase import wait_for_state  # noqa: PLC0415

    ep = sr.cfg.target.endpoint_name
    samples: list[str] = []

    def state() -> str:
        return str(sr.manager.endpoint_state(ep).get("current_state", ""))

    def on_sample(s: str) -> None:
        samples.append(s)

    # Quiesce: stop probes, let in-flight ones land, then disconnect the agent from Lakebase.
    sr.phase("coldstart", probing=False, lakebase_connected=True)
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and int((sr.session.status() or {}).get("pending") or 0) > 0:
        time.sleep(2)
    sr.phase("coldstart", probing=False, lakebase_connected=False)
    sr.sync()
    t_quiet = fmt_utc(utcnow())
    result: dict[str, Any] = {"quiesced_utc": t_quiet}

    # 1. suspendability with the apply engine running
    reached, el, last = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, on_sample)
    susp: dict[str, Any] = {
        "apply_engine": "running",
        "suspended": reached,
        "after_s": round(el, 1) if reached else None,
        "last_state": last,
        "api_last_active_time": sr.manager.endpoint_state(ep).get("last_active_time"),
    }
    apply_stopped = False
    if not reached:
        susp["note"] = f"compute did not suspend within {p.max_idle_wait_s:.0f}s with the apply engine running"
        if p.stop_apply_if_never_suspends:
            sr.control(sr.cfg.control.outage_start, timeout_s=sr.cfg.control.stop_timeout_s)
            apply_stopped = True
            r2, el2, _l2 = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, on_sample)
            susp["with_apply_stopped"] = {"suspended": r2, "after_s": round(el2, 1) if r2 else None}
    result["suspendability"] = susp
    can_raw = reached or bool(susp.get("with_apply_stopped", {}).get("suspended"))

    # 2. raw cold start x N
    raw: list[dict[str, Any]] = []
    if can_raw:
        for i in range(p.raw_samples):
            ok, el_w, _ = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, on_sample)
            if not ok:
                raw.append({"sample": i + 1, "skipped": "compute did not re-suspend"})
                continue
            cid = sr.session.command("raw_coldstart", timeout_s=300)
            r = sr.session.wait_result(cid, 420, alive=sr.agent_alive)
            raw.append({"sample": i + 1, "waited_for_suspend_s": round(el_w, 1), **r})
    result["raw_cold_start"] = raw if can_raw else "n/a (compute never suspended)"
    result["raw_cold_start_ms"] = [r.get("total_ms") for r in raw if r.get("ok")]
    result["raw_cold_start_apply_engine"] = "stopped" if apply_stopped else "running"

    # 3. end-to-end cold start (apply engine running, probe written while suspended)
    if apply_stopped:
        sr.control(sr.cfg.control.outage_end, timeout_s=sr.cfg.control.start_timeout_s)
        apply_stopped = False
    e2e: list[dict[str, Any]] = []
    for i in range(p.e2e_samples):
        ok, el_w, last_w = wait_for_state(state, {"IDLE"}, p.max_idle_wait_s, p.state_poll_s, on_sample)
        if not ok:
            e2e.append(
                {
                    "sample": i + 1,
                    "status": "n/a",
                    "reason": f"compute not suspended with apply engine running (state {last_w})",
                }
            )
            continue
        cid = sr.session.command("e2e_coldstart", timeout_s=p.e2e_timeout_s)
        r = sr.session.wait_result(cid, p.e2e_timeout_s + 120, alive=sr.agent_alive)
        e2e.append({"sample": i + 1, "waited_for_suspend_s": round(el_w, 1), **r})
    result["e2e_cold_start"] = e2e
    try:
        status_out = sr.control(["status"], timeout_s=120)
        result["apply_engine_status_after"] = status_out[-800:]
    except ControlError as exc:
        result["apply_engine_status_after"] = f"status failed: {exc}"
    result["states_seen"] = sorted(set(samples))
    result["status"] = "measured" if can_raw else "n/a"
    sr.phase("coldstart:done", probing=False, lakebase_connected=True)
    n_ok = [x.get("latency_ms") for x in e2e if x.get("latency_ms") is not None]
    notes = (
        "N/A: compute never suspended, so idle cost reflects the 2 CU floor"
        if not can_raw
        else f"suspended after {susp.get('after_s')}s; raw cold start ms {result['raw_cold_start_ms']}; "
        f"e2e latency ms {n_ok}"
    )
    return {
        "name": "coldstart",
        "started_utc": t0,
        "ended_utc": fmt_utc(utcnow()),
        "throughput_rows_s": None,
        "coldstart": result,
        "notes": notes,
        "labels": ["coldstart"],
        "reconcile": True,
    }


PROFILES: dict[str, Callable[[SubRun], dict[str, Any]]] = {
    "idle": profile_idle,
    "steady": profile_steady,
    "burst": profile_burst,
    "hot_row": profile_hot_row,
    "deletes": profile_deletes,
    "outage": profile_outage,
    "schema_change": profile_schema_change,
    "coldstart": profile_coldstart,
}


def copy_into(src: Path, dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    for p in src.iterdir():
        if p.is_file():
            shutil.copy2(p, dst / p.name)
