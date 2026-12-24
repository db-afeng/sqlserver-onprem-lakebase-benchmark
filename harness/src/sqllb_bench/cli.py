"""``sqllb-bench`` command line."""

from __future__ import annotations

import functools
import json
import logging
import socket
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import click

from . import __version__, harness_version
from .config import ArchConfig, load_config, parse_profiles, state_dir
from .creds import DEFAULT_ENV_FILE, CredentialRef, Resolver


def _cfg(path: str, arch: str | None = None) -> ArchConfig:
    cfg = load_config(path)
    if arch and arch.lower() != cfg.arch:
        raise click.BadParameter(f"--arch {arch} does not match config arch {cfg.arch}")
    return cfg


def _echo_json(obj: Any) -> None:
    click.echo(json.dumps(obj, indent=2, default=str))


@click.group()
@click.version_option(__version__, prog_name="sqllb-bench")
@click.option("--log-level", default="INFO", show_default=True)
def main(log_level: str) -> None:
    """SQL Server -> Lakebase CDC benchmark harness."""
    logging.basicConfig(level=log_level.upper(), format="%(asctime)s %(levelname)s %(name)s: %(message)s")


# ------------------------------------------------------------------------------------------------ run ---


@main.command()
@click.option(
    "--arch", default=None, help="Architecture id (d2, x2, ...). Default config: <state>/archs/<ARCH>/harness.yaml"
)
@click.option("--group", "group_name", default=None, help="Run a whole group together (e.g. G1 = D3, D4, X1)")
@click.option(
    "--config",
    "config_paths",
    multiple=True,
    type=click.Path(exists=True, dir_okay=False),
    help="harness.yaml; repeat once per group member. Default: from --arch / --group",
)
@click.option("--variant", "variants", default=None, help="Comma-separated subset of the declared variants")
@click.option(
    "--pollinginterval",
    type=click.Choice(["5", "1"]),
    default=None,
    help="Run only the variant with this CDC capture-job pollinginterval (CDC archs: pi5 / pi1)",
)
@click.option("--profiles", default="all", show_default=True, help="e.g. 1-8, 1,2,5 or idle,steady")
@click.option("--agent-title", default="sqllb-bench run", show_default=True, help="Recorded in RUN_IN_PROGRESS.")
@click.option("--runner", type=click.Choice(["ecs", "local"]), default=None, help="Override runner.kind.")
@click.option("--run-id", default=None, help="Default: UTC timestamp.")
@click.option("--state-dir", type=click.Path(file_okay=False), default=None)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
@click.option("--no-stop-others", is_flag=True, help="Do not stop other registered archs (debug only).")
@click.option("--partial-group", is_flag=True, help="Allow a subset of a group's members (debug only).")
@click.option(
    "--window-wait-min",
    type=click.FloatRange(min=0),
    default=45.0,
    show_default=True,
    help="Wait this long for <state>/*_WINDOW files (another build using the shared source) to go away.",
)
@click.option("--window-poll-s", type=click.FloatRange(min=1), default=30.0, show_default=True)
@click.option(
    "--skip-cloudflare-check",
    is_flag=True,
    help="Do not run the Cloudflare Free-plan check (cloudflare.script plan --json) before and after the run. "
    "Without it, a report with ok: false or a timeout refuses the run, and a missing or unusable check is a "
    "warning. Recorded as a caveat in summary.json.",
)
@click.option(
    "--aws-session-ends",
    "aws_session_ends",
    envvar="SQLLB_AWS_SESSION_ENDS",
    default=None,
    metavar="UTC",
    help="When the AWS SSO session ends (ISO-8601 UTC, e.g. 2026-12-24T16:00Z; env SQLLB_AWS_SESSION_ENDS). The run "
    "is refused unless its estimated end (run_estimate.*) is at least run_estimate.margin_s (30 min) earlier. "
    "Without it the estimate and a WARNING are printed. The harness cannot read this itself: the CLI cache's "
    "expiresAt is only the 1-hour access token.",
)
def run(
    arch: str | None,
    group_name: str | None,
    config_paths: tuple[str, ...],
    variants: str | None,
    pollinginterval: str | None,
    profiles: str,
    agent_title: str,
    runner: str | None,
    run_id: str | None,
    state_dir: str | None,
    env_file: str,
    no_stop_others: bool,
    partial_group: bool,
    window_wait_min: float,
    window_poll_s: float,
    skip_cloudflare_check: bool,
    aws_session_ends: str | None,
) -> None:
    """Execute the run protocol (contract §5, §9) for one architecture or one group."""
    import os  # noqa: PLC0415

    from .cloudflare import CloudflarePlanRefused  # noqa: PLC0415
    from .config import default_config_path  # noqa: PLC0415
    from .estimate import ENV_VAR, SessionGuardRefused, parse_session_end  # noqa: PLC0415
    from .marker import MarkerExists  # noqa: PLC0415
    from .run import RunOptions, RunOrchestrator  # noqa: PLC0415

    session_end = None
    if aws_session_ends:
        try:
            session_end = parse_session_end(aws_session_ends)
        except ValueError as exc:
            raise click.BadParameter(str(exc), param_hint="--aws-session-ends") from None
    from_env = bool(aws_session_ends) and os.environ.get(ENV_VAR) == aws_session_ends
    st = Path(state_dir) if state_dir else _state()
    cfgs = _run_configs(st, arch, group_name, config_paths, default_config_path)
    opts = RunOptions(
        variants=[v.strip() for v in variants.split(",")] if variants else None,
        pollinginterval=int(pollinginterval) if pollinginterval else None,
        profiles=parse_profiles(profiles),
        agent_title=agent_title,
        run_id=run_id,
        runner_kind=runner,
        env_file=Path(env_file),
        stop_others=not no_stop_others,
        partial_group=partial_group,
        window_wait_s=window_wait_min * 60,
        window_poll_s=window_poll_s,
        skip_cloudflare_check=skip_cloudflare_check,
        aws_session_ends=session_end,
        aws_session_source=f"env {ENV_VAR}" if from_env else ("--aws-session-ends" if session_end else ""),
    )
    try:
        orch = RunOrchestrator(cfgs, opts, state=st)
    except ValueError as exc:
        raise click.UsageError(str(exc)) from None
    try:
        rc = orch.execute()
    except (MarkerExists, CloudflarePlanRefused, SessionGuardRefused) as exc:
        click.echo(f"refusing to start: {exc}", err=True)
        sys.exit(2)
    for d in orch.completed:
        click.echo(f"results: {d}")
    sys.exit(rc)


def _run_configs(
    st: Path, arch: str | None, group_name: str | None, paths: tuple[str, ...], default_path: Any
) -> list[ArchConfig]:
    if paths:
        cfgs = [load_config(p) for p in paths]
    elif group_name:
        cfgs = []
        for p in sorted((st / "archs").glob("*/harness.yaml")):
            try:
                c = load_config(p)
            except Exception:  # noqa: S112 - other archs' files may not validate; they are not members then
                continue
            if c.group and c.group.name == group_name.upper():
                cfgs.append(c)
        if not cfgs:
            raise click.UsageError(f"no valid harness.yaml under {st / 'archs'} declares group {group_name}")
    elif arch:
        cfgs = [load_config(default_path(arch, st))]
    else:
        raise click.UsageError("give --arch, --group or --config")
    if arch and len(cfgs) == 1 and cfgs[0].arch != arch.lower():
        raise click.UsageError(f"--arch {arch} does not match config arch {cfgs[0].arch}")
    if group_name and any(c.group is None or c.group.name != group_name.upper() for c in cfgs):
        raise click.UsageError(f"every config must declare group {group_name}")
    if cfgs[0].group and not group_name and len(cfgs) == 1:
        g = cfgs[0].group
        raise click.UsageError(
            f"{cfgs[0].arch} belongs to group {g.name} ({', '.join(g.members)}); run the group "
            f"with --group {g.name} (or --partial-group --config ... to debug one member)"
        )
    return cfgs


@main.command()
@click.argument("run_dir", type=click.Path(exists=True, file_okay=False))
@click.option("--json", "as_json", is_flag=True, help="Print the full regenerated summary.json instead of a brief")
def summarize(run_dir: str, as_json: bool) -> None:
    """Regenerate summary.json and notes.md of a result dir from its raw files (latencies.csv, events.csv,
    cu_timeline.csv, rtt.csv, workload.log) and the run's own records in summary.json, with the same code as a live
    run. Idempotent. In a group, the other members' latencies.csv of the same sub-run (sibling dirs) are read too.
    Refuses a dir of the run that holds RUN_IN_PROGRESS."""
    from .marker import RunMarker  # noqa: PLC0415
    from .report import brief, summarize_dir  # noqa: PLC0415

    d = Path(run_dir).resolve()
    st = _state()
    m = RunMarker(st).read()
    in_results = d.is_relative_to((st / "results").resolve())
    if m and m.get("run_id") and in_results and d.name.startswith(str(m["run_id"])):
        raise click.ClickException(f"{d} belongs to the run in progress ({m.get('arch')} {m.get('run_id')})")
    try:
        summary = summarize_dir(d, harness=harness_version())
    except FileNotFoundError as exc:
        raise click.ClickException(str(exc)) from None
    _echo_json(summary if as_json else brief(summary))


@main.command("validate-config")
@click.argument("paths", nargs=-1, required=True, type=click.Path(dir_okay=False))
@click.option("--json", "as_json", is_flag=True, help="Machine-readable output")
def validate_config(paths: tuple[str, ...], as_json: bool) -> None:
    """Load harness.yaml file(s) with the harness's own loader; print OK or the validation errors."""
    from .validate import validate_file  # noqa: PLC0415

    results = [validate_file(Path(p)) for p in paths]
    if as_json:
        _echo_json(results)
    else:
        for r in results:
            click.echo(r["text"])
    sys.exit(0 if all(r["ok"] for r in results) else 1)


@main.command("config-schema")
@click.option("--format", "fmt", type=click.Choice(["md", "json"]), default="md", show_default=True)
def config_schema(fmt: str) -> None:
    """Print the harness.yaml field reference (markdown) or JSON Schema, generated from the loader's models."""
    if fmt == "json":
        _echo_json(ArchConfig.model_json_schema(by_alias=True))
    else:
        from .validate import schema_reference  # noqa: PLC0415

        click.echo(schema_reference())


@main.command("capture-state")
@click.option("--config", "config_path", type=click.Path(exists=True, dir_okay=False), default=None)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
@click.option(
    "--capture-agent",
    type=click.Choice(["cdc_capture_job", "log_reader_agent", "change_tracking"]),
    default="cdc_capture_job",
    show_default=True,
    help="Which gate to evaluate",
)
def capture_state_cmd(config_path: str | None, env_file: str, capture_agent: str) -> None:
    """Read-only: what captures bench_cdc right now (CDC job vs Log Reader Agent), capture instances, CT."""
    from .capture import check_capture_state, read_capture_state  # noqa: PLC0415
    from .db import mssql_connect, source_params  # noqa: PLC0415

    cfg = _cfg_or_default(config_path)
    conn = mssql_connect(
        source_params(cfg, Resolver(env_file=Path(env_file)), side="local", database="master", admin=True)
    )
    try:
        st = read_capture_state(conn, cfg.source.cdc_database, cfg.source.ct_database)
    finally:
        conn.close()
    problems = check_capture_state(st, capture_agent, cfg.source.cdc_database, cfg.source.ct_database)
    _echo_json({"state": st, "gate": capture_agent, "problems": problems})
    sys.exit(0 if not problems else 1)


@main.command("schema-restore")
@click.option(
    "--source",
    "capture",
    type=click.Choice(["cdc", "ct"]),
    required=True,
    help="cdc: disable dbo_orders_v2 + DROP COLUMN on bench_cdc; ct: DROP COLUMN on bench_ct",
)
@click.option("--config", "config_path", type=click.Path(exists=True, dir_okay=False), default=None)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
@click.option("--yes", is_flag=True, help="Required: this changes the shared source")
def schema_restore(capture: str, config_path: str | None, env_file: str, yes: bool) -> None:
    """Undo an unfinished profile-7 schema change (the run teardown normally does this itself)."""
    from .capture import SchemaChange  # noqa: PLC0415
    from .db import mssql_connect, source_params  # noqa: PLC0415

    if not yes:
        raise click.ClickException("refusing to change the shared source without --yes")
    _refuse_if_source_in_use("let that run restore")
    cfg = _cfg_or_default(config_path)
    params = source_params(cfg, Resolver(env_file=Path(env_file)), side="local", database="master", admin=True)
    sc = SchemaChange(
        connect=lambda: mssql_connect(params),
        capture=capture,
        database=cfg.source.cdc_database if capture == "cdc" else cfg.source.ct_database,
        schema=cfg.source.db_schema,
        table=cfg.source.orders_table,
        column=cfg.profiles.schema_change.column,
    )
    res = sc.restore()
    _echo_json({**res, "steps": sc.log})
    sys.exit(0 if (res.get("verify") or {}).get("ok") else 1)


def _cfg_or_default(config_path: str | None) -> ArchConfig:
    if config_path:
        return load_config(config_path)
    return ArchConfig.model_validate({"arch": "x1", "capture": "cdc", "target": {"kind": "postgres", "host": "unused"}})


def _state() -> Path:
    return state_dir()


def _refuse_if_source_in_use(why: str) -> None:
    """Manual commands that change the shared source refuse (no waiting) while a run or a *_WINDOW holds it."""
    from .marker import RunMarker, find_windows  # noqa: PLC0415

    st = _state()
    m = RunMarker(st).read()
    if m:
        raise click.ClickException(f"RUN_IN_PROGRESS exists ({m.get('arch')} {m.get('run_id')}); {why}")
    wins = find_windows(st)
    if wins:
        detail = "; ".join(f"{w['name']}: {w['content'][:200]}" for w in wins)
        raise click.ClickException(f"another build is using the shared source ({detail}); try again when it is done")


@main.command("set-polling-interval")
@click.argument("seconds", type=int)
@click.option(
    "--config",
    "config_path",
    type=click.Path(exists=True, dir_okay=False),
    default=None,
    help="Arch config for source connection settings (default: built-in defaults).",
)
@click.option("--database", default="bench_cdc", show_default=True)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
def set_polling_interval_cmd(seconds: int, config_path: str | None, database: str, env_file: str) -> None:
    """Set the CDC capture job pollinginterval on bench_cdc (sys.sp_cdc_change_job) and restart the job."""
    from .db import mssql_connect, source_params  # noqa: PLC0415
    from .polling import get_polling_interval, set_polling_interval  # noqa: PLC0415

    _refuse_if_source_in_use("the capture job is that run's")
    cfg = _cfg_or_default(config_path)
    resolver = Resolver(env_file=Path(env_file))
    conn = mssql_connect(source_params(cfg, resolver, side="local", database=database, admin=True))
    try:
        before = get_polling_interval(conn, database)
        after = set_polling_interval(conn, seconds, database)
    finally:
        conn.close()
    _echo_json({"database": database, "before_s": before, "after_s": after})
    if after != seconds:
        sys.exit(1)


# ------------------------------------------------------------------------------------- probe agent ---


@main.command()
@click.option("--session-uri", required=True, help="s3://bucket/sessions/<ARCH>/<run_id>/ or a local dir")
@click.option("--region", default=None)
@click.option("--aws-profile", default=None)
def agent(session_uri: str, region: str | None, aws_profile: str | None) -> None:
    """Probe agent (the ECS task entrypoint): probes + RTT + commands for one session."""
    from .agent import run_agent  # noqa: PLC0415

    sys.exit(run_agent(session_uri, region=region, aws_profile=aws_profile))


@main.command()
@click.option("--host", default="172.28.0.10", show_default=True)
@click.option("--port", default=1433, show_default=True)
@click.option("--user", "user", default=None, help="Login (literal). With --password-secret, also runs SELECT 1.")
@click.option("--password-secret", default=None, help="Secrets Manager id holding the password")
@click.option("--password-key", default="password", show_default=True)
@click.option("--samples", default=5, show_default=True)
def smoke(host: str, port: int, user: str | None, password_secret: str | None, password_key: str, samples: int) -> None:
    """Connectivity smoke test from wherever this runs (ECS: through the Mesh route): TCP, then SELECT 1."""
    out: dict[str, Any] = {"host": host, "port": port, "harness_version": harness_version()}
    tcp = []
    for _ in range(samples):
        t0 = time.perf_counter()
        try:
            with socket.create_connection((host, port), timeout=10):
                tcp.append(round((time.perf_counter() - t0) * 1000, 2))
        except OSError as exc:
            out["tcp_error"] = f"{type(exc).__name__}: {exc}"
            break
        time.sleep(0.2)
    out["tcp_connect_ms"] = tcp
    out["tcp_ok"] = len(tcp) == samples
    if out["tcp_ok"] and user and password_secret:
        from .db import MssqlParams, drain_results, mssql_connect  # noqa: PLC0415

        res = Resolver(env_file=None)
        try:
            pw = res.resolve(CredentialRef(secret=password_secret, key=password_key))
            conn = mssql_connect(
                MssqlParams(host=host, port=port, user=user, password=pw, database="master", appname="sqllb-smoke")
            )
            rtts = []
            cur = conn.cursor()
            for _ in range(samples):
                t0 = time.perf_counter()
                cur.execute("SELECT 1")
                cur.fetchall()
                drain_results(cur)
                rtts.append(round((time.perf_counter() - t0) * 1000, 2))
            conn.close()
            out["select1_ms"] = rtts
            out["select1_ok"] = True
        except Exception as exc:
            out["select1_ok"] = False
            out["select1_error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
    click.echo("SMOKE " + json.dumps(out))
    sys.exit(0 if out["tcp_ok"] and out.get("select1_ok", True) else 1)


@main.command("ecs-smoke")
@click.option("--state-dir", type=click.Path(file_okay=False), default=None)
@click.option("--aws-profile", default="aws-sandbox-field-eng_databricks-sandbox-admin", show_default=True)
@click.option("--host", default="172.28.0.10", show_default=True)
@click.option("--port", default=1433, show_default=True)
@click.option("--user", default=None)
@click.option("--password-secret", default=None)
@click.option("--timeout", default=900, show_default=True)
def ecs_smoke(
    state_dir: str | None,
    aws_profile: str,
    host: str,
    port: int,
    user: str | None,
    password_secret: str | None,
    timeout: int,
) -> None:
    """Run ``smoke`` as a one-off ECS task in the benchmark VPC and print its result."""
    from .runner import EcsProbeRunner, HarnessOutputs  # noqa: PLC0415

    st = Path(state_dir) if state_dir else _state()
    outputs = HarnessOutputs.load(st / "outputs" / "harness.json")
    r = EcsProbeRunner(outputs, aws_profile=aws_profile, arch="harness", run_id=f"smoke-{int(time.time())}")
    cmd = ["smoke", "--host", host, "--port", str(port)]
    if user and password_secret:
        cmd += ["--user", user, "--password-secret", password_secret]
    res = r.run_oneoff(cmd, timeout_s=timeout)
    _echo_json(res)
    sys.exit(0 if res.get("exit_code") == 0 else 1)


# ----------------------------------------------------------------------------------- standalone tools ---


@main.command()
@click.option("--config", "config_path", required=True, type=click.Path(exists=True, dir_okay=False))
@click.option("--duration", default=60.0, show_default=True)
@click.option("--interval-ms", default=1000, show_default=True)
@click.option("--out", "out_path", type=click.Path(dir_okay=False), default="rtt.csv", show_default=True)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
def rtt(config_path: str, duration: float, interval_ms: int, out_path: str, env_file: str) -> None:
    """Sample SELECT 1 RTT to SQL Server (Mac side) -> rtt.csv + p50/p95/p99."""
    from .clock import HarnessClock  # noqa: PLC0415
    from .db import mssql_connect, source_params  # noqa: PLC0415
    from .probe import EventLog  # noqa: PLC0415
    from .rtt import RttSampler  # noqa: PLC0415
    from .stats import pct3  # noqa: PLC0415

    cfg = load_config(config_path)
    params = source_params(cfg, Resolver(env_file=Path(env_file)), side="local")
    s = RttSampler(lambda: mssql_connect(params), HarnessClock.create(), EventLog(), interval_ms)
    s.start()
    time.sleep(duration)
    s.stop()
    Path(out_path).write_text(s.to_csv(), encoding="utf-8")
    _echo_json(
        {
            "out": out_path,
            **pct3([x.rtt_ms for x in s.samples() if x.ok and x.rtt_ms is not None]),
            "n": len(s.samples()),
        }
    )


@main.command()
@click.option("--config", "config_path", required=True, type=click.Path(exists=True, dir_okay=False))
@click.option("--rate", default=100.0, show_default=True)
@click.option("--duration", default=60.0, show_default=True)
@click.option("--mix", default="60/30/10", show_default=True, help="insert/update/delete weights")
@click.option("--burst", type=int, default=None, help="Instead of a rate phase: insert N rows in one txn.")
@click.option("--log", "log_path", type=click.Path(dir_okay=False), default="workload.log", show_default=True)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
def workload(
    config_path: str, rate: float, duration: float, mix: str, burst: int | None, log_path: str, env_file: str
) -> None:
    """Run the workload generator standalone (writes identical ops to bench_cdc and bench_ct)."""
    from .config import Mix  # noqa: PLC0415
    from .db import mssql_connect, source_params  # noqa: PLC0415
    from .marker import RunMarker  # noqa: PLC0415
    from .workload import SourceWriters, Workload, WorkloadLog  # noqa: PLC0415

    cfg = load_config(config_path)
    m = RunMarker(_state()).read()
    if m:
        raise click.ClickException(
            f"RUN_IN_PROGRESS exists ({m.get('arch')} {m.get('run_id')}); only that run may load SQL Server"
        )
    i, u, d = (int(x) for x in mix.split("/"))
    res = Resolver(env_file=Path(env_file))
    conns: dict[str, Callable[[], Any]] = {}
    for db in (cfg.source.cdc_database, cfg.source.ct_database):
        p = source_params(cfg, res, side="local", database=db)
        conns[db] = functools.partial(mssql_connect, p)
    wl = Workload(
        SourceWriters(conns),
        schema=cfg.source.db_schema,
        table=cfg.source.orders_table,
        batch_interval_ms=cfg.workload.batch_interval_ms,
        seed=cfg.workload.seed,
        log=WorkloadLog(Path(log_path)),
        mix=Mix(insert=i, update=u, delete=d),
    )
    try:
        if burst:
            _echo_json(wl.burst(burst))
        else:
            _echo_json(wl.run_rate("standalone", rate, duration).summary())
    finally:
        wl.writers.close()


@main.command()
@click.option("--config", "config_path", required=True, type=click.Path(exists=True, dir_okay=False))
@click.option("--settle-timeout", default=0.0, show_default=True, help="Wait up to N s for the target to catch up.")
@click.option("--out", "out_path", type=click.Path(dir_okay=False), default=None)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
def reconcile(config_path: str, settle_timeout: float, out_path: str | None, env_file: str) -> None:
    """Row counts + per-row MD5 (SQL Server HASHBYTES vs Postgres md5) for the arch's source DB vs target."""
    from .db import mssql_connect, pg_connect, source_params, target_params  # noqa: PLC0415
    from .reconcile import Reconciler  # noqa: PLC0415

    cfg = load_config(config_path)
    res = Resolver(env_file=Path(env_file))
    mgr = None
    if cfg.target.kind == "lakebase" and not cfg.target.host:
        from .lakebase import LakebaseManager  # noqa: PLC0415

        mgr = LakebaseManager(cfg.databricks_profile)
    sp = source_params(cfg, res, side="local")
    tp = target_params(cfg, res, manager=mgr)
    t = cfg.target
    rec = Reconciler(
        lambda: mssql_connect(sp),
        lambda: pg_connect(tp),
        source_schema=cfg.source.db_schema,
        target_schema=t.db_schema,
        table_names={
            "probe": (cfg.source.probe_table, t.probe_table),
            "orders": (cfg.source.orders_table, t.orders_table),
        },
        precision=cfg.reconcile.timestamp_precision,
        log=lambda m: click.echo(m, err=True),
    )
    result = rec.settle_and_reconcile(settle_timeout_s=settle_timeout, poll_s=cfg.reconcile.settle_poll_s)
    corr = result.correctness()
    if out_path:
        Path(out_path).write_text(json.dumps(corr, indent=2, default=str), encoding="utf-8")
    _echo_json(corr)
    sys.exit(0 if result.settled else 1)


# ------------------------------------------------------------------------------------------- lakebase ---


@main.group()
def lakebase() -> None:
    """Lakebase project manager (one project per architecture: sqllb-<id>)."""


@lakebase.command("create")
@click.option("--arch", required=True, help="Architecture id; project id becomes sqllb-<arch>[-<suffix>]")
@click.option("--suffix", default=None, help="Optional run suffix for the project id")
@click.option("--profile", "dbx_profile", default="sqlserver-lakebase", show_default=True)
@click.option("--aws-profile", default="aws-sandbox-field-eng_databricks-sandbox-admin", show_default=True)
@click.option("--env-file", type=click.Path(dir_okay=False), default=str(DEFAULT_ENV_FILE), show_default=True)
@click.option("--secret-name", default=None, help="Default: sqllb-bench/lakebase/<arch>[-<suffix>]")
@click.option("--skip-setup", is_flag=True, help="Only create the project + enforce compute settings")
def lakebase_create(
    arch: str,
    suffix: str | None,
    dbx_profile: str,
    aws_profile: str,
    env_file: str,
    secret_name: str | None,
    skip_setup: bool,
) -> None:
    """Create sqllb-<id> (2-16 CU, scale-to-zero, 5 min suspend), bench schema/tables, roles, secrets."""
    from .lakebase import LakebaseManager, project_id_for  # noqa: PLC0415

    mgr = LakebaseManager(dbx_profile)
    pid = project_id_for(arch, suffix)
    out: dict[str, Any] = {"project": pid}
    if mgr.project_exists(pid):
        out["created"] = False
    else:
        mgr.create_project(pid, arch)
        out["created"] = True
    out["native_login"] = mgr.ensure_native_login(pid)
    ep = f"projects/{pid}/branches/production/endpoints/primary"
    enf = mgr.enforce_endpoint(ep)
    out["endpoint"] = enf.__dict__
    if not enf.ok:
        _echo_json(out)
        raise click.ClickException(f"endpoint settings not applied: {enf.detail}")
    if not skip_setup:
        sid = arch.lower() + (f"-{suffix.lower()}" if suffix else "")
        out["target"] = mgr.setup_target(
            pid,
            sid,
            secret_name=secret_name,
            env_file=Path(env_file),
            aws_profile=aws_profile,
            log=lambda m: click.echo(m, err=True),
        )
    _echo_json(out)


@lakebase.command("delete")
@click.option("--project", required=True, help="Project id, e.g. sqllb-harness-test")
@click.option("--purge", is_flag=True, help="Hard delete now (otherwise soft delete; id reserved 7 days)")
@click.option("--profile", "dbx_profile", default="sqlserver-lakebase", show_default=True)
@click.option("--delete-secret", "secret_name", default=None, help="Also force-delete this Secrets Manager secret")
@click.option("--aws-profile", default="aws-sandbox-field-eng_databricks-sandbox-admin", show_default=True)
@click.option("--yes", is_flag=True, help="Required: confirms the permanent delete")
def lakebase_delete(
    project: str, purge: bool, dbx_profile: str, secret_name: str | None, aws_profile: str, yes: bool
) -> None:
    from .lakebase import LakebaseManager, delete_secret  # noqa: PLC0415

    if not yes:
        raise click.ClickException("refusing to delete without --yes")
    if not project.startswith("sqllb-"):
        raise click.ClickException("only sqllb-* projects can be deleted with this tool")
    LakebaseManager(dbx_profile).delete_project(project, purge=purge)
    if secret_name:
        delete_secret(secret_name, aws_profile=aws_profile, region="us-west-2")
    _echo_json({"deleted": project, "purge": purge, "secret_deleted": secret_name})


@lakebase.command("status")
@click.option("--project", required=True)
@click.option("--profile", "dbx_profile", default="sqlserver-lakebase", show_default=True)
def lakebase_status(project: str, dbx_profile: str) -> None:
    from .lakebase import LakebaseManager  # noqa: PLC0415

    mgr = LakebaseManager(dbx_profile)
    ep = f"projects/{project}/branches/production/endpoints/primary"
    chk = mgr.check_endpoint(ep)
    st = mgr.endpoint_state(ep)
    _echo_json(
        {
            "check": chk.__dict__,
            "current_state": st.get("current_state"),
            "pending_state": st.get("pending_state"),
            "last_active_time": st.get("last_active_time"),
            "host": (st.get("hosts") or {}).get("host"),
        }
    )


@lakebase.command("timeline")
@click.option("--project", required=True)
@click.option("--duration", default=60.0, show_default=True)
@click.option("--interval", default=5.0, show_default=True)
@click.option("--out", "out_path", default="cu_timeline.csv", show_default=True)
@click.option("--profile", "dbx_profile", default="sqlserver-lakebase", show_default=True)
def lakebase_timeline(project: str, duration: float, interval: float, out_path: str, dbx_profile: str) -> None:
    """Poll compute state / CU fields into cu_timeline.csv."""
    from .lakebase import CuTimeline, LakebaseManager  # noqa: PLC0415

    tl = CuTimeline(LakebaseManager(dbx_profile), f"projects/{project}/branches/production/endpoints/primary", interval)
    tl.start()
    time.sleep(duration)
    tl.stop()
    Path(out_path).write_text(tl.to_csv(), encoding="utf-8")
    _echo_json({"out": out_path, "samples": len(tl.rows()), "last": tl.latest()})


# ----------------------------------------------------------------------------------------------- cost ---


@main.command()
@click.option("--arch", required=True)
@click.option("--config", "config_path", required=True, type=click.Path(exists=True, dir_okay=False))
@click.option("--run", "run_id", required=True, help="Run id (results/<ARCH>/<run_id>/summary.json is updated)")
@click.option("--state-dir", type=click.Path(file_okay=False), default=None)
def cost(arch: str, config_path: str, run_id: str, state_dir: str | None) -> None:
    """(Re)collect cost for a finished run window; billing rows lag by hours, so run this again later."""
    from .cost import collect_cost  # noqa: PLC0415
    from .results import write_json  # noqa: PLC0415

    cfg = _cfg(config_path, arch)
    st = Path(state_dir) if state_dir else _state()
    d = st / "results" / cfg.arch_upper / run_id
    summary = json.loads((d / "summary.json").read_text())
    cold = next((p for p in summary.get("profiles", []) if p.get("name") == "coldstart"), None)
    suspends = ((cold or {}).get("coldstart") or {}).get("suspendability", {}).get("suspended") if cold else None
    if "changes_breakdown" in summary:  # all workload rows + every probe write (harness >= af75bbc+1)
        changes = int(summary.get("changes") or 0)
    else:  # older summaries counted workload rows only
        changes = int(summary.get("changes") or 0) + sum(int(p.get("n") or 0) for p in summary.get("profiles", []))
    c, detail = collect_cost(
        cfg,
        start_utc=summary["started_utc"],
        end_utc=summary["ended_utc"],
        changes=changes,
        suspends=suspends,
    )
    summary["cost"] = c
    write_json(d / "summary.json", summary)
    write_json(d / "cost_detail.json", detail)
    _echo_json(c)


if __name__ == "__main__":  # pragma: no cover
    main()
