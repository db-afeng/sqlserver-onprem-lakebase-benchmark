"""Source capture state (contract §9): what reads the SQL Server log during a run, and the profile-7 hook.

* ``read_capture_state`` snapshots ``sys.databases`` (published / CDC / recovery model), ``msdb.dbo.cdc_jobs``,
  the CDC capture job's Agent state, replication Log Reader Agent jobs, the CDC capture instances on
  ``dbo.orders`` and Change Tracking on ``bench_ct``. It is recorded in summary.json.
* ``check_capture_state`` fails fast when a run captured by the CDC capture job (every CDC arch except X3)
  finds ``bench_cdc`` published, a Distributor / distribution database / publication left behind, the capture
  job missing or not running, or leftovers of an unfinished schema change. The run checks it before it starts
  and again right before every profile.
* ``SchemaChange`` is the harness-owned profile-7 hook and restore. CDC source: ADD COLUMN, then a second capture
  instance ``dbo_orders_v2`` with the same role / filegroup / net-changes as ``dbo_orders``. Restore: disable
  ``dbo_orders_v2``, DROP COLUMN, verify ``dbo_orders`` and the capture job are intact. CT source: ADD, and DROP
  after the arch's last run.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from .clock import fmt_utc, utcnow
from .db import drain_results
from .sqlident import mssql_ident

V2_SUFFIX = "_v2"


class CaptureStateError(RuntimeError):
    pass


def _rows(conn: Any, sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
    cur = conn.cursor(as_dict=True)
    if params:
        cur.execute(sql, params)
    else:
        cur.execute(sql)
    out = [dict(r) for r in cur.fetchall()]
    drain_results(cur)
    return out


def read_capture_state(
    conn: Any, cdc_db: str = "bench_cdc", ct_db: str = "bench_ct", schema: str = "dbo", table: str = "orders"
) -> dict[str, Any]:
    """Read-only snapshot (needs the admin login: msdb + cdc schema access)."""
    st: dict[str, Any] = {"checked_utc": fmt_utc(utcnow())}
    st["databases"] = _rows(
        conn,
        (
            "SELECT name, is_published, is_merge_published, is_subscribed, is_distributor, is_cdc_enabled, "
            "recovery_model_desc FROM sys.databases WHERE name IN (%s, %s) OR is_distributor = 1"
        ),
        (cdc_db, ct_db),
    )
    st["cdc_jobs"] = _rows(
        conn,
        (
            "SELECT job_type, pollinginterval, continuous, maxtrans, maxscans, retention, threshold "
            "FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(%s)"
        ),
        (cdc_db,),
    )
    st["capture_job"] = _rows(
        conn,
        (
            "SELECT j.name, j.enabled, CASE WHEN a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL "
            "THEN 1 ELSE 0 END AS running FROM msdb.dbo.cdc_jobs c JOIN msdb.dbo.sysjobs j ON j.job_id = c.job_id "
            "LEFT JOIN msdb.dbo.sysjobactivity a ON a.job_id = j.job_id "
            "AND a.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions) "
            "WHERE c.database_id = DB_ID(%s) AND c.job_type = N'capture'"
        ),
        (cdc_db,),
    )
    # Replication leftovers, the same checks X3's own source restore verifies: a Distributor (server level), the
    # distribution database, and publication metadata in bench_cdc.
    st["replication"] = _rows(
        conn,
        (
            "SELECT CASE WHEN DB_ID(N'distribution') IS NOT NULL THEN 1 ELSE 0 END AS distribution_db_exists, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.servers WHERE is_distributor = 1) THEN 1 ELSE 0 END "
            "AS distributor_exists"
        ),
    )[0]
    try:
        has_pubs = _rows(conn, "SELECT OBJECT_ID(%s, N'U') AS oid", (f"{cdc_db}.dbo.syspublications",))
        st["publications"] = (
            [r["name"] for r in _rows(conn, f"SELECT name FROM {mssql_ident(cdc_db)}.dbo.syspublications")]
            if has_pubs and has_pubs[0].get("oid") is not None
            else []
        )
    except Exception as exc:
        st["publications"] = []
        st["publications_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    st["log_reader_jobs"] = _rows(
        conn,
        (
            "SELECT j.name, j.enabled FROM msdb.dbo.sysjobs j JOIN msdb.dbo.syscategories k "
            "ON k.category_id = j.category_id WHERE k.name = N'REPL-LogReader' "
            # the CDC capture job itself is filed under REPL-LogReader too; it is not a replication Log Reader Agent
            "AND j.job_id NOT IN (SELECT job_id FROM msdb.dbo.cdc_jobs)"
        ),
    )
    db = mssql_ident(cdc_db)
    try:
        st["capture_instances"] = _rows(
            conn,
            (
                f"SELECT ct.capture_instance, ct.role_name, ct.filegroup_name, ct.supports_net_changes, ct.index_name, "
                f"CONVERT(varchar(30), ct.start_lsn, 1) AS start_lsn "
                f"FROM {db}.cdc.change_tables ct WHERE ct.source_object_id = OBJECT_ID(%s)"
            ),
            (f"{cdc_db}.{schema}.{table}",),
        )
    except Exception as exc:  # CDC not enabled on the database
        st["capture_instances"] = []
        st["capture_instances_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    st["columns"] = {
        d: [
            r["name"]
            for r in _rows(
                conn,
                f"SELECT name FROM {mssql_ident(d)}.sys.columns WHERE object_id = OBJECT_ID(%s) ORDER BY column_id",
                (f"{d}.{schema}.{table}",),
            )
        ]
        for d in (cdc_db, ct_db)
    }
    st["change_tracking"] = _rows(
        conn,
        (
            "SELECT DB_NAME(database_id) AS name, is_auto_cleanup_on, retention_period, retention_period_units_desc "
            "FROM sys.change_tracking_databases WHERE database_id = DB_ID(%s)"
        ),
        (ct_db,),
    )
    st["captured_by"] = captured_by(st, cdc_db)
    return st


def _db(st: dict[str, Any], name: str) -> dict[str, Any]:
    return next((d for d in st.get("databases", []) if d.get("name") == name), {})


def captured_by(st: dict[str, Any], cdc_db: str = "bench_cdc") -> str:
    """Who is reading bench_cdc's log right now: log_reader_agent (published), cdc_capture_job, or none."""
    d = _db(st, cdc_db)
    if d.get("is_published") or d.get("is_merge_published"):
        return "log_reader_agent"
    job = (st.get("capture_job") or [{}])[0]
    if job.get("name") and job.get("running"):
        return "cdc_capture_job"
    if job.get("name"):
        return "cdc_capture_job (not running)"
    return "none"


def check_capture_state(
    st: dict[str, Any],
    capture_agent: str,
    cdc_db: str = "bench_cdc",
    ct_db: str = "bench_ct",
    column: str = "loyalty_tier",
    table: str = "orders",
) -> list[str]:
    """Problems that must stop the run (contract §9). Empty list = OK. Checked before the run and again right
    before every profile.

    Every arch except X3 (``log_reader_agent``) needs the shared source in its normal state: ``bench_cdc`` not
    published, no Distributor, no distribution database, no publication metadata, and the CDC capture job present.
    An arch captured by the CDC capture job (``cdc_capture_job``) also needs that job running. X3's prepare
    publishes bench_cdc inside its own window, so none of this applies to it."""
    problems: list[str] = []
    d = _db(st, cdc_db)
    published = bool(d.get("is_published") or d.get("is_merge_published"))
    restore = "only X3 may set up replication, inside its own run window; run archs/X3/control.sh stop to restore"
    if capture_agent != "log_reader_agent":
        if published:
            problems.append(f"{cdc_db} is published (replication / Log Reader Agent active): {restore}")
        rep = st.get("replication") or {}
        if rep.get("distributor_exists"):
            problems.append(f"a replication Distributor is configured (sys.servers is_distributor = 1): {restore}")
        if rep.get("distribution_db_exists"):
            problems.append(f"the replication distribution database exists: {restore}")
        if st.get("publications"):
            problems.append(f"{cdc_db} has publication(s) {st['publications']}: {restore}")
        if st.get("publications_error"):
            problems.append(f"could not check {cdc_db} for publications: {st['publications_error']}")
        jobs = st.get("capture_job") or []
        if not jobs:
            problems.append(f"the CDC capture job for {cdc_db} is missing from msdb.dbo.cdc_jobs")
        elif capture_agent == "cdc_capture_job" and not any(j.get("running") for j in jobs):
            problems.append(
                f"the CDC capture job {jobs[0].get('name')} for {cdc_db} is not running "
                "(SQL Server Agent stopped, or the job was stopped and not restarted)"
            )
        if not any(r.get("job_type") == "capture" for r in st.get("cdc_jobs", [])):
            problems.append(f"msdb.dbo.cdc_jobs has no capture row for {cdc_db}")
    if capture_agent == "change_tracking" and not st.get("change_tracking"):
        problems.append(f"Change Tracking is not enabled on {ct_db}")
    inst = [r.get("capture_instance") for r in st.get("capture_instances", [])]
    if f"dbo_{table}{V2_SUFFIX}" in inst:
        problems.append(
            f"capture instance dbo_{table}{V2_SUFFIX} is left over from an unfinished schema change; "
            "run `sqllb-bench schema-restore` first"
        )
    for dbn, cols in (st.get("columns") or {}).items():
        if column in [c.lower() for c in cols]:
            problems.append(
                f"{dbn}.dbo.{table} still has {column} from an unfinished schema change; "
                "run `sqllb-bench schema-restore` first"
            )
    return problems


# ------------------------------------------------------------------------------------------ profile 7 ---


def enable_v2_sql(cdc_db: str, schema: str, table: str, base: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
    """sp_cdc_enable_table for <schema>_<table>_v2 with the same role / filegroup / net-changes / index as the
    existing capture instance ``base`` (a row of cdc.change_tables)."""
    db = mssql_ident(cdc_db)
    role = base.get("role_name")
    fg = base.get("filegroup_name")
    idx = base.get("index_name")
    net = 1 if base.get("supports_net_changes") else 0
    sql = (
        f"EXEC {db}.sys.sp_cdc_enable_table @source_schema = %s, @source_name = %s, @capture_instance = %s, "
        f"@role_name = {'%s' if role else 'NULL'}, @filegroup_name = {'%s' if fg else 'NULL'}, "
        f"@supports_net_changes = %d" + (", @index_name = %s" if idx and net else "")
    )
    params: list[Any] = [schema, table, f"{schema}_{table}{V2_SUFFIX}"]
    if role:
        params.append(role)
    if fg:
        params.append(fg)
    params.append(net)
    if idx and net:
        params.append(idx)
    return sql, tuple(params)


@dataclass
class SchemaChange:
    """Harness-owned schema change on one source DB. ``capture``: 'cdc' (bench_cdc, + capture instance v2) or
    'ct' (bench_ct). Uses the admin login. Every step is recorded in ``log``."""

    connect: Any  # () -> admin pymssql connection (autocommit)
    capture: str
    database: str
    schema: str = "dbo"
    table: str = "orders"
    column: str = "loyalty_tier"
    sqltype: str = "VARCHAR(16)"
    log: list[dict[str, Any]] = field(default_factory=list)
    applied: bool = False
    v2_created: bool = False

    def _exec(self, conn: Any, sql: str, params: tuple[Any, ...] | None = None) -> None:
        cur = conn.cursor()
        if params:
            cur.execute(sql, params)
        else:
            cur.execute(sql)
        drain_results(cur)

    def _note(self, step: str, **kw: Any) -> None:
        self.log.append({"ts_utc": fmt_utc(utcnow()), "step": step, **kw})

    @property
    def instance_v2(self) -> str:
        return f"{self.schema}_{self.table}{V2_SUFFIX}"

    def apply(self) -> dict[str, Any]:
        if self.sqltype != "VARCHAR(16)":
            raise ValueError("unsupported column type")
        conn = self.connect()
        try:
            t = f"{mssql_ident(self.database)}.{mssql_ident(self.schema)}.{mssql_ident(self.table)}"
            self._exec(conn, f"ALTER TABLE {t} ADD {mssql_ident(self.column)} {self.sqltype} NULL")
            self.applied = True
            altered = fmt_utc(utcnow())
            self._note("add_column", database=self.database, column=self.column)
            out: dict[str, Any] = {"altered_utc": altered, "database": self.database}
            if self.capture == "cdc":
                st = read_capture_state(conn, cdc_db=self.database, table=self.table)
                base = next(
                    (r for r in st["capture_instances"] if r.get("capture_instance") == f"{self.schema}_{self.table}"),
                    None,
                )
                if base is None:
                    raise CaptureStateError(f"capture instance {self.schema}_{self.table} not found; cannot mirror it")
                sql, params = enable_v2_sql(self.database, self.schema, self.table, base)
                self._exec(conn, sql, params)
                self.v2_created = True
                out["capture_instance_v2"] = self.instance_v2
                out["capture_instance_v2_utc"] = fmt_utc(utcnow())
                out["mirrored_from"] = {
                    k: base.get(k)
                    for k in ("capture_instance", "role_name", "filegroup_name", "supports_net_changes", "index_name")
                }
                self._note("enable_capture_instance", instance=self.instance_v2, **out["mirrored_from"])
            return out
        finally:
            conn.close()

    def restore(self, verify_timeout_s: float = 120) -> dict[str, Any]:
        """Undo: (CDC) disable dbo_orders_v2; DROP COLUMN; then verify dbo_orders + capture job are intact."""
        conn = self.connect()
        res: dict[str, Any] = {"database": self.database}
        try:
            t = f"{mssql_ident(self.database)}.{mssql_ident(self.schema)}.{mssql_ident(self.table)}"
            if self.capture == "cdc":
                st = read_capture_state(conn, cdc_db=self.database, table=self.table)
                if any(r.get("capture_instance") == self.instance_v2 for r in st["capture_instances"]):
                    self._exec(
                        conn,
                        f"EXEC {mssql_ident(self.database)}.sys.sp_cdc_disable_table @source_schema = %s, "
                        "@source_name = %s, @capture_instance = %s",
                        (self.schema, self.table, self.instance_v2),
                    )
                    self._note("disable_capture_instance", instance=self.instance_v2)
            cols = _rows(
                conn,
                f"SELECT name FROM {mssql_ident(self.database)}.sys.columns WHERE object_id = "
                "OBJECT_ID(%s) AND name = %s",
                (f"{self.database}.{self.schema}.{self.table}", self.column),
            )
            if cols:
                self._exec(conn, f"ALTER TABLE {t} DROP COLUMN {mssql_ident(self.column)}")
                self._note("drop_column", database=self.database, column=self.column)
            res["restored_utc"] = fmt_utc(utcnow())
            res["verify"] = self.verify(conn, verify_timeout_s)
            self.applied = False
            return res
        finally:
            conn.close()

    def verify(self, conn: Any, timeout_s: float = 120) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        while True:
            st = read_capture_state(
                conn, cdc_db=self.database if self.capture == "cdc" else "bench_cdc", table=self.table
            )
            cols = (st.get("columns") or {}).get(self.database, [])
            ok = self.column not in [c.lower() for c in cols]
            detail: dict[str, Any] = {"column_dropped": ok}
            if self.capture == "cdc":
                inst = [r.get("capture_instance") for r in st["capture_instances"]]
                job = (st.get("capture_job") or [{}])[0]
                detail.update(
                    {
                        "capture_instances": inst,
                        "capture_job": job.get("name"),
                        "capture_job_running": bool(job.get("running")),
                        "captured_by": st["captured_by"],
                    }
                )
                ok = (
                    ok
                    and inst == [f"{self.schema}_{self.table}"]
                    and bool(job.get("name"))
                    and bool(job.get("running"))
                )
            detail["ok"] = ok
            if ok or time.monotonic() > deadline:
                self._note("verify", **detail)
                return detail
            time.sleep(2)
