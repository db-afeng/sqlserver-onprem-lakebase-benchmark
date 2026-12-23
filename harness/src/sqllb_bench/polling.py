"""CDC capture job polling interval on bench_cdc (``sys.sp_cdc_change_job``)."""

from __future__ import annotations

import time
from typing import Any

from .db import drain_results


def get_polling_interval(conn: Any, database: str = "bench_cdc") -> int | None:
    cur = conn.cursor()
    cur.execute(
        "SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(%s) AND job_type = N'capture'",
        (database,),
    )
    row = cur.fetchone()
    drain_results(cur)
    return None if row is None else int(row[0])


def set_polling_interval(conn: Any, seconds: int, database: str = "bench_cdc", restart: bool = True) -> int | None:
    """Change the capture job's polling interval and restart the job so it takes effect.

    Needs db_owner on the CDC database (the admin login). Returns the value read back from msdb.
    """
    if not 0 <= seconds <= 86_400:
        raise ValueError("pollinginterval must be 0..86400 s")
    from .sqlident import mssql_ident  # noqa: PLC0415

    db = mssql_ident(database)
    cur = conn.cursor()
    cur.execute(f"EXEC {db}.sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = %d", (seconds,))
    drain_results(cur)
    if restart:
        restart_capture_job(conn, database)
    return get_polling_interval(conn, database)


def _job_running(conn: Any, database: str) -> bool:
    """True while the capture job has an open execution in the current Agent session."""
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM msdb.dbo.sysjobactivity a "
        "JOIN msdb.dbo.cdc_jobs c ON c.job_id = a.job_id AND c.job_type = N'capture' AND c.database_id = DB_ID(%s) "
        "WHERE a.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions) "
        "AND a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL",
        (database,),
    )
    row = cur.fetchone()
    drain_results(cur)
    return bool(row and int(row[0]) > 0)


def restart_capture_job(conn: Any, database: str = "bench_cdc", timeout_s: float = 120) -> None:
    """Stop the capture job, wait until the Agent reports it stopped, then start it again.

    ``sp_cdc_stop_job`` returns before the job has actually stopped, and an immediate ``sp_cdc_start_job`` is
    refused with "job is already running" (Agent error 22022), so wait for it to stop first. A job that is not
    running is simply started; one with a pending start request is waited for.
    """
    from .sqlident import mssql_ident  # noqa: PLC0415

    db = mssql_ident(database)
    try:
        cur = conn.cursor()
        cur.execute(f"EXEC {db}.sys.sp_cdc_stop_job @job_type = N'capture'")
        drain_results(cur)
    except Exception as exc:
        if "not currently running" not in str(exc):
            raise
    deadline = time.monotonic() + timeout_s
    while _job_running(conn, database) and time.monotonic() < deadline:
        time.sleep(0.5)
    try:
        cur = conn.cursor()
        cur.execute(f"EXEC {db}.sys.sp_cdc_start_job @job_type = N'capture'")
        drain_results(cur)
    except Exception as exc:
        # A start queued by someone else (or by the Agent right after sp_cdc_enable_db) also reads the new
        # interval, because the capture job reads msdb.dbo.cdc_jobs when it starts. Just wait for it.
        if "already running" not in str(exc) and "pending request" not in str(exc):
            raise
    # sp_cdc_start_job only queues the start with the Agent; wait until the job is actually running.
    deadline = max(deadline, time.monotonic() + 60)
    while not _job_running(conn, database):
        if time.monotonic() > deadline:
            raise TimeoutError(f"capture job for {database} did not start within {timeout_s:.0f}s")
        time.sleep(1.0)
