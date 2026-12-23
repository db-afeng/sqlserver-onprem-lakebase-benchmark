"""Integration fixtures: throwaway SQL Server 2022 + postgres:16 (compose project sqllb-harness-test)."""

from __future__ import annotations

import os
import secrets
import shutil
import subprocess
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg
import pytest

from sqllb_bench.creds import Secret
from sqllb_bench.db import MssqlParams, PgParams, drain_results, mssql_connect, pg_connect
from sqllb_bench.lakebase import ownership_sql, role_setup_sql, scram_sha256_verifier
from sqllb_bench.schema import ORDERS_COLUMNS, PROBE_COLUMNS, mssql_source_ddl, pg_target_ddl

HERE = Path(__file__).resolve().parent
PROJECT = "sqllb-harness-test"
MSSQL_PORT = 14339
PG_PORT = 15439


def _compose(*args: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, "-f", str(HERE / "compose.yaml"), *args],
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        check=False,
        timeout=900,
    )


@dataclass
class Stack:
    # throwaway per-session passwords; repr=False keeps them out of pytest failure output
    sa_password: str = field(repr=False)
    pg_password: str = field(repr=False)
    writer_password: str = field(repr=False)
    apply_password: str = field(repr=False)
    probe_password: str = field(repr=False)
    env: dict[str, str] = field(default_factory=dict, repr=False)

    def mssql(self, database: str = "master", user: str = "sa", password: str | None = None) -> MssqlParams:
        return MssqlParams(
            host="127.0.0.1",
            port=MSSQL_PORT,
            user=user,
            password=Secret(password or self.sa_password),
            database=database,
            login_timeout=10,
        )

    def writer(self, database: str) -> MssqlParams:
        return self.mssql(database, "bench_writer", self.writer_password)

    def pg(self, user: str = "postgres", password: str | None = None, db: str = "databricks_postgres") -> PgParams:
        return PgParams(
            host="127.0.0.1",
            port=PG_PORT,
            dbname=db,
            user=user,
            password=Secret(password or self.pg_password),
            sslmode="disable",
            connect_timeout=5,
        )

    def mssql_exec(self, database: str, sql: str, params: tuple[Any, ...] | None = None) -> list[Any]:
        conn = mssql_connect(self.mssql(database))
        try:
            cur = conn.cursor()
            cur.execute(sql, params) if params else cur.execute(sql)
            try:
                rows = cur.fetchall()
            except Exception:
                rows = []
            drain_results(cur)
            return list(rows)
        finally:
            conn.close()

    def pg_exec(self, sql: str, params: tuple[Any, ...] | None = None) -> list[Any]:
        with pg_connect(self.pg()) as conn, conn.cursor() as cur:
            cur.execute(sql, params)  # type: ignore[arg-type]
            return list(cur.fetchall()) if cur.description else []


def _wait(fn: Any, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            fn()
            return
        except Exception as exc:
            last = exc
            time.sleep(2)
    raise RuntimeError(f"{what} not ready after {timeout:.0f}s: {last}")


def _pw() -> str:
    return "Sq1!" + secrets.token_urlsafe(18).replace("-", "x").replace("_", "y")


@pytest.fixture(scope="session")
def stack() -> Iterator[Stack]:
    if not shutil.which("docker") or subprocess.run(["docker", "info"], capture_output=True, check=False).returncode:
        pytest.skip("docker not available")
    st = Stack(_pw(), _pw(), _pw(), secrets.token_urlsafe(24), secrets.token_urlsafe(24))
    st.env = {
        "SQLLB_TEST_SA_PASSWORD": st.sa_password,
        "SQLLB_TEST_PG_PASSWORD": st.pg_password,
        "SQLLB_TEST_MSSQL_PORT": str(MSSQL_PORT),
        "SQLLB_TEST_PG_PORT": str(PG_PORT),
    }
    _compose("down", "-v", "--remove-orphans", env=st.env)
    up = _compose("up", "-d", env=st.env)
    if up.returncode:
        raise RuntimeError(f"compose up failed: {up.stderr[-2000:]}")
    try:
        _wait(lambda: mssql_connect(st.mssql()).close(), 300, "SQL Server")
        _wait(lambda: pg_connect(st.pg(db="postgres")).close(), 120, "Postgres")
        _setup_source(st)
        _setup_target(st)
        for k, v in {
            "SQLLB_TEST_WRITER_PASSWORD": st.writer_password,
            "SQLLB_TEST_APPLY_PASSWORD": st.apply_password,
            "SQLLB_TEST_PROBE_PASSWORD": st.probe_password,
            "SQLLB_TEST_SA_PASSWORD": st.sa_password,
        }.items():
            os.environ[k] = v
        yield st
    finally:
        down = _compose("down", "-v", "--remove-orphans", env=st.env)
        if down.returncode:
            print(f"compose down failed: {down.stderr[-1000:]}")


def _setup_source(st: Stack) -> None:
    conn = mssql_connect(st.mssql())
    cur = conn.cursor()
    cur.execute(
        f"IF SUSER_ID('bench_writer') IS NULL CREATE LOGIN bench_writer WITH PASSWORD = '{st.writer_password}', "
        "CHECK_POLICY = OFF"
    )
    for db in ("bench_cdc", "bench_ct"):
        cur.execute(f"IF DB_ID('{db}') IS NULL CREATE DATABASE {db}")
    conn.close()
    for db in ("bench_cdc", "bench_ct"):
        for stmt in mssql_source_ddl():
            st.mssql_exec(db, stmt)
        st.mssql_exec(
            db,
            "IF USER_ID('bench_writer') IS NULL CREATE USER bench_writer FOR LOGIN bench_writer; "
            "ALTER ROLE db_datareader ADD MEMBER bench_writer; ALTER ROLE db_datawriter ADD MEMBER bench_writer; "
            "ALTER ROLE db_ddladmin ADD MEMBER bench_writer;",
        )
        st.mssql_exec(db, "CREATE SCHEMA hashcheck")
        st.mssql_exec(
            db,
            "CREATE TABLE hashcheck.orders (order_id BIGINT NOT NULL PRIMARY KEY, customer_id INT NOT NULL, "
            "status VARCHAR(16) NOT NULL, amount DECIMAL(12,2) NOT NULL, note NVARCHAR(400) NULL, "
            "version INT NOT NULL, updated_utc DATETIME2(7) NOT NULL)",
        )
    # CDC on bench_cdc (Agent is on in this container) like the real source; CT on bench_ct.
    st.mssql_exec("bench_cdc", "EXEC sys.sp_cdc_enable_db")
    for t in ("probe", "orders"):
        st.mssql_exec(
            "bench_cdc",
            f"EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'{t}', "
            "@role_name = NULL, @supports_net_changes = 1",
        )
    st.mssql_exec(
        "master", "ALTER DATABASE bench_ct SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON)"
    )
    for t in ("probe", "orders"):
        st.mssql_exec("bench_ct", f"ALTER TABLE dbo.{t} ENABLE CHANGE_TRACKING")


TARGET_DBS = ("databricks_postgres", "target_b")


def _setup_target(st: Stack) -> None:
    with pg_connect(st.pg(db="postgres")) as c, c.cursor() as cur:
        for db in TARGET_DBS:
            cur.execute(f"CREATE DATABASE {db}")  # type: ignore[arg-type]
    for i, db in enumerate(TARGET_DBS):
        _setup_target_db(st, db, roles_exist=i > 0)


def _setup_target_db(st: Stack, db: str, roles_exist: bool) -> None:
    with pg_connect(st.pg(db=db)) as c, c.cursor() as cur:
        for stmt in pg_target_ddl("bench"):
            cur.execute(stmt)  # type: ignore[arg-type]
        cur.execute("CREATE SCHEMA hashcheck")
        cur.execute(
            "CREATE TABLE hashcheck.orders (order_id bigint PRIMARY KEY, customer_id integer NOT NULL, "
            "status varchar(16) NOT NULL, amount numeric(12,2) NOT NULL, note varchar(400), "
            "version integer NOT NULL, updated_utc timestamp(6) NOT NULL)"
        )
        for stmt in role_setup_sql(
            "bench",
            "bench_apply",
            "bench_probe",
            scram_sha256_verifier(st.apply_password),
            scram_sha256_verifier(st.probe_password),
            roles_exist,
            roles_exist,
        ):
            cur.execute(stmt)  # type: ignore[arg-type]
        for stmt in ownership_sql("bench", "bench_apply", ["probe", "orders"]):
            cur.execute(stmt)  # type: ignore[arg-type]
        cur.execute("GRANT USAGE ON SCHEMA hashcheck TO bench_probe")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA hashcheck TO bench_probe")


# ------------------------------------------------------------------------------------------ apply shim ---

BASE = {
    "probe": ([c.name for c in PROBE_COLUMNS], "probe_id"),
    "orders": ([c.name for c in ORDERS_COLUMNS], "order_id"),
}


class ApplyShim:
    """Tiny 'apply engine': mirrors bench_cdc dbo.{probe,orders} into <target_db>.bench.* every ``interval`` s as the
    native bench_apply role. Pauses while ``pause_file`` exists (the fake control.sh creates/removes it for the
    outage profile). With ``propagate_new_columns`` it also adds source columns the target lacks (schema evolution);
    otherwise only the base columns are copied (a schema change is not propagated)."""

    def __init__(
        self,
        st: Stack,
        pause_file: Path | None = None,
        interval: float = 0.1,
        target_db: str = "databricks_postgres",
        propagate_new_columns: bool = False,
    ) -> None:
        self.st = st
        self.pause_file = pause_file
        self.interval = interval
        self.target_db = target_db
        self.propagate = propagate_new_columns
        self.paused = threading.Event()
        self._stop = threading.Event()
        self.cycles = 0
        self.errors: list[str] = []
        self._t = threading.Thread(target=self._loop, daemon=True, name=f"apply-shim-{target_db}")

    def __enter__(self) -> ApplyShim:
        self._t.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._t.join(10)

    def _is_paused(self) -> bool:
        return self.paused.is_set() or bool(self.pause_file and self.pause_file.exists())

    def _loop(self) -> None:
        src = tgt = None
        while not self._stop.is_set():
            if self._is_paused():
                time.sleep(0.05)
                continue
            try:
                if src is None:
                    src = mssql_connect(self.st.writer("bench_cdc"))
                if tgt is None:
                    tgt = pg_connect(self.st.pg("bench_apply", self.st.apply_password, db=self.target_db))
                for table, (cols, pk) in BASE.items():
                    self._sync(src, tgt, table, self._columns(src, tgt, table, cols), pk)
                self.cycles += 1
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
                for c in (src, tgt):
                    try:
                        if c is not None:
                            c.close()
                    except Exception:
                        pass
                src = tgt = None
            time.sleep(self.interval)

    def _columns(self, src: Any, tgt: psycopg.Connection[Any], table: str, base: list[str]) -> list[str]:
        if not self.propagate:
            return base
        cur = src.cursor()
        cur.execute(
            "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(%s) ORDER BY column_id", (f"dbo.{table}",)
        )
        src_cols = [r[0] for r in cur.fetchall()]
        extra = [c for c in src_cols if c not in base]
        with tgt.cursor() as tc:
            tc.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'bench' AND table_name = %s",
                (table,),
            )
            have = {r[0] for r in tc.fetchall()}
            for c in extra:
                if c not in have:
                    tc.execute(f"ALTER TABLE bench.{table} ADD COLUMN {c} varchar(16)")  # type: ignore[arg-type]
        return base + extra

    @staticmethod
    def _sync(src: Any, tgt: psycopg.Connection[Any], table: str, cols: list[str], pk: str) -> None:
        cur = src.cursor()
        cur.execute(f"SELECT {', '.join(cols)} FROM dbo.{table}")
        srows = {r[0]: tuple(r) for r in cur.fetchall()}
        with tgt.cursor() as tc:
            tc.execute(f"SELECT {', '.join(cols)} FROM bench.{table}")  # type: ignore[arg-type]
            trows = {r[0]: tuple(r) for r in tc.fetchall()}
            up = [r for k, r in srows.items() if trows.get(k) != r]
            dels = [k for k in trows if k not in srows]
            if up:
                sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != pk)
                tc.executemany(
                    f"INSERT INTO bench.{table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))}) "  # type: ignore[arg-type]
                    f"ON CONFLICT ({pk}) DO UPDATE SET {sets}",
                    up,
                )
            if dels:
                tc.execute(f"DELETE FROM bench.{table} WHERE {pk} = ANY(%s)", (dels,))  # type: ignore[arg-type]

    def wait_caught_up(self, cycles: int = 3, timeout: float = 60) -> None:
        start = self.cycles
        deadline = time.monotonic() + timeout
        while self.cycles < start + cycles:
            if time.monotonic() > deadline:
                raise TimeoutError(f"shim did not cycle: errors={self.errors[-3:]}")
            time.sleep(0.05)
