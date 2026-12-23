"""Connection helpers for SQL Server (pymssql) and Postgres/Lakebase (psycopg 3)."""

from __future__ import annotations

import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

import psycopg

from .config import ArchConfig
from .creds import Resolver, Secret

if TYPE_CHECKING:
    from .lakebase import LakebaseManager


@dataclass(frozen=True)
class MssqlParams:
    host: str
    port: int
    user: str
    password: Secret
    database: str
    login_timeout: int = 30
    timeout: int = 300
    appname: str = "sqllb-bench"


@dataclass(frozen=True)
class PgParams:
    host: str
    port: int
    dbname: str
    user: str
    password: Secret
    sslmode: str = "require"
    connect_timeout: int = 30
    application_name: str = "sqllb-bench"
    hostaddr: str | None = None


def mssql_connect(p: MssqlParams, autocommit: bool = True) -> Any:
    import pymssql  # noqa: PLC0415

    conn = pymssql.connect(
        server=p.host,
        port=str(p.port),
        user=p.user,
        password=p.password.reveal(),
        database=p.database,
        login_timeout=p.login_timeout,
        timeout=p.timeout,
        appname=p.appname,
        autocommit=autocommit,
        tds_version="7.4",
    )
    return conn


def _resolve_via_dig(host: str) -> str | None:
    """macOS getaddrinfo can fail on very long Lakebase host names; fall back to dig."""
    dig = shutil.which("dig")
    if not dig:
        return None
    try:
        out = subprocess.run([dig, "+short", host], capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    for raw in out.stdout.splitlines():
        line = raw.strip()
        try:
            socket.inet_aton(line)
            return line
        except OSError:
            continue
    return None


def pg_connect(p: PgParams, autocommit: bool = True) -> psycopg.Connection[tuple[Any, ...]]:
    kwargs: dict[str, Any] = {
        "host": p.host,
        "port": p.port,
        "dbname": p.dbname,
        "user": p.user,
        "password": p.password.reveal(),
        "sslmode": p.sslmode,
        "connect_timeout": p.connect_timeout,
        "application_name": p.application_name,
        "autocommit": autocommit,
        "options": "-c timezone=UTC",
    }
    if p.hostaddr:
        kwargs["hostaddr"] = p.hostaddr
    try:
        return psycopg.connect(**kwargs)
    except psycopg.OperationalError as exc:
        if p.hostaddr or sys.platform != "darwin" or "translate host name" not in str(exc):
            raise
        ip = _resolve_via_dig(p.host)
        if not ip:
            raise
        return pg_connect(replace(p, hostaddr=ip), autocommit=autocommit)


Side = Literal["local", "aws"]


def source_params(
    cfg: ArchConfig,
    resolver: Resolver,
    *,
    side: Side,
    database: str | None = None,
    admin: bool = False,
    appname: str = "sqllb-bench",
) -> MssqlParams:
    s = cfg.source
    user_ref = s.admin_user if admin else s.user
    pw_ref = s.admin_password if admin else s.password
    return MssqlParams(
        host=s.local_host if side == "local" else s.host,
        port=s.local_port if side == "local" else s.port,
        user=resolver.resolve_str(user_ref),
        password=resolver.resolve(pw_ref),
        database=database or cfg.source_database,
        login_timeout=s.login_timeout_s,
        timeout=s.query_timeout_s,
        appname=appname,
    )


def target_params(
    cfg: ArchConfig,
    resolver: Resolver,
    *,
    host: str | None = None,
    manager: LakebaseManager | None = None,
    appname: str = "sqllb-bench",
) -> PgParams:
    t = cfg.target
    if t.user is None or t.password is None:
        raise ValueError("target.user and target.password must be set in the arch config")
    h = host or t.host
    if not h:
        if manager is None:
            raise ValueError("target.host is empty and no Lakebase manager was given to resolve it")
        h = manager.endpoint_host(t.endpoint_name)
    return PgParams(
        host=h,
        port=t.port,
        dbname=t.database,
        user=resolver.resolve_str(t.user),
        password=resolver.resolve(t.password),
        sslmode=t.sslmode,
        connect_timeout=t.connect_timeout_s,
        application_name=appname,
    )


def drain_results(cursor: Any) -> None:
    """Consume every remaining result set so the batch (and its autocommit) has completed server-side."""
    while True:
        try:
            if not cursor.nextset():
                break
        except Exception:  # pymssql raises when there are no more sets on some versions
            break
