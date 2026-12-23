"""Identifier validation and quoting. Values always go through driver parameters; identifiers come from
operator config, so they are validated against a strict pattern and then quoted for the dialect."""

from __future__ import annotations

import re

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,127}$")


def check_ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"invalid SQL identifier: {name!r}")
    return name


def mssql_ident(name: str) -> str:
    return f"[{check_ident(name)}]"


def pg_ident(name: str) -> str:
    return f'"{check_ident(name)}"'


def mssql_table(schema: str, table: str) -> str:
    return f"{mssql_ident(schema)}.{mssql_ident(table)}"


def pg_table(schema: str, table: str) -> str:
    return f"{pg_ident(schema)}.{pg_ident(table)}"
