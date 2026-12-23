"""Source and target table definitions (execution contract §3).

The Lakebase target uses the same columns in Postgres types and the same primary keys:
BIGINT->bigint, INT->integer, VARCHAR(n)/NVARCHAR(n)->varchar(n), DECIMAL(12,2)->numeric(12,2),
DATETIME2(7)->timestamp(6) (without time zone; values are UTC).
"""

from __future__ import annotations

from dataclasses import dataclass

from .sqlident import mssql_table, pg_ident, pg_table


@dataclass(frozen=True)
class Column:
    name: str
    mssql_type: str
    pg_type: str
    kind: str  # int | str | decimal | datetime
    nullable: bool = False


PROBE_COLUMNS: tuple[Column, ...] = (
    Column("probe_id", "BIGINT", "bigint", "int"),
    Column("run_id", "VARCHAR(64)", "varchar(64)", "str"),
    Column("op_seq", "INT", "integer", "int"),
    Column("client_sent_utc", "DATETIME2(7)", "timestamp(6)", "datetime"),
    Column("db_commit_utc", "DATETIME2(7)", "timestamp(6)", "datetime"),
    Column("payload", "VARCHAR(256)", "varchar(256)", "str"),
)
PROBE_PK = "probe_id"

ORDERS_COLUMNS: tuple[Column, ...] = (
    Column("order_id", "BIGINT", "bigint", "int"),
    Column("customer_id", "INT", "integer", "int"),
    Column("status", "VARCHAR(16)", "varchar(16)", "str"),
    Column("amount", "DECIMAL(12,2)", "numeric(12,2)", "decimal"),
    Column("note", "NVARCHAR(400)", "varchar(400)", "str", nullable=True),
    Column("version", "INT", "integer", "int"),
    Column("updated_utc", "DATETIME2(7)", "timestamp(6)", "datetime"),
)
ORDERS_PK = "order_id"

LOYALTY_COLUMN = Column("loyalty_tier", "VARCHAR(16)", "varchar(16)", "str", nullable=True)

TABLES: dict[str, tuple[tuple[Column, ...], str]] = {
    "probe": (PROBE_COLUMNS, PROBE_PK),
    "orders": (ORDERS_COLUMNS, ORDERS_PK),
}


def mssql_create_table(schema: str, table: str, columns: tuple[Column, ...], pk: str) -> str:
    cols = ",\n  ".join(f"[{c.name}] {c.mssql_type} {'NULL' if c.nullable else 'NOT NULL'}" for c in columns)
    return (
        f"IF OBJECT_ID(N'{schema}.{table}', N'U') IS NULL\n"
        f"CREATE TABLE {mssql_table(schema, table)} (\n  {cols},\n"
        f"  CONSTRAINT [PK_{table}] PRIMARY KEY CLUSTERED ([{pk}])\n);"
    )


def pg_create_table(schema: str, table: str, columns: tuple[Column, ...], pk: str) -> str:
    cols = ",\n  ".join(f"{pg_ident(c.name)} {c.pg_type}{'' if c.nullable else ' NOT NULL'}" for c in columns)
    return f"CREATE TABLE IF NOT EXISTS {pg_table(schema, table)} (\n  {cols},\n  PRIMARY KEY ({pg_ident(pk)})\n);"


def pg_target_ddl(schema: str = "bench", probe_table: str = "probe", orders_table: str = "orders") -> list[str]:
    return [
        f"CREATE SCHEMA IF NOT EXISTS {pg_ident(schema)}",
        pg_create_table(schema, probe_table, PROBE_COLUMNS, PROBE_PK),
        pg_create_table(schema, orders_table, ORDERS_COLUMNS, ORDERS_PK),
    ]


def mssql_source_ddl(schema: str = "dbo", probe_table: str = "probe", orders_table: str = "orders") -> list[str]:
    """Used by the integration test's throwaway SQL Server. The real source is built by the foundation task."""
    return [
        mssql_create_table(schema, probe_table, PROBE_COLUMNS, PROBE_PK),
        mssql_create_table(schema, orders_table, ORDERS_COLUMNS, ORDERS_PK),
    ]
