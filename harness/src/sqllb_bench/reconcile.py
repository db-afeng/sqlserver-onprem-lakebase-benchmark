"""Final-state reconciliation: row counts + per-row MD5 of an identical canonical string on both sides.

Canonical string (same bytes on both engines, UTF-8):
  value_1 <US> value_2 <US> ...   where <US> = U+001F and each value is
  'n' for NULL, else 'v' + text, with text:
    integers   -> decimal digits
    strings    -> the string (nvarchar/varchar both hashed as UTF-8)
    decimals   -> CAST(x AS decimal(38, scale)) text, e.g. '123.40'
    datetimes  -> 'YYYY-MM-DD HH:MM:SS.ffffff', rounded to ``precision`` fractional digits on both sides
SQL Server: HASHBYTES('MD5', CAST(<nvarchar canonical> COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max)))
Postgres:   md5(convert_to(<text canonical>, 'UTF8'))
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from .schema import TABLES, Column
from .sqlident import mssql_ident, mssql_table, pg_ident, pg_table

SEP = "\x1f"
UTF8_COLLATION = "Latin1_General_100_BIN2_UTF8"
DECIMAL_SCALE = {"amount": 2}


def _check_precision(p: int) -> int:
    if not 0 <= p <= 6:
        raise ValueError("timestamp precision must be 0..6")
    return p


def _mssql_value(c: Column, precision: int) -> str:
    col = mssql_ident(c.name)
    if c.kind == "int":
        return f"CONVERT(nvarchar(40), {col})"
    if c.kind == "decimal":
        scale = DECIMAL_SCALE.get(c.name, 2)
        return f"CONVERT(nvarchar(60), CAST({col} AS decimal(38,{scale})))"
    if c.kind == "datetime":
        return f"CONVERT(nvarchar(40), CAST({col} AS datetime2({precision})), 121)"
    return f"CAST({col} AS nvarchar(max))"


def _pg_value(c: Column, precision: int) -> str:
    col = pg_ident(c.name)
    if c.kind == "int":
        return f"{col}::text"
    if c.kind == "decimal":
        scale = DECIMAL_SCALE.get(c.name, 2)
        return f"CAST({col} AS numeric(38,{scale}))::text"
    if c.kind == "datetime":
        fmt = "YYYY-MM-DD HH24:MI:SS" + (f".FF{precision}" if precision > 0 else "")
        return f"to_char(CAST({col} AS timestamp({precision})), '{fmt}')"
    return f"{col}::text"


def mssql_canonical_expr(columns: Sequence[Column], precision: int = 6) -> str:
    _check_precision(precision)
    parts = [f"COALESCE(N'v' + {_mssql_value(c, precision)}, N'n')" for c in columns]
    return " + NCHAR(31) + ".join(parts)


def pg_canonical_expr(columns: Sequence[Column], precision: int = 6) -> str:
    _check_precision(precision)
    parts = [f"COALESCE('v' || {_pg_value(c, precision)}, 'n')" for c in columns]
    return " || chr(31) || ".join(parts)


def mssql_hash_sql(schema: str, table: str, columns: Sequence[Column], pk: str, precision: int = 6) -> str:
    canon = mssql_canonical_expr(columns, precision)
    return (
        f"SELECT {mssql_ident(pk)}, LOWER(CONVERT(char(32), HASHBYTES('MD5', "
        f"CAST(({canon}) COLLATE {UTF8_COLLATION} AS varchar(max))), 2)) "
        f"FROM {mssql_table(schema, table)}"
    )


def pg_hash_sql(schema: str, table: str, columns: Sequence[Column], pk: str, precision: int = 6) -> str:
    canon = pg_canonical_expr(columns, precision)
    return f"SELECT {pg_ident(pk)}, md5(convert_to({canon}, 'UTF8')) FROM {pg_table(schema, table)}"


def mssql_values_sql(schema: str, table: str, columns: Sequence[Column], pk: str, precision: int = 6) -> str:
    cols = ", ".join(f"COALESCE(N'v' + {_mssql_value(c, precision)}, N'n')" for c in columns)
    return f"SELECT {mssql_ident(pk)}, {cols} FROM {mssql_table(schema, table)}"


def pg_values_sql(schema: str, table: str, columns: Sequence[Column], pk: str, precision: int = 6) -> str:
    cols = ", ".join(f"COALESCE('v' || {_pg_value(c, precision)}, 'n')" for c in columns)
    return f"SELECT {pg_ident(pk)}, {cols} FROM {pg_table(schema, table)}"


# ---------------------------------------------------------------- reference implementation (tests) ---


def _py_value(c: Column, v: Any, precision: int) -> str | None:
    if v is None:
        return None
    if c.kind == "int":
        return str(int(v))
    if c.kind == "decimal":
        scale = DECIMAL_SCALE.get(c.name, 2)
        q = Decimal(1).scaleb(-scale)
        return str(Decimal(v).quantize(q, rounding=ROUND_HALF_UP))
    if c.kind == "datetime":
        assert isinstance(v, datetime)
        us = v.microsecond
        base = v.replace(microsecond=0)
        step = 10 ** (6 - precision)
        rounded = int(Decimal(us / step).quantize(Decimal(1), rounding=ROUND_HALF_UP)) * step
        from datetime import timedelta  # noqa: PLC0415

        dt = base + timedelta(microseconds=rounded)
        text = dt.strftime("%Y-%m-%d %H:%M:%S")
        if precision > 0:
            text += "." + f"{dt.microsecond:06d}"[:precision]
        return text
    return str(v)


def python_canonical(row: dict[str, Any], columns: Sequence[Column], precision: int = 6) -> str:
    out = []
    for c in columns:
        val = _py_value(c, row.get(c.name), precision)
        out.append("n" if val is None else "v" + val)
    return SEP.join(out)


def python_hash(row: dict[str, Any], columns: Sequence[Column], precision: int = 6) -> str:
    return hashlib.md5(python_canonical(row, columns, precision).encode("utf-8")).hexdigest()  # noqa: S324


# ---------------------------------------------------------------------------------------- compare ---


@dataclass
class TableDiff:
    table: str
    source_rows: int
    target_rows: int
    missing: list[int] = field(default_factory=list)  # in source, not in target
    extra: list[int] = field(default_factory=list)  # in target, not in source
    different: list[int] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)
    columns_missing_in_target: list[str] = field(default_factory=list)
    columns_extra_in_target: list[str] = field(default_factory=list)
    different_samples: list[dict[str, Any]] = field(default_factory=list)

    @property
    def clean(self) -> bool:
        """No row-level mismatch over the common columns (column drift is reported, not counted)."""
        return not (self.missing or self.extra or self.different)

    def summary(self, sample: int = 20) -> dict[str, Any]:
        return {
            "table": self.table,
            "source_rows": self.source_rows,
            "target_rows": self.target_rows,
            "missing": len(self.missing),
            "extra": len(self.extra),
            "different": len(self.different),
            "columns": self.columns,
            "columns_missing_in_target": self.columns_missing_in_target,
            "columns_extra_in_target": self.columns_extra_in_target,
            "missing_sample": self.missing[:sample],
            "extra_sample": self.extra[:sample],
            "different_sample": self.different[:sample],
            "different_detail": self.different_samples[:sample],
        }


def compare_hashes(table: str, source: dict[int, str], target: dict[int, str]) -> TableDiff:
    diff = TableDiff(table=table, source_rows=len(source), target_rows=len(target))
    for pk, h in source.items():
        th = target.get(pk)
        if th is None:
            diff.missing.append(pk)
        elif th != h:
            diff.different.append(pk)
    diff.extra = [pk for pk in target if pk not in source]
    diff.missing.sort()
    diff.extra.sort()
    diff.different.sort()
    return diff


@dataclass
class ReconcileResult:
    tables: list[TableDiff]
    settled: bool
    elapsed_s: float
    attempts: int

    def correctness(self) -> dict[str, Any]:
        return {
            "source_rows": sum(t.source_rows for t in self.tables),
            "target_rows": sum(t.target_rows for t in self.tables),
            "missing": sum(len(t.missing) for t in self.tables),
            "extra": sum(len(t.extra) for t in self.tables),
            "different": sum(len(t.different) for t in self.tables),
            "settled": self.settled,
            "settle_s": round(self.elapsed_s, 1),
            "tables": [t.summary() for t in self.tables],
        }


ConnFactory = Callable[[], Any]


class Reconciler:
    """Compares one source DB (SQL Server) with the arch's target (Postgres/Lakebase)."""

    def __init__(
        self,
        source_conn: ConnFactory,
        target_conn: ConnFactory,
        *,
        source_schema: str = "dbo",
        target_schema: str = "bench",
        table_names: dict[str, tuple[str, str]] | None = None,  # logical -> (source table, target table)
        precision: int = 6,
        log: Callable[[str], None] | None = None,
    ) -> None:
        self.source_conn = source_conn
        self.target_conn = target_conn
        self.source_schema = source_schema
        self.target_schema = target_schema
        self.table_names = table_names or {"probe": ("probe", "probe"), "orders": ("orders", "orders")}
        self.precision = _check_precision(precision)
        self.log = log or (lambda _m: None)

    # -- column discovery ------------------------------------------------------------------------
    def _source_columns(self, conn: Any, table: str) -> list[str]:
        cur = conn.cursor()
        cur.execute(
            "SELECT c.name FROM sys.columns c WHERE c.object_id = OBJECT_ID(%s) ORDER BY c.column_id",
            (f"{self.source_schema}.{table}",),
        )
        return [r[0] for r in cur.fetchall()]

    def _target_columns(self, conn: Any, table: str) -> list[str]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s"
                " ORDER BY ordinal_position",
                (self.target_schema, table),
            )
            return [r[0] for r in cur.fetchall()]

    def _columns_for(
        self, logical: str, src_cols: Iterable[str], tgt_cols: Iterable[str]
    ) -> tuple[list[Column], list[str], list[str]]:
        base, _pk = TABLES[logical]
        from .schema import LOYALTY_COLUMN  # noqa: PLC0415

        known = {c.name: c for c in base}
        if logical == "orders":
            known[LOYALTY_COLUMN.name] = LOYALTY_COLUMN
        src = [c.lower() for c in src_cols]
        tgt = {c.lower() for c in tgt_cols}
        cols = [known[n] for n in src if n in known and n in tgt]
        missing = [n for n in src if n in known and n not in tgt]
        extra = sorted(n for n in tgt if n not in set(src))
        return cols, missing, extra

    # -- fingerprints ----------------------------------------------------------------------------
    def fingerprint(self) -> tuple[tuple[int, int], tuple[int, int]]:
        """Cheap (count, checksum) per side over all tables, used to decide when to run the full hash."""
        s_total = [0, 0]
        t_total = [0, 0]
        sconn = self.source_conn()
        tconn = self.target_conn()
        try:
            for logical, (st, tt) in self.table_names.items():
                agg = "op_seq" if logical == "probe" else "version"
                cur = sconn.cursor()
                cur.execute(
                    f"SELECT COUNT_BIG(*), COALESCE(SUM(CAST({mssql_ident(agg)} AS bigint)), 0) "
                    f"FROM {mssql_table(self.source_schema, st)}"
                )
                r = cur.fetchone()
                s_total[0] += int(r[0])
                s_total[1] += int(r[1])
                with tconn.cursor() as tc:
                    tc.execute(
                        f"SELECT count(*), COALESCE(sum({pg_ident(agg)}::bigint), 0) "
                        f"FROM {pg_table(self.target_schema, tt)}"
                    )
                    tr = tc.fetchone()
                    assert tr is not None
                    t_total[0] += int(tr[0])
                    t_total[1] += int(tr[1])
        finally:
            _close(sconn)
            _close(tconn)
        return (s_total[0], s_total[1]), (t_total[0], t_total[1])

    # -- full compare ----------------------------------------------------------------------------
    def reconcile_table(self, logical: str) -> TableDiff:
        st, tt = self.table_names[logical]
        _base, pk = TABLES[logical]
        sconn = self.source_conn()
        tconn = self.target_conn()
        try:
            cols, missing_cols, extra_cols = self._columns_for(
                logical, self._source_columns(sconn, st), self._target_columns(tconn, tt)
            )
            cur = sconn.cursor()
            cur.execute(mssql_hash_sql(self.source_schema, st, cols, pk, self.precision))
            src = {int(r[0]): str(r[1]) for r in cur.fetchall()}
            with tconn.cursor() as tc:
                tc.execute(pg_hash_sql(self.target_schema, tt, cols, pk, self.precision))
                tgt = {int(r[0]): str(r[1]) for r in tc.fetchall()}
            diff = compare_hashes(logical, src, tgt)
            diff.columns = [c.name for c in cols]
            diff.columns_missing_in_target = missing_cols
            diff.columns_extra_in_target = extra_cols
            if diff.different:
                diff.different_samples = self._explain(sconn, tconn, st, tt, cols, pk, diff.different[:20])
            return diff
        finally:
            _close(sconn)
            _close(tconn)

    def _explain(
        self, sconn: Any, tconn: Any, st: str, tt: str, cols: list[Column], pk: str, pks: list[int]
    ) -> list[dict[str, Any]]:
        if not pks:
            return []
        in_list = ",".join(str(int(p)) for p in pks)
        cur = sconn.cursor()
        cur.execute(
            mssql_values_sql(self.source_schema, st, cols, pk, self.precision)
            + f" WHERE {mssql_ident(pk)} IN ({in_list})"
        )
        s_rows = {int(r[0]): r[1:] for r in cur.fetchall()}
        with tconn.cursor() as tc:
            tc.execute(
                pg_values_sql(self.target_schema, tt, cols, pk, self.precision)
                + f" WHERE {pg_ident(pk)} IN ({in_list})"
            )
            t_rows = {int(r[0]): r[1:] for r in tc.fetchall()}
        out = []
        for p in pks:
            s, t = s_rows.get(p), t_rows.get(p)
            if s is None or t is None:
                continue
            cols_diff = [c.name for c, a, b in zip(cols, s, t, strict=True) if a != b]
            out.append({"pk": p, "columns": cols_diff})
        return out

    def reconcile(self, tables: Sequence[str] | None = None) -> list[TableDiff]:
        return [self.reconcile_table(t) for t in (tables or list(self.table_names))]

    def settle_and_reconcile(
        self,
        *,
        settle_timeout_s: float,
        poll_s: float = 10.0,
        tables: Sequence[str] | None = None,
    ) -> ReconcileResult:
        """Wait until the target looks caught up (cheap fingerprint), then run the full hash compare.

        Repeats until clean or the timeout passes; the last full compare is the reported result.
        """
        t0 = time.monotonic()
        attempts = 0
        last: list[TableDiff] | None = None
        while True:
            elapsed = time.monotonic() - t0
            try:
                s_fp, t_fp = self.fingerprint()
            except Exception as exc:
                self.log(f"reconcile fingerprint failed: {type(exc).__name__}: {exc}")
                s_fp, t_fp = (0, 0), (-1, -1)
            timed_out = elapsed >= settle_timeout_s
            if s_fp == t_fp or timed_out:
                attempts += 1
                last = self.reconcile(tables)
                if all(t.clean for t in last) or timed_out:
                    return ReconcileResult(
                        tables=last, settled=all(t.clean for t in last), elapsed_s=elapsed, attempts=attempts
                    )
            else:
                self.log(f"reconcile waiting: source={s_fp} target={t_fp} elapsed={elapsed:.0f}s")
            time.sleep(max(0.5, min(poll_s, settle_timeout_s - elapsed + 0.5)))


def _close(conn: Any) -> None:
    try:
        conn.close()
    except Exception:  # noqa: S110 - best-effort close
        pass
