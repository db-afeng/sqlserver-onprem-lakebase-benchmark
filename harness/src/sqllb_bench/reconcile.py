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


KINDS = ("missing", "extra", "different")
FACTS_CAP = 100  # per table and mismatch kind: rows whose facts (run_id, last write) are looked up and recorded
LAST_WRITE_COLUMN = {"probe": "db_commit_utc", "orders": "updated_utc"}


@dataclass(frozen=True)
class RunScope:
    """What this (sub-)run wrote, so a mismatch in a row it never wrote is reported as **pre-existing**.

    * probe rows: every probe agent of the sub-run writes ``run_id`` (the sub-run id) into each row it writes.
    * orders rows: the workload only touches ids >= ``orders_floor``, the lower of its first new id and the lowest
      id in its initial live set (``Workload.touch_floor``)."""

    run_id: str | None = None
    orders_floor: int | None = None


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
    rows: list[dict[str, Any]] = field(default_factory=list)  # facts per mismatched row (up to FACTS_CAP per kind)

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
            "rows": self.rows,
        }


def written_by_run(table: str, pk: int, run_ids: Iterable[str | None], scope: RunScope) -> bool | None:
    """True: this run may have written the row; False: it never did (pre-existing); None: unknown."""
    if table == "probe":
        seen = {r for r in run_ids if r}
        if scope.run_id is None or not seen:
            return None
        return scope.run_id in seen
    if scope.orders_floor is None:
        return None
    return pk >= scope.orders_floor


def classify_table(t: dict[str, Any]) -> dict[str, Any]:
    """Split one table summary's mismatches into pre-existing (a row fact says this run never wrote the row) and
    new (everything else, including rows without a fact: beyond FACTS_CAP or unknown). Pure; used live and by
    ``sqllb-bench summarize``."""
    facts = t.get("rows") or []
    pre = {k: 0 for k in KINDS}
    sample: list[int] = []
    for f in facts:
        if f.get("written_by_run") is False and f.get("kind") in pre:
            pre[str(f["kind"])] += 1
            sample.append(int(f["pk"]))
    new = {k: max(0, int(t.get(k) or 0) - pre[k]) for k in KINDS}
    return {"pre_existing": pre, "pre_existing_sample": sample[:20], "new": new}


def classify_tables(tables: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Roll up ``classify_table`` over every table: ``{pre_existing: {kind: n}, new: {kind: n}, samples}``."""
    pre = {k: 0 for k in KINDS}
    new = {k: 0 for k in KINDS}
    samples: dict[str, list[int]] = {}
    for t in tables:
        c = classify_table(t)
        for k in KINDS:
            pre[k] += c["pre_existing"][k]
            new[k] += c["new"][k]
        if c["pre_existing_sample"]:
            samples[str(t.get("table"))] = c["pre_existing_sample"]
    return {"pre_existing": pre, "new": new, "pre_existing_sample": samples}


def _mismatch_signature(tables: list[TableDiff]) -> tuple[Any, ...]:
    return tuple(
        (
            t.table,
            len(t.missing),
            len(t.extra),
            len(t.different),
            hash((tuple(t.missing), tuple(t.extra), tuple(t.different))),
        )
        for t in tables
    )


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
    """``settled``: the target matches the source except for pre-existing rows. ``stop_reason``: ``clean``,
    ``pre_existing_only`` (settled), ``stable_mismatch`` (the same mismatch set for ``stable_for_s``; unsettled) or
    ``timeout`` (unsettled)."""

    tables: list[TableDiff]
    settled: bool
    elapsed_s: float
    attempts: int
    stop_reason: str = ""
    stable_for_s: float | None = None

    def correctness(self) -> dict[str, Any]:
        tables = [t.summary() for t in self.tables]
        out: dict[str, Any] = {
            "source_rows": sum(t.source_rows for t in self.tables),
            "target_rows": sum(t.target_rows for t in self.tables),
            "missing": sum(len(t.missing) for t in self.tables),
            "extra": sum(len(t.extra) for t in self.tables),
            "different": sum(len(t.different) for t in self.tables),
            "settled": self.settled,
            "settle_s": round(self.elapsed_s, 1),
            "stop_reason": self.stop_reason,
            "tables": tables,
        }
        out.update(classify_tables(tables))
        if not self.settled:
            out["unsettled"] = unsettled_record(out, self.stop_reason, self.stable_for_s)
        return out


def unsettled_record(corr: dict[str, Any], reason: str, stable_for_s: float | None) -> dict[str, Any]:
    """Why a member stopped settling with new mismatches left, plus a per-table sample of them."""
    why = {
        "stable_mismatch": f"the same mismatch set for {stable_for_s or 0:.0f}s: stopped settling this member",
        "timeout": "settle_timeout_s reached",
    }.get(reason, reason or "not settled")
    sample = {
        str(t.get("table")): {k: t.get(f"{k}_sample") or [] for k in KINDS if t.get(k)}
        for t in corr.get("tables") or []
        if any(t.get(k) for k in KINDS)
    }
    return {"reason": why, "new": corr.get("new"), "sample": sample}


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
        scope: RunScope | None = None,
    ) -> None:
        self.source_conn = source_conn
        self.target_conn = target_conn
        self.source_schema = source_schema
        self.target_schema = target_schema
        self.table_names = table_names or {"probe": ("probe", "probe"), "orders": ("orders", "orders")}
        self.precision = _check_precision(precision)
        self.log = log or (lambda _m: None)
        self.scope = scope or RunScope()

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
            if not diff.clean:
                try:
                    diff.rows = self._row_facts(sconn, tconn, logical, st, tt, pk, diff)
                except Exception as exc:  # facts only refine the report; never fail a reconcile on them
                    self.log(f"reconcile {logical}: row facts failed: {type(exc).__name__}: {exc}")
            return diff
        finally:
            _close(sconn)
            _close(tconn)

    def _row_facts(
        self, sconn: Any, tconn: Any, logical: str, st: str, tt: str, pk: str, diff: TableDiff
    ) -> list[dict[str, Any]]:
        """Per mismatched row (up to FACTS_CAP per kind): the row's ``run_id`` (probe) and last write time on each
        side where it exists (probe ``db_commit_utc``, orders ``updated_utc``), and whether this run may have
        written it (``written_by_run``; False = pre-existing)."""
        picked = {k: getattr(diff, k)[:FACTS_CAP] for k in KINDS}
        src_ids = sorted({p for k in ("missing", "different") for p in picked[k]})
        tgt_ids = sorted({p for k in ("extra", "different") for p in picked[k]})
        ts_col = LAST_WRITE_COLUMN.get(logical)
        with_run = logical == "probe"
        src: dict[int, tuple[str | None, str | None]] = {}
        tgt: dict[int, tuple[str | None, str | None]] = {}
        if src_ids and ts_col:
            cols = f"{mssql_ident(pk)}, " + (f"{mssql_ident('run_id')}, " if with_run else "NULL, ")
            cols += f"CONVERT(varchar(40), CAST({mssql_ident(ts_col)} AS datetime2(6)), 126)"
            cur = sconn.cursor()
            cur.execute(
                f"SELECT {cols} FROM {mssql_table(self.source_schema, st)} "
                f"WHERE {mssql_ident(pk)} IN ({','.join(str(int(p)) for p in src_ids)})"
            )
            src = {int(r[0]): (_opt_str(r[1]), _iso_z(r[2])) for r in cur.fetchall()}
        if tgt_ids and ts_col:
            cols = f"{pg_ident(pk)}, " + (f"{pg_ident('run_id')}::text, " if with_run else "NULL::text, ")
            cols += f"to_char({pg_ident(ts_col)}, 'YYYY-MM-DD\"T\"HH24:MI:SS.US')"
            with tconn.cursor() as tc:
                tc.execute(
                    f"SELECT {cols} FROM {pg_table(self.target_schema, tt)} WHERE {pg_ident(pk)} = ANY(%s)",
                    (tgt_ids,),
                )
                tgt = {int(r[0]): (_opt_str(r[1]), _iso_z(r[2])) for r in tc.fetchall()}
        out: list[dict[str, Any]] = []
        for kind in KINDS:
            for p in picked[kind]:
                s_run, s_ts = src.get(p, (None, None))
                t_run, t_ts = tgt.get(p, (None, None))
                fact: dict[str, Any] = {"pk": p, "kind": kind}
                if with_run:
                    fact["run_id"] = s_run or t_run
                fact["source_last_write_utc"] = s_ts
                fact["target_last_write_utc"] = t_ts
                fact["written_by_run"] = written_by_run(logical, p, (s_run, t_run), self.scope)
                fact["basis"] = "run_id" if with_run else "orders_floor"
                out.append(fact)
        return out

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
        stable_s: float = 0.0,
        tables: Sequence[str] | None = None,
    ) -> ReconcileResult:
        """Wait until the target looks caught up (cheap fingerprint), then run the full hash compare.

        Stops when the compare is clean, when every row that still differs is pre-existing (``RunScope``), when the
        same mismatch set and target fingerprint have been seen for ``stable_s`` (> 0; unsettled), or at the
        timeout (unsettled). A full compare also runs when the fingerprints differ but did not move since the last
        poll, so a stuck target is detected without waiting for the timeout. The last full compare is reported.
        """
        t0 = time.monotonic()
        attempts = 0
        last: list[TableDiff] = []
        prev_fp: tuple[tuple[int, int], tuple[int, int]] | None = None
        sig: tuple[Any, ...] | None = None
        sig_since = t0
        while True:
            elapsed = time.monotonic() - t0
            try:
                s_fp, t_fp = self.fingerprint()
            except Exception as exc:
                self.log(f"reconcile fingerprint failed: {type(exc).__name__}: {exc}")
                s_fp, t_fp = (0, 0), (-1, -1)
            timed_out = elapsed >= settle_timeout_s
            still = stable_s > 0 and prev_fp == (s_fp, t_fp)
            prev_fp = (s_fp, t_fp)
            cur: tuple[Any, ...]
            if s_fp == t_fp or timed_out or still:
                attempts += 1
                last = self.reconcile(tables)
                verdict = settle_verdict(last)
                if verdict:
                    return ReconcileResult(last, True, elapsed, attempts, stop_reason=verdict)
                cur = ("full", _mismatch_signature(last), t_fp)
            else:
                cur = ("fingerprint", s_fp, t_fp)
                self.log(f"reconcile waiting: source={s_fp} target={t_fp} elapsed={elapsed:.0f}s")
            now = time.monotonic()
            if cur != sig:
                sig, sig_since = cur, now
            elif stable_s > 0 and cur[0] == "full" and now - sig_since >= stable_s:
                self.log(f"reconcile: same mismatch set for {now - sig_since:.0f}s; recording as unsettled")
                return ReconcileResult(
                    last, False, elapsed, attempts, stop_reason="stable_mismatch", stable_for_s=now - sig_since
                )
            if timed_out:
                return ReconcileResult(last, False, elapsed, attempts, stop_reason="timeout")
            time.sleep(max(0.5, min(poll_s, settle_timeout_s - elapsed + 0.5)))


def settle_verdict(tables: list[TableDiff]) -> str | None:
    """``clean``; ``pre_existing_only`` when every mismatched row has a fact saying this run never wrote it;
    else None (keep settling)."""
    if all(t.clean for t in tables):
        return "clean"
    for t in tables:
        c = classify_table(t.summary())
        if any(c["new"].values()):
            return None
    return "pre_existing_only"


def _opt_str(v: Any) -> str | None:
    return None if v is None else str(v)


def _iso_z(v: Any) -> str | None:
    """'2026-12-24T02:49:06.179689' (SQL Server style 126 / Postgres to_char) -> '...Z'; None stays None."""
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
    s = str(v).strip().replace(" ", "T")
    if "." not in s:
        s += ".000000"
    return s if s.endswith("Z") else s + "Z"


def _close(conn: Any) -> None:
    try:
        conn.close()
    except Exception:  # noqa: S110 - best-effort close
        pass
