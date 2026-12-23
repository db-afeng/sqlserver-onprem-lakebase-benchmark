from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from sqllb_bench.reconcile import (
    SEP,
    UTF8_COLLATION,
    ReconcileResult,
    compare_hashes,
    mssql_canonical_expr,
    mssql_hash_sql,
    pg_canonical_expr,
    pg_hash_sql,
    python_canonical,
    python_hash,
)
from sqllb_bench.schema import ORDERS_COLUMNS, PROBE_COLUMNS


def _order(**kw: object) -> dict[str, object]:
    base: dict[str, object] = {
        "order_id": 42,
        "customer_id": 7,
        "status": "paid",
        "amount": Decimal("12.30"),
        "note": None,
        "version": 3,
        "updated_utc": datetime(2026, 12, 23, 1, 2, 3, 456789),
    }
    base.update(kw)
    return base


def test_canonical_string_format() -> None:
    s = python_canonical(_order(), ORDERS_COLUMNS)
    assert s.split(SEP) == ["v42", "v7", "vpaid", "v12.30", "n", "v3", "v2026-12-23 01:02:03.456789"]


def test_null_differs_from_empty_and_literal_n() -> None:
    a = python_hash(_order(note=None), ORDERS_COLUMNS)
    b = python_hash(_order(note=""), ORDERS_COLUMNS)
    c = python_hash(_order(note="n"), ORDERS_COLUMNS)
    assert len({a, b, c}) == 3


def test_decimal_scale_normalized() -> None:
    assert python_canonical(_order(amount=Decimal("12.3")), ORDERS_COLUMNS) == python_canonical(
        _order(amount=Decimal("12.300")), ORDERS_COLUMNS
    )


def test_datetime_rounding_to_precision() -> None:
    ts = datetime(2026, 12, 23, 1, 2, 3, 999999)
    assert python_canonical(_order(updated_utc=ts), ORDERS_COLUMNS, 3).endswith("v2026-12-23 01:02:04.000")
    assert python_canonical(_order(updated_utc=ts), ORDERS_COLUMNS, 6).endswith(".999999")
    assert python_canonical(_order(updated_utc=ts), ORDERS_COLUMNS, 0).endswith("v2026-12-23 01:02:04")


def test_unicode_is_hashed_as_utf8() -> None:
    import hashlib

    row = _order(note="emoji 😀 東京")
    expect = hashlib.md5(python_canonical(row, ORDERS_COLUMNS).encode("utf-8")).hexdigest()  # noqa: S324
    assert python_hash(row, ORDERS_COLUMNS) == expect


def test_sql_generation_dialects() -> None:
    ms = mssql_hash_sql("dbo", "orders", ORDERS_COLUMNS, "order_id")
    assert "HASHBYTES('MD5'" in ms and UTF8_COLLATION in ms and "[dbo].[orders]" in ms
    assert "CAST([updated_utc] AS datetime2(6)), 121)" in ms
    assert "CAST([amount] AS decimal(38,2))" in ms
    pg = pg_hash_sql("bench", "orders", ORDERS_COLUMNS, "order_id")
    assert "md5(convert_to(" in pg and '"bench"."orders"' in pg
    assert "to_char(CAST(\"updated_utc\" AS timestamp(6)), 'YYYY-MM-DD HH24:MI:SS.FF6')" in pg
    assert mssql_canonical_expr(PROBE_COLUMNS).count("NCHAR(31)") == len(PROBE_COLUMNS) - 1
    assert pg_canonical_expr(PROBE_COLUMNS).count("chr(31)") == len(PROBE_COLUMNS) - 1
    with pytest.raises(ValueError):
        pg_canonical_expr(PROBE_COLUMNS, precision=7)
    with pytest.raises(ValueError):
        mssql_hash_sql("dbo;drop", "orders", ORDERS_COLUMNS, "order_id")


def test_compare_hashes_classifies() -> None:
    src = {1: "a", 2: "b", 3: "c"}
    tgt = {1: "a", 2: "X", 4: "d"}
    d = compare_hashes("orders", src, tgt)
    assert d.missing == [3] and d.extra == [4] and d.different == [2]
    assert d.source_rows == 3 and d.target_rows == 3
    assert not d.clean
    assert compare_hashes("orders", src, dict(src)).clean


def test_correctness_rollup() -> None:
    a = compare_hashes("probe", {1: "a"}, {1: "a"})
    b = compare_hashes("orders", {1: "a", 2: "b"}, {1: "z"})
    b.columns_missing_in_target = ["loyalty_tier"]
    corr = ReconcileResult(tables=[a, b], settled=False, elapsed_s=12.34, attempts=2).correctness()
    assert corr["source_rows"] == 3 and corr["target_rows"] == 2
    assert corr["missing"] == 1 and corr["different"] == 1 and corr["extra"] == 0
    assert corr["settle_s"] == 12.3 and corr["settled"] is False
    assert corr["tables"][1]["columns_missing_in_target"] == ["loyalty_tier"]
