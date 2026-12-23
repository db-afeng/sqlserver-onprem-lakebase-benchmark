from __future__ import annotations

import time
from datetime import UTC, datetime

import pytest

from sqllb_bench.clock import (
    HarnessClock,
    fmt_mssql,
    fmt_utc,
    latency_ms,
    midpoint_ns,
    ns_to_utc,
    parse_utc,
    utc_to_ns,
)
from sqllb_bench.stats import pct3, percentile, summarize


def test_midpoint_exact_integer() -> None:
    assert midpoint_ns(1_000, 3_000) == 2_000
    assert midpoint_ns(1_000, 1_001) == 1_000  # floor, never after the ack
    assert midpoint_ns(5, 5) == 5


def test_midpoint_rejects_ack_before_send() -> None:
    with pytest.raises(ValueError):
        midpoint_ns(10, 9)


def test_latency_from_midpoint() -> None:
    send, ack = 0, 300_000_000  # 300 ms write RTT
    commit = midpoint_ns(send, ack)  # 150 ms
    visible = 1_150_000_000
    assert latency_ms(commit, visible) == pytest.approx(1000.0)


def test_clock_maps_monotonic_to_wall() -> None:
    c = HarnessClock.create()
    m = c.mono_ns()
    wall = c.to_wall_ns(m)
    assert abs(wall - time.time_ns()) < 50_000_000  # within 50 ms of the system clock
    assert c.to_wall_ns(m + 1_000_000) - wall == 1_000_000  # 1 ms on the mono clock is 1 ms of wall
    assert abs(c.drift_ms()) < 50


def test_clock_is_immune_to_wall_steps() -> None:
    c = HarnessClock(anchor_wall_ns=1_000_000_000_000, anchor_mono_ns=500)
    assert c.to_wall_ns(1_500) == 1_000_000_001_000


def test_utc_roundtrip_and_format() -> None:
    dt = datetime(2026, 12, 23, 1, 2, 3, 456789, tzinfo=UTC)
    assert ns_to_utc(utc_to_ns(dt)) == dt
    assert fmt_utc(dt) == "2026-12-23T01:02:03.456789Z"
    assert parse_utc("2026-12-23T01:02:03.456789Z") == dt
    assert fmt_mssql(dt) == "2026-12-23 01:02:03.456789"
    assert fmt_utc(None) == ""
    # naive datetimes are treated as UTC
    assert fmt_utc(datetime(2026, 1, 1)) == "2026-01-01T00:00:00.000000Z"


def test_percentile_linear_interpolation() -> None:
    vals = [float(x) for x in range(1, 11)]  # 1..10
    assert percentile(vals, 50) == pytest.approx(5.5)
    assert percentile(vals, 95) == pytest.approx(9.55)
    assert percentile(vals, 99) == pytest.approx(9.91)
    assert percentile(vals, 0) == 1.0
    assert percentile(vals, 100) == 10.0
    assert percentile([7.0], 99) == 7.0
    with pytest.raises(ValueError):
        percentile([], 50)
    with pytest.raises(ValueError):
        percentile(vals, 101)


def test_summarize_shapes() -> None:
    s = summarize([3, 1, 2, float("nan")])
    assert s == {"n": 3, "p50": 2.0, "p95": 2.9, "p99": 2.98, "max": 3.0, "min": 1.0, "mean": 2.0}
    empty = summarize([])
    assert empty["n"] == 0 and empty["p50"] is None and empty["max"] is None
    assert pct3([10, 20]) == {"p50": 15.0, "p95": 19.5, "p99": 19.9}
