"""Percentiles and latency summaries."""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from typing import Any


def percentile(sorted_values: Sequence[float], q: float) -> float:
    """Linear-interpolation percentile (same as numpy's default 'linear' / Hyndman-Fan type 7).

    ``sorted_values`` must be sorted ascending and non-empty. ``q`` is in [0, 100].
    """
    if not sorted_values:
        raise ValueError("percentile of empty sequence")
    if not 0.0 <= q <= 100.0:
        raise ValueError(f"q out of range: {q}")
    n = len(sorted_values)
    if n == 1:
        return float(sorted_values[0])
    pos = (n - 1) * q / 100.0
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_values[lo])
    frac = pos - lo
    return float(sorted_values[lo]) + (float(sorted_values[hi]) - float(sorted_values[lo])) * frac


def _r(x: float, nd: int = 3) -> float:
    return round(x, nd)


def summarize(values: Iterable[float]) -> dict[str, Any]:
    """{n, p50, p95, p99, max, min, mean}; percentiles are None when there are no samples."""
    vals = sorted(float(v) for v in values if v is not None and not math.isnan(float(v)))
    if not vals:
        return {"n": 0, "p50": None, "p95": None, "p99": None, "max": None, "min": None, "mean": None}
    return {
        "n": len(vals),
        "p50": _r(percentile(vals, 50)),
        "p95": _r(percentile(vals, 95)),
        "p99": _r(percentile(vals, 99)),
        "max": _r(vals[-1]),
        "min": _r(vals[0]),
        "mean": _r(sum(vals) / len(vals)),
    }


def pct3(values: Iterable[float]) -> dict[str, float | None]:
    """{p50, p95, p99} only (the contract's rtt_ms shape)."""
    s = summarize(values)
    return {"p50": s["p50"], "p95": s["p95"], "p99": s["p99"]}
