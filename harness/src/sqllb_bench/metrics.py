"""Architecture-specific CloudWatch metrics (``metrics.cloudwatch`` in harness.yaml), summarised per profile.

Example (X3): ``{namespace: AWS/DMS, name: CDCLatencyTarget, dimensions: {ReplicationInstanceIdentifier:
sqllb-bench-x3, ReplicationTaskIdentifier: "${X3_TASK_RESOURCE_ID}"}}``; ``${...}`` comes from the variant env
or the process env.
"""

from __future__ import annotations

import csv
import io
import os
import re
from datetime import datetime
from typing import Any

from .clock import fmt_utc, parse_utc
from .config import CloudWatchMetric

_VAR = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)\}")
_PCT = {"p50", "p95", "p99"}


def expand(value: str, env: dict[str, str]) -> str:
    def sub(m: re.Match[str]) -> str:
        k = m.group(1)
        if k in env:
            return env[k]
        if k in os.environ:
            return os.environ[k]
        raise KeyError(f"metric dimension references ${{{k}}}, which is not in the variant env or the environment")

    return _VAR.sub(sub, value)


def collect(
    metrics: list[CloudWatchMetric],
    windows: dict[str, tuple[str, str]],
    env: dict[str, str],
    region: str,
    profile: str | None,
    client: Any = None,
) -> tuple[dict[str, dict[str, Any]], str, list[str]]:
    """Returns ({profile: {metric_key: {avg, max, min, samples, stat, unit}}}, metrics.csv text, errors)."""
    if not metrics:
        return {}, "", []
    if client is None:
        import boto3  # noqa: PLC0415

        client = boto3.Session(profile_name=profile, region_name=region).client("cloudwatch")
    out: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["profile", "metric", "ts_utc", "value", "unit"])
    for m in metrics:
        try:
            dims = [{"Name": k, "Value": expand(v, env)} for k, v in m.dimensions.items()]
        except KeyError as exc:
            errors.append(f"{m.key}: {exc}")
            continue
        for prof, (a, b) in windows.items():
            start, end = parse_utc(a), parse_utc(b)
            if end <= start:
                continue
            kw: dict[str, Any] = {
                "Namespace": m.namespace,
                "MetricName": m.name,
                "Dimensions": dims,
                "StartTime": start,
                "EndTime": end,
                "Period": m.period_s,
            }
            if m.stat in _PCT:
                kw["ExtendedStatistics"] = [m.stat]
            else:
                kw["Statistics"] = [m.stat]
            try:
                resp = client.get_metric_statistics(**kw)
            except Exception as exc:
                errors.append(f"{m.key}/{prof}: {type(exc).__name__}: {exc}")
                continue
            pts = sorted(resp.get("Datapoints", []), key=lambda d: d["Timestamp"])
            vals: list[float] = []
            unit = ""
            for d in pts:
                v = d.get("ExtendedStatistics", {}).get(m.stat) if m.stat in _PCT else d.get(m.stat)
                if v is None:
                    continue
                vals.append(float(v))
                unit = d.get("Unit", "")
                ts = d["Timestamp"]
                w.writerow([prof, m.key, fmt_utc(ts if isinstance(ts, datetime) else parse_utc(str(ts))), v, unit])
            out.setdefault(prof, {})[m.key] = {
                "stat": m.stat,
                "samples": len(vals),
                "unit": unit or m.unit_note,
                "avg": round(sum(vals) / len(vals), 3) if vals else None,
                "max": round(max(vals), 3) if vals else None,
                "min": round(min(vals), 3) if vals else None,
            }
    return out, buf.getvalue(), errors
