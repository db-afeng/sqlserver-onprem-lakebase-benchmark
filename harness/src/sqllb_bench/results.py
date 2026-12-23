"""Result files (contract §6): summary.json, latencies.csv, rtt.csv, cu_timeline.csv, workload.log, notes.md."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .clock import parse_utc
from .stats import summarize


def read_csv(text: str | None) -> list[dict[str, str]]:
    if not text:
        return []
    return list(csv.DictReader(io.StringIO(text)))


def is_warmup(row: dict[str, str]) -> bool:
    """A warm-up probe (latencies.csv ``warmup`` = 1): never part of a stat."""
    return str(row.get("warmup") or "0").strip().lower() in ("1", "true")


def measured(rows: Iterable[dict[str, str]], labels: Iterable[str]) -> list[dict[str, str]]:
    """Measured probes (not warm-up) whose profile label is in ``labels``."""
    want = set(labels)
    return [r for r in rows if r.get("profile") in want and not is_warmup(r)]


def latency_stats(rows: Iterable[dict[str, str]], labels: Iterable[str]) -> dict[str, Any]:
    """Stats over measured probes whose profile label is in ``labels`` (ok rows only; timeouts/errors counted)."""
    sel = measured(rows, labels)
    ok = [float(r["latency_ms"]) for r in sel if r.get("status") == "ok" and r.get("latency_ms")]
    s = summarize(ok)
    by_op: dict[str, Any] = {}
    for op in ("insert", "update", "delete"):
        v = [
            float(r["latency_ms"]) for r in sel if r.get("op") == op and r.get("status") == "ok" and r.get("latency_ms")
        ]
        so = summarize(v)
        by_op[op] = {"n": so["n"], "p50": so["p50"], "p95": so["p95"], "p99": so["p99"], "max": so["max"]}
    db_skew = [
        (parse_utc(r["db_commit_utc"]) - parse_utc(r["commit_est_utc"])).total_seconds() * 1000
        for r in sel
        if r.get("db_commit_utc") and r.get("commit_est_utc")
    ]
    sk = summarize(db_skew)
    return {
        "n": s["n"],
        "latency_ms": {"p50": s["p50"], "p95": s["p95"], "p99": s["p99"], "max": s["max"]},
        "by_op": by_op,
        "timeouts": sum(1 for r in sel if r.get("status") == "timeout"),
        "write_errors": sum(1 for r in sel if r.get("status") == "write_error"),
        "db_commit_minus_commit_est_ms": {"p50": sk["p50"], "min": sk["min"], "max": sk["max"]},
    }


def catchup_after(rows: Iterable[dict[str, str]], labels: Iterable[str], restore_utc: str) -> dict[str, Any]:
    """Catch-up time = when the last probe committed before the restore became visible, minus restore time."""
    t_restore = parse_utc(restore_utc)
    before = [
        r for r in measured(rows, labels) if r.get("commit_est_utc") and parse_utc(r["commit_est_utc"]) < t_restore
    ]
    vis = [parse_utc(r["visible_utc"]) for r in before if r.get("status") == "ok" and r.get("visible_utc")]
    lost = sum(1 for r in before if r.get("status") == "timeout")
    if not vis:
        return {"catchup_s": None, "probes_before_restore": len(before), "probes_timed_out": lost}
    last = max(vis)
    return {
        "catchup_s": round(max(0.0, (last - t_restore).total_seconds()), 3),
        "last_backlog_probe_visible_utc": last.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "probes_before_restore": len(before),
        "probes_timed_out": lost,
    }


def probes_after(rows: Iterable[dict[str, str]], labels: Iterable[str], since_utc: str) -> dict[str, Any]:
    t0 = parse_utc(since_utc)
    sel = [r for r in measured(rows, labels) if r.get("commit_est_utc") and parse_utc(r["commit_est_utc"]) >= t0]
    ok = [float(r["latency_ms"]) for r in sel if r.get("status") == "ok" and r.get("latency_ms")]
    s = summarize(ok)
    return {
        "n_after": len(sel),
        "ok_after": len(ok),
        "timeouts_after": sum(1 for r in sel if r.get("status") == "timeout"),
        "latency_ms_after": {"p50": s["p50"], "p95": s["p95"], "max": s["max"]},
    }


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, default=str) + "\n", encoding="utf-8")
    tmp.replace(path)


def notes_markdown(summary: dict[str, Any], extra: list[str]) -> str:
    lines = [f"# Notes: {summary.get('arch')} run {summary.get('run_id')}", ""]
    lines.append(
        f"- Status: **{summary.get('status')}**. Capture `{summary.get('capture')}`, "
        f"pollinginterval in effect: {summary.get('pollinginterval_s')} s. Probe runner: "
        f"{summary.get('probe_runner')}."
    )
    rtt = summary.get("rtt_ms") or {}
    lines.append(
        f"- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 {rtt.get('p50')} ms, p95 {rtt.get('p95')} ms, "
        f"p99 {rtt.get('p99')} ms. Latencies below include this path."
    )
    lines.append(
        "- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` "
        "(SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a "
        "constant offset there means clock skew, not latency."
    )
    lines.append(
        "- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so "
        "`cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage."
    )
    w = summary.get("warmup") or {}
    if w.get("enabled") is False:
        lines.append("- Warm-up: disabled (`warmup.enabled: false`), so profile 1 includes any first-change cost.")
    elif w:
        lines.append(
            f"- Warm-up (first change after start, before profile 1): {w.get('rows')} of {w.get('rows_requested')} "
            f"row(s) visible; first after {w.get('first_visible_ms')} ms, max {w.get('max_visible_ms')} ms. "
            "Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`."
        )
    for p in summary.get("profiles", []):
        corr = p.get("correctness") or {}
        bad = (corr.get("missing") or 0) + (corr.get("extra") or 0) + (corr.get("different") or 0)
        lat = p.get("latency_ms") or {}
        line = (
            f"- **{p.get('name')}**: n={p.get('n')}, p50 {lat.get('p50')} ms, p95 {lat.get('p95')} ms, "
            f"max {lat.get('max')} ms; reconcile {'clean' if bad == 0 and corr else 'MISMATCH' if corr else 'n/a'}"
        )
        if bad:
            line += f" (missing {corr.get('missing')}, extra {corr.get('extra')}, different {corr.get('different')})"
        if p.get("timeouts"):
            line += f"; {p['timeouts']} probe(s) timed out"
        if p.get("notes"):
            line += f". {p['notes']}"
        lines.append(line)
    cost = summary.get("cost") or {}
    if cost:
        lines.append(
            f"- Cost method: {cost.get('method')}. Billing data lags by hours; re-run "
            f"`sqllb-bench cost --arch {summary.get('arch')} --run {summary.get('run_id')}` later to refresh."
        )
    lines += [f"- {e}" for e in extra]
    return "\n".join(lines) + "\n"
