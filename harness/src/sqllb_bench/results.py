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


def catchup_after(
    rows: Iterable[dict[str, str]], labels: Iterable[str], restore_utc: str, restore_done_utc: str | None = None
) -> dict[str, Any]:
    """Catch-up = when the last probe committed before the restore started became visible, minus the restore start
    (``catchup_s``, floored at 0) and minus the moment the restore command finished
    (``catchup_from_restore_done_s``, signed: negative = the backlog was in before the command returned). The
    second excludes the restore command itself (X1: a 49 s ECS sink start)."""
    t_restore = parse_utc(restore_utc)
    before = [
        r for r in measured(rows, labels) if r.get("commit_est_utc") and parse_utc(r["commit_est_utc"]) < t_restore
    ]
    vis = [parse_utc(r["visible_utc"]) for r in before if r.get("status") == "ok" and r.get("visible_utc")]
    lost = sum(1 for r in before if r.get("status") == "timeout")
    out: dict[str, Any] = {
        "catchup_s": None,
        "catchup_from_restore_done_s": None,
        "probes_before_restore": len(before),
        "probes_timed_out": lost,
    }
    if not vis:
        return out
    last = max(vis)
    out["catchup_s"] = round(max(0.0, (last - t_restore).total_seconds()), 3)
    if restore_done_utc:
        out["catchup_from_restore_done_s"] = round((last - parse_utc(restore_done_utc)).total_seconds(), 3)
    out["last_backlog_probe_visible_utc"] = last.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return out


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


def reconcile_status(corr: dict[str, Any]) -> str:
    """``clean``, ``clean except N pre-existing row(s) (...)``, ``MISMATCH [(N of them pre-existing)]`` or ``n/a``."""
    if not corr:
        return "n/a"
    kinds = ("missing", "extra", "different")
    if not any(int(corr.get(k) or 0) for k in kinds):
        return "clean"
    new = corr.get("new")
    pre = corr.get("pre_existing") or {}
    n_pre = sum(int(v) for v in pre.values())
    if isinstance(new, dict) and not any(new.values()):
        detail = ", ".join(f"{k} {v}" for k, v in pre.items() if v)
        return f"clean except {n_pre} pre-existing row(s) ({detail}: rows this run never wrote)"
    return f"MISMATCH ({n_pre} of them pre-existing)" if n_pre else "MISMATCH"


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
    lc = summary.get("latencies_csv") or {}
    if lc.get("duplicate_rows_dropped"):
        lines.append(
            f"- latencies.csv: {lc['duplicate_rows_dropped']} exact duplicate row(s) dropped before the stats (the "
            "probe agent used to record the end-to-end cold-start probe twice)."
        )
    for p in summary.get("profiles", []):
        corr = p.get("correctness") or {}
        bad = (corr.get("missing") or 0) + (corr.get("extra") or 0) + (corr.get("different") or 0)
        lat = p.get("latency_ms") or {}
        cs = p.get("coldstart") if isinstance(p.get("coldstart"), dict) else {}
        e2e = (cs or {}).get("e2e") or {}
        if e2e.get("status") == "n/a":
            head = f"- **{p.get('name')}**: end-to-end n/a (n={p.get('n')})"
        else:
            head = (
                f"- **{p.get('name')}**: n={p.get('n')}, p50 {lat.get('p50')} ms, p95 {lat.get('p95')} ms, "
                f"max {lat.get('max')} ms"
            )
        status = reconcile_status(corr)
        line = f"{head}; reconcile {status}"
        if bad and status.startswith("MISMATCH"):
            line += f" (missing {corr.get('missing')}, extra {corr.get('extra')}, different {corr.get('different')})"
        uns = corr.get("unsettled") or {}
        if uns:
            line += f"; unsettled: {uns.get('reason')}"
        if p.get("timeouts"):
            line += f"; {p['timeouts']} probe(s) timed out"
        o = p.get("outage") if p.get("name") == "outage" and isinstance(p.get("outage"), dict) else None
        if o:
            bl = (o.get("backlog") or {}).get("outage_start_to_restore") or {}
            line += (
                f"; catch-up {o.get('catchup_s')} s from restore start, {o.get('catchup_from_restore_done_s')} s "
                f"from restore done; backlog {bl.get('workload_ops')} workload ops + {bl.get('probes')} probes; "
                f"data lost: {o.get('data_lost')}"
            )
        pps = p.get("pre_profile_state") if isinstance(p.get("pre_profile_state"), dict) else {}
        w = (pps or {}).get("warmup") or {}
        if w:
            seen = (
                f"visible after {w.get('first_visible_ms')} ms"
                if w.get("complete")
                else f"NOT visible: {w.get('error')}"
            )
            line += (
                f"; compute was {pps.get('current_state')} before the profile, so a {w.get('rows_requested')}-row "
                f"warm-up ran first ({seen}; excluded from stats)"
            )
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
