"""Derived results: every summary.json / notes.md value computed from a result dir's raw files (latencies.csv,
cu_timeline.csv, rtt.csv, workload.log) and the run's own records (the profile entries: windows, outage times,
cold-start command results, reconcile results).

The live run (``SubRun._post_process``) and ``sqllb-bench summarize <run_dir>`` both call ``derive_entries`` on
inputs read from the result dir by ``load_inputs``, so they produce the same numbers. Everything here is
deterministic and idempotent: re-deriving an already-derived summary changes nothing.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from .clock import parse_utc
from .lakebase import window_stats
from .reconcile import KINDS, classify_tables, unsettled_record
from .results import (
    catchup_after,
    latency_stats,
    measured,
    notes_markdown,
    probes_after,
    read_csv,
    reconcile_status,
    write_json,
)
from .rtt import rtt_summary_from_csv

# Bullet prefixes that notes_markdown generates; any other "- " line of an old notes.md is an extra note.
GENERATED_NOTE_PREFIXES = (
    "- Status:",
    "- Tunnel RTT",
    "- Commit time is",
    "- Lakebase exposes",
    "- Warm-up",
    "- **",
    "- Cost method:",
    "- latencies.csv:",
)
POSTHOC = "post-hoc"


@dataclass
class RawInputs:
    lat_rows: list[dict[str, str]] = field(default_factory=list)
    duplicates_dropped: int = 0
    cu_rows: list[dict[str, Any]] = field(default_factory=list)
    rtt_text: str = ""
    workload_log: str | None = None
    own_probe_ids: set[int] = field(default_factory=set)
    run_probe_ids: set[int] | None = None  # every member's probe ids for this sub-run; None if a member's are missing
    orders_floor: int | None = None  # from workload.log (post-hoc classification of orders rows)


def _text(p: Path) -> str | None:
    return p.read_text(encoding="utf-8") if p.exists() else None


def dedupe_rows(rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], int]:
    """Drop exact duplicate rows (keep the first). Agents before this fix wrote the end-to-end cold-start probe to
    latencies.csv twice (identical rows), which counted it as n=2."""
    seen: set[tuple[tuple[str, str], ...]] = set()
    out: list[dict[str, str]] = []
    for r in rows:
        key = tuple(sorted(r.items()))
        if key in seen:
            continue
        seen.add(key)
        out.append(r)
    return out, len(rows) - len(out)


def _probe_ids(rows: Iterable[dict[str, str]]) -> set[int]:
    out: set[int] = set()
    for r in rows:
        try:
            out.add(int(r["probe_id"]))
        except (KeyError, TypeError, ValueError):
            continue
    return out


def workload_floor(log_text: str | None) -> int | None:
    """Lowest order id the sub-run's workload could touch, from its ``init`` line: ``touch_floor`` when logged;
    for older logs ``next_order_id`` if the initial live set was empty (``live_rows=0``), else unknown."""
    if not log_text:
        return None
    for line in log_text.splitlines():
        parts = line.split(" ", 2)
        if len(parts) < 3 or parts[1] != "init":
            continue
        kv = dict(re.findall(r"(\w+)=(\S+)", parts[2]))
        if "touch_floor" in kv:
            return int(kv["touch_floor"])
        if kv.get("live_rows") == "0" and "next_order_id" in kv:
            return int(kv["next_order_id"])
        return None
    return None


def load_inputs(d: Path, summary: dict[str, Any]) -> RawInputs:
    """Read a result dir's raw files. In a group, the other members' latencies.csv of the same sub-run (siblings
    ``<results>/<MEMBER>/<run_dir name>/``) give every probe id the sub-run wrote."""
    rows, dups = dedupe_rows(read_csv(_text(d / "latencies.csv")))
    wl = _text(d / "workload.log")
    own = _probe_ids(rows)
    run_ids: set[int] | None = set(own)
    group = summary.get("group") or {}
    me = str(summary.get("arch") or d.parent.name).upper()
    for member in group.get("members") or []:
        m = str(member).upper()
        if m == me:
            continue
        sib = _text(d.parent.parent / m / d.name / "latencies.csv")
        if sib is None:
            run_ids = None
            break
        assert run_ids is not None
        run_ids |= _probe_ids(read_csv(sib))
    cu_rows: list[dict[str, Any]] = [dict(r) for r in read_csv(_text(d / "cu_timeline.csv"))]
    return RawInputs(
        lat_rows=rows,
        duplicates_dropped=dups,
        cu_rows=cu_rows,
        rtt_text=_text(d / "rtt.csv") or "",
        workload_log=wl,
        own_probe_ids=own,
        run_probe_ids=run_ids,
        orders_floor=workload_floor(wl),
    )


def entry_labels(e: dict[str, Any]) -> list[str]:
    """latencies.csv ``profile`` labels of an entry: its phase names (steady) or its own name."""
    phases = e.get("phases") or []
    return [str(ph["name"]) for ph in phases] if phases else [str(e["name"])]


# ------------------------------------------------------------------------------------------- correctness ---


def posthoc_facts(t: dict[str, Any], inp: RawInputs) -> list[dict[str, Any]]:
    """Row facts for a reconcile record written before the reconciler recorded them (only the PK samples exist).
    probe: written by this sub-run iff its id is in a latencies.csv of this sub-run (every member's when the group
    siblings are present). orders: by the workload touch floor from workload.log. Otherwise unknown."""
    table = str(t.get("table"))
    out: list[dict[str, Any]] = []
    for kind in KINDS:
        for pk in t.get(f"{kind}_sample") or []:
            wbr: bool | None
            if table == "probe":
                if inp.run_probe_ids is not None:
                    wbr = int(pk) in inp.run_probe_ids
                else:
                    wbr = True if int(pk) in inp.own_probe_ids else None
                basis = f"{POSTHOC}: probe ids in this sub-run's latencies.csv files"
            elif table == "orders" and inp.orders_floor is not None:
                wbr = int(pk) >= inp.orders_floor
                basis = f"{POSTHOC}: workload touch floor {inp.orders_floor} from workload.log"
            else:
                wbr, basis = None, f"{POSTHOC}: unknown"
            out.append({"pk": int(pk), "kind": kind, "written_by_run": wbr, "basis": basis})
    return out


def derive_correctness(corr: dict[str, Any], inp: RawInputs) -> None:
    """Pre-existing vs new mismatches. Live row facts are kept; records without them get post-hoc facts.

    A record from before the reconciler gave a ``stop_reason`` (or one this function derived earlier,
    ``settle_basis: post-hoc``) also gets ``settled`` / ``stop_reason`` / ``unsettled`` derived the way the live
    reconciler decides them. That reconciler only stopped when the compare was clean or at the timeout, so: clean
    -> settled, ``clean``; only pre-existing rows differ -> settled, ``pre_existing_only``; new mismatches ->
    unsettled, ``timeout``. ``settle_s`` stays as recorded (how long that run actually waited)."""
    tables = corr.get("tables") or []
    for t in tables:
        facts = t.get("rows")
        live = bool(facts) and all(not str(f.get("basis", "")).startswith(POSTHOC) for f in facts)
        if not live and any(int(t.get(k) or 0) for k in KINDS):
            t["rows"] = posthoc_facts(t, inp)
    corr.update(classify_tables(tables))
    corr["clean"] = not any(int(corr.get(k) or 0) for k in KINDS)
    if "stop_reason" not in corr or corr.get("settle_basis") == POSTHOC:
        corr["settle_basis"] = POSTHOC
        corr.pop("unsettled", None)
        if corr["clean"]:
            corr["settled"], corr["stop_reason"] = True, "clean"
        elif not any(corr["new"].values()):
            corr["settled"], corr["stop_reason"] = True, "pre_existing_only"
        else:
            corr["settled"], corr["stop_reason"] = False, "timeout"
            corr["unsettled"] = unsettled_record(corr, "timeout", None)


# ------------------------------------------------------------------------------------------------ outage ---


def _between(ts: str | None, a: datetime, b: datetime) -> bool | None:
    if not ts:
        return None
    t = parse_utc(ts)
    return a <= t <= b


def workload_ops_between(log_text: str | None, label: str, a: datetime, b: datetime) -> int | None:
    """Ops of ``label`` in (a, b] from workload.log's per-second ``rate`` lines (each covers the second before its
    timestamp, so the count is good to about one second of ops at each end)."""
    if log_text is None:
        return None
    total = 0
    for line in log_text.splitlines():
        parts = line.split(" ", 2)
        if len(parts) < 3 or parts[1] != "rate" or f"label={label} " not in parts[2] + " ":
            continue
        m = re.search(r"\bops=(\d+)", parts[2])
        if m and a < parse_utc(parts[0]) <= b:
            total += int(m.group(1))
    return total


def outage_backlog(
    rows: list[dict[str, str]], labels: list[str], log_text: str | None, o: dict[str, Any]
) -> dict[str, Any]:
    start, restore, done = o.get("outage_start_utc"), o.get("restore_utc"), o.get("restore_cmd_done_utc")
    if not start or not restore:
        return {"status": "n/a", "reason": "outage window not recorded"}
    a = parse_utc(start)
    sel = [r for r in measured(rows, labels) if r.get("commit_est_utc")]

    def count(b: datetime) -> dict[str, Any]:
        probes = sum(1 for r in sel if a <= parse_utc(r["commit_est_utc"]) < b)
        return {"workload_ops": workload_ops_between(log_text, "outage", a, b), "probes": probes}

    out: dict[str, Any] = {"outage_start_to_restore": count(parse_utc(restore))}
    if done:
        out["outage_start_to_restore_done"] = count(parse_utc(done))
    out["basis"] = (
        "written to the source while the apply path was cut: workload ops from workload.log (per-second counts, "
        "about +-1 s), probes = this member's agent (in a group every member's probes cross every pipeline)"
    )
    return out


def outage_data_lost(e: dict[str, Any], rows: list[dict[str, str]], labels: list[str]) -> dict[str, Any]:
    """``data_lost`` from rows written during the outage window (outage start to restore command done) that never
    arrived, and nothing else: this member's window probes that timed out and are still missing/different in the
    profile's final reconcile, plus new (not pre-existing) mismatched rows of that reconcile last written in the
    window or that can't be dated (a lost delete has no source row). Pre-existing rows and rows last written
    outside the window don't count."""
    o = e.get("outage") or {}
    start, end = o.get("outage_start_utc"), o.get("restore_cmd_done_utc") or o.get("restore_utc")
    if not start or not end:
        return {"data_lost": None, "data_lost_basis": {"reason": "outage window not recorded"}}
    a, b = parse_utc(start), parse_utc(end)
    window = [r for r in measured(rows, labels) if r.get("commit_est_utc") and a <= parse_utc(r["commit_est_utc"]) <= b]
    timed_out = {int(r["probe_id"]) for r in window if r.get("status") == "timeout"}
    corr = e.get("correctness") or {}
    tables = {str(t.get("table")): t for t in corr.get("tables") or []}
    probe_t = tables.get("probe") or {}
    probe_facts = {int(f["pk"]) for f in probe_t.get("rows") or [] if f.get("kind") in ("missing", "different")}
    probe_complete = len(probe_t.get("rows") or []) >= sum(int(probe_t.get(k) or 0) for k in KINDS)
    lost: set[tuple[str, int]] = set()  # (table, pk) of rows counted as lost
    for pid in timed_out:
        # a timed-out probe that the final reconcile shows in place arrived late: not lost
        if not corr or not probe_complete or pid in probe_facts:
            lost.add(("probe", pid))
    probes_lost = len(lost)
    in_window = outside = undated = pre = unrecorded = 0
    for name, t in tables.items():
        facts = t.get("rows") or []
        for f in facts:
            if f.get("written_by_run") is False:
                pre += 1
                continue
            place: bool | None
            if f.get("kind") == "extra":  # deleted in the source: only "last written after the window" is datable
                tgt = f.get("target_last_write_utc")
                place = False if tgt and parse_utc(str(tgt)) > b else None
            else:
                place = _between(f.get("source_last_write_utc"), a, b)
            if place is False:
                outside += 1
                continue
            if place:
                in_window += 1
            else:
                undated += 1
            lost.add((name, int(f["pk"])))
        # mismatched rows beyond the recorded facts (FACTS_CAP) can be neither classified nor dated
        unrecorded += max(0, sum(int(t.get(k) or 0) for k in KINDS) - len(facts))
    basis: dict[str, Any] = {
        "window_utc": [start, end],
        "probes_written": len(window),
        "probes_timed_out": len(timed_out),
        "probes_lost": probes_lost,
        "rows_in_window": in_window,
        "rows_undated": undated + unrecorded,
        "rows_outside_window": outside,
        "pre_existing_ignored": pre,
        "rule": "rows written in the outage window (outage start to restore command done) that never arrived; "
        "pre-existing rows and rows last written outside the window are ignored",
    }
    if not corr:
        basis["reason"] = "no reconcile result: only the window probes were checked"
        return {"data_lost": True if lost else None, "data_lost_basis": basis}
    return {"data_lost": bool(lost) or unrecorded > 0, "data_lost_basis": basis}


def derive_outage(e: dict[str, Any], inp: RawInputs, labels: list[str]) -> None:
    o = e.setdefault("outage", {})
    if o.get("restore_utc"):
        o.update(catchup_after(inp.lat_rows, labels, o["restore_utc"], o.get("restore_cmd_done_utc")))
    o["backlog"] = outage_backlog(inp.lat_rows, labels, inp.workload_log, o)
    o.update(outage_data_lost(e, inp.lat_rows, labels))


# -------------------------------------------------------------------------------------------- coldstart ---


def derive_coldstart(e: dict[str, Any]) -> None:
    """End-to-end status (explicit n/a with the reason when the compute never suspends with the apply engine
    running, keeping the raw wake-up samples) and the entry's note."""
    cs = e.get("coldstart")
    if not isinstance(cs, dict) or "suspendability" not in cs:
        return  # not a Lakebase target: the record already says n/a
    susp = cs.get("suspendability") or {}
    runs = [x for x in cs.get("e2e_cold_start") or [] if isinstance(x, dict)]
    lat = [x["latency_ms"] for x in runs if x.get("latency_ms") is not None]
    if lat:
        cs["e2e"] = {"status": "measured", "latency_ms": lat}
    elif not susp.get("suspended"):
        why = susp.get("note") or "the compute did not suspend with the apply engine running"
        cs["e2e"] = {
            "status": "n/a",
            "reason": f"{why}, so there is no suspended compute with a running apply engine to wake (the raw "
            "wake-up samples are kept in raw_cold_start)",
        }
    else:
        reasons = [str(x.get("reason")) for x in runs if x.get("reason")]
        if any(x.get("timed_out") for x in runs):
            reasons.append("the end-to-end probe did not become visible within e2e_timeout_s")
        cs["e2e"] = {"status": "n/a", "reason": "; ".join(reasons) or "no end-to-end sample"}
    e["notes"] = coldstart_note(cs)


def coldstart_note(cs: dict[str, Any]) -> str:
    susp = cs.get("suspendability") or {}
    parts: list[str] = []
    raw = cs.get("raw_cold_start_ms") or []
    if susp.get("suspended"):
        parts.append(f"suspended after {susp.get('after_s')}s with the apply engine running")
    else:
        parts.append(susp.get("note") or "compute did not suspend with the apply engine running")
        stopped = susp.get("with_apply_stopped") or {}
        if stopped.get("suspended"):
            parts.append(f"with the apply engine stopped it suspended after {stopped.get('after_s')}s")
        elif stopped:
            parts.append("it did not suspend with the apply engine stopped either")
    if raw:
        parts.append(f"raw cold start ms {raw} (apply engine {cs.get('raw_cold_start_apply_engine')})")
    else:
        parts.insert(0, "N/A: compute never suspended, so idle cost reflects the 2 CU floor")
    e2e = cs.get("e2e") or {}
    if e2e.get("status") == "measured":
        parts.append(f"e2e latency ms {e2e.get('latency_ms')}")
    else:
        parts.append(f"e2e n/a: {e2e.get('reason')}")
    return "; ".join(parts)


# ------------------------------------------------------------------------------------------------ entries ---


def derive_entries(entries: list[dict[str, Any]], inp: RawInputs) -> None:
    """Fill every derived field of the profile entries in place (the same code for a live run and summarize)."""
    rows = inp.lat_rows
    for e in entries:
        e.pop("labels", None)  # labels are derived from the record (entry_labels), never trusted from a key
        e.pop("_post", None)
        labels = entry_labels(e)
        ls = latency_stats(rows, labels)
        e["n"] = ls["n"]
        e["latency_ms"] = ls["latency_ms"]
        e["latency_by_op"] = ls["by_op"]
        e["timeouts"] = ls["timeouts"]
        e["write_errors"] = ls["write_errors"]
        e["db_commit_minus_commit_est_ms"] = ls["db_commit_minus_commit_est_ms"]
        for ph in e.get("phases", []):
            ph.pop("labels", None)
            pl = latency_stats(rows, [ph["name"]])
            ph["n"], ph["latency_ms"] = pl["n"], pl["latency_ms"]
        if isinstance(e.get("correctness"), dict):
            derive_correctness(e["correctness"], inp)
        if e.get("name") == "outage" and isinstance(e.get("outage"), dict):
            derive_outage(e, inp, labels)
        sc = e.get("schema_change")
        if e.get("name") == "schema_change" and isinstance(sc, dict) and sc.get("altered_utc"):
            sc["probes_after_change"] = probes_after(rows, labels, sc["altered_utc"])
        if inp.cu_rows and e.get("started_utc") and e.get("ended_utc"):
            e["cu"] = window_stats(inp.cu_rows, e["started_utc"], e["ended_utc"])
    cold = next((e for e in entries if e.get("name") == "coldstart"), None)
    if cold is not None:
        if inp.cu_rows:
            scale = {e["name"]: e["cu"] for e in entries if e["name"] in ("steady", "burst") and e.get("cu")}
            cold.setdefault("coldstart", {})["scale_up_down"] = scale or "n/a (steady/burst not run)"
        derive_coldstart(cold)


def derive_summary(summary: dict[str, Any], inp: RawInputs, *, via: str, harness: str) -> None:
    """Top-level derived fields (entries via ``derive_entries``)."""
    derive_entries(summary.get("profiles") or [], inp)
    summary["rtt_ms"] = rtt_summary_from_csv(inp.rtt_text) if inp.rtt_text else {"p50": None, "p95": None, "p99": None}
    summary["latencies_csv"] = {"rows": len(inp.lat_rows), "duplicate_rows_dropped": inp.duplicates_dropped}
    summary["derived"] = {"via": via, "harness_version": harness}


# ------------------------------------------------------------------------------------------- summarize ---


def extra_notes_from_markdown(text: str | None) -> list[str]:
    """The non-generated bullets of an existing notes.md, in order (caveats, run notes, notes added by hand)."""
    out: list[str] = []
    for line in (text or "").splitlines():
        if line.startswith("- ") and not line.startswith(GENERATED_NOTE_PREFIXES):
            out.append(line[2:])
    return out


def render_notes(summary: dict[str, Any]) -> str:
    return notes_markdown(summary, list(summary.get("notes_extra") or []))


def summarize_dir(d: Path, *, harness: str, via: str = "summarize") -> dict[str, Any]:
    """Regenerate ``summary.json`` and ``notes.md`` of one result dir from its raw files and records."""
    p = d / "summary.json"
    if not p.exists():
        raise FileNotFoundError(f"{p} not found: summarize needs the run's own records (summary.json)")
    summary: dict[str, Any] = json.loads(p.read_text(encoding="utf-8"))
    if "notes_extra" not in summary:
        summary["notes_extra"] = extra_notes_from_markdown(_text(d / "notes.md"))
    inp = load_inputs(d, summary)
    derive_summary(summary, inp, via=via, harness=harness)
    write_json(p, summary)
    tmp = d / "notes.md.tmp"
    tmp.write_text(render_notes(summary), encoding="utf-8")
    tmp.replace(d / "notes.md")
    return summary


def brief(summary: dict[str, Any]) -> dict[str, Any]:
    """Compact per-profile view printed by ``sqllb-bench summarize``."""
    out: dict[str, Any] = {"dir_run_id": summary.get("run_id"), "arch": summary.get("arch"), "profiles": {}}
    for e in summary.get("profiles") or []:
        row: dict[str, Any] = {"n": e.get("n"), "p50": (e.get("latency_ms") or {}).get("p50")}
        row["reconcile"] = reconcile_status(e.get("correctness") or {})
        if e.get("name") == "outage":
            o = e.get("outage") or {}
            row |= {
                k: o.get(k)
                for k in ("catchup_s", "catchup_from_restore_done_s", "data_lost", "probes_timed_out", "backlog")
            }
        if e.get("name") == "coldstart":
            row["e2e"] = (e.get("coldstart") or {}).get("e2e")
        out["profiles"][e.get("name")] = row
    out["latencies_csv"] = summary.get("latencies_csv")
    return out
