"""Fixes from the first G1 run (20261224T002407Z): summarize, outage catch-up / backlog / data_lost, cold start
(dedupe, note, n/a), settle (stable mismatch, pre-existing rows), and the per-row facts behind them."""

from __future__ import annotations

import csv
import io
import json
import time
from pathlib import Path
from typing import Any

from click.testing import CliRunner

from sqllb_bench.cli import main
from sqllb_bench.reconcile import (
    Reconciler,
    ReconcileResult,
    RunScope,
    TableDiff,
    classify_tables,
    written_by_run,
)
from sqllb_bench.report import (
    RawInputs,
    dedupe_rows,
    derive_entries,
    extra_notes_from_markdown,
    outage_data_lost,
    workload_floor,
)
from sqllb_bench.results import catchup_after, read_csv

LAT_COLS = [
    "probe_id",
    "profile",
    "op",
    "commit_est_utc",
    "visible_utc",
    "latency_ms",
    "op_seq",
    "send_utc",
    "ack_utc",
    "db_commit_utc",
    "write_rtt_ms",
    "detect_poll_ms",
    "status",
    "cold",
    "warmup",
]


def _ts(sec: float) -> str:
    """2026-12-24T02:00:00Z + sec, in the harness's format."""
    from datetime import UTC, datetime, timedelta

    return (datetime(2026, 12, 24, 2, 0, 0, tzinfo=UTC) + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _row(
    pid: int, profile: str, commit_s: float, latency_s: float | None, status: str = "ok", **kw: str
) -> dict[str, str]:
    r = {c: "" for c in LAT_COLS}
    r.update(
        probe_id=str(pid),
        profile=profile,
        op="insert",
        commit_est_utc=_ts(commit_s),
        visible_utc=_ts(commit_s + latency_s) if latency_s is not None and status == "ok" else "",
        latency_ms=f"{latency_s * 1000:.3f}" if latency_s is not None and status == "ok" else "",
        op_seq="0",
        status=status,
        cold="0",
        warmup="0",
    )
    r.update(kw)
    return r


def _csv(rows: list[dict[str, str]]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=LAT_COLS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue()


# ------------------------------------------------------------------------------------------- summarize ---


def _failed_dir(root: Path) -> Path:
    """A result dir as a failed variant leaves it: records in summary.json, no stats, hand notes in notes.md."""
    d = root / "results" / "D4" / "r1-pi1"
    d.mkdir(parents=True)
    rows = [_row(100 + i, "idle", i, 2.0 + i / 10) for i in range(10)]
    rows += [_row(200 + i, "steady_100", 20 + i, 3.0) for i in range(5)] + [_row(300, "steady_1000", 40, 4.0)]
    rows.append(_row(999, "warmup", -10, 9.0, warmup="1"))
    (d / "latencies.csv").write_text(_csv(rows))
    (d / "rtt.csv").write_text(
        "ts_utc,rtt_ms,ok,phase,error\n" + "".join(f"{_ts(i)},{160 + i},1,idle,\n" for i in range(5))
    )
    (d / "cu_timeline.csv").write_text(
        "ts_utc,current_state,pending_state,min_cu,max_cu,suspend_timeout_s,last_active_time,cu_fields,error\n"
        + "".join(f"{_ts(i * 5)},ACTIVE,,2.0,16.0,300.0,,{{}},\n" for i in range(12))
    )
    (d / "workload.log").write_text(f"{_ts(0)} init live_rows=0 next_order_id=500 loyalty_tier_on=[] dbs=['a']\n")
    summary = {
        "arch": "D4",
        "run_id": "r1-pi1",
        "status": "failed",
        "rtt_ms": {"p50": None, "p95": None, "p99": None},
        "profiles": [
            {"name": "idle", "started_utc": _ts(0), "ended_utc": _ts(15), "notes": "1 probe/s"},
            {
                "name": "steady",
                "started_utc": _ts(20),
                "ended_utc": _ts(45),
                "phases": [{"name": "steady_100"}, {"name": "steady_1000"}],
                "notes": "mixed",
                "correctness": {
                    "missing": 0,
                    "extra": 0,
                    "different": 1,
                    "settled": False,
                    "settle_s": 905.0,
                    "tables": [
                        {
                            "table": "probe",
                            "missing": 0,
                            "extra": 0,
                            "different": 1,
                            "different_sample": [9400000030084816],
                        },
                        {"table": "orders", "missing": 0, "extra": 0, "different": 0},
                    ],
                },
            },
        ],
        "caveats": [],
    }
    (d / "summary.json").write_text(json.dumps(summary))
    (d / "notes.md").write_text(
        "# Notes: D4 run r1-pi1\n\n- Status: **failed**. old\n- **idle**: n=None, p50 None ms\n"
        "- This variant run FAILED at stage profile:outage (SSO expired).\n"
    )
    return d


def test_summarize_regenerates_a_failed_dir_and_is_idempotent(tmp_path: Path, monkeypatch: Any) -> None:
    d = _failed_dir(tmp_path)
    monkeypatch.setenv("SQLLB_STATE_DIR", str(tmp_path / "state"))
    res = CliRunner().invoke(main, ["summarize", str(d)])
    assert res.exit_code == 0, res.output
    s = json.loads((d / "summary.json").read_text())
    idle, steady = s["profiles"]
    assert idle["n"] == 10 and idle["latency_ms"]["p50"] == 2450.0  # warm-up row left out
    assert steady["n"] == 6 and [p["n"] for p in steady["phases"]] == [5, 1]
    assert s["rtt_ms"]["p50"] == 162.0 and idle["cu"]["samples"] == 4
    assert s["status"] == "failed" and s["derived"]["via"] == "summarize"
    # the leftover probe row is not this run's (not in its latencies.csv): pre-existing, not a run mismatch
    corr = steady["correctness"]
    assert corr["pre_existing"]["different"] == 1 and corr["new"]["different"] == 0
    # ... and settled like the live reconciler would have it; settle_s stays the time that run waited
    assert corr["settled"] is True and corr["stop_reason"] == "pre_existing_only" and "unsettled" not in corr
    assert corr["settle_basis"] == "post-hoc" and corr["settle_s"] == 905.0
    notes = (d / "notes.md").read_text()
    assert "- **idle**: n=10, p50 2450.0 ms" in notes and "clean except 1 pre-existing row(s)" in notes
    assert notes.count("This variant run FAILED at stage profile:outage (SSO expired).") == 1  # hand note kept
    before = ((d / "summary.json").read_bytes(), (d / "notes.md").read_bytes())
    assert CliRunner().invoke(main, ["summarize", str(d)]).exit_code == 0
    assert ((d / "summary.json").read_bytes(), (d / "notes.md").read_bytes()) == before  # idempotent


def test_summarize_refuses_the_run_in_progress(tmp_path: Path, monkeypatch: Any) -> None:
    st = tmp_path
    d = _failed_dir(tmp_path)  # <tmp>/results/D4/r1-pi1
    (st / "RUN_IN_PROGRESS").write_text(json.dumps({"arch": "G1", "run_id": "r1"}))
    monkeypatch.setenv("SQLLB_STATE_DIR", str(st))
    res = CliRunner().invoke(main, ["summarize", str(d)])
    assert res.exit_code != 0 and "run in progress" in res.output
    assert "derived" not in json.loads((d / "summary.json").read_text())  # untouched


def test_extra_notes_parsing_keeps_only_non_generated_lines() -> None:
    text = (
        "# Notes: X\n\n- Status: **complete**.\n- Tunnel RTT (x)\n- Commit time is y\n- Lakebase exposes z\n"
        "- Warm-up (first change)\n- **idle**: n=1\n- Cost method: m\n- caveat A\n- Profile 7 skipped in this variant.\n"
    )
    assert extra_notes_from_markdown(text) == ["caveat A", "Profile 7 skipped in this variant."]


# --------------------------------------------------------------------------------------- outage catch-up ---


def test_catchup_from_restore_start_and_done_and_backlog() -> None:
    restore, done = 600.0, 649.0  # X1-like: a 49 s restore command
    rows = [_row(i, "outage", i * 10, 1.0) for i in range(60)]  # one probe every 10 s, visible after 1 s
    rows.append(_row(100, "outage", 590, 53.7))  # the last backlog probe: visible at 643.7 s
    c = catchup_after(rows, ["outage"], _ts(restore), _ts(done))
    assert c["catchup_s"] == 43.7 and c["catchup_from_restore_done_s"] == -5.3
    assert c["probes_before_restore"] == 61
    log = "".join(f"{_ts(s)} rate label=outage sec={s} ops=100 txns=20 behind=0\n" for s in range(1, 700))
    log += f"{_ts(10.5)} rate label=steady_100 sec=0 ops=7 txns=1 behind=0\n"  # other labels are ignored
    e = {
        "name": "outage",
        "outage": {"outage_start_utc": _ts(0), "restore_utc": _ts(restore), "restore_cmd_done_utc": _ts(done)},
        "correctness": {"missing": 0, "extra": 0, "different": 0, "tables": []},
    }
    derive_entries([e], RawInputs(lat_rows=rows, workload_log=log))
    o = e["outage"]
    assert o["backlog"]["outage_start_to_restore"] == {"workload_ops": 60000, "probes": 61}
    assert o["backlog"]["outage_start_to_restore_done"] == {"workload_ops": 64900, "probes": 61}
    assert o["catchup_from_restore_done_s"] == -5.3 and o["data_lost"] is False


# ------------------------------------------------------------------------------------------ data_lost ---


def _outage(tables: list[dict[str, Any]] | None, rows: list[dict[str, str]] | None = None) -> dict[str, Any]:
    tabs = tables or []
    corr = {k: sum(int(t.get(k) or 0) for t in tabs) for k in ("missing", "extra", "different")}
    corr["tables"] = tabs
    return {
        "name": "outage",
        "outage": {"outage_start_utc": _ts(0), "restore_utc": _ts(600), "restore_cmd_done_utc": _ts(612)},
        "correctness": corr if tables is not None else None,
    }


def _facts(
    table: str, kind: str, pk: int, wbr: bool | None, src: float | None = None, tgt: float | None = None
) -> dict[str, Any]:
    return {
        "pk": pk,
        "kind": kind,
        "written_by_run": wbr,
        "source_last_write_utc": _ts(src) if src is not None else None,
        "target_last_write_utc": _ts(tgt) if tgt is not None else None,
        "basis": "run_id",
    }


def _table(name: str, facts: list[dict[str, Any]]) -> dict[str, Any]:
    t: dict[str, Any] = {"table": name, "missing": 0, "extra": 0, "different": 0, "rows": facts}
    for f in facts:
        t[f["kind"]] += 1
    return t


def test_data_lost_ignores_pre_existing_rows() -> None:
    """G1 D4: 3 leftover smoke rows differ in db_commit_utc only; that is not data lost in the outage."""
    pre = [_facts("probe", "different", 9400000030084816 + i, False, src=-86400, tgt=-86400) for i in range(3)]
    r = outage_data_lost(_outage([_table("probe", pre)]), [_row(1, "outage", 10, 2.0)], ["outage"])
    assert r["data_lost"] is False and r["data_lost_basis"]["pre_existing_ignored"] == 3


def test_data_lost_only_counts_rows_written_in_the_window() -> None:
    inside = _facts("orders", "missing", 7, True, src=300)
    assert outage_data_lost(_outage([_table("orders", [inside])]), [], ["outage"])["data_lost"] is True
    after = _facts("orders", "different", 8, True, src=900, tgt=100)  # last written after the restore was done
    r = outage_data_lost(_outage([_table("orders", [after])]), [], ["outage"])
    assert r["data_lost"] is False and r["data_lost_basis"]["rows_outside_window"] == 1
    lost_delete = _facts("orders", "extra", 9, True, tgt=100)  # deleted in the source: can't be dated, counts
    assert outage_data_lost(_outage([_table("orders", [lost_delete])]), [], ["outage"])["data_lost"] is True
    late_extra = _facts("orders", "extra", 10, True, tgt=900)  # target row written after the window
    assert outage_data_lost(_outage([_table("orders", [late_extra])]), [], ["outage"])["data_lost"] is False


def test_data_lost_from_window_probes_that_never_arrived() -> None:
    rows = [_row(1, "outage", 100, None, status="timeout"), _row(2, "outage", 700, None, status="timeout")]
    # probe 1 (in the window) timed out but the final reconcile is clean: it arrived late
    r = outage_data_lost(_outage([_table("probe", [])]), rows, ["outage"])
    assert r["data_lost"] is False and r["data_lost_basis"]["probes_timed_out"] == 1
    # still missing in the final reconcile: lost
    missing = _facts("probe", "missing", 1, True, src=100)
    r = outage_data_lost(_outage([_table("probe", [missing])]), rows, ["outage"])
    assert r["data_lost"] is True and r["data_lost_basis"]["probes_lost"] == 1


def test_data_lost_for_an_old_record_uses_post_hoc_facts() -> None:
    """A record from before row facts existed (only PK samples): probe ids outside this run's latencies are
    pre-existing, so the G1 D4 outage is no longer reported as data lost."""
    e = _outage(None)
    e["correctness"] = {
        "missing": 0,
        "extra": 0,
        "different": 3,
        "settled": False,
        "tables": [
            {"table": "probe", "missing": 0, "extra": 0, "different": 3, "different_sample": [94001, 94002, 94003]},
            {"table": "orders", "missing": 0, "extra": 0, "different": 0},
        ],
    }
    rows = [_row(1, "outage", 10, 2.0)]
    derive_entries([e], RawInputs(lat_rows=rows, own_probe_ids={1}, run_probe_ids={1, 2}))
    assert e["outage"]["data_lost"] is False
    assert e["correctness"]["pre_existing"]["different"] == 3 and "unsettled" not in e["correctness"]
    # a sample row this run did write stays a run mismatch (and the record is marked unsettled)
    e["correctness"]["tables"][0]["different_sample"] = [94001, 1, 94003]
    derive_entries([e], RawInputs(lat_rows=rows, own_probe_ids={1}, run_probe_ids={1, 2}))
    c = e["correctness"]
    assert c["new"]["different"] == 1 and c["unsettled"]["sample"] == {"probe": {"different": [94001, 1, 94003]}}
    assert c["settled"] is False and c["stop_reason"] == "timeout"


def test_old_reconcile_record_gets_settled_like_the_live_reconciler() -> None:
    """Blocker from the PR #15 review: summarize reclassified old rows as pre-existing but kept settled: false."""

    def old(different_sample: list[int], different: int) -> dict[str, Any]:
        return {
            "name": "idle",
            "correctness": {  # the pre-PR #15 shape: no stop_reason, no row facts
                "missing": 0,
                "extra": 0,
                "different": different,
                "settled": different == 0,
                "settle_s": 905.1 if different else 0.0,
                "tables": [
                    {
                        "table": "probe",
                        "missing": 0,
                        "extra": 0,
                        "different": different,
                        "different_sample": different_sample,
                    },
                    {"table": "orders", "missing": 0, "extra": 0, "different": 0},
                ],
            },
        }

    inp = RawInputs(own_probe_ids={1}, run_probe_ids={1, 2})
    g1 = old([9400000030084816, 9400000030084818, 9400179801214900], 3)  # D4 pi5 idle as recorded
    derive_entries([g1], inp)
    c = g1["correctness"]
    assert (c["settled"], c["stop_reason"], c["settle_basis"]) == (True, "pre_existing_only", "post-hoc")
    assert "unsettled" not in c and c["new"]["different"] == 0 and c["settle_s"] == 905.1
    clean = old([], 0)
    derive_entries([clean], inp)
    assert (clean["correctness"]["settled"], clean["correctness"]["stop_reason"]) == (True, "clean")
    # re-deriving is stable, and a derived verdict follows the facts if they change (e.g. siblings appear)
    once = json.dumps(g1, sort_keys=True)
    derive_entries([g1], inp)
    assert json.dumps(g1, sort_keys=True) == once
    derive_entries([g1], RawInputs(own_probe_ids={1}, run_probe_ids={1, 9400000030084816}))
    assert (c["settled"], c["stop_reason"], c["new"]["different"]) == (False, "timeout", 1) and c["unsettled"]
    derive_entries([g1], inp)
    assert (c["settled"], c["stop_reason"]) == (True, "pre_existing_only") and "unsettled" not in c
    # a live record (it has its own stop_reason) is left as the reconciler decided it
    live = old([5], 1)
    live["correctness"] |= {"stop_reason": "stable_mismatch", "settled": False, "unsettled": {"reason": "r"}}
    live["correctness"]["tables"][0]["rows"] = [
        {"pk": 5, "kind": "different", "written_by_run": True, "basis": "run_id"}
    ]
    derive_entries([live], inp)
    lc = live["correctness"]
    assert (lc["settled"], lc["stop_reason"], lc["unsettled"]) == (False, "stable_mismatch", {"reason": "r"})
    assert "settle_basis" not in lc


def test_workload_floor_from_the_init_line() -> None:
    assert workload_floor("2026 init live_rows=3 next_order_id=900 touch_floor=40 loyalty_tier_on=[]") == 40
    assert workload_floor("2026 WARN x\n2026 init live_rows=0 next_order_id=900 loyalty_tier_on=[]") == 900
    assert workload_floor("2026 init live_rows=431386 next_order_id=900 loyalty_tier_on=[]") is None


# ------------------------------------------------------------------------------------------- coldstart ---


def _cold_entry(cs: dict[str, Any]) -> dict[str, Any]:
    return {"name": "coldstart", "started_utc": _ts(0), "ended_utc": _ts(3000), "coldstart": cs, "notes": ""}


def test_coldstart_e2e_probe_counted_once() -> None:
    dup = _row(1798073423101517, "coldstart", 100, 8.406, cold="1")
    rows, dropped = dedupe_rows(read_csv(_csv([dup, dup, _row(5, "idle", 1, 1.0)])))
    assert dropped == 1 and len(rows) == 2
    e = _cold_entry(
        {
            "suspendability": {"suspended": True, "after_s": 303.2},
            "raw_cold_start_ms": [1148.41, 1166.479],
            "raw_cold_start_apply_engine": "running",
            "e2e_cold_start": [{"sample": 1, "latency_ms": 8406.0, "ok": True}],
        }
    )
    derive_entries([e], RawInputs(lat_rows=rows))
    assert e["n"] == 1 and e["coldstart"]["e2e"] == {"status": "measured", "latency_ms": [8406.0]}
    assert e["notes"].startswith("suspended after 303.2s with the apply engine running")


def test_coldstart_never_suspends_is_explicit_na_and_keeps_raw_samples() -> None:
    """G1 D3: never suspends while RTM runs; suspended after 218.8 s with the apply engine stopped."""
    e = _cold_entry(
        {
            "suspendability": {
                "suspended": False,
                "after_s": None,
                "note": "compute did not suspend within 1200s with the apply engine running",
                "with_apply_stopped": {"suspended": True, "after_s": 218.8},
            },
            "raw_cold_start_ms": [1180.791, 1139.789, 1190.555],
            "raw_cold_start_apply_engine": "stopped",
            "e2e_cold_start": [{"sample": 1, "status": "n/a", "reason": "compute not suspended"}],
        }
    )
    derive_entries([e], RawInputs())
    cs = e["coldstart"]
    assert cs["e2e"]["status"] == "n/a" and "did not suspend within 1200s" in cs["e2e"]["reason"]
    assert cs["raw_cold_start_ms"] == [1180.791, 1139.789, 1190.555]
    assert "Nones" not in e["notes"] and "with the apply engine stopped it suspended after 218.8s" in e["notes"]
    assert "raw cold start ms [1180.791, 1139.789, 1190.555] (apply engine stopped)" in e["notes"]


class _ColdMember:
    """Just enough of run.Member for _coldstart_member: the compute only suspends once the apply path is cut."""

    def __init__(self) -> None:
        from sqllb_bench.config import ArchConfig

        self.cfg = ArchConfig.model_validate(
            {
                "arch": "d3",
                "capture": "cdc",
                "target": {"kind": "lakebase", "lakebase_project": "sqllb-d3"},
                "profiles": {
                    "coldstart": {"max_idle_wait_s": 0.3, "state_poll_s": 0.01, "raw_samples": 2, "e2e_samples": 1}
                },
            }
        )
        self.state = "ACTIVE"
        self.reads_after_restore = 0
        self.restored = False
        self.calls: list[str] = []
        me = self

        class Mgr:
            def endpoint_state(self, ep: str) -> dict[str, Any]:
                if me.restored:
                    me.reads_after_restore += 1
                return {"current_state": me.state}

        class Sess:
            def status(self) -> dict[str, Any]:
                return {"pending": 0}

        self.manager = Mgr()
        self.session = Sess()

    def set_phase(self, *a: Any, **kw: Any) -> None:
        pass

    def sync(self) -> dict[str, Any]:
        return {}

    def control(self, args: list[str], timeout_s: float | None = None) -> str:
        self.calls.append(" ".join(args))
        if args == self.cfg.control.outage_start:
            self.state = "IDLE"
        elif args == self.cfg.control.outage_end:
            self.state, self.restored = "ACTIVE", True
        return "{}"

    def command(self, action: str, **kw: Any) -> str:
        self.calls.append(action)
        return action

    def wait(self, cid: str, timeout_s: float) -> dict[str, Any]:
        return {"ok": True, "total_ms": 1100.0}


def test_coldstart_member_does_not_wait_again_for_e2e_when_it_never_suspends() -> None:
    from sqllb_bench.run import _coldstart_member

    m = _ColdMember()
    t0 = time.monotonic()
    e = _coldstart_member(None, m)  # type: ignore[arg-type]
    assert m.calls == ["stop", "raw_coldstart", "raw_coldstart", "start", "status"]  # no e2e_coldstart command
    assert m.reads_after_restore == 0  # no second max_idle_wait_s with the apply engine back
    cs = e["coldstart"]
    assert cs["e2e_cold_start"] == [
        {"sample": 1, "status": "n/a", "reason": "compute did not suspend within 0s with the apply engine running"}
    ]
    assert cs["raw_cold_start_ms"] == [1100.0, 1100.0] and cs["raw_cold_start_apply_engine"] == "stopped"
    assert time.monotonic() - t0 < 5


def test_agent_records_the_e2e_cold_start_probe_once(tmp_path: Path, monkeypatch: Any) -> None:
    from sqllb_bench.agent import ProbeAgent
    from sqllb_bench.creds import CredentialRef
    from sqllb_bench.probe import latencies_csv
    from sqllb_bench.session import AgentSpec, LocalStore, SourceConn, TargetConn

    written: dict[int, float] = {}

    class Cur:
        def __init__(self) -> None:
            self.rows: list[Any] = []

        def __enter__(self) -> Cur:
            return self

        def __exit__(self, *a: object) -> None:
            pass

        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            from datetime import UTC, datetime

            if "INSERT INTO" in sql:
                written[int(params[0])] = time.monotonic()
                self.rows = [[datetime.now(UTC).replace(tzinfo=None)]]
            else:  # target poll: visible 0.2 s after the write
                pid = int(params[0])
                self.rows = [(pid, 0)] if pid in written and time.monotonic() - written[pid] > 0.2 else []

        def fetchall(self) -> list[Any]:
            return self.rows

        def nextset(self) -> None:
            return None

    class Conn:
        def cursor(self) -> Cur:
            return Cur()

        def close(self) -> None:
            pass

    ref = CredentialRef(value="x")
    spec = AgentSpec(
        run_id="r",
        arch="d4",
        probe_id_base=1000,
        source=SourceConn(host="h", database="bench_cdc", user=ref, password=ref),
        target=TargetConn(host="h", database="db", user=ref, password=ref),
    )
    agent = ProbeAgent(LocalStore(tmp_path), spec)
    monkeypatch.setattr(agent, "connect_source", Conn)
    monkeypatch.setattr(agent, "connect_target", Conn)
    r = agent.cmd_e2e_coldstart({"timeout_s": 10})
    assert r["latency_ms"] is not None and not r["timed_out"]
    agent._collect_done()  # what the main loop and flush() do every tick
    agent._collect_done()
    rows = [x for x in read_csv(latencies_csv(agent.done, agent.clock)) if x["profile"] == "coldstart"]
    assert len(rows) == 1 and rows[0]["cold"] == "1" and agent.counters["completed"] == 1


# ------------------------------------------------------------------------------------------------ settle ---


class _ScriptedReconciler(Reconciler):
    """settle_and_reconcile over scripted fingerprints and compares (no database)."""

    def __init__(self, fingerprints: Any, diff: Any) -> None:
        super().__init__(lambda: None, lambda: None)
        self._fps = fingerprints
        self._diff = diff
        self.compares = 0

    def fingerprint(self) -> tuple[tuple[int, int], tuple[int, int]]:
        return self._fps()  # type: ignore[no-any-return]

    def reconcile(self, tables: Any = None) -> list[TableDiff]:
        self.compares += 1
        return self._diff()  # type: ignore[no-any-return]


def _diff(kind: str, pk: int, wbr: bool | None) -> list[TableDiff]:
    t = TableDiff("probe", 3, 3)
    getattr(t, kind).append(pk)
    t.rows = [{"pk": pk, "kind": kind, "written_by_run": wbr, "basis": "run_id"}]
    return [t, TableDiff("orders", 5, 5)]


def test_settle_stops_at_once_when_only_pre_existing_rows_differ() -> None:
    rec = _ScriptedReconciler(lambda: ((3, 9), (3, 9)), lambda: _diff("different", 9400000030084816, False))
    t0 = time.monotonic()
    res = rec.settle_and_reconcile(settle_timeout_s=60, poll_s=0.05, stable_s=120)
    assert res.settled and res.stop_reason == "pre_existing_only" and rec.compares == 1
    c = res.correctness()
    assert c["pre_existing"]["different"] == 1 and c["new"]["different"] == 0 and "unsettled" not in c
    assert c["pre_existing_sample"] == {"probe": [9400000030084816]}
    assert time.monotonic() - t0 < 2


def test_settle_stops_a_persistent_mismatch_after_stable_s_and_records_a_sample() -> None:
    rec = _ScriptedReconciler(lambda: ((3, 9), (3, 9)), lambda: _diff("different", 42, True))
    t0 = time.monotonic()
    res = rec.settle_and_reconcile(settle_timeout_s=60, poll_s=0.05, stable_s=0.4)
    assert not res.settled and res.stop_reason == "stable_mismatch" and 0.4 <= time.monotonic() - t0 < 5
    c = res.correctness()
    assert c["unsettled"]["sample"] == {"probe": {"different": [42]}} and c["new"]["different"] == 1
    assert "same mismatch set" in c["unsettled"]["reason"]


def test_settle_detects_a_stuck_target_whose_fingerprint_never_matches() -> None:
    rec = _ScriptedReconciler(lambda: ((4, 9), (3, 9)), lambda: _diff("missing", 7, True))
    res = rec.settle_and_reconcile(settle_timeout_s=60, poll_s=0.05, stable_s=0.3)
    assert res.stop_reason == "stable_mismatch" and rec.compares >= 2


def test_settle_keeps_waiting_while_the_target_moves() -> None:
    n = iter(range(10**6))
    rec = _ScriptedReconciler(lambda: ((4, 9), (3, next(n))), lambda: _diff("missing", 7, True))
    res = rec.settle_and_reconcile(settle_timeout_s=0.6, poll_s=0.05, stable_s=0.2)
    assert res.stop_reason == "timeout" and not res.settled and rec.compares == 1  # only the final compare
    assert ReconcileResult([], True, 0, 0).stop_reason == ""  # old constructors still work


def test_written_by_run_rules_and_rollup() -> None:
    scope = RunScope(run_id="r1-pi5", orders_floor=500)
    assert written_by_run("probe", 1, ("r1-pi5", None), scope) is True
    assert written_by_run("probe", 1, ("smoke-20261223", "smoke-20261223"), scope) is False
    assert written_by_run("probe", 1, (None, None), scope) is None
    assert written_by_run("orders", 499, (), scope) is False and written_by_run("orders", 500, (), scope) is True
    assert written_by_run("orders", 1, (), RunScope()) is None
    t = _table("probe", [_facts("probe", "different", 1, False), _facts("probe", "missing", 2, None)])
    t["missing"] = 3  # two rows beyond the facts cap: new
    c = classify_tables([t])
    assert c["pre_existing"] == {"missing": 0, "extra": 0, "different": 1}
    assert c["new"] == {"missing": 3, "extra": 0, "different": 0}
