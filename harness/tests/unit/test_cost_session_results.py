from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from sqllb_bench.config import ArchConfig
from sqllb_bench.cost import billing_sql, collect_cost, estimate_aws, normalize
from sqllb_bench.lakebase import (
    _duration_s,
    project_id_for,
    role_setup_sql,
    scram_sha256_verifier,
    window_stats,
)
from sqllb_bench.results import catchup_after, latency_stats, notes_markdown, probes_after
from sqllb_bench.session import LocalStore, SessionHandle


def _cfg(**cost: Any) -> ArchConfig:
    return ArchConfig.model_validate(
        {
            "arch": "x2",
            "capture": "cdc",
            "target": {"kind": "lakebase", "lakebase_project": "sqllb-x2"},
            "cost": {
                "aws_resources": [
                    {"name": "fargate", "hourly_usd": 0.05, "share": 1.0},
                    {"name": "nat", "hourly_usd": 0.045, "share": 0.5},
                    {"name": "burst-only", "hourly_usd": 1.0, "share": 1.0, "always_on": False},
                ],
                **cost,
            },
        }
    )


def test_normalize_math() -> None:
    n = normalize(
        window_hours=2.0,
        databricks_usd=3.0,
        aws_usd=1.0,
        lakebase_usd=1.0,
        aws_always_on_hourly=0.5,
        lakebase_min_cu=2.0,
        cu_hour_usd=0.1,
        suspends=False,
        changes=2_000_000,
        lakebase_steady_hourly=0.3,
    )
    # idle: aws 0.5 + other dbx (3-1)/2=1.0 + lakebase floor 2*0.1
    assert n["per_hour_idle_usd"] == pytest.approx(1.7)
    assert n["per_million_changes_usd"] == pytest.approx(2.0)  # (3+1) / 2M changes
    assert n["per_month_steady_usd"] == pytest.approx((0.5 + 1.0 + 0.3) * 730)
    n2 = normalize(
        window_hours=1.0,
        databricks_usd=0,
        aws_usd=0,
        lakebase_usd=0,
        aws_always_on_hourly=0,
        lakebase_min_cu=2,
        cu_hour_usd=0.1,
        suspends=True,
        changes=0,
    )
    assert n2["per_hour_idle_usd"] == 0 and n2["per_million_changes_usd"] is None


def test_estimate_aws_uses_share_and_always_on() -> None:
    total, always = estimate_aws(_cfg(), 2.0)
    assert total == pytest.approx((0.05 + 0.0225 + 1.0) * 2)
    assert always == pytest.approx(0.0725)


def test_billing_sql_filters() -> None:
    q = billing_sql(["u.usage_metadata.dlt_pipeline_id = 'abc'"])
    for frag in (
        "system.billing.usage",
        "system.billing.list_prices",
        "pricing.effective_list.default",
        "u.workspace_id = :workspace_id",
        "custom_tags['architecture'] = :arch",
        "billing_origin_product = 'LAKEBASE'",
        "usage_metadata.project_id",
        "dlt_pipeline_id = 'abc'",
    ):
        assert frag in q


@dataclass
class _Col:
    name: str


BILLING_COLS = ("product", "sku_name", "usage_unit", "qty", "usd", "unpriced_rows", "rows")
DIAG_COLS = ("latest_billed_end", "rows_workspace_window", "workspaces_with_project_tag")


@dataclass
class _Resp:
    rows: list[list[Any]]
    cols: tuple[str, ...] = BILLING_COLS
    statement_id: str = "s1"
    status: Any = None
    manifest: Any = None
    result: Any = None

    def __post_init__(self) -> None:
        from databricks.sdk.service.sql import StatementState

        @dataclass
        class St:
            state: Any = StatementState.SUCCEEDED
            error: Any = None

        cols = self.cols

        @dataclass
        class Schema:
            columns: list[_Col] = field(default_factory=lambda: [_Col(c) for c in cols])

        @dataclass
        class Manifest:
            schema: Schema = field(default_factory=Schema)

        @dataclass
        class Result:
            data_array: list[list[Any]]

        self.status, self.manifest, self.result = St(), Manifest(), Result(self.rows)


class _Dbx:
    def __init__(self, rows: list[list[Any]], diag: list[Any] | None = None) -> None:
        self.rows = rows
        self.diag = diag
        self.calls: list[dict[str, Any]] = []
        outer = self

        class SE:
            def execute_statement(self, **kw: Any) -> _Resp:
                outer.calls.append(kw)
                if "latest_billed_end" in kw["statement"]:
                    return _Resp([outer.diag] if outer.diag else [], DIAG_COLS)
                return _Resp(outer.rows)

        self.statement_execution = SE()

    def get_workspace_id(self) -> int:
        return 7474646471015793


class _CE:
    def get_cost_and_usage(self, **kw: Any) -> dict[str, Any]:
        if kw["Granularity"] == "HOURLY":
            raise RuntimeError("hourly not enabled")
        return {
            "ResultsByTime": [{"TimePeriod": {"Start": "2026-12-23"}, "Total": {"UnblendedCost": {"Amount": "24"}}}]
        }


def test_collect_cost_with_billing_and_ce() -> None:
    dbx = _Dbx(
        [
            ["LAKEBASE", "ENTERPRISE_DATABASE_SERVERLESS_COMPUTE_US_WEST_OREGON", "DBU", "10", "2.6", "0", "3"],
            ["JOBS", "X", "DBU", "1", "0.4", "0", "1"],
        ]
    )
    cost, detail = collect_cost(
        _cfg(),
        start_utc="2026-12-23T00:00:00Z",
        end_utc="2026-12-23T02:00:00Z",
        changes=1_000_000,
        suspends=True,
        dbx_client=dbx,
        ce_client=_CE(),
    )
    assert cost["window_hours"] == 2.0
    assert cost["databricks_usd"] == pytest.approx(3.0)
    assert cost["aws_usd"] == pytest.approx(2.0)  # 24 $/day prorated to 2 h
    assert cost["per_million_changes_usd"] == pytest.approx(5.0)
    assert "system.billing" in cost["method"] and "cost_explorer_daily" in cost["method"]
    assert not cost["method"].startswith("estimate")
    params = {p.name: p.value for p in dbx.calls[0]["parameters"]}
    # the billing workspace id is explicit config, not WorkspaceClient.get_workspace_id() (7474646471015793 here)
    assert params["workspace_id"] == "7474653045314606" and params["lb_project"] == "sqllb-x2"
    assert cost["databricks_workspace_id"] == "7474653045314606" and cost["warnings"] == []
    assert len(dbx.calls) == 1  # no diagnostic query when rows came back
    assert detail["databricks"]["lakebase_dbu"] == 10.0


@pytest.mark.parametrize(
    ("diag", "expect"),
    [
        (["2026-12-23T00:00:00.000Z", "0", "7474653045314606"], "not fully billed yet"),
        (["2026-12-23T09:00:00.000Z", "42", "7474653045314606"], "none matched"),
        ([None, "0", ""], "no rows at all"),
    ],
)
def test_zero_billing_rows_warns_with_diagnostics(diag: list[Any], expect: str) -> None:
    cfg = _cfg(workspace_id="1234")
    dbx = _Dbx([], diag)
    cost, detail = collect_cost(
        cfg,
        start_utc="2026-12-23T01:00:00Z",
        end_utc="2026-12-23T02:00:00Z",
        changes=10,
        suspends=None,
        dbx_client=dbx,
        ce_client=_CE(),
    )
    assert len(dbx.calls) == 2  # billing query, then the diagnostic query
    assert {p.name: p.value for p in dbx.calls[1]["parameters"]}["workspace_id"] == "1234"
    assert cost["warnings"] and cost["warnings"][0].startswith("zero rows") and expect in cost["warnings"][0]
    assert cost["diagnostics"]["workspace_id"] == "1234" and "latest_billed_end" in cost["diagnostics"]
    assert detail["databricks"]["diagnostics"] == cost["diagnostics"]
    assert cost["method"].startswith("estimate")


def test_collect_cost_falls_back_to_labelled_estimate() -> None:
    class EmptyCE:
        def get_cost_and_usage(self, **kw: Any) -> dict[str, Any]:
            return {
                "ResultsByTime": [{"TimePeriod": {"Start": "2026-12-23"}, "Total": {"UnblendedCost": {"Amount": "0"}}}]
            }

    cost, _ = collect_cost(
        _cfg(),
        start_utc="2026-12-23T00:00:00Z",
        end_utc="2026-12-23T01:00:00Z",
        changes=10,
        suspends=None,
        dbx_client=_Dbx([]),
        ce_client=EmptyCE(),
    )
    assert cost["method"].startswith("estimate")
    assert cost["databricks_usd"] == pytest.approx(2 * 0.092)
    assert cost["aws_usd"] == pytest.approx(0.05 + 0.0225 + 1.0)


def test_scram_verifier_matches_rfc7677_derivation() -> None:
    import base64
    import hashlib
    import hmac

    salt = b"0123456789abcdef"
    v = scram_sha256_verifier("pencil", iterations=4096, salt=salt)
    algo, rest = v.split("$", 1)
    iters_salt, keys = rest.split("$")
    iters, b64salt = iters_salt.split(":")
    stored, server = keys.split(":")
    assert algo == "SCRAM-SHA-256" and iters == "4096" and base64.b64decode(b64salt) == salt
    salted = hashlib.pbkdf2_hmac("sha256", b"pencil", salt, 4096)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    assert base64.b64decode(stored) == hashlib.sha256(ck).digest()
    assert base64.b64decode(server) == hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    assert "pencil" not in v


def test_role_sql_accepts_verifier_or_urlsafe_only() -> None:
    v = scram_sha256_verifier("hunter2")
    stmts = role_setup_sql("bench", "bench_apply", "bench_probe", v, v, apply_exists=False, probe_exists=True)
    assert "hunter2" not in "\n".join(stmts)
    assert stmts[0].startswith('CREATE ROLE "bench_apply"') and stmts[1].startswith('ALTER ROLE "bench_probe"')
    pw = "Abc_def-0123456789xyzXYZ"
    assert f"PASSWORD '{pw}'" in role_setup_sql("bench", "a_role", "p_role", pw, v, False, False)[0]
    for bad in ("short", "has'quote-and-is-long-enough", "spaces are not allowed here", "SCRAM-SHA-256$x"):
        with pytest.raises(ValueError):
            role_setup_sql("bench", "bench_apply", "bench_probe", bad, v, False, False)
    with pytest.raises(ValueError):
        role_setup_sql("bench;x", "bench_apply", "bench_probe", v, v, False, False)


def test_project_ids_and_durations() -> None:
    assert project_id_for("X2") == "sqllb-x2"
    assert project_id_for("harness-test") == "sqllb-harness-test"
    assert project_id_for("d2", "r1") == "sqllb-d2-r1"
    with pytest.raises(ValueError):
        project_id_for("bad_id")
    assert _duration_s("300s") == 300.0 and _duration_s(None) is None and _duration_s(5) == 5.0


def test_cu_timeline_keeps_only_cu_fields() -> None:
    from sqllb_bench.lakebase import CuTimeline

    class FakeMgr:
        def endpoint_state(self, _name: str) -> dict[str, Any]:
            return {
                "current_state": "ACTIVE",
                "autoscaling_limit_min_cu": 2,
                "autoscaling_limit_max_cu": 16,
                "suspend_timeout_duration": "300s",
                "current_cu": 4.0,
                "last_active_time": "t",
            }

    row = CuTimeline(FakeMgr(), "ep").sample()  # type: ignore[arg-type]
    assert row["current_state"] == "ACTIVE" and row["min_cu"] == 2 and row["suspend_timeout_s"] == 300.0
    assert json.loads(row["cu_fields"]) == {"current_cu": 4.0}


def test_cu_window_stats() -> None:
    rows = [
        {"ts_utc": "2026-12-23T00:00:00Z", "current_state": "ACTIVE", "min_cu": 2, "max_cu": 16, "cu_fields": "{}"},
        {"ts_utc": "2026-12-23T00:00:05Z", "current_state": "IDLE", "min_cu": 2, "max_cu": 16, "cu_fields": "{}"},
        {"ts_utc": "2026-12-23T00:00:15Z", "current_state": "IDLE", "min_cu": 2, "max_cu": 16, "cu_fields": "{}"},
        {"ts_utc": "2026-12-23T00:00:20Z", "current_state": "ACTIVE", "min_cu": 2, "max_cu": 16, "cu_fields": "{}"},
        {"ts_utc": "2026-12-23T01:00:00Z", "current_state": "ACTIVE", "min_cu": 2, "max_cu": 16, "cu_fields": "{}"},
    ]
    w = window_stats(rows, "2026-12-23T00:00:00Z", "2026-12-23T00:00:30Z")
    assert w["samples"] == 4 and w["states"] == ["ACTIVE", "IDLE"] and w["suspended_s"] == 15.0
    assert w["cu_min"] == 2 and w["cu_max"] == 16 and "configured" in w["cu_basis"]


def test_session_handle_control_and_commands(tmp_path: Path) -> None:
    h = SessionHandle(LocalStore(tmp_path))
    h.set(phase="idle", probing=True)
    c1 = h.command("raw_coldstart", timeout_s=10)
    c2 = h.command("watch_count", lo=1, hi=2, expect=2)
    ctl = h.store.get_json("control.json")
    assert ctl["seq"] == 3 and ctl["phase"] == "idle" and ctl["probing"] is True
    assert [c["id"] for c in ctl["commands"]] == [c1, c2] and c1 != c2
    h.store.put_json(f"results/{c1}.json", {"ok": True})
    assert h.wait_result(c1, timeout_s=1) == {"ok": True}
    with pytest.raises(TimeoutError):
        h.wait_result(c2, timeout_s=0.2, poll_s=0.05)


def _lat(pid: int, profile: str, op: str, commit: str, visible: str, lat: str, status: str = "ok") -> dict[str, str]:
    return {
        "probe_id": str(pid),
        "profile": profile,
        "op": op,
        "commit_est_utc": commit,
        "visible_utc": visible,
        "latency_ms": lat,
        "status": status,
        "db_commit_utc": commit,
    }


def test_latency_stats_and_catchup() -> None:
    rows = [
        _lat(1, "outage", "insert", "2026-12-23T00:00:00Z", "2026-12-23T00:10:30Z", "630000"),
        _lat(2, "outage", "update", "2026-12-23T00:05:00Z", "2026-12-23T00:10:45Z", "345000"),
        _lat(3, "outage", "delete", "2026-12-23T00:10:10Z", "2026-12-23T00:10:12Z", "2000"),
        _lat(4, "outage", "insert", "2026-12-23T00:06:00Z", "", "", status="timeout"),
        _lat(5, "idle", "insert", "2026-12-23T00:00:00Z", "2026-12-23T00:00:01Z", "1000"),
    ]
    s = latency_stats(rows, ["outage"])
    assert s["n"] == 3 and s["timeouts"] == 1 and s["latency_ms"]["max"] == 630000.0
    assert s["by_op"]["delete"]["n"] == 1
    c = catchup_after(rows, ["outage"], "2026-12-23T00:10:00Z")
    assert c["catchup_s"] == 45.0 and c["probes_before_restore"] == 3 and c["probes_timed_out"] == 1
    md = notes_markdown(
        {
            "arch": "X2",
            "run_id": "r",
            "status": "complete",
            "profiles": [
                {
                    "name": "outage",
                    "n": 3,
                    "latency_ms": s["latency_ms"],
                    "correctness": {"missing": 1, "extra": 0, "different": 0},
                }
            ],
        },
        ["extra"],
    )
    assert "MISMATCH" in md and "- extra" in md


def test_warmup_rows_never_counted_in_stats() -> None:
    def row(pid: int, prof: str, lat: float, warm: str, t: str) -> dict[str, str]:
        return {
            "probe_id": str(pid),
            "profile": prof,
            "op": "insert",
            "status": "ok",
            "latency_ms": str(lat),
            "commit_est_utc": t,
            "visible_utc": t,
            "warmup": warm,
        }

    rows = [
        row(1, "idle", 70_000.0, "1", "2026-12-23T00:00:00Z"),  # a mislabelled warm-up row: still excluded
        row(2, "idle", 900.0, "0", "2026-12-23T00:00:10Z"),
        row(3, "idle", 1_100.0, "0", "2026-12-23T00:00:20Z"),
        {**row(4, "idle", 800.0, "0", "2026-12-23T00:00:30Z"), "warmup": ""},  # pre-warm-up CSVs: no value
    ]
    ls = latency_stats(rows, ["idle"])
    assert ls["n"] == 3 and ls["latency_ms"]["max"] == 1_100.0
    assert probes_after(rows, ["idle"], "2026-12-23T00:00:00Z")["n_after"] == 3
    assert catchup_after(rows, ["idle"], "2026-12-23T00:00:05Z")["probes_before_restore"] == 0
