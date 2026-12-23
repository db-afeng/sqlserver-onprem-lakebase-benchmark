from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from sqllb_bench.capture import captured_by, check_capture_state, enable_v2_sql
from sqllb_bench.config import ArchConfig, as_hook
from sqllb_bench.validate import validate_file

TEMPLATE = Path(__file__).resolve().parents[2] / "templates" / "harness.example.yaml"


def _state(
    published: bool = False,
    job: bool = True,
    running: bool = True,
    v2: bool = False,
    loyalty: bool = False,
    distributor: bool = False,
    distribution_db: bool = False,
    publications: tuple[str, ...] = (),
) -> dict[str, object]:
    inst = [
        {
            "capture_instance": "dbo_orders",
            "role_name": None,
            "filegroup_name": None,
            "supports_net_changes": True,
            "index_name": "PK_orders",
        }
    ]
    if v2:
        inst.append({"capture_instance": "dbo_orders_v2"})
    return {
        "databases": [
            {"name": "bench_cdc", "is_published": published, "is_merge_published": False},
            {"name": "bench_ct", "is_published": False},
        ],
        "cdc_jobs": [{"job_type": "capture", "pollinginterval": 5}, {"job_type": "cleanup"}] if job else [],
        "capture_job": [{"name": "cdc.bench_cdc_capture", "running": 1 if running else 0}] if job else [],
        "capture_instances": inst,
        "columns": {"bench_cdc": ["order_id", *(["loyalty_tier"] if loyalty else [])], "bench_ct": ["order_id"]},
        "change_tracking": [{"name": "bench_ct"}],
        "replication": {"distributor_exists": int(distributor), "distribution_db_exists": int(distribution_db)},
        "publications": list(publications),
    }


def test_captured_by() -> None:
    assert captured_by(_state()) == "cdc_capture_job"
    assert captured_by(_state(published=True)) == "log_reader_agent"
    assert captured_by(_state(running=False)) == "cdc_capture_job (not running)"
    assert captured_by(_state(job=False)) == "none"


def test_capture_gate_non_x3_fails_fast() -> None:
    assert check_capture_state(_state(), "cdc_capture_job") == []
    assert check_capture_state(_state(), "change_tracking") == []
    pub = check_capture_state(_state(published=True), "cdc_capture_job")
    assert any("published" in p for p in pub)
    assert any("missing" in p for p in check_capture_state(_state(job=False), "cdc_capture_job"))
    assert any("published" in p for p in check_capture_state(_state(published=True), "change_tracking"))
    # X3 is captured by the Log Reader Agent inside its own run window
    assert check_capture_state(_state(published=True, job=False), "log_reader_agent") == []
    left = check_capture_state(_state(v2=True, loyalty=True), "cdc_capture_job")
    assert any("dbo_orders_v2" in p for p in left) and any("loyalty_tier" in p for p in left)


def test_capture_job_not_running_refuses_cdc_capture_job_archs() -> None:
    probs = check_capture_state(_state(running=False), "cdc_capture_job")
    assert len(probs) == 1 and "cdc.bench_cdc_capture" in probs[0] and "not running" in probs[0]
    # a CT arch does not read bench_cdc's log, and X3 replaces the capture job inside its window
    assert check_capture_state(_state(running=False), "change_tracking") == []
    assert check_capture_state(_state(running=False), "log_reader_agent") == []


@pytest.mark.parametrize(
    ("leftover", "needle"),
    [
        ({"published": True}, "is published"),
        ({"distributor": True}, "Distributor is configured"),
        ({"distribution_db": True}, "distribution database exists"),
        ({"publications": ("bench_cdc_pub",)}, "publication(s) ['bench_cdc_pub']"),
    ],
)
def test_replication_leftovers_refuse_cdc_archs(leftover: dict[str, object], needle: str) -> None:
    st = _state(**leftover)  # type: ignore[arg-type]
    for agent in ("cdc_capture_job", "change_tracking"):
        probs = check_capture_state(st, agent)
        assert len(probs) == 1 and needle in probs[0] and "archs/X3/control.sh stop" in probs[0], probs
    # X3 publishes bench_cdc itself (prepare), inside its own run window
    assert check_capture_state(st, "log_reader_agent") == []


def test_publication_check_error_fails_closed() -> None:
    st = _state()
    st["publications_error"] = "OperationalError: permission denied"
    assert any("could not check" in p for p in check_capture_state(st, "cdc_capture_job"))


def test_enable_v2_mirrors_base_instance() -> None:
    sql, params = enable_v2_sql(
        "bench_cdc",
        "dbo",
        "orders",
        {"role_name": None, "filegroup_name": None, "supports_net_changes": True, "index_name": "PK_orders"},
    )
    assert "[bench_cdc].sys.sp_cdc_enable_table" in sql and "@role_name = NULL" in sql
    assert "@filegroup_name = NULL" in sql and "@index_name = %s" in sql
    assert params == ("dbo", "orders", "dbo_orders_v2", 1, "PK_orders")
    sql2, params2 = enable_v2_sql(
        "bench_cdc",
        "dbo",
        "orders",
        {"role_name": "cdc_reader", "filegroup_name": "CDCFG", "supports_net_changes": False},
    )
    assert "@role_name = %s" in sql2 and "@index_name" not in sql2
    assert params2 == ("dbo", "orders", "dbo_orders_v2", "cdc_reader", "CDCFG", 0)


def test_new_config_fields() -> None:
    cfg = ArchConfig.model_validate(
        {
            "arch": "x3",
            "capture": "cdc",
            "capture_agent": "log_reader_agent",
            "target": {"kind": "lakebase", "lakebase_project": "sqllb-x3"},
            "caveats": ["one", "two"],
            "variants": {"x3-lowlat": {"env": {"X3_VARIANT": "lowlat"}}, "x3-batch": {"env": {"X3_VARIANT": "batch"}}},
            "pre_run": [["prepare"]],
            "post_run": [{"exec": ["verify-capture.sh"], "timeout_s": 600}],
            "metrics": {
                "cloudwatch": [
                    {
                        "namespace": "AWS/DMS",
                        "name": "CDCLatencyTarget",
                        "dimensions": {"ReplicationInstanceIdentifier": "sqllb-bench-x3"},
                    }
                ]
            },
        }
    )
    assert list(cfg.resolved_variants()) == ["x3-lowlat", "x3-batch"]
    assert as_hook(cfg.pre_run[0]).control == ["prepare"] and as_hook(cfg.post_run[0]).exec_ == ["verify-capture.sh"]
    assert cfg.metrics.cloudwatch[0].key == "CDCLatencyTarget"
    assert ArchConfig.model_validate(
        {"arch": "d2", "capture": "ct", "target": {"kind": "postgres", "host": "h"}}
    ).resolved_variants().keys() == {"default"}


@pytest.mark.parametrize(
    "bad",
    [
        {"capture": "ct", "capture_agent": "cdc_capture_job"},
        {"capture_agent": "log_reader_agent", "variants": {"a": {"pollinginterval_s": 1}}},
        {"variants": {}},
        {"variants": {"Bad Name": {}}},
        {"variants": {"a": {"env": {"lower": "x"}}}},
        {"pre_run": [{"control": ["a"], "exec": ["b"]}]},
        {"caveat": ["typo"]},
        {"warmup": {"rows": 0}},
        {"warmup": {"interval_s": -1}},
        {"warmup": {"timeout_s": 0}},
        {"warmup": {"row": 3}},  # typo: unknown key
    ],
)
def test_new_fields_reject_bad_values(bad: dict[str, object]) -> None:
    base: dict[str, object] = {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}}
    with pytest.raises(ValidationError):
        ArchConfig.model_validate({**base, **bad})


def test_warmup_config_defaults_and_overrides(tmp_path: Path) -> None:
    base: dict[str, object] = {"arch": "x3", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}}
    w = ArchConfig.model_validate(base).warmup
    assert (w.enabled, w.rows, w.interval_s, w.timeout_s) == (True, 3, 5.0, 600.0)  # on by default
    custom = ArchConfig.model_validate({**base, "warmup": {"rows": 5, "interval_s": 2, "timeout_s": 900}}).warmup
    assert (custom.rows, custom.interval_s, custom.timeout_s) == (5, 2.0, 900.0)
    assert ArchConfig.model_validate({**base, "warmup": {"enabled": False}}).warmup.enabled is False
    # the validator warns (does not fail) about a disabled or impossible warm-up
    d = tmp_path / "archs" / "X3"
    d.mkdir(parents=True)
    (d / "control.sh").write_text("#!/bin/sh\n")
    f = d / "harness.yaml"
    for warmup, needle in (
        ({"enabled": False}, "warmup.enabled is false"),
        ({"rows": 3, "interval_s": 300, "timeout_s": 600}, "leaves no time"),
    ):
        f.write_text(yaml.safe_dump({**base, "warmup": warmup}))
        res = validate_file(f)
        assert res["ok"] and any(needle in x for x in res["warnings"]), res["warnings"]
    f.write_text(yaml.safe_dump(base))
    assert not [x for x in validate_file(f)["warnings"] if "warmup" in x]
    assert "warmup" in yaml.safe_load(TEMPLATE.read_text())  # documented in the template


def test_validator_ok_and_errors(tmp_path: Path) -> None:
    ok = validate_file(TEMPLATE)
    assert ok["ok"], ok["errors"]
    assert ok["text"].startswith("OK ") and ok["summary"]["variants"].keys() == {"pi5", "pi1"}
    bad = tmp_path / "harness.yaml"
    data = yaml.safe_load(TEMPLATE.read_text())
    data["capture"] = {"type": "cdc"}
    data["notes"] = "x"
    bad.write_text(yaml.safe_dump(data))
    res = validate_file(bad)
    assert not res["ok"] and res["text"].startswith("INVALID ")
    assert any(e.startswith("notes: unknown key") for e in res["errors"])
    assert any(e.startswith("capture:") for e in res["errors"])
    broken = tmp_path / "b.yaml"
    broken.write_text("arch: [unclosed")
    assert validate_file(broken)["errors"][0].startswith("YAML parse error")
    assert not validate_file(tmp_path / "missing.yaml")["ok"]


def test_schema_reference_covers_every_config_section() -> None:
    from pydantic import BaseModel

    from sqllb_bench.validate import schema_reference

    ref = schema_reference()
    for name, f in ArchConfig.model_fields.items():
        if isinstance(f.annotation, type) and issubclass(f.annotation, BaseModel):
            assert f"### `{f.alias or name}" in ref, f"{name} ({f.annotation.__name__}) missing from the reference"
    assert "### `warmup`" in ref and "| `timeout_s` | float | `600.0` |" in ref
