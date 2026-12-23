from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from sqllb_bench.config import ArchConfig, load_config, parse_profiles
from sqllb_bench.creds import (
    CredentialError,
    CredentialRef,
    Resolver,
    Secret,
    append_dotenv,
    parse_dotenv,
)

TEMPLATE = Path(__file__).resolve().parents[2] / "templates" / "harness.example.yaml"


def test_template_config_parses() -> None:
    cfg = load_config(TEMPLATE)
    assert cfg.arch == "x2" and cfg.arch_upper == "X2"
    assert cfg.capture == "cdc" and cfg.source_database == "bench_cdc"
    assert cfg.target.endpoint_name == "projects/sqllb-x2/branches/production/endpoints/primary"
    assert cfg.profiles.steady.phases[1].rate == 1000
    assert cfg.profiles.burst.rows == 50_000
    assert cfg.cost.warehouse_id == "6aeda13d215a8cce"
    assert cfg.target.password is not None and cfg.target.password.secret == "sqllb-bench/lakebase/x2"


def test_ct_uses_bench_ct_and_defaults(tmp_path: Path) -> None:
    cfg = ArchConfig.model_validate(
        {"arch": "D2", "capture": "ct", "target": {"kind": "lakebase", "lakebase_project": "sqllb-d2"}}
    )
    assert cfg.arch == "d2" and cfg.source_database == "bench_ct"
    assert cfg.control_script(tmp_path) == tmp_path / "archs" / "D2" / "control.sh"
    assert cfg.harness_outputs(tmp_path) == tmp_path / "outputs" / "harness.json"
    assert cfg.probe.poll_interval_ms == 10 and cfg.probe.rate_per_s == 1.0


@pytest.mark.parametrize(
    "bad",
    [
        {"arch": "x2", "capture": "cdc", "target": {"kind": "lakebase"}},  # no project
        {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres"}},  # no host
        {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}, "probe": {"op_cycle": "IX"}},
        {"arch": "x2", "capture": "cdcx", "target": {"kind": "postgres", "host": "h"}},
        {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h", "schema": "bad name"}},
        {"arch": "x2", "capture": "cdc", "target": {"kind": "postgres", "host": "h"}, "unknown_key": 1},
    ],
)
def test_invalid_configs_rejected(bad: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ArchConfig.model_validate(bad)


def test_parse_profiles() -> None:
    assert parse_profiles(None)[0] == "idle" and len(parse_profiles("all")) == 8
    assert parse_profiles("1-3") == ["idle", "steady", "burst"]
    assert parse_profiles("8,1,steady") == ["idle", "steady", "coldstart"]
    assert parse_profiles("hot-row, schema_change") == ["hot_row", "schema_change"]
    with pytest.raises(ValueError):
        parse_profiles("9")
    with pytest.raises(ValueError):
        parse_profiles("warp")


def test_dotenv_parse_and_append(tmp_path: Path) -> None:
    p = tmp_path / ".env"
    p.write_text('# c\nA=1\nexport B="two words"\nC=\nA=override\n', encoding="utf-8")
    assert parse_dotenv(p) == {"A": "override", "B": "two words", "C": ""}
    append_dotenv(p, {"LAKEBASE_X_PASSWORD": "s3cr3t"}, comment="test")
    assert parse_dotenv(p)["LAKEBASE_X_PASSWORD"] == "s3cr3t"
    assert p.read_text().count("A=") == 2  # append-only
    with pytest.raises(ValueError):
        append_dotenv(p, {"BAD KEY": "x"})
    with pytest.raises(ValueError):
        append_dotenv(p, {"K": "multi\nline"})


def test_resolver_order_and_redaction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = tmp_path / ".env"
    env.write_text("FROM_FILE=file-value\nSHADOWED=file\n", encoding="utf-8")
    monkeypatch.setenv("SHADOWED", "process")
    r = Resolver(env_file=env, use_secrets_manager=False)
    assert r.resolve_str(CredentialRef(value="lit")) == "lit"
    assert r.resolve_str(CredentialRef(env="FROM_FILE")) == "file-value"
    assert r.resolve_str(CredentialRef(env="SHADOWED")) == "process"
    s = r.resolve(CredentialRef(env="FROM_FILE"))
    assert isinstance(s, Secret) and s.reveal() == "file-value"
    assert "file-value" not in repr(s) and "file-value" not in str(s)
    with pytest.raises(CredentialError) as ei:
        r.resolve_str(CredentialRef(env="MISSING", secret="sqllb-bench/none", key="password"))
    assert "env:MISSING" in str(ei.value)
    with pytest.raises(ValidationError):
        CredentialRef()
