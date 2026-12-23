"""Per-architecture config (YAML). Schema documented in harness/README.md and arch.example.yaml."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .creds import CredentialRef
from .sqlident import check_ident

DEFAULT_STATE_DIR = Path("/Users/alex.feng/Documents/db-projects/sqllb-bench-state")
ARCH_IDS = ("d2", "d3", "d4", "d5", "x1", "x2", "x3")

PROFILE_ORDER = ("idle", "steady", "burst", "hot_row", "deletes", "outage", "schema_change", "coldstart")
PROFILE_NUMBERS = {str(i + 1): name for i, name in enumerate(PROFILE_ORDER)}


def state_dir() -> Path:
    return Path(os.environ.get("SQLLB_STATE_DIR", str(DEFAULT_STATE_DIR)))


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class SourceConfig(_Model):
    host: str = "172.28.0.10"  # address the AWS-side probe agent uses (through the Mesh route)
    port: int = 1433
    local_host: str = "localhost"  # address the Mac-side workload / reconcile / polling-interval use
    local_port: int = 1433
    user: CredentialRef = CredentialRef(value="bench_writer")
    password: CredentialRef = CredentialRef(
        env="MSSQL_BENCH_WRITER_PASSWORD",
        secret="sqllb-bench/sqlserver/bench-writer",  # noqa: S106 - a Secrets Manager id, not a password
        key="password",
    )
    admin_user: CredentialRef = CredentialRef(value="sa")
    admin_password: CredentialRef = CredentialRef(env="MSSQL_SA_PASSWORD")
    cdc_database: str = "bench_cdc"
    ct_database: str = "bench_ct"
    db_schema: str = Field(default="dbo", alias="schema")
    probe_table: str = "probe"
    orders_table: str = "orders"
    login_timeout_s: int = 30
    query_timeout_s: int = 300

    @field_validator("cdc_database", "ct_database", "db_schema", "probe_table", "orders_table")
    @classmethod
    def _ident(cls, v: str) -> str:
        return check_ident(v)


class TargetConfig(_Model):
    kind: Literal["lakebase", "postgres"] = "lakebase"
    lakebase_project: str | None = None  # e.g. sqllb-x2; required for kind=lakebase
    branch: str = "production"
    endpoint: str = "primary"
    host: str | None = None  # resolved from the Lakebase API when empty
    port: int = 5432
    database: str = "databricks_postgres"
    db_schema: str = Field(default="bench", alias="schema")
    probe_table: str = "probe"
    orders_table: str = "orders"
    user: CredentialRef | None = None
    password: CredentialRef | None = None
    sslmode: str = "require"
    connect_timeout_s: int = 30

    @field_validator("db_schema", "probe_table", "orders_table")
    @classmethod
    def _ident(cls, v: str) -> str:
        return check_ident(v)

    @model_validator(mode="after")
    def _lakebase_needs_project(self) -> TargetConfig:
        if self.kind == "lakebase" and not self.lakebase_project:
            raise ValueError("target.lakebase_project is required when target.kind=lakebase")
        if self.kind == "postgres" and not self.host:
            raise ValueError("target.host is required when target.kind=postgres")
        return self

    @property
    def endpoint_name(self) -> str:
        return f"projects/{self.lakebase_project}/branches/{self.branch}/endpoints/{self.endpoint}"


class ControlConfig(_Model):
    script: str | None = None  # default <state>/archs/<ARCH>/control.sh
    outage_start: list[str] = ["stop"]  # args passed to control.sh to cut the apply path
    outage_end: list[str] = ["start"]
    schema_change_hook: list[str] | None = None  # e.g. ["schema-change"]: the arch's manual steps, if any
    schema_revert_hook: list[str] | None = None
    start_timeout_s: int = 1800
    stop_timeout_s: int = 900


class ProbeConfig(_Model):
    rate_per_s: float = 1.0
    op_cycle: str = "IUD"  # issued round-robin; U/D fall back to I when no observed row is available
    poll_interval_ms: int = 10
    timeout_s: int = 1800  # a probe not visible after this is recorded as timed out
    drain_timeout_s: int = 900
    payload_bytes: int = 64
    rtt_interval_ms: int = 1000

    @field_validator("op_cycle")
    @classmethod
    def _cycle(cls, v: str) -> str:
        if not v or any(c not in "IUD" for c in v):
            raise ValueError("op_cycle must be a non-empty string over I, U, D")
        return v


class Mix(_Model):
    insert: int = 60
    update: int = 30
    delete: int = 10

    @model_validator(mode="after")
    def _positive(self) -> Mix:
        if min(self.insert, self.update, self.delete) < 0 or self.insert + self.update + self.delete == 0:
            raise ValueError("mix weights must be >= 0 and not all zero")
        return self


class RatePhase(_Model):
    rate: float
    duration_s: float


class IdleProfile(_Model):
    duration_s: float = 600


class SteadyProfile(_Model):
    phases: list[RatePhase] = [RatePhase(rate=100, duration_s=600), RatePhase(rate=1000, duration_s=600)]
    mix: Mix = Mix()


class BurstProfile(_Model):
    rows: int = 50_000
    drain_timeout_s: float = 1800
    post_s: float = 30


class HotRowProfile(_Model):
    rate: float = 200
    rows: int = 10
    duration_s: float = 300


class DeletesProfile(_Model):
    rows: int = 10_000
    batch: int = 1000
    drain_timeout_s: float = 1800


class OutageProfile(_Model):
    rate: float = 100
    warmup_s: float = 60
    outage_s: float = 600
    post_restore_s: float = 300
    mix: Mix = Mix()


class SchemaChangeProfile(_Model):
    rate: float = 100
    pre_s: float = 60
    post_s: float = 300
    column: str = "loyalty_tier"
    revert: bool = True  # drop the column from both source DBs afterwards so the next run starts clean
    mix: Mix = Mix()


class ColdstartProfile(_Model):
    max_idle_wait_s: float = 1200  # suspend timeout is 300 s; wait up to 20 min before declaring "never"
    raw_samples: int = 3
    e2e_samples: int = 1
    stop_apply_if_never_suspends: bool = True
    state_poll_s: float = 5
    e2e_timeout_s: float = 900


class ProfilesConfig(_Model):
    idle: IdleProfile = IdleProfile()
    steady: SteadyProfile = SteadyProfile()
    burst: BurstProfile = BurstProfile()
    hot_row: HotRowProfile = HotRowProfile()
    deletes: DeletesProfile = DeletesProfile()
    outage: OutageProfile = OutageProfile()
    schema_change: SchemaChangeProfile = SchemaChangeProfile()
    coldstart: ColdstartProfile = ColdstartProfile()


class WorkloadConfig(_Model):
    batch_interval_ms: int = 50  # ops generated in one tick are committed as one transaction per DB
    seed: int = 20261223
    note_unicode: bool = True  # include non-ASCII text in orders.note (exercises nvarchar hashing)


class ReconcileConfig(_Model):
    settle_timeout_s: float = 900
    settle_poll_s: float = 10
    timestamp_precision: int = 6
    tables: list[Literal["probe", "orders"]] = ["probe", "orders"]


class AwsResource(_Model):
    name: str
    hourly_usd: float
    share: float = 1.0  # fraction of the resource attributed to this architecture
    always_on: bool = True


class CostConfig(_Model):
    enabled: bool = True
    warehouse_id: str = "6aeda13d215a8cce"  # "Serverless Starter Warehouse" (reused, not created)
    lakebase_cu_hour_usd: float = 0.092  # estimate fallback only [U]; billing rows win when present
    dbu_usd: float = 0.70  # estimate fallback for non-Lakebase DBUs [U]
    databricks_filters: list[str] = []  # extra SQL predicates on system.billing.usage (OR-ed with tags)
    aws_resources: list[AwsResource] = []
    use_cost_explorer: bool = True


class RunnerConfig(_Model):
    kind: Literal["ecs", "local"] = "ecs"
    harness_outputs: str | None = None  # default <state>/outputs/harness.json
    task_start_timeout_s: int = 600


class ArchConfig(_Model):
    arch: str
    capture: Literal["cdc", "ct"]
    description: str = ""
    databricks_profile: str = "sqlserver-lakebase"
    aws_profile: str | None = "aws-sandbox-field-eng_databricks-sandbox-admin"
    region: str = "us-west-2"
    check_nlb_health: bool = False  # D2 reaches SQL Server through the NLB
    source: SourceConfig = SourceConfig()
    target: TargetConfig
    control: ControlConfig = ControlConfig()
    probe: ProbeConfig = ProbeConfig()
    workload: WorkloadConfig = WorkloadConfig()
    profiles: ProfilesConfig = ProfilesConfig()
    reconcile: ReconcileConfig = ReconcileConfig()
    cost: CostConfig = CostConfig()
    runner: RunnerConfig = RunnerConfig()

    @field_validator("arch")
    @classmethod
    def _arch(cls, v: str) -> str:
        v = v.lower()
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,30}", v):
            raise ValueError(f"bad arch id {v!r}")
        return v

    @property
    def arch_upper(self) -> str:
        return self.arch.upper()

    @property
    def source_database(self) -> str:
        return self.source.cdc_database if self.capture == "cdc" else self.source.ct_database

    def control_script(self, state: Path | None = None) -> Path:
        if self.control.script:
            return Path(os.path.expanduser(self.control.script))
        return (state or state_dir()) / "archs" / self.arch_upper / "control.sh"

    def harness_outputs(self, state: Path | None = None) -> Path:
        if self.runner.harness_outputs:
            return Path(os.path.expanduser(self.runner.harness_outputs))
        return (state or state_dir()) / "outputs" / "harness.json"


def load_config(path: str | Path) -> ArchConfig:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top level must be a mapping")
    return ArchConfig.model_validate(data)


def parse_profiles(spec: str | None) -> list[str]:
    """'1-8', '1,2,5', 'idle,steady' or 'all' -> ordered, de-duplicated profile names."""
    if not spec or spec.strip().lower() == "all":
        return list(PROFILE_ORDER)
    names: list[str] = []
    for raw in spec.split(","):
        tok = raw.strip().lower().replace("-", "_") if not re.fullmatch(r"\d+-\d+", raw.strip()) else raw.strip()
        if not tok:
            continue
        if re.fullmatch(r"\d+-\d+", tok):
            a, b = (int(x) for x in tok.split("-"))
            for i in range(a, b + 1):
                if str(i) not in PROFILE_NUMBERS:
                    raise ValueError(f"unknown profile number {i}")
                names.append(PROFILE_NUMBERS[str(i)])
        elif tok in PROFILE_NUMBERS:
            names.append(PROFILE_NUMBERS[tok])
        elif tok in PROFILE_ORDER:
            names.append(tok)
        else:
            raise ValueError(f"unknown profile {raw.strip()!r}; known: {', '.join(PROFILE_ORDER)} or 1-8")
    wanted = set(names)
    return [p for p in PROFILE_ORDER if p in wanted]
