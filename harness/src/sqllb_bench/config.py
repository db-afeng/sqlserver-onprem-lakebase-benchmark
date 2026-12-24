"""Per-architecture config (``<state>/archs/<ARCH>/harness.yaml``).

Schema reference: harness/README.md, templates/harness.example.yaml and <state>/tools/harness-config-schema.md.
"""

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


class WarmupConfig(_Model):
    """Warm-up, once per variant after ``control.sh start`` and the variant's ``commands``, before the first measured
    profile. Several pipelines pay a one-off cost on the first change after a start (X3/DMS table mapping, a cold
    first micro-batch), which would otherwise land in profile 1's p95/max.

    The probe agent writes ``rows`` probe inserts through the normal probe path, each one ``interval_s`` after the
    previous write and only once the previous row is visible in the target. The whole warm-up must finish within
    ``timeout_s`` of its first write, or the variant fails (FAILED.md stage ``warmup``). Warm-up rows are flagged
    ``warmup=1`` in latencies.csv and left out of every latency stat and of ``changes``. summary.json ``warmup``
    records their visibility (first-visible latency = the first change after start)."""

    enabled: bool = True
    rows: int = Field(default=3, ge=1, le=100)
    interval_s: float = Field(default=5.0, ge=0, le=600)
    timeout_s: float = Field(default=600.0, gt=0, le=7200)


ProfileName = Literal["idle", "steady", "burst", "hot_row", "deletes", "outage", "schema_change", "coldstart"]


class PreProfileWarmupConfig(_Model):
    """Warm state before each measured profile. Right before a profile (after the capture gate, before the profile
    starts, so never inside the outage profile's own pre-period), each Lakebase member's endpoint state is read with
    the get-endpoint API (``LakebaseManager.endpoint_state``; never get-synced-table, which wakes the compute). A
    member whose compute is IDLE (suspended) gets a ``rows``-row warm-up through its probe agent, flagged
    ``warmup=1`` and left out of every stat and of ``changes``. Profile 8 (coldstart) is never warmed. Each profile
    entry records ``pre_profile_state`` per member. A warm-up row that is not visible within ``timeout_s`` is
    recorded (and noted), not fatal: the profile then measures the broken path itself."""

    enabled: bool = True
    rows: int = Field(default=1, ge=1, le=10)
    timeout_s: float = Field(default=600.0, gt=0, le=7200)
    skip_profiles: list[ProfileName] = []  # in addition to coldstart, which is always skipped


class RunEstimateConfig(_Model):
    """Run-duration estimate for the AWS SSO guard (``sqllb-bench run --aws-session-ends <UTC>``; README §3).

    The estimate is ``start_s`` per started component (members + shared), then per selected variant
    ``variant_setup_s`` + each planned profile (``profiles_s[name]`` if given, else a default derived from that
    profile's config) + ``per_profile_overhead_s`` (capture gate, pre-profile warm check, quiesce, settle) +
    ``collect_s``, then ``teardown_s``. The run is refused unless it ends at least ``margin_s`` before the session
    end. In a group run the lead member's settings apply."""

    profiles_s: dict[ProfileName, float] = {}
    start_s: float = Field(default=600, ge=0)  # per started component (G1 2026-12-24: D3 734 s, D4 659 s, X1 54 s)
    variant_setup_s: float = Field(default=600, ge=0)
    per_profile_overhead_s: float = Field(default=240, ge=0)
    collect_s: float = Field(default=300, ge=0)
    teardown_s: float = Field(default=900, ge=0)
    margin_s: float = Field(default=1800, ge=0)

    @field_validator("profiles_s")
    @classmethod
    def _nonneg(cls, v: dict[str, float]) -> dict[str, float]:
        bad = [k for k, s in v.items() if s < 0]
        if bad:
            raise ValueError(f"profiles_s must be >= 0 ({bad})")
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
    """After every profile the reconciler waits for the target to settle, then compares full table state.

    It stops waiting as soon as the target matches, or every row that still differs is **pre-existing** (not
    written by this run: a probe row with another ``run_id``, or an orders row below the lowest id this run's
    workload could touch). It also stops when the same mismatch set (and target fingerprint) has been seen for
    ``stable_mismatch_s``: that member is then recorded as unsettled with a sample, instead of holding a whole
    group for ``settle_timeout_s``. ``stable_mismatch_s: 0`` turns the stability rule off.

    The default 300 s is longer than the worst apply stall seen so far: in G1 (2026-12-24) D4's driver stopped for
    up to 133 s at a time (full GC on the m6i.large driver), and a target that is still catching up looks
    unchanged for that long. A shorter cut-off would record a member as unsettled while its data is still on the
    way. Raise it per arch if a pipeline stalls longer; lower it only for one that never stalls."""

    settle_timeout_s: float = 900
    settle_poll_s: float = 10
    stable_mismatch_s: float = Field(default=300, ge=0)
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
    # system.billing.usage.workspace_id of fe-sandbox-lakebase-sqlserver, verified 2026-12-23 by a read-only query
    # (this warehouse's own usage rows). WorkspaceClient.get_workspace_id() returns 7474646471015793, which has
    # no billing rows, so it is not used.
    workspace_id: str = "7474653045314606"
    lakebase_cu_hour_usd: float = 0.092  # estimate fallback only [U]; billing rows win when present
    dbu_usd: float = 0.70  # estimate fallback for non-Lakebase DBUs [U]
    databricks_filters: list[str] = []  # extra SQL predicates on system.billing.usage (OR-ed with tags)
    aws_resources: list[AwsResource] = []
    use_cost_explorer: bool = True


class RunnerConfig(_Model):
    kind: Literal["ecs", "local"] = "ecs"
    harness_outputs: str | None = None  # default <state>/outputs/harness.json
    task_start_timeout_s: int = 600


class CloudflareConfig(_Model):
    """Cloudflare Free-plan preflight: ``<script> plan --json`` runs before the run takes RUN_IN_PROGRESS and again
    at the end (recorded, not fatal). At the start, a report with ``ok: false`` or a timeout refuses the run. A
    missing script, one without ``plan`` support, or other unusable output is a WARNING and a caveat, and the run
    goes ahead. ``--skip-cloudflare-check`` skips it. Install the tool with ``scripts/cloudflare/install-tools.sh``.
    In a group run the lead member's settings apply."""

    script: str | None = None  # default <state>/tools/cloudflare/status.sh
    timeout_s: int = Field(default=60, gt=0)


class HookCommand(_Model):
    """A command the harness runs at a fixed point of the run.

    ``control: [args]`` runs this architecture's control.sh with those args. ``exec: [argv]`` runs any program
    (argv[0] relative to the arch's state dir unless absolute). Both get the run env (SQLLB_ARCH, SQLLB_RUN_ID,
    SQLLB_STATE_DIR, SQLLB_VARIANT plus the variant's ``env``). A non-zero exit fails the run unless ``check`` is
    false. In YAML a plain list of strings is shorthand for ``{control: [...]}``.
    """

    control: list[str] | None = None
    exec_: list[str] | None = Field(default=None, alias="exec")
    timeout_s: int = 1800
    check: bool = True
    description: str = ""

    @model_validator(mode="after")
    def _one(self) -> HookCommand:
        if (self.control is None) == (self.exec_ is None):
            raise ValueError("hook needs exactly one of 'control' or 'exec'")
        if self.exec_ is not None and not self.exec_:
            raise ValueError("'exec' must not be empty")
        return self


HookSpec = HookCommand | list[str]


def as_hook(h: HookSpec) -> HookCommand:
    return h if isinstance(h, HookCommand) else HookCommand(control=list(h))


class VariantSpec(_Model):
    """One value of the architecture's tuned knob; the full profile suite runs once per variant.

    ``pollinginterval_s`` is applied by the harness itself (sp_cdc_change_job) and only for archs captured by the
    CDC capture job. ``env`` is exported to every control.sh / hook call during the variant. ``commands`` run after
    the arch is started and before the profiles; ``reset_commands`` run after the variant's results are written.
    """

    description: str = ""
    pollinginterval_s: int | None = None
    env: dict[str, str] = {}
    commands: list[HookSpec] = []
    reset_commands: list[HookSpec] = []

    @field_validator("env")
    @classmethod
    def _env_keys(cls, v: dict[str, str]) -> dict[str, str]:
        for k in v:
            if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", k):
                raise ValueError(f"variant env key {k!r} must be an UPPER_CASE shell identifier")
        return v

    @field_validator("pollinginterval_s")
    @classmethod
    def _pi(cls, v: int | None) -> int | None:
        if v is not None and not 0 <= v <= 86_400:
            raise ValueError("pollinginterval_s must be 0..86400")
        return v


class GroupConfig(_Model):
    """Architectures that share one capture and run together (G1 = D3, D4, X1 on CAPTURE-MSK).

    A group run measures every member at the same time against one workload (one probe agent per member).
    ``shared`` are registered components (``<state>/archs/<NAME>/control.sh``) that the group needs running:
    they are started before the members and are not stopped as "other architectures".
    """

    name: str
    members: list[str]
    shared: list[str] = []

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]{0,30}", v):
            raise ValueError(f"bad group name {v!r}")
        return v.upper()

    @field_validator("members")
    @classmethod
    def _members(cls, v: list[str]) -> list[str]:
        out = [m.lower() for m in v]
        if len(out) < 2 or len(set(out)) != len(out):
            raise ValueError("a group needs at least two distinct members")
        return out

    @field_validator("shared")
    @classmethod
    def _shared(cls, v: list[str]) -> list[str]:
        return [x.upper() for x in v]


class CloudWatchMetric(_Model):
    """A CloudWatch metric summarised per profile window (avg / max / min / samples) into summary.json.

    Dimension values may reference ``${NAME}`` from the variant env or the process env.
    """

    namespace: str
    name: str
    dimensions: dict[str, str] = {}
    stat: Literal["Average", "Maximum", "Minimum", "Sum", "SampleCount", "p50", "p95", "p99"] = "Average"
    period_s: int = 60
    label: str | None = None
    unit_note: str = ""

    @property
    def key(self) -> str:
        return self.label or self.name


class MetricsConfig(_Model):
    cloudwatch: list[CloudWatchMetric] = []


CaptureAgent = Literal["cdc_capture_job", "log_reader_agent", "change_tracking"]


class ArchConfig(_Model):
    arch: str
    capture: Literal["cdc", "ct"]
    # What reads the source log during this arch's run. Default: cdc -> the CDC capture job, ct -> Change
    # Tracking. X3 (AWS DMS) is captured by the replication Log Reader Agent inside its run window.
    capture_agent: CaptureAgent | None = None
    description: str = ""
    databricks_profile: str = "sqlserver-lakebase"
    aws_profile: str | None = "aws-sandbox-field-eng_databricks-sandbox-admin"
    region: str = "us-west-2"
    check_nlb_health: bool = False  # D2 reaches SQL Server through the NLB
    group: GroupConfig | None = None
    variants: dict[str, VariantSpec] | None = None  # ordered; default per capture_agent (see resolved_variants)
    pre_run: list[HookSpec] = []  # before control.sh start (e.g. X3: [prepare])
    post_run: list[HookSpec] = []  # after control.sh stop, also on failure (e.g. X3: capture-restore check)
    metrics: MetricsConfig = MetricsConfig()
    caveats: list[str] = []
    source: SourceConfig = SourceConfig()
    target: TargetConfig
    control: ControlConfig = ControlConfig()
    probe: ProbeConfig = ProbeConfig()
    warmup: WarmupConfig = WarmupConfig()
    pre_profile_warmup: PreProfileWarmupConfig = PreProfileWarmupConfig()
    run_estimate: RunEstimateConfig = RunEstimateConfig()
    workload: WorkloadConfig = WorkloadConfig()
    profiles: ProfilesConfig = ProfilesConfig()
    reconcile: ReconcileConfig = ReconcileConfig()
    cost: CostConfig = CostConfig()
    runner: RunnerConfig = RunnerConfig()
    cloudflare: CloudflareConfig = CloudflareConfig()

    @field_validator("arch")
    @classmethod
    def _arch(cls, v: str) -> str:
        v = v.lower()
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,30}", v):
            raise ValueError(f"bad arch id {v!r}")
        return v

    @field_validator("variants")
    @classmethod
    def _variant_names(cls, v: dict[str, VariantSpec] | None) -> dict[str, VariantSpec] | None:
        if v is not None:
            if not v:
                raise ValueError("variants must not be empty (omit it for the default)")
            for name in v:
                if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}", name):
                    raise ValueError(f"variant name {name!r} must be lowercase [a-z0-9-] (it becomes a dir suffix)")
        return v

    @model_validator(mode="after")
    def _consistency(self) -> ArchConfig:
        agent = self.effective_capture_agent
        if self.capture == "ct" and agent != "change_tracking":
            raise ValueError("capture: ct requires capture_agent: change_tracking")
        if self.capture == "cdc" and agent == "change_tracking":
            raise ValueError("capture: cdc cannot use capture_agent: change_tracking")
        if self.variants and agent != "cdc_capture_job":
            bad = [n for n, s in self.variants.items() if s.pollinginterval_s is not None]
            if bad:
                raise ValueError(f"pollinginterval_s only applies to the CDC capture job (variants {bad})")
        if self.group is not None and self.arch not in self.group.members:
            raise ValueError(f"group {self.group.name} members {self.group.members} do not include {self.arch}")
        return self

    @property
    def effective_capture_agent(self) -> CaptureAgent:
        if self.capture_agent is not None:
            return self.capture_agent
        return "cdc_capture_job" if self.capture == "cdc" else "change_tracking"

    def resolved_variants(self) -> dict[str, VariantSpec]:
        """Ordered variants. Default: CDC capture job -> pi5 then pi1 (contract §4); otherwise one 'default'."""
        if self.variants:
            return dict(self.variants)
        if self.effective_capture_agent == "cdc_capture_job":
            return {
                "pi5": VariantSpec(pollinginterval_s=5, description="CDC capture job pollinginterval 5 s"),
                "pi1": VariantSpec(pollinginterval_s=1, description="CDC capture job pollinginterval 1 s"),
            }
        return {"default": VariantSpec()}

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

    def cloudflare_script(self, state: Path | None = None) -> Path:
        if self.cloudflare.script:
            return Path(os.path.expanduser(self.cloudflare.script))
        return (state or state_dir()) / "tools" / "cloudflare" / "status.sh"


def default_config_path(arch: str, state: Path | None = None) -> Path:
    return (state or state_dir()) / "archs" / arch.upper() / "harness.yaml"


def load_config(path: str | Path) -> ArchConfig:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top level must be a mapping")
    return ArchConfig.model_validate(data)


def validate_group(cfgs: list[ArchConfig], allow_partial: bool = False) -> GroupConfig | None:
    """Configs for one run: a single non-group arch, or the members of one group (all of them unless partial)."""
    if not cfgs:
        raise ValueError("no arch config given")
    archs = [c.arch for c in cfgs]
    if len(set(archs)) != len(archs):
        raise ValueError(f"duplicate arch configs: {archs}")
    groups = {c.group.model_dump_json() if c.group else None for c in cfgs}
    if len(groups) != 1:
        raise ValueError("all configs of a group run must declare the same group (name, members, shared)")
    g = cfgs[0].group
    if g is None:
        if len(cfgs) > 1:
            raise ValueError("several configs were given but they do not declare a group")
        return None
    if not allow_partial and sorted(archs) != sorted(g.members):
        raise ValueError(f"group {g.name} needs all members {g.members}; got {archs} (use --partial-group to debug)")
    for attr in ("capture", "effective_capture_agent"):
        if len({getattr(c, attr) for c in cfgs}) != 1:
            raise ValueError(f"group members must share {attr}")
    names = [list(c.resolved_variants()) for c in cfgs]
    if any(n != names[0] for n in names):
        raise ValueError(f"group members must declare the same variants in the same order: {names}")
    pis = [[v.pollinginterval_s for v in c.resolved_variants().values()] for c in cfgs]
    if any(p != pis[0] for p in pis):
        raise ValueError("group members must use the same pollinginterval per variant (one shared capture)")
    return g


def plan_profiles(requested: list[str], variant: str, all_variants: list[str]) -> tuple[list[str], str | None]:
    """Profiles for one variant run, enforcing contract §9: profile 7 (schema_change) runs only in the
    architecture's (group's) LAST variant, and as the last profile. Returns (profiles, skip_reason)."""
    if "schema_change" not in requested:
        return list(requested), None
    rest = [p for p in requested if p != "schema_change"]
    if variant == all_variants[-1]:
        return [*rest, "schema_change"], None
    return rest, f"schema_change runs only as the last profile of the last variant ({all_variants[-1]})"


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
