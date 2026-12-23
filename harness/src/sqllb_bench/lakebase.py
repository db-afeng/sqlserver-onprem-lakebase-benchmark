"""Lakebase (autoscaling, ``w.postgres``) manager for the benchmark targets.

One project per architecture, ``sqllb-<id>[-<suffix>]``: autoscale 2-16 CU, scale-to-zero on, suspend timeout
5 min (enforced on the production/primary endpoint and read back, since the production branch defaults to a
24 h suspend). The bench schema and tables are created with the caller's OAuth identity. The apply engine gets
a native password role and the probe/reconcile reader a read-only one. Passwords are sent over TLS: Lakebase's
control plane only accepts plaintext in role DDL (plain Postgres can take a client-side SCRAM verifier). Both
passwords go to AWS Secrets Manager ``sqllb-bench/lakebase/<id>`` and the main checkout's .env; nothing is printed.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import hmac
import io
import itertools
import json
import os
import re
import secrets
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .clock import fmt_utc, parse_utc, utcnow
from .creds import DEFAULT_ENV_FILE, Secret, append_dotenv
from .db import PgParams, pg_connect
from .schema import pg_target_ddl
from .sqlident import check_ident

TAG_PROJECT = "sqllb-bench"
APPLY_ROLE = "bench_apply"
PROBE_ROLE = "bench_probe"


def project_id_for(arch: str, suffix: str | None = None) -> str:
    pid = f"sqllb-{arch.lower()}" + (f"-{suffix.lower()}" if suffix else "")
    if not re.fullmatch(r"[a-z][a-z0-9-]{1,61}[a-z0-9]", pid):
        raise ValueError(f"invalid Lakebase project id {pid!r}")
    return pid


def scram_sha256_verifier(password: str, iterations: int = 4096, salt: bytes | None = None) -> str:
    """Postgres SCRAM-SHA-256 verifier (RFC 5802/7677), the format ``CREATE ROLE ... PASSWORD`` accepts."""
    salt = salt or os.urandom(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    b64 = base64.b64encode
    return f"SCRAM-SHA-256${iterations}:{b64(salt).decode()}${b64(stored_key).decode()}:{b64(server_key).decode()}"


def new_password() -> str:
    return secrets.token_urlsafe(32)


_VERIFIER = re.compile(r"SCRAM-SHA-256\$[0-9]+:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+")
_URLSAFE = re.compile(r"[A-Za-z0-9_-]{16,128}")


def _password_literal(secret: str) -> str:
    """Single-quoted literal for a SCRAM verifier or a url-safe generated password (nothing else accepted, so
    no quoting/escaping is ever needed)."""
    if not (_VERIFIER.fullmatch(secret) or _URLSAFE.fullmatch(secret)):
        raise ValueError("password must be a SCRAM-SHA-256 verifier or a url-safe generated password")
    return f"'{secret}'"


def role_setup_sql(
    schema: str,
    apply_role: str,
    probe_role: str,
    apply_secret: str,
    probe_secret: str,
    apply_exists: bool,
    probe_exists: bool,
) -> list[str]:
    """DDL for the two login roles plus grants.

    ``*_secret`` is a SCRAM verifier (plain Postgres: the plaintext never reaches the server) or the generated
    url-safe password (Lakebase: its control plane intercepts role DDL and only accepts plaintext; the session is
    TLS, sslmode=require). Identifiers are validated.
    """
    s, a, p = check_ident(schema), check_ident(apply_role), check_ident(probe_role)
    a_pw, p_pw = _password_literal(apply_secret), _password_literal(probe_secret)
    return [
        f'{"ALTER" if apply_exists else "CREATE"} ROLE "{a}" WITH LOGIN PASSWORD {a_pw}',
        f'{"ALTER" if probe_exists else "CREATE"} ROLE "{p}" WITH LOGIN PASSWORD {p_pw}',
        f'GRANT USAGE, CREATE ON SCHEMA "{s}" TO "{a}"',
        f'GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON ALL TABLES IN SCHEMA "{s}" TO "{a}"',
        f'GRANT USAGE ON SCHEMA "{s}" TO "{p}"',
        f'GRANT SELECT ON ALL TABLES IN SCHEMA "{s}" TO "{p}"',
        f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{s}" GRANT SELECT ON TABLES TO "{p}"',
    ]


def ownership_sql(schema: str, apply_role: str, tables: list[str]) -> list[str]:
    """Make the apply role own the schema and tables (lets engines with schema evolution ALTER them)."""
    s, a = check_ident(schema), check_ident(apply_role)
    out = [f'GRANT "{a}" TO CURRENT_USER', f'ALTER SCHEMA "{s}" OWNER TO "{a}"']
    out += [f'ALTER TABLE "{s}"."{check_ident(t)}" OWNER TO "{a}"' for t in tables]
    out.append(f'ALTER DEFAULT PRIVILEGES FOR ROLE "{a}" IN SCHEMA "{s}" GRANT SELECT ON TABLES TO "{PROBE_ROLE}"')
    return out


@dataclass
class EnforceResult:
    endpoint: str
    min_cu: float | None
    max_cu: float | None
    suspend_timeout_s: float | None
    no_suspension: bool | None
    ok: bool
    detail: str


def _wait(op: Any, timeout_s: float) -> Any:
    """Block on a Lakebase long-running operation (SDK operations take LroOptions, not a timeout kwarg)."""
    from datetime import timedelta  # noqa: PLC0415

    from databricks.sdk.common import lro  # noqa: PLC0415

    return op.wait(lro.LroOptions(timeout=timedelta(seconds=timeout_s)))


def _mask(paths: list[str]) -> Any:
    from databricks.sdk.common.types.fieldmask import FieldMask  # noqa: PLC0415

    return FieldMask(paths)  # type: ignore[no-untyped-call]


def _duration_s(v: Any) -> float | None:
    if v is None:
        return None
    if isinstance(v, int | float):
        return float(v)
    if isinstance(v, str):
        m = re.fullmatch(r"([0-9.]+)s", v.strip())
        return float(m.group(1)) if m else None
    if hasattr(v, "seconds"):
        return float(v.seconds) + float(getattr(v, "nanos", 0)) / 1e9
    return None


class LakebaseManager:
    def __init__(self, profile: str = "sqlserver-lakebase", client: Any = None) -> None:
        if client is None:
            from databricks.sdk import WorkspaceClient  # noqa: PLC0415

            client = WorkspaceClient(profile=profile)
        self.w = client
        self.profile = profile

    # -- raw API (keeps unknown fields such as any CU reading) ----------------------------------------
    def raw(self, name: str) -> dict[str, Any]:
        res = self.w.api_client.do("GET", f"/api/2.0/postgres/{name}")
        return res if isinstance(res, dict) else {}

    def endpoint_host(self, endpoint_name: str) -> str:
        host = (self.raw(endpoint_name).get("status") or {}).get("hosts", {}).get("host")
        if not host:
            raise RuntimeError(f"{endpoint_name}: no host in endpoint status")
        return str(host)

    def endpoint_state(self, endpoint_name: str) -> dict[str, Any]:
        st = self.raw(endpoint_name).get("status") or {}
        return st if isinstance(st, dict) else {}

    # -- lifecycle ----------------------------------------------------------------------------------
    def create_project(
        self,
        project_id: str,
        arch: str,
        *,
        min_cu: float = 2,
        max_cu: float = 16,
        suspend_s: int = 300,
        pg_version: int = 17,
        timeout_s: float = 1800,
    ) -> dict[str, Any]:

        from databricks.sdk.service import postgres as pg  # noqa: PLC0415
        from google.protobuf.duration_pb2 import Duration  # noqa: PLC0415

        if max_cu - min_cu > 16:
            raise ValueError("Lakebase autoscaling requires max - min <= 16 CU")
        dur = Duration(seconds=suspend_s)
        project = pg.Project(
            spec=pg.ProjectSpec(
                display_name=project_id,
                pg_version=pg_version,
                enable_pg_native_login=True,
                default_endpoint_settings=pg.ProjectDefaultEndpointSettings(
                    autoscaling_limit_min_cu=min_cu,
                    autoscaling_limit_max_cu=max_cu,
                    suspend_timeout_duration=dur,
                ),
                custom_tags=[
                    pg.ProjectCustomTag(key="project", value=TAG_PROJECT),
                    pg.ProjectCustomTag(key="architecture", value=arch.lower()),
                ],
            ),
            initial_endpoint_spec=pg.InitialEndpointSpec(
                autoscaling_limit_min_cu=min_cu,
                autoscaling_limit_max_cu=max_cu,
                suspend_timeout_duration=dur,
            ),
        )
        op = self.w.postgres.create_project(project=project, project_id=project_id)
        _wait(op, timeout_s)
        return self.raw(f"projects/{project_id}")

    def ensure_native_login(self, project_id: str) -> bool:

        from databricks.sdk.service import postgres as pg  # noqa: PLC0415

        cur = (self.raw(f"projects/{project_id}").get("status") or {}).get("enable_pg_native_login")
        if cur is True:
            return True
        op = self.w.postgres.update_project(
            name=f"projects/{project_id}",
            project=pg.Project(spec=pg.ProjectSpec(enable_pg_native_login=True)),
            update_mask=_mask(["spec.enable_pg_native_login"]),
        )
        _wait(op, 600)
        return bool((self.raw(f"projects/{project_id}").get("status") or {}).get("enable_pg_native_login"))

    def enforce_endpoint(
        self,
        endpoint_name: str,
        *,
        min_cu: float = 2,
        max_cu: float = 16,
        suspend_s: int = 300,
        timeout_s: float = 900,
    ) -> EnforceResult:

        from databricks.sdk.service import postgres as pg  # noqa: PLC0415
        from google.protobuf.duration_pb2 import Duration  # noqa: PLC0415

        ep = pg.Endpoint(
            spec=pg.EndpointSpec(
                endpoint_type=pg.EndpointType.ENDPOINT_TYPE_READ_WRITE,
                autoscaling_limit_min_cu=min_cu,
                autoscaling_limit_max_cu=max_cu,
                suspend_timeout_duration=Duration(seconds=suspend_s),
            )
        )
        # Scale-to-zero is a oneof: setting suspend_timeout_duration turns suspension on (no_suspension may only
        # be sent as true). Prefer the specific field path; fall back to the oneof name if it is refused.
        base = ["spec.autoscaling_limit_min_cu", "spec.autoscaling_limit_max_cu"]
        last_exc: Exception | None = None
        for susp_path in ("spec.suspend_timeout_duration", "spec.suspension"):
            try:
                op = self.w.postgres.update_endpoint(
                    name=endpoint_name, endpoint=ep, update_mask=_mask([*base, susp_path])
                )
                _wait(op, timeout_s)
                last_exc = None
                break
            except Exception as exc:
                if "mask" not in str(exc).lower() and "path" not in str(exc).lower():
                    raise
                last_exc = exc
        if last_exc is not None:
            raise last_exc
        return self.check_endpoint(endpoint_name, min_cu=min_cu, max_cu=max_cu, suspend_s=suspend_s)

    def check_endpoint(
        self, endpoint_name: str, *, min_cu: float = 2, max_cu: float = 16, suspend_s: int = 300
    ) -> EnforceResult:
        raw = self.raw(endpoint_name)
        st = raw.get("status") or {}
        spec = raw.get("spec") or {}
        got_min = st.get("autoscaling_limit_min_cu", spec.get("autoscaling_limit_min_cu"))
        got_max = st.get("autoscaling_limit_max_cu", spec.get("autoscaling_limit_max_cu"))
        got_susp = _duration_s(st.get("suspend_timeout_duration", spec.get("suspend_timeout_duration")))
        no_susp = st.get("no_suspension", spec.get("no_suspension"))
        problems = []
        if got_min is None or float(got_min) != float(min_cu):
            problems.append(f"min_cu={got_min}")
        if got_max is None or float(got_max) != float(max_cu):
            problems.append(f"max_cu={got_max}")
        if got_susp is None or abs(got_susp - suspend_s) > 0.5:
            problems.append(f"suspend_timeout={got_susp}")
        if no_susp is True:
            problems.append("no_suspension=true")
        return EnforceResult(
            endpoint_name,
            got_min,
            got_max,
            got_susp,
            no_susp,
            not problems,
            "ok" if not problems else "mismatch: " + ", ".join(problems),
        )

    def delete_project(self, project_id: str, *, purge: bool = False, timeout_s: float = 1800) -> None:
        """Delete (soft by default; ``purge`` frees the id now). Retries while another operation is pending."""
        deadline = time.monotonic() + timeout_s
        while True:
            try:
                op = self.w.postgres.delete_project(name=f"projects/{project_id}", purge=purge or None)
                break
            except Exception as exc:
                if "operation" not in str(exc).lower() or "pending" not in str(exc).lower():
                    raise
                if time.monotonic() > deadline:
                    raise
                time.sleep(10)
        _wait(op, max(60.0, deadline - time.monotonic()))

    def project_exists(self, project_id: str) -> bool:
        from databricks.sdk.errors import NotFound  # noqa: PLC0415

        try:
            self.w.postgres.get_project(name=f"projects/{project_id}")
            return True
        except NotFound:
            return False

    # -- SQL as the caller (OAuth) -----------------------------------------------------------------
    def owner_params(self, endpoint_name: str, database: str = "databricks_postgres") -> PgParams:
        token = self.w.postgres.generate_database_credential(endpoint=endpoint_name).token
        user = self.w.current_user.me().user_name
        return PgParams(
            host=self.endpoint_host(endpoint_name),
            port=5432,
            dbname=database,
            user=user,
            password=Secret(token),
            application_name="sqllb-bench-manager",
        )

    def setup_target(
        self,
        project_id: str,
        arch: str,
        *,
        branch: str = "production",
        endpoint: str = "primary",
        database: str = "databricks_postgres",
        schema: str = "bench",
        secret_name: str | None = None,
        env_file: Path | None = DEFAULT_ENV_FILE,
        aws_profile: str | None = None,
        region: str = "us-west-2",
        log: Callable[[str], None] = lambda _m: None,
    ) -> dict[str, Any]:
        """Create bench schema/tables and the two roles; store credentials. Returns non-secret metadata."""
        ep_name = f"projects/{project_id}/branches/{branch}/endpoints/{endpoint}"
        params = self.owner_params(ep_name, database)
        apply_pw, probe_pw = new_password(), new_password()
        conn = pg_connect(params)
        ownership = "apply-role-owns-schema"
        try:
            with conn.cursor() as cur:
                for stmt in pg_target_ddl(schema):
                    cur.execute(stmt)
                cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", ([APPLY_ROLE, PROBE_ROLE],))
                existing = {r[0] for r in cur.fetchall()}
                # Lakebase only accepts plaintext in role DDL (verifiers are rejected by its control plane).
                for stmt in role_setup_sql(
                    schema, APPLY_ROLE, PROBE_ROLE, apply_pw, probe_pw, APPLY_ROLE in existing, PROBE_ROLE in existing
                ):
                    cur.execute(stmt)
                try:
                    with conn.transaction():
                        for stmt in ownership_sql(schema, APPLY_ROLE, ["probe", "orders"]):
                            cur.execute(stmt)
                except Exception as exc:
                    ownership = f"owner-retained (apply role has DML+CREATE grants): {type(exc).__name__}"
                    log(f"ownership transfer skipped: {type(exc).__name__}: {exc}")
        finally:
            conn.close()
        host = params.host
        meta = {
            "project": project_id,
            "branch": branch,
            "endpoint": endpoint,
            "endpoint_name": ep_name,
            "host": host,
            "port": 5432,
            "database": database,
            "schema": schema,
            "username": APPLY_ROLE,
            "probe_username": PROBE_ROLE,
            "ownership": ownership,
        }
        secret_name = secret_name or f"sqllb-bench/lakebase/{arch.lower()}"
        store_secret(
            secret_name,
            {**meta, "password": apply_pw, "probe_password": probe_pw},
            arch=arch,
            aws_profile=aws_profile,
            region=region,
        )
        if env_file is not None:
            key = re.sub(r"[^A-Z0-9]", "_", arch.upper())
            append_dotenv(
                env_file,
                {
                    f"LAKEBASE_{key}_HOST": host,
                    f"LAKEBASE_{key}_APPLY_USER": APPLY_ROLE,
                    f"LAKEBASE_{key}_APPLY_PASSWORD": apply_pw,
                    f"LAKEBASE_{key}_PROBE_USER": PROBE_ROLE,
                    f"LAKEBASE_{key}_PROBE_PASSWORD": probe_pw,
                },
                comment=f"Lakebase {project_id} roles (sqllb-bench lakebase setup, {fmt_utc(utcnow())})",
            )
        meta["secret_name"] = secret_name
        return meta


def store_secret(name: str, value: dict[str, Any], *, arch: str, aws_profile: str | None, region: str) -> None:
    import boto3  # noqa: PLC0415

    sm = boto3.Session(profile_name=aws_profile, region_name=region).client("secretsmanager")
    body = json.dumps(value)
    tags: Any = [
        {"Key": "project", "Value": TAG_PROJECT},
        {"Key": "architecture", "Value": arch.lower()},
        {"Key": "owner", "Value": "alex.feng@databricks.com"},
        {"Key": "Owner", "Value": "alex.feng@databricks.com"},  # Cloud Custodian checks the capitalised key
        {"Key": "managed_by", "Value": "script"},
    ]
    try:
        sm.create_secret(
            Name=name,
            SecretString=body,
            Tags=tags,
            Description="Lakebase native roles for the sqllb-bench apply engine and probe",
        )
    except sm.exceptions.ResourceExistsException:
        sm.put_secret_value(SecretId=name, SecretString=body)


def delete_secret(name: str, *, aws_profile: str | None, region: str) -> None:
    import boto3  # noqa: PLC0415

    sm = boto3.Session(profile_name=aws_profile, region_name=region).client("secretsmanager")
    try:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    except sm.exceptions.ResourceNotFoundException:
        pass


# ------------------------------------------------------------------------------------ CU timeline ---

_CU_KEY = re.compile(r"(^|_)cu(_|$)", re.IGNORECASE)  # e.g. "current_cu", "cu_used"; not "current_state"

CU_COLUMNS = [
    "ts_utc",
    "current_state",
    "pending_state",
    "min_cu",
    "max_cu",
    "suspend_timeout_s",
    "last_active_time",
    "cu_fields",
    "error",
]


class CuTimeline:
    """Polls the endpoint every ``interval_s`` -> cu_timeline.csv.

    The API exposes compute state (ACTIVE / IDLE = suspended / INIT / DEGRADED) and the configured CU limits,
    but no documented instantaneous CU, so every status field whose name mentions 'cu' (other than the
    limits) is kept verbatim in ``cu_fields`` in case one appears. CU-hours come from system.billing.usage.
    """

    def __init__(self, manager: LakebaseManager, endpoint_name: str, interval_s: float = 5.0) -> None:
        self.manager = manager
        self.endpoint_name = endpoint_name
        self.interval_s = interval_s
        self._rows: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def sample(self) -> dict[str, Any]:
        row: dict[str, Any] = {"ts_utc": fmt_utc(utcnow())}
        try:
            st = self.manager.endpoint_state(self.endpoint_name)
            row.update(
                {
                    "current_state": st.get("current_state", ""),
                    "pending_state": st.get("pending_state", ""),
                    "min_cu": st.get("autoscaling_limit_min_cu", ""),
                    "max_cu": st.get("autoscaling_limit_max_cu", ""),
                    "suspend_timeout_s": _duration_s(st.get("suspend_timeout_duration")) or "",
                    "last_active_time": st.get("last_active_time", ""),
                    "cu_fields": json.dumps(
                        {k: v for k, v in st.items() if _CU_KEY.search(k) and not k.startswith("autoscaling_limit")}
                    ),
                    "error": "",
                }
            )
        except Exception as exc:
            row.update({"error": f"{type(exc).__name__}: {str(exc)[:200]}"})
        with self._lock:
            self._rows.append(row)
        return row

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.sample()
            self._stop.wait(self.interval_s)

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="cu-timeline", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=30)

    def rows(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._rows)

    def latest(self) -> dict[str, Any] | None:
        with self._lock:
            return self._rows[-1] if self._rows else None

    def to_csv(self) -> str:
        return cu_timeline_csv(self.rows())

    def window(self, start_utc: str, end_utc: str) -> dict[str, Any]:
        return window_stats(self.rows(), start_utc, end_utc)


def cu_timeline_csv(rows: list[dict[str, Any]]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=CU_COLUMNS, lineterminator="\n", extrasaction="ignore")
    w.writeheader()
    for r in rows:
        w.writerow({k: r.get(k, "") for k in CU_COLUMNS})
    return buf.getvalue()


def window_stats(rows: list[dict[str, Any]], start_utc: str, end_utc: str) -> dict[str, Any]:
    """States seen, configured CU min/max and how long compute was suspended (IDLE) within a window."""
    a, b = parse_utc(start_utc), parse_utc(end_utc)
    sel = [r for r in rows if r.get("ts_utc") and a <= parse_utc(r["ts_utc"]) <= b and not r.get("error")]
    states = sorted({str(r.get("current_state")) for r in sel if r.get("current_state")})
    mins = [float(r["min_cu"]) for r in sel if r.get("min_cu") not in ("", None)]
    maxs = [float(r["max_cu"]) for r in sel if r.get("max_cu") not in ("", None)]
    idle_s = 0.0
    for prev, cur in itertools.pairwise(sel):
        if prev.get("current_state") == "IDLE":
            idle_s += (parse_utc(cur["ts_utc"]) - parse_utc(prev["ts_utc"])).total_seconds()
    cu_obs = [r.get("cu_fields") for r in sel if r.get("cu_fields") not in ("", "{}", None)]
    return {
        "samples": len(sel),
        "states": states,
        "cu_min": min(mins) if mins else None,
        "cu_max": max(maxs) if maxs else None,
        "cu_basis": "configured autoscaling limits (API exposes no instantaneous CU)"
        if not cu_obs
        else "endpoint status CU fields (see cu_timeline.csv)",
        "suspended_s": round(idle_s, 1),
    }


def wait_for_state(
    get_state: Callable[[], str],
    want: set[str],
    timeout_s: float,
    poll_s: float = 5.0,
    on_sample: Callable[[str], None] | None = None,
) -> tuple[bool, float, str]:
    """Wait until the endpoint's current_state is in ``want``. Returns (reached, elapsed_s, last_state)."""
    t0 = time.monotonic()
    last = ""
    while True:
        try:
            last = get_state()
        except Exception as exc:
            last = f"error:{type(exc).__name__}"
        if on_sample:
            on_sample(last)
        el = time.monotonic() - t0
        if last in want:
            return True, el, last
        if el >= timeout_s:
            return False, el, last
        time.sleep(poll_s)
