"""Credential references.

A ``CredentialRef`` names where a value lives, never the value itself, so configs, session specs and
results can be committed or uploaded safely. Resolution order: literal ``value`` (non-secret things such as
user names) -> process environment / the main checkout's ``.env`` (Mac side) -> AWS Secrets Manager (ECS
side). Resolved secrets are never logged; ``Secret.__repr__`` redacts them.
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, model_validator

MAIN_CHECKOUT = Path("/Users/alex.feng/Documents/db-projects/sqlserver-onprem-lakebase-benchmark")
DEFAULT_ENV_FILE = MAIN_CHECKOUT / ".env"
DEFAULT_REGION = "us-west-2"


class CredentialError(RuntimeError):
    pass


class CredentialRef(BaseModel):
    """Where to find a value. At least one of value/env/secret must be set."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    value: str | None = None
    env: str | None = None
    secret: str | None = None
    key: str | None = None

    @model_validator(mode="after")
    def _one_source(self) -> CredentialRef:
        if self.value is None and self.env is None and self.secret is None:
            raise ValueError("credential ref needs one of: value, env, secret")
        return self

    def describe(self) -> str:
        parts = []
        if self.value is not None:
            parts.append("literal")
        if self.env:
            parts.append(f"env:{self.env}")
        if self.secret:
            parts.append(f"secretsmanager:{self.secret}" + (f"#{self.key}" if self.key else ""))
        return " | ".join(parts)


@dataclass(frozen=True)
class Secret:
    """A resolved secret. ``str()``/``repr()`` never reveal it; use ``.reveal()`` at the driver boundary."""

    _value: str

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "Secret(***)"

    __str__ = __repr__


def parse_dotenv(path: Path) -> dict[str, str]:
    """Minimal .env parser: KEY=VALUE lines, optional quotes, ``#`` comments. Later keys win (append-only)."""
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        out[k] = v
    return out


def append_dotenv(path: Path, values: dict[str, str], comment: str | None = None) -> None:
    """Append KEY=VALUE lines (the only write the main checkout allows). Never echoes values."""
    for k, v in values.items():
        if not k.replace("_", "").isalnum():
            raise ValueError(f"bad env key {k!r}")
        if "\n" in v or "\r" in v:
            raise ValueError(f"multi-line value for {k}")
    path.parent.mkdir(parents=True, exist_ok=True)
    existed = path.exists()
    with path.open("a", encoding="utf-8") as fh:
        if existed and path.stat().st_size > 0:
            fh.write("\n")
        if comment:
            fh.write(f"# {comment}\n")
        for k, v in values.items():
            fh.write(f"{k}={v}\n")
    if not existed:
        path.chmod(0o600)


class Resolver:
    """Resolves CredentialRefs. Caches Secrets Manager reads for the life of the process."""

    def __init__(
        self,
        env_file: Path | None = DEFAULT_ENV_FILE,
        region: str | None = None,
        aws_profile: str | None = None,
        use_secrets_manager: bool = True,
    ) -> None:
        self.env_file = env_file
        self.region = region or os.environ.get("AWS_REGION") or DEFAULT_REGION
        self.aws_profile = aws_profile
        self.use_secrets_manager = use_secrets_manager
        self._dotenv: dict[str, str] | None = None
        self._sm_cache: dict[str, Any] = {}
        self._lock = threading.Lock()

    def _env_lookup(self, name: str) -> str | None:
        if name in os.environ and os.environ[name] != "":
            return os.environ[name]
        if self.env_file is not None:
            if self._dotenv is None:
                self._dotenv = parse_dotenv(self.env_file)
            v = self._dotenv.get(name)
            if v:
                return v
        return None

    def _sm_lookup(self, secret_id: str) -> Any:
        with self._lock:
            if secret_id in self._sm_cache:
                return self._sm_cache[secret_id]
            import boto3  # noqa: PLC0415 - optional at import time

            session = boto3.Session(profile_name=self.aws_profile, region_name=self.region)
            sm = session.client("secretsmanager")
            raw = sm.get_secret_value(SecretId=secret_id)["SecretString"]
            try:
                val: Any = json.loads(raw)
            except json.JSONDecodeError:
                val = raw
            self._sm_cache[secret_id] = val
            return val

    def resolve_str(self, ref: CredentialRef) -> str:
        if ref.value is not None:
            return ref.value
        if ref.env:
            v = self._env_lookup(ref.env)
            if v is not None:
                return v
        if ref.secret and self.use_secrets_manager:
            try:
                val = self._sm_lookup(ref.secret)
            except Exception as exc:  # botocore errors vary; never include values
                raise CredentialError(f"cannot read {ref.describe()}: {type(exc).__name__}") from None
            if isinstance(val, dict):
                if not ref.key:
                    raise CredentialError(f"{ref.describe()} is JSON; set 'key'")
                if ref.key not in val:
                    raise CredentialError(f"{ref.describe()} has no key {ref.key!r}")
                return str(val[ref.key])
            return str(val)
        raise CredentialError(f"unresolved credential ({ref.describe()})")

    def resolve(self, ref: CredentialRef) -> Secret:
        return Secret(self.resolve_str(ref))
