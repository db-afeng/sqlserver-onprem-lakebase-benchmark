"""Probe session: the contract between the Mac-side run coordinator and the probe agent (ECS task or local).

A session is a prefix in S3 (``s3://bucket/sessions/<ARCH>/<run_id>/``) or a local directory:

  spec.json       written once by the coordinator: connection *references* (never secrets), probe settings
  control.json    rewritten by the coordinator: phase label, probing on/off, Lakebase connected, stop, commands
  status.json     heartbeat written by the agent every few seconds (state READY/RUNNING/DONE/FAILED, counters)
  results/<id>.json   one per executed command (cold-start samples, row-count watches)
  latencies.csv, rtt.csv, events.csv   flushed periodically and at the end by the agent
"""

from __future__ import annotations

import json
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Collection
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from .config import ProbeConfig
from .creds import CredentialRef


class SessionStore(ABC):
    uri: str

    @abstractmethod
    def put_text(self, name: str, text: str) -> None: ...

    @abstractmethod
    def get_text(self, name: str) -> str | None: ...

    def put_json(self, name: str, obj: Any) -> None:
        self.put_text(name, json.dumps(obj, indent=2, default=str, sort_keys=True))

    def get_json(self, name: str) -> Any:
        t = self.get_text(name)
        return None if t is None else json.loads(t)


class LocalStore(SessionStore):
    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.uri = f"file://{root}"

    def put_text(self, name: str, text: str) -> None:
        p = self.root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".{p.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(p)

    def get_text(self, name: str) -> str | None:
        p = self.root / name
        return p.read_text(encoding="utf-8") if p.exists() else None


class S3Store(SessionStore):
    def __init__(self, bucket: str, prefix: str, region: str | None = None, profile: str | None = None) -> None:
        import boto3  # noqa: PLC0415

        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/"
        self.uri = f"s3://{bucket}/{self.prefix}"
        self._s3 = boto3.Session(profile_name=profile, region_name=region).client("s3")

    def put_text(self, name: str, text: str) -> None:
        self._s3.put_object(
            Bucket=self.bucket,
            Key=self.prefix + name,
            Body=text.encode("utf-8"),
            ServerSideEncryption="AES256",
        )

    def get_text(self, name: str) -> str | None:
        try:
            obj = self._s3.get_object(Bucket=self.bucket, Key=self.prefix + name)
        except self._s3.exceptions.NoSuchKey:
            return None
        body: bytes = obj["Body"].read()
        return body.decode("utf-8")


def open_store(uri: str, region: str | None = None, profile: str | None = None) -> SessionStore:
    if uri.startswith("s3://"):
        rest = uri[len("s3://") :]
        bucket, _, prefix = rest.partition("/")
        return S3Store(bucket, prefix, region=region, profile=profile)
    if uri.startswith("file://"):
        return LocalStore(Path(uri[len("file://") :]))
    return LocalStore(Path(uri))


# ------------------------------------------------------------------------------------------ models ---


class _M(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceConn(_M):
    host: str
    port: int = 1433
    database: str
    user: CredentialRef
    password: CredentialRef
    db_schema: str = Field(default="dbo", alias="schema")
    probe_table: str = "probe"
    login_timeout_s: int = 30
    query_timeout_s: int = 120

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class TargetConn(_M):
    host: str
    port: int = 5432
    database: str
    user: CredentialRef
    password: CredentialRef
    db_schema: str = Field(default="bench", alias="schema")
    probe_table: str = "probe"
    orders_table: str = "orders"
    sslmode: str = "require"
    connect_timeout_s: int = 30

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class AgentSpec(_M):
    run_id: str
    arch: str
    harness_version: str = ""
    probe_id_base: int
    probe: ProbeConfig = ProbeConfig()
    source: SourceConn
    target: TargetConn
    region: str = "us-west-2"
    flush_interval_s: float = 30
    control_poll_s: float = 1.0
    heartbeat_s: float = 5
    max_runtime_s: float = 8 * 3600
    ready_timeout_s: float = 300


CommandAction = Literal["raw_coldstart", "e2e_coldstart", "watch_count", "expire_pending", "warmup", "noop"]


class Command(_M):
    id: str
    action: CommandAction
    args: dict[str, Any] = {}


class Control(_M):
    seq: int = 0
    phase: str = "init"
    probing: bool = False
    lakebase_connected: bool = True
    stop: bool = False
    commands: list[Command] = []


class SessionHandle:
    """Coordinator-side helper around a SessionStore."""

    def __init__(self, store: SessionStore) -> None:
        self.store = store
        self._control = Control()
        self._cmd_n = 0

    @property
    def control(self) -> Control:
        return self._control

    def write_spec(self, spec: AgentSpec) -> None:
        self.store.put_json("spec.json", spec.model_dump(mode="json", by_alias=True))
        self._push()

    def _push(self) -> None:
        self._control.seq += 1
        self.store.put_json("control.json", self._control.model_dump(mode="json"))

    def set(self, **changes: Any) -> None:
        data = self._control.model_dump()
        data.update(changes)
        self._control = Control.model_validate(data)
        self._push()

    def command(self, action: CommandAction, **args: Any) -> str:
        self._cmd_n += 1
        cid = f"c{self._cmd_n:04d}-{action}"
        cmds = [*self._control.commands, Command(id=cid, action=action, args=args)]
        self._control = self._control.model_copy(update={"commands": cmds})
        self._push()
        return cid

    def status(self) -> dict[str, Any] | None:
        s = self.store.get_json("status.json")
        return s if isinstance(s, dict) else None

    def result(self, cid: str) -> dict[str, Any] | None:
        r = self.store.get_json(f"results/{cid}.json")
        return r if isinstance(r, dict) else None

    def wait_result(self, cid: str, timeout_s: float, poll_s: float = 1.0, alive: Any = None) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            r = self.result(cid)
            if r is not None:
                return r
            if alive is not None and not alive():
                raise RuntimeError(f"probe agent exited while waiting for {cid}")
            time.sleep(poll_s)
        raise TimeoutError(f"no result for {cid} after {timeout_s:.0f}s")

    def wait_state(
        self, states: Collection[str], timeout_s: float, poll_s: float = 1.0, alive: Any = None
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        last: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            last = self.status()
            if last and last.get("state") in states:
                return last
            if last and last.get("state") == "FAILED":
                raise RuntimeError(f"probe agent failed: {last.get('error')}")
            if alive is not None and not alive():
                raise RuntimeError(f"probe agent exited (last status: {last})")
            time.sleep(poll_s)
        raise TimeoutError(f"probe agent did not reach {states} in {timeout_s:.0f}s (last status: {last})")
