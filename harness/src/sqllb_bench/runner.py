"""Where the probe agent runs: an ECS Fargate task in the benchmark VPC (production) or a local thread (tests).

ECS design: the Mac calls ``ecs:RunTask`` on cluster ``sqllb-bench`` with the harness task definition in the
private subnets (no public IP; SQL Server via the Mesh route, Lakebase and S3 via NAT), overriding the container
command to ``sqllb-bench agent --session-uri s3://<results bucket>/sessions/<ARCH>/<run_id>/``. Everything else
(spec, control, status, results, CSVs) flows through that S3 prefix, so the Mac never needs inbound access.
"""

from __future__ import annotations

import json
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .creds import Resolver


@dataclass
class HarnessOutputs:
    region: str
    cluster_name: str
    task_definition_family: str
    container_name: str
    subnet_ids: list[str]
    security_group_id: str
    results_bucket: str
    log_group: str
    ecr_repository_url: str = ""

    @classmethod
    def load(cls, path: Path) -> HarnessOutputs:
        raw = json.loads(path.read_text(encoding="utf-8"))
        flat = {k: (v["value"] if isinstance(v, dict) and "value" in v else v) for k, v in raw.items()}
        return cls(
            region=flat.get("region", "us-west-2"),
            cluster_name=flat["cluster_name"],
            task_definition_family=flat["task_definition_family"],
            container_name=flat["container_name"],
            subnet_ids=list(flat["subnet_ids"]),
            security_group_id=flat["security_group_id"],
            results_bucket=flat["results_bucket"],
            log_group=flat["log_group"],
            ecr_repository_url=flat.get("ecr_repository_url", ""),
        )


class ProbeRunner(ABC):
    @abstractmethod
    def start(self, session_uri: str) -> str: ...

    @abstractmethod
    def alive(self) -> bool: ...

    @abstractmethod
    def wait_exit(self, timeout_s: float) -> int | None: ...

    @abstractmethod
    def stop(self, reason: str = "sqllb-bench cleanup") -> None: ...

    def describe(self) -> dict[str, Any]:
        return {}


class LocalProbeRunner(ProbeRunner):
    """Runs the agent in-process on a thread (integration tests, dry runs on the Mac)."""

    def __init__(self, resolver: Resolver | None = None) -> None:
        self.resolver = resolver
        self._thread: threading.Thread | None = None
        self.rc: int | None = None
        self.agent: Any = None

    def start(self, session_uri: str) -> str:
        from .agent import ProbeAgent  # noqa: PLC0415
        from .session import AgentSpec, open_store  # noqa: PLC0415

        store = open_store(session_uri)
        spec = AgentSpec.model_validate(store.get_json("spec.json"))
        self.agent = ProbeAgent(store, spec, resolver=self.resolver)

        def _run() -> None:
            self.rc = self.agent.run()

        self._thread = threading.Thread(target=_run, name="local-probe-agent", daemon=True)
        self._thread.start()
        return "local-thread"

    def alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def wait_exit(self, timeout_s: float) -> int | None:
        if self._thread:
            self._thread.join(timeout_s)
        return self.rc

    def stop(self, reason: str = "sqllb-bench cleanup") -> None:
        if self.agent is not None and self.alive():
            # emulate the coordinator's stop flag
            self.agent.control = self.agent.control.model_copy(update={"stop": True})
            self.agent._stop_writer.set()
            self.wait_exit(30)


class EcsProbeRunner(ProbeRunner):
    def __init__(
        self,
        outputs: HarnessOutputs,
        *,
        aws_profile: str | None,
        arch: str,
        run_id: str,
        cpu: str | None = None,
        memory: str | None = None,
    ) -> None:
        import boto3  # noqa: PLC0415

        self.o = outputs
        self.arch = arch
        self.run_id = run_id
        sess = boto3.Session(profile_name=aws_profile, region_name=outputs.region)
        self.ecs = sess.client("ecs")
        self.logs = sess.client("logs")
        self.task_arn: str | None = None
        self.cpu, self.memory = cpu, memory

    def _run_task(self, command: list[str]) -> str:
        overrides: Any = {"containerOverrides": [{"name": self.o.container_name, "command": command}]}
        resp = self.ecs.run_task(
            cluster=self.o.cluster_name,
            taskDefinition=self.o.task_definition_family,
            launchType="FARGATE",
            count=1,
            networkConfiguration={
                "awsvpcConfiguration": {
                    "subnets": self.o.subnet_ids,
                    "securityGroups": [self.o.security_group_id],
                    "assignPublicIp": "DISABLED",
                }
            },
            overrides=overrides,
            startedBy=f"sqllb-{self.arch}"[:36],
            tags=[
                {"key": "project", "value": "sqllb-bench"},
                {"key": "architecture", "value": "harness"},
                {"key": "bench_arch", "value": self.arch},
                {"key": "run_id", "value": self.run_id[:250]},
                {"key": "owner", "value": "alex.feng@databricks.com"},
                {"key": "Owner", "value": "alex.feng@databricks.com"},  # Cloud Custodian checks the capitalised key
                {"key": "managed_by", "value": "script"},
            ],
            enableExecuteCommand=False,
        )
        if resp.get("failures"):
            raise RuntimeError(f"ecs run_task failed: {resp['failures']}")
        arn = str(resp["tasks"][0]["taskArn"])
        self.task_arn = arn
        return arn

    def start(self, session_uri: str) -> str:
        return self._run_task(["agent", "--session-uri", session_uri, "--region", self.o.region])

    def _task(self) -> dict[str, Any]:
        if not self.task_arn:
            return {}
        r = self.ecs.describe_tasks(cluster=self.o.cluster_name, tasks=[self.task_arn])
        return dict(r["tasks"][0]) if r.get("tasks") else {}

    def describe(self) -> dict[str, Any]:
        t = self._task()
        ctr = (t.get("containers") or [{}])[0]
        return {
            "task_arn": self.task_arn,
            "last_status": t.get("lastStatus"),
            "stopped_reason": t.get("stoppedReason"),
            "exit_code": ctr.get("exitCode"),
            "container_reason": ctr.get("reason"),
            "log_group": self.o.log_group,
            "log_stream": self.log_stream(),
        }

    def log_stream(self) -> str | None:
        if not self.task_arn:
            return None
        return f"probe/{self.o.container_name}/{self.task_arn.rsplit('/', 1)[-1]}"

    def alive(self) -> bool:
        return self._task().get("lastStatus") not in (None, "STOPPED", "DEPROVISIONING", "STOPPING")

    def wait_running(self, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self._task().get("lastStatus")
            if st == "RUNNING":
                return
            if st in ("STOPPED", "DEPROVISIONING", "STOPPING"):
                raise RuntimeError(f"probe task stopped before RUNNING: {self.describe()}")
            time.sleep(5)
        raise TimeoutError(f"probe task not RUNNING after {timeout_s:.0f}s: {self.describe()}")

    def wait_exit(self, timeout_s: float) -> int | None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            t = self._task()
            if t.get("lastStatus") == "STOPPED":
                code = (t.get("containers") or [{}])[0].get("exitCode")
                return int(code) if code is not None else None
            time.sleep(5)
        return None

    def stop(self, reason: str = "sqllb-bench cleanup") -> None:
        if self.task_arn and self.alive():
            self.ecs.stop_task(cluster=self.o.cluster_name, task=self.task_arn, reason=reason[:255])

    def tail_logs(self, limit: int = 200) -> list[str]:
        stream = self.log_stream()
        if not stream:
            return []
        try:
            r = self.logs.get_log_events(
                logGroupName=self.o.log_group, logStreamName=stream, limit=limit, startFromHead=False
            )
        except Exception as exc:
            return [f"(logs unavailable: {type(exc).__name__})"]
        return [e["message"] for e in r.get("events", [])]

    def run_oneoff(self, command: list[str], timeout_s: float = 900) -> dict[str, Any]:
        """Run a short command (e.g. ``smoke``) as its own task and wait for it to finish."""
        self._run_task(command)
        code = self.wait_exit(timeout_s)
        time.sleep(5)  # let the log driver flush
        return {**self.describe(), "exit_code": code, "logs": self.tail_logs()}
