#!/usr/bin/env python3
"""Arch D2 helper (stdlib only): SQL on the warehouse, the LFC pipeline spec, status.

Subcommands
  sql STATEMENT                     run on the warehouse, print {"columns", "rows"} JSON
  pipeline-spec --run-mode MODE     print the LFC integrated CDC pipeline spec
  pipeline-apply --run-mode MODE    create the pipeline, or update it in place
  pipeline-id                       print the LFC pipeline id (empty if none)
  run-mode                          print the configured run mode (default|speed)

MODE is "default" (scale-optimized, the Continuous default) or "speed"
(speed-optimized, Beta: pipelines.managedIngestion.continuous.runMode=SPEED).
Docs: https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/continuous-integrated-cdc

Names come from environment variables exported by archs/d2/lib.sh.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

RUN_MODE_KEY = "pipelines.managedIngestion.continuous.runMode"
RUN_MODES = {"default": None, "speed": "SPEED"}
TABLES = ("orders", "probe")


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        sys.exit(f"d2ctl: {name} is not set (source archs/d2/lib.sh)")
    return value


def dbx(*args: str, body: dict | None = None) -> dict | list | None:
    """Run the Databricks CLI with the workspace profile; return parsed JSON."""
    cmd = [
        "databricks",
        "--profile",
        env("DBX_PROFILE", "sqlserver-lakebase"),
        *args,
        "-o",
        "json",
    ]
    child_env = {k: v for k, v in os.environ.items() if k != "DATABRICKS_WORKSPACE_ID"}
    tmp = None
    try:
        if body is not None:
            fd, tmp = tempfile.mkstemp(prefix="d2ctl.", suffix=".json")
            with os.fdopen(fd, "w") as fh:
                json.dump(body, fh)
            cmd += ["--json", f"@{tmp}"]
        out = subprocess.run(
            cmd, check=True, capture_output=True, text=True, env=child_env
        ).stdout
    except subprocess.CalledProcessError as exc:
        sys.stderr.write(exc.stderr)
        raise SystemExit(f"d2ctl: command failed: {' '.join(args[:3])}") from exc
    finally:
        if tmp:
            os.unlink(tmp)
    return json.loads(out) if out.strip() else None


def sql(statement: str, timeout_s: int = 600) -> dict:
    """Execute one statement on the SQL warehouse and wait for the result."""
    body = {
        "warehouse_id": env("DBX_WAREHOUSE_ID"),
        "statement": statement,
        "wait_timeout": "50s",
        "on_wait_timeout": "CONTINUE",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    }
    resp = dbx("api", "post", "/api/2.0/sql/statements", body=body)
    deadline = time.time() + timeout_s
    while resp["status"]["state"] in ("PENDING", "RUNNING"):
        if time.time() > deadline:
            raise SystemExit(
                f"d2ctl: statement {resp['statement_id']} still running after {timeout_s}s"
            )
        time.sleep(1)
        resp = dbx("api", "get", f"/api/2.0/sql/statements/{resp['statement_id']}")
    state = resp["status"]["state"]
    if state != "SUCCEEDED":
        err = resp["status"].get("error", {})
        raise SystemExit(
            f"d2ctl: SQL {state}: {err.get('error_code', '')} {err.get('message', '')}"
        )
    cols = [
        c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])
    ]
    rows = resp.get("result", {}).get("data_array", []) or []
    return {"columns": cols, "rows": rows}


def pipeline_spec(run_mode: str) -> dict:
    catalog, schema = env("UC_CATALOG"), env("UC_SCHEMA")
    objects = [
        {
            "table": {
                "source_catalog": env("SRC_DB"),
                "source_schema": "dbo",
                "source_table": table,
                "destination_catalog": catalog,
                "destination_schema": schema,
                "destination_table": table,
                "table_configuration": {"scd_type": "SCD_TYPE_1"},
            }
        }
        for table in TABLES
    ]
    spec = {
        "name": env("LFC_PIPELINE_NAME"),
        "catalog": catalog,
        "schema": schema,
        "serverless": True,
        "continuous": True,
        "channel": "PREVIEW",
        "development": False,
        "tags": {"project": "sqllb-bench", "architecture": "d2"},
        "ingestion_definition": {
            "connection_name": env("UC_CONNECTION"),
            "connector_type": "CDC",
            "objects": objects,
            "data_staging_options": {
                "catalog_name": catalog,
                "schema_name": env("UC_STAGING_SCHEMA"),
            },
        },
    }
    mode_value = RUN_MODES[run_mode]
    if mode_value:  # scale-optimized = key absent (docs: "remove the key")
        spec["configuration"] = {RUN_MODE_KEY: mode_value}
    return spec


def pipeline_id() -> str:
    name = env("LFC_PIPELINE_NAME")
    found = dbx("pipelines", "list-pipelines", "--filter", f"name LIKE '{name}'") or []
    ids = [p["pipeline_id"] for p in found if p.get("name") == name]
    if len(ids) > 1:
        raise SystemExit(f"d2ctl: {len(ids)} pipelines named {name}: {ids}")
    return ids[0] if ids else ""


def current_run_mode(pid: str) -> str:
    spec = (dbx("pipelines", "get", pid) or {}).get("spec", {})
    value = (spec.get("configuration") or {}).get(RUN_MODE_KEY)
    return "speed" if value == "SPEED" else "default"


def pipeline_apply(run_mode: str) -> str:
    spec = pipeline_spec(run_mode)
    pid = pipeline_id()
    if not pid:
        created = dbx("pipelines", "create", body=spec)
        pid = created["pipeline_id"]
        print(f"d2ctl: created pipeline {pid} (run mode {run_mode})", file=sys.stderr)
        return pid
    # Update replaces the whole spec (docs), so send the complete definition.
    dbx("pipelines", "update", pid, body={**spec, "pipeline_id": pid})
    print(f"d2ctl: updated pipeline {pid} (run mode {run_mode})", file=sys.stderr)
    return pid


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_sql = sub.add_parser("sql")
    p_sql.add_argument("statement")
    for name in ("pipeline-spec", "pipeline-apply"):
        p = sub.add_parser(name)
        p.add_argument("--run-mode", choices=sorted(RUN_MODES), default="default")
    sub.add_parser("pipeline-id")
    sub.add_parser("run-mode")
    args = parser.parse_args()

    if args.cmd == "sql":
        print(json.dumps(sql(args.statement)))
    elif args.cmd == "pipeline-spec":
        print(json.dumps(pipeline_spec(args.run_mode), indent=2))
    elif args.cmd == "pipeline-apply":
        print(pipeline_apply(args.run_mode))
    elif args.cmd == "pipeline-id":
        print(pipeline_id())
    elif args.cmd == "run-mode":
        pid = pipeline_id()
        print(current_run_mode(pid) if pid else "")


if __name__ == "__main__":
    main()
