"""Cost collection for a run window (contract §4 "Cost", §6 ``cost`` object).

Databricks: ``system.billing.usage`` joined to ``system.billing.list_prices`` (sku + cloud + unit, price
window, ``pricing.effective_list.default``), restricted to this workspace (the table is account-wide) and to
rows tagged ``project``/``architecture``, or the arch's Lakebase project (``billing_origin_product='LAKEBASE'``
+ ``usage_metadata.project_id``), or extra predicates from the arch config (pipeline ids, cluster ids).
Usage rows are hourly, so each row is prorated by its overlap with the window. Runs on the existing
"Serverless Starter Warehouse" via the Statement Execution API.

AWS: Cost Explorer by ``project=sqllb-bench`` + ``architecture=<id>`` (HOURLY if enabled, else DAILY prorated).
Tags lag ~24 h; when CE has nothing yet, the published price x resource-hours from the arch config is used and
labelled 'estimate'. Billing rows lag by hours too, so ``sqllb-bench cost --run <run_id>`` re-runs this later.

Normalization:
  per_hour_idle_usd    = always-on AWS $/h + non-Lakebase Databricks $/h + Lakebase idle $/h
                         (0 if compute suspended during the cold-start test, else min CU x CU price)
  per_month_steady_usd = (always-on AWS $/h + non-Lakebase Databricks $/h + Lakebase $/h at steady) x 730
  per_million_changes_usd = window total / (changes in window / 1e6)
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from .clock import fmt_utc, parse_utc
from .config import ArchConfig

HOURS_PER_MONTH = 730.0


def billing_sql(extra_filters: list[str]) -> str:
    extra = "".join(f"\n        OR ({f})" for f in extra_filters)
    return f"""
WITH u AS (
  SELECT u.*,
         GREATEST(0, LEAST(unix_timestamp(u.usage_end_time), unix_timestamp(:end_ts))
                   - GREATEST(unix_timestamp(u.usage_start_time), unix_timestamp(:start_ts)))
           / GREATEST(1, unix_timestamp(u.usage_end_time) - unix_timestamp(u.usage_start_time)) AS frac
  FROM system.billing.usage u
  WHERE u.usage_date BETWEEN to_date(:start_ts) - INTERVAL 1 DAY AND to_date(:end_ts) + INTERVAL 1 DAY
    AND u.usage_end_time > :start_ts AND u.usage_start_time < :end_ts
    AND u.workspace_id = :workspace_id
    AND (
        (u.custom_tags['project'] = 'sqllb-bench' AND u.custom_tags['architecture'] = :arch)
        OR (u.billing_origin_product = 'LAKEBASE' AND u.usage_metadata.project_id IN (:lb_project, :lb_uid)){extra}
    )
)
SELECT u.billing_origin_product AS product, u.sku_name, u.usage_unit,
       SUM(u.usage_quantity * u.frac) AS qty,
       SUM(u.usage_quantity * u.frac * p.pricing.effective_list.default) AS usd,
       SUM(CASE WHEN p.sku_name IS NULL THEN 1 ELSE 0 END) AS unpriced_rows,
       COUNT(*) AS rows
FROM u
LEFT JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name AND u.cloud = p.cloud AND u.usage_unit = p.usage_unit
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
GROUP BY 1, 2, 3
ORDER BY 1, 2
"""


@dataclass
class DatabricksCost:
    usd: float = 0.0
    lakebase_usd: float = 0.0
    other_usd: float = 0.0
    lakebase_dbu: float = 0.0  # Lakebase compute is billed in DBU (us-west-2 Enterprise list: $0.26/DBU)
    rows: list[dict[str, Any]] = field(default_factory=list)
    method: str = "system.billing"
    error: str | None = None


def query_databricks(
    cfg: ArchConfig, start: datetime, end: datetime, lakebase_uid: str | None = None, client: Any = None
) -> DatabricksCost:
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState  # noqa: PLC0415

    if client is None:
        from databricks.sdk import WorkspaceClient  # noqa: PLC0415

        client = WorkspaceClient(profile=cfg.databricks_profile)
    project = cfg.target.lakebase_project or "-"
    params = [
        StatementParameterListItem(
            name="start_ts", value=fmt_utc(start).replace("T", " ").rstrip("Z"), type="TIMESTAMP"
        ),
        StatementParameterListItem(name="end_ts", value=fmt_utc(end).replace("T", " ").rstrip("Z"), type="TIMESTAMP"),
        StatementParameterListItem(name="arch", value=cfg.arch),
        StatementParameterListItem(name="lb_project", value=project),
        StatementParameterListItem(name="lb_uid", value=lakebase_uid or project),
        StatementParameterListItem(name="workspace_id", value=str(client.get_workspace_id())),
    ]
    out = DatabricksCost()
    try:
        resp = client.statement_execution.execute_statement(
            warehouse_id=cfg.cost.warehouse_id,
            statement=billing_sql(cfg.cost.databricks_filters),
            parameters=params,
            wait_timeout="50s",
        )
        deadline = time.monotonic() + 600
        while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
            if time.monotonic() > deadline:
                raise TimeoutError("billing query timed out")
            time.sleep(3)
            resp = client.statement_execution.get_statement(resp.statement_id)
        if not resp.status or resp.status.state != StatementState.SUCCEEDED:
            err = resp.status.error.message if resp.status and resp.status.error else str(resp.status)
            raise RuntimeError(f"billing query failed: {err}")
        cols = [c.name for c in (resp.manifest.schema.columns or [])] if resp.manifest and resp.manifest.schema else []
        data = (resp.result.data_array or []) if resp.result else []
        for r in data:
            row = dict(zip(cols, r, strict=False))
            usd = float(row.get("usd") or 0)
            qty = float(row.get("qty") or 0)
            row["usd"], row["qty"] = usd, qty
            out.rows.append(row)
            out.usd += usd
            if row.get("product") == "LAKEBASE":
                out.lakebase_usd += usd
                if str(row.get("usage_unit", "")).upper() == "DBU":
                    out.lakebase_dbu += qty
            else:
                out.other_usd += usd
    except Exception as exc:
        out.error = f"{type(exc).__name__}: {exc}"
        out.method = "unavailable"
    return out


@dataclass
class AwsCost:
    usd: float = 0.0
    method: str = "cost_explorer"
    by_architecture: dict[str, float] = field(default_factory=dict)
    error: str | None = None


def query_cost_explorer(
    cfg: ArchConfig, start: datetime, end: datetime, shares: dict[str, float], client: Any = None
) -> AwsCost:
    """Sum UnblendedCost for architecture=<id> plus shared tags x share over [start, end)."""
    out = AwsCost()
    if client is None:
        import boto3  # noqa: PLC0415

        client = boto3.Session(profile_name=cfg.aws_profile, region_name="us-east-1").client("ce")
    archs = {cfg.arch: 1.0, **shares}
    for arch, share in archs.items():
        filt = {
            "And": [
                {"Tags": {"Key": "project", "Values": ["sqllb-bench"]}},
                {"Tags": {"Key": "architecture", "Values": [arch]}},
            ]
        }
        total = 0.0
        try:
            try:
                resp = client.get_cost_and_usage(
                    TimePeriod={
                        "Start": start.strftime("%Y-%m-%dT%H:00:00Z"),
                        "End": (end + timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"),
                    },
                    Granularity="HOURLY",
                    Metrics=["UnblendedCost"],
                    Filter=filt,
                )
                gran = "HOURLY"
            except Exception:
                resp = client.get_cost_and_usage(
                    TimePeriod={
                        "Start": start.strftime("%Y-%m-%d"),
                        "End": (end + timedelta(days=1)).strftime("%Y-%m-%d"),
                    },
                    Granularity="DAILY",
                    Metrics=["UnblendedCost"],
                    Filter=filt,
                )
                gran = "DAILY"
            for res in resp.get("ResultsByTime", []):
                amt = float(res["Total"]["UnblendedCost"]["Amount"])
                if gran == "DAILY":
                    # prorate the day by the window's overlap with it
                    d0 = parse_utc(res["TimePeriod"]["Start"] + "T00:00:00Z")
                    d1 = d0 + timedelta(days=1)
                    ov = max(0.0, (min(end, d1) - max(start, d0)).total_seconds())
                    amt *= ov / 86400.0
                total += amt
            out.method = f"cost_explorer_{gran.lower()}"
        except Exception as exc:
            out.error = f"{type(exc).__name__}: {exc}"
            out.method = "unavailable"
            return out
        out.by_architecture[arch] = round(total * share, 6)
        out.usd += total * share
    return out


def estimate_aws(cfg: ArchConfig, hours: float) -> tuple[float, float]:
    """(window total, always-on $/h) from the arch config's price x resource-hours table."""
    hourly = sum(r.hourly_usd * r.share for r in cfg.cost.aws_resources)
    always = sum(r.hourly_usd * r.share for r in cfg.cost.aws_resources if r.always_on)
    return hourly * hours, always


def normalize(
    *,
    window_hours: float,
    databricks_usd: float,
    aws_usd: float,
    lakebase_usd: float,
    aws_always_on_hourly: float,
    lakebase_min_cu: float,
    cu_hour_usd: float,
    suspends: bool | None,
    changes: int,
    lakebase_steady_hourly: float | None = None,
) -> dict[str, float | None]:
    other_dbx_hourly = (databricks_usd - lakebase_usd) / window_hours if window_hours > 0 else 0.0
    lb_idle_hourly = 0.0 if suspends else lakebase_min_cu * cu_hour_usd
    if lakebase_steady_hourly is None:
        lakebase_steady_hourly = lakebase_min_cu * cu_hour_usd
    total = databricks_usd + aws_usd
    return {
        "per_hour_idle_usd": round(aws_always_on_hourly + other_dbx_hourly + lb_idle_hourly, 4),
        "per_million_changes_usd": round(total / (changes / 1e6), 4) if changes > 0 else None,
        "per_month_steady_usd": round(
            (aws_always_on_hourly + other_dbx_hourly + lakebase_steady_hourly) * HOURS_PER_MONTH, 2
        ),
    }


def collect_cost(
    cfg: ArchConfig,
    *,
    start_utc: str,
    end_utc: str,
    changes: int,
    suspends: bool | None,
    lakebase_uid: str | None = None,
    shares: dict[str, float] | None = None,
    dbx_client: Any = None,
    ce_client: Any = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Returns (contract cost object, detail breakdown)."""
    start, end = parse_utc(start_utc), parse_utc(end_utc)
    hours = max(1e-9, (end - start).total_seconds() / 3600.0)
    methods: list[str] = []
    detail: dict[str, Any] = {"window": {"start_utc": start_utc, "end_utc": end_utc, "hours": round(hours, 4)}}

    if not cfg.cost.enabled:
        cost = {
            "window_hours": round(hours, 4),
            "databricks_usd": None,
            "aws_usd": None,
            "method": "disabled",
            "per_hour_idle_usd": None,
            "per_million_changes_usd": None,
            "per_month_steady_usd": None,
        }
        return cost, detail

    dbx = query_databricks(cfg, start, end, lakebase_uid, client=dbx_client)
    detail["databricks"] = {"rows": dbx.rows, "error": dbx.error, "lakebase_dbu": dbx.lakebase_dbu}
    min_cu = 2.0
    if dbx.method == "system.billing" and dbx.rows:
        dbx_usd, lb_usd = dbx.usd, dbx.lakebase_usd
        methods.append("databricks=system.billing(prorated hourly rows)")
    else:
        # estimate: Lakebase at the CU floor for the whole window (upper bound when it suspended)
        lb_usd = min_cu * cfg.cost.lakebase_cu_hour_usd * hours
        dbx_usd = lb_usd
        methods.append(
            "databricks=estimate(min CU x CU price"
            + (f"; billing: {dbx.error}" if dbx.error else "; no billing rows yet")
            + ")"
        )

    aws_est_total, aws_always = estimate_aws(cfg, hours)
    aws = (
        query_cost_explorer(cfg, start, end, shares or {}, client=ce_client)
        if cfg.cost.use_cost_explorer
        else AwsCost(method="disabled")
    )
    detail["aws"] = {
        "cost_explorer": {
            "usd": aws.usd,
            "method": aws.method,
            "by_architecture": aws.by_architecture,
            "error": aws.error,
        },
        "estimate": {
            "usd": aws_est_total,
            "always_on_hourly": aws_always,
            "resources": [r.model_dump() for r in cfg.cost.aws_resources],
        },
    }
    if aws.method.startswith("cost_explorer") and aws.usd > 0:
        aws_usd = aws.usd
        aws_hourly = aws_usd / hours
        methods.append(f"aws={aws.method}")
    else:
        aws_usd = aws_est_total
        aws_hourly = aws_always
        methods.append(
            "aws=estimate(price x resource-hours)" + ("" if cfg.cost.aws_resources else "; no resources configured")
        )

    lb_steady = lb_usd / hours if dbx.rows else None
    norm = normalize(
        window_hours=hours,
        databricks_usd=dbx_usd,
        aws_usd=aws_usd,
        lakebase_usd=lb_usd,
        aws_always_on_hourly=aws_hourly,
        lakebase_min_cu=min_cu,
        cu_hour_usd=cfg.cost.lakebase_cu_hour_usd,
        suspends=suspends,
        changes=changes,
        lakebase_steady_hourly=lb_steady,
    )
    is_estimate = any("estimate" in m for m in methods)
    cost = {
        "window_hours": round(hours, 4),
        "databricks_usd": round(dbx_usd, 4),
        "aws_usd": round(aws_usd, 4),
        "method": ("estimate: " if is_estimate else "") + "; ".join(methods),
        **norm,
        "changes": changes,
        "collected_utc": fmt_utc(datetime.now(tz=start.tzinfo)),
    }
    return cost, detail
