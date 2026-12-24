"""``sqllb-bench validate-config`` / ``<state>/tools/validate-harness-config.sh``: load a harness.yaml with the
harness's own loader and report OK or every validation error (unknown keys fail: the model forbids extras)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from .config import ArchConfig


def _fmt_loc(loc: tuple[Any, ...]) -> str:
    out = ""
    for part in loc:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += ("." if out else "") + str(part)
    return out or "(top level)"


def _explain(err: dict[str, Any]) -> str:
    kind = err.get("type", "")
    loc = _fmt_loc(tuple(err.get("loc", ())))
    if kind == "extra_forbidden":
        return f"{loc}: unknown key (not in the harness config schema; caveats go in `caveats:`)"
    if kind == "missing":
        return f"{loc}: required field missing"
    inp = err.get("input")
    shown = repr(inp) if not isinstance(inp, dict | list) else type(inp).__name__
    return f"{loc}: {err.get('msg')} (got {shown[:80]})"


def warnings_for(cfg: ArchConfig, path: Path) -> list[str]:
    """Soft checks that do not fail validation."""
    w: list[str] = []
    arch_dir = path.resolve().parent
    if arch_dir.parent.name == "archs":
        if arch_dir.name != cfg.arch_upper:
            w.append(f"file is under archs/{arch_dir.name} but arch is {cfg.arch} (expected archs/{cfg.arch_upper})")
        if not cfg.control.script and not (arch_dir / "control.sh").exists():
            w.append("no control.sh next to harness.yaml and control.script is not set")
        if cfg.group:
            for comp in cfg.group.shared:
                if not (arch_dir.parent / comp / "control.sh").exists():
                    w.append(f"group shared component {comp} has no archs/{comp}/control.sh yet")
    if cfg.target.user is None or cfg.target.password is None:
        w.append("target.user/target.password are not set: the probe and reconcile cannot read the target")
    if cfg.effective_capture_agent == "cdc_capture_job" and not cfg.variants:
        w.append("variants omitted: default CDC variants pi5 (pollinginterval 5 s) then pi1 (1 s)")
    if not cfg.warmup.enabled:
        w.append("warmup.enabled is false: any one-off cost of the first change after start lands in profile 1")
    elif cfg.warmup.rows * cfg.warmup.interval_s >= cfg.warmup.timeout_s:
        w.append(
            f"warmup: rows x interval_s ({cfg.warmup.rows} x {cfg.warmup.interval_s:g} s) leaves no time within "
            f"timeout_s {cfg.warmup.timeout_s:g} s for the rows to become visible"
        )
    return w


def validate_file(path: Path) -> dict[str, Any]:
    res: dict[str, Any] = {"file": str(path), "ok": False, "errors": [], "warnings": []}
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        res["errors"] = [f"{path}: file not found"]
    except yaml.YAMLError as exc:
        res["errors"] = [f"YAML parse error: {exc}"]
    else:
        if not isinstance(data, dict):
            res["errors"] = ["top level must be a mapping"]
        else:
            try:
                cfg = ArchConfig.model_validate(data)
            except ValidationError as exc:
                res["errors"] = [_explain(dict(e)) for e in exc.errors()]
            else:
                res["ok"] = True
                variants = cfg.resolved_variants()
                res["summary"] = {
                    "arch": cfg.arch,
                    "capture": cfg.capture,
                    "capture_agent": cfg.effective_capture_agent,
                    "variants": {
                        n: {"pollinginterval_s": v.pollinginterval_s, "env": sorted(v.env)} for n, v in variants.items()
                    },
                    "group": cfg.group.model_dump() if cfg.group else None,
                    "target": f"{cfg.target.kind}:{cfg.target.lakebase_project or cfg.target.host}"
                    f"/{cfg.target.db_schema}.{{{cfg.target.probe_table},{cfg.target.orders_table}}}",
                    "pre_run": len(cfg.pre_run),
                    "post_run": len(cfg.post_run),
                    "metrics": [m.key for m in cfg.metrics.cloudwatch],
                    "caveats": len(cfg.caveats),
                }
                res["warnings"] = warnings_for(cfg, path)
    if res["ok"]:
        s = res["summary"]
        lines = [
            f"OK {path}: arch={s['arch']} capture={s['capture']} capture_agent={s['capture_agent']} "
            f"variants={list(s['variants'])}" + (f" group={s['group']['name']}" if s["group"] else "")
        ]
        lines += [f"  warning: {x}" for x in res["warnings"]]
    else:
        lines = [f"INVALID {path}: {len(res['errors'])} error(s)"] + [f"  - {e}" for e in res["errors"]]
    res["text"] = "\n".join(lines)
    return res


# ------------------------------------------------------------------------------------- schema reference ---


def _type_name(ann: Any) -> str:
    import types  # noqa: PLC0415
    import typing  # noqa: PLC0415

    origin = typing.get_origin(ann)
    if origin is typing.Literal:
        return " \\| ".join(repr(a) for a in typing.get_args(ann))
    if origin in (typing.Union, types.UnionType):
        return " \\| ".join(_type_name(a) for a in typing.get_args(ann))
    if origin in (list, dict):
        return f"{origin.__name__}[{', '.join(_type_name(a) for a in typing.get_args(ann))}]"
    if ann is type(None):
        return "null"
    return getattr(ann, "__name__", str(ann))


def _default(field: Any) -> str:
    from pydantic_core import PydanticUndefined  # noqa: PLC0415

    if field.is_required():
        return "**required**"
    d = field.default if field.default is not PydanticUndefined else None
    if hasattr(d, "model_dump"):
        return "(object, see below)"
    text = json_dumps(d)
    return f"`{text}`" if len(text) < 60 else f"`{text[:57]}...`"


def json_dumps(v: Any) -> str:
    import json  # noqa: PLC0415

    try:
        return json.dumps(v, default=lambda o: o.model_dump() if hasattr(o, "model_dump") else str(o))
    except (TypeError, ValueError):
        return str(v)


def schema_reference() -> str:
    """Markdown field reference generated from the pydantic models (so it cannot drift from the loader)."""
    from pydantic import BaseModel  # noqa: PLC0415

    from . import config as c  # noqa: PLC0415
    from .creds import CredentialRef  # noqa: PLC0415

    models: list[tuple[str, type[BaseModel]]] = [
        ("(top level)", c.ArchConfig),
        ("source", c.SourceConfig),
        ("target", c.TargetConfig),
        ("control", c.ControlConfig),
        ("variants.<name>", c.VariantSpec),
        ("group", c.GroupConfig),
        ("pre_run[] / post_run[] / variants.*.commands[] (object form)", c.HookCommand),
        ("metrics.cloudwatch[]", c.CloudWatchMetric),
        ("probe", c.ProbeConfig),
        ("warmup", c.WarmupConfig),
        ("pre_profile_warmup", c.PreProfileWarmupConfig),
        ("run_estimate", c.RunEstimateConfig),
        ("workload", c.WorkloadConfig),
        ("profiles.idle", c.IdleProfile),
        ("profiles.steady", c.SteadyProfile),
        ("profiles.burst", c.BurstProfile),
        ("profiles.hot_row", c.HotRowProfile),
        ("profiles.deletes", c.DeletesProfile),
        ("profiles.outage", c.OutageProfile),
        ("profiles.schema_change", c.SchemaChangeProfile),
        ("profiles.coldstart", c.ColdstartProfile),
        ("reconcile", c.ReconcileConfig),
        ("cost", c.CostConfig),
        ("cost.aws_resources[]", c.AwsResource),
        ("runner", c.RunnerConfig),
        ("cloudflare", c.CloudflareConfig),
        (
            "credential reference (any user/password)",
            CredentialRef,
        ),
    ]
    out: list[str] = []
    for title, model in models:
        out.append(f"### `{title}`\n")
        if model.__doc__ and model is not c.ArchConfig:
            out.append(" ".join(model.__doc__.split()) + "\n")
        out.append("| Key | Type | Default |\n|---|---|---|")
        for name, f in model.model_fields.items():
            key = f.alias or name
            out.append(f"| `{key}` | {_type_name(f.annotation)} | {_default(f)} |")
        out.append("")
    return "\n".join(out)
