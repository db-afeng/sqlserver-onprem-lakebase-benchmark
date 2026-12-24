"""AWS SSO session guard: estimate how long a run takes and refuse it if the SSO session would end first.

A G1 run (2026-12-24) died at stage profile:outage when the AWS SSO session ended about 8 h after login. The harness
cannot read when the SSO *session* ends: the CLI cache's ``expiresAt`` is only the 1-hour access token, which the
CLI refreshes silently until the session itself is over. So the operator passes the session end
(``--aws-session-ends <UTC>`` or ``SQLLB_AWS_SESSION_ENDS``; typically login time + the permission set's session
duration), and the run is refused unless its estimated end is at least ``run_estimate.margin_s`` (30 min) earlier.
Without it the estimate and a WARNING are printed and the run goes ahead.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from .clock import fmt_utc
from .config import ArchConfig, plan_profiles

ENV_VAR = "SQLLB_AWS_SESSION_ENDS"
WHY_NOT_AUTOMATIC = (
    "the harness cannot read the SSO session end itself: the AWS CLI cache's expiresAt is only the 1-hour access "
    "token, refreshed silently until the session ends"
)


class SessionGuardRefused(RuntimeError):
    """The run would outlast the AWS SSO session (minus the margin)."""


def default_profile_s(cfg: ArchConfig, name: str) -> float:
    """A profile's own duration from its config, plus its waits (drains, restores, suspends)."""
    p = cfg.profiles
    if name == "idle":
        return p.idle.duration_s
    if name == "steady":
        return sum(ph.duration_s for ph in p.steady.phases)
    if name == "burst":
        return 180 + p.burst.post_s  # G1: the 50k rows were visible within ~75 s
    if name == "hot_row":
        return p.hot_row.duration_s + 60
    if name == "deletes":
        return 300  # seed + wait + delete + wait; G1 took ~100 s
    if name == "outage":
        # the workload window, plus the cut and restore commands (a D4 cancel + resubmit restore takes 5-10 min)
        return p.outage.warmup_s + p.outage.outage_s + p.outage.post_restore_s + 600
    if name == "schema_change":
        return p.schema_change.pre_s + p.schema_change.post_s + 120
    if name == "coldstart":
        # The wait for a first suspend (up to max_idle_wait_s), then one suspend per raw and end-to-end sample. When
        # the compute never suspends with the apply engine running, the stop-apply suspend replaces the end-to-end
        # samples (they are n/a then), so the worst case stays the same.
        c = p.coldstart
        per_suspend = 330  # 300 s suspend timeout + polling
        return c.max_idle_wait_s + (c.raw_samples + c.e2e_samples) * per_suspend + 300
    raise ValueError(f"unknown profile {name}")


@dataclass
class Estimate:
    total_s: float
    breakdown: dict[str, Any] = field(default_factory=dict)

    @property
    def hours(self) -> float:
        return round(self.total_s / 3600, 2)


def estimate_run(
    lead: ArchConfig, *, components: int, variants: list[str], declared: list[str], profiles: list[str]
) -> Estimate:
    """Estimated wall time of a run: starts, every selected variant's planned profiles, teardown."""
    est = lead.run_estimate
    br: dict[str, Any] = {"start_s": est.start_s * components, "components_started": components, "variants": {}}
    total = br["start_s"]
    given: dict[str, float] = {str(k): float(s) for k, s in est.profiles_s.items()}
    for v in variants:
        planned, _skip = plan_profiles(profiles, v, declared)
        prof = {n: given.get(n, default_profile_s(lead, n)) + est.per_profile_overhead_s for n in planned}
        v_total = est.variant_setup_s + sum(prof.values()) + est.collect_s
        br["variants"][v] = {
            "setup_s": est.variant_setup_s,
            "profiles_s": prof,
            "collect_s": est.collect_s,
            "total_s": v_total,
        }
        total += v_total
    br["teardown_s"] = est.teardown_s
    total += est.teardown_s
    return Estimate(total_s=total, breakdown=br)


def parse_session_end(text: str) -> datetime:
    """ISO-8601; a value without an offset is UTC (``2026-12-24T16:00Z``, ``2026-12-24 16:00:00``, ``...+11:00``)."""
    t = text.strip()
    if t.endswith(("Z", "z")):
        t = t[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(t)
    except ValueError as exc:
        raise ValueError(f"--aws-session-ends {text!r} is not an ISO-8601 UTC time (e.g. 2026-12-24T16:00Z)") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def check_session(
    est: Estimate, session_ends: datetime | None, *, margin_s: float, now: datetime | None = None, source: str = ""
) -> dict[str, Any]:
    """The preflight record; raises SessionGuardRefused if the estimated end + margin is after the session end."""
    now = now or datetime.now(UTC)
    end = now + timedelta(seconds=est.total_s)
    rec: dict[str, Any] = {
        "estimate_s": round(est.total_s),
        "estimate_h": est.hours,
        "estimated_end_utc": fmt_utc(end),
        "margin_s": margin_s,
        "checked_utc": fmt_utc(now),
        "breakdown": est.breakdown,
    }
    if session_ends is None:
        rec.update(
            {"session_ends_utc": None, "verdict": "unchecked", "warning": f"session end not given; {WHY_NOT_AUTOMATIC}"}
        )
        return rec
    spare = (session_ends - end).total_seconds()
    rec.update({"session_ends_utc": fmt_utc(session_ends), "source": source, "spare_s": round(spare)})
    if spare < margin_s:
        rec["verdict"] = "refused"
        raise SessionGuardRefused(
            f"the run is estimated at {est.hours} h, so it would end at {fmt_utc(end)}, but the AWS SSO session ends "
            f"at {fmt_utc(session_ends)} ({source}): that leaves {spare / 60:.0f} min, and at least "
            f"{margin_s / 60:.0f} min are required. Run `aws sso login` (and pass the new session end), select fewer "
            "profiles or variants, or lower run_estimate.* if the estimate is too pessimistic for this arch."
        )
    rec["verdict"] = "ok"
    return rec
