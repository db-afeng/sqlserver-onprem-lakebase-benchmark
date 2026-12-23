"""Harness clock: one wall-clock anchor plus the monotonic clock.

All latency arithmetic happens on monotonic nanoseconds, so NTP steps during a run cannot produce negative or
inflated latencies. UTC timestamps are derived as ``anchor_wall + (mono - anchor_mono)``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class HarnessClock:
    anchor_wall_ns: int
    anchor_mono_ns: int

    @classmethod
    def create(cls, samples: int = 7) -> HarnessClock:
        """Anchor the clock. Takes the wall reading with the tightest monotonic bracket."""
        best: tuple[int, int, int] | None = None  # (bracket width, wall, mono midpoint)
        for _ in range(max(1, samples)):
            m0 = time.monotonic_ns()
            wall = time.time_ns()
            m1 = time.monotonic_ns()
            width = m1 - m0
            cand = (width, wall, m0 + width // 2)
            if best is None or cand[0] < best[0]:
                best = cand
        assert best is not None
        return cls(anchor_wall_ns=best[1], anchor_mono_ns=best[2])

    def mono_ns(self) -> int:
        return time.monotonic_ns()

    def to_wall_ns(self, mono_ns: int) -> int:
        return self.anchor_wall_ns + (mono_ns - self.anchor_mono_ns)

    def now_wall_ns(self) -> int:
        return self.to_wall_ns(time.monotonic_ns())

    def to_utc(self, mono_ns: int) -> datetime:
        return ns_to_utc(self.to_wall_ns(mono_ns))

    def now_utc(self) -> datetime:
        return self.to_utc(time.monotonic_ns())

    def drift_ms(self) -> float:
        """System wall clock minus harness clock, in ms. Logged at the end of a session as a sanity check."""
        return (time.time_ns() - self.now_wall_ns()) / 1e6


def midpoint_ns(send_ns: int, ack_ns: int) -> int:
    """Estimated commit instant: midpoint of send and commit-ack (exact integer arithmetic)."""
    if ack_ns < send_ns:
        raise ValueError(f"ack before send: send={send_ns} ack={ack_ns}")
    return send_ns + (ack_ns - send_ns) // 2


def latency_ms(commit_est_ns: int, visible_ns: int) -> float:
    return (visible_ns - commit_est_ns) / 1e6


def ns_to_utc(wall_ns: int) -> datetime:
    """UTC datetime with microsecond precision (truncated) from epoch nanoseconds."""
    return _EPOCH + timedelta(microseconds=wall_ns // 1000)


def utc_to_ns(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta = dt - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000


def fmt_utc(dt: datetime | None) -> str:
    """ISO-8601 UTC with microseconds and a Z suffix; empty string for None."""
    if dt is None:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fmt_mssql(dt: datetime) -> str:
    """Literal accepted by ``CAST(... AS datetime2(7))`` (naive UTC, microseconds)."""
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


def parse_utc(text: str) -> datetime:
    t = text.strip()
    if t.endswith("Z"):
        t = t[:-1] + "+00:00"
    dt = datetime.fromisoformat(t)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def utcnow() -> datetime:
    return datetime.now(UTC)
