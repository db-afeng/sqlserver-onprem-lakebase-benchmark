"""Continuous tunnel RTT sampler: ``SELECT 1`` to SQL Server on its own connection -> rtt.csv."""

from __future__ import annotations

import csv
import io
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .clock import HarnessClock, fmt_utc
from .db import drain_results
from .probe import Backoff, EventLog
from .stats import pct3, summarize

RTT_COLUMNS = ["ts_utc", "rtt_ms", "ok", "phase", "error"]


@dataclass
class RttSample:
    ts_utc: str
    rtt_ms: float | None
    ok: bool
    phase: str
    error: str = ""


class RttSampler:
    def __init__(
        self,
        connect: Callable[[], Any],
        clock: HarnessClock,
        events: EventLog,
        interval_ms: int = 1000,
        phase: Callable[[], str] | None = None,
    ) -> None:
        self._connect = connect
        self.clock = clock
        self.events = events
        self.interval_s = interval_ms / 1000.0
        self._phase = phase or (lambda: "")
        self._conn: Any = None
        self._lock = threading.Lock()
        self._samples: list[RttSample] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="rtt-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10)
        self._close()

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: S110
                pass
            self._conn = None

    def sample_once(self) -> RttSample:
        if self._conn is None:
            self._conn = self._connect()
        cur = self._conn.cursor()
        t0 = self.clock.mono_ns()
        cur.execute("SELECT 1")
        cur.fetchall()
        drain_results(cur)
        t1 = self.clock.mono_ns()
        s = RttSample(fmt_utc(self.clock.to_utc(t0)), (t1 - t0) / 1e6, True, self._phase())
        with self._lock:
            self._samples.append(s)
        return s

    def _loop(self) -> None:
        backoff = Backoff(initial_s=0.5, max_s=10)
        while not self._stop.is_set():
            try:
                self.sample_once()
                backoff.reset()
                self._stop.wait(self.interval_s)
            except Exception as exc:
                msg = f"{type(exc).__name__}: {exc}"
                with self._lock:
                    self._samples.append(
                        RttSample(fmt_utc(self.clock.now_utc()), None, False, self._phase(), msg[:300])
                    )
                self.events.add(self.clock, "rtt", "error", msg)
                self._close()
                self._stop.wait(backoff.next())

    def samples(self) -> list[RttSample]:
        with self._lock:
            return list(self._samples)

    def summary(self) -> dict[str, Any]:
        vals = [s.rtt_ms for s in self.samples() if s.ok and s.rtt_ms is not None]
        return summarize(vals)

    def to_csv(self) -> str:
        return rtt_csv(self.samples())


def rtt_csv(samples: list[RttSample]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(RTT_COLUMNS)
    for s in samples:
        w.writerow([s.ts_utc, "" if s.rtt_ms is None else f"{s.rtt_ms:.3f}", int(s.ok), s.phase, s.error])
    return buf.getvalue()


def rtt_summary_from_csv(text: str) -> dict[str, float | None]:
    vals: list[float] = []
    for row in csv.DictReader(io.StringIO(text)):
        if row.get("ok") == "1" and row.get("rtt_ms"):
            vals.append(float(row["rtt_ms"]))
    return pct3(vals)
