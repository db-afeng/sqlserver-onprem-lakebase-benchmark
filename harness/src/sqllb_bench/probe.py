"""Latency probes: write to SQL Server dbo.probe, poll the Lakebase target for visibility.

Visibility rules (contract §4): insert = row appears; update = the new op_seq (or later) appears;
delete = row gone. Only one op per probe_id is in flight at a time, and updates/deletes are only issued on
rows whose previous op has been observed, so "row gone" can never be satisfied by a row that never arrived.

Commit time = midpoint(send, commit-ack) on the harness clock. ``db_commit_utc`` (SYSUTCDATETIME() in the
same statement) is recorded next to it as a cross-check. It is stored rounded to microseconds, so every source
datetime is microsecond-clean and apply engines that truncate or round to timestamp(6) produce the same value.
Visible time = midpoint of the poll query that first saw the change (poll RTT to Lakebase is ~1-2 ms in-region).
"""

from __future__ import annotations

import csv
import io
import itertools
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from .clock import HarnessClock, fmt_mssql, fmt_utc, latency_ms, midpoint_ns
from .db import drain_results
from .sqlident import mssql_table, pg_table


class Op(StrEnum):
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


OP_CODES = {"I": Op.INSERT, "U": Op.UPDATE, "D": Op.DELETE}

LATENCY_COLUMNS = [
    # contract §6 columns first, in order
    "probe_id",
    "profile",
    "op",
    "commit_est_utc",
    "visible_utc",
    "latency_ms",
    # extras (cross-checks and diagnostics)
    "op_seq",
    "send_utc",
    "ack_utc",
    "db_commit_utc",
    "write_rtt_ms",
    "detect_poll_ms",
    "status",  # ok | timeout | write_error
    "cold",
    "warmup",  # 1 = warm-up probe (before the first measured profile): excluded from every stat and from changes
]


@dataclass
class ProbeOp:
    probe_id: int
    op: Op
    op_seq: int
    profile: str
    send_ns: int = 0
    ack_ns: int = 0
    db_commit_utc: datetime | None = None
    visible_ns: int | None = None
    detect_poll_ms: float | None = None
    status: str = "pending"
    cold: bool = False
    warmup: bool = False
    error: str | None = None

    @property
    def commit_est_ns(self) -> int:
        return midpoint_ns(self.send_ns, self.ack_ns)

    @property
    def latency_ms(self) -> float | None:
        if self.visible_ns is None:
            return None
        return latency_ms(self.commit_est_ns, self.visible_ns)

    def csv_row(self, clock: HarnessClock) -> dict[str, Any]:
        lat = self.latency_ms
        return {
            "probe_id": self.probe_id,
            "profile": self.profile,
            "op": self.op.value,
            "commit_est_utc": fmt_utc(clock.to_utc(self.commit_est_ns)) if self.ack_ns else "",
            "visible_utc": fmt_utc(clock.to_utc(self.visible_ns)) if self.visible_ns is not None else "",
            "latency_ms": f"{lat:.3f}" if lat is not None else "",
            "op_seq": self.op_seq,
            "send_utc": fmt_utc(clock.to_utc(self.send_ns)) if self.send_ns else "",
            "ack_utc": fmt_utc(clock.to_utc(self.ack_ns)) if self.ack_ns else "",
            "db_commit_utc": fmt_utc(self.db_commit_utc),
            "write_rtt_ms": f"{(self.ack_ns - self.send_ns) / 1e6:.3f}" if self.ack_ns else "",
            "detect_poll_ms": f"{self.detect_poll_ms:.3f}" if self.detect_poll_ms is not None else "",
            "status": self.status,
            "cold": int(self.cold),
            "warmup": int(self.warmup),
        }


@dataclass
class _RowState:
    op_seq: int
    exists: bool
    observed: bool  # last op on this row has been observed in the target
    tainted: bool = False  # a write failed ambiguously; never touch this row again
    warmup: bool = False  # written by the warm-up: never updated / deleted by the measured probe cycle


class ProbeTracker:
    """Thread-safe state of every probe row and the in-flight ops."""

    def __init__(self, id_base: int, op_cycle: str = "IUD") -> None:
        self._lock = threading.Lock()
        self._next_id = id_base
        self._rows: dict[int, _RowState] = {}
        self._pending: dict[int, ProbeOp] = {}
        self._done: list[ProbeOp] = []
        self._cycle: Iterator[str] = itertools.cycle(op_cycle)

    # -- issuing -----------------------------------------------------------------------------
    def next_op(self, profile: str) -> ProbeOp:
        """Pick the next op from the cycle; U/D fall back to I if no row is eligible."""
        code = next(self._cycle)
        with self._lock:
            want = OP_CODES[code]
            if want is not Op.INSERT:
                eligible = [
                    pid
                    for pid, st in self._rows.items()
                    if st.exists and st.observed and not st.tainted and not st.warmup and pid not in self._pending
                ]
                if eligible:
                    pid = min(eligible)  # oldest row first: keeps the live set small and deterministic
                    st = self._rows[pid]
                    if want is Op.UPDATE:
                        return ProbeOp(pid, Op.UPDATE, st.op_seq + 1, profile)
                    return ProbeOp(pid, Op.DELETE, st.op_seq, profile)
            pid = self._next_id
            self._next_id += 1
            return ProbeOp(pid, Op.INSERT, 0, profile)

    def new_insert(self, profile: str, warmup: bool = False) -> ProbeOp:
        with self._lock:
            pid = self._next_id
            self._next_id += 1
        return ProbeOp(pid, Op.INSERT, 0, profile, warmup=warmup)

    def register(self, op: ProbeOp) -> None:
        """Record a committed write (send/ack set) as in flight."""
        with self._lock:
            op.status = "pending"
            self._pending[op.probe_id] = op
            if op.op is Op.INSERT:
                self._rows[op.probe_id] = _RowState(op_seq=0, exists=True, observed=False, warmup=op.warmup)
            elif op.op is Op.UPDATE:
                st = self._rows[op.probe_id]
                st.op_seq = op.op_seq
                st.observed = False
            else:
                st = self._rows[op.probe_id]
                st.exists = False
                st.observed = False

    def write_failed(self, op: ProbeOp, error: str) -> None:
        with self._lock:
            op.status = "write_error"
            op.error = error
            self._done.append(op)
            st = self._rows.get(op.probe_id)
            if st is None:
                self._rows[op.probe_id] = _RowState(
                    op_seq=op.op_seq, exists=False, observed=False, tainted=True, warmup=op.warmup
                )
            else:
                st.tainted = True

    # -- observing ---------------------------------------------------------------------------
    def pending_ids(self) -> list[int]:
        with self._lock:
            return list(self._pending)

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def observe(
        self, snapshot: dict[int, int], polled_ids: list[int], visible_ns: int, poll_ms: float
    ) -> list[ProbeOp]:
        """Apply one poll result: ``snapshot`` maps probe_id -> op_seq for the ids that exist in the target.

        Only ids that were part of the poll (``polled_ids``) are judged; an op registered after the poll
        started is left for the next poll.
        """
        completed: list[ProbeOp] = []
        with self._lock:
            for pid in polled_ids:
                op = self._pending.get(pid)
                if op is None:
                    continue
                seen = snapshot.get(pid)
                if op.op is Op.INSERT:
                    ok = seen is not None
                elif op.op is Op.UPDATE:
                    ok = seen is not None and seen >= op.op_seq
                else:
                    ok = seen is None
                if ok:
                    op.visible_ns = visible_ns
                    op.detect_poll_ms = poll_ms
                    op.status = "ok"
                    del self._pending[pid]
                    self._rows[pid].observed = True
                    self._done.append(op)
                    completed.append(op)
        return completed

    def expire(self, now_ns: int, timeout_ns: int) -> list[ProbeOp]:
        """Time out in-flight ops older than ``timeout_ns``. They are returned (not queued for ``take_done``),
        so the caller records each exactly once. Warm-up ops are skipped: the warm-up bounds them itself
        (``expire_ids``)."""
        out: list[ProbeOp] = []
        with self._lock:
            for pid, op in list(self._pending.items()):
                if op.ack_ns and not op.warmup and now_ns - op.ack_ns > timeout_ns:
                    op.status = "timeout"
                    del self._pending[pid]
                    self._rows[pid].tainted = True
                    out.append(op)
        return out

    def expire_ids(self, ids: list[int]) -> list[ProbeOp]:
        """Time out these in-flight ops (those still pending); returned only (see ``expire``)."""
        out: list[ProbeOp] = []
        with self._lock:
            for pid in ids:
                op = self._pending.pop(pid, None)
                if op is not None:
                    op.status = "timeout"
                    self._rows[pid].tainted = True
                    out.append(op)
        return out

    def expire_all(self) -> list[ProbeOp]:
        """Time out every in-flight op; returned only (see ``expire``)."""
        with self._lock:
            out = list(self._pending.values())
            for op in out:
                op.status = "timeout"
                self._rows[op.probe_id].tainted = True
            self._pending.clear()
        return out

    def take_done(self) -> list[ProbeOp]:
        with self._lock:
            out, self._done = self._done, []
        return out

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"pending": len(self._pending), "rows": len(self._rows), "next_id": self._next_id}


# ------------------------------------------------------------------------------------------- writer ---


class ProbeWriter:
    """Writes probe rows to SQL Server. One statement per op; autocommit, so commit-ack = statement done."""

    def __init__(
        self,
        connect: Callable[[], Any],
        clock: HarnessClock,
        run_id: str,
        schema: str = "dbo",
        table: str = "probe",
        payload_bytes: int = 64,
    ) -> None:
        self._connect = connect
        self._conn: Any = None
        self.clock = clock
        self.run_id = run_id
        self.table = mssql_table(schema, table)
        self.payload = "p" * max(0, min(256, payload_bytes))

    def _cursor(self) -> Any:
        if self._conn is None:
            self._conn = self._connect()
        return self._conn.cursor()

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: S110
                pass
            self._conn = None

    def reset(self) -> None:
        self.close()

    def write(self, op: ProbeOp) -> None:
        """Execute the op; sets send_ns, ack_ns and db_commit_utc. Raises on failure (caller reconnects)."""
        cur = self._cursor()
        sent_utc = self.clock.now_utc()
        if op.op is Op.INSERT:
            sql = (
                f"SET NOCOUNT ON; INSERT INTO {self.table} "
                "(probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload) "
                "OUTPUT inserted.db_commit_utc "
                "VALUES (%d, %s, %d, CAST(%s AS datetime2(7)), CAST(SYSUTCDATETIME() AS datetime2(6)), %s)"
            )
            params: tuple[Any, ...] = (op.probe_id, self.run_id, op.op_seq, fmt_mssql(sent_utc), self.payload)
        elif op.op is Op.UPDATE:
            sql = (
                f"SET NOCOUNT ON; UPDATE {self.table} SET op_seq = %d, "
                "client_sent_utc = CAST(%s AS datetime2(7)), db_commit_utc = CAST(SYSUTCDATETIME() AS datetime2(6)) "
                "OUTPUT inserted.db_commit_utc WHERE probe_id = %d"
            )
            params = (op.op_seq, fmt_mssql(sent_utc), op.probe_id)
        else:
            sql = f"SET NOCOUNT ON; DELETE FROM {self.table} OUTPUT SYSUTCDATETIME() WHERE probe_id = %d"
            params = (op.probe_id,)
        op.send_ns = self.clock.mono_ns()
        cur.execute(sql, params)
        rows = cur.fetchall()
        drain_results(cur)
        op.ack_ns = self.clock.mono_ns()
        if not rows:
            raise RuntimeError(f"probe {op.op.value} affected no row (probe_id={op.probe_id})")
        op.db_commit_utc = rows[0][0]


# ------------------------------------------------------------------------------------------- poller ---


@dataclass
class ConnEvent:
    ts_utc: str
    component: str
    event: str  # disconnect | reconnect | error | info
    detail: str = ""
    downtime_ms: float | None = None


class EventLog:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: list[ConnEvent] = []

    def add(
        self,
        clock: HarnessClock,
        component: str,
        event: str,
        detail: str = "",
        downtime_ms: float | None = None,
    ) -> None:
        with self._lock:
            self._events.append(ConnEvent(fmt_utc(clock.now_utc()), component, event, detail[:500], downtime_ms))

    def all(self) -> list[ConnEvent]:
        with self._lock:
            return list(self._events)

    def count(self, event: str, component: str | None = None) -> int:
        with self._lock:
            return sum(1 for e in self._events if e.event == event and (component is None or e.component == component))

    def to_csv(self) -> str:
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["ts_utc", "component", "event", "detail", "downtime_ms"])
        for e in self.all():
            w.writerow(
                [
                    e.ts_utc,
                    e.component,
                    e.event,
                    e.detail,
                    "" if e.downtime_ms is None else f"{e.downtime_ms:.1f}",
                ]
            )
        return buf.getvalue()


@dataclass
class Backoff:
    initial_s: float = 0.05
    max_s: float = 5.0
    factor: float = 2.0
    _cur: float = field(default=0.0, init=False)

    def next(self) -> float:
        self._cur = self.initial_s if self._cur == 0 else min(self.max_s, self._cur * self.factor)
        return self._cur

    def reset(self) -> None:
        self._cur = 0.0


class TargetPoller:
    """Polls the target probe table for the pending ids every ``interval_ms``. Survives Lakebase cold
    starts and dropped connections: errors are recorded as events and the connection is re-opened with
    backoff; pending probes simply wait."""

    def __init__(
        self,
        connect: Callable[[], Any],
        tracker: ProbeTracker,
        clock: HarnessClock,
        events: EventLog,
        schema: str = "bench",
        table: str = "probe",
        interval_ms: int = 10,
        on_complete: Callable[[list[ProbeOp]], None] | None = None,
    ) -> None:
        self._connect = connect
        self.tracker = tracker
        self.clock = clock
        self.events = events
        self.table = pg_table(schema, table)
        self.interval_s = interval_ms / 1000.0
        self.on_complete = on_complete
        self._conn: Any = None
        self._stop = threading.Event()
        self._enabled = threading.Event()
        self._enabled.set()
        self._thread: threading.Thread | None = None
        self.polls = 0
        self._down_since: int | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="target-poller", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10)
        self._disconnect()

    def set_connected(self, connected: bool) -> None:
        """False = close the Lakebase connection and stop polling (cold-start tests need an idle target)."""
        if connected:
            self._enabled.set()
        else:
            self._enabled.clear()

    def _disconnect(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: S110
                pass
            self._conn = None

    def _ensure(self) -> Any:
        if self._conn is None:
            t0 = self.clock.mono_ns()
            self._conn = self._connect()
            if self._down_since is not None:
                down = (self.clock.mono_ns() - self._down_since) / 1e6
                self.events.add(
                    self.clock,
                    "target",
                    "reconnect",
                    f"connect_ms={(self.clock.mono_ns() - t0) / 1e6:.1f}",
                    down,
                )
                self._down_since = None
        return self._conn

    def poll_once(self) -> list[ProbeOp]:
        ids = self.tracker.pending_ids()
        if not ids:
            return []
        conn = self._ensure()
        t0 = self.clock.mono_ns()
        with conn.cursor() as cur:
            cur.execute(f"SELECT probe_id, op_seq FROM {self.table} WHERE probe_id = ANY(%s)", (ids,))
            rows = cur.fetchall()
        t1 = self.clock.mono_ns()
        self.polls += 1
        snap = {int(r[0]): int(r[1]) for r in rows}
        done = self.tracker.observe(snap, ids, midpoint_ns(t0, t1), (t1 - t0) / 1e6)
        if done and self.on_complete:
            self.on_complete(done)
        return done

    def _loop(self) -> None:
        backoff = Backoff()
        next_t = time.monotonic()
        while not self._stop.is_set():
            if not self._enabled.is_set():
                self._disconnect()
                self._stop.wait(0.05)
                next_t = time.monotonic()
                continue
            try:
                self.poll_once()
                backoff.reset()
            except Exception as exc:
                if self._down_since is None:
                    self._down_since = self.clock.mono_ns()
                self.events.add(self.clock, "target", "error", f"{type(exc).__name__}: {exc}")
                self._disconnect()
                self._stop.wait(backoff.next())
                next_t = time.monotonic()
                continue
            next_t += self.interval_s
            delay = next_t - time.monotonic()
            if delay > 0:
                self._stop.wait(delay)
            else:
                next_t = time.monotonic()


def latencies_csv(ops: list[ProbeOp], clock: HarnessClock, header: bool = True) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=LATENCY_COLUMNS, lineterminator="\n")
    if header:
        w.writeheader()
    for op in sorted(ops, key=lambda o: (o.send_ns, o.probe_id)):
        w.writerow(op.csv_row(clock))
    return buf.getvalue()
