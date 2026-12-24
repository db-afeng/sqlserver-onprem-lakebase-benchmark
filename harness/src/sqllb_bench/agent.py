"""Probe agent: the process that runs in AWS (ECS Fargate) next to Lakebase.

Writes probes to SQL Server through the Mesh route, polls the Lakebase target every ~10 ms, samples tunnel RTT
continuously, executes coordinator commands (cold-start samples, row-count watches) and flushes CSVs to the
session store. It never sees secrets in its spec: credential references are resolved here (Secrets Manager).
"""

from __future__ import annotations

import logging
import queue
import threading
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from . import harness_version
from .clock import HarnessClock, fmt_utc, midpoint_ns
from .creds import Resolver
from .db import MssqlParams, PgParams, mssql_connect, pg_connect
from .probe import Backoff, EventLog, ProbeOp, ProbeTracker, ProbeWriter, TargetPoller, latencies_csv
from .rtt import RttSampler
from .session import AgentSpec, Command, Control, SessionStore
from .sqlident import pg_ident, pg_table

log = logging.getLogger("sqllb_bench.agent")


@dataclass
class _WriteRequest:
    """One warm-up probe write, executed by the writer thread (same writer, connection and write lock as every
    other probe) while probing is off."""

    op: ProbeOp
    done: threading.Event = field(default_factory=threading.Event)
    error: str | None = None
    cancelled: bool = False


class ProbeAgent:
    def __init__(
        self,
        store: SessionStore,
        spec: AgentSpec,
        resolver: Resolver | None = None,
        clock: HarnessClock | None = None,
    ) -> None:
        self.store = store
        self.spec = spec
        self.resolver = resolver or Resolver(env_file=None, region=spec.region)
        self.clock = clock or HarnessClock.create()
        self.events = EventLog()
        self.tracker = ProbeTracker(spec.probe_id_base, spec.probe.op_cycle)
        self.done: list[ProbeOp] = []
        self._done_lock = threading.Lock()
        self.control = Control()
        self.phase = "init"
        self._probing = threading.Event()
        self._stop_writer = threading.Event()
        # Held for the whole check-probing -> write -> register sequence, and by _read_control while it switches
        # probing off: once a control change with probing=false is acknowledged (status.control_seq), no probe
        # write can start until probing is switched on again.
        self._write_lock = threading.Lock()
        self._executed: set[str] = set()
        self._cmd_q: queue.Queue[Command | None] = queue.Queue()
        self._warmup_q: queue.Queue[_WriteRequest] = queue.Queue()
        # Measured probes only; warm-up writes have their own counters and never touch these.
        self.counters = {
            "issued": 0,
            "write_errors": 0,
            "timeouts": 0,
            "completed": 0,
            "write_attempts_failed": 0,
            "warmup_issued": 0,
            "warmup_write_attempts_failed": 0,
        }
        self.last_visible_utc = ""
        self.state = "STARTING"
        self.error: str | None = None
        self._src_params: MssqlParams | None = None
        self._tgt_params: PgParams | None = None

    # -- connections -------------------------------------------------------------------------------
    def _resolve(self) -> None:
        s, t = self.spec.source, self.spec.target
        self._src_params = MssqlParams(
            host=s.host,
            port=s.port,
            user=self.resolver.resolve_str(s.user),
            password=self.resolver.resolve(s.password),
            database=s.database,
            login_timeout=s.login_timeout_s,
            timeout=s.query_timeout_s,
            appname="sqllb-probe",
        )
        self._tgt_params = PgParams(
            host=t.host,
            port=t.port,
            dbname=t.database,
            user=self.resolver.resolve_str(t.user),
            password=self.resolver.resolve(t.password),
            sslmode=t.sslmode,
            connect_timeout=t.connect_timeout_s,
            application_name="sqllb-probe",
        )

    def connect_source(self) -> Any:
        assert self._src_params is not None
        return mssql_connect(self._src_params, autocommit=True)

    def connect_target(self) -> Any:
        assert self._tgt_params is not None
        return pg_connect(self._tgt_params, autocommit=True)

    # -- outputs -----------------------------------------------------------------------------------
    def _collect_done(self, ops: list[ProbeOp] | None = None) -> None:
        new = ops if ops is not None else self.tracker.take_done()
        if not new:
            return
        with self._done_lock:
            self.done.extend(new)
            for op in new:
                if op.warmup:  # recorded in latencies.csv (warmup=1); counted by the warm-up command, not here
                    continue
                if op.status == "ok":
                    self.counters["completed"] += 1
                    if op.visible_ns is not None:
                        self.last_visible_utc = fmt_utc(self.clock.to_utc(op.visible_ns))
                elif op.status == "timeout":
                    self.counters["timeouts"] += 1
                elif op.status == "write_error":
                    self.counters["write_errors"] += 1

    def flush(self, final: bool = False) -> None:
        self._collect_done()
        if final:  # whatever is still in flight at exit is recorded (and counted) as timed out
            self._collect_done(self.tracker.expire_all())
        with self._done_lock:
            ops = list(self.done)
        self.store.put_text("latencies.csv", latencies_csv(ops, self.clock))
        self.store.put_text("rtt.csv", self.rtt.to_csv())
        self.store.put_text("events.csv", self.events.to_csv())

    def heartbeat(self) -> None:
        rtt = self.rtt.samples()
        ok = [s for s in rtt if s.ok]
        self.store.put_json(
            "status.json",
            {
                "state": self.state,
                "ts_utc": fmt_utc(self.clock.now_utc()),
                "phase": self.phase,
                "probing": self._probing.is_set(),
                "lakebase_connected": self.control.lakebase_connected,
                "control_seq": self.control.seq,
                **self.counters,
                "pending": self.tracker.pending_count(),
                "last_visible_utc": self.last_visible_utc,
                "polls": self.poller.polls,
                "rtt_samples_ok": len(ok),
                "rtt_samples_err": len(rtt) - len(ok),
                "rtt_last_ms": ok[-1].rtt_ms if ok else None,
                "reconnects_target": self.events.count("reconnect", "target"),
                "errors_target": self.events.count("error", "target"),
                "clock_anchor_utc": fmt_utc(self.clock.to_utc(self.clock.anchor_mono_ns)),
                "clock_drift_ms": round(self.clock.drift_ms(), 3),
                "harness_version": self.spec.harness_version or harness_version(),
                "error": self.error,
            },
        )

    # -- writer ------------------------------------------------------------------------------------
    def _writer_loop(self) -> None:
        writer = ProbeWriter(
            self.connect_source,
            self.clock,
            self.spec.run_id,
            self.spec.source.db_schema,
            self.spec.source.probe_table,
            self.spec.probe.payload_bytes,
        )
        interval = 1.0 / self.spec.probe.rate_per_s
        backoff = Backoff(initial_s=0.2, max_s=10)
        next_t = time.monotonic()
        while not self._stop_writer.is_set():
            failed = False
            req: _WriteRequest | None = None
            with self._write_lock:
                probing = self._probing.is_set() and not self._stop_writer.is_set()
                if probing:
                    op = self.tracker.next_op(self.phase)
                    try:
                        writer.write(op)
                        self.tracker.register(op)
                        self.counters["issued"] += 1
                        backoff.reset()
                    except Exception as exc:
                        self.tracker.write_failed(op, f"{type(exc).__name__}: {exc}")
                        self.counters["write_attempts_failed"] += 1
                        self.events.add(self.clock, "source", "error", f"probe write: {type(exc).__name__}: {exc}")
                        writer.reset()
                        failed = True
                elif not self._stop_writer.is_set():
                    req = self._next_warmup_request()
                    if req is not None:
                        try:
                            writer.write(req.op)
                            self.tracker.register(req.op)
                            self.counters["warmup_issued"] += 1
                        except Exception as exc:
                            req.error = f"{type(exc).__name__}: {exc}"
                            self.tracker.write_failed(req.op, req.error)
                            self.counters["warmup_write_attempts_failed"] += 1
                            self.events.add(self.clock, "source", "error", f"warm-up probe write: {req.error}")
                            writer.reset()
                        finally:
                            req.done.set()
            if not probing:
                if req is None:
                    self._stop_writer.wait(0.05)
                next_t = time.monotonic()
                continue
            if failed:
                self._stop_writer.wait(backoff.next())
                next_t = time.monotonic()
                continue
            next_t += interval
            delay = next_t - time.monotonic()
            if delay > 0:
                self._stop_writer.wait(delay)
            else:
                next_t = time.monotonic()
        writer.close()

    def _next_warmup_request(self) -> _WriteRequest | None:
        while True:
            try:
                req = self._warmup_q.get_nowait()
            except queue.Empty:
                return None
            if not req.cancelled:
                return req

    def _write_warmup(self, op: ProbeOp, timeout_s: float) -> str | None:
        """Have the writer thread write ``op`` now; returns None or the write error."""
        req = _WriteRequest(op)
        self._warmup_q.put(req)
        if req.done.wait(timeout_s):
            return req.error
        with self._write_lock:  # the writer checks ``cancelled`` under this lock, so it cannot write it later
            if req.done.is_set():
                return req.error
            req.cancelled = True
        return f"the probe writer did not take the write within {timeout_s:.0f}s (probing on, or the agent stopping)"

    # -- commands ----------------------------------------------------------------------------------
    def cmd_warmup(self, args: dict[str, Any]) -> dict[str, Any]:
        """Warm-up before the first measured profile: ``rows`` probe inserts through the normal probe path, each
        ``interval_s`` after the previous write and only once the previous row is visible in the target. Everything
        must finish within ``timeout_s`` of the start. Rows are labelled ``label`` and flagged warmup=1."""
        rows = int(args.get("rows", 3))
        interval = float(args.get("interval_s", 5.0))
        timeout = float(args.get("timeout_s", 600.0))
        label = str(args.get("label") or "warmup")
        poll = max(0.005, self.spec.probe.poll_interval_ms / 2000)
        started = fmt_utc(self.clock.now_utc())
        t0 = time.monotonic()
        deadline = t0 + timeout
        out: list[dict[str, Any]] = []
        failed_writes: list[str] = []
        error: str | None = None
        last_write: float | None = None

        def stopping() -> bool:
            return self._stop_writer.is_set()

        while len(out) < rows and error is None:
            if last_write is not None:
                while time.monotonic() < min(last_write + interval, deadline) and not stopping():
                    time.sleep(min(0.05, interval))
            if stopping():
                error = "the probe agent is stopping"
                break
            if time.monotonic() >= deadline:
                error = f"warm-up did not finish within {timeout:.0f}s ({len(out)} of {rows} rows visible)"
                break
            op = self.tracker.new_insert(label, warmup=True)
            err = self._write_warmup(op, max(1.0, deadline - time.monotonic()))
            if err is not None:
                failed_writes.append(err)
                time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
                continue  # retried with a new row until the deadline
            last_write = time.monotonic()
            while op.status == "pending" and time.monotonic() < deadline and not stopping():
                time.sleep(poll)
            if op.status != "ok":
                self._collect_done(self.tracker.expire_ids([op.probe_id]))
                error = (
                    f"warm-up probe {op.probe_id} (row {len(out) + 1} of {rows}) was not visible in the target "
                    f"within {timeout:.0f}s of the warm-up start"
                )
            out.append(self._warmup_row(op))
        lat = [r["latency_ms"] for r in out if r["status"] == "ok"]
        return {
            "complete": error is None and len(lat) == rows,
            "error": error,
            "rows_requested": rows,
            "rows": len(lat),
            "first_visible_ms": out[0]["latency_ms"] if out and out[0]["status"] == "ok" else None,
            "max_visible_ms": max(lat) if lat else None,
            "interval_s": interval,
            "timeout_s": timeout,
            "started_utc": started,
            "ended_utc": fmt_utc(self.clock.now_utc()),
            "elapsed_s": round(time.monotonic() - t0, 3),
            "write_attempts_failed": len(failed_writes),
            "write_errors": failed_writes[:10],
            "probes": out,
        }

    def _warmup_row(self, op: ProbeOp) -> dict[str, Any]:
        lat = op.latency_ms
        return {
            "probe_id": op.probe_id,
            "status": op.status,
            "commit_est_utc": fmt_utc(self.clock.to_utc(op.commit_est_ns)) if op.ack_ns else "",
            "visible_utc": fmt_utc(self.clock.to_utc(op.visible_ns)) if op.visible_ns is not None else "",
            "latency_ms": round(lat, 3) if lat is not None and op.status == "ok" else None,
        }

    def _connect_with_retry(self, deadline: float) -> tuple[Any, int, list[str], int, int]:
        attempts = 0
        errors: list[str] = []
        while True:
            attempts += 1
            c0 = self.clock.mono_ns()
            try:
                conn = self.connect_target()
                return conn, attempts, errors, c0, self.clock.mono_ns()
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {str(exc)[:200]}")
                self.events.add(self.clock, "coldstart", "error", errors[-1])
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)

    def cmd_raw_coldstart(self, args: dict[str, Any]) -> dict[str, Any]:
        timeout = float(args.get("timeout_s", 180))
        t0 = self.clock.mono_ns()
        conn, attempts, errors, c0, c1 = self._connect_with_retry(time.monotonic() + timeout)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchall()
            q1 = self.clock.mono_ns()
        finally:
            conn.close()
        return {
            "started_utc": fmt_utc(self.clock.to_utc(t0)),
            "total_ms": round((q1 - t0) / 1e6, 3),
            "connect_ms": round((c1 - c0) / 1e6, 3),
            "first_query_ms": round((q1 - c1) / 1e6, 3),
            "attempts": attempts,
            "errors": errors,
        }

    def cmd_e2e_coldstart(self, args: dict[str, Any]) -> dict[str, Any]:
        """Write one probe while the target is suspended, then (only after the commit) start polling."""
        timeout = float(args.get("timeout_s", 900))
        writer = ProbeWriter(
            self.connect_source,
            self.clock,
            self.spec.run_id,
            self.spec.source.db_schema,
            self.spec.source.probe_table,
            self.spec.probe.payload_bytes,
        )
        op = self.tracker.new_insert("coldstart")
        op.cold = True
        try:
            writer.write(op)
        finally:
            writer.close()
        self.tracker.register(op)
        self.counters["issued"] += 1
        deadline = time.monotonic() + timeout
        reconnects = 0
        connect_ms: float | None = None
        conn: Any = None
        table = pg_table(self.spec.target.db_schema, self.spec.target.probe_table)
        try:
            while time.monotonic() < deadline:
                if conn is None:
                    try:
                        c0 = self.clock.mono_ns()
                        conn = self.connect_target()
                        if connect_ms is None:
                            connect_ms = (self.clock.mono_ns() - c0) / 1e6
                    except Exception as exc:
                        reconnects += 1
                        self.events.add(self.clock, "coldstart", "error", f"{type(exc).__name__}: {exc}")
                        time.sleep(0.2)
                        continue
                try:
                    t0 = self.clock.mono_ns()
                    with conn.cursor() as cur:
                        cur.execute(f"SELECT probe_id, op_seq FROM {table} WHERE probe_id = %s", (op.probe_id,))
                        rows = cur.fetchall()
                    t1 = self.clock.mono_ns()
                except Exception as exc:
                    reconnects += 1
                    self.events.add(self.clock, "coldstart", "error", f"{type(exc).__name__}: {exc}")
                    try:
                        conn.close()
                    except Exception:  # noqa: S110
                        pass
                    conn = None
                    continue
                done = self.tracker.observe(
                    {int(r[0]): int(r[1]) for r in rows}, [op.probe_id], midpoint_ns(t0, t1), (t1 - t0) / 1e6
                )
                if done:
                    # observe() has already queued the op for take_done(); collecting from that queue records it
                    # exactly once. Passing ``done`` here as well wrote the row to latencies.csv twice (G1 D4/X1).
                    self._collect_done()
                    break
                time.sleep(self.spec.probe.poll_interval_ms / 1000)
        finally:
            if conn is not None:
                conn.close()
        lat = op.latency_ms
        return {
            "probe_id": op.probe_id,
            "commit_est_utc": fmt_utc(self.clock.to_utc(op.commit_est_ns)),
            "db_commit_utc": fmt_utc(op.db_commit_utc),
            "visible_utc": fmt_utc(self.clock.to_utc(op.visible_ns)) if op.visible_ns else "",
            "latency_ms": round(lat, 3) if lat is not None else None,
            "first_connect_ms": round(connect_ms, 3) if connect_ms is not None else None,
            "reconnects": reconnects,
            "timed_out": lat is None,
        }

    def cmd_watch_count(self, args: dict[str, Any]) -> dict[str, Any]:
        """Poll ``count(*)`` over a PK range until it satisfies ``mode`` (eq/ge/le) against ``expect``."""
        table_key = str(args.get("table", "orders"))
        tname = self.spec.target.orders_table if table_key == "orders" else self.spec.target.probe_table
        pk = "order_id" if table_key == "orders" else "probe_id"
        lo, hi, expect = int(args["lo"]), int(args["hi"]), int(args["expect"])
        mode = str(args.get("mode", "eq"))
        timeout = float(args.get("timeout_s", 1800))
        interval = float(args.get("interval_ms", 100)) / 1000
        sql = (
            f"SELECT count(*) FROM {pg_table(self.spec.target.db_schema, tname)} WHERE {pg_ident(pk)} BETWEEN %s AND %s"
        )

        def ok(n: int) -> bool:
            return n == expect if mode == "eq" else (n >= expect if mode == "ge" else n <= expect)

        deadline = time.monotonic() + timeout
        conn: Any = None
        polls = 0
        initial: int | None = None
        first_change: str = ""
        last = -1
        errors = 0
        started = fmt_utc(self.clock.now_utc())
        try:
            while time.monotonic() < deadline:
                try:
                    if conn is None:
                        conn = self.connect_target()
                    t0 = self.clock.mono_ns()
                    with conn.cursor() as cur:
                        cur.execute(sql, (lo, hi))
                        row = cur.fetchone()
                    t1 = self.clock.mono_ns()
                except Exception as exc:
                    errors += 1
                    self.events.add(self.clock, "watch", "error", f"{type(exc).__name__}: {exc}")
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:  # noqa: S110
                            pass
                    conn = None
                    time.sleep(0.5)
                    continue
                polls += 1
                n = int(row[0]) if row else 0
                if initial is None:
                    initial = n
                elif not first_change and n != initial:
                    first_change = fmt_utc(self.clock.to_utc(midpoint_ns(t0, t1)))
                last = n
                if ok(n):
                    return {
                        "satisfied": True,
                        "satisfied_utc": fmt_utc(self.clock.to_utc(midpoint_ns(t0, t1))),
                        "satisfied_on_first_poll": polls == 1,
                        "initial_count": initial,
                        "final_count": n,
                        "first_change_utc": first_change,
                        "polls": polls,
                        "errors": errors,
                        "started_utc": started,
                    }
                time.sleep(interval)
        finally:
            if conn is not None:
                conn.close()
        return {
            "satisfied": False,
            "satisfied_utc": "",
            "initial_count": initial,
            "final_count": last,
            "first_change_utc": first_change,
            "polls": polls,
            "errors": errors,
            "started_utc": started,
        }

    def cmd_expire_pending(self, args: dict[str, Any]) -> dict[str, Any]:
        """Record every in-flight probe as timed out (coordinator gave up draining before a reconcile)."""
        ops = self.tracker.expire_all()
        self._collect_done(ops)
        return {"expired": len(ops), "probe_ids": [o.probe_id for o in ops][:200]}

    def _command_loop(self) -> None:
        handlers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
            "raw_coldstart": self.cmd_raw_coldstart,
            "e2e_coldstart": self.cmd_e2e_coldstart,
            "watch_count": self.cmd_watch_count,
            "expire_pending": self.cmd_expire_pending,
            "warmup": self.cmd_warmup,
            "noop": lambda _a: {},
        }
        while True:
            cmd = self._cmd_q.get()
            if cmd is None:
                return
            started = fmt_utc(self.clock.now_utc())
            try:
                res = handlers[cmd.action](cmd.args)
                res = {"ok": True, **res}
            except Exception as exc:
                res = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
                self.events.add(self.clock, "command", "error", f"{cmd.id}: {res['error']}")
            res.update(
                {
                    "id": cmd.id,
                    "action": cmd.action,
                    "received_utc": started,
                    "finished_utc": fmt_utc(self.clock.now_utc()),
                }
            )
            self.store.put_json(f"results/{cmd.id}.json", res)

    # -- control -----------------------------------------------------------------------------------
    def _read_control(self) -> None:
        raw = self.store.get_json("control.json")
        if not isinstance(raw, dict):
            return
        ctl = Control.model_validate(raw)
        if ctl.seq == self.control.seq:
            return
        with self._write_lock:  # waits for an in-flight probe write, so the ack below is exact
            self.control = ctl
            self.phase = ctl.phase
            if ctl.probing and not ctl.stop:
                self._probing.set()
            else:
                self._probing.clear()
        self.poller.set_connected(ctl.lakebase_connected)
        for cmd in ctl.commands:
            if cmd.id not in self._executed:
                self._executed.add(cmd.id)
                self._cmd_q.put(cmd)
        if self.state in ("READY", "RUNNING", "DRAINING"):
            self.heartbeat()  # acknowledge the new control seq right away

    # -- main --------------------------------------------------------------------------------------
    def run(self) -> int:
        self.rtt = RttSampler(
            self.connect_source,
            self.clock,
            self.events,
            self.spec.probe.rtt_interval_ms,
            phase=lambda: self.phase,
        )
        self.poller = TargetPoller(
            self.connect_target,
            self.tracker,
            self.clock,
            self.events,
            self.spec.target.db_schema,
            self.spec.target.probe_table,
            self.spec.probe.poll_interval_ms,
        )
        threads: list[threading.Thread] = []
        try:
            self._resolve()
            self.heartbeat()
            self._read_control()
            # Preflight: one successful SELECT 1 through the tunnel and (unless told to stay away) one
            # successful Lakebase query before declaring READY.
            deadline = time.monotonic() + self.spec.ready_timeout_s
            while True:
                try:
                    self.rtt.sample_once()
                    break
                except Exception as exc:
                    self.events.add(self.clock, "rtt", "error", f"preflight: {type(exc).__name__}: {exc}")
                    self.rtt._close()
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(2)
            if self.control.lakebase_connected:
                while True:
                    try:
                        c = self.connect_target()
                        with c.cursor() as cur:
                            cur.execute("SELECT 1")
                        c.close()
                        break
                    except Exception as exc:
                        self.events.add(self.clock, "target", "error", f"preflight: {type(exc).__name__}: {exc}")
                        if time.monotonic() > deadline:
                            raise
                        time.sleep(2)
            self.rtt.start()
            self.poller.start()
            threads = [
                threading.Thread(target=self._writer_loop, name="probe-writer", daemon=True),
                threading.Thread(target=self._command_loop, name="commands", daemon=True),
            ]
            for t in threads:
                t.start()
            self.state = "READY"
            self.heartbeat()
            t_start = time.monotonic()
            last_flush = last_hb = time.monotonic()
            timeout_ns = int(self.spec.probe.timeout_s * 1e9)
            while True:
                self._read_control()
                self._collect_done(self.tracker.expire(self.clock.mono_ns(), timeout_ns))
                self._collect_done()
                now = time.monotonic()
                if self.state == "READY" and self._probing.is_set():
                    self.state = "RUNNING"
                if now - last_hb >= self.spec.heartbeat_s:
                    self.heartbeat()
                    last_hb = now
                if now - last_flush >= self.spec.flush_interval_s:
                    self.flush()
                    last_flush = now
                if self.control.stop or now - t_start > self.spec.max_runtime_s:
                    break
                time.sleep(self.spec.control_poll_s)
            # Stop: no new probes; drain what's in flight.
            self.state = "DRAINING"
            self._stop_writer.set()
            self._probing.clear()
            self.poller.set_connected(True)
            drain_deadline = time.monotonic() + self.spec.probe.drain_timeout_s
            while self.tracker.pending_count() and time.monotonic() < drain_deadline:
                self._collect_done()
                if time.monotonic() - last_hb >= self.spec.heartbeat_s:
                    self.heartbeat()
                    last_hb = time.monotonic()
                time.sleep(0.2)
            self._cmd_q.put(None)
            self.state = "DONE"
            return 0
        except Exception as exc:
            self.state = "FAILED"
            self.error = f"{type(exc).__name__}: {exc}"
            log.error("agent failed: %s\n%s", self.error, traceback.format_exc())
            return 1
        finally:
            self._stop_writer.set()
            self._cmd_q.put(None)
            for t in threads:
                t.join(timeout=15)
            self.poller.stop()
            self.rtt.stop()
            try:
                self.flush(final=True)
            finally:
                self.heartbeat()


def run_agent(
    session_uri: str,
    region: str | None = None,
    aws_profile: str | None = None,
    resolver: Resolver | None = None,
) -> int:
    from .session import open_store  # noqa: PLC0415

    store = open_store(session_uri, region=region, profile=aws_profile)
    raw = store.get_json("spec.json")
    if raw is None:
        raise SystemExit(f"no spec.json at {session_uri}")
    spec = AgentSpec.model_validate(raw)
    agent = ProbeAgent(
        store,
        spec,
        resolver=resolver or Resolver(env_file=None, region=region or spec.region, aws_profile=aws_profile),
    )
    return agent.run()
