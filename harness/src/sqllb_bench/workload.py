"""Workload generator (runs on the Mac, next to SQL Server).

Every operation is applied identically to every source database (bench_cdc and bench_ct): the same SQL text
with the same literal values, committed as one transaction per DB per tick. Rows/s targets are met by an
accumulator (ops due = rate x elapsed - issued), so a slow tick is caught up on the next one; the achieved
rate and its accuracy are written to workload.log.
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from .clock import fmt_mssql, fmt_utc, utcnow
from .config import Mix
from .db import drain_results
from .sqlident import mssql_table
from .stats import summarize

STATUSES = ("new", "paid", "packed", "shipped", "delivered", "cancelled", "returned")
LOYALTY = ("bronze", "silver", "gold", "platinum")
NOTES_ASCII = ("leave at door", "gift wrap", "call before delivery", "fragile", "priority", "repeat order")
NOTES_UNICODE = (
    "café crème",
    "Größe: XL – bitte prüfen",
    "東京都渋谷区 配達",
    "naïve façade ✓",
    "emoji 😀 order 🚚",
    "Ελληνικά παραγγελία",
    "zażółć gęślą jaźń",
    "שלום עולם",
    "O'Brien's order",  # embedded quote
)
INSERT_CHUNK = 1000  # SQL Server: max rows in one VALUES clause


@dataclass
class WOp:
    kind: str  # I | U | D
    order_id: int
    customer_id: int = 0
    status: str = "new"
    amount: Decimal = Decimal("0.00")
    note: str | None = None
    loyalty: str | None = None


class LiveSet:
    """O(1) add / remove / random choice over live order ids."""

    def __init__(self, ids: Sequence[int] = ()) -> None:
        self._items: list[int] = list(ids)
        self._pos: dict[int, int] = {v: i for i, v in enumerate(self._items)}

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, v: object) -> bool:
        return v in self._pos

    def add(self, v: int) -> None:
        if v not in self._pos:
            self._pos[v] = len(self._items)
            self._items.append(v)

    def remove(self, v: int) -> None:
        i = self._pos.pop(v)
        last = self._items.pop()
        if i < len(self._items):
            self._items[i] = last
            self._pos[last] = i

    def choice(self, rng: random.Random) -> int:
        return self._items[rng.randrange(len(self._items))]


class OpGenerator:
    def __init__(self, rng: random.Random, live: LiveSet, next_id: int, mix: Mix, note_unicode: bool = True) -> None:
        self.rng = rng
        self.live = live
        self.next_id = next_id
        self.mix = mix
        self.note_unicode = note_unicode
        self.use_loyalty = False

    def _values(self, op: WOp) -> WOp:
        r = self.rng
        op.customer_id = r.randint(1, 100_000)
        op.status = r.choice(STATUSES)
        op.amount = Decimal(r.randint(1, 9_999_999)) / Decimal(100)
        roll = r.random()
        if roll < 0.2:
            op.note = None
        elif roll < 0.6 or not self.note_unicode:
            op.note = r.choice(NOTES_ASCII)
        else:
            op.note = r.choice(NOTES_UNICODE)
        if self.use_loyalty:
            op.loyalty = None if r.random() < 0.25 else r.choice(LOYALTY)
        return op

    def pick_kind(self) -> str:
        total = self.mix.insert + self.mix.update + self.mix.delete
        x = self.rng.random() * total
        if x < self.mix.insert:
            return "I"
        if x < self.mix.insert + self.mix.update:
            return "U"
        return "D"

    def make(self, n: int) -> list[WOp]:
        """n ops with the configured I/U/D mix. U/D become I when there is no live row; a row is touched at
        most once per batch so that grouping inserts, then updates, then deletes preserves the final state."""
        ops: list[WOp] = []
        touched: set[int] = set()
        for _ in range(n):
            kind = self.pick_kind()
            if kind != "I":
                cand = None
                for _try in range(4):
                    if len(self.live) == 0:
                        break
                    c = self.live.choice(self.rng)
                    if c not in touched:
                        cand = c
                        break
                if cand is None:
                    kind = "I"
                else:
                    touched.add(cand)
                    if kind == "U":
                        ops.append(self._values(WOp("U", cand)))
                    else:
                        self.live.remove(cand)
                        ops.append(WOp("D", cand))
                    continue
            oid = self.next_id
            self.next_id += 1
            touched.add(oid)
            self.live.add(oid)
            ops.append(self._values(WOp("I", oid)))
        return ops

    def hot_updates(self, n: int, hot_ids: Sequence[int]) -> list[WOp]:
        """n updates spread over the hot rows (several updates to the same row in one txn are fine)."""
        return [self._values(WOp("U", hot_ids[self.rng.randrange(len(hot_ids))])) for _ in range(n)]


def build_batch(
    ops: Sequence[WOp],
    schema: str,
    table: str,
    updated_utc: datetime,
    use_loyalty: bool,
) -> tuple[str, tuple[Any, ...]]:
    """One transaction: inserts (chunked multi-row VALUES), then updates in op order, then deletes."""
    t = mssql_table(schema, table)
    ts = fmt_mssql(updated_utc)
    parts: list[str] = ["SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRAN;"]
    params: list[Any] = []
    ins = [o for o in ops if o.kind == "I"]
    upd = [o for o in ops if o.kind == "U"]
    dels = [o for o in ops if o.kind == "D"]
    cols = "order_id, customer_id, status, amount, note, version, updated_utc" + (
        ", loyalty_tier" if use_loyalty else ""
    )
    for i in range(0, len(ins), INSERT_CHUNK):
        chunk = ins[i : i + INSERT_CHUNK]
        row = "(%d, %d, %s, %s, %s, 1, CAST(%s AS datetime2(7))" + (", %s)" if use_loyalty else ")")
        parts.append(f"INSERT INTO {t} ({cols}) VALUES " + ", ".join([row] * len(chunk)) + ";")
        for o in chunk:
            params += [o.order_id, o.customer_id, o.status, o.amount, o.note, ts]
            if use_loyalty:
                params.append(o.loyalty)
    for o in upd:
        set_l = ", loyalty_tier = %s" if use_loyalty else ""
        parts.append(
            f"UPDATE {t} SET customer_id = %d, status = %s, amount = %s, note = %s, version = version + 1, "
            f"updated_utc = CAST(%s AS datetime2(7)){set_l} WHERE order_id = %d;"
        )
        params += [o.customer_id, o.status, o.amount, o.note, ts]
        if use_loyalty:
            params.append(o.loyalty)
        params.append(o.order_id)
    for i in range(0, len(dels), INSERT_CHUNK):
        chunk = dels[i : i + INSERT_CHUNK]
        parts.append(f"DELETE FROM {t} WHERE order_id IN ({', '.join(str(int(o.order_id)) for o in chunk)});")
    parts.append("COMMIT TRAN;")
    return "\n".join(parts), tuple(params)


def generated_insert_sql(
    schema: str,
    table: str,
    first_id: int,
    rows: int,
    updated_utc: datetime,
    tag: str,
) -> str:
    """Server-side generated multi-row insert (burst / delete seeding): identical rows in every DB, fast,
    and no 50k-row SQL text. Deterministic values derived from the row number."""
    t = mssql_table(schema, table)
    if not tag.isalnum():
        raise ValueError("tag must be alphanumeric")
    return (
        "SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRAN;\n"
        f"WITH n AS (SELECT TOP ({int(rows)}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i "
        "FROM sys.all_columns a CROSS JOIN sys.all_columns b)\n"
        f"INSERT INTO {t} (order_id, customer_id, status, amount, note, version, updated_utc)\n"
        f"SELECT {int(first_id)} + i, CAST(1 + (i * 7919) % 100000 AS int), "
        "CASE i % 4 WHEN 0 THEN 'new' WHEN 1 THEN 'paid' WHEN 2 THEN 'shipped' ELSE 'packed' END, "
        "CAST(((i * 131) % 1000000) / 100.0 AS decimal(12,2)), "
        f"CASE WHEN i % 5 = 0 THEN NULL ELSE N'{tag} ' + CONVERT(nvarchar(20), i) + N' – café' END, "
        f"1, CAST('{fmt_mssql(updated_utc)}' AS datetime2(7)) FROM n;\n"
        "COMMIT TRAN;"
    )


@dataclass
class PhaseStats:
    label: str
    target_rate: float
    duration_s: float
    ops: int = 0
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    txns: int = 0
    txn_ms: list[float] = field(default_factory=list)
    started_utc: str = ""
    ended_utc: str = ""

    @property
    def achieved_rate(self) -> float:
        return self.ops / self.duration_s if self.duration_s > 0 else 0.0

    def summary(self) -> dict[str, Any]:
        tx = summarize(self.txn_ms)
        acc = (self.achieved_rate / self.target_rate * 100.0) if self.target_rate else None
        return {
            "label": self.label,
            "target_rows_s": self.target_rate,
            "achieved_rows_s": round(self.achieved_rate, 2),
            "rate_accuracy_pct": round(acc, 2) if acc is not None else None,
            "duration_s": round(self.duration_s, 2),
            "ops": self.ops,
            "inserts": self.inserts,
            "updates": self.updates,
            "deletes": self.deletes,
            "txns": self.txns,
            "txn_ms_p50": tx["p50"],
            "txn_ms_p99": tx["p99"],
            "started_utc": self.started_utc,
            "ended_utc": self.ended_utc,
        }


class SourceWriters:
    """One autocommit connection per source DB; each batch is sent to all DBs in parallel."""

    def __init__(self, connects: dict[str, Callable[[], Any]]) -> None:
        self._connects = connects
        self._conns: dict[str, Any] = {}
        self._pool = ThreadPoolExecutor(max_workers=max(1, len(connects)), thread_name_prefix="srcw")

    @property
    def databases(self) -> list[str]:
        return list(self._connects)

    def _conn(self, db: str) -> Any:
        if db not in self._conns:
            self._conns[db] = self._connects[db]()
        return self._conns[db]

    def _exec_one(self, db: str, sql: str, params: tuple[Any, ...] | None, fetch: bool) -> tuple[float, list[Any]]:
        conn = self._conn(db)
        cur = conn.cursor()
        t0 = time.perf_counter()
        try:
            if params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            rows = cur.fetchall() if fetch else []
            drain_results(cur)
        except Exception:
            try:
                conn.close()
            finally:
                self._conns.pop(db, None)
            raise
        return (time.perf_counter() - t0) * 1000.0, rows

    def execute(
        self,
        sql: str,
        params: tuple[Any, ...] | None = None,
        fetch: bool = False,
    ) -> dict[str, tuple[float, list[Any]]]:
        futs = {db: self._pool.submit(self._exec_one, db, sql, params, fetch) for db in self._connects}
        return {db: f.result() for db, f in futs.items()}

    def execute_each(self, batches: dict[str, tuple[str, tuple[Any, ...]]]) -> dict[str, tuple[float, list[Any]]]:
        """A different statement per DB (only used while a schema change exists on one DB)."""
        futs = {db: self._pool.submit(self._exec_one, db, sql, params, False) for db, (sql, params) in batches.items()}
        return {db: f.result() for db, f in futs.items()}

    def query_one(self, db: str, sql: str) -> list[Any]:
        _ms, rows = self._exec_one(db, sql, None, True)
        return rows

    def close(self) -> None:
        for c in self._conns.values():
            try:
                c.close()
            except Exception:  # noqa: S110
                pass
        self._conns.clear()
        self._pool.shutdown(wait=False)


class WorkloadLog:
    def __init__(self, path: Path | None) -> None:
        self.path = path
        self._lock = threading.Lock()
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, msg: str) -> None:
        line = f"{fmt_utc(utcnow())} {msg}\n"
        with self._lock:
            if self.path:
                with self.path.open("a", encoding="utf-8") as fh:
                    fh.write(line)


class Workload:
    def __init__(
        self,
        writers: SourceWriters,
        *,
        schema: str = "dbo",
        table: str = "orders",
        batch_interval_ms: int = 50,
        seed: int = 1,
        note_unicode: bool = True,
        log: WorkloadLog | None = None,
        mix: Mix | None = None,
    ) -> None:
        self.writers = writers
        self.schema = schema
        self.table = table
        self.tick_s = batch_interval_ms / 1000.0
        self.rng = random.Random(seed)  # noqa: S311 - workload data, not crypto
        self.log = log or WorkloadLog(None)
        self.gen = OpGenerator(self.rng, LiveSet(), 1, mix or Mix(), note_unicode)
        self.total_changes = 0
        self.touch_floor: int | None = None  # set by init_state
        self.loyalty_dbs: set[str] = set()
        self._initialized = False

    # -- state -------------------------------------------------------------------------------------
    def init_state(self) -> None:
        t = mssql_table(self.schema, self.table)
        id_sets: list[set[int]] = []
        max_id = 0
        for db in self.writers.databases:
            rows = self.writers.query_one(db, f"SELECT order_id FROM {t}")
            ids = {int(r[0]) for r in rows}
            id_sets.append(ids)
            max_id = max(max_id, max(ids) if ids else 0)
        common = set.intersection(*id_sets) if id_sets else set()
        if id_sets and any(s != common for s in id_sets):
            self.log.write(
                f"WARN source DBs differ: sizes={[len(s) for s in id_sets]} common={len(common)}; "
                "only common ids are updated/deleted"
            )
        self.gen.live = LiveSet(sorted(common))
        self.gen.next_id = max_id + 1
        # Every op this workload issues touches an id in its initial live set or a new id (>= next_id), so rows
        # below this floor were never written by it (the reconciler reports their mismatches as pre-existing).
        self.touch_floor = min([self.gen.next_id, *common])
        self.loyalty_dbs = {db for db in self.writers.databases if self.has_column("loyalty_tier", db)}
        self.gen.use_loyalty = bool(self.loyalty_dbs)
        self._initialized = True
        self.log.write(
            f"init live_rows={len(common)} next_order_id={self.gen.next_id} touch_floor={self.touch_floor} "
            f"loyalty_tier_on={sorted(self.loyalty_dbs)} dbs={self.writers.databases}"
        )

    def has_column(self, column: str, db: str | None = None) -> bool:
        """True if ``column`` exists on the table in ``db`` (or in every source DB when db is None)."""
        found = []
        for d in [db] if db else self.writers.databases:
            rows = self.writers.query_one(
                d,
                f"SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID(N'{self.schema}.{self.table}') "
                f"AND name = N'{column}'",
            )
            found.append(int(rows[0][0]) > 0)
        return all(found)

    def enable_loyalty(self, dbs: set[str]) -> None:
        """Start writing loyalty_tier on these DBs (after the harness hook added the column there)."""
        self.loyalty_dbs = set(dbs)
        self.gen.use_loyalty = bool(dbs)
        self.log.write(f"schema-change: writing loyalty_tier on {sorted(dbs)}")

    def disable_loyalty(self) -> None:
        self.loyalty_dbs = set()
        self.gen.use_loyalty = False

    def reserve_ids(self, n: int) -> tuple[int, int]:
        lo = self.gen.next_id
        self.gen.next_id += n
        return lo, lo + n - 1

    # -- rate-controlled phases ---------------------------------------------------------------------
    def _apply(self, ops: list[WOp], st: PhaseStats) -> None:
        now = datetime.now(UTC)
        if self.loyalty_dbs:
            # Same operations and values everywhere; the new column is only written where it exists.
            res = self.writers.execute_each(
                {
                    db: build_batch(ops, self.schema, self.table, now, db in self.loyalty_dbs)
                    for db in self.writers.databases
                }
            )
        else:
            sql, params = build_batch(ops, self.schema, self.table, now, False)
            res = self.writers.execute(sql, params)
        st.txns += 1
        st.txn_ms.append(max(ms for ms, _ in res.values()))
        st.ops += len(ops)
        for o in ops:
            if o.kind == "I":
                st.inserts += 1
            elif o.kind == "U":
                st.updates += 1
            else:
                st.deletes += 1
        self.total_changes += len(ops)

    def run_rate(
        self,
        label: str,
        rate: float,
        duration_s: float,
        *,
        hot_ids: Sequence[int] | None = None,
        stop: threading.Event | None = None,
        mix: Mix | None = None,
    ) -> PhaseStats:
        if not self._initialized:
            self.init_state()
        if mix is not None:
            self.gen.mix = mix
        st = PhaseStats(label, rate, 0.0, started_utc=fmt_utc(utcnow()))
        self.log.write(
            f"phase-start label={label} target_rows_s={rate} duration_s={duration_s} "
            f"mix={self.gen.mix.insert}/{self.gen.mix.update}/{self.gen.mix.delete}"
            + (f" hot_rows={len(hot_ids)}" if hot_ids else "")
        )
        start = time.monotonic()
        issued = 0
        sec_mark = 0
        sec_ops = 0
        sec_tx = 0
        while True:
            el = time.monotonic() - start
            stopping = el >= duration_s or (stop is not None and stop.is_set())
            due = int(rate * min(el, duration_s)) - issued
            if due > 0:
                ops = self.gen.hot_updates(due, hot_ids) if hot_ids else self.gen.make(due)
                self._apply(ops, st)
                issued += due
                sec_ops += due
                sec_tx += 1
            cur_sec = int(time.monotonic() - start)
            if cur_sec > sec_mark:
                self.log.write(
                    f"rate label={label} sec={sec_mark} ops={sec_ops} txns={sec_tx} "
                    f"behind={max(0, int(rate * (time.monotonic() - start)) - issued)}"
                )
                sec_mark, sec_ops, sec_tx = cur_sec, 0, 0
            if stopping:
                break
            next_tick = start + (int((time.monotonic() - start) / self.tick_s) + 1) * self.tick_s
            time.sleep(max(0.0, next_tick - time.monotonic()))
        st.duration_s = time.monotonic() - start
        st.ended_utc = fmt_utc(utcnow())
        self.log.write("phase-end " + " ".join(f"{k}={v}" for k, v in st.summary().items()))
        return st

    def start_background(
        self,
        label: str,
        rate: float,
        duration_s: float,
        *,
        mix: Mix | None = None,
    ) -> BackgroundWorkload:
        bg = BackgroundWorkload(self, label, rate, duration_s, mix)
        bg.start()
        return bg

    # -- one-shot operations ------------------------------------------------------------------------
    def burst(self, rows: int, tag: str = "burst") -> dict[str, Any]:
        if not self._initialized:
            self.init_state()
        lo, _hi = self.reserve_ids(rows)
        return self.burst_range(lo, rows, tag)

    def burst_range(self, lo: int, rows: int, tag: str = "burst") -> dict[str, Any]:
        """All rows (ids lo..lo+rows-1, already reserved) in one transaction per DB."""
        hi = lo + rows - 1
        sql = generated_insert_sql(self.schema, self.table, lo, rows, datetime.now(UTC), tag)
        t_send = utcnow()
        res = self.writers.execute(sql)
        t_ack = utcnow()
        for oid in range(lo, hi + 1):
            self.gen.live.add(oid)
        self.total_changes += rows
        out = {
            "lo": lo,
            "hi": hi,
            "rows": rows,
            "send_utc": fmt_utc(t_send),
            "ack_utc": fmt_utc(t_ack),
            "txn_ms": {db: round(ms, 1) for db, (ms, _) in res.items()},
        }
        self.log.write(f"burst rows={rows} lo={lo} hi={hi} txn_ms={out['txn_ms']}")
        return out

    def delete_range(self, lo: int, hi: int, batch: int) -> dict[str, Any]:
        t = mssql_table(self.schema, self.table)
        t0 = time.monotonic()
        first_send = utcnow()
        txns = 0
        for a in range(lo, hi + 1, batch):
            b = min(hi, a + batch - 1)
            self.writers.execute(
                f"SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRAN; DELETE FROM {t} WHERE order_id BETWEEN {int(a)} "
                f"AND {int(b)}; COMMIT TRAN;"
            )
            txns += 1
            for oid in range(a, b + 1):
                if oid in self.gen.live:
                    self.gen.live.remove(oid)
        last_ack = utcnow()
        n = hi - lo + 1
        self.total_changes += n
        out = {
            "lo": lo,
            "hi": hi,
            "rows": n,
            "txns": txns,
            "first_send_utc": fmt_utc(first_send),
            "last_ack_utc": fmt_utc(last_ack),
            "elapsed_s": round(time.monotonic() - t0, 3),
        }
        self.log.write(f"deletes rows={n} lo={lo} hi={hi} txns={txns} elapsed_s={out['elapsed_s']}")
        return out

    def ensure_rows(self, ids: Sequence[int]) -> None:
        """Insert the given ids if missing (hot rows)."""
        missing = [i for i in ids if i not in self.gen.live]
        if not missing:
            return
        ops = [self.gen._values(WOp("I", i)) for i in missing]
        st = PhaseStats("ensure", 0, 0)
        self._apply(ops, st)
        for i in missing:
            self.gen.live.add(i)


class BackgroundWorkload:
    def __init__(self, wl: Workload, label: str, rate: float, duration_s: float, mix: Mix | None) -> None:
        self.wl = wl
        self.label = label
        self.rate = rate
        self.duration_s = duration_s
        self.mix = mix
        self.stop_event = threading.Event()
        self.result: PhaseStats | None = None
        self.error: BaseException | None = None
        self._t = threading.Thread(target=self._run, name=f"workload-{label}", daemon=True)

    def _run(self) -> None:
        try:
            self.result = self.wl.run_rate(self.label, self.rate, self.duration_s, stop=self.stop_event, mix=self.mix)
        except BaseException as exc:
            self.error = exc

    def start(self) -> None:
        self._t.start()

    def stop(self, timeout: float = 60) -> PhaseStats:
        self.stop_event.set()
        self._t.join(timeout)
        if self.error:
            raise self.error
        assert self.result is not None
        return self.result

    def alive(self) -> bool:
        return self._t.is_alive()
