from __future__ import annotations

import csv
import io

from sqllb_bench.clock import HarnessClock
from sqllb_bench.probe import LATENCY_COLUMNS, Op, ProbeOp, ProbeTracker, latencies_csv


def _commit(tr: ProbeTracker, op: ProbeOp, send: int, ack: int) -> ProbeOp:
    op.send_ns, op.ack_ns = send, ack
    tr.register(op)
    return op


def test_insert_visible_when_row_appears() -> None:
    tr = ProbeTracker(id_base=100, op_cycle="I")
    op = _commit(tr, tr.next_op("p"), 0, 200)
    assert op.op is Op.INSERT and op.probe_id == 100
    assert tr.observe({}, [100], 300, 1.0) == []  # not there yet
    done = tr.observe({100: 0}, [100], 1_100, 1.0)
    assert done == [op] and op.status == "ok"
    assert op.latency_ms == (1_100 - 100) / 1e6
    assert tr.pending_count() == 0


def test_update_needs_new_op_seq_and_delete_needs_absence() -> None:
    tr = ProbeTracker(id_base=1, op_cycle="IUD")
    ins = _commit(tr, tr.next_op("p"), 0, 10)
    tr.observe({1: 0}, [1], 20, 1.0)
    upd = tr.next_op("p")
    assert upd.op is Op.UPDATE and upd.probe_id == 1 and upd.op_seq == 1
    _commit(tr, upd, 30, 40)
    assert tr.observe({1: 0}, [1], 50, 1.0) == []  # old op_seq still visible: not yet
    assert tr.observe({1: 1}, [1], 60, 1.0) == [upd]
    dele = tr.next_op("p")
    assert dele.op is Op.DELETE and dele.probe_id == 1
    _commit(tr, dele, 70, 80)
    assert tr.observe({1: 1}, [1], 90, 1.0) == []  # still there
    assert tr.observe({}, [1], 100, 1.0) == [dele]
    assert ins.status == upd.status == dele.status == "ok"


def test_update_delete_only_on_observed_rows() -> None:
    tr = ProbeTracker(id_base=1, op_cycle="IUD")
    _commit(tr, tr.next_op("p"), 0, 10)  # insert 1, not observed yet
    op2 = tr.next_op("p")  # wants U, but no observed row -> falls back to insert
    assert op2.op is Op.INSERT and op2.probe_id == 2
    _commit(tr, op2, 10, 20)
    op3 = tr.next_op("p")  # wants D, still nothing observed
    assert op3.op is Op.INSERT


def test_ops_registered_after_poll_are_not_judged() -> None:
    tr = ProbeTracker(id_base=1, op_cycle="I")
    _commit(tr, tr.next_op("p"), 0, 10)
    # a delete-style "absent" snapshot must not complete an op that was not part of the poll
    assert tr.observe({}, [], 20, 1.0) == []
    assert tr.pending_count() == 1


def test_timeouts_and_write_errors_taint_rows() -> None:
    tr = ProbeTracker(id_base=1, op_cycle="IU")
    a = _commit(tr, tr.next_op("p"), 0, 10)
    expired = tr.expire(now_ns=10 + 5_000, timeout_ns=1_000)
    assert expired == [a] and a.status == "timeout"
    nxt = tr.next_op("p")  # row 1 is tainted, so the U falls back to an insert
    assert nxt.op is Op.INSERT and nxt.probe_id == 2
    tr.write_failed(nxt, "boom")
    assert nxt.status == "write_error"
    done = tr.take_done()
    assert [o.status for o in done] == ["write_error"]  # expired ops are returned by expire(), not queued twice
    assert tr.take_done() == []
    c = _commit(tr, tr.new_insert("p"), 20, 30)
    assert tr.expire_all() == [c] and c.status == "timeout"
    assert tr.take_done() == [] and tr.pending_count() == 0


def test_latencies_csv_contract_columns_first() -> None:
    clock = HarnessClock(anchor_wall_ns=1_766_000_000_000_000_000, anchor_mono_ns=0)
    tr = ProbeTracker(id_base=7, op_cycle="I")
    op = _commit(tr, tr.next_op("idle"), 1_000_000, 301_000_000)
    tr.observe({7: 0}, [7], 1_151_000_000, 1.5)
    text = latencies_csv([op], clock)
    rows = list(csv.DictReader(io.StringIO(text)))
    header = text.splitlines()[0].split(",")
    assert header[:6] == ["probe_id", "profile", "op", "commit_est_utc", "visible_utc", "latency_ms"]
    assert header == LATENCY_COLUMNS
    r = rows[0]
    assert r["probe_id"] == "7" and r["profile"] == "idle" and r["op"] == "insert"
    assert float(r["latency_ms"]) == 1000.0  # visible 1151 ms - midpoint 151 ms
    assert float(r["write_rtt_ms"]) == 300.0
    assert r["status"] == "ok" and r["cold"] == "0"


def test_warmup_ops_flagged_left_to_the_warmup_and_never_reused() -> None:
    tr = ProbeTracker(id_base=1, op_cycle="IUD")
    w = _commit(tr, tr.new_insert("warmup", warmup=True), 0, 10)
    assert w.warmup and w.op is Op.INSERT and w.profile == "warmup"
    # the generic probe timeout does not expire a warm-up op (the warm-up has its own bound) ...
    assert tr.expire(10**15, 1) == [] and tr.pending_count() == 1
    tr.observe({1: 0}, [1], 1_000, 1.0)
    assert w.status == "ok"
    # ... and the measured I/U/D cycle never updates or deletes a warm-up row
    ops = [_commit(tr, tr.next_op("steady"), 100 * i, 100 * i + 5) for i in range(1, 4)]
    assert [o.op for o in ops] == [Op.INSERT, Op.INSERT, Op.INSERT] and all(o.probe_id != 1 for o in ops)
    # expire_ids times out exactly the given in-flight ops
    w2 = _commit(tr, tr.new_insert("warmup", warmup=True), 1_000, 1_010)
    assert tr.expire_ids([w2.probe_id, 999]) == [w2] and w2.status == "timeout"
    assert w2.probe_id not in tr.pending_ids()
    rows = list(csv.DictReader(io.StringIO(latencies_csv([w, ops[0]], HarnessClock.create()))))
    assert LATENCY_COLUMNS[-1] == "warmup" and [r["warmup"] for r in rows] == ["1", "0"]
