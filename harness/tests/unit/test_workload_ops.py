from __future__ import annotations

import random
from collections import Counter
from datetime import UTC, datetime

from sqllb_bench.config import Mix
from sqllb_bench.workload import INSERT_CHUNK, LiveSet, OpGenerator, PhaseStats, build_batch, generated_insert_sql


def test_liveset_add_remove_choice() -> None:
    s = LiveSet([1, 2, 3])
    s.remove(2)
    s.add(4)
    s.add(4)
    assert len(s) == 3 and 2 not in s and 4 in s
    rng = random.Random(1)
    assert {s.choice(rng) for _ in range(200)} == {1, 3, 4}


def test_mix_ratio_and_single_touch_per_batch() -> None:
    gen = OpGenerator(random.Random(7), LiveSet(range(1, 100_001)), 100_001, Mix(insert=60, update=30, delete=10))
    kinds: Counter[str] = Counter()
    for _ in range(200):
        ops = gen.make(50)
        ids = [o.order_id for o in ops]
        assert len(ids) == len(set(ids))  # a row is touched at most once per batch
        kinds.update(o.kind for o in ops)
    total = sum(kinds.values())
    assert abs(kinds["I"] / total - 0.6) < 0.03
    assert abs(kinds["U"] / total - 0.3) < 0.03
    assert abs(kinds["D"] / total - 0.1) < 0.02


def test_updates_fall_back_to_inserts_when_empty() -> None:
    gen = OpGenerator(random.Random(1), LiveSet(), 1, Mix(insert=0, update=1, delete=1))
    ops = gen.make(5)
    assert ops[0].kind == "I"  # nothing to update at first
    assert len(gen.live) >= 1


def test_generator_is_deterministic_per_seed() -> None:
    def run() -> list[tuple[str, int, str | None]]:
        g = OpGenerator(random.Random(42), LiveSet(range(1, 1000)), 1000, Mix())
        return [(o.kind, o.order_id, o.note) for o in g.make(500)]

    assert run() == run()


def test_build_batch_structure_and_params() -> None:
    gen = OpGenerator(random.Random(3), LiveSet(range(1, 5000)), 5000, Mix())
    ops = gen.make(2500)
    sql, params = build_batch(ops, "dbo", "orders", datetime(2026, 12, 23, tzinfo=UTC), use_loyalty=False)
    n_ins = sum(1 for o in ops if o.kind == "I")
    n_upd = sum(1 for o in ops if o.kind == "U")
    assert sql.startswith("SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRAN;") and sql.endswith("COMMIT TRAN;")
    assert sql.count("INSERT INTO [dbo].[orders]") == -(-n_ins // INSERT_CHUNK)
    assert sql.count("UPDATE [dbo].[orders]") == n_upd
    assert len(params) == n_ins * 6 + n_upd * 6
    assert sql.count("%") == len(params)  # every placeholder has a parameter
    # inserts come before updates, deletes last
    assert sql.index("INSERT") < sql.index("UPDATE") < sql.rindex("DELETE")
    sql2, params2 = build_batch(ops, "dbo", "orders", datetime(2026, 12, 23, tzinfo=UTC), use_loyalty=True)
    assert "loyalty_tier" in sql2 and len(params2) == n_ins * 7 + n_upd * 7


def test_generated_insert_is_deterministic_and_unparameterised() -> None:
    a = generated_insert_sql("dbo", "orders", 1000, 50_000, datetime(2026, 12, 23, tzinfo=UTC), "burst")
    assert a == generated_insert_sql("dbo", "orders", 1000, 50_000, datetime(2026, 12, 23, tzinfo=UTC), "burst")
    assert "TOP (50000)" in a and "%%" not in a and "1000 + i" in a


def test_phase_stats_accuracy() -> None:
    st = PhaseStats("steady_100", 100.0, 10.0, ops=990, txns=200, txn_ms=[1.0, 2.0, 3.0])
    s = st.summary()
    assert s["achieved_rows_s"] == 99.0 and s["rate_accuracy_pct"] == 99.0 and s["txn_ms_p50"] == 2.0
