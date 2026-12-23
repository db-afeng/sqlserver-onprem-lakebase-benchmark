# D5 smoke evidence, 2026-12-23

**Capture-mode caveat.** From about 04:06:30Z, the X3 (DMS) build put a transactional-replication publication on `bench_cdc`. Its Log Reader Agent then fed the CDC change tables at a fixed 5 s polling interval, and `cdc.bench_cdc_capture` no longer existed (see `.polly/research/sqlserver-repl-impact.md`). **Every source-side measurement below (04:18–04:31Z) ran under Log Reader Agent capture, not the CDC capture job.** The effective cadence was the same (5 s). Re-measurements after the capture job was restored are in the section at the end, if present.

Files:
- `synthetic-20261223T040156Z.json`: events written straight to Zerobus (no SQL Server, no Debezium), I/U/D × 3 × 2 tables. Its `commit` is the event build time, which includes ~2.5–4.5 s of per-call stream open, so the Zerobus hop is overstated.
- `source-20261223T041953Z.json`: the real path. I/U/D × 5 × 2 tables (10 rows, 30 row-ops) as `bench_writer`, with per-sample hop timestamps.
- `resume-proof.log`, `resume-proof-writes.json`: `control.sh stop` → 6 changes written while stopped → `control.sh start` → caught up, then reconcile.
- `replay-test.jsonl`: at-least-once replay (duplicate) test through Zerobus.

## Initial snapshot (first start, 04:18Z)
`snapshot.mode=initial`. Debezium snapshotted `dbo.probe` (3 rows written by other builds) and `dbo.orders` (0 rows) in under 1 s. Connector start to "Starting streaming" took ~17 s, mostly reading the schema of every bench_cdc table into the schema history. The rows landed as `cdc_op='r'` and reached Lakebase. A row inserted during the snapshot was streamed as `c`. Later starts resume from the EFS offsets: "Found previous partition offset … commit_lsn=0000002e:00002080:0004" and "A previous offset indicating a completed snapshot has been found", with no re-snapshot.

## Source smoke (Log Reader Agent capture, 5 s), ms
| table.op | n visible | e2e min | e2e p50 | e2e max | commit→source.ts_ms | →Debezium | →Zerobus landing commit | →AUTO CDC target commit | →Lakebase visible |
|---|---|---|---|---|---|---|---|---|---|
| probe.insert | 5/5 | 19040 | 21068 | 22080 | -2 | 3044 | 4345 | 8571 | 5105 |
| probe.update | 5/5 | 13418 | 15442 | 20890 | -2 | 3112 | 4214 | 5500 | 2617 |
| probe.delete | 5/5 | 12299 | 14331 | 19387 | -3 | 3106 | 4170 | 5504 | 1555 |
| orders.insert | 5/5 | 13833 | 15853 | 17878 | -2 | 3045 | 6002 | 5912 | 1907 |
| orders.update | 5/5 | 17624 | 19556 | 20575 | -2 | 3108 | 685 | 11028 | 4827 |
| orders.delete | 5/5 | 11986 | 14018 | 19084 | 0 | 3096 | 718 | 7955 | 2246 |

The hop columns are medians.
- **commit → source.ts_ms:** `source.ts_ms` is the commit time from `cdc.lsn_time_mapping`, so this column is a clock sanity check, about 0.
- **→ Debezium:** 1–5 s. The 5 s capture cadence dominates it, plus the 250 ms poll and the ~170 ms tunnel RTT.
- **→ Zerobus landing commit:** 0.6–6 s. This is Zerobus durable-to-Delta materialization.
- **→ AUTO CDC target:** 5.5–12 s. The serverless continuous trigger at its default interval, plus the commit.
- **→ Lakebase:** 1.5–5 s. The Continuous synced table.

Deletes were verified explicitly: each deleted key disappeared from Lakebase (`bench.probe` / `bench.orders`).

Reconcile after the smoke: probe 4/4 and orders 1/1, with no missing, extra or different rows. The comparison covers every column, with timestamps at µs, numeric, and Unicode `note`.

## Stop/start without data loss (04:22–04:27Z)
- `stop` took 33 s, and `status` then reported stopped (exit 3).
- 6 changes on 4 rows were written while stopped: 3 order inserts, 1 update, 1 delete, and 1 probe insert. None were visible in Lakebase while stopped.
- `start` took 169 s (SDP RUNNING 35 s, sync RUNNING 35 s, ECS + Debezium streaming 94 s).
- All 6 changes were in Lakebase 22 s later. Reconcile then showed probe 5/5 and orders 3/3, with 0 mismatches.

## At-least-once replay
Two real, already-applied landing events were re-sent through Zerobus with the same LSNs:
- an older insert of order 9799978051, which is now at version 2;
- an insert of order 9799959301, which was deleted.

Both were durable in Zerobus (the landing table now holds 2 copies of each). After 60 s Lakebase was unchanged: 9799978051 stayed at version 2 / PAID / 13.34, and 9799959301 stayed absent. AUTO CDC's `SEQUENCE BY (commit_lsn, change_lsn, event_serial_no)` makes duplicates and stale replays no-ops.
