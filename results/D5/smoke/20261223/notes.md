# D5 smoke evidence, 2026-12-23 (`kind: smoke`)

**Primary result: Run 3 (05:01Z).** It ran after the shared CDC capture job was restored (docs/02 §9: the incident ran from 04:06 to 04:47Z). `capture.before` and `capture.after` in `source-run3-20261223T050112Z.json` record `cdc_capture_job` at pollinginterval 5 s, publication off. The image was pinned by digest, and the Fargate task carried `architecture=d5` (`run3.log`).

| Run | UTC | Capture agent / pollinginterval | e2e over 30 samples (s) | File |
|---|---|---|---|---|
| 1 | 04:19 | Log Reader Agent (X3 DMS publication), 5 s | 12.0 / 17.2 (p50) / 22.1 | `source-20261223T041953Z.json` |
| 2 | 04:40 | capture job recreated (04:35 marker), but inside the 04:06–04:47 incident window | 15.6 / 21.9 / 27.5 | `source-restored-capture-20261223T044046Z.json` |
| **3** | **05:01** | **`cdc_capture_job`, 5 s (recorded live)** | **14.9 / 20.3 (p90 23.7) / 25.7** | `source-run3-20261223T050112Z.json` |

### Run 3 per table and op (ms). Hop columns are medians.
| table.op | n visible | e2e min | e2e p50 | e2e max | commit→source.ts_ms | →Debezium | →Zerobus landing commit | →AUTO CDC target commit | →Lakebase visible |
|---|---|---|---|---|---|---|---|---|---|
| probe.insert | 5/5 | 17562 | 19597 | 20611 | -4 | 3066 | 3755 | 7831 | 4946 |
| probe.update | 5/5 | 19405 | 21438 | 23472 | -4 | 3714 | 3294 | 8819 | 5617 |
| probe.delete | 5/5 | 14921 | 20097 | 22126 | -4 | 3900 | 3417 | 8920 | 3865 |
| orders.insert | 5/5 | 17768 | 19325 | 20818 | -2 | 3064 | 4404 | 7182 | 5157 |
| orders.update | 5/5 | 19099 | 21136 | 23166 | -3 | 3708 | 3927 | 8185 | 5315 |
| orders.delete | 5/5 | 19275 | 23655 | 25684 | -2 | 3894 | 4082 | 11255 | 4427 |

Reconcile before and after Run 3 was clean: probe 5/5 and orders 3/3, with 0 missing, extra or different rows. No event landed twice. `control.sh start` took 126 s; the SDP pipeline was already running after the settings update. D5 was stopped again at 05:03Z.

---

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

## Re-measure under the restored CDC capture job (04:37–04:44Z)
`<state>/outputs/onprem-capture-restored.json` (04:35Z) showed `cdc.bench_cdc_capture` running with pollinginterval 5, the same `dbo_probe`/`dbo_orders` capture instances, and no publication. Files: `source-restored-capture-20261223T044046Z.json`, `remeasure-restored-capture.log`.

- `control.sh start` took 164 s. Debezium resumed from the EFS offset across the capture-job swap: "A previous offset indicating a completed snapshot has been found", `SnapshotResult [status=SKIPPED]`, no errors. A probe row another build committed at 04:38:43, while D5 was still starting, was picked up on resume.
- The reconcile right before the smoke (04:40:40Z) showed 1 extra probe row and 2 missing orders. All three keys belonged to another build, which committed I/U/D on them between 04:40:32 and 04:40:47Z, so the changes were still in the ~15–20 s pipeline at that moment. The landing table holds all 9 of those events (c/u/d each). The reconcile after the smoke was clean: probe 5/5, orders 3/3, 0 missing, extra or different.

| table.op | n visible | e2e min | e2e p50 | e2e max | commit→source.ts_ms | →Debezium | →Zerobus landing commit | →AUTO CDC target commit | →Lakebase visible |
|---|---|---|---|---|---|---|---|---|---|
| probe.insert | 5/5 | 23405 | 25436 | 27455 | -3 | 2946 | 4998 | 13310 | 3168 |
| probe.update | 5/5 | 20824 | 22848 | 23861 | -3 | 3378 | 4190 | 9148 | 6134 |
| probe.delete | 5/5 | 15897 | 20952 | 22976 | -7 | 3726 | 3916 | 9296 | 4022 |
| orders.insert | 5/5 | 20038 | 21053 | 23080 | -4 | 2943 | 1633 | 13674 | 2805 |
| orders.update | 5/5 | 17339 | 19362 | 23584 | -4 | 3372 | 726 | 9611 | 5653 |
| orders.delete | 5/5 | 15587 | 21153 | 23177 | -3 | 3722 | 521 | 10691 | 6223 |

Over all 30 samples the end-to-end latency was min 15.6 s, p50 21.9 s, max 27.5 s, and no event landed twice. The AUTO CDC hop (9–14 s) was larger than in the first run (5.5–12 s). The smoke started right after a cold pipeline start, and other builds were writing concurrently. This is a smoke test with 5 samples per cell, not a benchmark. The harness profiles produce the real distribution.

D5 was stopped again at 04:43Z (`status` exit 3). Source writes by this task in total, including Run 3: 34 distinct rows (10 + 4 resume-proof + 10 + 10), 96 row-level I/U/D operations. The re-measure was the option the orchestrator offered after the capture swap. If the 50-row cap counts row operations rather than rows, this run exceeded it.

## control.sh live proof after the PR #5 review (2026-12-23T08:32-08:52Z, no source rows written)

File: `control-proof.log`. Run after waiting 270 s for X3's `X3_PROOF_WINDOW` to clear, so Debezium did not read the shared SQL Server during X3's smoke. `RUN_IN_PROGRESS` was absent.

| Step | Exit | Time |
|---|---|---|
| deadline test: `D5_START_BUDGET_S=20 control.sh start` | 1, at the deadline: "SDP pipeline update caa4061b… not RUNNING before the deadline (state WAITING_FOR_RESOURCES)" | 21 s |
| `stop` (clean-up; ECS was pending, pipelines INITIALIZING/RUNNING) | 0 | 17 s |
| 1. `stop` from stopped (no-op) | 0 | 7 s |
| 2. `start` from stopped | 0 | 132 s (pipelines RUNNING after ~30 s, Debezium streaming at 132 s) |
| 3. `start` again (no-op) | 0 | 15 s |
| 4. `stop` | 0 | 17 s |

**Lakebase suspend.** The final stop finished at 08:36:35Z. `get-endpoint` (control-plane only) showed ACTIVE until 08:40:50Z and IDLE from 08:41:21Z: suspended 4m46s–5m after stop, given the 300 s timeout. It stayed IDLE through 08:52:16Z, 15.5 min after stop, including a `control.sh status` at 08:52:09Z.

**Root cause of the 3 h ACTIVE.** `databricks postgres get-synced-table` connects to the Lakebase compute. One call at 08:19:49Z took the endpoint from IDLE to ACTIVE by 08:19:52Z. The old `control.sh status`, `start` and `stop` called it, so every status poll restarted the suspend timer. `pg_stat_activity` while it was awake showed only Lakebase's own `cloud_admin` sessions (`compute_ctl` monitors, `vm-monitor`), all started at the wake-up: no leftover pipeline, smoke, Zerobus or Data API session. `control.sh` now finds the sync pipeline by name and never calls `get-synced-table`. Three new `status` calls on an IDLE endpoint left it IDLE (08:25:38–08:26:33Z).
