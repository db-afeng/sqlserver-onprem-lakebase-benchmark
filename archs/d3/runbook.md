# D3: Debezium → MSK → Spark Real-Time Mode → Lakebase

G1 member (with X1 and D4): one shared capture (`CAPTURE-MSK`) and three apply engines. D3 is the Spark Real-Time Mode
(RTM) engine on classic compute.

```
SQL Server bench_cdc (CDC capture job) ◀── Debezium 3.8.0.Final source (Kafka Connect, ECS)   [CAPTURE-MSK]
        │                                   ▼
        │            MSK sqllb-bench-msk: sqllb.bench_cdc.dbo.probe (1 partition) / ...orders (3 partitions)
        │                                   │ SASL_SSL / AWS_MSK_IAM :9098, VPC peering pcx-0f25729c2774e4bcb
        │                                   ▼
        │   Job sqllb-bench-d3-rtm (job cluster, DBR 18 LTS, dedicated, runs as sqllb-bench-sp)
        │     query d3-probe-foreach  : Kafka → parse Debezium envelope → ForeachWriter ─┐ 4 connections
        │     query d3-orders-foreach : Kafka → parse Debezium envelope → ForeachWriter ─┤ as bench_apply
        ▼                                                                                  ▼
   (harness measures commit → visible)                         Lakebase sqllb-d3: bench.probe, bench.orders
```

## What runs where

| Piece | Where | Managed by |
|---|---|---|
| Instance profile `sqllb-bench-spark-msk` (MSK read on `sqllb.bench_cdc.*`), PassRole on the workspace cross-account role, Databricks registration, SP grant | AWS IAM + workspace | `infra/stacks/spark-msk-access` (shared with D4, outputs `<state>/outputs/spark-msk-access.json`) |
| UC schema `lakebase_sqlserver_catalog.sqllb_d3`, volumes `checkpoints` and `ops`, notebook `/Shared/sqllb-bench/d3/d3_rtm_stream`, cluster policy and job `sqllb-bench-d3-rtm` | workspace | `infra/stacks/arch-d3` (outputs `<state>/outputs/arch-d3.json`) |
| Lakebase project `sqllb-d3` (2–16 CU, scale-to-zero, 300 s), schema `bench`, roles `bench_apply` (owner of schema + tables, the writer), `bench_probe` (read-only), OAuth role for `sqllb-bench-sp` (native-sink mode only) | Lakebase | `archs/d3/lakebase.sh setup` (secret `sqllb-bench/lakebase/d3`, `.env` `LAKEBASE_D3_*`, Databricks secret `sqllb-bench/lakebase-d3`) |
| Start/stop/pause | job runs + `ops/control/desired` | `archs/d3/control.sh` |

### The job

- **Compute:** Jobs Compute job cluster created per run (no all-purpose cluster): DBR `18.x-scala2.13` (18 LTS, Spark 4.1.0),
  1 × `c6i.xlarge` worker (4 vCPU = 4 task slots = probe 1 + orders 3 Kafka partitions; RTM holds one slot per partition for
  the whole batch) + `m6i.xlarge` driver (4 vCPU, 16 GiB; `m6i.large` until 2026-12-24, see "Driver JVM and GC"),
  dedicated access mode, `runtime_engine=STANDARD` (no Photon), fixed size (no autoscaling), `ON_DEMAND` (no spot),
  elastic disk (c6i/m6i have no local disks). Spark conf `spark.databricks.streaming.realTimeMode.enabled=true`,
  `spark.sql.execution.arrow.maxRecordsPerBatch=1` (RTM's Python latency setting on DBR ≤ 18; there is no Python in the
  hot path), `spark.sql.session.timeZone=UTC`, `spark.driver.extraJavaOptions=-XX:ReservedCodeCacheSize=512m
  -XX:+UseCodeCacheFlushing -XX:-UseParallelGC -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent`. Cluster logs go to `/Volumes/lakebase_sqlserver_catalog/sqllb_d3/ops/cluster-logs`. Custom
  tags `project=sqllb-bench`, `architecture=d3`. A cluster policy pins this spec (driver node type and driver JVM options
  included); it is the only way the SP can create clusters.
- **Why a job cluster, run as `sqllb-bench-sp`:** Jobs Compute lists at $0.20/DBU against $0.65/DBU for all-purpose in this
  (Enterprise) workspace, the cluster exists only while D3 runs, and that's how a customer would deploy an always-on stream.
  Running as the shared SP (contract §8) makes the job independent of a person's session and permissions; the SP gets
  only what it needs: the instance profile, the cluster policy, `USE_SCHEMA` + volume read/write, `READ` on secret scope
  `sqllb-bench`, `CAN_READ` on the notebook. The pause/resume needed by the outage profile is done inside the run through a
  control file, so the job cluster stays up while the queries are stopped.
- **Queries:** one RTM query per topic (`trigger(Trigger.RealTime("5 minutes"))`, `outputMode("update")`), checkpoints in
  `/Volumes/lakebase_sqlserver_catalog/sqllb_d3/checkpoints/v1/<sink_mode>/<table>`. Kafka options: `SASL_SSL`,
  `AWS_MSK_IAM`, the shaded `shadedmskiam...IAMLoginModule` / `IAMClientCallbackHandler`, `startingOffsets=earliest` (first
  start only), `failOnDataLoss=true`, `groupIdPrefix=sqllb-d3`. The physical plan shows `RealTimeStreamScan`.
- **Parsing:** JsonConverter `{schema, payload}` → `payload.op`, `before`/`after`, `source.ts_ms`. Tombstones are dropped
  (the delete comes from `op=d`, whose `before` image has the key). `DATETIME2(7)` (`NanoTimestamp`) →
  `timestamp_ntz` rounded to µs (`(ns + 500) div 1000`), `DECIMAL(12,2)` (base64 two's complement) → `decimal(12,2)`.
- **Writer (`sink_mode=foreach`, the D3 path):** `sqllb.d3.LakebaseCdcWriter`, a Scala `ForeachWriter[Row]` (notebook
  package cell). One per Kafka partition. `process()` only buffers, coalescing per primary key (last event wins; Kafka
  orders events per key). A flusher thread writes as soon as the previous write finished: one change → one autocommit
  statement, more → one transaction with a JDBC batch of `DELETE ... WHERE pk` plus a batch of
  `INSERT ... ON CONFLICT (pk) DO UPDATE`. Idle streams therefore write each change immediately, and busy ones batch
  naturally. `close()` (end of every 5-minute RTM batch) drains the buffer before the epoch commits. Transient JDBC errors
  (SQLSTATE 08*, 40001, 40P01, 57P0*, 53300/53400) reconnect and retry with backoff (8 tries). Auth: native role
  `bench_apply`, whose password the driver reads from Databricks secret `sqllb-bench/lakebase-d3`. Executors can't refresh
  OAuth tokens, so a `foreach` sink uses a native role, as the Lakebase sink docs recommend. That deviates from contract §8's
  "Spark writers use OAuth", for this reason.
- **`sink_mode=native` (comparison only):** the built-in `format("postgresql")` sink (`endpoint=sqllb-d3.production.primary`,
  `dbtable`, `upsertkey`, `batchsize=1000`, `batchinterval=10 milliseconds`), OAuth as the run-as identity. Upsert-only, so
  `op=d` events are dropped. Start it with `D3_SINK_MODE=native archs/d3/control.sh start` (separate checkpoints).
- **Control loop:** the notebook's driver polls `ops/control/desired` (`run` | `pause` | `stop`) every second, writes
  `ops/control/status.json` (state, `processing` = all queries active and ≥ 4 running tasks, per-query status and last
  progress incl. RTM latency percentiles), restarts a failed query up to 3 times, then fails the run.

## Deletes (the key unknown, resolved)

**The built-in Lakebase sink cannot apply deletes.** Its option validator rejects anything delete-like and lists the full
option set (`batchinterval, batchsize, checkpointlocation, database, dbname, dbtable, endpoint, instancename,
metricstable, queryname, upsertkey`). The docs describe insert (no PK) and upsert (PK) only. Streaming the probe topic's
whole history through it (180 Debezium events, 69 of them `op=d`) left **71 rows in Lakebase against 2 at the source**:
every deleted row is upserted with its before image and stays. Evidence: `results/D3/smoke/20261223/native-sink-delete-test.json`.

**RTM supports a `foreach` sink, so D3 deletes through one.** `op=d` becomes `DELETE FROM bench.<t> WHERE <pk> = ?`. A row
deleted at the source is gone from Lakebase (no tombstone column, no soft delete). The same full-history replay through
the foreach writer left exactly the source's 2 + 2 rows. The live smoke below measures delete latency the same as insert
and update latency.

## Control

```sh
<state>/archs/D3/control.sh start         # checks CAPTURE-MSK (never starts it); job run (new cluster) or resume; returns when processing
<state>/archs/D3/control.sh stop          # desired=stop → run ends (cancel after 120 s) → cluster TERMINATED
<state>/archs/D3/control.sh outage-start  # desired=pause: queries stopped, cluster stays up (profile 6)
<state>/archs/D3/control.sh outage-end    # desired=run: queries restart from their checkpoints
<state>/archs/D3/control.sh status        # one JSON line; exit 0 running, 3 stopped/paused, 1 starting/failed
<state>/archs/D3/control.sh logs          # run URL + status.json
D3_LOG_HOPS=true control.sh start         # per-change SQLLB_D3_HOP lines on executor stdout (smoke diagnostics)
D3_SINK_MODE=native control.sh start      # built-in sink instead of the foreach writer (upsert-only)
D3_ALLOW_CAPTURE_START=1 control.sh start # solo smoke tests only: start CAPTURE-MSK if it is down
```

- **The shared capture belongs to the G1 run.** The harness starts the shared `[CAPTURE-MSK]` before the members, and D3
  never starts or stops it. `start` polls `CAPTURE-MSK control.sh status` for up to `CAPTURE_WAIT_S` = 120 s (that status
  comes from the connector's `SQLLB_STATUS` log lines with a 180 s CloudWatch lookback, so a just-restarted capture can lag),
  then fails with `CAPTURE-MSK not running`. With `D3_ALLOW_CAPTURE_START=1` it starts the capture instead. Use that only
  for a solo smoke test, never inside a G1 run, and stop the capture afterwards. `D3_SKIP_CAPTURE=1` skips the check.
- **Timeouts:** `START_TIMEOUT_S` = 1500 s bounds the whole `start` (capture check + cluster cold start + query start;
  391–744 s measured). It sits below the harness's `control.start_timeout_s` = 1800 s on purpose, so `control.sh` fails
  first, with a diagnostic (run state, last status), before the harness gives up. `STOP_TIMEOUT_S` = 900 s matches
  `control.stop_timeout_s`.

Measured 2026-12-23 (control.sh output in `results/D3/smoke/20261223/*-control-log.txt`, timings also in
`<state>/outputs/arch-d3-runtime.json`):

| Operation | Time | Detail |
|---|---|---|
| `start` from stopped (cold) | **744 s** (1st job run of the day), **391 s** and **398 s** (2nd, 3rd) | request → job cluster RUNNING 599 / 252 / 262 s → notebook started +84 / +78 / +82 s → both queries processing (4 tasks) +55 / +56 / +52 s. The first launch of the day was slowest; the dev cluster's first launch also took 8.6 min |
| `stop` | **22–60 s** | desired=stop → queries stop and writers close within ~1 s; the run ends in 11–52 s (notebook exit + job teardown) → job cluster TERMINATED at 19–60 s |
| `outage-start` (pause) | **8 s** | queries stopped, cluster stays RUNNING |
| `outage-end` (resume) | **14 s** | queries restarted from their checkpoints, all 4 tasks running |
| RTM batch boundary (every 5 min) | **6–7 s without a reader** | e.g. batch-1 tasks finished 06:52:43, batch-2 tasks started 06:52:49–50 (≈3 s batch commit + metrics, ≈3 s planning; `queryPlanning` ≈ 7.7 s per batch on the 2-vCPU driver). A change that arrives in that window waits for it, so about 2 % of changes get up to ~6.5 s extra. A longer `rt_batch_duration` makes the window rarer. Measured on the old m6i.large driver; the m6i.xlarge driver may make it shorter (not measured yet). A driver GC pause that overlaps the boundary lengthens it (see below) |

## Driver JVM and GC (G1 finding, 2026-12-24)

In G1 run `20261224T002407Z` D3's pi5 steady profile had p99 37 s and max 49 s. One driver garbage collection caused it.

- **What the driver did.** The old `m6i.large` driver (2 vCPU, 8 GiB) ran Zulu 21 with Databricks' defaults:
  `-Xms1493m -Xmx1493m -XX:+UseParallelGC` and the ergonomic 240 MB code cache (`ReservedCodeCacheSize = 251658240`,
  `{ergonomic}` in `-XX:+PrintFlagsFinal`). The executors already get `-XX:ReservedCodeCacheSize=512m
  -XX:+UseCodeCacheFlushing` from Databricks (`CONF_EXECUTOR_JAVA_OPTS`), but the driver doesn't. In 6 h (cluster
  `1224-002605-00hgav4i`, 00:33–06:39Z) the driver logged 19 full GCs. 10 were short (0.1–4.9 s, warm-up) and **9 took
  27.6–59.5 s**: 7 `Pause Full (CodeCache GC Threshold)` and 2 `Pause Full (System.gc())`. The heap stayed at about
  800 MB live of 1.47 GB, and metaspace grew to about 700 MB. The pi1 re-run's driver (`1224-071425-rs5mgnbm`) had a
  41.4 s CodeCache full GC at 07:39:42Z.
- **A driver pause only hurts when it overlaps a batch boundary.** Between boundaries the long-running RTM tasks on the
  worker read Kafka and write Lakebase without the driver. At a boundary the driver has to commit the batch and then plan
  and launch the next one, so a paused driver keeps the stream reader-less for the whole pause. The 53.2 s pause
  `01:18:06–01:18:59Z` (`810M->793M(1474M) 53212.696ms`) overlapped boundary 9. The 43 probes committed
  01:18:19.6–01:19:01.6 all became visible at 01:19:08.8, and that single event set the profile's p99 and max. The other
  long pauses fell between boundaries or outside probe windows and left no mark on latency.
- **Change (contract §10 "D3/D4 compute", identical for D4):** driver `m6i.xlarge` (4 vCPU, 16 GiB) and
  `spark.driver.extraJavaOptions = -XX:ReservedCodeCacheSize=512m -XX:+UseCodeCacheFlushing -XX:-UseParallelGC
  -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent`, which the policy pins too.
  - The 512 MB code cache is what the executors already get. `UseCodeCacheFlushing` is already `true` by default on this
    JDK (PrintFlagsFinal `{default}`), so it changes nothing by itself.
  - G1 replaces ParallelGC. Under ParallelGC every full GC is a single stop-the-world pause that grows with the heap, and
    the 4× bigger driver would make that worse. In HotSpot's G1, a code-cache threshold starts a concurrent cycle (class
    unloading during concurrent mark) instead of a full GC.
  - `ExplicitGCInvokesConcurrent` turns `System.gc()` into a concurrent G1 cycle instead of a stop-the-world full GC.
  - `-XX:-UseParallelGC` turns off Databricks' default `-XX:+UseParallelGC` (in `CONF_DRIVER_JAVA_OPTS`) before G1 is
    selected. JDK 21 refuses to start when two collectors are selected: `Error occurred during initialization of VM /
    Multiple garbage collectors selected`. `-XX:+IgnoreUnrecognizedVMOptions` doesn't prevent that. For a repeated boolean
    flag the last occurrence wins, so the string works whether or not Databricks drops its own GC flag, as long as
    Databricks' flag comes **before** these options. If it came after them, the JVM would refuse again. Checked offline
    on Temurin 21.0.10 (Red Hat 21.0.13.1 for the two-collector error): Databricks' flag before ours gives
    `UseG1GC = true`, `UseParallelGC = false {command line}`; ours alone logs `Using G1`; Databricks' flag after ours
    gives the VM error.
  - The next G1 run measures the effect. Until then, treat it as unproven.
- **What the live proof checks in `driver/stdout`.** Databricks' defaults are still present (`-Xlog:gc...:stdout`,
  `--add-opens`, `-Xmx`), so our 5 flags were appended and not swapped in. In the `Driver command is ...` line,
  Databricks' `-XX:+UseParallelGC` (if it is still there) comes before our `-XX:-UseParallelGC`. The GC log says
  `Using G1`, and PrintFlagsFinal shows `UseG1GC = true`, `UseParallelGC = false`,
  `ExplicitGCInvokesConcurrent = true` and `ReservedCodeCacheSize = 536870912`. If the driver JVM exits with the VM error
  instead, the job cluster never starts.
- **Where to look.** Cluster logs reach `ops/cluster-logs/<cluster_id>/` about every 5 min. In `driver/stdout` and its
  hourly `driver/stdout--<date>--<hh>-00` files, line 1 (`CONF_DRIVER_JAVA_OPTS`) and the `Driver command is ...` line show
  the driver's JVM options, `-XX:+PrintFlagsFinal` prints the final values (`ReservedCodeCacheSize`, `MaxHeapSize`,
  `UseG1GC`, `UseParallelGC`, `ExplicitGCInvokesConcurrent`), and every GC is logged
  (`-Xlog:gc,gc+heap=info,gc+metaspace=info:stdout`, a Databricks default; the first GC line names the collector, e.g.
  `Using G1`). List the full GCs, and with G1 also the longest pauses, with:

  ```sh
  databricks fs cp dbfs:/Volumes/lakebase_sqlserver_catalog/sqllb_d3/ops/cluster-logs/<cluster_id>/driver/stdout . --profile sqlserver-lakebase
  grep 'Pause Full' stdout   # duration is the last field
  grep -E '\[gc *\] GC\([0-9]+\) Pause' stdout | awk '{print $NF, $0}' | sort -rn | head   # longest pauses first
  ```

## Smoke evidence (2026-12-23)

All results: `results/D3/smoke/20261223/` (`summary.json` ties them together; every file has `"kind": "smoke"` and the capture
agent read live from `msdb.dbo.cdc_jobs`). 46 source row writes in total (limit 50), `bench_writer`, a random 0–5 s pause
before every write, one persistent Lakebase connection for polling (Mac ⇄ us-west-2 `SELECT 1` ≈ 196 ms, so each sample is
±~0.1 s), UTC timestamps.

**Commit → visible in Lakebase (Mac clock), 36 samples (I/U/D × probe/orders, two runs).** Percentile rule (nearest rank
on the sorted samples, no interpolation, the same in `smoke.py` and `summary.json`): **p50 = xs[n // 2],
p95 = xs[int(0.95 · (n − 1))]**. At n = 6 that's xs[3] and xs[4], so p95 is the second-largest sample and max is listed
separately. `median` in the per-run files is `statistics.median` (mean of the two middle values for even n).

| op | n | p50 ms | p95 ms | max ms | D3 hop p50 (Kafka ts → Lakebase commit) ms | capture p50 (commit → Kafka ts) ms |
|---|---|---|---|---|---|---|
| probe I | 6 | 4680 | 5758 | 9985 | 10 | 4614 |
| probe U | 6 | 3886 | 4503 | 5112 | 8 | 3965 |
| probe D | 6 | 4308 | 5072 | 5827 | 8 | 4341 |
| orders I | 6 | 3799 | 3931 | 4968 | 7 | 3807 |
| orders U | 6 | 4284 | 4626 | 8805 | 10 | 3712 |
| orders D | 6 | 5350 | 7884 | 13808 | 8 | 5334 |
| **all** | 36 | **3799** | **8805** | 13808 | **8** (p95 50, max 5061) | **3776** (p95 7865) |

- **The Kafka → Lakebase hop is ~8 ms.** Each change is one autocommit statement on a warm connection (writer batches of 1
  at this rate). Kafka record timestamps come from the `SQLLB_D3_HOP` executor log lines (`log_hops=true`). End-to-end time
  is the capture: SQL Server commit → Kafka median 3.8 s, which is the CDC scan cycle (pollinginterval 5) plus Debezium, in
  line with X1/X2's ~3–5 s.
- Outliers: orders D 13.8 s is capture-side (commit → Kafka 13.7 s while the X3 build was switching the capture
  mechanism). orders U 8.8 s is D3-side (5.06 s hop): the record reached Kafka during the 6–7 s RTM batch-boundary gap.
- **Capture agent:** the 5-sample run (06:32–06:38Z) began while bench_cdc was **published by the X3 build** (Log Reader
  Agent, no CDC capture job) and ended with the CDC capture job restored (pollinginterval 5). The 1-sample run (07:06Z)
  and the restart/outage proofs ran under the CDC capture job at pollinginterval 5, with the same ~1–5 s spread.
- **Deletes:** all 12 smoke deletes (plus the 5 restart/outage deletes) removed the row from `bench.*`, with the same
  latency as inserts and updates. The native-sink tables polled alongside kept all 10 deleted rows. Native vs foreach
  upsert latency on the same writes: identical medians (probe I 4680/4680, probe U 3076/3076, orders I 3799/3799), so the
  foreach path upserts with the same latency.
- **Stop/start without loss** (`restart-*.json`): `stop` (cluster TERMINATED) at 06:40:56Z, 2 probe rows + 1 orders row
  committed at 06:41:14Z, `start` (new cluster, 391 s): all 3 rows present with matching values when the run was
  processing. The first delete afterwards took 222 s only because the D4 build had stopped the shared capture
  (06:48:14–06:52:11Z). The others took 4–5 s.
- **Outage (apply-only)** (`outage-*.json`, `pause-connections.json`): `outage-start` 8 s with the cluster kept up. Rows
  written while paused were absent 40 s later and arrived ~5 s after `outage-end` (14 s). The first pause showed the
  writer leaking its 4 connections (`close(error)` runs on an interrupted thread). That was fixed in the notebook:
  0 `bench_apply` connections while paused, 4 after resume.
- **Initial load / snapshot:** a fresh checkpoint starts at the earliest offset, and the topics hold the capture's `op=r`
  snapshot plus every change since. Replaying that history left exactly the source state (2 + 2 rows, all 69 deleted
  probe rows absent). Final reconcile (`reconcile-final.json`): probe 2/2, orders 2/2, 0 missing / extra / different, with
  values compared at `datetime2(6)`.
- **Timestamp rounding is not a failure.** D3 rounds DATETIME2(7) to `timestamp(6)` the way `CAST(... AS datetime2(6))`
  does. A client that truncates instead sees a difference of at most 1 µs. `smoke.py` reports that as `<col>~1us` and
  doesn't count it against `ok`. The 5-sample run flagged 8 such samples (`db_commit_utc` / `updated_utc` from
  `SYSUTCDATETIME()`), because its comparison read the source with `SELECT *`, which pymssql truncates. The file keeps them
  under `rounding_only`, with `ok_strict: false` and an `ok_note`. It wasn't re-run. The comparison now reads
  `CAST(... AS datetime2(6))` and found 0 differences in every later run and in the final reconcile.
- Native-sink delete test: `native-sink-delete-test.json`.

## Cost (list prices, us-west-2)

| Component | $/h while D3 runs | $/h while stopped |
|---|---|---|
| Jobs Compute DBUs: m6i.xlarge driver + c6i.xlarge worker ≈ 0.69 + 0.61 DBU/h [estimate] × $0.20 (ENTERPRISE_JOBS_COMPUTE list price) | ≈ 0.26 | 0 |
| EC2 on-demand: m6i.xlarge $0.192 + c6i.xlarge $0.170 | 0.362 | 0 |
| EBS elastic disk (2 × ~32 GB gp3 at $0.08/GB-month) | ≈ 0.007 | 0 |
| **D3 compute total** (`control.sh status` reports `running_usd_h` 0.622, without EBS) | **≈ 0.63** | **0** |
| Lakebase `sqllb-d3`: the writer keeps 4 connections open, so the endpoint stays up at ≥ 2 CU while D3 runs (≈ $0.18/h at the contract's unverified $0.092/CU-h; exact cost from `system.billing.usage`, `billing_origin_product = 'LAKEBASE'`) | ≈ 0.18+ | 0 once suspended (300 s after the last connection) |
| Shared, billed under CAPTURE-MSK: MSK brokers + storage | (0.653) | (0.653) |

- **While stopped D3 bills nothing**: the job cluster exists only during a run, and the UC volumes, job, policy, IAM and
  Lakebase storage are negligible. The paused state (outage) keeps billing the cluster.
- The `m6i.xlarge` driver adds ≈ $0.17/h over the old `m6i.large` (0.35 DBU/h × $0.20 + $0.096 EC2): ≈ $0.46/h → ≈ $0.63/h.
- For comparison, all-purpose compute lists at $0.65/DBU, so the same cluster as an interactive cluster would cost ≈ $1.21/h.
- The DBU/h per node type is an estimate (the pricing calculator didn't render, and billing rows lag by hours). Check with
  `SELECT sku_name, SUM(usage_quantity) FROM system.billing.usage WHERE usage_metadata.job_id = '1117854948868036' GROUP BY 1`
  against the run durations in `<state>/outputs/arch-d3-runtime.json`.

## Build / apply / destroy

```sh
export TF_VAR_owner=alex.feng@databricks.com
(cd infra/stacks/spark-msk-access && terraform init && env -u DATABRICKS_WORKSPACE_ID terraform apply \
   && env -u DATABRICKS_WORKSPACE_ID terraform output -json > <state>/outputs/spark-msk-access.json)   # + "verified" entry
archs/d3/lakebase.sh setup && archs/d3/lakebase.sh check
(cd infra/stacks/arch-d3 && terraform init && env -u DATABRICKS_WORKSPACE_ID terraform apply \
   && env -u DATABRICKS_WORKSPACE_ID terraform output -json > <state>/outputs/arch-d3.json)
archs/d3/install.sh   # control.sh, harness.yaml, runbook.md + MANIFEST into <state>/archs/D3 (contract §10; see below)
# smoke: archs/d3/smoke.sh iud --n 5   (needs CAPTURE-MSK + D3 running)
# destroy: control.sh stop; terraform destroy in arch-d3; archs/d3/lakebase.sh destroy --yes;
#          spark-msk-access last (D4 uses it)
```

`archs/d3/install.sh [--state DIR]` installs the bundle that the harness runs. It refuses while `<state>/RUN_IN_PROGRESS`
or any `<state>/*_WINDOW` exists. It stages the files in a temp dir and checks them there: `bash -n`, the harness
validator on `harness.yaml`, a `grep -F` for the worktrees directory name, and `status` run from `/tmp`. It writes
`MANIFEST` (source ref, commit, dirty flag, sha256 per file), then swaps each file in by temp copy + rename
(`control.sh` last). Finally it checks the installed files against `MANIFEST` and runs the installed `status` from `/tmp`.
`control.sh` needs only `<state>` (outputs, the CAPTURE-MSK control script), `databricks`, `jq` and the capture script's
`aws`. It never reads `.env` or a checkout. Offline test: `archs/d3/tests/test-install.sh`.

One-time manual steps already done in this workspace: `alex.feng@databricks.com` was given `roles/servicePrincipal.user`
on `sqllb-bench-sp` (needed to set the job's `run_as`; the existing manager rule was kept), and `sqllb-bench-sp` already
had `USE CATALOG` on `lakebase_sqlserver_catalog`.

## Known quirks

- Run Terraform with `env -u DATABRICKS_WORKSPACE_ID`: a stray value in the agent environment overrides the profile's
  workspace and the provider refuses to start.
- Databricks package cells (the writer) compile only when the notebook runs as a notebook (job or `jobs submit`), not
  through the 1.2 command-execution API.
- `status.json` is rewritten in place every second, so `control.sh` retries a read that catches it mid-write.
- **`sqllb-d3` never scales to zero while the RTM queries run.** Every ~5-minute batch boundary closes and reopens the
  writer's 4 connections, which resets the 300 s suspend timer even when no changes arrive. G1 pi5 (profile 8): no
  suspend with the apply engine running. With the queries paused (`outage-start`) the compute suspended after about
  219 s, and the raw cold start was 1.14–1.19 s. End-to-end cold start is n/a for D3, because it needs a suspended compute
  while D3 runs. It also suspends once D3 is stopped.
- A driver full GC only delays changes when it overlaps a batch boundary (see "Driver JVM and GC").
- Schema change: the parse schema is fixed, so `loyalty_tier` is ignored (not propagated). Rows keep flowing.
- RTM batch boundary every 5 minutes: 6–7 s without a reader (see Control). It shows up as occasional ~5 s outliers.
- A graceful stop or pause aborts the in-flight RTM epoch (the driver log shows `ERROR WriteToDataSourceV2Exec ... aborting`
  and `InterruptedException`). That's expected: the epoch is replayed from the last committed batch on restart (at-least-once).
- The shared capture can be stopped by another G1 member's build or teardown. `control.sh start` then fails with
  `CAPTURE-MSK not running` after 120 s (unless `D3_ALLOW_CAPTURE_START=1`), and `stop` never touches it.
- Ordering: the writer applies changes in Kafka order per key (Kafka key = primary key, so all events of a row are in one
  partition, in capture order) and coalesces per key (last event wins). Debezium `source.commit_lsn` / `change_lsn` are
  parsed but not compared. With no LSN guard, a replay after a restart or outage can briefly re-apply older states of a
  row before the newer events are re-applied, and the final state converges.
