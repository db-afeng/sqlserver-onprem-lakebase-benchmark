# D4: Debezium -> MSK -> Spark Micro-Batch -> Lakebase + Delta Bronze

D4 is the Databricks micro-batch path for group G1. It consumes the shared CAPTURE-MSK Debezium topics, appends every Kafka record to a Delta bronze table, and applies the deduped latest event per primary key to Lakebase inside `foreachBatch`.

```
bench_cdc CDC -> CAPTURE-MSK -> MSK sqllb.bench_cdc.dbo.{probe,orders}
                    -> Databricks DBR 18 jobs compute (m6i.xlarge driver + c6i.xlarge worker)
                    -> Delta lakebase_sqlserver_catalog.sqllb_d4.bronze_events
                    -> Lakebase sqllb-d4 bench.probe / bench.orders
```

## What Runs Where

| Piece | Where | Managed by |
|---|---|---|
| Lakebase project `sqllb-d4`, schema `bench`, tables `probe` and `orders`, roles `bench_apply` and `bench_probe` | Databricks Lakebase | `archs/d4/lakebase.sh setup` |
| Secret `sqllb-bench/lakebase/d4` and `.env` `LAKEBASE_D4_*` | AWS Secrets Manager and main checkout `.env` | `lakebase.sh` |
| Secret scope `sqllb-bench`, key `lakebase-d4` | Databricks workspace secrets | `lakebase.sh`; consumed by Spark |
| UC schema/volumes/table `lakebase_sqlserver_catalog.sqllb_d4` | Unity Catalog | Spark job creates if missing |
| Streaming run + job cluster | Databricks DBR 18 jobs compute, `m6i.xlarge` driver + one `c6i.xlarge` worker, on-demand, no autoscaling/spot, run `timeout_seconds` safety net | `control.sh start` |

## Apply Semantics

The Spark job reads Kafka with MSK IAM:

- `kafka.security.protocol=SASL_SSL`
- `kafka.sasl.mechanism=AWS_MSK_IAM`
- `kafka.sasl.jaas.config=shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;`
- `kafka.sasl.client.callback.handler.class=shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler`

Every micro-batch parses Debezium JSON envelopes, ignores null tombstones for apply, dedupes to the latest event per table/PK by `source.commit_lsn`, `source.change_lsn`, `source.ts_ms`, partition and offset, and applies to Lakebase first:

- `c`, `u`, `r`: `INSERT ... ON CONFLICT DO UPDATE`
- `d`: `DELETE FROM bench.<table> WHERE pk = ?`

After the Lakebase transaction succeeds, the batch idempotently appends raw Kafka records to `lakebase_sqlserver_catalog.sqllb_d4.bronze_events`, including tombstones, with Delta `txnAppId=sqllb-d4-bronze-v1` and `txnVersion=<batch_id>`. Replays therefore re-apply idempotent Lakebase writes and Delta skips duplicate bronze commits for already committed batch IDs. Bronze auto-compaction and optimize-write are disabled on the table and job because G1 showed auto-compaction every 8-10 writes; any `OPTIMIZE` is an explicit out-of-band maintenance step, not part of the benchmark apply loop.

`sqllb-d4-bronze-v1` is intentionally stable for the current checkpoint so replayed batch IDs are idempotent. If the D4 checkpoint is reset or deleted, bump the app id before replaying, otherwise Delta may treat new batch IDs as already committed for the old app id.

The target tables are owned by native Postgres role `bench_apply` per contract §9. The role password is stored in AWS Secrets Manager, Databricks secret scope `sqllb-bench`, and the main `.env`; it is not printed. This is a documented deviation from OAuth because OAuth database tokens expire hourly and D4 runs long-lived streams. The native secret can be rotated by rerunning `lakebase.sh setup`.

The driver reuses one `psycopg` connection across micro-batches, while still committing one Postgres transaction per batch. Transient apply errors close that connection and retry with the existing backoff; if the failure was on a reused connection, the driver immediately retries once with a fresh connection before the 2 s backoff. If no data flows, the driver closes the connection after `D4_PG_IDLE_CLOSE_S` seconds (default 45, passed as a Spark environment variable) so the Lakebase endpoint can suspend about 45 + 300 s after the last batch. During outage pause, the same guarded close path closes the connection immediately or as soon as an in-flight batch releases it.

## Control

```sh
archs/d4/lakebase.sh setup
archs/d4/lakebase.sh check

archs/d4/control.sh start          # checks CAPTURE-MSK is already running, submits jobs-compute stream, waits for heartbeat
archs/d4/control.sh outage-start   # pauses the streaming query via control file; the driver/run/cluster stay active
archs/d4/control.sh outage-end     # removes the pause file and waits for a fresh active heartbeat
archs/d4/control.sh status         # one-line JSON
archs/d4/control.sh stop           # cancels stream; Databricks terminates the job cluster
```

`D4_TRIGGER` controls Spark `processingTime`. Supported values used by the build smoke and harness are `1 second`, `5 seconds` and `10 seconds`. The G1 harness always sets `D4_TRIGGER="1 second"` for `pi5` and `pi1`.

The job cluster reuses the instance profile produced by the D3/shared access task in `<state>/outputs/spark-msk-access.json`; D4 does not create another profile. D4 never starts or stops CAPTURE-MSK itself. The G1 harness owns shared capture startup; D4 `start` only waits up to about 120 s for CAPTURE-MSK to already be running and fails with a clear message otherwise.

Before the streaming query starts, the driver warms Lakebase with a `SELECT 1`, warms Delta by reading the bronze snapshot, and warms the MSK IAM path with a one-row bounded Kafka batch read. `control.sh start` gates on a fresh heartbeat with `warm=true`, so the first harness profile does not absorb driver warm-up. `control.sh start` is idempotent for the same trigger: if the recorded Databricks run is `RUNNING` and the warm driver heartbeat is fresh, it logs a no-op and returns 0. If the requested `D4_TRIGGER` differs from the recorded run trigger, `start` restarts the stream so trigger sweeps do not reuse the previous processingTime.

Driver settings match the D3 stall fix: `m6i.xlarge` driver, `c6i.xlarge` worker, and `spark.driver.extraJavaOptions` includes `-XX:ReservedCodeCacheSize=512m -XX:+UseCodeCacheFlushing -XX:-UseParallelGC -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent` in that order, merged with `D4_DRIVER_JAVA_OPTS` (or legacy `D4_DRIVER_EXTRA_JAVA_OPTIONS`). Phase-2 proof must show from driver logs that Databricks' own `-XX:+UseParallelGC` appears before D4's options, and that D4's `-XX:-UseParallelGC -XX:+UseG1GC` wins. Cluster log delivery is enabled with `cluster_log_conf.volumes.destination=/Volumes/lakebase_sqlserver_catalog/sqllb_d4/cluster_logs`, a UC volume created by `control.sh` when permitted. If phase-2 proof shows that access mode cannot deliver cluster logs to a UC volume, `control.sh` falls back to `D4_CLUSTER_LOG_DESTINATION=dbfs:/cluster-logs/sqllb-d4` and emits `cluster_log_conf.dbfs`.

## Trigger Sweep

The standalone trigger sweep config is `archs/d4/harness-trigger-sweep.yaml` and is also installed as `<state>/archs/D4/harness-trigger-sweep.yaml`.

```sh
sqllb-bench run --config /Users/alex.feng/Documents/db-projects/sqllb-bench-state/archs/D4/harness-trigger-sweep.yaml --profiles 1-6,8
```

It has no G1 group, starts/stops CAPTURE-MSK in `pre_run`/`post_run`, and runs two variants at the default SQL Server CDC polling interval 5 s:

- `t5s`: `D4_TRIGGER="5 seconds"`
- `t10s`: `D4_TRIGGER="10 seconds"` with `commands: [[stop], [start]]` so the stream restarts with the new trigger.

Profile 7 remains G1-only. D4 does not automatically add `loyalty_tier` to the Lakebase target; bronze keeps the raw field and target schema evolution is manual/G1-owned.

## Smoke

```sh
D4_TRIGGER="1 second"  archs/d4/smoke.sh iud --n 5
D4_TRIGGER="5 seconds" archs/d4/smoke.sh iud --n 3
D4_TRIGGER="10 seconds" archs/d4/smoke.sh iud --n 3
```

The smoke uses `bench_writer`, sleeps a random 0-5 seconds before each source write, keeps a persistent Lakebase polling connection, records UTC timestamps and the current capture agent/polling interval from SQL Server, verifies I/U/D for both tables, checks deletes are gone, and queries the bronze table for the touched IDs. Results go to `results/D4/smoke/<date>/` with `"kind": "smoke"`.

## Cost

When stopped, D4 itself is intended to bill `$0/hr`: the Spark run is cancelled, the jobs-compute cluster terminates, and Lakebase can suspend after 300 seconds. Shared G1 MSK continues to bill under CAPTURE-MSK until the orchestrator tears it down. While running, the D4-specific fallback estimate is `$0.622/hr` for one `m6i.xlarge` driver plus one `c6i.xlarge` worker, using D3's identical-spec formula `0.20 * DBU + EC2`: `(0.69 + 0.61) DBU/h * $0.20 + ($0.192 + $0.170) EC2/h`. The `0.69 DBU/h` driver number is an estimate. Add active Lakebase CU usage; system billing replaces this estimate during benchmark runs.

## Known Quirks

- The first start may read old retained topic events from offset 0 if the checkpoint volume is empty, which is expected for a new architecture target.
- The micro-batch apply runs on the Spark driver through `psycopg` executemany and preserves one Postgres transaction per batch.
- The driver-side collect/apply design is intentionally unchanged in this fix round. Its observed throughput ceiling is about 1,000-3,300 records/s per batch; higher throughput work would need a different apply design and is out of scope here.
- `failOnDataLoss=false` is intentional for retained shared topics and restart resilience. Correctness reconciliation catches any source/target divergence.
- `psycopg[binary]==3.2.13` is installed as a pinned job library. A fully offline wheel in UC/workspace would remove the runtime PyPI dependency, but was not added in this fix round.
- Review evidence includes two exact failure fixes: run `62512303661351` failed with `TABLE_OR_VIEW_NOT_FOUND d4_bronze_batch`, fixed by replacing the temporary-view bronze `MERGE` with idempotent Delta append; run `691002859338844` failed after three restarts with `FileNotFoundError status.json.tmp`, fixed by splitting driver heartbeat and batch status into separate files with UUID temp names and best-effort writes.

