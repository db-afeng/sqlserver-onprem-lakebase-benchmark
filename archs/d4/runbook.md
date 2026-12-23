# D4: Debezium -> MSK -> Spark Micro-Batch -> Lakebase + Delta Bronze

D4 is the Databricks micro-batch path for group G1. It consumes the shared CAPTURE-MSK Debezium topics, appends every Kafka record to a Delta bronze table, and applies the deduped latest event per primary key to Lakebase inside `foreachBatch`.

```
bench_cdc CDC -> CAPTURE-MSK -> MSK sqllb.bench_cdc.dbo.{probe,orders}
                    -> Databricks classic DBR 18 cluster sqllb-bench-d4-microbatch
                    -> Delta lakebase_sqlserver_catalog.sqllb_d4.bronze_events
                    -> Lakebase sqllb-d4 bench.probe / bench.orders
```

## What Runs Where

| Piece | Where | Managed by |
|---|---|---|
| Lakebase project `sqllb-d4`, schema `bench`, tables `probe` and `orders`, roles `bench_apply` and `bench_probe` | Databricks Lakebase | `archs/d4/lakebase.sh setup` |
| Secret `sqllb-bench/lakebase/d4` and `.env` `LAKEBASE_D4_*` | AWS Secrets Manager and main checkout `.env` | `lakebase.sh` |
| Secret scope `sqllb-bench`, key `lakebase-d4` | Databricks workspace secrets | `lakebase.sh`; consumed by Spark |
| UC schema/volume/table `lakebase_sqlserver_catalog.sqllb_d4` | Unity Catalog | Spark job creates if missing |
| Cluster `sqllb-bench-d4-microbatch` | Databricks classic dedicated DBR 18, one worker, on-demand, no autoscaling/spot | `control.sh` |
| Streaming run | Databricks one-time job on the cluster | `control.sh start` / `outage-end` |

## Apply Semantics

The Spark job reads Kafka with MSK IAM:

- `kafka.security.protocol=SASL_SSL`
- `kafka.sasl.mechanism=AWS_MSK_IAM`
- `kafka.sasl.jaas.config=shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;`
- `kafka.sasl.client.callback.handler.class=shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler`

Every micro-batch first appends raw records to `lakebase_sqlserver_catalog.sqllb_d4.bronze_events`, including tombstones. It then parses Debezium JSON envelopes, ignores null tombstones for apply, dedupes to the latest event per table/PK by `source.commit_lsn`, `source.change_lsn`, `source.ts_ms`, partition and offset, and applies:

- `c`, `u`, `r`: `INSERT ... ON CONFLICT DO UPDATE`
- `d`: `DELETE FROM bench.<table> WHERE pk = ?`

The target tables are owned by native Postgres role `bench_apply` per contract §9. The role password is stored in AWS Secrets Manager, Databricks secret scope `sqllb-bench`, and the main `.env`; it is not printed. This build chooses native PG auth rather than OAuth because long-running Spark tasks need a stable credential and the secret can be rotated by rerunning `lakebase.sh setup`.

## Control

```sh
archs/d4/lakebase.sh setup
archs/d4/lakebase.sh check

archs/d4/control.sh start          # starts CAPTURE-MSK if needed, starts cluster, submits stream, waits for first micro-batch
archs/d4/control.sh outage-start   # cancels stream only, cluster stays running
archs/d4/control.sh outage-end     # submits stream again and waits for first micro-batch
archs/d4/control.sh status         # one-line JSON
archs/d4/control.sh stop           # cancels stream and terminates cluster
```

`D4_TRIGGER` controls Spark `processingTime`. Supported values used by the build smoke and harness are `1 second`, `5 seconds` and `10 seconds`. The default for G1 is `1 second`; the orchestrator runs the trigger sweep by setting `D4_TRIGGER`.

The cluster reuses the instance profile produced by the parallel D3 task in `<state>/outputs/spark-msk-access.json`; D4 does not create another profile. `control.sh start` records the cluster cold-start time in `<state>/outputs/arch-d4.json`.

## Smoke

```sh
D4_TRIGGER="1 second"  archs/d4/smoke.sh iud --n 5
D4_TRIGGER="5 seconds" archs/d4/smoke.sh iud --n 3
D4_TRIGGER="10 seconds" archs/d4/smoke.sh iud --n 3
```

The smoke uses `bench_writer`, sleeps a random 0-5 seconds before each source write, keeps a persistent Lakebase polling connection, records UTC timestamps and the current capture agent/polling interval from SQL Server, verifies I/U/D for both tables, checks deletes are gone, and queries the bronze table for the touched IDs. Results go to `results/D4/smoke/<date>/` with `"kind": "smoke"`.

## Cost

When stopped, D4 itself is intended to bill `$0/hr`: the Spark stream is cancelled, the cluster is terminated, and Lakebase can suspend after 300 seconds. Shared G1 MSK continues to bill under CAPTURE-MSK until the orchestrator tears it down. While running, the D4-specific estimate is the classic cluster plus active Lakebase CU usage; the fallback estimate in status is currently `$1.12/hr` for the cluster and is replaced by system billing during benchmark runs.

## Known Quirks

- The first start may read old retained topic events from offset 0 if the checkpoint volume is empty, which is expected for a new architecture target.
- Replaying an uncommitted micro-batch can append duplicate raw records to bronze. Lakebase apply remains idempotent for the replayed batch via upsert/delete by key.
- The micro-batch apply runs on the Spark driver through `psycopg`; this is intentionally simple and preserves one Postgres transaction per batch.

