# X1: Debezium → MSK → Debezium JDBC sink → Lakebase (Kafka Connect on ECS Fargate)

The OSS baseline, closest to a typical customer stack (docs/01 §2 X1). The capture is shared with D3/D4 (`archs/capture-msk/runbook.md`). X1's own pieces are the JDBC sink and the Lakebase project `sqllb-x1`. Group **G1** (X1, D3, D4 run together on one capture).

```
bench_cdc (CDC) ──▶ CAPTURE-MSK source ──▶ MSK topics sqllb.bench_cdc.dbo.{probe,orders}
                                              │  consumer group connect-sqllb-x1-jdbc-sink
                                              ▼
                     ECS Fargate service sqllb-bench-x1-sink (cluster sqllb-bench-x1, ARM64 2 vCPU / 4 GB)
                     Kafka Connect 3.9.2 worker (group sqllb-x1-connect) + Debezium JDBC sink 3.8.0.Final, 4 tasks
                                              │  NAT egress, TLS (sslmode=require), role bench_apply
                                              ▼
                     Lakebase sqllb-x1 (production/primary, 2-16 CU, scale-to-zero 300 s): bench.probe, bench.orders
```

**Runtime:** this was meant to run on MSK Connect. The sandbox SSO role has no `kafkaconnect:*` permission, so it uses the design's fallback instead: self-managed Kafka Connect on ECS Fargate, with the same plugins on the same Connect 3.9.x line. Details are in the CAPTURE-MSK runbook. The image is `sqllb-bench/kafka-connect@sha256:fd133fa5...` (pinned by digest, built by `infra/stacks/capture-msk/connect-image/build.sh`).

## What runs where

| Piece | Where | Managed by |
|---|---|---|
| Lakebase project `sqllb-x1`, endpoint config, schema `bench` + tables, roles `bench_apply` / `bench_probe`, secret `sqllb-bench/lakebase/x1`, `.env` `LAKEBASE_X1_*` | Databricks workspace `sqlserver-lakebase` + AWS Secrets Manager | `archs/x1/lakebase.sh setup` (idempotent; Databricks CLI `postgres`, contract §8) |
| ECS cluster `sqllb-bench-x1`, service/task `sqllb-bench-x1-sink`, exec/task roles, log group `/sqllb-bench/connect/x1`, Connect internal topics `__sqllb_x1_connect_{configs,offsets,status}` | AWS | Terraform `infra/stacks/arch-x1` (state `arch-x1/terraform.tfstate`). The desired count belongs to `control.sh` |
| Connector `sqllb-x1-jdbc-sink` | Registered by the container entrypoint (`PUT /connectors/<name>/config`) | Config in Terraform (`connect.tf`, output `sink_connector_config`) |

## Target

| | |
|---|---|
| Project / branch / endpoint | `sqllb-x1` / `production` / `primary`. Host in `<state>/outputs/lakebase-x1.json` and secret key `host`. Read back: min 2 CU, max 16 CU, suspend 300 s, suspension on |
| Database / schema | `databricks_postgres` / `bench` |
| Tables | `bench.probe`, `bench.orders`: same column names as the source, contract §3 types (`bigint`, `integer`, `varchar(n)`, `numeric(12,2)`, `timestamp(6)`). Created by `lakebase.sh` |
| Apply role | `bench_apply`. It **owns** schema `bench` and both tables (contract §9), so `schema.evolution=basic` can `ALTER TABLE ... ADD COLUMN` |
| Reader role | `bench_probe` (SELECT only; INSERT refused), for the probe harness |
| Secret | `sqllb-bench/lakebase/x1`: `host, port, database, schema, username, password, probe_username, probe_password, jdbc_url, ...` |

## Sink settings (Debezium JDBC sink 3.8.0.Final)

`topics=sqllb.bench_cdc.dbo.probe,sqllb.bench_cdc.dbo.orders`, `collection.name.format=bench.${source.table}`, `insert.mode=upsert`, `primary.key.mode=record_key`, `delete.enabled=true`, `schema.evolution=basic`, `use.time.zone=UTC`, `connection.url=jdbc:postgresql://<host>:5432/databricks_postgres?sslmode=require&...`. Credentials come from `${env:LAKEBASE_USER}` / `${env:LAKEBASE_PASSWORD}` (ECS injects them from Secrets Manager; `EnvVarConfigProvider`).

- **Deletes:** applied from the `op=d` event. The tombstone that follows has no `source` block for the table name, so a `Filter` + `RecordIsTombstone` transform drops it instead of logging a warning per delete.
- **Latency:** `tasks.max=4`, one task per partition (probe 1 + orders 3), so probes never queue behind an orders batch. `batch.size=500`. Pool `min_size=1`, `max_size=4`. `flush.max.retries=120` with `flush.retry.delay.ms=500` rides out a Lakebase cold start of about 60 s. `hibernate.c3p0.testConnectionOnCheckout=true` drops pooled connections that died while Lakebase was suspended.
- **Worker:** `offset.flush.interval.ms=200`. The JDBC sink writes a partial batch (< `batch.size`) only when Kafka Connect flushes/commits, and with Connect's default of 60 s the build smoke measured **55-60 s** of sink delay per change. With 200 ms that delay is gone (see evidence). Also `consumer.auto.offset.reset=earliest` (the first start reads the topics from the beginning), `consumer.fetch.max.wait.ms=100`, `consumer.allow.auto.create.topics=false`.

## Control

```sh
<state>/archs/X1/control.sh start         # ensure CAPTURE-MSK is running (no-op if it is), then sink desired=1, wait RUNNING
<state>/archs/X1/control.sh stop          # sink desired=0 ONLY, wait until running + pending == 0 (shared capture keeps running)
<state>/archs/X1/control.sh outage-start  # = stop   (profile 6)
<state>/archs/X1/control.sh outage-end    # = start of the sink only
<state>/archs/X1/control.sh status        # one JSON line; exit 0 running / 3 stopped / 1 error or transitional
<state>/archs/X1/control.sh logs 15
archs/x1/lakebase.sh check                # endpoint 2-16 CU / 300 s / suspension on, read back
archs/x1/smoke.sh iud --n 5               # I/U/D smoke with rough latencies (Mac clock)
archs/x1/smoke.sh reconcile               # read-only full compare source vs target
```

Robustness: the start and stop waits ride out up to 5 consecutive `describe-services` or `update-service` failures, 5 s apart, and give up on the 6th (X2-style). AWS calls are bounded (connect 10 s, read 30 s). `start` and `outage-end` fail fast on `rolloutState=FAILED`, while `stop` and `outage-start` ignore the rollout state and wait only for running + pending == 0. `start` has one budget, `START_TIMEOUT_S` (default 1500 s), for both phases. The capture start gets at most 900 s of it and always leaves 300 s for the sink. `STOP_TIMEOUT_S` defaults to 600 s. Overrides are clamped to 1770 s and 870 s, inside `control.start_timeout_s` / `stop_timeout_s` (1800 / 900 s) minus 30 s.

Measured timings: stop about 13 s (SIGTERM, offsets committed), start 55-135 s (Fargate start + image pull + Connect start). The consumer group `connect-sqllb-x1-jdbc-sink` keeps its committed offsets while the sink is stopped, so the next start resumes there. Delivery is at-least-once, and upserts and key deletes are idempotent.

## Smoke evidence (2026-12-23), `results/X1/smoke/20261223/`

| Check | Result |
|---|---|
| Initial snapshot | Source `snapshot.mode=initial`: 5 probe + 3 orders rows already in `bench_cdc` (other builds' rows) were emitted as `op=r`, and the sink loaded them. Full reconcile source vs target: all rows and all values equal |
| I/U/D, n=5 per op per table (04:44-04:47Z) | 30/30 propagated with all values equal. Deleted rows are gone (0 left). Median 4.9 s (2.8-13.0 s). **Capture caveat:** inside the 04:06-04:47Z window, when X3's publication could have had the Log Reader Agent filling the change tables |
| I/U/D, n=2 per op per table, after the restore | see `smoke-iud-n2.json` (recorded capture agent: CDC capture job, pollinginterval 5 s) |
| Sink delay before the flush fix | 55-60 s Kafka → Lakebase per change (Kafka timestamps vs visibility). Fixed with `offset.flush.interval.ms=200` |
| Source stop/start | Resumed from the stored LSN (`Found previous partition offset`, `Snapshot ended ... status=SKIPPED`). Rows written while it was stopped arrived |
| Sink stop/start | Resumed from committed offsets (`Setting offset for partition ... to the committed offset`). 2 rows written while it was stopped arrived after the 135 s start. The follow-up deletes took 6.2 s and 4.8 s |

Latency method: Mac clock. Commit = midpoint of execute+commit on a local SQL Server connection. Visible = midpoint of the first back-to-back Lakebase poll from the Mac (~200 ms RTT to us-west-2) that sees the change. So each sample carries about ±0.1 s of error. The rough split from Kafka record timestamps: SQL Server commit → CDC change table ≈ 3.3 s (scan cycle of 5 s), → Debezium → Kafka ≈ 1 s, → sink → Lakebase sub-second after the fix. The AWS-side probe harness measures this properly.

## Build / destroy

```sh
export TF_VAR_owner=alex.feng@databricks.com
archs/x1/lakebase.sh setup                                       # Lakebase project, schema, roles, secret, .env
cd infra/stacks/arch-x1 && terraform init && terraform apply      # needs capture-msk applied (image, topics)
terraform output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/arch-x1.json
<state>/archs/X1/control.sh start
# destroy
<state>/archs/X1/control.sh stop && terraform destroy && archs/x1/lakebase.sh destroy --yes
```

## Cost (us-west-2 list prices, 2026-12)

| Resource | $/h | Bills while stopped? |
|---|---|---|
| Sink task, Fargate ARM 2 vCPU / 4 GB ($0.03238/vCPU-h + $0.00356/GB-h) | 0.079 | no (desired count 0) |
| Lakebase `sqllb-x1`, 2-16 CU | CU-h while active | only while the compute is up. It suspends after 300 s idle once the sink is stopped |
| Shared: MSK ($0.653/h) and the capture source task ($0.047/h) | see CAPTURE-MSK | MSK yes |

**X1 itself bills $0/h while stopped** (Lakebase suspends). The shared MSK cluster keeps billing about $0.653/h under CAPTURE-MSK.

## Caveat: self-managed Kafka Connect on Fargate is not managed MSK Connect
Results for X1 (and the shared capture) come from **self-managed** Kafka Connect on ECS Fargate. A customer on managed MSK Connect would see these differences:
- **Worker management:** each ECS service is a single-worker distributed Connect cluster. Our entrypoint registers the connector, reports status (`SQLLB_STATUS` → CloudWatch) and restarts FAILED tasks with a 30 s backoff. MSK Connect does all of that as a service, with its own restart policy.
- **Autoscaling and patching:** fixed capacity (source 1 vCPU / 4 GB, sink 2 vCPU / 4 GB, 1 worker each), with no MSK Connect worker autoscaling and no managed patching. Updates mean rebuilding the digest-pinned image.
- **Restart timing:** stop takes 12-18 s (SIGTERM, offsets committed) and start takes 55-135 s (Fargate scheduling, a 262 MB image pull over NAT, JVM + Connect start). MSK Connect has no pause at all. Stopping means deleting the connector, and a create takes minutes. The outage profile's catch-up time includes our start time.
- **Cost model:** Fargate ARM $0.047/h (source) and $0.079/h (sink), plus about $0.012 of NAT processing per task start (image pull). Equivalent MSK Connect capacity would be $0.11/MCU-h: $0.11/h for 1 MCU and $0.22/h for 2 MCU.
- **Functional equivalence:** the same Debezium 3.8.0.Final plugins and connector configs on the same Kafka Connect 3.9.x line, against the same MSK cluster and topics. Change semantics (ordering, at-least-once delivery, delete handling, offsets) are the same.

## Schema change (profile 7)
The harness owns the hook and the restore (contract §9). It runs `ALTER TABLE dbo.orders ADD loyalty_tier`, then creates capture instance `dbo_orders_v2`. The Debezium source switches to `_v2` on its own once the stream reaches the new instance's start LSN, and its events then carry `loyalty_tier`. The JDBC sink adds `bench.orders.loyalty_tier` on the first such event (`schema.evolution=basic`, since `bench_apply` owns the table). The restore drops `_v2` and the source column. The Lakebase column stays, because the sink never drops columns.
