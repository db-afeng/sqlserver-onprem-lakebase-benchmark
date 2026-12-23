# CAPTURE-MSK: shared Debezium → MSK capture (G1: D3, D4, X1)

One capture feeds three apply engines (docs/01 §2): a Debezium SQL Server source reads `bench_cdc` CDC and writes Debezium change events to MSK Provisioned. X1 (Debezium JDBC sink), D3 (Spark RTM) and D4 (Spark micro-batch) consume the same topics.

```
SQL Server 172.28.0.10 (Mac, bench_cdc CDC) ◀── Mesh route ── ECS Fargate service sqllb-bench-capture-source
                                                                (Kafka Connect 3.9.2 worker, Debezium 3.8.0.Final, 1 task)
                                                                    │ IAM/TLS 9098, acks=all
                                                                    ▼
                                         MSK sqllb-bench-msk (3 x kafka.m7g.large, Kafka 3.9.x KRaft, RF3, min ISR 2)
                                           sqllb.bench_cdc.dbo.probe (1 partition) / sqllb.bench_cdc.dbo.orders (3 partitions)
                                                                    │
                                      ┌─────────────────────────────┼─────────────────────────────┐
                                 X1 JDBC sink (ECS Fargate)    D3 Spark RTM (peering)      D4 Spark micro-batch (peering)
```

## Why self-managed Kafka Connect on ECS, not MSK Connect

The plan was MSK Connect (docs/01 decision 7). **The sandbox SSO role can't use MSK Connect at all.** Its permission set (`DatabricksSandboxAdmin` plus the AWS job-function policies) allows `kafka:*` and `kafka-cluster:*` but no `kafkaconnect:*` action. On 2026-12-23, `CreateCustomPlugin`, `CreateWorkerConfiguration` and `CreateConnector` all failed with `AccessDeniedException` (`kafkaconnect:TagResource` when tagged, `kafkaconnect:CreateWorkerConfiguration` when untagged). Granting that permission is an account-admin change. The design's documented fallback is self-managed Kafka Connect on ECS Fargate, so that's what runs here, with the same Debezium 3.8.0.Final plugins on the same Kafka Connect 3.9.x line (3.9.2) that MSK Connect would run.

The fallback is functionally equivalent, and stop/start is simpler: scaling the service to 0 keeps the connector config and offsets in Kafka, so nothing is deleted or recreated. If `kafkaconnect:*` is granted later, the topic layout, connector configs and offsets carry over: point an MSK Connect worker config at the same internal topics.

## What runs where

| Piece | Where | Managed by |
|---|---|---|
| MSK cluster `sqllb-bench-msk`, config, broker SG (9098 from `10.20.0.0/16` and the workspace VPC `10.28.0.0/16`), connect SG (egress only), broker log group | AWS us-west-2, benchmark VPC private subnets | Terraform `infra/stacks/capture-msk` (state `capture-msk/terraform.tfstate`) |
| Topics: data, schema history, heartbeat, Connect internal topics | MSK, via the MSK topic API (`aws_msk_topic`) | Terraform |
| Image `sqllb-bench/kafka-connect:kc3.9.2-dbz3.8.0.Final-r1` (ECR): `apache/kafka:3.9.2` (Java 21) + Debezium SQL Server and JDBC sink 3.8.0.Final + `aws-msk-iam-auth` 2.4.1 | ECR | `connect-image/build.sh` (pinned checksums, arm64) |
| ECS cluster `sqllb-bench-capture-msk`, service `sqllb-bench-capture-source` (Fargate ARM64, 1 vCPU / 4 GB), task/exec roles, log group `/sqllb-bench/connect/capture` | AWS | Terraform. The service's desired count belongs to `control.sh` |
| Connector `sqllb-capture-dbz-sqlserver` | Registered by the container entrypoint (`PUT /connectors/<name>/config`, idempotent) | Config in Terraform (`connect.tf`, output `source_connector_config`) |

Container entrypoint (`connect-image/entrypoint.sh`): starts a single-worker distributed-mode Connect cluster (`group.id=sqllb-capture-connect`) and registers the connector. Every 10 s it logs `SQLLB_STATUS {...}`, which `control.sh` reads through CloudWatch because the REST port isn't reachable from outside the task. It also restarts FAILED tasks with a 30 s backoff, as MSK Connect would. Secrets: ECS injects `bench_reader`'s username/password from Secrets Manager as env vars, and the connector config references them as `${env:SQLSERVER_USER}` / `${env:SQLSERVER_PASSWORD}` (Kafka's `EnvVarConfigProvider`). No secret value is in Terraform state, the task definition or the connector config.

## Topics (read by X1 / D3 / D4)

| Topic | Partitions | Contents |
|---|---|---|
| `sqllb.bench_cdc.dbo.probe` | 1 | change events for `dbo.probe` (key `{probe_id}`) |
| `sqllb.bench_cdc.dbo.orders` | 3 | change events for `dbo.orders` (key `{order_id}`) |
| `sqllb.schema-history.bench_cdc` | 1 | Debezium schema history (internal, keep forever) |
| `__debezium-heartbeat.sqllb` | 1 | heartbeats every 1 s (keeps offsets moving when idle) |
| `__sqllb_capture_connect_{configs,offsets,status}` | 1 / 5 / 5, compacted | the capture Connect cluster's internal topics. Source offsets are keyed by connector name |

All RF 3, `min.insync.replicas=2`. Data topics keep everything (`retention.ms=-1`), so an apply engine added later can rebuild from offset 0. Spark RTM needs task slots ≥ partitions: 4 in total.

**Message format** (JsonConverter with `schemas.enable=true`, so each key and value is `{"schema": ..., "payload": ...}`):
- value `payload`: the Debezium envelope `{before, after, source{ts_ms, commit_lsn, change_lsn, ...}, op, ts_ms}`, where `op` is `c`/`u`/`d`/`r` (`r` = snapshot read). `source.ts_ms` is the SQL Server commit time and `ts_ms` is when Debezium processed it.
- DELETE: an `op=d` event (`before` = old row, `after` = null), then a **tombstone** (same key, null value). `tombstones.on.delete=true`.
- `DATETIME2(7)`: int64 `io.debezium.time.NanoTimestamp` (ns since epoch, the stored UTC wall clock). Spark: `timestamp_micros(x div 1000)`.
- `DECIMAL(12,2)`: `org.apache.kafka.connect.data.Decimal`, which is base64 of the big-endian two's-complement unscaled value, scale 2. Negative amounts occur, so decode as signed.
- Ordering is per key: the Kafka key is the primary key.

Outputs for consumers: `<state>/outputs/capture-msk.json` (`terraform output -json`, plus `source_runtime`, which `control.sh` merges in). Useful keys: `bootstrap_brokers_iam`, `topics`, `message_format`, `msk_cluster_arn`, `msk_security_group_id`, `connect_security_group_id`, `ecr_repository_url`/`connect_image` (reusable Connect image).

MSK IAM client settings for Spark (Databricks shaded classes): `kafka.security.protocol=SASL_SSL`, `kafka.sasl.mechanism=AWS_MSK_IAM`, `kafka.sasl.jaas.config=shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;`, `kafka.sasl.client.callback.handler.class=shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler`. The cluster uses identity-based IAM, so the Spark cluster's instance profile needs `kafka-cluster:Connect/DescribeCluster/DescribeTopic/ReadData/DescribeGroup/AlterGroup` on this cluster. That isn't created here, because the D3/D4 tasks own their compute.

## Source connector settings (Debezium 3.8.0.Final)

`database.names=bench_cdc`, `table.include.list=dbo.probe,dbo.orders`, login `bench_reader`, `database.encrypt=true` + `trustServerCertificate=true`, `snapshot.mode=initial`, `poll.interval.ms=250`, `max.batch.size=2048`, `max.queue.size=8192`, `streaming.delay.ms=0`, `heartbeat.interval.ms=1000`, `tombstones.on.delete=true`, `include.schema.changes=false`, and schema history on MSK with the IAM producer/consumer settings. Worker: `producer.acks=all`, `producer.linger.ms=0`, `offset.flush.interval.ms=1000`.

The CDC capture job's `pollinginterval` (5 s default, 1 s tuned) is a run-time variable set by the harness. Nothing here changes it.

## Control

```sh
<state>/archs/CAPTURE-MSK/control.sh start    # desired count 1, wait until connector + task RUNNING (~55-135 s)
<state>/archs/CAPTURE-MSK/control.sh stop     # desired count 0, wait until running + pending == 0 (~10-18 s; no-op if stopped)
<state>/archs/CAPTURE-MSK/control.sh status   # one JSON line; exit 0 running / 3 stopped / 1 error or transitional
<state>/archs/CAPTURE-MSK/control.sh logs 15  # last 15 min of worker/connector logs
```

**Stop/start without re-snapshotting** (proved below): ECS sends SIGTERM, and the worker commits offsets and stops. The connector config and the offsets stay in `__sqllb_capture_connect_{configs,offsets}`, so the next task re-reads them and Debezium resumes from the stored LSN.

**Robustness (every other architecture's harness run calls `stop` here with check=True):**

- **Transient API errors:** the start and stop waits ride out up to 5 consecutive `describe-services` or `update-service` failures, 5 s apart, and give up on the 6th (X2-style). Each AWS call is bounded (connect 10 s, read 30 s). `status` retries for up to 15 s, then prints `{"state":"error"}` and exits 1.
- **Rollout state:** `start` fails fast if the ECS deployment reports `rolloutState=FAILED`. `stop` ignores the rollout state and waits only for running + pending == 0. The deployment circuit breaker is off in this stack, so FAILED only appears if someone enables it.
- **Deadlines:** `START_TIMEOUT_S` defaults to 900 s and `STOP_TIMEOUT_S` to 600 s. Overrides are clamped to 1770 s and 870 s, 30 s inside the harness's `control.start_timeout_s` / `stop_timeout_s` (1800 / 900 s), so this script always fails first, with a diagnostic.

**Don't stop CAPTURE-MSK during a G1 run** (D3/D4/X1 all need it). `X1 control.sh start` starts it if it's down, and `X1 control.sh stop` never touches it.

## Smoke evidence (2026-12-23)
- **First start (04:27Z):** `No previous offsets found`, then a snapshot of 5 `probe` + 3 `orders` rows (other builds' in-flight smoke rows) in under 1 s, then `Starting streaming`. Snapshot behaviour: `snapshot.mode=initial` emits existing rows once as `op=r`.
- **Stop/start proof (04:34–04:36Z):** stop took 12 s. Two probe rows were inserted while it was stopped (04:34:29.6Z). Start took 81 s. The new task logged `Found previous partition offset ... commit_lsn=0000002e:000023c8:0005`, `A previous offset indicating a completed snapshot has been found`, `Snapshot ended with SnapshotResult [status=SKIPPED ...]` and `Starting streaming`. Both rows reached Lakebase with matching values. Evidence: `archs/x1/evidence/source-restart-*.{json,txt}`. This happened while X3's DMS publication had replaced the CDC capture job with a Log Reader Agent (restored 04:41:41Z, see `<state>/outputs/onprem-capture-restored.json`). That affects capture timing, not the offset-resume behaviour this proves.
- **Source → Kafka timing** (Kafka record timestamps vs `source.ts_ms`, 04:36–04:37Z): commit → Debezium processed ≈ 4.2 s (≈ 3.3 s waiting for the CDC scan, then Debezium) → in Kafka about 0.13 s later.
- **Hardened control.sh proof (22:18–22:20Z, scripts as of a81289b, no source writes):** stop from stopped was a no-op (3 s, no update-service call), start took 63 s and stop 10 s, and X1 stop from stopped was a no-op (2 s). The new task logged `Found previous partition offset`, `Snapshot ended ... status=SKIPPED` and `Starting streaming`, with 0 authorization errors and 0 task restarts. Capture was left stopped, as found. Evidence: `results/X1/smoke/20261223/control-hardening-proof.json` (it also covers the 16 offline fake-aws scenarios).

## Build / apply / destroy

```sh
export TF_VAR_owner=alex.feng@databricks.com
cd infra/stacks/capture-msk && terraform init && terraform apply          # MSK create ~30 min
connect-image/build.sh                                                   # build + push the Connect image (arm64)
terraform output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/capture-msk.json
<state>/archs/CAPTURE-MSK/control.sh start
# destroy: stop X1/D3/D4 consumers and the source, then
terraform destroy                                                        # MSK delete takes ~15-30 min
```

Changing the connector config in `connect.tf` and re-applying rolls the task. Its entrypoint PUTs the new config, and offsets are kept. Image rebuilds need a new tag (ECR tags are immutable): `connect-image/build.sh kc3.9.2-dbz3.8.0.Final-r2`, then set `-var connect_image_tag=...`.

## Cost (us-west-2 list prices, AWS price list 2026-12)

| Resource | $/h | Bills while stopped? |
|---|---|---|
| 3 × `kafka.m7g.large` brokers ($0.204 each) | 0.612 | **yes**, because MSK Provisioned can't be stopped, only deleted |
| Broker storage 3 × 100 GB gp2 ($0.10/GB-month) | 0.041 | **yes** |
| Source task, Fargate ARM 1 vCPU / 4 GB ($0.03238/vCPU-h + $0.00356/GB-h) | 0.047 | no (desired count 0) |
| ECR image (~0.4 GB), CloudWatch logs | ~0 | negligible |

**While stopped: ≈ $0.653/h (≈ $477/month)**, which is MSK alone. Running adds $0.047/h for the source. Delete the cluster at teardown (`terraform destroy`).

## Caveat: self-managed Kafka Connect on Fargate is not managed MSK Connect
Results for X1 (and the shared capture) come from **self-managed** Kafka Connect on ECS Fargate. A customer on managed MSK Connect would see these differences:
- **Worker management:** each ECS service is a single-worker distributed Connect cluster. Our entrypoint registers the connector, reports status (`SQLLB_STATUS` → CloudWatch) and restarts FAILED tasks with a 30 s backoff. MSK Connect does all of that as a service, with its own restart policy.
- **Autoscaling and patching:** fixed capacity (source 1 vCPU / 4 GB, sink 2 vCPU / 4 GB, 1 worker each), with no MSK Connect worker autoscaling and no managed patching. Updates mean rebuilding the digest-pinned image.
- **Restart timing:** stop takes 12-18 s (SIGTERM, offsets committed) and start takes 55-135 s (Fargate scheduling, a 262 MB image pull over NAT, JVM + Connect start). MSK Connect has no pause at all. Stopping means deleting the connector, and a create takes minutes. The outage profile's catch-up time includes our start time.
- **Cost model:** Fargate ARM $0.047/h (source) and $0.079/h (sink), plus about $0.012 of NAT processing per task start (image pull). Equivalent MSK Connect capacity would be $0.11/MCU-h: $0.11/h for 1 MCU and $0.22/h for 2 MCU.
- **Functional equivalence:** the same Debezium 3.8.0.Final plugins and connector configs on the same Kafka Connect 3.9.x line, against the same MSK cluster and topics. Change semantics (ordering, at-least-once delivery, delete handling, offsets) are the same.

## Known quirks
- Maven Central (`repo1.maven.org`) is unreachable from this Mac's network, so `connect-image/build.sh` falls back to Google's official Maven Central mirror. The pinned SHA-1/SHA-256s make the source irrelevant.
- Debezium logs `Cannot parse column default value '(sysutcdatetime())'` once per start. It's harmless: expression defaults aren't evaluated, and every row carries an explicit value.
- Other architecture builds write smoke rows into `bench_cdc` too. Those rows flow through this capture, and that's expected.
- The shared SQL Server's capture mechanism can change under you: a DMS publication replaces the CDC capture job with a Log Reader Agent. Debezium keeps working either way because it reads the change tables, but latency then follows the Log Reader Agent's 5 s, and `pollinginterval` changes have no effect.
