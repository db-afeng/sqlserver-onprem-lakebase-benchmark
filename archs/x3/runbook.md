# Architecture X3: AWS DMS CDC to Lakebase

X3 uses an AWS DMS instance-based replication instance in the benchmark VPC private subnets to pull SQL Server CDC changes from `bench_cdc` and apply them directly to Lakebase Postgres project `sqllb-x3`.

## Topology

- Source: SQL Server `172.28.0.10:1433`, database `bench_cdc`, tables `dbo.probe` and `dbo.orders`.
- Network path: DMS private ENI -> VPC route for `172.28.0.0/24` -> Cloudflare Mesh relay -> on-prem tunnel -> SQL Server.
- Target: Lakebase project `sqllb-x3`, branch `production`, endpoint `primary`, database `databricks_postgres`, schema `bench`.
- DMS instance: `sqllb-bench-x3`, class `dms.r5.large`, engine `3.6.1`, single-AZ, not public.
- DMS source secret: AWS Secrets Manager `sqllb-bench/sqlserver/dms-x3`.
- DMS target secret: AWS Secrets Manager `sqllb-bench/lakebase/x3`.
- DMS security group egress: SQL Server `172.28.0.0/24:1433`, Lakebase Postgres `0.0.0.0/0:5432`, and AWS APIs `0.0.0.0/0:443` for Secrets Manager and CloudWatch Logs.

Target tables are pre-created and the DMS tasks use `TargetTablePrepMode=DO_NOTHING`.

## Variants

Only one task runs at a time.

- `lowlat`: task `x3-lowlat`, `BatchApplyEnabled=false`, `MinTransactionSize=1`, `CommitTimeout=1`.
- `batch`: task `x3-batch`, `BatchApplyEnabled=true`, `BatchApplyTimeoutMin=1`, `BatchApplyTimeoutMax=5`, `BatchSplitSize=1000`.

Select the variant with `X3_VARIANT=lowlat` or `X3_VARIANT=batch`. The harness exposes the same knob.

## Start, Stop, Status

```bash
X3_VARIANT=lowlat archs/x3/control.sh start
X3_VARIANT=lowlat archs/x3/control.sh stop
archs/x3/control.sh status
```

`stop` stops the selected DMS replication task. AWS DMS instance-based replication instances cannot be stopped, so the `dms.r5.large` instance remains billable while idle. The local estimate used by `control.sh status` is `$0.176/hr`; verify with Cost Explorer for final benchmark accounting.

## SQL Server Source Notes

The source login is `x3_dms`, stored only in `.env` and `sqllb-bench/sqlserver/dms-x3`. It is a dedicated sysadmin login for X3. This intentionally avoids installing the AWS DMS non-sysadmin wrapper objects (`master.awsdms` schema, signed modules, certificates, and `enableNonSysadminWrapper=true`) into the shared SQL Server while other CDC readers are being built.

Testing with DMS 3.6.1 showed that the task still requires local MS-Replication publishing metadata even though the benchmark tables are CDC-enabled and have primary keys. `scripts/x3-setup-distributor.sh` configures a local distributor, creates `/var/opt/mssql/ReplData` in the SQL Server container, and enables publishing on `bench_cdc`. It does not change the CDC capture job settings.

AWS DMS documentation recommends keeping MS-CDC polling compatible with DMS 3.5.3+ and choosing a safeguard policy. X3 leaves the shared CDC capture job unchanged during build and smoke; run-phase tuning may set `pollinginterval=1` only during X3's serialized run window, then restore it. X3 explicitly uses DMS Safeguard with `RELY_ON_SQL_SERVER_REPLICATION_AGENT`, the default policy, because `EXCLUSIVE_AUTOMATIC_TRUNCATION` requires exclusive control and can stop/disable MS-CDC jobs, which would interfere with Debezium readers of the same database.

Do not change the CDC capture job settings outside the orchestrated X3 run window.

## Lakebase Target

`sqllb-x3` was created with:

- Postgres 17
- autoscaling min/max: 2-16 CU
- scale-to-zero suspend timeout: 300 s
- tags: `project=sqllb-bench`, `architecture=x3`
- native login enabled for role `x3_dms`
- `x3_dms` has `USAGE, CREATE` on schema `bench` because DMS creates its `awsdms_apply_exceptions` table even when benchmark target tables are pre-created.

Schema:

```sql
CREATE SCHEMA IF NOT EXISTS bench;
CREATE TABLE bench.probe (
  probe_id bigint PRIMARY KEY,
  run_id varchar(64) NOT NULL,
  op_seq integer NOT NULL,
  client_sent_utc timestamp(6) NOT NULL,
  db_commit_utc timestamp(6),
  payload varchar(256)
);
CREATE TABLE bench.orders (
  order_id bigint PRIMARY KEY,
  customer_id integer NOT NULL,
  status varchar(16) NOT NULL,
  amount numeric(12,2) NOT NULL,
  note varchar(400),
  version integer NOT NULL,
  updated_utc timestamp(6) NOT NULL
);
```

## CloudWatch Metrics

DMS emits task metrics in namespace `AWS/DMS`. During a run, read source and target CDC latency with:

```bash
aws --profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2 cloudwatch get-metric-statistics \
  --namespace AWS/DMS \
  --metric-name CDCLatencySource \
  --dimensions Name=ReplicationTaskIdentifier,Value=x3-lowlat \
  --start-time "$START_UTC" --end-time "$END_UTC" \
  --period 60 --statistics Average Maximum

aws --profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2 cloudwatch get-metric-statistics \
  --namespace AWS/DMS \
  --metric-name CDCLatencyTarget \
  --dimensions Name=ReplicationTaskIdentifier,Value=x3-lowlat \
  --start-time "$START_UTC" --end-time "$END_UTC" \
  --period 60 --statistics Average Maximum
```

Use `x3-batch` for the batch variant.

## Smoke Evidence

The source endpoint test was run after `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/rtt-baseline.json` reported non-null RTT (`p50=169.84 ms`, `p95=185.43 ms`, `p99=209.67 ms`). Endpoint connection tests:

- source SQL Server endpoint: `successful`
- target Lakebase endpoint: `successful`

Smoke run `x3-smoke-20261223T041711Z` wrote 38 row operations total and left the task stopped. Artifacts:

- repo: `results/X3/x3-smoke-20261223T041711Z/summary.json`
- state: `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/results/X3/x3-smoke-20261223T041711Z/summary.json`

Latency summary:

| group | n | p50 ms | p95/max ms |
|---|---:|---:|---:|
| probe insert | 5 | 1440 | 105718 |
| probe update | 5 | 1360 | 2839 |
| probe delete | 5 | 1448 | 2897 |
| orders insert | 5 | 1354 | 2888 |
| orders update | 5 | 1347 | 1467 |
| orders delete | 5 | 1395 | 3003 |

The first probe insert includes DMS start/recovery overhead after prior configuration retries. Subsequent samples were about 1.3-3.0 s.

Delete verification: `probe_deleted_count=0`, `orders_deleted_count=0`.

Stop/resume checkpoint verification:

- stopped task, wrote inserts/updates/deletes to both tables, restarted task
- kept probe visible with `op_seq=2`
- deleted probe absent
- kept order visible with `status=PAID`, `version=2`
- deleted order absent
