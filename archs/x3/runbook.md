# Architecture X3: AWS DMS CDC to Lakebase

X3 uses an AWS DMS instance-based replication instance in the benchmark VPC private subnets to pull changes from SQL Server `bench_cdc` and apply them directly to Lakebase Postgres project `sqllb-x3`.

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
X3_VARIANT=lowlat archs/x3/control.sh prepare
X3_VARIANT=lowlat archs/x3/control.sh stop
archs/x3/control.sh status
```

`prepare` records the current shared CDC capture-job polling interval, configures local SQL Server distribution/publishing for `bench_cdc`, starts the selected DMS task, and waits until it is running. `stop` stops all X3 DMS tasks, drops DMS publications/unpublishes `bench_cdc`, removes the distributor if clean, recreates the CDC capture job at the previously recorded polling interval, runs a log backup, and writes restore evidence to `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/onprem-capture-restored.json`.

AWS DMS instance-based replication instances cannot be stopped, so the `dms.r5.large` instance remains billable while idle. The local estimate used by `control.sh status` is `$0.176/hr`; verify with Cost Explorer for final benchmark accounting.

## SQL Server Source Notes

The source login is `x3_dms`, stored only in `.env` and `sqllb-bench/sqlserver/dms-x3`. It is a dedicated sysadmin login for X3. This intentionally avoids installing the AWS DMS non-sysadmin wrapper objects (`master.awsdms` schema, signed modules, certificates, and `enableNonSysadminWrapper=true`) into the shared SQL Server while other CDC readers are being built.

AWS DMS documentation for self-managed SQL Server says ongoing replication uses native SQL Server replication for tables with primary keys, and MS-CDC for tables without primary keys. The docs separately call out Amazon RDS for SQL Server as the exception where DMS uses MS-CDC for tables with or without primary keys. Because `dbo.probe` and `dbo.orders` both have primary keys and this benchmark source is self-managed SQL Server, X3 cannot use a MS-CDC-only DMS path.

During `prepare`, `scripts/x3-setup-distributor.sh` configures a local distributor, creates `/var/opt/mssql/ReplData` in the SQL Server container, and enables publishing on `bench_cdc`. Starting the DMS task creates an `AR_PUBLICATION_%` publication and SQL Server replaces the CDC capture job with a Log Reader Agent while the database is published. This is why `control.sh stop` must always restore the shared CDC capture job before handoff.

AWS DMS documentation recommends `SafeguardPolicy=RELY_ON_SQL_SERVER_REPLICATION_AGENT` when SQL Server replication is used; X3 keeps that default explicit. `EXCLUSIVE_AUTOMATIC_TRUNCATION` is not used because it requires exclusive truncation control and can stop/disable capture jobs.

The benchmark-wide CDC capture-job 5 s vs 1 s pollinginterval experiment does **not** apply to X3. X3's run-window capture mechanism is the SQL Server Log Reader Agent and its DMS profile; X3's tuned knob is only `x3-lowlat` vs `x3-batch`.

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

Scoped run-window smoke `x3-smoke-20261223T044219Z` ran `prepare -> smoke -> stop` with 12 source row operations total and left shared SQL Server restored. Artifacts:

- repo: `results/X3/x3-smoke-20261223T044219Z/summary.json`
- state: `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/results/X3/x3-smoke-20261223T044219Z/summary.json`

Latency summary:

| group | n | p50 ms | p95/max ms |
|---|---:|---:|---:|
| probe insert | 2 | 52707 | 102375 |
| probe update | 2 | 1376.5 | 1404 |
| probe delete | 2 | 1390 | 1404 |
| orders insert | 2 | 1418 | 1466 |
| orders update | 2 | 2172.5 | 2961 |
| orders delete | 2 | 1687 | 1953 |

The first probe insert includes DMS startup and SQL Server publishing setup overhead inside the run window. Subsequent samples were about 1.3-3.0 s.

Delete verification: `probe_deleted_count=0`, `orders_deleted_count=0`.

Restore evidence after cleanup is written to `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/onprem-capture-restored.json` and must show:

- `bench_cdc.is_cdc_enabled=true`
- `bench_cdc.is_published=false`
- `change_tables` includes `dbo_probe` and `dbo_orders`
- capture `cdc_jobs` row has the previous polling interval
- capture job is running
- `log_scan_sessions_advanced=true`
- `log_reuse_wait_desc` is not `REPLICATION`
- no `leftover_non_cdc_repl_logreader_jobs`
