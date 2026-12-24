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

For PostgreSQL targets, AWS DMS batch apply cannot preserve transactional integrity for readers; `BatchApplyPreserveTransaction` is ignored in practice. `x3-batch` can have temporary lapses where readers observe partial transactions while a batch is being applied.

## Start, Stop, Status

```bash
X3_VARIANT=lowlat archs/x3/control.sh prepare
X3_VARIANT=lowlat archs/x3/control.sh pause
X3_VARIANT=lowlat archs/x3/control.sh resume
X3_VARIANT=lowlat archs/x3/control.sh stop
archs/x3/control.sh status
```

`prepare` records the current shared CDC capture-job settings, configures local SQL Server distribution/publishing for `bench_cdc`, starts the selected DMS task with `start-replication --cdc-start-time <current UTC>`, and waits for DMS task logs to show source reading resumed and an event/no-event fetch for this start. It intentionally starts CDC fresh for each run window so DMS does not replay an old saved checkpoint. Before publishing outside a harness run, it verifies AWS access with `sts get-caller-identity`, waits for other `*_WINDOW` shared-source markers to clear, and atomically creates `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/X3_PROOF_WINDOW`. Inside a harness run, `RUN_IN_PROGRESS` is the lock and must belong to X3. `pause`/`resume` are DMS-only for the outage profile: they stop and resume the selected replication task from its saved checkpoint without touching SQL Server publishing or CDC. Resume also remaps the DMS tables, so that overhead is part of X3 outage catch-up. `stop` stops all X3 DMS tasks, then restores SQL Server only if X3 is actually prepared or dirty (saved state file, published DB, distributor, DMS publication, or safeguard table). If X3 is unprepared, `stop` is a strict no-op on SQL Server.

When restore is needed, `stop` records a stop marker, takes the X3 stop lock under `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/archs/X3`, drops DMS publications/unpublishes `bench_cdc`, removes the distributor, recreates the CDC capture job, reapplies the exact saved capture settings, runs a log backup, verifies the end-state assertions, removes the saved source-state file, removes `X3_PROOF_WINDOW`, and writes fresh restore evidence to `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/onprem-capture-restored.json`. It refuses to restore unless both X3 DMS tasks are confirmed stopped. `stop` has a 870 s deadline, below the lead's 900 s stop-others kill and the harness 1200 s stop timeout, and reclaims stale locks only when the holder PID is dead and no X3 restore worker is alive. `scripts/x3-source.sh status` reports `evidence_stale_after_last_stop=true` if that evidence predates the latest stop marker.

If AWS becomes unreachable while the source is prepared, `control.sh` writes `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/archs/X3/AWS_UNREACHABLE`. Outside harness runs, `X3_PROOF_WINDOW` remains visible; inside harness runs, `RUN_IN_PROGRESS` remains the shared-source lock. Recovery is: refresh AWS SSO for `aws-sandbox-field-eng_databricks-sandbox-admin`, then run `SQLLB_STATE_DIR=/Users/alex.feng/Documents/db-projects/sqllb-bench-state X3_BUILD_SMOKE=1 /Users/alex.feng/Documents/db-projects/sqllb-bench-state/archs/X3/control.sh stop`.

AWS DMS instance-based replication instances cannot be stopped, so the `dms.r5.large` instance remains billable while idle. The local estimate used by `control.sh status` is `$0.176/hr`; verify with Cost Explorer for final benchmark accounting.

Source-only controls:

```bash
scripts/x3-source.sh disable
scripts/x3-source.sh status
```

`scripts/x3-source.sh enable` is intentionally not a runbook entry point; use `control.sh prepare` so failed starts roll back. `disable` restores saved settings when a run-window state file exists. Without a saved state file it will not set the capture-job polling interval or run a log backup; if there are no X3 source artifacts, it is a read-only no-op.

## SQL Server Source Notes

The source login is `x3_dms`, stored only in `.env` and `sqllb-bench/sqlserver/dms-x3`. It is a dedicated sysadmin login for X3. This intentionally avoids installing the AWS DMS non-sysadmin wrapper objects (`master.awsdms` schema, signed modules, certificates, and `enableNonSysadminWrapper=true`) into the shared SQL Server while other CDC readers are being built.

AWS DMS documentation for self-managed SQL Server says ongoing replication uses native SQL Server replication for tables with primary keys, and MS-CDC for tables without primary keys. The docs separately call out Amazon RDS for SQL Server as the exception where DMS uses MS-CDC for tables with or without primary keys. Because `dbo.probe` and `dbo.orders` both have primary keys and this benchmark source is self-managed SQL Server, X3 cannot use a MS-CDC-only DMS path.

During `prepare`, `scripts/x3-setup-distributor.sh` configures a local distributor, creates `/var/opt/mssql/ReplData` in the SQL Server container, and enables publishing on `bench_cdc`. Starting the DMS task creates an `AR_PUBLICATION_%` publication and SQL Server replaces the CDC capture job with a Log Reader Agent while the database is published. This is why `control.sh stop` must always restore the shared CDC capture job before handoff.

AWS DMS documentation recommends `SafeguardPolicy=RELY_ON_SQL_SERVER_REPLICATION_AGENT` when SQL Server replication is used; X3 keeps that default explicit. `EXCLUSIVE_AUTOMATIC_TRUNCATION` is not used because it requires exclusive truncation control and can stop/disable capture jobs.

The source endpoint uses `ssl_mode=none` because the SQL Server path is protected by the private benchmark VPC route and Cloudflare Mesh tunnel. The target endpoint uses Postgres `ssl-mode=require`.

The DMS source endpoint uses `safeguardPolicy=RELY_ON_SQL_SERVER_REPLICATION_AGENT` and does not set the undocumented `activateSafeguard` extra connection attribute. If DMS creates `dbo.awsdms_truncation_safeguard` during the run window, `control.sh stop` removes it during source restoration.

The benchmark-wide CDC capture-job 5 s vs 1 s pollinginterval experiment does **not** apply to X3. X3's run-window capture mechanism is the SQL Server Log Reader Agent and its DMS profile; X3's tuned knob is only `x3-lowlat` vs `x3-batch`.

Initial snapshot behavior: the tasks use `migration_type=cdc` and `TargetTablePrepMode=DO_NOTHING`, so rows that existed in SQL Server before an X3 task start are not copied. Benchmark reconciliation must be scoped to rows written during the X3 run window unless X3 is changed to use a separate full-load-and-CDC task that reloads the target.

DMS apply exceptions: DMS can write `bench.awsdms_apply_exceptions`; check it after each profile. The smoke helper records row counts separately, but the ECS harness should include the exceptions table in profile notes.

Schema changes: the harness owns the SQL Server profile 7 hook (`dbo_orders_v2`) and restore. X3 relies on DMS `HandleSourceTableAltered` behavior and the Lakebase apply role `x3_dms` owning `bench.probe` and `bench.orders`, so a propagated target `ALTER TABLE` can run under the apply role.

Smoke latency caveat: the local smoke script opens a new `psql` process per poll from the Mac, so the measurements include client/TLS/SCRAM overhead and are not benchmark-quality latency. The ECS probe harness should keep connections open and poll from AWS.

## Lakebase Target

`sqllb-x3` was created with:

- Postgres 17
- autoscaling min/max: 2-16 CU
- scale-to-zero suspend timeout: 300 s
- tags: `project=sqllb-bench`, `architecture=x3`
- native login enabled for role `x3_dms`
- `x3_dms` has `USAGE, CREATE` on schema `bench` because DMS creates its `awsdms_apply_exceptions` table even when benchmark target tables are pre-created.
- `x3_dms` owns `bench.probe` and `bench.orders`, per execution-contract §9, so DMS can apply supported target schema changes.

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
  --dimensions Name=ReplicationInstanceIdentifier,Value=sqllb-bench-x3 Name=ReplicationTaskIdentifier,Value=YK3T3BQ76FHKJLFTJZNPQU5MVM \
  --start-time "$START_UTC" --end-time "$END_UTC" \
  --period 60 --statistics Average Maximum

aws --profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2 cloudwatch get-metric-statistics \
  --namespace AWS/DMS \
  --metric-name CDCLatencyTarget \
  --dimensions Name=ReplicationInstanceIdentifier,Value=sqllb-bench-x3 Name=ReplicationTaskIdentifier,Value=YK3T3BQ76FHKJLFTJZNPQU5MVM \
  --start-time "$START_UTC" --end-time "$END_UTC" \
  --period 60 --statistics Average Maximum
```

Use suffix `U5O4C4WVZJEYTDZ5UKMRUGQ6SE` for `x3-batch`. The suffixes are the final token in each task ARN in `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/arch-x3.json`.

## Destroy

1. `archs/x3/control.sh stop`
2. `scripts/x3-source.sh disable`
3. If destroying the stack, handle account-wide `dms-cloudwatch-logs-role` carefully before destroy; Terraform has `prevent_destroy` because other DMS users may share it. Use `terraform state rm aws_iam_role.dms_cloudwatch_logs aws_iam_role_policy_attachment.dms_cloudwatch_logs` before `terraform destroy` unless the account owner confirms it is unused.
4. `terraform -chdir=infra/stacks/arch-x3 destroy`
5. Delete Secrets Manager secrets `sqllb-bench/sqlserver/dms-x3` and `sqllb-bench/lakebase/x3`.
6. Delete Lakebase with `databricks postgres delete-project projects/sqllb-x3 --purge --profile sqlserver-lakebase`.
7. Drop SQL Server login `x3_dms` and remove X3 keys from the main `.env`.

`scripts/x3-prepare.sh` is a one-time provisioning helper for Lakebase/schema/secrets. Do not use it during runs; it generates or rotates passwords and updates `.env` only after the user intends to reprovision X3 credentials.

## Manual Recovery

If `scripts/x3-source.sh disable` exits `20`, the live SQL Server source is clean but the current CDC capture-job settings do not match the saved `source-state.json`. Do not delete the state file blindly. Confirm both DMS tasks are stopped, inspect `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/archs/X3/source-state.json`, then restore those exact capture settings with `sys.sp_cdc_change_job` for `pollinginterval`, `maxtrans`, `maxscans`, and `continuous`. Restart the capture job, run `scripts/x3-restore-cdc.sh`, check `ok=true`, `log_scan_sessions_advanced=true`, `bench_cdc.is_published=false`, no distribution DB/distributor/publication/safeguard, and only then remove the state file.

If the capture job is missing after a partial restore, first verify that `bench_cdc` is still CDC-enabled and `cdc.change_tables` still contains `dbo_probe` and `dbo_orders`. If either is missing, stop and escalate because other architectures may be reading those capture instances. If they are intact and both DMS tasks are stopped, recreate the capture job with `sys.sp_cdc_add_job @job_type=N'capture'`, apply the saved settings from `source-state.json`, restart the capture job, run `scripts/x3-restore-cdc.sh`, and keep the state file until the evidence passes.

If `dm_cdc_errors` has a persistent non-18752 error during the X3 run window, the restore gate must continue to fail. Keep `source-state.json`, keep both DMS tasks stopped, inspect the newest rows in `sys.dm_cdc_errors`, and resolve the underlying capture problem before clearing state. Error 18752 during the handoff is expected while SQL Server releases the DMS Log Reader Agent; other errors need manual triage. After fixing the cause, rerun `scripts/x3-source.sh disable`, confirm `onprem-capture-restored.json` has `ok=true` and `log_scan_sessions_advanced=true`, run `scripts/onprem.sh logbackup` if a log backup was not recorded, and only then remove state or resume benchmark work.

## Smoke Evidence

The source endpoint test was run after `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/rtt-baseline.json` reported non-null RTT (`p50=169.84 ms`, `p95=185.43 ms`, `p99=209.67 ms`). Endpoint connection tests:

- source SQL Server endpoint: `successful`
- target Lakebase endpoint: `successful`

Scoped run-window smoke `x3-smoke-20261223T060957Z` ran `prepare -> smoke -> pause -> write I/U/D -> resume -> verify -> stop` with 50 source row operations total and left shared SQL Server restored. The smoke records `kind=smoke`, reads `pollinginterval_s` from the saved source state, excludes a warm-up from latency stats, collects five samples for each I/U/D group, and includes a DMS-only pause/resume check with keep-row and pre-existing-row verification. Artifacts:

- repo: `results/X3/smoke/x3-smoke-20261223T060957Z/summary.json`
- state: `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/results/X3/smoke/x3-smoke-20261223T060957Z/summary.json`

Latency summary:

| group | n | p50 ms | p95/max ms |
|---|---:|---:|---:|
| probe insert | 5 | 1342 | 1387 |
| probe update | 5 | 1410 | 2897 |
| probe delete | 5 | 1356 | 1397 |
| orders insert | 5 | 2812 | 2924 |
| orders update | 5 | 1354 | 1494 |
| orders delete | 5 | 1399 | 2899 |

Warm-up includes DMS startup and SQL Server publishing setup overhead and is excluded from these stats.

Delete verification: `probe_deleted_count=0`, `orders_deleted_count=0`. Pause/resume verification: deleted rows absent, keep-row values `probe_keep_op_seq=2`, `orders_keep_status_version=PAID:2`, and pre-existing rows updated to `probe_existing_op_seq=3`, `orders_existing_status_version=SHIPPED:3`.

Failed build-smoke attempts during this fix round:

- `x3-smoke-20261223T0520*` failed during restore-order debugging; cleanup restored SQL Server and the source-state file was removed after the restore fix.
- `x3-smoke-20261223T0603*` timed out waiting for the warm-up row during DMS startup; cleanup restored SQL Server, and the warm-up source/target leftovers were removed before the successful `x3-smoke-20261223T060957Z` run.

Stopped-cost note: while stopped, the DMS replication instance, its allocated storage, Secrets Manager secrets, CloudWatch Logs, and any Lakebase storage remain billable. Lakebase compute is configured for 300 s suspend/scale-to-zero.

Restore evidence after cleanup is written to `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/onprem-capture-restored.json` and must show:

- `bench_cdc.is_cdc_enabled=true`
- `bench_cdc.is_published=false`
- `change_tables` includes `dbo_probe` and `dbo_orders`
- capture `cdc_jobs` row has the previous polling interval
- capture job is running
- `log_scan_sessions_advanced=true`
- `log_reuse_wait_desc` is not `REPLICATION`
- no `leftover_non_cdc_repl_logreader_jobs`

Round 7 proof after the fresh-start and stop-race fixes is recorded in `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/x3-round7-final-proof.json`. It ran marked `prepare -> start -> write -> stop` windows for `lowlat` and `batch`, with 4 inserted rows in the final proof and 10 total inserted rows including prior failed proof attempts. Both final stops wrote fresh restore evidence, took a new `bench_cdc` log backup, produced no failed-attempt logs, and ended with both DMS tasks stopped and SQL Server unpublished.

Failed Round 7 proof attempts:

- The first lowlat attempt exposed a DMS stop race where `control.sh stop` observed the task running at the final restore gate. The next cleanup stop restored cleanly, and `control.sh` now takes an additional bounded stop/wait pass before restore.
- A later proof helper failed after a successful lowlat stop because it used an invalid `describe-replication-tasks` filter name. The helper failure did not affect SQL Server state; the final proof uses `control.sh status` for task readback.

Round 8 incident note:

- At 09:09, a build smoke published `bench_cdc`; AWS SSO expired before DMS could be stopped, and `wait_task_running` had no deadline. The source stayed published until the 10:54 recovery. Round 8 adds the AWS preflight check, bounded start waits, the AWS unreachable marker, and code-owned shared-source windows to keep that failure mode visible and bounded.
