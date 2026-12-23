# X2 Runbook: Debezium Server ECS JDBC Sink to Lakebase

## What Runs

X2 is one ECS Fargate service, `sqllb-bench-x2`, in the benchmark VPC private subnets. The smoke-tested task runs
`quay.io/debezium/server:3.8.0.Final` and bootstraps the PostgreSQL JDBC driver plus `application.properties` at
startup. Debezium reads SQL Server CDC from `bench_cdc.dbo.probe` and `bench_cdc.dbo.orders` as `bench_reader`,
stores offsets and schema history on EFS, and writes direct JDBC upserts/deletes into Lakebase `sqllb-x2`, schema
`bench`.

Target tables:

- `bench.probe`, primary key `probe_id`
- `bench.orders`, primary key `order_id`

Secrets:

- SQL Server reader: AWS Secrets Manager `sqllb-bench/sqlserver/bench-reader`
- Lakebase native role: AWS Secrets Manager `sqllb-bench/lakebase/x2`
- Local copies for harness/probe use are appended to the main checkout `.env`

## Build And Apply

```sh
archs/x2/setup-lakebase.sh
export TF_VAR_owner=alex.feng@databricks.com
terraform -chdir=infra/stacks/arch-x2 init
terraform -chdir=infra/stacks/arch-x2 apply
terraform -chdir=infra/stacks/arch-x2 output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/arch-x2.json
archs/x2/build-push.sh  # optional until the ECR base-layer upload issue is resolved
```

Terraform creates the ECS service with desired count `0`, so apply does not connect to SQL Server. Wait for:

```sh
jq -e '.rtt_ms != null' /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/rtt-baseline.json
```

before starting the service or running smoke.

## Operate

```sh
archs/x2/control.sh start
archs/x2/control.sh status
archs/x2/control.sh stop
```

`status` prints one JSON line. `stop` sets desired count to `0` and waits for ECS stability.

## Smoke

```sh
archs/x2/smoke.sh
```

The smoke test refuses to run until the RTT file has a non-null `rtt_ms`. It performs five insert/update/delete
samples on each target table, verifies deletes by observing target row count `0`, restarts the ECS service, writes
one more probe row, and leaves the service stopped.

## Destroy

Stop the service first:

```sh
archs/x2/control.sh stop
terraform -chdir=infra/stacks/arch-x2 destroy
```

Delete or purge `sqllb-x2` only when the benchmark owner approves it; Lakebase project IDs stay reserved during soft
delete.

## Cost While Stopped

When stopped, the Fargate task is at desired count `0`, so there is no ECS vCPU/memory charge. Remaining X2-specific
cost is ECR image storage, CloudWatch log storage, minimal EFS storage for offsets/schema history, and the Lakebase
project storage/control plane. Lakebase compute is configured for scale-to-zero with a 300 second suspend timeout.

## Known Quirks

- Debezium Server JDBC sink is simpler than Kafka Connect and has weaker delivery/error semantics. X2 relies on
  idempotent JDBC upserts and persisted EFS offsets.
- `schema.evolution=basic` can add columns but cannot drop or change column types.
- The Debezium Server distribution does not bundle target JDBC drivers, so the image adds PostgreSQL JDBC
  `42.7.8`. The live task currently downloads the same driver at startup because pushing Debezium's large base
  layer to the new ECR repo repeatedly stalled.
