# Stack `arch-x2`

X2 runs Debezium Server 3.8.0.Final as one ECS Fargate service in the benchmark VPC private subnets. It pulls
SQL Server CDC from `172.28.0.10:1433` through the Cloudflare Mesh route and writes directly to Lakebase with the
Debezium JDBC sink. Offsets and schema history are on EFS, mounted at `/debezium/state`, so stopping the Fargate
service does not force a new snapshot.

The stack creates an ECR repository and this PR includes a Dockerfile for the requested custom image. The live
smoke-tested task definition currently runs `quay.io/debezium/server:3.8.0.Final` directly and bootstraps the
PostgreSQL JDBC driver plus `application.properties` at startup; uploading Debezium's large base layer to the new
ECR repo repeatedly stalled during the build task.

State: `s3://sqllb-bench-tfstate-332745928618/arch-x2/terraform.tfstate` with native S3 locking. The stack reads
VPC and private subnets from `shared-network/terraform.tfstate`.

Apply sequence:

```sh
archs/x2/setup-lakebase.sh
export TF_VAR_owner=alex.feng@databricks.com
terraform -chdir=infra/stacks/arch-x2 init
terraform -chdir=infra/stacks/arch-x2 apply
terraform -chdir=infra/stacks/arch-x2 output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/arch-x2.json
archs/x2/build-push.sh  # optional until the ECR base-layer upload issue is resolved; live task uses bootstrap
```

The ECS service is created with desired count `0`. Start it only after
`/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/rtt-baseline.json` has a non-null `rtt_ms`.
