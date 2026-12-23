# Stack `capture-msk`: MSK Provisioned + Debezium SQL Server source on Kafka Connect (shared by D3, D4, X1)

State: `s3://sqllb-bench-tfstate-332745928618/capture-msk/terraform.tfstate` (`use_lockfile = true`). Reads the
`shared-network` stack (VPC, private subnets) with `terraform_remote_state`. It never modifies `infra/aws`.

| File | What |
|---|---|
| `msk.tf` | broker SG (9098 from the benchmark VPC and the workspace VPC `10.28.0.0/16`), connect SG (egress only), MSK configuration (RF 3, min ISR 2, auto topic creation on), cluster (3 x `kafka.m7g.large`, Kafka `3.9.x.kraft`, TLS, IAM only) |
| `topics.tf` | data topics (probe 1 partition, orders 3), schema history, heartbeat, the capture Connect cluster's internal topics |
| `connect.tf` | ECR repo, ECS cluster/service/task (Fargate ARM64), exec + task IAM roles, log group, worker properties and source connector config |
| `connect-image/` | `Dockerfile`, `entrypoint.sh`, `build.sh`: Kafka Connect 3.9.2 + Debezium 3.8.0.Final SQL Server and JDBC sink + aws-msk-iam-auth, pinned checksums, pushed to ECR and pinned by digest |

**MSK Connect fallback:** the sandbox SSO role has no `kafkaconnect:*` permission (every MSK Connect create call
is denied), so the connectors run on self-managed Kafka Connect on ECS Fargate, the design's documented fallback.
The ECS service's desired count belongs to `archs/capture-msk/control.sh`. The container registers the connector itself.
Usage, topics, message format, offsets, evidence and cost: [`archs/capture-msk/runbook.md`](../../../archs/capture-msk/runbook.md).

```sh
export TF_VAR_owner=alex.feng@databricks.com
terraform init && terraform apply            # MSK ~30 min
connect-image/build.sh                       # build + push; set connect_image_tag / connect_image_digest if rebuilt
terraform output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/capture-msk.json
```
