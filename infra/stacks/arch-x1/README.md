# Stack `arch-x1`: X1 Debezium JDBC sink (Kafka Connect on ECS Fargate) → Lakebase `sqllb-x1`

State: `s3://sqllb-bench-tfstate-332745928618/arch-x1/terraform.tfstate` (`use_lockfile = true`). Reads the
`capture-msk` stack (cluster, topics, digest-pinned Connect image, connect SG) with `terraform_remote_state`, and the
non-secret Lakebase metadata from `<state>/outputs/lakebase-x1.json` (written by `archs/x1/lakebase.sh setup`).

Creates the sink's own Kafka Connect cluster: ECS cluster `sqllb-bench-x1`, service `sqllb-bench-x1-sink` (desired
count owned by `archs/x1/control.sh`), internal topics `__sqllb_x1_connect_*`, a task role that can read the two data
topics plus its own internal topics and groups, an exec role that can read `sqllb-bench/lakebase/x1`, and the sink
connector config (`sink_connector_config`). See [`archs/x1/runbook.md`](../../../archs/x1/runbook.md).

```sh
export TF_VAR_owner=alex.feng@databricks.com
../../../archs/x1/lakebase.sh setup
terraform init && terraform apply
terraform output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/arch-x1.json
```
