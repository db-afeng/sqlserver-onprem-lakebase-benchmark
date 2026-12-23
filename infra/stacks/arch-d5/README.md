# Stack `arch-d5`: AWS side of architecture D5

Debezium Server 3.8.0.Final with the Databricks Zerobus sink, on ECS Fargate in the benchmark VPC's private subnets. The Databricks side (Zerobus landing tables, SDP AUTO CDC pipeline, Lakebase `sqllb-d5`, synced tables) is set up by `archs/d5/setup-databricks.sh`. See `archs/d5/runbook.md`.

| Resource | Name |
|---|---|
| ECR repo (image built by `archs/d5/build-push.sh`) | `sqllb-bench-d5-debezium-server` |
| ECS cluster / service / task family | `sqllb-bench-d5` / `sqllb-bench-d5-debezium` / `sqllb-bench-d5-debezium` (1 vCPU, 2 GB, x86_64) |
| EFS (encrypted, elastic) + access point `/debezium-d5` (uid 185) | `sqllb-bench-d5-debezium-state`, mounted at `/debezium/data` (offsets + schema history) |
| Security groups | `sqllb-bench-d5-debezium` (no ingress), `sqllb-bench-d5-efs` (NFS from the task only) |
| IAM (only the `Owner` tag; IAM keys are case-insensitive) | `sqllb-bench-d5-ecs-execution` (reads `sqllb-bench/sqlserver/bench-reader` and `sqllb-bench/databricks/sp`), `sqllb-bench-d5-ecs-task` (EFS access point, ECS Exec) |
| Logs | `/sqllb-bench/d5/debezium-server` (14 days) |

- **Backend:** S3 `sqllb-bench-tfstate-332745928618`, key `arch-d5/terraform.tfstate`, `use_lockfile = true`. Network IDs come from the `shared-network` remote state.
- **Tags:** provider `default_tags` set `project`, `owner`, `Owner`, `architecture=d5` and `managed_by=terraform`. Cloud Custodian needs the capitalised `Owner`.
- **desired_count:** defaults to 0. `archs/d5/control.sh` owns it afterwards (`ignore_changes`). The deployment settings (min 0 %, max 100 %) never run two tasks at once, because the offsets are a single file.

```sh
export TF_VAR_owner=alex.feng@databricks.com
terraform init && terraform apply
terraform output -json > ../../../../sqllb-bench-state/outputs/arch-d5.json   # or <state>/outputs/arch-d5.json
```
Destroying the stack deletes the EFS offsets, so the next start re-snapshots both tables.
