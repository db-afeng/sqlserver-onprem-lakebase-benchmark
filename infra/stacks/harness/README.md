# Stack `harness` (probe agent on ECS Fargate)

State: `s3://sqllb-bench-tfstate-332745928618/harness/terraform.tfstate` (`use_lockfile`). Reads `vpc_id` and
`private_subnet_ids` from the `shared-network` state. Tags: `project=sqllb-bench`, `architecture=harness`, `owner` + `Owner` (the account's Cloud Custodian deletes
untagged buckets; IAM gets `Owner` only because IAM tag keys are case-insensitive).

Creates: ECR repo `sqllb-bench-harness`, ECS cluster `sqllb-bench`, task definition `sqllb-bench-harness`
(Fargate, ARM64, 1 vCPU / 2 GB, container `probe`, image **pinned by digest**: contract §9; `image_tag` is resolved
to its digest at apply time, so re-apply after every push; `-var pin_image_digest=false` only to bootstrap an empty
repo), task role (Secrets Manager read `sqllb-bench/*`, S3
read/write on the session bucket, CloudWatch Logs), execution role, security group (no ingress; egress 1433 to
`172.28.0.0/24`, 5432 and 443 anywhere), log group `/ecs/sqllb-bench/harness`, session bucket
`sqllb-bench-harness-332745928618` (private, SSE, `sessions/` expire after 90 days).

Nothing here runs by default: tasks exist only while a run (or `sqllb-bench ecs-smoke`) is in progress, so the
idle cost is ECR storage + a few S3 objects.

```sh
export TF_VAR_owner=alex.feng@databricks.com
terraform init
terraform plan -out=tfplan && terraform apply tfplan && rm -f tfplan
terraform output -json > /Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/harness.json
../../../harness/scripts/deploy.sh   # build linux/arm64, push :<sha>/:latest, re-apply (digest pin), refresh outputs
uv --directory ../../../harness run sqllb-bench ecs-smoke   # TCP + optional SELECT 1 to 172.28.0.10:1433
```

Destroy: `terraform destroy` (ECR and the bucket use force-delete; copy anything you need first).
