# Stack `spark-msk-access`: shared Spark → MSK access (G1 Spark engines: D3, D4)

State: `s3://sqllb-bench-tfstate-332745928618/spark-msk-access/terraform.tfstate`. Outputs: `<state>/outputs/spark-msk-access.json`
(`terraform output -json`, plus a `verified` entry added by the D3 build). Owned by the D3 task; D4 reuses it as is.

| Resource | What |
|---|---|
| IAM role + instance profile `sqllb-bench-spark-msk` | Trusted by `ec2.amazonaws.com`. Inline policy `msk-read-capture-topics`: `kafka-cluster:Connect`/`DescribeCluster` on the MSK cluster, `DescribeTopic`/`ReadData` on `sqllb.bench_cdc.*`, `DescribeGroup`/`AlterGroup` on all groups of the cluster |
| Inline policy `sqllb-bench-passrole-spark-msk` on the workspace cross-account role `lakebase-sqlserver-crossaccount-xlblj0` | `iam:PassRole` on that one role ARN, so Databricks can launch clusters with the profile. The cross-account role belongs to the workspace's own Terraform; this stack owns only this separately named policy. If that Terraform ever manages inline policies exclusively, it will strip this one and cluster launches with the profile fail (re-apply this stack) |
| `databricks_instance_profile` | Registers the profile in workspace `lakebase-sqlserver` (7474653045314606), validated by Databricks at registration |
| `databricks_service_principal_role` | Lets `sqllb-bench-sp` launch compute with the profile (workspace admins always can) |

## Use it

```python
access = json.load(open("<state>/outputs/spark-msk-access.json"))
# cluster: classic compute, dedicated (single-user) access mode,
#          aws_attributes.instance_profile_arn = access["instance_profile_arn"]["value"]
df = (spark.readStream.format("kafka")
      .options(**access["kafka_options"]["value"])       # SASL_SSL + AWS_MSK_IAM, Databricks' shaded IAM classes
      .option("subscribe", "sqllb.bench_cdc.dbo.orders")
      .load())
```

Network: the workspace VPC (10.28.0.0/16) reaches the brokers (10.20.x, port 9098) over peering `pcx-0f25729c2774e4bcb`
(routes both ways, MSK SG allows 9098 from 10.28.0.0/16). Verified 2026-12-23 from a DBR 18 LTS cluster: TCP connect
1.8–2.7 ms to all three brokers, IAM-authenticated batch reads of both topics from the executors.

## Apply / destroy

```sh
export TF_VAR_owner=alex.feng@databricks.com
cd infra/stacks/spark-msk-access
terraform init
env -u DATABRICKS_WORKSPACE_ID terraform apply      # a stray DATABRICKS_WORKSPACE_ID overrides the profile's workspace
env -u DATABRICKS_WORKSPACE_ID terraform output -json > <state>/outputs/spark-msk-access.json
# destroy only after D3 and D4 are gone (their clusters reference the profile)
```

No running cost: IAM and the registration are free.
