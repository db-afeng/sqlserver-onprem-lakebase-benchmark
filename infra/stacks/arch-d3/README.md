# Stack `arch-d3`: Spark Real-Time Mode job (D3)

State: `s3://sqllb-bench-tfstate-332745928618/arch-d3/terraform.tfstate`. Outputs: `<state>/outputs/arch-d3.json`.
See `archs/d3/runbook.md` for how D3 runs, start/stop, smoke evidence and cost.

Prerequisites (outside this stack):
- `infra/stacks/spark-msk-access` (instance profile + PassRole, granted to `sqllb-bench-sp`)
- `archs/d3/lakebase.sh setup` (Lakebase project `sqllb-d3`, roles, AWS + Databricks secrets, writes `<state>/outputs/lakebase-d3.json`)
- `sqllb-bench-sp` has `USE CATALOG` on `lakebase_sqlserver_catalog` (granted earlier, not managed here)
- the user applying this has the `servicePrincipal.user` role on `sqllb-bench-sp` (needed to set the job's `run_as`)

| Resource | What |
|---|---|
| UC schema `lakebase_sqlserver_catalog.sqllb_d3`, volumes `checkpoints` and `ops` | RTM checkpoints (`checkpoints/<version>/<sink_mode>/<table>`); `ops/control/{desired,status.json}` and `ops/cluster-logs/` |
| Grants for `sqllb-bench-sp` | `USE_SCHEMA`, `READ_VOLUME`/`WRITE_VOLUME` on both volumes (non-authoritative `databricks_grant`) |
| Notebook `/Shared/sqllb-bench/d3/d3_rtm_stream` | from `archs/d3/notebooks/d3_rtm_stream.scala` (SP has `CAN_READ`) |
| Cluster policy `sqllb-bench-d3-rtm` | pins the job cluster spec, including the driver node type and `spark.driver.extraJavaOptions`; the SP has `CAN_USE` (it has no `allow-cluster-create` entitlement) |
| Job `sqllb-bench-d3-rtm` | one notebook task on a job cluster (DBR 18 LTS, 1 x c6i.xlarge + m6i.xlarge driver, dedicated, no Photon / autoscaling / spot, RTM conf, `spark.driver.extraJavaOptions=-XX:ReservedCodeCacheSize=512m -XX:+UseCodeCacheFlushing -XX:-UseParallelGC -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent`, tags `project`/`architecture=d3`, cluster logs to `ops/cluster-logs`, where the driver's GC log is in `<cluster_id>/driver/stdout`), `run_as` = `sqllb-bench-sp`, job parameters = notebook widgets, no schedule |

```sh
cd infra/stacks/arch-d3 && terraform init
env -u DATABRICKS_WORKSPACE_ID terraform apply
env -u DATABRICKS_WORKSPACE_ID terraform output -json > <state>/outputs/arch-d3.json
# reset the replay: -var checkpoint_version=v2 (new checkpoints, both queries start from the earliest offsets)
# destroy: archs/d3/control.sh stop, then terraform destroy (volumes and their checkpoints are deleted)
```
