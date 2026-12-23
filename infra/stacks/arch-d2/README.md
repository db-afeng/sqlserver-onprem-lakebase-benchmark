# Stack `arch-d2`: NCC private endpoint to on-prem SQL Server, UC schemas

Terraform for the network and catalog half of architecture D2 (docs/01 §2 D2).
The Databricks runtime objects (UC connection, LFC pipeline, Lakebase project,
synced tables) are scripted in `archs/d2/setup.sh`, because the connection must
be created in SQL and Lakebase is driven through `databricks postgres` (contract §8).

| Resource | What |
|---|---|
| `databricks_mws_network_connectivity_config.this` | Account-level NCC **`sqllb-bench-ncc`** (us-west-2). The benchmark's only NCC. This stack owns it (contract §8) |
| `databricks_mws_ncc_private_endpoint_rule.sqlserver` | Private endpoint rule to the shared endpoint service (`shared-network` output `sqlserver_endpoint_service_name`), domain **`sqlserver.onprem.sqllb-bench.internal`** |
| `terraform_data.pe_established` | Runs `accept-and-wait.sh`: waits for Databricks to create the interface endpoint, accepts it on the endpoint service (`aws ec2 accept-vpc-endpoint-connections`) while it's `pendingAcceptance`, then waits for the rule to reach `ESTABLISHED` |
| `databricks_mws_ncc_binding.workspace` | Attaches the NCC to workspace `7474653045314606` (after ESTABLISHED) |
| `databricks_schema.d2`, `.d2_staging` | `lakebase_sqlserver_catalog.sqllb_d2` (LFC destination) and `.sqllb_d2_staging` (LFC staging volume, synced-table pipeline storage) |

It reads `shared-network` through a `terraform_remote_state` S3 data source and
never changes that stack. Accepting the endpoint connection is a separate AWS
object on the shared endpoint service. `aws_vpc_endpoint_connection_accepter`
isn't used because Databricks creates the interface endpoint asynchronously:
the rule's `vpc_endpoint_id` is empty when the rule is created, so it can't feed
an accepter in the same apply.

## Apply

```sh
cd infra/stacks/arch-d2
terraform init
env -u DATABRICKS_WORKSPACE_ID TF_VAR_owner=alex.feng@databricks.com terraform apply
terraform output -json > ../../../../sqllb-bench-state/outputs/arch-d2.json   # <state>/outputs/arch-d2.json
```

Unset `DATABRICKS_WORKSPACE_ID` if your shell has one: it overrides the
profile's `workspace_id` and the workspace provider then refuses to start.
Profiles: `fe-aws-account` (account) and `sqlserver-lakebase` (workspace).

Timings seen on 2026-12-23: the endpoint appeared within 2.5 min of the rule being
created. `ESTABLISHED` came 80 s after acceptance. **Serverless job compute could
not resolve the domain until about 12 minutes after the workspace binding, and the
LFC pipeline's compute not until about 20 minutes after.** The docs say rule changes
reach serverless "within 10 minutes, but can take up to 24 hours".
`archs/d2/nettest.sh` checks DNS, TCP 1433, a TDS PRELOGIN and TLS from a serverless
job. Evidence is in `archs/d2/evidence/network.md`.

## Destroy

Remove the runtime objects first (`archs/d2/teardown.sh`), then
`terraform destroy`. Destroying the NCC binding and rule cuts D2 off from SQL
Server. The NCC is account-level and attached to the workspace, so destroy it only in
the benchmark teardown phase.

## Cost while idle

The NCC private endpoint is billed by Databricks as serverless networking
(`system.billing.usage`, `product_features.networking`) while the rule exists.
The NLB and endpoint service it uses belong to `shared-network`.
