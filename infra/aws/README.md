# AWS shared network: stack `shared-network` (benchmark VPC + Cloudflare Mesh relay + D2 PrivateLink)

Account `332745928618`, region `us-west-2`, profile `aws-sandbox-field-eng_databricks-sandbox-admin`.

## What it creates
- VPC `10.20.0.0/16`: three public `/24`s and three private `/20`s (us-west-2a/b/c), one NAT gateway (a single stable egress IP).
- **Cloudflare Mesh node** (`c7i.xlarge`, Ubuntu 24.04, src/dst check off) in a public subnet. The private route table sends `172.28.0.0/24` (the Mac's Docker network) and `100.96.0.0/12` (Mesh IPs) to it. Bootstrap (`templates/mesh_node_user_data.sh.tftpl`) turns on IP forwarding, clamps forwarded TCP MSS to 1240, and installs `cloudflare-mesh`. It also installs `sqllb-mesh-enroll.service`, which waits with no time limit for the enrollment token in SSM, enrolls, and connects. Later boots just reconnect.
  - **Exception to "no secrets on argv" (docs/02 §1):** `warp-cli` 2026.9 takes the enrollment token only as a positional argument. `warp-cli connector new --help` lists no stdin or file option, and Cloudflare documents no MDM key for Mesh tokens. The token is on that one process's argv for the second or so the enrollment takes, once per instance, on a relay with no other users. The token itself is long-lived. Rotate it by deleting and recreating the Mesh node, then running `scripts/put-mesh-token.sh` and replacing the relay. Any change to the user-data template replaces the relay instance, so this will be revisited at the next planned relay rebuild or when `warp-cli` gains a non-argv option.
- **D2 PrivateLink:** an internal NLB on `:1433` → IP target `172.28.0.10` (AZ `all`), and a VPC endpoint service (acceptance required, Databricks us-west-2 serverless role allowed, PrivateLink SG enforcement off).
- IAM for the relay: SSM core, read on the token parameter, and read on secret `sqllb-bench/sqlserver/bench-reader` (path checks run `SELECT 1` on the relay without passing the password through SSM).
- **Workspace VPC peering** (`enable_workspace_peering`, default **true** since 2026-12-23) to the Databricks workspace VPC `10.28.0.0/16` for D3/D4 (Spark → MSK). See "Workspace peering" below.

Tags (provider `default_tags`, docs/02 §2): `project=sqllb-bench`, `owner`, `architecture=shared`, `managed_by=terraform`, `component=shared-network`. Resources also get **`Owner`**, because the sandbox account's Cloud Custodian marks resources without it for deletion. IAM tag keys are case-insensitive, so IAM resources use the `aws.iam` provider alias and carry only `Owner`.

## State: S3 backend
State lives in `s3://sqllb-bench-tfstate-332745928618/shared-network/terraform.tfstate` (versioned, SSE-S3, public access blocked, TLS-only policy, S3-native locking with `use_lockfile = true`). The bucket is created or re-asserted by `scripts/tfstate-bucket.sh`, which is idempotent. Never keep local state in a worktree. Other stacks read this one with a `terraform_remote_state` S3 data source (bucket above, key `shared-network/terraform.tfstate`) or from the outputs file.

## Apply / re-apply
`*.tfvars` is gitignored and absent in worktrees, so set `owner` through the environment:
```sh
cd infra/aws
export TF_VAR_owner=alex.feng@databricks.com
terraform init                      # S3 backend, first time per checkout
terraform plan -out=/tmp/shared-network.tfplan
terraform apply /tmp/shared-network.tfplan && rm /tmp/shared-network.tfplan
terraform output -json > ../../../sqllb-bench-state/outputs/shared-network.json   # after EVERY apply
```
The last line assumes the main checkout. From a worktree, write to `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/shared-network.json`. Keep plan files out of the repo, since they can contain sensitive values.

Changing the relay's user data replaces the instance (`user_data_replace_on_change`). A replacement relay re-enrolls by itself from the SSM token. Afterwards, delete the old node's stale registration if Cloudflare lists two devices.

## Outputs file
`<state>/outputs/shared-network.json` (`terraform output -json`): `vpc_id`, `private_subnet_ids`, `private_route_table_id`, `nat_egress_ip`, `mesh_instance_id`, `mesh_private_ip`, `sqlserver_nlb_dns`, `sqlserver_endpoint_service_name` / `_id`, `workspace_peering_id`. `<state>/outputs/rtt-baseline.json` (written by `scripts/e2e/path-check.sh`) holds the tunnel RTT baseline, and other tasks read its non-null `rtt_ms` as the signal that the path works.

## Handoff to the Cloudflare side
Scripted by `scripts/cloudflare/setup.sh`. See `scripts/cloudflare/README.md` for the steps, the token permissions they need, and the dashboard fallback.

| Item | Value |
|---|---|
| Tunnel `onprem-sqlserver` route | `172.28.0.0/24` → tunnel (connector: the `sqllb-cloudflared` container on the Mac) |
| Mesh node + token | `sqllb-bench-aws-relay`. The token goes to `.env` as `CLOUDFLARE_MESH_NODE_TOKEN`, then `scripts/put-mesh-token.sh` copies it to SSM `/sqllb-bench/cloudflare/mesh-node-token` (SecureString) |
| Mesh node route | `10.20.0.0/16` → Mesh node (return path to VPC hosts) |
| Mesh device profile | Dedicated profile `sqllb-bench Mesh nodes`, include mode: `100.96.0.0/12`, `172.28.0.0/24` |

## Smoke test / path check
```sh
scripts/e2e/path-check.sh            # relay + short-lived private-subnet EC2: SELECT 1 as bench_reader, RTT p50/p95/p99,
                                     # 1.6 MB result (MTU check), NLB target health -> <state>/outputs/rtt-baseline.json
scripts/e2e/path-check.sh --relay-only
aws ssm start-session --target "$(terraform output -raw mesh_instance_id)" \
  --profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2
# on the relay: sudo tail -f /var/log/mesh-bootstrap.log ; warp-cli status ; systemctl status sqllb-mesh-enroll
```
The NLB target `172.28.0.10` only turns healthy once the Mesh node is enrolled and the tunnel has a working connector.

## Workspace peering (D3/D4)
`peering.tf` creates `sqllb-bench-to-workspace` between this VPC and the workspace VPC `vpc-01b749c92f0d38da6`. It's same-account and auto-accepted, with remote-VPC DNS resolution on both sides. It also adds two routes:
- `10.28.0.0/16 → pcx` in this stack's private route table
- `10.20.0.0/16 → pcx` in the **workspace private route table `rtb-03e5b17d602f1e47e`**, which serves the workspace private subnets `10.28.3.0/24` and `10.28.4.0/24`

Security groups and NACLs: both VPCs use the default allow-all NACLs. The workspace SG `sg-05eb227b7c7134437` allows all egress, and Spark → MSK traffic starts in the workspace, so the workspace side needs no change. The MSK security group in `infra/stacks/capture-msk` must allow ingress from `10.28.0.0/16` on the broker ports (IAM/TLS `9098`). Peering is not transitive: workspace hosts cannot reach `172.28.0.0/24` through this VPC's Mesh relay, and D3/D4 don't need to.

**Risk (docs/01 §5 item 5):** `rtb-03e5b17d602f1e47e` belongs to another Terraform stack (tags `Terraform=Yes`, `Resource=lakebase-sqlserver`). If that stack manages its routes inline (`route {}` blocks in `aws_route_table`), its next apply deletes `10.20.0.0/16 → pcx`. D3/D4 then lose MSK with no error on this side. Check before every D3/D4 run, and re-add the route in one command:
```sh
scripts/peering-check.sh          # peering active + both routes -> pcx and active (exit 1 if not)
scripts/peering-check.sh --fix    # create a missing route, or repoint one with the wrong/inactive target
                                  # (only while the peering itself is active)
# or: cd infra/aws && TF_VAR_owner=alex.feng@databricks.com terraform apply -target=aws_route.workspace_to_bench
```
Setting `enable_workspace_peering = false` removes the peering and both routes.

## Cost (us-west-2 list prices, always-on)
| Resource | ≈ $/hr |
|---|---|
| Mesh relay `c7i.xlarge` | 0.179 |
| NAT gateway (plus $0.045/GB processed) | 0.045 |
| Internal NLB (plus LCUs) | 0.0225 |
| Public IPv4: NAT EIP + relay | 0.010 |
| EBS gp3 20 GB, Secrets Manager, SSM, S3 state | < 0.01 |
| VPC peering (no hourly charge; same-AZ transfer free, cross-AZ $0.01/GB each way) | 0 |
| **Total** | **≈ 0.26/hr (≈ $190/month)** |

Stopping the relay instance (`aws ec2 stop-instances`) saves its share between sessions. The relay re-connects on start. The NAT gateway and NLB can't be stopped, only destroyed.

## Teardown order
1. Architecture stacks and `capture-msk` first (`terraform destroy` in `infra/stacks/*`), plus any Databricks NCC private endpoint rule that uses the endpoint service. Reject or delete its endpoint connections, or the endpoint-service delete fails. Destroying this stack also removes the `10.20.0.0/16` route from the workspace route table.
2. Stop the on-prem side if wanted: `scripts/onprem.sh down`.
3. This stack: `cd infra/aws && TF_VAR_owner=... terraform destroy`. Then `terraform output -json` is empty, so remove `<state>/outputs/shared-network.json`.
4. Cloudflare: routes, Mesh node and device profile (see `scripts/cloudflare/README.md`, Teardown).
5. Out-of-band items: SSM `/sqllb-bench/cloudflare/mesh-node-token`, Secrets Manager `sqllb-bench/sqlserver/*` (`aws secretsmanager delete-secret --force-delete-without-recovery`).
6. Last, the state bucket. It's versioned, so delete all object versions first, then `aws s3 rb s3://sqllb-bench-tfstate-332745928618`. Only do this when no stack's state is needed any more.
