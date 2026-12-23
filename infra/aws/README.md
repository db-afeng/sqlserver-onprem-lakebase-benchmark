# AWS shared network (benchmark VPC + Cloudflare Mesh relay + D2 PrivateLink)

Account `332745928618`, region `us-west-2`, profile `aws-sandbox-field-eng_databricks-sandbox-admin`.

## What it creates
- VPC `10.20.0.0/16`: 3 public `/24`s, 3 private `/20`s (us-west-2a/b/c), one NAT gateway (single stable egress IP).
- **Cloudflare Mesh node** (`c7i.xlarge`, Ubuntu 24.04, src/dst check off) in a public subnet. Private route table sends `172.28.0.0/24` (the Mac's Docker network) and `100.96.0.0/12` (Mesh IPs) to it.
- **D2 PrivateLink:** internal NLB `:1433` → IP target `172.28.0.10` (AZ `all`), plus a VPC endpoint service (acceptance required, Databricks us-west-2 serverless role allowed, PrivateLink SG enforcement off).
- Optional (`enable_workspace_peering`): peering to the workspace VPC `10.28.0.0/16` for D3/D4.

## Handoff to the Cloudflare side
| Item | Owner | Value |
|---|---|---|
| Tunnel `onprem-sqlserver` route | Cloudflare | `172.28.0.0/24` → tunnel (connector = cloudflared container on the Mac) |
| Mesh node + token | Cloudflare | Create a Linux Mesh node. Put its token in `.env` as `CLOUDFLARE_MESH_NODE_TOKEN`, then run `scripts/put-mesh-token.sh` |
| Mesh node route | Cloudflare | `10.20.0.0/16` → Mesh node (return path to VPC hosts) |
| Mesh device profile split tunnels | Cloudflare | `172.28.0.0/24` must go through Cloudflare (the default exclude list has `172.16.0.0/12`) |
| SSM parameter | AWS (this stack reads it) | `/sqllb-bench/cloudflare/mesh-node-token` (SecureString) |

The relay polls SSM for up to 4 h after boot, so this stack can be applied before the token exists.

## Usage
```sh
cp terraform.tfvars.example terraform.tfvars   # set owner
terraform init && terraform plan -out=tfplan && terraform apply tfplan
aws ssm start-session --target "$(terraform output -raw mesh_instance_id)" \
  --profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2
# on the relay: sudo tail -f /var/log/mesh-bootstrap.log ; warp-cli status
```

## Smoke test (after Mesh + tunnel are healthy)
From the relay or any private-subnet host: `nc -vz 172.28.0.10 1433`. The NLB target group should report the target as healthy.
