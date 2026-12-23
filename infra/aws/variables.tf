variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "name_prefix" {
  type    = string
  default = "sqllb-bench"
}

variable "owner" {
  description = "owner/Owner tag value. Set TF_VAR_owner (tfvars are gitignored and absent in worktrees)."
  type        = string
}

# ---------------------------------------------------------------- network ---

variable "vpc_cidr" {
  description = "Benchmark VPC. Must match the Cloudflare return route assigned to the Mesh node."
  type        = string
  default     = "10.20.0.0/16"
}

variable "azs" {
  description = "Three AZs (MSK Provisioned spans 3)."
  type        = list(string)
  default     = ["us-west-2a", "us-west-2b", "us-west-2c"]
}

variable "onprem_cidr" {
  description = "Docker network on the Mac, advertised by the onprem-sqlserver Cloudflare Tunnel."
  type        = string
  default     = "172.28.0.0/24"
}

variable "sqlserver_ip" {
  description = "SQL Server container IP on the onprem Docker network."
  type        = string
  default     = "172.28.0.10"
}

variable "mesh_cgnat_cidr" {
  description = "Cloudflare Mesh/WARP virtual IP range; VPC hosts need a return route to the Mesh node for it."
  type        = string
  default     = "100.96.0.0/12"
}

# ------------------------------------------------------------- mesh relay ---

variable "mesh_instance_type" {
  description = "Cloudflare Mesh nodes need >= 3 vCPU."
  type        = string
  default     = "c7i.xlarge"
}

variable "mesh_token_ssm_parameter" {
  description = "SecureString holding the Mesh node enrollment token. Created out-of-band (scripts/put-mesh-token.sh); never in Terraform state."
  type        = string
  default     = "/sqllb-bench/cloudflare/mesh-node-token"
}

variable "diag_secret_name" {
  description = "Secrets Manager secret (created by scripts/onprem.sh secrets) the relay may read for path checks."
  type        = string
  default     = "sqllb-bench/sqlserver/bench-reader"
}

# --------------------------------------------------- Databricks PrivateLink ---

variable "databricks_privatelink_principal" {
  description = "Databricks serverless private-connectivity role allowed to connect to the endpoint service. Pattern from Databricks docs with the region substituted."
  type        = string
  default     = "arn:aws:iam::565502421330:role/private-connectivity-role-us-west-2"
}

# ------------------------------------------------- workspace VPC peering ---

variable "enable_workspace_peering" {
  description = "Peer with the Databricks workspace VPC (needed for D3/D4 Spark -> MSK). Adds a route to the workspace VPC's route table, which is managed by another Terraform stack (see README, 'Workspace peering')."
  type        = bool
  default     = true # enabled 2026-12-23 for D3/D4; a tracked default so no apply silently removes it
}

variable "workspace_vpc_id" {
  type    = string
  default = "vpc-01b749c92f0d38da6"
}

variable "workspace_vpc_cidr" {
  type    = string
  default = "10.28.0.0/16"
}

variable "workspace_private_route_table_id" {
  type    = string
  default = "rtb-03e5b17d602f1e47e"
}
