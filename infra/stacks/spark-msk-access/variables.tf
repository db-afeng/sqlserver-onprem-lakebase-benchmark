variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "databricks_profile" {
  description = "Workspace profile (lakebase-sqlserver, workspace 7474653045314606)."
  type        = string
  default     = "sqlserver-lakebase"
}

variable "owner" {
  description = "Owner tag value. Set TF_VAR_owner (tfvars are gitignored and absent in worktrees)."
  type        = string
}

variable "name" {
  description = "IAM role and instance profile name."
  type        = string
  default     = "sqllb-bench-spark-msk"
}

variable "workspace_cross_account_role_name" {
  description = <<-EOT
    The workspace's cross-account (credentials) role, which launches classic compute. It needs
    iam:PassRole on the instance profile role. Find it with:
      databricks account workspaces get 7474653045314606 --profile fe-aws-account   (credentials_id)
      databricks account credentials get <credentials_id> --profile fe-aws-account  (sts_role.role_arn)
  EOT
  type        = string
  default     = "lakebase-sqlserver-crossaccount-xlblj0"
}

variable "service_principal_application_ids" {
  description = "Workspace service principals allowed to launch compute with the instance profile (admins can always use it)."
  type        = list(string)
  default     = ["14024e41-afd9-49b2-a328-0b2ef5b4c88a"] # sqllb-bench-sp
}

variable "topic_patterns" {
  description = "Kafka topic name patterns the role may read (IAM resource suffixes)."
  type        = list(string)
  default     = ["sqllb.bench_cdc.*"]
}
