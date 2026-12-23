variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "owner" {
  description = "owner/Owner tag value. Set TF_VAR_owner (tfvars are gitignored and absent in worktrees)."
  type        = string
}

variable "databricks_account_profile" {
  description = "~/.databrickscfg profile for the Databricks account console (NCC is account-level)."
  type        = string
  default     = "fe-aws-account"
}

variable "databricks_workspace_profile" {
  description = "~/.databrickscfg profile for workspace fe-sandbox-lakebase-sqlserver."
  type        = string
  default     = "sqlserver-lakebase"
}

variable "workspace_id" {
  description = "Databricks workspace the NCC is attached to (docs/01 §0 decision 3)."
  type        = string
  default     = "7474653045314606"
}

variable "ncc_name" {
  description = "The benchmark's single account-level NCC (contract §8: owned by the D2 task)."
  type        = string
  default     = "sqllb-bench-ncc"
}

variable "sqlserver_domain" {
  description = "Private DNS name serverless uses for SQL Server. Must equal the UC connection host."
  type        = string
  default     = "sqlserver.onprem.sqllb-bench.internal"
}

variable "uc_catalog" {
  description = "Isolated managed catalog for the benchmark (contract §8)."
  type        = string
  default     = "lakebase_sqlserver_catalog"
}

variable "uc_schema" {
  description = "LFC destination schema (streaming tables orders, probe)."
  type        = string
  default     = "sqllb_d2"
}

variable "uc_staging_schema" {
  description = "LFC staging volume schema, also the synced-table pipeline storage schema."
  type        = string
  default     = "sqllb_d2_staging"
}

variable "pe_established_timeout_s" {
  description = "How long apply waits for the endpoint to appear, be accepted and reach ESTABLISHED."
  type        = number
  default     = 1800
}
