variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "owner" {
  description = "owner/Owner tag value. Set TF_VAR_owner; tfvars are gitignored."
  type        = string
}

variable "name_prefix" {
  type    = string
  default = "sqllb-bench"
}

variable "onprem_cidr" {
  type    = string
  default = "172.28.0.0/24"
}

variable "sqlserver_host" {
  type    = string
  default = "172.28.0.10"
}

variable "sqlserver_port" {
  type    = number
  default = 1433
}

variable "source_database_name" {
  type    = string
  default = "bench_cdc"
}

variable "lakebase_secret_name" {
  description = "Secrets Manager secret with the native Lakebase role credentials for DMS."
  type        = string
  default     = "sqllb-bench/lakebase/x3"
}

variable "sqlserver_secret_name" {
  description = "Secrets Manager secret with the X3 SQL Server DMS source credentials."
  type        = string
  default     = "sqllb-bench/sqlserver/dms-x3"
}

variable "lakebase_host" {
  description = "Lakebase primary endpoint host for sqllb-x3."
  type        = string
}

variable "lakebase_database_name" {
  type    = string
  default = "databricks_postgres"
}

variable "lakebase_port" {
  type    = number
  default = 5432
}

variable "dms_instance_class" {
  type    = string
  default = "dms.r5.large"
}

variable "dms_engine_version" {
  type    = string
  default = "3.6.1"
}
