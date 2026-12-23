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

variable "name" {
  description = "Resource name prefix for this architecture."
  type        = string
  default     = "sqllb-bench-d5"
}

variable "image_digest" {
  description = "Digest (sha256:...) of the D5 Debezium Server image in this stack's ECR repo, printed by archs/d5/build-push.sh. The task definition pins the image by digest (docs/02 §9)."
  type        = string
  default     = "sha256:15149dc24cf99b3843f0185350f101ce01d2cd289ec36fc1098f9a5dad7a7431"

  validation {
    condition     = can(regex("^sha256:[0-9a-f]{64}$", var.image_digest))
    error_message = "image_digest must be sha256:<64 hex>."
  }
}

variable "desired_count" {
  description = "Initial ECS desired count. archs/d5/control.sh owns it afterwards (ignored on later applies). Never > 1: offsets are a single file on EFS."
  type        = number
  default     = 0

  validation {
    condition     = var.desired_count == 0 || var.desired_count == 1
    error_message = "desired_count must be 0 or 1 (one Debezium Server owns the offset file)."
  }
}

variable "task_cpu" {
  type    = number
  default = 1024
}

variable "task_memory" {
  type    = number
  default = 2048
}

variable "sqlserver_host" {
  description = "SQL Server as seen from the benchmark VPC (Mesh route)."
  type        = string
  default     = "172.28.0.10"
}

variable "sqlserver_reader_secret_name" {
  description = "Secrets Manager JSON secret with bench_reader credentials (created by scripts/onprem.sh secrets)."
  type        = string
  default     = "sqllb-bench/sqlserver/bench-reader"
}

variable "databricks_sp_secret_name" {
  description = "Secrets Manager JSON secret with the sqllb-bench-sp OAuth M2M credentials (scripts/databricks/ensure-sp.sh)."
  type        = string
  default     = "sqllb-bench/databricks/sp"
}

variable "databricks_workspace_url" {
  type    = string
  default = "https://fe-sandbox-lakebase-sqlserver.cloud.databricks.com"
}

variable "zerobus_endpoint" {
  type    = string
  default = "7474653045314606.zerobus.us-west-2.cloud.databricks.com"
}

variable "debezium_poll_interval_ms" {
  description = "Debezium SQL Server connector poll.interval.ms (the CDC capture job pollinginterval is the separate, run-time knob)."
  type        = number
  default     = 250
}

variable "log_retention_days" {
  type    = number
  default = 14
}
