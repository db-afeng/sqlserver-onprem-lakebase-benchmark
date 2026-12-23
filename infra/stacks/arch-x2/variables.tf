variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "owner" {
  description = "Owner tag. Set with TF_VAR_owner=alex.feng@databricks.com."
  type        = string
}

variable "name_prefix" {
  type    = string
  default = "sqllb-bench"
}

variable "tfstate_bucket" {
  type    = string
  default = "sqllb-bench-tfstate-332745928618"
}

variable "shared_network_state_key" {
  type    = string
  default = "shared-network/terraform.tfstate"
}

variable "onprem_cidr" {
  description = "Mac Docker network advertised through Cloudflare Mesh."
  type        = string
  default     = "172.28.0.0/24"
}

variable "sqlserver_host" {
  type    = string
  default = "172.28.0.10"
}

variable "sqlserver_port" {
  type    = number
  default = 1433
}

variable "sqlserver_reader_secret_name" {
  type    = string
  default = "sqllb-bench/sqlserver/bench-reader"
}

variable "lakebase_secret_name" {
  type    = string
  default = "sqllb-bench/lakebase/x2"
}

variable "image_tag" {
  description = "Deprecated. Kept for compatibility; task definitions pin image_digest instead."
  type        = string
  default     = "latest"
}

variable "image_digest" {
  description = "Immutable digest in the X2 ECR repo, e.g. sha256:..."
  type        = string
  default     = "sha256:815dd4cc8d192bdcecb3ac8aa20a064c04b48c58e980ca22c846d9cd2ccce47f"
}

variable "desired_count" {
  description = "Keep at 0 for apply; archs/x2/control.sh starts the service after the rtt_ms go-signal."
  type        = number
  default     = 0
}

variable "task_cpu" {
  type    = number
  default = 1024
}

variable "task_memory" {
  type    = number
  default = 2048
}

variable "cpu_architecture" {
  type    = string
  default = "ARM64"
}

variable "log_retention_days" {
  type    = number
  default = 30
}
