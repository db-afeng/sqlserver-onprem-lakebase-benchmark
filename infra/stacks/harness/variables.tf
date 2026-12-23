variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  type    = string
  default = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "owner" {
  description = "Owner tag. Set with TF_VAR_owner=alex.feng@databricks.com (tfvars are gitignored)."
  type        = string
}

variable "name_prefix" {
  type    = string
  default = "sqllb-bench"
}

variable "tfstate_bucket" {
  description = "Bucket holding every stack's state; the shared-network outputs are read from it."
  type        = string
  default     = "sqllb-bench-tfstate-332745928618"
}

variable "shared_network_state_key" {
  type    = string
  default = "shared-network/terraform.tfstate"
}

variable "onprem_cidr" {
  description = "Mac Docker network advertised through the Cloudflare tunnel (SQL Server is 172.28.0.10)."
  type        = string
  default     = "172.28.0.0/24"
}

variable "image_tag" {
  description = "Probe agent image tag in the harness ECR repo. scripts/build-push.sh pushes :<sha> and :latest."
  type        = string
  default     = "latest"
}

variable "pin_image_digest" {
  description = "Contract §9: pin the task definition image by digest (resolved from image_tag at apply time). Set false only to bootstrap a stack whose ECR repo is still empty."
  type        = bool
  default     = true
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
  description = "Must match the image platform (build-push.sh builds linux/arm64)."
  type        = string
  default     = "ARM64"
}

variable "log_retention_days" {
  type    = number
  default = 30
}

variable "session_expiry_days" {
  description = "Lifecycle expiry for probe session objects (results are copied into <state>/results)."
  type        = number
  default     = 90
}
