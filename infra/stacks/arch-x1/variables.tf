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

variable "lakebase_outputs_file" {
  description = "Non-secret Lakebase metadata written by archs/x1/lakebase.sh setup."
  type        = string
  default     = "/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/lakebase-x1.json"
}

variable "lakebase_secret_name" {
  description = "Secrets Manager secret with bench_apply's username/password (archs/x1/lakebase.sh)."
  type        = string
  default     = "sqllb-bench/lakebase/x1"
}

variable "sink_connector_name" {
  description = "Stable name: the sink's consumer group is connect-<name>, so a recreated sink resumes from its committed offsets."
  type        = string
  default     = "sqllb-x1-jdbc-sink"
}

variable "sink_tasks" {
  description = "One task per partition (probe 1 + orders 3), so probes never queue behind an orders batch."
  type        = number
  default     = 4
}

variable "sink_cpu" {
  description = "Fargate vCPU units for the sink worker (2048 = 2 vCPU, like 2 MSK Connect MCUs)."
  type        = number
  default     = 2048
}

variable "sink_memory" {
  type    = number
  default = 4096
}

variable "connect_group_id" {
  type    = string
  default = "sqllb-x1-connect"
}

variable "sink_batch_size" {
  description = "Debezium JDBC sink batch.size (max records per flush). Kafka returns whatever is available, so small polls flush immediately."
  type        = number
  default     = 500
}

variable "sink_flush_interval_ms" {
  description = <<-EOT
    Sink worker offset.flush.interval.ms. The Debezium JDBC sink writes a partial batch
    (< batch.size) only when Kafka Connect flushes/commits, so the Connect default of
    60000 ms adds up to 60 s of apply latency at low rates (measured 2026-12-23: 55-60 s).
  EOT
  type        = number
  default     = 200
}
