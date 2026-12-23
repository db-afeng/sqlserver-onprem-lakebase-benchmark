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

# ------------------------------------------------------------------- MSK ---

variable "kafka_version" {
  description = "Latest MSK-supported 3.9.x, KRaft mode (no ZooKeeper)."
  type        = string
  default     = "3.9.x.kraft"
}

variable "broker_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "broker_volume_gb" {
  type    = number
  default = 100
}

variable "workspace_vpc_cidr" {
  description = "Databricks workspace VPC (D3/D4 Spark reaches MSK over the peering the foundation task owns)."
  type        = string
  default     = "10.28.0.0/16"
}

# ------------------------------------------------ Kafka Connect (ECS) ---

variable "debezium_version" {
  type    = string
  default = "3.8.0.Final"
}

variable "connect_image_tag" {
  description = "Tag pushed by connect-image/build.sh (ECR tags are immutable; bump -rN on rebuild)."
  type        = string
  default     = "kc3.9.2-dbz3.8.0.Final-r1"
}

variable "connect_image_digest" {
  description = "Digest of connect_image_tag (contract §9: images pinned by digest). Printed by connect-image/build.sh."
  type        = string
  default     = "sha256:fd133fa50551a3a03a306048a0f474e9fdfbca7fff9aefd10e0a3e313fe16a45"
}

variable "connect_group_id" {
  type    = string
  default = "sqllb-capture-connect"
}

variable "source_cpu" {
  description = "Fargate vCPU units for the capture worker (1024 = 1 vCPU, like 1 MSK Connect MCU)."
  type        = number
  default     = 1024
}

variable "source_memory" {
  type    = number
  default = 4096
}

variable "sqlserver_host" {
  description = "SQL Server as seen from the VPC (Mesh route to the Mac's Docker network)."
  type        = string
  default     = "172.28.0.10"
}

variable "sqlserver_secret_name" {
  description = "Secrets Manager secret with bench_reader's username/password (created by scripts/onprem.sh secrets)."
  type        = string
  default     = "sqllb-bench/sqlserver/bench-reader"
}

variable "topic_prefix" {
  description = "Debezium topic.prefix; data topics are <prefix>.bench_cdc.dbo.<table>."
  type        = string
  default     = "sqllb"
}

variable "probe_partitions" {
  type    = number
  default = 1
}

variable "orders_partitions" {
  type    = number
  default = 3
}

variable "source_connector_name" {
  description = "Stable name: the source's offsets in the custom offset topic are keyed by it, so a recreated connector resumes."
  type        = string
  default     = "sqllb-capture-dbz-sqlserver"
}
