variable "aws_profile" {
  description = "Only used to read other stacks' remote state from S3."
  type        = string
  default     = "aws-sandbox-field-eng_databricks-sandbox-admin"
}

variable "databricks_profile" {
  type    = string
  default = "sqlserver-lakebase"
}

variable "catalog" {
  type    = string
  default = "lakebase_sqlserver_catalog"
}

variable "schema" {
  type    = string
  default = "sqllb_d3"
}

variable "run_as_sp_application_id" {
  description = "The job's run-as identity (sqllb-bench-sp). It needs the instance profile (stack spark-msk-access), USE CATALOG (granted outside this stack), READ on secret scope sqllb-bench (archs/d3/lakebase.sh) and the volume grants below."
  type        = string
  default     = "14024e41-afd9-49b2-a328-0b2ef5b4c88a"
}

variable "lakebase_outputs_file" {
  description = "Non-secret Lakebase metadata written by archs/d3/lakebase.sh setup."
  type        = string
  default     = "/Users/alex.feng/Documents/db-projects/sqllb-bench-state/outputs/lakebase-d3.json"
}

variable "spark_version" {
  type    = string
  default = "18.x-scala2.13" # 18 LTS (Spark 4.1.0)
}

variable "worker_node_type" {
  description = "4 vCPU = 4 task slots: RTM needs a slot per Kafka partition (probe 1 + orders 3) at all times."
  type        = string
  default     = "c6i.xlarge"
}

variable "driver_node_type" {
  description = "4 vCPU / 16 GiB (same driver as D4). In G1 run 20261224T002407Z the m6i.large driver (2 vCPU, -Xmx1493m, ParallelGC) logged 9 full GCs of 27.6-59.5 s in 6 h; the 53 s one overlapped a 5-minute RTM batch boundary and gave D3's pi5 steady p99 37 s / max 49 s. The driver JVM options (G1 + code cache) are in main.tf, local.driver_java_options."
  type        = string
  default     = "m6i.xlarge"
}

variable "num_workers" {
  type    = number
  default = 1
}

variable "checkpoint_version" {
  description = "Checkpoint generation: bump to start the queries from the earliest offsets again (full replay into Lakebase)."
  type        = string
  default     = "v1"
}

variable "rt_batch_duration" {
  description = "RTM long-running batch duration (checkpoint interval). Docs: at least 5 minutes in production."
  type        = string
  default     = "5 minutes"
}

variable "max_batch" {
  description = "foreach writer: max coalesced changes per Lakebase transaction (also the per-task buffer bound)."
  type        = number
  default     = 2000
}

variable "linger_ms" {
  description = "foreach writer: extra wait before a flush. 0 = write as soon as the previous write finished (lowest latency)."
  type        = number
  default     = 0
}

variable "native_batchsize" {
  type    = number
  default = 1000
}

variable "native_batchinterval" {
  description = "native postgresql sink flush interval (Spark interval string, long unit names)."
  type        = string
  default     = "10 milliseconds"
}
