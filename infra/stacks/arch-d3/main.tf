# D3 apply engine: Spark Real-Time Mode on classic jobs compute, MSK capture topics -> Lakebase sqllb-d3.
# AWS-side access (instance profile + PassRole) lives in stack spark-msk-access (shared with D4); the
# Lakebase project and its roles/secrets come from archs/d3/lakebase.sh. This stack owns the UC schema,
# volumes, the notebook and the job. Start/stop belongs to archs/d3/control.sh (the job has no schedule).
locals {
  tags = {
    project      = "sqllb-bench"
    architecture = "d3"
  }
  capture  = data.terraform_remote_state.capture.outputs
  access   = data.terraform_remote_state.access.outputs
  lakebase = jsondecode(file(var.lakebase_outputs_file))

  volume_root     = "/Volumes/${var.catalog}/${var.schema}"
  checkpoint_root = "${local.volume_root}/${databricks_volume.checkpoints.name}/${var.checkpoint_version}"
  control_dir     = "${local.volume_root}/${databricks_volume.ops.name}/control"
  cluster_log_dir = "${local.volume_root}/${databricks_volume.ops.name}/cluster-logs"
  expected_tasks  = local.capture.topics.probe.partitions + local.capture.topics.orders.partitions

  # Driver JVM, contract §10 "D3/D4 compute" (D4 uses the identical string). In G1 run 20261224T002407Z the
  # m6i.large driver (ParallelGC, ergonomic 240 MB code cache) had 9 full GCs of 27-59 s: 7 "CodeCache GC
  # Threshold", 2 System.gc(). Hence the executors' code-cache flags (CONF_EXECUTOR_JAVA_OPTS) plus G1, with
  # System.gc() run as a concurrent cycle: under ParallelGC every full GC is stop-the-world and grows with
  # the heap, which the 4x bigger driver would make worse.
  # Databricks builds the driver command itself (first line of driver/stdout, CONF_DRIVER_JAVA_OPTS:
  # -Xlog:gc...:stdout, -XX:+PrintFlagsFinal, --add-opens, -XX:+UseParallelGC, -Xmx), and this value should be
  # added to it, not replace it. So the list holds only the additions; put any other driver flag here too.
  # -XX:-UseParallelGC: JDK 21 refuses to start with two collectors selected ("Multiple garbage collectors
  # selected"; checked on Temurin 21.0.10 and Red Hat 21.0.13.1). Turning off Databricks' default
  # -XX:+UseParallelGC before selecting G1 works whether or not Databricks drops its own flag, as long as its
  # flag comes BEFORE these options on the final command line (the live proof checks the order).
  # The cluster policy pins the same value.
  driver_java_options = join(" ", [
    "-XX:ReservedCodeCacheSize=512m",
    "-XX:+UseCodeCacheFlushing",
    "-XX:-UseParallelGC",
    "-XX:+UseG1GC",
    "-XX:+ExplicitGCInvokesConcurrent",
  ])

  spark_conf = {
    "spark.databricks.streaming.realTimeMode.enabled" = "true"
    "spark.sql.execution.arrow.maxRecordsPerBatch"    = "1" # RTM low-latency setting for Python UDFs (DBR <= 18); no Python here
    "spark.sql.session.timeZone"                      = "UTC"
    "spark.driver.extraJavaOptions"                   = local.driver_java_options
  }

  job_parameters = {
    sink_mode            = "foreach"
    bootstrap_servers    = local.capture.bootstrap_brokers_iam
    topic_probe          = local.capture.topics.probe.name
    topic_orders         = local.capture.topics.orders.name
    lakebase_host        = local.lakebase.host
    lakebase_endpoint    = "${local.lakebase.project}.${local.lakebase.branch}.${local.lakebase.endpoint}"
    lakebase_database    = local.lakebase.database
    lakebase_schema      = local.lakebase.schema
    apply_user           = local.lakebase.username
    secret_scope         = local.lakebase.databricks_secret.scope
    secret_key           = local.lakebase.databricks_secret.key
    checkpoint_root      = local.checkpoint_root
    control_dir          = local.control_dir
    rt_batch_duration    = var.rt_batch_duration
    starting_offsets     = "earliest"
    max_batch            = tostring(var.max_batch)
    linger_ms            = tostring(var.linger_ms)
    native_batchsize     = tostring(var.native_batchsize)
    native_batchinterval = var.native_batchinterval
    log_hops             = "false"
    expected_tasks       = tostring(local.expected_tasks)
    max_query_restarts   = "3"
  }
}

data "terraform_remote_state" "capture" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "capture-msk/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}

data "terraform_remote_state" "access" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "spark-msk-access/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}

resource "databricks_schema" "d3" {
  catalog_name = var.catalog
  name         = var.schema
  comment      = "sqllb-bench D3 (Spark RTM): checkpoints and control files. Managed by infra/stacks/arch-d3."
  properties   = local.tags
}

resource "databricks_volume" "checkpoints" {
  catalog_name = var.catalog
  schema_name  = databricks_schema.d3.name
  name         = "checkpoints"
  volume_type  = "MANAGED"
  comment      = "RTM query checkpoints: <checkpoint_version>/<sink_mode>/<table>"
}

resource "databricks_volume" "ops" {
  catalog_name = var.catalog
  schema_name  = databricks_schema.d3.name
  name         = "ops"
  volume_type  = "MANAGED"
  comment      = "control/desired + control/status.json (archs/d3/control.sh), cluster-logs/"
}

# Non-authoritative grants for the run-as SP (USE CATALOG is granted outside this stack).
resource "databricks_grant" "schema_sp" {
  schema     = databricks_schema.d3.id
  principal  = var.run_as_sp_application_id
  privileges = ["USE_SCHEMA"]
}

resource "databricks_grant" "checkpoints_sp" {
  volume     = databricks_volume.checkpoints.id
  principal  = var.run_as_sp_application_id
  privileges = ["READ_VOLUME", "WRITE_VOLUME"]
}

resource "databricks_grant" "ops_sp" {
  volume     = databricks_volume.ops.id
  principal  = var.run_as_sp_application_id
  privileges = ["READ_VOLUME", "WRITE_VOLUME"]
}

resource "databricks_directory" "d3" {
  path = "/Shared/sqllb-bench/d3"
}

resource "databricks_notebook" "stream" {
  path     = "${databricks_directory.d3.path}/d3_rtm_stream"
  language = "SCALA"
  source   = "${path.module}/../../../archs/d3/notebooks/d3_rtm_stream.scala"
}

resource "databricks_permissions" "notebook" {
  notebook_path = databricks_notebook.stream.path
  access_control {
    service_principal_name = var.run_as_sp_application_id
    permission_level       = "CAN_READ"
  }
}

# The run-as SP has no allow-cluster-create entitlement; CAN_USE on this policy lets it create exactly
# the D3 job cluster (and nothing else).
resource "databricks_cluster_policy" "d3" {
  name        = "sqllb-bench-d3-rtm"
  description = "D3 RTM job cluster (sqllb-bench): fixed spec, used by job sqllb-bench-d3-rtm running as sqllb-bench-sp"
  definition = jsonencode({
    "cluster_type"                                               = { type = "fixed", value = "job" }
    "spark_version"                                              = { type = "fixed", value = var.spark_version }
    "node_type_id"                                               = { type = "fixed", value = var.worker_node_type }
    "driver_node_type_id"                                        = { type = "fixed", value = var.driver_node_type }
    "num_workers"                                                = { type = "fixed", value = var.num_workers }
    "runtime_engine"                                             = { type = "fixed", value = "STANDARD" }
    "data_security_mode"                                         = { type = "fixed", value = "SINGLE_USER" }
    "enable_elastic_disk"                                        = { type = "fixed", value = true }
    "aws_attributes.availability"                                = { type = "fixed", value = "ON_DEMAND" }
    "aws_attributes.instance_profile_arn"                        = { type = "fixed", value = local.access.instance_profile_arn }
    "spark_conf.spark.databricks.streaming.realTimeMode.enabled" = { type = "fixed", value = "true" }
    "spark_conf.spark.driver.extraJavaOptions"                   = { type = "fixed", value = local.driver_java_options }
    "custom_tags.project"                                        = { type = "fixed", value = local.tags.project }
    "custom_tags.architecture"                                   = { type = "fixed", value = local.tags.architecture }
  })
}

resource "databricks_permissions" "policy" {
  cluster_policy_id = databricks_cluster_policy.d3.id
  access_control {
    service_principal_name = var.run_as_sp_application_id
    permission_level       = "CAN_USE"
  }
}

resource "databricks_job" "d3" {
  name                = "sqllb-bench-d3-rtm"
  description         = "D3: Debezium (MSK) -> Spark Real-Time Mode -> Lakebase sqllb-d3. Started/stopped by archs/d3/control.sh; never scheduled."
  max_concurrent_runs = 1
  tags                = local.tags

  run_as {
    service_principal_name = var.run_as_sp_application_id
  }

  dynamic "parameter" {
    for_each = local.job_parameters
    content {
      name    = parameter.key
      default = parameter.value
    }
  }

  job_cluster {
    job_cluster_key = "rtm"
    new_cluster {
      policy_id           = databricks_cluster_policy.d3.id
      spark_version       = var.spark_version
      node_type_id        = var.worker_node_type
      driver_node_type_id = var.driver_node_type
      num_workers         = var.num_workers # fixed size: no autoscaling for RTM
      runtime_engine      = "STANDARD"      # Photon off (RTM is incompatible with Photon)
      data_security_mode  = "SINGLE_USER"   # dedicated access mode
      single_user_name    = var.run_as_sp_application_id
      enable_elastic_disk = true # c6i/m6i have no local disks
      aws_attributes {
        availability         = "ON_DEMAND" # no spot: interruptions break the stream
        first_on_demand      = var.num_workers + 1
        zone_id              = "auto"
        instance_profile_arn = local.access.instance_profile_arn
      }
      spark_conf  = local.spark_conf
      custom_tags = local.tags
      # Delivered every ~5 min to <cluster_log_dir>/<cluster_id>/{driver,eventlog}/. The driver's GC log
      # (Databricks default -Xlog:gc,gc+heap,gc+metaspace to stdout) is in driver/stdout and the hourly
      # driver/stdout--<date>--<hh>-00 files; the JVM command and -XX:+PrintFlagsFinal are at the top.
      cluster_log_conf {
        volumes {
          destination = local.cluster_log_dir
        }
      }
    }
  }

  task {
    task_key        = "rtm"
    job_cluster_key = "rtm"
    max_retries     = 0
    timeout_seconds = 0
    notebook_task {
      notebook_path = databricks_notebook.stream.path
      source        = "WORKSPACE"
    }
  }

  depends_on = [databricks_grant.checkpoints_sp, databricks_grant.ops_sp, databricks_grant.schema_sp, databricks_permissions.notebook, databricks_permissions.policy]
}
