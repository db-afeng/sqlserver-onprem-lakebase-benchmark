output "job_id" {
  value = databricks_job.d3.id
}

output "job_name" {
  value = databricks_job.d3.name
}

output "job_url" {
  value = databricks_job.d3.url
}

output "notebook_path" {
  value = databricks_notebook.stream.path
}

output "run_as" {
  value = var.run_as_sp_application_id
}

output "checkpoint_root" {
  value = local.checkpoint_root
}

output "control_dir" {
  description = "control.sh writes <control_dir>/desired (run|pause|stop); the notebook writes <control_dir>/status.json."
  value       = local.control_dir
}

output "cluster_log_dir" {
  value = local.cluster_log_dir
}

output "expected_tasks" {
  value = local.expected_tasks
}

output "cluster" {
  value = {
    spark_version        = var.spark_version
    worker_node_type     = var.worker_node_type
    driver_node_type     = var.driver_node_type
    driver_java_options  = local.driver_java_options
    driver_gc_log        = "${local.cluster_log_dir}/<cluster_id>/driver/stdout (+ hourly stdout--<date>--<hh>-00)"
    num_workers          = var.num_workers
    access_mode          = "dedicated (SINGLE_USER = run-as SP)"
    photon               = false
    autoscaling          = false
    availability         = "ON_DEMAND"
    instance_profile_arn = local.access.instance_profile_arn
    compute              = "jobs compute (job cluster, created per run, terminated when the run ends)"
  }
}

output "lakebase" {
  value = {
    project       = local.lakebase.project
    endpoint_name = local.lakebase.endpoint_name
    host          = local.lakebase.host
    database      = local.lakebase.database
    schema        = local.lakebase.schema
    apply_role    = local.lakebase.username
    probe_role    = local.lakebase.probe_username
    secret        = local.lakebase.secret_name
  }
}

output "job_parameters" {
  value = local.job_parameters
}
