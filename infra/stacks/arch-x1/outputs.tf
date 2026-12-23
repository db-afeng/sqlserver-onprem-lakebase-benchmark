output "lakebase" {
  description = "Target (non-secret). Credentials: Secrets Manager lakebase_secret_name."
  value = {
    project       = local.lakebase.project
    endpoint_name = local.lakebase.endpoint_name
    host          = local.lakebase.host
    database      = local.lakebase.database
    schema        = local.lakebase.schema
    probe_table   = "${local.lakebase.schema}.probe"
    orders_table  = "${local.lakebase.schema}.orders"
    apply_role    = local.lakebase.username
    probe_role    = local.lakebase.probe_username
  }
}

output "lakebase_secret_name" {
  value = var.lakebase_secret_name
}

output "sink_connector_name" {
  value = var.sink_connector_name
}

output "sink_connector_config" {
  description = "Registered by the container entrypoint (PUT /connectors/<name>/config). No secret values."
  value       = local.sink_connector_config
}

output "sink_consumer_group" {
  value = local.consumer_group
}

output "ecs_cluster_name" {
  value = aws_ecs_cluster.x1.name
}

output "sink_service_name" {
  value = aws_ecs_service.sink.name
}

output "sink_task_definition" {
  value = aws_ecs_task_definition.sink.arn
}

output "connect_group_id" {
  value = var.connect_group_id
}

output "connect_internal_topics" {
  value = { for k, t in aws_msk_topic.internal : k => t.name }
}

output "sink_task_role_arn" {
  value = aws_iam_role.task.arn
}

output "sink_execution_role_arn" {
  value = aws_iam_role.execution.arn
}

output "sink_log_group" {
  value = aws_cloudwatch_log_group.sink.name
}

output "source_topics" {
  value = local.topic_names
}
