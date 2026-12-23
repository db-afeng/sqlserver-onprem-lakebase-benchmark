output "msk_cluster_arn" {
  value = aws_msk_cluster.main.arn
}

output "msk_cluster_name" {
  value = aws_msk_cluster.main.cluster_name
}

output "kafka_version" {
  value = aws_msk_cluster.main.kafka_version
}

output "bootstrap_brokers_iam" {
  description = "SASL_SSL + AWS_MSK_IAM, port 9098."
  value       = aws_msk_cluster.main.bootstrap_brokers_sasl_iam
}

output "msk_security_group_id" {
  value = aws_security_group.msk.id
}

output "connect_security_group_id" {
  description = "Egress-only SG for MSK Connect workers (sources and sinks)."
  value       = aws_security_group.connect.id
}

output "private_subnet_ids" {
  value = local.private_subnets
}

# ------------------------------------------------------------ topics ---

output "topics" {
  description = "Debezium change-event topics read by X1 / D3 / D4 (key = table)."
  value       = { for k, t in aws_msk_topic.data : k => { name = t.name, partitions = t.partition_count, replication_factor = t.replication_factor } }
}

output "schema_history_topic" {
  value = aws_msk_topic.schema_history.name
}

output "heartbeat_topic" {
  value = aws_msk_topic.heartbeat.name
}

output "source_offsets_topic" {
  description = "Custom Kafka Connect offset topic: lets a deleted+recreated source resume without re-snapshotting."
  value       = aws_msk_topic.source_offsets.name
}

output "message_format" {
  description = "How consumers decode the data topics."
  value = {
    converter        = "org.apache.kafka.connect.json.JsonConverter, schemas.enable=true (key and value are {schema, payload})"
    key              = "payload = {<pk column>: <value>} (probe_id / order_id)"
    value            = "Debezium envelope payload = {before, after, source{..., ts_ms, commit_lsn, change_lsn}, op (c|u|d|r), ts_ms}"
    deletes          = "op=d event (before image, after=null) followed by a tombstone (same key, null value)"
    datetime2        = "DATETIME2(7) -> int64 io.debezium.time.NanoTimestamp (ns since epoch, UTC wall clock)"
    decimal          = "DECIMAL(12,2) -> org.apache.kafka.connect.data.Decimal: base64 of the big-endian two's-complement unscaled value, scale 2"
    snapshot         = "snapshot.mode=initial: existing rows are emitted once as op=r"
    ordering         = "per key (Kafka key = primary key); orders spans 3 partitions"
    debezium_version = var.debezium_version
    kafka_connect    = "3.9.2 (self-managed on ECS Fargate)"
  }
}

# ------------------------------------------------ Kafka Connect (ECS) ---

output "connect_runtime" {
  description = "Self-managed Kafka Connect on ECS Fargate (MSK Connect is not permitted for the sandbox role)."
  value       = "ecs-fargate (kafkaconnect:* denied for the sandbox SSO role; see connect.tf)"
}

output "ecr_repository_url" {
  value = aws_ecr_repository.connect.repository_url
}

output "connect_image" {
  description = "Digest-pinned Kafka Connect image (repo@sha256:...)."
  value       = local.connect_image
}

output "connect_image_tag" {
  value = var.connect_image_tag
}

output "ecs_cluster_name" {
  value = aws_ecs_cluster.capture.name
}

output "source_service_name" {
  value = aws_ecs_service.source.name
}

output "source_task_definition" {
  value = aws_ecs_task_definition.source.arn
}

output "source_connector_name" {
  value = var.source_connector_name
}

output "source_connector_config" {
  description = "Registered by the container entrypoint (PUT /connectors/<name>/config). ${"$"}{env:...} are resolved in the worker; no secret values here."
  value       = local.source_connector_config
}

output "connect_group_id" {
  value = var.connect_group_id
}

output "connect_internal_topics" {
  value = {
    configs = aws_msk_topic.connect_internal["configs"].name
    offsets = aws_msk_topic.source_offsets.name
    status  = aws_msk_topic.connect_internal["status"].name
  }
}

output "connect_log_group" {
  value = aws_cloudwatch_log_group.connect.name
}

output "connect_task_role_arn" {
  value = aws_iam_role.task.arn
}

output "connect_execution_role_arn" {
  value = aws_iam_role.execution.arn
}

output "debezium_version" {
  value = var.debezium_version
}
