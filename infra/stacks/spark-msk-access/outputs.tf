output "instance_profile_arn" {
  description = "Set as aws_attributes.instance_profile_arn on the Spark cluster (classic, dedicated access mode)."
  value       = aws_iam_instance_profile.spark_msk.arn
}

output "iam_role_arn" {
  value = aws_iam_role.spark_msk.arn
}

output "databricks_instance_profile_id" {
  value = databricks_instance_profile.spark_msk.id
}

output "granted_service_principals" {
  description = "Non-admin identities allowed to use the profile (workspace admins always can)."
  value       = var.service_principal_application_ids
}

output "msk_cluster_arn" {
  value = local.cluster_arn
}

output "readable_topics" {
  value = [for p in var.topic_patterns : "${local.topic_arn_prefix}/${p}"]
}

output "kafka_options" {
  description = "Spark Kafka source options for MSK IAM auth (Databricks ships the shaded aws-msk-iam-auth classes)."
  value       = local.kafka_options
}

output "topics" {
  value = local.capture.topics
}

output "usage" {
  value = join(" ", [
    "Cluster: classic compute, dedicated (single-user) access mode, aws_attributes.instance_profile_arn =",
    aws_iam_instance_profile.spark_msk.arn, "(run as a workspace admin or a granted SP).",
    "Network: the workspace VPC 10.28.0.0/16 reaches the brokers over peering pcx-0f25729c2774e4bcb; the MSK SG allows 9098 from it.",
    "Source: spark.readStream.format('kafka').options(**kafka_options).option('subscribe', <topic>).",
    "Messages: JsonConverter with schemas.enable=true; see capture-msk.json message_format."
  ])
}
