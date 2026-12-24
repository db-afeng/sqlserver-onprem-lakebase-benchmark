output "replication_instance_id" {
  value = aws_dms_replication_instance.x3.replication_instance_id
}

output "replication_instance_arn" {
  value = aws_dms_replication_instance.x3.replication_instance_arn
}

output "replication_instance_class" {
  value = aws_dms_replication_instance.x3.replication_instance_class
}

output "replication_instance_engine_version" {
  value = aws_dms_replication_instance.x3.engine_version
}

output "source_endpoint_arn" {
  value = aws_dms_endpoint.source_sqlserver.endpoint_arn
}

output "target_endpoint_arn" {
  value = aws_dms_endpoint.target_lakebase.endpoint_arn
}

output "replication_task_arns" {
  value = {
    for variant, task in aws_dms_replication_task.tasks : variant => task.replication_task_arn
  }
}

output "replication_task_ids" {
  value = {
    for variant, task in aws_dms_replication_task.tasks : variant => task.replication_task_id
  }
}

output "security_group_id" {
  value = aws_security_group.dms.id
}

output "dms_secrets_role_arn" {
  value = aws_iam_role.dms_secrets.arn
}
