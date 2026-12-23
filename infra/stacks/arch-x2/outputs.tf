output "region" {
  value = var.region
}

output "cluster_name" {
  value = aws_ecs_cluster.x2.name
}

output "cluster_arn" {
  value = aws_ecs_cluster.x2.arn
}

output "service_name" {
  value = aws_ecs_service.debezium.name
}

output "task_definition_family" {
  value = aws_ecs_task_definition.debezium.family
}

output "task_definition_arn" {
  value = aws_ecs_task_definition.debezium.arn
}

output "container_name" {
  value = local.container_name
}

output "subnet_ids" {
  value = local.private_subnets
}

output "security_group_id" {
  value = aws_security_group.task.id
}

output "efs_file_system_id" {
  value = aws_efs_file_system.state.id
}

output "efs_access_point_id" {
  value = aws_efs_access_point.debezium.id
}

output "log_group" {
  value = aws_cloudwatch_log_group.debezium.name
}

output "ecr_repository_url" {
  value = aws_ecr_repository.debezium.repository_url
}

output "lakebase_secret_name" {
  value = var.lakebase_secret_name
}

output "sqlserver_reader_secret_name" {
  value = var.sqlserver_reader_secret_name
}
