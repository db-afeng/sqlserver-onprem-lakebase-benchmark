output "ecs_cluster" {
  value = aws_ecs_cluster.d5.name
}

output "ecs_service" {
  value = aws_ecs_service.debezium.name
}

output "task_definition_family" {
  value = aws_ecs_task_definition.debezium.family
}

output "ecr_repository_url" {
  value = aws_ecr_repository.debezium.repository_url
}

output "image" {
  value = "${aws_ecr_repository.debezium.repository_url}@${var.image_digest}"
}

output "efs_file_system_id" {
  value = aws_efs_file_system.state.id
}

output "efs_access_point_id" {
  value = aws_efs_access_point.state.id
}

output "log_group" {
  value = aws_cloudwatch_log_group.debezium.name
}

output "task_security_group_id" {
  value = aws_security_group.task.id
}

output "vpc_cidr" {
  value = data.aws_vpc.bench.cidr_block
}
