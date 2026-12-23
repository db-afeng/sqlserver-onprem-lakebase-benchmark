output "region" {
  value = var.region
}

output "cluster_name" {
  value = aws_ecs_cluster.bench.name
}

output "cluster_arn" {
  value = aws_ecs_cluster.bench.arn
}

output "task_definition_family" {
  description = "RunTask with the family runs the latest revision."
  value       = aws_ecs_task_definition.harness.family
}

output "task_definition_arn" {
  value = aws_ecs_task_definition.harness.arn
}

output "container_name" {
  value = local.container_name
}

output "subnet_ids" {
  value = local.subnet_ids
}

output "security_group_id" {
  value = aws_security_group.harness.id
}

output "results_bucket" {
  value = aws_s3_bucket.results.bucket
}

output "log_group" {
  value = aws_cloudwatch_log_group.harness.name
}

output "ecr_repository_url" {
  value = aws_ecr_repository.harness.repository_url
}

output "task_role_arn" {
  value = aws_iam_role.task.arn
}

output "image" {
  description = "Image the task definition runs (repo@sha256:... when pinned)."
  value       = local.image
}
