data "aws_caller_identity" "current" {}

data "terraform_remote_state" "shared" {
  backend = "s3"
  config = {
    bucket  = var.tfstate_bucket
    key     = var.shared_network_state_key
    region  = var.region
    profile = var.aws_profile
  }
}

data "aws_secretsmanager_secret" "sqlserver_reader" {
  name = var.sqlserver_reader_secret_name
}

data "aws_secretsmanager_secret" "lakebase" {
  name = var.lakebase_secret_name
}

locals {
  account_id       = data.aws_caller_identity.current.account_id
  architecture     = "x2"
  name             = "${var.name_prefix}-x2"
  cluster_name     = "${var.name_prefix}-x2"
  container_name   = "debezium-server"
  log_group_name   = "/ecs/${var.name_prefix}/x2"
  vpc_id           = data.terraform_remote_state.shared.outputs.vpc_id
  private_subnets  = data.terraform_remote_state.shared.outputs.private_subnet_ids
  sqlserver_secret = data.aws_secretsmanager_secret.sqlserver_reader.arn
  lakebase_secret  = data.aws_secretsmanager_secret.lakebase.arn

  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = local.architecture
    managed_by   = "terraform"
  }

  iam_tags = {
    project      = "sqllb-bench"
    Owner        = var.owner
    architecture = local.architecture
    managed_by   = "terraform"
  }
}

resource "aws_ecr_repository" "debezium" {
  name                 = local.name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "debezium" {
  repository = aws_ecr_repository.debezium.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 20 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 20 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_cloudwatch_log_group" "debezium" {
  name              = local.log_group_name
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_cluster" "x2" {
  name = local.cluster_name

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_security_group" "task" {
  name        = "${local.name}-task"
  description = "X2 Debezium Server: egress to SQL Server through Mesh, Lakebase and AWS APIs"
  vpc_id      = local.vpc_id
  tags        = { Name = "${local.name}-task" }
}

resource "aws_security_group" "efs" {
  name        = "${local.name}-efs"
  description = "EFS state for X2 Debezium Server offsets and schema history"
  vpc_id      = local.vpc_id
  tags        = { Name = "${local.name}-efs" }
}

resource "aws_vpc_security_group_egress_rule" "task_sqlserver" {
  security_group_id = aws_security_group.task.id
  description       = "SQL Server on the Mac via Cloudflare Mesh route"
  ip_protocol       = "tcp"
  from_port         = var.sqlserver_port
  to_port           = var.sqlserver_port
  cidr_ipv4         = var.onprem_cidr
}

resource "aws_vpc_security_group_egress_rule" "task_postgres" {
  security_group_id = aws_security_group.task.id
  description       = "Lakebase Postgres via NAT"
  ip_protocol       = "tcp"
  from_port         = 5432
  to_port           = 5432
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "task_https" {
  security_group_id = aws_security_group.task.id
  description       = "ECR, Secrets Manager and CloudWatch Logs via NAT"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "task_efs" {
  security_group_id            = aws_security_group.task.id
  description                  = "NFS to X2 EFS state"
  ip_protocol                  = "tcp"
  from_port                    = 2049
  to_port                      = 2049
  referenced_security_group_id = aws_security_group.efs.id
}

resource "aws_vpc_security_group_ingress_rule" "efs_task" {
  security_group_id            = aws_security_group.efs.id
  description                  = "NFS from X2 Debezium task"
  ip_protocol                  = "tcp"
  from_port                    = 2049
  to_port                      = 2049
  referenced_security_group_id = aws_security_group.task.id
}

resource "aws_efs_file_system" "state" {
  creation_token   = "${local.name}-state"
  encrypted        = true
  performance_mode = "generalPurpose"
  throughput_mode  = "elastic"

  lifecycle_policy {
    transition_to_ia = "AFTER_30_DAYS"
  }

  tags = { Name = "${local.name}-state" }
}

resource "aws_efs_access_point" "debezium" {
  file_system_id = aws_efs_file_system.state.id

  posix_user {
    uid = 1001
    gid = 1001
  }

  root_directory {
    path = "/debezium"
    creation_info {
      owner_uid   = 1001
      owner_gid   = 1001
      permissions = "0750"
    }
  }

  tags = { Name = "${local.name}-debezium" }
}

resource "aws_efs_mount_target" "state" {
  for_each        = toset(local.private_subnets)
  file_system_id  = aws_efs_file_system.state.id
  subnet_id       = each.value
  security_groups = [aws_security_group.efs.id]
}

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "execution" {
  provider           = aws.iam
  name               = "${local.name}-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  provider   = aws.iam
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "execution_secrets" {
  statement {
    sid       = "ReadContainerSecrets"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = ["${local.sqlserver_secret}*", "${local.lakebase_secret}*"]
  }
}

resource "aws_iam_role_policy" "execution_secrets" {
  provider = aws.iam
  name     = "${local.name}-execution-secrets"
  role     = aws_iam_role.execution.id
  policy   = data.aws_iam_policy_document.execution_secrets.json
}

resource "aws_iam_role" "task" {
  provider           = aws.iam
  name               = "${local.name}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task" {
  statement {
    sid       = "ReadBenchSecrets"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = ["${local.sqlserver_secret}*", "${local.lakebase_secret}*"]
  }

  statement {
    sid       = "WriteEfsState"
    actions   = ["elasticfilesystem:ClientMount", "elasticfilesystem:ClientWrite"]
    resources = [aws_efs_file_system.state.arn]
    condition {
      test     = "StringEquals"
      variable = "elasticfilesystem:AccessPointArn"
      values   = [aws_efs_access_point.debezium.arn]
    }
  }

  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.debezium.arn}:*"]
  }
}

resource "aws_iam_role_policy" "task" {
  provider = aws.iam
  name     = "${local.name}-task"
  role     = aws_iam_role.task.id
  policy   = data.aws_iam_policy_document.task.json
}

resource "aws_ecs_task_definition" "debezium" {
  family                   = local.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.task_cpu
  memory                   = var.task_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = var.cpu_architecture
  }

  volume {
    name = "debezium-state"
    efs_volume_configuration {
      file_system_id     = aws_efs_file_system.state.id
      transit_encryption = "ENABLED"
      authorization_config {
        access_point_id = aws_efs_access_point.debezium.id
        iam             = "ENABLED"
      }
    }
  }

  container_definitions = jsonencode([{
    name      = local.container_name
    image     = "${aws_ecr_repository.debezium.repository_url}@${var.image_digest}"
    essential = true
    environment = [
      { name = "AWS_REGION", value = var.region },
      { name = "AWS_DEFAULT_REGION", value = var.region },
      { name = "DBZ_SQL_HOST", value = var.sqlserver_host },
      { name = "DBZ_SQL_PORT", value = tostring(var.sqlserver_port) },
      { name = "DBZ_SQL_DATABASE", value = "bench_cdc" },
      { name = "DBZ_POLL_INTERVAL_MS", value = "250" },
      { name = "DBZ_MAX_BATCH_SIZE", value = "2048" },
      { name = "DBZ_MAX_QUEUE_SIZE", value = "8192" },
      { name = "DBZ_OFFSET_FLUSH_INTERVAL_MS", value = "1000" },
      { name = "JDBC_BATCH_SIZE", value = "16" },
      { name = "JDBC_FLUSH_MAX_RETRIES", value = "12" },
      { name = "JDBC_FLUSH_RETRY_DELAY_MS", value = "1000" },
    ]
    secrets = [
      { name = "DBZ_SQL_USER", valueFrom = "${local.sqlserver_secret}:username::" },
      { name = "DBZ_SQL_PASSWORD", valueFrom = "${local.sqlserver_secret}:password::" },
      { name = "LAKEBASE_HOST", valueFrom = "${local.lakebase_secret}:host::" },
      { name = "LAKEBASE_DATABASE", valueFrom = "${local.lakebase_secret}:database::" },
      { name = "LAKEBASE_USER", valueFrom = "${local.lakebase_secret}:username::" },
      { name = "LAKEBASE_PASSWORD", valueFrom = "${local.lakebase_secret}:password::" },
    ]
    mountPoints = [{
      sourceVolume  = "debezium-state"
      containerPath = "/debezium/state"
      readOnly      = false
    }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.debezium.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "debezium"
      }
    }
    healthCheck = {
      command     = ["CMD-SHELL", "curl -fsS http://localhost:8080/q/health/ready >/dev/null || exit 1"]
      interval    = 10
      timeout     = 5
      retries     = 10
      startPeriod = 60
    }
    readonlyRootFilesystem = false
  }])

  depends_on = [aws_efs_mount_target.state]
}

resource "aws_ecs_service" "debezium" {
  name            = local.name
  cluster         = aws_ecs_cluster.x2.arn
  task_definition = aws_ecs_task_definition.debezium.arn
  desired_count   = var.desired_count
  launch_type     = "FARGATE"

  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
  enable_execute_command             = false
  enable_ecs_managed_tags            = true
  propagate_tags                     = "SERVICE"

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = local.private_subnets
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = false
  }

  lifecycle {
    ignore_changes = [desired_count]
  }
}
