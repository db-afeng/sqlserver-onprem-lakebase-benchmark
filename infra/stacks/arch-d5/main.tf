# Architecture D5, AWS side: Debezium Server 3.8.0.Final (Databricks Zerobus sink) on
# ECS Fargate in the benchmark VPC's private subnets. It reads bench_cdc through the
# Mesh route (172.28.0.0/24 -> Mesh node) and writes to Zerobus over HTTPS/gRPC via
# the NAT gateway. Offsets and schema history live on this stack's EFS, never in Lakebase.
#
# The Databricks side (Zerobus landing tables, SDP pipeline, Lakebase project, synced
# tables) is created by archs/d5/setup-databricks.sh.

locals {
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "d5"
    managed_by   = "terraform"
  }
  tags_iam = {
    project      = "sqllb-bench"
    Owner        = var.owner
    architecture = "d5"
    managed_by   = "terraform"
  }

  vpc_id             = data.terraform_remote_state.shared.outputs.vpc_id
  private_subnet_ids = data.terraform_remote_state.shared.outputs.private_subnet_ids
  container_name     = "debezium-server"
}

data "terraform_remote_state" "shared" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "shared-network/terraform.tfstate"
    region  = var.region
    profile = var.aws_profile
  }
}

data "aws_vpc" "bench" {
  id = local.vpc_id
}

data "aws_secretsmanager_secret" "sqlserver_reader" {
  name = var.sqlserver_reader_secret_name
}

data "aws_secretsmanager_secret" "databricks_sp" {
  name = var.databricks_sp_secret_name
}

# ------------------------------------------------------------------ image ---

resource "aws_ecr_repository" "debezium" {
  name = "${var.name}-debezium-server"
  # Tags are moved on rebuild; the task definition pins the digest, so a re-push never changes a running image.
  image_tag_mutability = "MUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "debezium" {
  repository = aws_ecr_repository.debezium.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

# ---------------------------------------------------------------- network ---

resource "aws_security_group" "task" {
  name        = "${var.name}-debezium"
  description = "D5 Debezium Server task: no ingress; egress to SQL Server (Mesh route), Zerobus/Databricks (NAT), EFS"
  vpc_id      = local.vpc_id

  egress {
    description = "all egress (SQL Server 1433 via Mesh, HTTPS to Zerobus/Databricks/ECR/Secrets Manager, NFS to EFS)"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${var.name}-debezium" }
}

resource "aws_security_group" "efs" {
  name        = "${var.name}-efs"
  description = "D5 EFS for Debezium offsets and schema history: NFS from the D5 task only"
  vpc_id      = local.vpc_id

  ingress {
    description     = "NFS from the D5 Debezium task"
    from_port       = 2049
    to_port         = 2049
    protocol        = "tcp"
    security_groups = [aws_security_group.task.id]
  }

  tags = { Name = "${var.name}-efs" }
}

# -------------------------------------------------------------------- EFS ---

resource "aws_efs_file_system" "state" {
  creation_token   = "${var.name}-debezium-state"
  encrypted        = true
  performance_mode = "generalPurpose"
  throughput_mode  = "elastic"

  tags = { Name = "${var.name}-debezium-state" }
}

resource "aws_efs_mount_target" "state" {
  for_each        = toset(local.private_subnet_ids)
  file_system_id  = aws_efs_file_system.state.id
  subnet_id       = each.value
  security_groups = [aws_security_group.efs.id]
}

# The Debezium Server image runs as uid 185 (jboss), gid 0.
resource "aws_efs_access_point" "state" {
  file_system_id = aws_efs_file_system.state.id

  posix_user {
    uid = 185
    gid = 0
  }

  root_directory {
    path = "/debezium-d5"
    creation_info {
      owner_uid   = 185
      owner_gid   = 0
      permissions = "0750"
    }
  }

  tags = { Name = "${var.name}-debezium-state" }
}

# -------------------------------------------------------------------- IAM ---

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  provider           = aws.iam
  name               = "${var.name}-ecs-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "execution_managed" {
  provider   = aws.iam
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "execution_secrets" {
  statement {
    sid       = "ReadTaskSecrets"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [data.aws_secretsmanager_secret.sqlserver_reader.arn, data.aws_secretsmanager_secret.databricks_sp.arn]
  }
}

resource "aws_iam_role_policy" "execution_secrets" {
  provider = aws.iam
  name     = "read-d5-secrets"
  role     = aws_iam_role.execution.id
  policy   = data.aws_iam_policy_document.execution_secrets.json
}

resource "aws_iam_role" "task" {
  provider           = aws.iam
  name               = "${var.name}-ecs-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task" {
  statement {
    sid       = "EfsClient"
    actions   = ["elasticfilesystem:ClientMount", "elasticfilesystem:ClientWrite"]
    resources = [aws_efs_file_system.state.arn]
    condition {
      test     = "StringEquals"
      variable = "elasticfilesystem:AccessPointArn"
      values   = [aws_efs_access_point.state.arn]
    }
  }
  statement {
    sid       = "EcsExec"
    actions   = ["ssmmessages:CreateControlChannel", "ssmmessages:CreateDataChannel", "ssmmessages:OpenControlChannel", "ssmmessages:OpenDataChannel"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "task" {
  provider = aws.iam
  name     = "d5-task"
  role     = aws_iam_role.task.id
  policy   = data.aws_iam_policy_document.task.json
}

# -------------------------------------------------------------------- ECS ---

resource "aws_cloudwatch_log_group" "debezium" {
  name              = "/sqllb-bench/d5/debezium-server"
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_cluster" "d5" {
  name = var.name

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_ecs_task_definition" "debezium" {
  family                   = "${var.name}-debezium"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.task_cpu
  memory                   = var.task_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  volume {
    name = "debezium-state"
    efs_volume_configuration {
      file_system_id     = aws_efs_file_system.state.id
      transit_encryption = "ENABLED"
      authorization_config {
        access_point_id = aws_efs_access_point.state.id
        iam             = "ENABLED"
      }
    }
  }

  container_definitions = jsonencode([{
    name      = local.container_name
    image     = "${aws_ecr_repository.debezium.repository_url}@${var.image_digest}"
    essential = true

    # Non-secret settings, read by archs/d5/image/application.properties as ${ENV}.
    environment = [
      { name = "DBZ_SQL_HOST", value = var.sqlserver_host },
      { name = "DBZ_SQL_PORT", value = "1433" },
      { name = "DBZ_SQL_DATABASE", value = "bench_cdc" },
      { name = "DBZ_POLL_INTERVAL_MS", value = tostring(var.debezium_poll_interval_ms) },
      { name = "ZEROBUS_ENDPOINT", value = var.zerobus_endpoint },
      { name = "DATABRICKS_WORKSPACE_URL", value = var.databricks_workspace_url },
      { name = "JAVA_OPTS", value = "-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError" },
    ]

    # Injected by ECS from Secrets Manager (JSON keys); never in the task definition.
    secrets = [
      { name = "DBZ_SQL_USER", valueFrom = "${data.aws_secretsmanager_secret.sqlserver_reader.arn}:username::" },
      { name = "DBZ_SQL_PASSWORD", valueFrom = "${data.aws_secretsmanager_secret.sqlserver_reader.arn}:password::" },
      { name = "ZEROBUS_CLIENT_ID", valueFrom = "${data.aws_secretsmanager_secret.databricks_sp.arn}:client_id::" },
      { name = "ZEROBUS_CLIENT_SECRET", valueFrom = "${data.aws_secretsmanager_secret.databricks_sp.arn}:client_secret::" },
    ]

    mountPoints = [{ sourceVolume = "debezium-state", containerPath = "/debezium/data", readOnly = false }]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.debezium.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "d5"
      }
    }
  }])
}

resource "aws_ecs_service" "debezium" {
  name                   = "${var.name}-debezium"
  cluster                = aws_ecs_cluster.d5.id
  task_definition        = aws_ecs_task_definition.debezium.arn
  desired_count          = var.desired_count
  launch_type            = "FARGATE"
  platform_version       = "LATEST"
  enable_execute_command = true

  # Cost attribution (docs/02 §9): Fargate tasks inherit the service's tags (architecture=d5, ...).
  propagate_tags          = "SERVICE"
  enable_ecs_managed_tags = true

  # Never two Debezium Servers at once (one offset file): stop the old task before starting a new one.
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  network_configuration {
    subnets          = local.private_subnet_ids
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = false
  }

  # archs/d5/control.sh owns desired_count (start = 1, stop = 0).
  lifecycle {
    ignore_changes = [desired_count]
  }

  depends_on = [aws_efs_mount_target.state]
}
