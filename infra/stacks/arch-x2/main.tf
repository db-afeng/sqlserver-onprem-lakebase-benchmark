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

  # The committed Dockerfile builds this same runtime into ECR. The live task
  # bootstraps the small X2 additions at startup so the service is not blocked
  # on uploading Debezium's large public base layers into ECR.
  bootstrap_command = <<-EOT
    set -euo pipefail
    mkdir -p /debezium/state /debezium/config
    curl -fsSL -o /debezium/lib/postgresql-42.7.8.jar https://jdbc.postgresql.org/download/postgresql-42.7.8.jar
    cat >/debezium/config/application.properties <<EOF
    debezium.source.connector.class=io.debezium.connector.sqlserver.SqlServerConnector
    debezium.source.database.hostname=$${SQLSERVER_HOST}
    debezium.source.database.port=$${SQLSERVER_PORT}
    debezium.source.database.user=$${SQLSERVER_USER}
    debezium.source.database.password=$${SQLSERVER_PASSWORD}
    debezium.source.database.names=$${SQLSERVER_DATABASE}
    debezium.source.database.encrypt=true
    debezium.source.database.trustServerCertificate=true
    debezium.source.topic.prefix=$${DEBEZIUM_TOPIC_PREFIX:-x2}
    debezium.source.table.include.list=$${DEBEZIUM_TABLE_INCLUDE_LIST:-dbo.probe,dbo.orders}
    debezium.source.snapshot.mode=$${DEBEZIUM_SNAPSHOT_MODE:-initial}
    debezium.source.poll.interval.ms=$${DEBEZIUM_POLL_INTERVAL_MS:-250}
    debezium.source.max.batch.size=$${DEBEZIUM_MAX_BATCH_SIZE:-2048}
    debezium.source.max.queue.size=$${DEBEZIUM_MAX_QUEUE_SIZE:-8192}
    debezium.source.streaming.delay.ms=0
    debezium.source.heartbeat.interval.ms=1000
    debezium.source.tombstones.on.delete=true
    debezium.source.decimal.handling.mode=precise
    debezium.source.time.precision.mode=adaptive_time_microseconds
    debezium.source.offset.storage=org.apache.kafka.connect.storage.FileOffsetBackingStore
    debezium.source.offset.storage.file.filename=/debezium/state/offsets.dat
    debezium.source.offset.flush.interval.ms=$${DEBEZIUM_OFFSET_FLUSH_INTERVAL_MS:-1000}
    debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
    debezium.source.schema.history.internal.file.filename=/debezium/state/schema-history.dat
    debezium.sink.type=jdbc
    debezium.sink.jdbc.connection.url=jdbc:postgresql://$${LAKEBASE_HOST}:5432/$${LAKEBASE_DATABASE}?sslmode=require
    debezium.sink.jdbc.connection.username=$${LAKEBASE_USER}
    debezium.sink.jdbc.connection.password=$${LAKEBASE_PASSWORD}
    debezium.sink.jdbc.insert.mode=upsert
    debezium.sink.jdbc.primary.key.mode=record_key
    debezium.sink.jdbc.delete.enabled=true
    debezium.sink.jdbc.schema.evolution=basic
    debezium.sink.jdbc.batch.size=$${JDBC_BATCH_SIZE:-16}
    debezium.sink.jdbc.flush.max.retries=$${JDBC_FLUSH_MAX_RETRIES:-12}
    debezium.sink.jdbc.flush.retry.delay.ms=$${JDBC_FLUSH_RETRY_DELAY_MS:-1000}
    debezium.sink.jdbc.use.time.zone=UTC
    debezium.sink.jdbc.dialect.postgres.unnest.insert.enabled=false
    debezium.format.key.schemas.enable=true
    debezium.format.value.schemas.enable=true
    EOF
    printf '%s%s%s\n' 'debezium.sink.jdbc.collection.name.format=bench.' '$$' '{source.table}' >>/debezium/config/application.properties
    exec /debezium/run.sh
  EOT
}

resource "aws_ecr_repository" "debezium" {
  name                 = local.name
  image_tag_mutability = "MUTABLE"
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
    image     = "quay.io/debezium/server:3.8.0.Final"
    essential = true
    user      = "0"
    entryPoint = [
      "/bin/bash",
      "-lc"
    ]
    command = [local.bootstrap_command]
    environment = [
      { name = "AWS_REGION", value = var.region },
      { name = "AWS_DEFAULT_REGION", value = var.region },
      { name = "SQLSERVER_HOST", value = var.sqlserver_host },
      { name = "SQLSERVER_PORT", value = tostring(var.sqlserver_port) },
      { name = "SQLSERVER_DATABASE", value = "bench_cdc" },
      { name = "DEBEZIUM_TOPIC_PREFIX", value = "x2" },
      { name = "DEBEZIUM_TABLE_INCLUDE_LIST", value = "dbo.probe,dbo.orders" },
      { name = "DEBEZIUM_POLL_INTERVAL_MS", value = "250" },
      { name = "DEBEZIUM_MAX_BATCH_SIZE", value = "2048" },
      { name = "DEBEZIUM_MAX_QUEUE_SIZE", value = "8192" },
      { name = "DEBEZIUM_OFFSET_FLUSH_INTERVAL_MS", value = "1000" },
      { name = "JDBC_BATCH_SIZE", value = "16" },
      { name = "JDBC_FLUSH_MAX_RETRIES", value = "12" },
      { name = "JDBC_FLUSH_RETRY_DELAY_MS", value = "1000" },
    ]
    secrets = [
      { name = "SQLSERVER_USER", valueFrom = "${local.sqlserver_secret}:username::" },
      { name = "SQLSERVER_PASSWORD", valueFrom = "${local.sqlserver_secret}:password::" },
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

  network_configuration {
    subnets          = local.private_subnets
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = false
  }

  lifecycle {
    ignore_changes = [desired_count]
  }
}
