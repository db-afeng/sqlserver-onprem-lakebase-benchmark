# Shared capture: Debezium SQL Server source on SELF-MANAGED Kafka Connect (ECS Fargate).
#
# Why not MSK Connect: the sandbox SSO role (permission set DatabricksSandboxAdmin + AWS
# job-function policies) allows kafka:* and kafka-cluster:* but no kafkaconnect:* action,
# so CreateCustomPlugin / CreateWorkerConfiguration / CreateConnector are all denied
# (AccessDeniedException, 2026-12-23). The design's fallback (docs/01 §1 "MSK and Kafka
# Connect") is self-managed Kafka Connect on ECS Fargate with the same Debezium 3.8.0.Final
# plugins on the same Kafka Connect 3.9.x line.
#
# One ECS service = one single-worker Connect cluster (distributed mode, own group.id and
# internal topics) running one connector. Stopping = desired count 0: connector config,
# offsets and status stay in the cluster's internal topics, so starting again resumes
# from the stored offsets (no re-snapshot). The desired count belongs to
# archs/capture-msk/control.sh (Terraform ignores it).

locals {
  cluster_arn_parts = split("/", aws_msk_cluster.main.arn) # [arn:aws:kafka:<r>:<a>:cluster, <name>, <uuid>]
  kafka_arn_base    = replace(local.cluster_arn_parts[0], ":cluster", "")
  cluster_path      = "${local.cluster_arn_parts[1]}/${local.cluster_arn_parts[2]}"
  topic_arn_prefix  = "${local.kafka_arn_base}:topic/${local.cluster_path}"
  group_arn_prefix  = "${local.kafka_arn_base}:group/${local.cluster_path}"

  # Exact topics/groups the capture task touches (no wildcards).
  source_output_topics = concat([for t in aws_msk_topic.data : t.name], [aws_msk_topic.heartbeat.name])
  source_state_topics = [
    aws_msk_topic.schema_history.name,
    aws_msk_topic.source_offsets.name,
    aws_msk_topic.connect_internal["configs"].name,
    aws_msk_topic.connect_internal["status"].name,
  ]
  source_groups = [
    var.connect_group_id,                # the Connect worker group
    "${var.topic_prefix}-schemahistory", # Debezium's schema-history consumer (group.id = <topic.prefix>-schemahistory)
  ]

  # Pinned by digest (contract §9); the tag is informational (ECR tags are immutable too).
  connect_image = "${aws_ecr_repository.connect.repository_url}@${var.connect_image_digest}"

  # MSK IAM client settings, used by the worker, its task producers/consumers/admin
  # client, and Debezium's own schema-history producer/consumer.
  iam_client = {
    "security.protocol"                  = "SASL_SSL"
    "sasl.mechanism"                     = "AWS_MSK_IAM"
    "sasl.jaas.config"                   = "software.amazon.msk.auth.iam.IAMLoginModule required;"
    "sasl.client.callback.handler.class" = "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
  }
  iam_client_lines = flatten([
    for prefix in ["", "producer.", "consumer.", "admin."] : [for k, v in local.iam_client : "${prefix}${k}=${v}"]
  ])
}

# ------------------------------------------------------------------- ECR ---

resource "aws_ecr_repository" "connect" {
  name                 = "${var.name_prefix}/kafka-connect"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true
  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "connect" {
  repository = aws_ecr_repository.connect.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

# ------------------------------------------------------------------- ECS ---

resource "aws_ecs_cluster" "capture" {
  name = "${var.name_prefix}-capture-msk"
  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_cloudwatch_log_group" "connect" {
  name              = "/sqllb-bench/connect/capture"
  retention_in_days = 14
}

data "aws_secretsmanager_secret" "sqlserver" {
  name = var.sqlserver_secret_name
}

# ------------------------------------------------------------------- IAM ---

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
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

# Execution role: pull the image, write logs, inject the bench_reader secret.
resource "aws_iam_role" "execution" {
  provider           = aws.iam
  name               = "${var.name_prefix}-capture-connect-exec"
  description        = "ECS execution role for the capture Kafka Connect task (ECR, logs, bench_reader secret)"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  provider   = aws.iam
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "execution_secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [data.aws_secretsmanager_secret.sqlserver.arn]
  }
}

resource "aws_iam_role_policy" "execution_secrets" {
  provider = aws.iam
  name     = "read-bench-reader-secret"
  role     = aws_iam_role.execution.id
  policy   = data.aws_iam_policy_document.execution_secrets.json
}

# Task role: what the Connect worker and Debezium do on MSK (IAM auth uses the task role).
resource "aws_iam_role" "task" {
  provider           = aws.iam
  name               = "${var.name_prefix}-capture-connect-task"
  description        = "Capture Kafka Connect task: MSK IAM (topics, groups), ECS Exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task" {
  statement {
    sid       = "MskCluster"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:DescribeClusterDynamicConfiguration"]
    resources = [aws_msk_cluster.main.arn]
  }
  statement {
    # Topics the source produces to: change events and heartbeats. CreateTopic only for
    # Connect's idempotent create-or-find at startup (the topics are pre-created).
    sid = "SourceOutputTopics"
    actions = [
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:DescribeTopicDynamicConfiguration",
      "kafka-cluster:WriteData",
    ]
    resources = [for t in local.source_output_topics : "${local.topic_arn_prefix}/${t}"]
  }
  statement {
    # Topics the worker/Debezium read back: schema history and Connect's internal topics.
    sid = "SourceStateTopics"
    actions = [
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:DescribeTopicDynamicConfiguration",
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData",
    ]
    resources = [for t in local.source_state_topics : "${local.topic_arn_prefix}/${t}"]
  }
  statement {
    sid       = "SourceGroups"
    actions   = ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"]
    resources = [for g in local.source_groups : "${local.group_arn_prefix}/${g}"]
  }
  statement {
    sid       = "EcsExec"
    actions   = ["ssmmessages:CreateControlChannel", "ssmmessages:CreateDataChannel", "ssmmessages:OpenControlChannel", "ssmmessages:OpenDataChannel"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "task" {
  provider = aws.iam
  name     = "capture-connect"
  role     = aws_iam_role.task.id
  policy   = data.aws_iam_policy_document.task.json
}

# --------------------------------------------------------- worker config ---

locals {
  source_worker_properties = join("\n", concat([
    "bootstrap.servers=${aws_msk_cluster.main.bootstrap_brokers_sasl_iam}",
    "group.id=${var.connect_group_id}",
    "config.storage.topic=${aws_msk_topic.connect_internal["configs"].name}",
    "offset.storage.topic=${aws_msk_topic.source_offsets.name}",
    "status.storage.topic=${aws_msk_topic.connect_internal["status"].name}",
    "config.storage.replication.factor=3",
    "offset.storage.replication.factor=3",
    "status.storage.replication.factor=3",
    "offset.flush.interval.ms=1000",
    "key.converter=org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable=true",
    "value.converter=org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable=true",
    "plugin.path=/opt/connect-plugins",
    "listeners=http://0.0.0.0:8083",
    "config.providers=env",
    "config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider",
    "producer.acks=all",
    "producer.linger.ms=0",
  ], local.iam_client_lines))
}

# ------------------------------------------------- source connector config ---

locals {
  # $${...} is a literal ${...}: resolved inside the worker by EnvVarConfigProvider from
  # the env vars ECS injects from Secrets Manager.
  source_connector_config = merge(
    {
      "connector.class"                 = "io.debezium.connector.sqlserver.SqlServerConnector"
      "tasks.max"                       = "1"
      "database.hostname"               = var.sqlserver_host
      "database.port"                   = "1433"
      "database.user"                   = "$${env:SQLSERVER_USER}"
      "database.password"               = "$${env:SQLSERVER_PASSWORD}"
      "database.names"                  = "bench_cdc"
      "database.encrypt"                = "true"
      "database.trustServerCertificate" = "true"
      "topic.prefix"                    = var.topic_prefix
      "table.include.list"              = "dbo.probe,dbo.orders"
      "snapshot.mode"                   = "initial"
      # Contract §9: never lock the shared source tables during a snapshot.
      "snapshot.isolation.mode" = "read_committed"
      # Low-latency streaming settings (research note capture-compat.md).
      "poll.interval.ms"      = "250"
      "max.batch.size"        = "2048"
      "max.queue.size"        = "8192"
      "streaming.delay.ms"    = "0"
      "heartbeat.interval.ms" = "1000"
      # A DELETE produces a delete event (op=d, before image) and then a tombstone.
      "tombstones.on.delete"   = "true"
      "include.schema.changes" = "false"
      # Data topics are pre-created (topics.tf); these only cover anything else.
      "topic.creation.default.replication.factor"               = "3"
      "topic.creation.default.partitions"                       = "1"
      "schema.history.internal.kafka.bootstrap.servers"         = aws_msk_cluster.main.bootstrap_brokers_sasl_iam
      "schema.history.internal.kafka.topic"                     = aws_msk_topic.schema_history.name
      "schema.history.internal.store.only.captured.tables.ddl"  = "true"
      "schema.history.internal.kafka.recovery.poll.interval.ms" = "500"
    },
    { for k, v in local.iam_client : "schema.history.internal.producer.${k}" => v },
    { for k, v in local.iam_client : "schema.history.internal.consumer.${k}" => v },
  )
}

# --------------------------------------------------------------- service ---

resource "aws_ecs_task_definition" "source" {
  family                   = "${var.name_prefix}-capture-source"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.source_cpu
  memory                   = var.source_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name        = "connect"
    image       = local.connect_image
    essential   = true
    stopTimeout = 90
    environment = [
      { name = "WORKER_PROPERTIES", value = local.source_worker_properties },
      { name = "CONNECTOR_NAME", value = var.source_connector_name },
      { name = "CONNECTOR_CONFIG", value = jsonencode(local.source_connector_config) },
      { name = "KAFKA_HEAP_OPTS", value = "-Xms1g -Xmx2g" },
    ]
    secrets = [
      { name = "SQLSERVER_USER", valueFrom = "${data.aws_secretsmanager_secret.sqlserver.arn}:username::" },
      { name = "SQLSERVER_PASSWORD", valueFrom = "${data.aws_secretsmanager_secret.sqlserver.arn}:password::" },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.connect.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "source"
      }
    }
  }])
}

resource "aws_ecs_service" "source" {
  name                               = "${var.name_prefix}-capture-source"
  cluster                            = aws_ecs_cluster.capture.id
  task_definition                    = aws_ecs_task_definition.source.arn
  launch_type                        = "FARGATE"
  desired_count                      = 0
  deployment_minimum_healthy_percent = 0 # never two workers / two Debezium tasks at once
  deployment_maximum_percent         = 100
  enable_execute_command             = true
  enable_ecs_managed_tags            = true
  propagate_tags                     = "SERVICE"

  network_configuration {
    subnets          = local.private_subnets
    security_groups  = [aws_security_group.connect.id]
    assign_public_ip = false
  }

  lifecycle {
    ignore_changes = [desired_count] # owned by archs/capture-msk/control.sh
  }
}
