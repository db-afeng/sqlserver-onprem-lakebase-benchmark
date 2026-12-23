# X1 apply engine: Debezium JDBC sink on self-managed Kafka Connect (ECS Fargate), reading
# the shared capture topics and upserting/deleting into Lakebase sqllb-x1 bench.*.
#
# Same image and pattern as the capture source (infra/stacks/capture-msk/connect.tf; MSK
# Connect is not permitted for the sandbox role). Own Connect cluster: group.id
# sqllb-x1-connect with its own internal topics. The connector's consumer group is
# connect-<name>, so stopping (desired count 0) and starting resumes from the committed
# offsets. The desired count belongs to archs/x1/control.sh.

locals {
  cluster_arn_parts = split("/", local.capture.msk_cluster_arn)
  kafka_arn_base    = replace(local.cluster_arn_parts[0], ":cluster", "")
  cluster_path      = "${local.cluster_arn_parts[1]}/${local.cluster_arn_parts[2]}"
  topic_names       = [for k in ["probe", "orders"] : local.capture.topics[k].name]
  consumer_group    = "connect-${var.sink_connector_name}"

  internal_topics = {
    configs = { name = "__sqllb_x1_connect_configs", partitions = 1 } # must be 1
    offsets = { name = "__sqllb_x1_connect_offsets", partitions = 5 }
    status  = { name = "__sqllb_x1_connect_status", partitions = 5 }
  }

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

# ---------------------------------------------------------------- topics ---

resource "aws_msk_topic" "internal" {
  for_each           = local.internal_topics
  cluster_arn        = local.capture.msk_cluster_arn
  name               = each.value.name
  partition_count    = each.value.partitions
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy"      = "compact"
    "min.insync.replicas" = "2"
  })
}

# ------------------------------------------------------------------- ECS ---

resource "aws_ecs_cluster" "x1" {
  name = "${var.name_prefix}-x1"
  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_cloudwatch_log_group" "sink" {
  name              = "/sqllb-bench/connect/x1"
  retention_in_days = 14
}

data "aws_secretsmanager_secret" "lakebase" {
  name = var.lakebase_secret_name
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

resource "aws_iam_role" "execution" {
  provider           = aws.iam
  name               = "${var.name_prefix}-x1-connect-exec"
  description        = "ECS execution role for the X1 sink Kafka Connect task (ECR, logs, Lakebase secret)"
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
    resources = [data.aws_secretsmanager_secret.lakebase.arn]
  }
}

resource "aws_iam_role_policy" "execution_secrets" {
  provider = aws.iam
  name     = "read-lakebase-x1-secret"
  role     = aws_iam_role.execution.id
  policy   = data.aws_iam_policy_document.execution_secrets.json
}

resource "aws_iam_role" "task" {
  provider           = aws.iam
  name               = "${var.name_prefix}-x1-connect-task"
  description        = "X1 sink Kafka Connect task: read the capture topics, own internal topics/groups, ECS Exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task" {
  statement {
    sid       = "MskCluster"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:DescribeClusterDynamicConfiguration"]
    resources = [local.capture.msk_cluster_arn]
  }
  statement {
    sid       = "ReadCaptureTopics"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:DescribeTopicDynamicConfiguration", "kafka-cluster:ReadData"]
    resources = [for t in local.topic_names : "${local.kafka_arn_base}:topic/${local.cluster_path}/${t}"]
  }
  statement {
    sid = "ConnectInternalTopics"
    actions = [
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:DescribeTopicDynamicConfiguration",
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData",
    ]
    resources = [for t in aws_msk_topic.internal : "${local.kafka_arn_base}:topic/${local.cluster_path}/${t.name}"]
  }
  statement {
    sid       = "Groups"
    actions   = ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"]
    resources = [for g in [var.connect_group_id, local.consumer_group] : "${local.kafka_arn_base}:group/${local.cluster_path}/${g}"]
  }
  statement {
    sid       = "EcsExec"
    actions   = ["ssmmessages:CreateControlChannel", "ssmmessages:CreateDataChannel", "ssmmessages:OpenControlChannel", "ssmmessages:OpenDataChannel"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "task" {
  provider = aws.iam
  name     = "x1-sink-connect"
  role     = aws_iam_role.task.id
  policy   = data.aws_iam_policy_document.task.json
}

# --------------------------------------------------------- worker config ---

locals {
  sink_worker_properties = join("\n", concat([
    "bootstrap.servers=${local.capture.bootstrap_brokers_iam}",
    "group.id=${var.connect_group_id}",
    "config.storage.topic=${aws_msk_topic.internal["configs"].name}",
    "offset.storage.topic=${aws_msk_topic.internal["offsets"].name}",
    "status.storage.topic=${aws_msk_topic.internal["status"].name}",
    "config.storage.replication.factor=3",
    "offset.storage.replication.factor=3",
    "status.storage.replication.factor=3",
    # Latency: the JDBC sink flushes partial batches on Connect's flush/commit cycle.
    "offset.flush.interval.ms=${var.sink_flush_interval_ms}",
    "key.converter=org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable=true",
    "value.converter=org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable=true",
    "plugin.path=/opt/connect-plugins",
    "listeners=http://0.0.0.0:8083",
    "config.providers=env",
    "config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider",
    # First start reads the topics from the beginning; later starts use committed offsets.
    "consumer.auto.offset.reset=earliest",
    "consumer.allow.auto.create.topics=false",
    "consumer.max.poll.records=${var.sink_batch_size}",
    "consumer.fetch.min.bytes=1",
    "consumer.fetch.max.wait.ms=100",
  ], local.iam_client_lines))
}

# --------------------------------------------------- sink connector config ---

locals {
  jdbc_url = "jdbc:postgresql://${local.lakebase.host}:5432/${local.lakebase.database}?sslmode=require&ApplicationName=sqllb-x1-sink&tcpKeepAlive=true"

  # $${...} is a literal ${...}: env-provider references (secrets injected by ECS) and
  # the sink's own collection-name placeholder.
  sink_connector_config = {
    "connector.class"     = "io.debezium.connector.jdbc.JdbcSinkConnector"
    "tasks.max"           = tostring(var.sink_tasks)
    "topics"              = join(",", local.topic_names)
    "connection.url"      = local.jdbc_url
    "connection.username" = "$${env:LAKEBASE_USER}"
    "connection.password" = "$${env:LAKEBASE_PASSWORD}"
    "insert.mode"         = "upsert"
    "primary.key.mode"    = "record_key"
    "delete.enabled"      = "true"
    "schema.evolution"    = "basic"
    # sqllb.bench_cdc.dbo.probe -> bench.probe, ...orders -> bench.orders
    "collection.name.format" = "${local.lakebase.schema}.$${source.table}"
    "use.time.zone"          = "UTC"
    # Latency-oriented: flush every poll (Kafka hands over what's available), small
    # pool, fast retries through a Lakebase cold start (~60 s budget).
    "batch.size"                        = tostring(var.sink_batch_size)
    "connection.pool.min_size"          = "1"
    "connection.pool.max_size"          = "4"
    "connection.pool.acquire_increment" = "1"
    "connection.pool.timeout"           = "1800"
    "flush.max.retries"                 = "120"
    "flush.retry.delay.ms"              = "500"
    # Drop pooled connections that died while Lakebase was suspended.
    "hibernate.c3p0.testConnectionOnCheckout" = "true"
    # Deletes are applied from the op=d event (it carries the key and the source
    # block that collection.name.format needs). The tombstone that follows has no
    # value, so the sink could only log "no resolvable table name" for it: drop it.
    "transforms"                          = "dropTombstones"
    "transforms.dropTombstones.type"      = "org.apache.kafka.connect.transforms.Filter"
    "transforms.dropTombstones.predicate" = "isTombstone"
    "predicates"                          = "isTombstone"
    "predicates.isTombstone.type"         = "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone"
  }
}

# --------------------------------------------------------------- service ---

resource "aws_ecs_task_definition" "sink" {
  family                   = "${var.name_prefix}-x1-sink"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.sink_cpu
  memory                   = var.sink_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name        = "connect"
    image       = local.capture.connect_image
    essential   = true
    stopTimeout = 90
    environment = [
      { name = "WORKER_PROPERTIES", value = local.sink_worker_properties },
      { name = "CONNECTOR_NAME", value = var.sink_connector_name },
      { name = "CONNECTOR_CONFIG", value = jsonencode(local.sink_connector_config) },
      { name = "KAFKA_HEAP_OPTS", value = "-Xms1g -Xmx2g" },
    ]
    secrets = [
      { name = "LAKEBASE_USER", valueFrom = "${data.aws_secretsmanager_secret.lakebase.arn}:username::" },
      { name = "LAKEBASE_PASSWORD", valueFrom = "${data.aws_secretsmanager_secret.lakebase.arn}:password::" },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.sink.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "sink"
      }
    }
  }])
}

resource "aws_ecs_service" "sink" {
  name                               = "${var.name_prefix}-x1-sink"
  cluster                            = aws_ecs_cluster.x1.id
  task_definition                    = aws_ecs_task_definition.sink.arn
  launch_type                        = "FARGATE"
  desired_count                      = 0
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
  enable_execute_command             = true
  enable_ecs_managed_tags            = true
  propagate_tags                     = "SERVICE"

  network_configuration {
    subnets          = local.capture.private_subnet_ids
    security_groups  = [local.capture.connect_security_group_id]
    assign_public_ip = false
  }

  lifecycle {
    ignore_changes = [desired_count] # owned by archs/x1/control.sh
  }
}
