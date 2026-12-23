# MSK Provisioned: 3 x kafka.m7g.large across the benchmark VPC's three private
# subnets, Kafka 3.9.x (KRaft), TLS in transit, IAM auth only (port 9098).

resource "aws_security_group" "msk" {
  name        = "${local.name}-brokers"
  description = "MSK brokers: IAM/TLS 9098 from the benchmark VPC and the Databricks workspace VPC (peering)"
  vpc_id      = local.vpc_id
  tags        = { Name = "${local.name}-brokers" }
}

resource "aws_vpc_security_group_ingress_rule" "msk_iam_bench_vpc" {
  security_group_id = aws_security_group.msk.id
  description       = "IAM/TLS from the benchmark VPC (MSK Connect, ECS)"
  ip_protocol       = "tcp"
  from_port         = 9098
  to_port           = 9098
  cidr_ipv4         = data.aws_vpc.bench.cidr_block
}

resource "aws_vpc_security_group_ingress_rule" "msk_iam_workspace_vpc" {
  security_group_id = aws_security_group.msk.id
  description       = "IAM/TLS from the Databricks workspace VPC (D3/D4 Spark over peering)"
  ip_protocol       = "tcp"
  from_port         = 9098
  to_port           = 9098
  cidr_ipv4         = var.workspace_vpc_cidr
}

resource "aws_vpc_security_group_egress_rule" "msk_all" {
  security_group_id = aws_security_group.msk.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

# MSK Connect workers (source and sinks): egress only. They reach MSK (VPC),
# SQL Server (Mesh route 172.28.0.0/24), Secrets Manager and Lakebase (NAT).
resource "aws_security_group" "connect" {
  name        = "${var.name_prefix}-mskconnect"
  description = "MSK Connect workers (egress only)"
  vpc_id      = local.vpc_id
  tags        = { Name = "${var.name_prefix}-mskconnect" }
}

resource "aws_vpc_security_group_egress_rule" "connect_all" {
  security_group_id = aws_security_group.connect.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_msk_configuration" "main" {
  name           = "${local.name}-config"
  kafka_versions = [var.kafka_version]
  description    = "sqllb-bench: RF3 / min ISR 2, auto topic creation on, small default partition count"

  # num.partitions=1 only matters for topics nobody pre-created; the data topics
  # are created explicitly (topics.tf) and by Debezium's topic.creation groups.
  server_properties = <<-PROPS
    auto.create.topics.enable=true
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=1
    unclean.leader.election.enable=false
    log.retention.hours=168
  PROPS
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/sqllb-bench/msk/brokers"
  retention_in_days = 7
}

resource "aws_msk_cluster" "main" {
  cluster_name           = local.name
  kafka_version          = var.kafka_version
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = local.private_subnets
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.broker_volume_gb
      }
    }
  }

  client_authentication {
    unauthenticated = false
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  tags = { Name = local.name }

  timeouts {
    create = "120m"
    update = "120m"
    delete = "120m"
  }
}
