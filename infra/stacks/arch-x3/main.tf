data "terraform_remote_state" "shared_network" {
  backend = "s3"

  config = {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "shared-network/terraform.tfstate"
    region       = var.region
    profile      = var.aws_profile
    use_lockfile = true
  }
}

data "aws_iam_role" "dms_vpc" {
  name = "dms-vpc-role"
}

data "aws_secretsmanager_secret" "sqlserver" {
  name = var.sqlserver_secret_name
}

data "aws_secretsmanager_secret" "lakebase" {
  name = var.lakebase_secret_name
}

data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "dms_cloudwatch_logs_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["dms.amazonaws.com", "dms.${var.region}.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "dms_secrets_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["dms.amazonaws.com", "dms.${var.region}.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:dms:${var.region}:${data.aws_caller_identity.current.account_id}:*"]
    }
  }
}

resource "aws_iam_role" "dms_cloudwatch_logs" {
  provider           = aws.iam
  name               = "dms-cloudwatch-logs-role"
  assume_role_policy = data.aws_iam_policy_document.dms_cloudwatch_logs_assume_role.json

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [assume_role_policy]
  }
}

resource "aws_iam_role_policy_attachment" "dms_cloudwatch_logs" {
  provider   = aws.iam
  role       = aws_iam_role.dms_cloudwatch_logs.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonDMSCloudWatchLogsRole"
}

resource "aws_iam_role" "dms_secrets" {
  provider           = aws.iam
  name               = "${var.name_prefix}-x3-dms-secrets"
  assume_role_policy = data.aws_iam_policy_document.dms_secrets_assume_role.json
}

data "aws_iam_policy_document" "dms_secrets" {
  statement {
    actions = [
      "secretsmanager:DescribeSecret",
      "secretsmanager:GetSecretValue",
    ]

    resources = [
      data.aws_secretsmanager_secret.sqlserver.arn,
      data.aws_secretsmanager_secret.lakebase.arn,
    ]
  }
}

resource "aws_iam_role_policy" "dms_secrets" {
  provider = aws.iam
  name     = "${var.name_prefix}-x3-dms-secrets"
  role     = aws_iam_role.dms_secrets.id
  policy   = data.aws_iam_policy_document.dms_secrets.json
}

resource "aws_security_group" "dms" {
  name        = "${var.name_prefix}-x3-dms"
  description = "X3 DMS replication instance egress"
  vpc_id      = data.terraform_remote_state.shared_network.outputs.vpc_id

  tags = {
    Name = "${var.name_prefix}-x3-dms"
  }
}

resource "aws_vpc_security_group_egress_rule" "dms_to_sqlserver" {
  security_group_id = aws_security_group.dms.id
  description       = "SQL Server through Cloudflare Mesh route"
  cidr_ipv4         = var.onprem_cidr
  ip_protocol       = "tcp"
  from_port         = var.sqlserver_port
  to_port           = var.sqlserver_port
}

resource "aws_vpc_security_group_egress_rule" "dms_to_lakebase_postgres" {
  security_group_id = aws_security_group.dms.id
  description       = "Lakebase Postgres via NAT"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = var.lakebase_port
  to_port           = var.lakebase_port
}

resource "aws_vpc_security_group_egress_rule" "dms_to_aws_apis" {
  security_group_id = aws_security_group.dms.id
  description       = "AWS APIs for Secrets Manager and CloudWatch Logs"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_dms_replication_subnet_group" "x3" {
  replication_subnet_group_id          = "${var.name_prefix}-x3"
  replication_subnet_group_description = "Private subnets for X3 AWS DMS"
  subnet_ids                           = data.terraform_remote_state.shared_network.outputs.private_subnet_ids

  depends_on = [data.aws_iam_role.dms_vpc]
}

resource "aws_dms_replication_instance" "x3" {
  replication_instance_id     = "${var.name_prefix}-x3"
  replication_instance_class  = var.dms_instance_class
  engine_version              = var.dms_engine_version
  allocated_storage           = 50
  publicly_accessible         = false
  multi_az                    = false
  auto_minor_version_upgrade  = false
  apply_immediately           = true
  replication_subnet_group_id = aws_dms_replication_subnet_group.x3.id
  vpc_security_group_ids      = [aws_security_group.dms.id]

  depends_on = [
    aws_iam_role_policy_attachment.dms_cloudwatch_logs,
    aws_iam_role_policy.dms_secrets,
  ]
}

resource "aws_dms_endpoint" "source_sqlserver" {
  endpoint_id                     = "${var.name_prefix}-x3-source-sqlserver"
  endpoint_type                   = "source"
  engine_name                     = "sqlserver"
  database_name                   = var.source_database_name
  ssl_mode                        = "none"
  extra_connection_attributes     = "safeguardPolicy=RELY_ON_SQL_SERVER_REPLICATION_AGENT"
  secrets_manager_access_role_arn = aws_iam_role.dms_secrets.arn
  secrets_manager_arn             = data.aws_secretsmanager_secret.sqlserver.arn
}

resource "aws_dms_endpoint" "target_lakebase" {
  endpoint_id                     = "${var.name_prefix}-x3-target-lakebase"
  endpoint_type                   = "target"
  engine_name                     = "postgres"
  database_name                   = var.lakebase_database_name
  ssl_mode                        = "require"
  secrets_manager_access_role_arn = aws_iam_role.dms_secrets.arn
  secrets_manager_arn             = data.aws_secretsmanager_secret.lakebase.arn
}

resource "aws_dms_replication_task" "tasks" {
  for_each = local.task_variants

  replication_task_id      = each.value.task_id
  migration_type           = "cdc"
  replication_instance_arn = aws_dms_replication_instance.x3.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source_sqlserver.endpoint_arn
  target_endpoint_arn      = aws_dms_endpoint.target_lakebase.endpoint_arn
  table_mappings           = local.task_table_mappings
  replication_task_settings = jsonencode(merge(local.task_settings_base, {
    TargetMetadata = merge(local.task_settings_base.TargetMetadata, {
      BatchApplyEnabled = each.value.batch_apply_enabled
    })
    ChangeProcessingTuning = each.value.change_processing_tuning
  }))
  start_replication_task = false
}
