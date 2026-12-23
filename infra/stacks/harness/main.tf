# Probe harness infrastructure: the probe agent runs as an ECS Fargate task in the benchmark VPC's private
# subnets (SQL Server via the Mesh route, Lakebase + AWS APIs via the NAT gateway). The Mac launches one task per
# run with ecs:RunTask and coordinates it through an S3 session prefix (see harness/README.md).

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

data "aws_ecr_image" "harness" {
  count           = var.pin_image_digest ? 1 : 0
  repository_name = aws_ecr_repository.harness.name
  image_tag       = var.image_tag
}

locals {
  image = (var.pin_image_digest
    ? "${aws_ecr_repository.harness.repository_url}@${data.aws_ecr_image.harness[0].image_digest}"
  : "${aws_ecr_repository.harness.repository_url}:${var.image_tag}")
  account_id     = data.aws_caller_identity.current.account_id
  vpc_id         = data.terraform_remote_state.shared.outputs.vpc_id
  subnet_ids     = data.terraform_remote_state.shared.outputs.private_subnet_ids
  container_name = "probe"
  name           = "${var.name_prefix}-harness"
  log_group_name = "/ecs/${var.name_prefix}/harness"
}

# ----------------------------------------------------------------------------------------- image ---

resource "aws_ecr_repository" "harness" {
  name                 = local.name
  image_tag_mutability = "MUTABLE" # :latest moves; runs record the immutable git SHA they used
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "harness" {
  repository = aws_ecr_repository.harness.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 20 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 20 }
      action       = { type = "expire" }
    }]
  })
}

# ------------------------------------------------------------------------------ sessions / results ---

resource "aws_s3_bucket" "results" {
  bucket        = "${local.name}-${local.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "results" {
  bucket                  = aws_s3_bucket.results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    id     = "expire-sessions"
    status = "Enabled"
    filter {
      prefix = "sessions/"
    }
    expiration {
      days = var.session_expiry_days
    }
  }
}

# ------------------------------------------------------------------------------------------ ECS ---

resource "aws_ecs_cluster" "bench" {
  name = var.name_prefix # "sqllb-bench"; other ECS-based archs may run their services here too

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_cloudwatch_log_group" "harness" {
  name              = local.log_group_name
  retention_in_days = var.log_retention_days
}

resource "aws_security_group" "harness" {
  name        = local.name
  description = "Probe agent: no ingress; egress to SQL Server (Mesh route), Lakebase and AWS APIs"
  vpc_id      = local.vpc_id
  tags        = { Name = local.name }
}

resource "aws_vpc_security_group_egress_rule" "sqlserver" {
  security_group_id = aws_security_group.harness.id
  description       = "SQL Server on the Mac via the Mesh node route"
  ip_protocol       = "tcp"
  from_port         = 1433
  to_port           = 1433
  cidr_ipv4         = var.onprem_cidr
}

resource "aws_vpc_security_group_egress_rule" "postgres" {
  security_group_id = aws_security_group.harness.id
  description       = "Lakebase Postgres (public endpoint via NAT)"
  ip_protocol       = "tcp"
  from_port         = 5432
  to_port           = 5432
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "https" {
  security_group_id = aws_security_group.harness.id
  description       = "AWS APIs (S3, Secrets Manager, ECR, CloudWatch Logs) via NAT"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

# ------------------------------------------------------------------------------------------ IAM ---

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

resource "aws_iam_role" "task" {
  provider           = aws.iam
  name               = "${local.name}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task" {
  statement {
    sid       = "ReadBenchSecrets"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = ["arn:aws:secretsmanager:${var.region}:${local.account_id}:secret:${var.name_prefix}/*"]
  }
  statement {
    sid       = "SessionObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.results.arn}/*"]
  }
  statement {
    sid       = "SessionList"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.results.arn]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.harness.arn}:*"]
  }
}

resource "aws_iam_role_policy" "task" {
  provider = aws.iam
  name     = "${local.name}-task"
  role     = aws_iam_role.task.id
  policy   = data.aws_iam_policy_document.task.json
}

# ---------------------------------------------------------------------------------- task definition ---

resource "aws_ecs_task_definition" "harness" {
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

  container_definitions = jsonencode([{
    name      = local.container_name
    image     = local.image # by digest (contract §9); re-apply after scripts/build-push.sh to pick up a new build
    essential = true
    command   = ["--help"] # overridden per run: ["agent", "--session-uri", "s3://..."] or ["smoke", ...]
    environment = [
      { name = "AWS_REGION", value = var.region },
      { name = "AWS_DEFAULT_REGION", value = var.region },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.harness.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "probe"
      }
    }
    readonlyRootFilesystem = false
    user                   = "10001"
  }])
}
