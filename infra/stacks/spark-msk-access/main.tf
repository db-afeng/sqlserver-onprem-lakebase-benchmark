# Shared Spark -> MSK access for the G1 Spark apply engines (D3 RTM, D4 micro-batch):
# an EC2 instance profile that Databricks classic compute in workspace lakebase-sqlserver
# launches with, allowed to read the capture topics over MSK IAM auth (port 9098, VPC
# peering pcx-0f25729c2774e4bcb). Owned by the D3 task; D4 reuses it unchanged.
locals {
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "shared"
    managed_by   = "terraform"
    component    = "spark-msk-access"
  }
  tags_iam = { for k, v in local.tags : k => v if k != "owner" }

  capture     = data.terraform_remote_state.capture.outputs
  cluster_arn = local.capture.msk_cluster_arn
  # arn:aws:kafka:<region>:<acct>:cluster/<name>/<uuid> -> the topic/group ARN prefixes.
  topic_arn_prefix = replace(local.cluster_arn, ":cluster/", ":topic/")
  group_arn_prefix = replace(local.cluster_arn, ":cluster/", ":group/")

  kafka_options = {
    "kafka.bootstrap.servers"                  = local.capture.bootstrap_brokers_iam
    "kafka.security.protocol"                  = "SASL_SSL"
    "kafka.sasl.mechanism"                     = "AWS_MSK_IAM"
    "kafka.sasl.jaas.config"                   = "shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;"
    "kafka.sasl.client.callback.handler.class" = "shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler"
  }
}

data "aws_caller_identity" "current" {}

data "terraform_remote_state" "capture" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "capture-msk/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}

data "aws_iam_policy_document" "ec2_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "spark_msk" {
  name               = var.name
  description        = "Databricks classic compute (workspace lakebase-sqlserver) reading the sqllb-bench MSK capture topics (D3/D4)"
  assume_role_policy = data.aws_iam_policy_document.ec2_trust.json
}

# MSK IAM access control (identity-based): connect + describe the cluster, read the capture
# topics, and use consumer groups (Spark's Kafka source uses its own generated group ids).
data "aws_iam_policy_document" "msk_read" {
  statement {
    sid       = "Cluster"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [local.cluster_arn]
  }
  statement {
    sid       = "ReadCaptureTopics"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = [for p in var.topic_patterns : "${local.topic_arn_prefix}/${p}"]
  }
  statement {
    sid       = "ConsumerGroups"
    actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
    resources = ["${local.group_arn_prefix}/*"]
  }
}

resource "aws_iam_role_policy" "msk_read" {
  name   = "msk-read-capture-topics"
  role   = aws_iam_role.spark_msk.id
  policy = data.aws_iam_policy_document.msk_read.json
}

resource "aws_iam_instance_profile" "spark_msk" {
  name = var.name
  role = aws_iam_role.spark_msk.name
}

# Databricks launches clusters through the workspace's cross-account role, which must be
# allowed to pass this role to EC2. That role belongs to the workspace's own Terraform; this
# adds a separate, narrowly scoped inline policy (only this role ARN) and owns nothing else.
data "aws_iam_policy_document" "pass_role" {
  statement {
    sid       = "PassSqllbBenchSparkMskRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.spark_msk.arn]
  }
}

resource "aws_iam_role_policy" "cross_account_pass_role" {
  name   = "sqllb-bench-passrole-spark-msk"
  role   = var.workspace_cross_account_role_name
  policy = data.aws_iam_policy_document.pass_role.json
}

resource "databricks_instance_profile" "spark_msk" {
  instance_profile_arn = aws_iam_instance_profile.spark_msk.arn
  iam_role_arn         = aws_iam_role.spark_msk.arn
  # Validation dry-runs an EC2 launch with the profile, so the PassRole grant must exist first.
  depends_on = [aws_iam_role_policy.cross_account_pass_role, aws_iam_role_policy.msk_read]
}

# Non-admin identities need an explicit grant to launch compute with the profile.
data "databricks_service_principal" "sp" {
  for_each       = toset(var.service_principal_application_ids)
  application_id = each.value
}

resource "databricks_service_principal_role" "spark_msk" {
  for_each             = data.databricks_service_principal.sp
  service_principal_id = each.value.id
  role                 = databricks_instance_profile.spark_msk.id
}
