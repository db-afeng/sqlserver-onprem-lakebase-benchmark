locals {
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "x1"
    managed_by   = "terraform"
    component    = "arch-x1"
  }
  tags_iam = { for k, v in local.tags : k => v if k != "owner" }

  capture = data.terraform_remote_state.capture.outputs
  # Written by archs/x1/lakebase.sh setup (non-secret metadata only).
  lakebase = jsondecode(file(var.lakebase_outputs_file))

  secret_arn_prefix = "arn:aws:secretsmanager:${var.region}:${data.aws_caller_identity.current.account_id}:secret"
}

data "aws_caller_identity" "current" {}

# Stack capture-msk (this repo, infra/stacks/capture-msk): MSK, topics, plugins.
data "terraform_remote_state" "capture" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "capture-msk/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}
