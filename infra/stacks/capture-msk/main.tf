locals {
  # Contract tags (docs/02 §2). "Owner" (capitalised) is required by the sandbox
  # account's Cloud Custodian, which deletes resources without it.
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "capture-msk"
    managed_by   = "terraform"
    component    = "capture-msk"
  }
  tags_iam = { for k, v in local.tags : k => v if k != "owner" }

  name = "${var.name_prefix}-msk"

  net             = data.terraform_remote_state.shared.outputs
  vpc_id          = local.net.vpc_id
  private_subnets = local.net.private_subnet_ids
}

data "aws_caller_identity" "current" {}

# Stack shared-network (infra/aws), owned by the foundation task. Read-only here.
data "terraform_remote_state" "shared" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "shared-network/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}

data "aws_vpc" "bench" {
  id = local.vpc_id
}
