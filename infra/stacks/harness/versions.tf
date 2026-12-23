terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }

  # Contract §1: S3 backend, native S3 locking. Never keep local state in a worktree.
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "harness/terraform.tfstate"
    region       = "us-west-2"
    profile      = "aws-sandbox-field-eng_databricks-sandbox-admin"
    encrypt      = true
    use_lockfile = true
  }
}

# Contract tags (docs/02-execution-contract.md §2). "Owner" (capitalised) is also set because the account's Cloud
# Custodian policy marks S3 buckets (and more) without it for deletion within the hour.
locals {
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "harness"
    managed_by   = "terraform"
  }
  # IAM tag keys are case-insensitive, so "owner" and "Owner" collide there; keep only "Owner" for IAM.
  tags_iam = { for k, v in local.tags : k => v if k != "owner" }
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags
  }
}

provider "aws" {
  alias   = "iam"
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags_iam
  }
}
