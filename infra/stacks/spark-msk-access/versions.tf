terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = ">= 1.80, < 2.0"
    }
  }

  # Shared S3 backend (docs/02-execution-contract.md §1). Never keep local state in a worktree.
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "spark-msk-access/terraform.tfstate"
    region       = "us-west-2"
    profile      = "aws-sandbox-field-eng_databricks-sandbox-admin"
    encrypt      = true
    use_lockfile = true
  }
}

# Every resource in this stack is IAM, and IAM tag keys are case-insensitive, so
# "owner" and "Owner" would collide. Only the capitalised Owner tag is set (Cloud
# Custodian checks for it).
provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags_iam
  }
}

provider "databricks" {
  profile = var.databricks_profile
}
