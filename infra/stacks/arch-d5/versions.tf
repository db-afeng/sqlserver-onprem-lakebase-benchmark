terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }

  # Shared S3 backend (docs/02-execution-contract.md §1), one key per stack.
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "arch-d5/terraform.tfstate"
    region       = "us-west-2"
    profile      = "aws-sandbox-field-eng_databricks-sandbox-admin"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags
  }
}

# IAM tag keys are case-insensitive, so "owner" and "Owner" collide there. IAM
# resources use this alias, which keeps only "Owner" (same pattern as infra/aws).
provider "aws" {
  alias   = "iam"
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags_iam
  }
}
