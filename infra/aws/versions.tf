terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }

  # Shared S3 backend (docs/02-execution-contract.md §1). The bucket is created
  # by scripts/tfstate-bucket.sh; never keep local state in a worktree.
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "shared-network/terraform.tfstate"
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
# resources use this alias, which keeps only "Owner" (equal to "owner" in IAM).
provider "aws" {
  alias   = "iam"
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.tags_iam
  }
}
