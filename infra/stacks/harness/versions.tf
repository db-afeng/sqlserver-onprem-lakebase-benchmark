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

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = {
      project      = "sqllb-bench"
      owner        = var.owner
      architecture = "harness"
      managed_by   = "terraform"
    }
  }
}
