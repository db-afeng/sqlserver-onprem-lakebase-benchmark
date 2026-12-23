terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = ">= 1.149.0, < 2.0"
    }
  }

  # Shared S3 backend (docs/02-execution-contract.md §1).
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "arch-d2/terraform.tfstate"
    region       = "us-west-2"
    profile      = "aws-sandbox-field-eng_databricks-sandbox-admin"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  # The sandbox account's Cloud Custodian deletes resources without a
  # capitalised Owner tag, so both spellings are set (contract §2 + addendum).
  default_tags {
    tags = local.tags
  }
}

# Account-level provider: NCC, private endpoint rule, workspace binding.
provider "databricks" {
  alias   = "account"
  profile = var.databricks_account_profile
}

# Workspace-level provider: UC schemas.
provider "databricks" {
  alias   = "workspace"
  profile = var.databricks_workspace_profile
}
