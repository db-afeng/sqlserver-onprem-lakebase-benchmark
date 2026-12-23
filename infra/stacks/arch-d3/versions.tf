terraform {
  required_version = ">= 1.9"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = ">= 1.80, < 2.0"
    }
  }

  # Shared S3 backend (docs/02-execution-contract.md §1). Never keep local state in a worktree.
  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "arch-d3/terraform.tfstate"
    region       = "us-west-2"
    profile      = "aws-sandbox-field-eng_databricks-sandbox-admin"
    encrypt      = true
    use_lockfile = true
  }
}

# Run with DATABRICKS_WORKSPACE_ID unset (env -u DATABRICKS_WORKSPACE_ID terraform ...): a stray
# value in the environment overrides the profile's workspace_id and the provider refuses to start.
provider "databricks" {
  profile = var.databricks_profile
}
