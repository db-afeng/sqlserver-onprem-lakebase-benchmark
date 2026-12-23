terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }

  backend "s3" {
    bucket       = "sqllb-bench-tfstate-332745928618"
    key          = "arch-x2/terraform.tfstate"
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

provider "aws" {
  alias   = "iam"
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = local.iam_tags
  }
}
