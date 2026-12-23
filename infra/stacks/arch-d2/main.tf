# Arch D2 network path (docs/01 §1 "Serverless LFC (D2)"):
#   LFC serverless -> NCC private endpoint -> VPC endpoint service (shared stack)
#   -> internal NLB :1433 -> IP target 172.28.0.10 -> Mesh node -> tunnel -> SQL Server.
# Recipe: https://docs.databricks.com/aws/en/security/network/serverless-network-security/pl-to-internal-network
#
# This stack OWNS the account-level NCC sqllb-bench-ncc (contract §8). It only
# reads the shared-network stack (endpoint service) and never changes it; the
# connection acceptance below is a separate AWS object on that service.

locals {
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "d2"
    managed_by   = "terraform"
    component    = "arch-d2"
  }

  shared                 = data.terraform_remote_state.shared_network.outputs
  endpoint_service_name  = local.shared.sqlserver_endpoint_service_name
  endpoint_service_id    = local.shared.sqlserver_endpoint_service_id
  databricks_custom_tags = { project = "sqllb-bench", architecture = "d2" }
}

data "terraform_remote_state" "shared_network" {
  backend = "s3"
  config = {
    bucket  = "sqllb-bench-tfstate-332745928618"
    key     = "shared-network/terraform.tfstate"
    region  = "us-west-2"
    profile = var.aws_profile
  }
}

resource "databricks_mws_network_connectivity_config" "this" {
  provider = databricks.account
  name     = var.ncc_name
  region   = var.region
}

resource "databricks_mws_ncc_private_endpoint_rule" "sqlserver" {
  provider                       = databricks.account
  network_connectivity_config_id = databricks_mws_network_connectivity_config.this.network_connectivity_config_id
  endpoint_service               = local.endpoint_service_name
  domain_names                   = [var.sqlserver_domain]
}

# The shared endpoint service has acceptance_required = true. Databricks
# creates the interface endpoint asynchronously (vpc_endpoint_id is empty at
# create time, so aws_vpc_endpoint_connection_accepter can't be wired to it in
# one apply). accept-and-wait.sh waits for the endpoint, accepts it with
# `aws ec2 accept-vpc-endpoint-connections` while it is pendingAcceptance, then
# waits for the rule to reach ESTABLISHED. Idempotent; re-runs only if the
# rule is replaced.
resource "terraform_data" "pe_established" {
  triggers_replace = [databricks_mws_ncc_private_endpoint_rule.sqlserver.rule_id]

  provisioner "local-exec" {
    command = "${path.module}/accept-and-wait.sh"
    environment = {
      NCC_ID              = databricks_mws_network_connectivity_config.this.network_connectivity_config_id
      RULE_ID             = databricks_mws_ncc_private_endpoint_rule.sqlserver.rule_id
      ENDPOINT_SERVICE_ID = local.endpoint_service_id
      ACCOUNT_PROFILE     = var.databricks_account_profile
      AWS_PROFILE_BENCH   = var.aws_profile
      AWS_REGION_BENCH    = var.region
      TIMEOUT_S           = tostring(var.pe_established_timeout_s)
    }
  }
}

resource "databricks_mws_ncc_binding" "workspace" {
  provider                       = databricks.account
  network_connectivity_config_id = databricks_mws_network_connectivity_config.this.network_connectivity_config_id
  workspace_id                   = var.workspace_id

  depends_on = [terraform_data.pe_established]
}
