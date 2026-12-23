output "ncc_id" {
  value = databricks_mws_network_connectivity_config.this.network_connectivity_config_id
}

output "ncc_name" {
  value = databricks_mws_network_connectivity_config.this.name
}

output "private_endpoint_rule_id" {
  value = databricks_mws_ncc_private_endpoint_rule.sqlserver.rule_id
}

output "vpc_endpoint_id" {
  description = "Databricks-side interface endpoint on the shared endpoint service."
  value       = databricks_mws_ncc_private_endpoint_rule.sqlserver.vpc_endpoint_id
}

output "endpoint_service_name" {
  value = local.endpoint_service_name
}

output "sqlserver_domain" {
  description = "Host for the UC connection; serverless resolves it to the private endpoint."
  value       = var.sqlserver_domain
}

output "workspace_id" {
  value = databricks_mws_ncc_binding.workspace.workspace_id
}

output "uc_catalog" {
  value = var.uc_catalog
}

output "uc_schema" {
  value = databricks_schema.d2.name
}

output "uc_staging_schema" {
  value = databricks_schema.d2_staging.name
}
