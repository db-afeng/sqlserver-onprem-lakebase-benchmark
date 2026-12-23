output "vpc_id" {
  value = aws_vpc.main.id
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "private_route_table_id" {
  value = aws_route_table.private.id
}

output "nat_egress_ip" {
  description = "Stable egress IP for Lakebase / workspace IP access lists."
  value       = aws_eip.nat.public_ip
}

output "mesh_instance_id" {
  description = "Connect with: aws ssm start-session --target <id>"
  value       = aws_instance.mesh.id
}

output "mesh_private_ip" {
  value = aws_instance.mesh.private_ip
}

output "sqlserver_nlb_dns" {
  value = aws_lb.sqlserver.dns_name
}

output "sqlserver_endpoint_service_name" {
  description = "Use in the Databricks NCC private endpoint rule."
  value       = aws_vpc_endpoint_service.sqlserver.service_name
}

output "sqlserver_endpoint_service_id" {
  value = aws_vpc_endpoint_service.sqlserver.id
}

output "workspace_peering_id" {
  value = try(aws_vpc_peering_connection.workspace[0].id, null)
}
