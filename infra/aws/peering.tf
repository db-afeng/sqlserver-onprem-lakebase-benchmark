# D3/D4: Databricks classic compute (workspace VPC 10.28.0.0/16) -> MSK in the
# benchmark VPC. On by default (enable_workspace_peering = true since
# 2026-12-23). The workspace route table belongs to another Terraform stack,
# whose next apply may strip aws_route.workspace_to_bench; check it with
# scripts/peering-check.sh and repair with --fix (README "Workspace peering").

resource "aws_vpc_peering_connection" "workspace" {
  count       = var.enable_workspace_peering ? 1 : 0
  vpc_id      = aws_vpc.main.id
  peer_vpc_id = var.workspace_vpc_id
  auto_accept = true
  tags        = { Name = "${var.name_prefix}-to-workspace" }

  # Resolve the other VPC's public DNS hostnames to private IPs across the peering.
  requester {
    allow_remote_vpc_dns_resolution = true
  }
  accepter {
    allow_remote_vpc_dns_resolution = true
  }
}

resource "aws_route" "private_to_workspace" {
  count                     = var.enable_workspace_peering ? 1 : 0
  route_table_id            = aws_route_table.private.id
  destination_cidr_block    = var.workspace_vpc_cidr
  vpc_peering_connection_id = aws_vpc_peering_connection.workspace[0].id
}

resource "aws_route" "workspace_to_bench" {
  count                     = var.enable_workspace_peering ? 1 : 0
  route_table_id            = var.workspace_private_route_table_id
  destination_cidr_block    = var.vpc_cidr
  vpc_peering_connection_id = aws_vpc_peering_connection.workspace[0].id
}
