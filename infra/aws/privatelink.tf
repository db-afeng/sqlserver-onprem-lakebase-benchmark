# D2 path: Databricks serverless (NCC private endpoint) -> VPC endpoint service
# -> internal NLB :1433 -> IP target 172.28.0.10 (outside the VPC, AZ "all")
# -> private route table -> Mesh node -> Cloudflare -> onprem-sqlserver tunnel.
# Per https://docs.databricks.com/aws/en/security/network/serverless-network-security/pl-to-internal-network

resource "aws_security_group" "nlb" {
  name        = "${var.name_prefix}-sqlserver-nlb"
  description = "Internal NLB fronting on-prem SQL Server"
  vpc_id      = aws_vpc.main.id
  tags        = { Name = "${var.name_prefix}-sqlserver-nlb" }
}

resource "aws_vpc_security_group_ingress_rule" "nlb_1433_vpc" {
  security_group_id = aws_security_group.nlb.id
  description       = "TDS from VPC hosts (PrivateLink traffic is not filtered; enforcement is off)"
  cidr_ipv4         = var.vpc_cidr
  from_port         = 1433
  to_port           = 1433
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "nlb_to_onprem" {
  security_group_id = aws_security_group.nlb.id
  description       = "Forward and health-check to on-prem SQL Server"
  cidr_ipv4         = var.onprem_cidr
  from_port         = 1433
  to_port           = 1433
  ip_protocol       = "tcp"
}

resource "aws_lb" "sqlserver" {
  name                             = "${var.name_prefix}-sqlserver"
  internal                         = true
  load_balancer_type               = "network"
  subnets                          = aws_subnet.private[*].id
  security_groups                  = [aws_security_group.nlb.id]
  enable_cross_zone_load_balancing = true

  # Databricks docs: "Enforce inbound rules on PrivateLink traffic" = Off
  enforce_security_group_inbound_rules_on_private_link_traffic = "off"

  tags = { component = "d2-privatelink" }
}

resource "aws_lb_target_group" "sqlserver" {
  name                 = "${var.name_prefix}-sqlserver"
  port                 = 1433
  protocol             = "TCP"
  target_type          = "ip"
  vpc_id               = aws_vpc.main.id
  deregistration_delay = 30

  health_check {
    protocol            = "TCP"
    port                = "1433"
    interval            = 30
    healthy_threshold   = 3
    unhealthy_threshold = 3
  }

  tags = { component = "d2-privatelink" }
}

resource "aws_lb_target_group_attachment" "sqlserver" {
  target_group_arn  = aws_lb_target_group.sqlserver.arn
  target_id         = var.sqlserver_ip
  port              = 1433
  availability_zone = "all" # IP outside the VPC CIDR
}

resource "aws_lb_listener" "sqlserver" {
  load_balancer_arn        = aws_lb.sqlserver.arn
  port                     = 1433
  protocol                 = "TCP"
  tcp_idle_timeout_seconds = 3600 # long-lived CDC sessions

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.sqlserver.arn
  }
}

resource "aws_vpc_endpoint_service" "sqlserver" {
  acceptance_required        = true
  network_load_balancer_arns = [aws_lb.sqlserver.arn]
  allowed_principals         = [var.databricks_privatelink_principal]
  tags                       = { Name = "${var.name_prefix}-sqlserver-endpoint-service", component = "d2-privatelink" }
}
