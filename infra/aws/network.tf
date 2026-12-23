locals {
  # Contract tags (docs/02-execution-contract.md §2). "Owner" (capitalised) is
  # also set because the sandbox account's Cloud Custodian policy keys on it and
  # marks resources without it for deletion.
  tags = {
    project      = "sqllb-bench"
    owner        = var.owner
    Owner        = var.owner
    architecture = "shared"
    managed_by   = "terraform"
    component    = "shared-network"
  }
  tags_iam = { for k, v in local.tags : k => v if k != "owner" }

  public_cidrs  = [for i, _ in var.azs : cidrsubnet(var.vpc_cidr, 8, i)]     # 10.20.0-2.0/24
  private_cidrs = [for i, _ in var.azs : cidrsubnet(var.vpc_cidr, 4, i + 1)] # 10.20.16/32/48.0/20
}

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${var.name_prefix}-vpc" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${var.name_prefix}-igw" }
}

resource "aws_subnet" "public" {
  count                   = length(var.azs)
  vpc_id                  = aws_vpc.main.id
  cidr_block              = local.public_cidrs[count.index]
  availability_zone       = var.azs[count.index]
  map_public_ip_on_launch = false
  tags                    = { Name = "${var.name_prefix}-public-${var.azs[count.index]}", tier = "public" }
}

resource "aws_subnet" "private" {
  count             = length(var.azs)
  vpc_id            = aws_vpc.main.id
  cidr_block        = local.private_cidrs[count.index]
  availability_zone = var.azs[count.index]
  tags              = { Name = "${var.name_prefix}-private-${var.azs[count.index]}", tier = "private" }
}

# One NAT gateway => one stable egress IP (for Lakebase IP ACLs if they get enabled).
resource "aws_eip" "nat" {
  domain = "vpc"
  tags   = { Name = "${var.name_prefix}-nat-eip" }
}

resource "aws_nat_gateway" "main" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id
  tags          = { Name = "${var.name_prefix}-nat" }
  depends_on    = [aws_internet_gateway.main]
}

# ---------------------------------------------------------------- public ---

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${var.name_prefix}-public-rt" }
}

resource "aws_route" "public_default" {
  route_table_id         = aws_route_table.public.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.main.id
}

resource "aws_route_table_association" "public" {
  count          = length(var.azs)
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

# --------------------------------------------------------------- private ---

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${var.name_prefix}-private-rt" }
}

resource "aws_route" "private_default" {
  route_table_id         = aws_route_table.private.id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.main.id
}

# "On-prem" Docker network -> Cloudflare Mesh node -> Cloudflare -> onprem-sqlserver tunnel.
resource "aws_route" "private_onprem" {
  route_table_id         = aws_route_table.private.id
  destination_cidr_block = var.onprem_cidr
  network_interface_id   = aws_instance.mesh.primary_network_interface_id
}

# Return path for Mesh virtual IPs (Cloudflare Mesh best-practice for cloud VPCs).
resource "aws_route" "private_mesh_cgnat" {
  route_table_id         = aws_route_table.private.id
  destination_cidr_block = var.mesh_cgnat_cidr
  network_interface_id   = aws_instance.mesh.primary_network_interface_id
}

resource "aws_route_table_association" "private" {
  count          = length(var.azs)
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}
