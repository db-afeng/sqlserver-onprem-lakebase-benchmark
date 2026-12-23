# Cloudflare Mesh node (formerly WARP Connector): routes VPC traffic for the
# "on-prem" Docker network (172.28.0.0/24) through Cloudflare to the
# onprem-sqlserver tunnel. Enrollment token is read from SSM at boot; the
# instance waits for the parameter, so infra can be applied before the token exists.
#
# Known exception to "no secrets on argv" (docs/02 §1): warp-cli 2026.9 takes the
# enrollment token only as a positional argument (`warp-cli connector new <TOKEN>`;
# `--help` lists no stdin/file option, and Cloudflare documents no MDM key for
# Mesh/connector tokens). The token is therefore on that one process's argv for
# the second or so the enrollment takes, on this single-purpose relay. It runs
# once per instance (marker /var/lib/sqllb-mesh-enrolled); later boots only
# `warp-cli connect`. The token itself is long-lived. To rotate it, delete and
# recreate the node (scripts/cloudflare/README.md). Revisit when warp-cli gains
# a non-argv option. Changing the user-data template replaces this instance.

data "aws_ssm_parameter" "ubuntu_2404_amd64" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

data "aws_caller_identity" "current" {}

resource "aws_security_group" "mesh" {
  name        = "${var.name_prefix}-mesh-node"
  description = "Cloudflare Mesh node: accepts forwarded traffic from the VPC; outbound to Cloudflare"
  vpc_id      = aws_vpc.main.id
  tags        = { Name = "${var.name_prefix}-mesh-node" }
}

resource "aws_vpc_security_group_ingress_rule" "mesh_from_vpc" {
  security_group_id = aws_security_group.mesh.id
  description       = "Traffic from VPC hosts to be forwarded to on-prem"
  cidr_ipv4         = var.vpc_cidr
  ip_protocol       = "-1"
}

resource "aws_vpc_security_group_egress_rule" "mesh_all" {
  security_group_id = aws_security_group.mesh.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_iam_role" "mesh" {
  provider = aws.iam
  name     = "${var.name_prefix}-mesh-node"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "mesh_ssm_core" {
  provider   = aws.iam
  role       = aws_iam_role.mesh.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "mesh_token" {
  provider = aws.iam
  name     = "read-mesh-token"
  role     = aws_iam_role.mesh.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["ssm:GetParameter"]
      Resource = "arn:aws:ssm:${var.region}:${data.aws_caller_identity.current.account_id}:parameter${var.mesh_token_ssm_parameter}"
    }]
  })
}

# Path diagnostics from the relay (docs/02 §5 step 3: SELECT 1 through the Mesh
# route) read the capture login from Secrets Manager on the instance, so the
# password never travels in SSM command parameters.
resource "aws_iam_role_policy" "mesh_diag_secret" {
  provider = aws.iam
  name     = "read-bench-reader-secret"
  role     = aws_iam_role.mesh.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = "arn:aws:secretsmanager:${var.region}:${data.aws_caller_identity.current.account_id}:secret:${var.diag_secret_name}-*"
    }]
  })
}

resource "aws_iam_instance_profile" "mesh" {
  provider = aws.iam
  name     = "${var.name_prefix}-mesh-node"
  role     = aws_iam_role.mesh.name
}

resource "aws_instance" "mesh" {
  ami                         = data.aws_ssm_parameter.ubuntu_2404_amd64.value
  instance_type               = var.mesh_instance_type
  subnet_id                   = aws_subnet.public[0].id
  associate_public_ip_address = true
  source_dest_check           = false # required to forward traffic for other hosts
  vpc_security_group_ids      = [aws_security_group.mesh.id]
  iam_instance_profile        = aws_iam_instance_profile.mesh.name

  user_data = templatefile("${path.module}/templates/mesh_node_user_data.sh.tftpl", {
    region      = var.region
    token_param = var.mesh_token_ssm_parameter
  })
  user_data_replace_on_change = true

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 20
    encrypted   = true
  }

  lifecycle {
    ignore_changes = [ami] # don't replace the relay when Canonical publishes a new AMI
  }

  tags = { Name = "${var.name_prefix}-mesh-node", component = "mesh-relay" }
}
