data "aws_vpc" "default" {
  default = true
}

resource "aws_security_group" "gateway" {
  name        = var.name
  description = "market-data-gateway: HTTP and HTTPS to Caddy only"
  vpc_id      = data.aws_vpc.default.id

  dynamic "ingress" {
    for_each = var.public_ports
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = ["0.0.0.0/0"]
    }
  }

  # Outbound is open: the gateway dials three exchanges, GHCR, DuckDNS and AWS endpoints.
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  lifecycle {
    # A group made by the console wizard is called launch-wizard-N, and AWS cannot rename a
    # security group or change its description: Terraform would delete and recreate it,
    # which detaches it from the running instance. Adopted groups keep their old name.
    ignore_changes = [name, description]
  }
}
