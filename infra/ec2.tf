# Newest Ubuntu 24.04 LTS from Canonical's own account (099720109477), so a fresh build never
# picks up a look-alike image someone else published.
data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"]

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
}

resource "aws_instance" "gateway" {
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.instance_type
  key_name               = var.ssh_key_name
  vpc_security_group_ids = [aws_security_group.gateway.id]
  iam_instance_profile   = aws_iam_instance_profile.instance.name

  # IMDSv2 only. Hop limit 2 because the gateway runs in a container, one network hop
  # further from the metadata service than the host; with 1 the AWS SDK finds no credentials.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_size_gib
  }

  tags = {
    Name = var.name
  }

  lifecycle {
    # Canonical publishes a new image every few weeks. Without this, each one would show up
    # as "replace the instance", i.e. a new server with an empty disk.
    ignore_changes = [ami]
  }
}
