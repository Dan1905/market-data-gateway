data "aws_caller_identity" "current" {}

locals {
  account_id   = data.aws_caller_identity.current.account_id
  github_token = "token.actions.githubusercontent.com"
}

# --- The instance's own role: lets the SSM agent receive deploy commands ----------------

resource "aws_iam_role" "instance" {
  name        = "mdg-instance"
  description = "Allows EC2 instances to call AWS services on your behalf."

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "instance_ssm" {
  role       = aws_iam_role.instance.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "instance" {
  name = aws_iam_role.instance.name
  role = aws_iam_role.instance.name
}

# PutMetricData cannot be limited to a resource, so it is limited to the gateway's namespace.
resource "aws_iam_role_policy" "instance_cloudwatch" {
  count = var.cloudwatch_metrics ? 1 : 0

  name = "cloudwatch-metrics"
  role = aws_iam_role.instance.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "cloudwatch:PutMetricData"
      Resource  = "*"
      Condition = { StringEquals = { "cloudwatch:namespace" = "MarketDataGateway" } }
    }]
  })
}

# --- GitHub Actions: signs in with a short-lived OIDC token, no stored AWS keys ----------

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://${local.github_token}"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "github_deploy" {
  name = "mdg-github-deploy"

  # StringEquals on the exact subject, never StringLike with a wildcard: only this
  # repository's production deploy job can assume the role.
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "${local.github_token}:aud" = "sts.amazonaws.com"
          "${local.github_token}:sub" = var.github_oidc_subject
        }
      }
    }]
  })
}

# The deploy job may run a shell command on this one instance, and read the result. Nothing else.
resource "aws_iam_role_policy" "github_deploy" {
  name = "ssm-deploy"
  role = aws_iam_role.github_deploy.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = "ssm:SendCommand"
        Resource = [
          aws_instance.gateway.arn,
          "arn:aws:ssm:${var.region}::document/AWS-RunShellScript",
        ]
      },
      {
        # GetCommandInvocation has no resource type to narrow it to.
        Effect   = "Allow"
        Action   = "ssm:GetCommandInvocation"
        Resource = "*"
      },
    ]
  })
}

# --- The laptop: tools/ec2ctl starts, stops and inspects the instance -------------------

resource "aws_iam_user" "laptop" {
  name = var.laptop_user_name
}

# Deliberately no aws_iam_access_key: its secret would be written into the state file.
# Create the key in the console and keep it in ~/.aws/credentials only.
resource "aws_iam_user_policy" "laptop" {
  name = "ec2ctl"
  user = aws_iam_user.laptop.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        # Describe cannot be limited to one instance.
        Effect   = "Allow"
        Action   = "ec2:DescribeInstances"
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["ec2:StartInstances", "ec2:StopInstances"]
        Resource = aws_instance.gateway.arn
      },
    ]
  })
}
