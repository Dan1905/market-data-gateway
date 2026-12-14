# Adopting what was built by hand in the console. With import_existing = true, the first
# plan reads these resources from AWS and lists them under "to import" instead of
# "to add". After that first apply they are in the state and these blocks do nothing.
# With import_existing = false (the default) a fresh account gets everything created.

locals {
  adopt = var.import_existing ? toset(["existing"]) : toset([])
}

import {
  for_each = local.adopt
  to       = aws_instance.gateway
  id       = var.existing_instance_id
}

import {
  for_each = local.adopt
  to       = aws_security_group.gateway
  id       = var.existing_security_group_id
}

import {
  for_each = local.adopt
  to       = aws_iam_role.instance
  id       = "mdg-instance"
}

import {
  for_each = local.adopt
  to       = aws_iam_role_policy_attachment.instance_ssm
  id       = "mdg-instance/arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

import {
  for_each = local.adopt
  to       = aws_iam_instance_profile.instance
  id       = "mdg-instance"
}

import {
  for_each = local.adopt
  to       = aws_iam_openid_connect_provider.github
  id       = "arn:aws:iam::${local.account_id}:oidc-provider/${local.github_token}"
}

import {
  for_each = local.adopt
  to       = aws_iam_role.github_deploy
  id       = "mdg-github-deploy"
}

import {
  for_each = local.adopt
  to       = aws_iam_role_policy.github_deploy
  id       = "mdg-github-deploy:ssm-deploy"
}

import {
  for_each = local.adopt
  to       = aws_iam_user.laptop
  id       = var.laptop_user_name
}

import {
  for_each = local.adopt
  to       = aws_iam_user_policy.laptop
  id       = "${var.laptop_user_name}:ec2ctl"
}
