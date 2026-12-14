output "instance_id" {
  description = "For MDG_INSTANCE_ID (ec2ctl) and the EC2_INSTANCE_ID repository variable."
  value       = aws_instance.gateway.id
}

output "public_ip" {
  description = "Changes on every stop/start; the instance repoints DuckDNS itself (deploy/duckdns-update.sh)."
  value       = aws_instance.gateway.public_ip
}

output "security_group_id" {
  value = aws_security_group.gateway.id
}

output "deploy_role_arn" {
  description = "For the AWS_DEPLOY_ROLE_ARN repository secret."
  value       = aws_iam_role.github_deploy.arn
}
