# Offline checks of the security rules this configuration exists to enforce. The mock
# provider answers every AWS call with made-up values, so this needs no credentials and
# never reaches AWS: CI runs it on every push.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
}

variables {
  github_oidc_subject = "repo:example@1/market-data-gateway@2:environment:production"
}

run "only_caddy_is_public" {
  assert {
    condition     = toset([for r in aws_security_group.gateway.ingress : r.from_port]) == toset([80, 443])
    error_message = "Only 80 and 443 may be open inbound."
  }
}

run "instance_metadata_needs_tokens_and_reaches_containers" {
  assert {
    condition     = aws_instance.gateway.metadata_options[0].http_tokens == "required"
    error_message = "IMDSv1 must stay off."
  }
  assert {
    condition     = aws_instance.gateway.metadata_options[0].http_put_response_hop_limit == 2
    error_message = "Hop limit 2, or the gateway container cannot get the instance role's credentials."
  }
}

run "github_can_assume_the_deploy_role_from_production_only" {
  assert {
    condition = jsondecode(aws_iam_role.github_deploy.assume_role_policy).Statement[0].Condition == {
      StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = "repo:example@1/market-data-gateway@2:environment:production"
      }
    }
    error_message = "Trust must be StringEquals on the audience and the exact subject, nothing looser."
  }
}

run "deploy_role_can_only_run_commands_on_this_instance" {
  assert {
    condition = toset(jsondecode(aws_iam_role_policy.github_deploy.policy).Statement[0].Resource) == toset([
      aws_instance.gateway.arn,
      "arn:aws:ssm:eu-north-1::document/AWS-RunShellScript",
    ])
    error_message = "ssm:SendCommand must be limited to this instance and the shell-script document."
  }
}

run "laptop_can_only_start_and_stop_this_instance" {
  assert {
    condition     = jsondecode(aws_iam_user_policy.laptop.policy).Statement[1].Resource == aws_instance.gateway.arn
    error_message = "Start/stop must be limited to this instance."
  }
}

run "cloudwatch_is_off_by_default" {
  command = plan
  assert {
    condition     = length(aws_iam_role_policy.instance_cloudwatch) == 0
    error_message = "The instance may not publish metrics unless cloudwatch_metrics is set."
  }
}

run "cloudwatch_is_limited_to_the_gateway_namespace" {
  command = plan
  variables {
    cloudwatch_metrics = true
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.instance_cloudwatch[0].policy).Statement[0].Condition.StringEquals["cloudwatch:namespace"] == "MarketDataGateway"
    error_message = "PutMetricData must be limited to the MarketDataGateway namespace."
  }
}

run "port_22_is_refused" {
  command = plan
  variables {
    public_ports = [22, 80, 443]
  }
  expect_failures = [var.public_ports]
}

run "wildcard_subject_is_refused" {
  command = plan
  variables {
    github_oidc_subject = "repo:example/*:environment:production"
  }
  expect_failures = [var.github_oidc_subject]
}

run "pull_request_subject_is_refused" {
  command = plan
  variables {
    github_oidc_subject = "repo:example/market-data-gateway:pull_request"
  }
  expect_failures = [var.github_oidc_subject]
}
