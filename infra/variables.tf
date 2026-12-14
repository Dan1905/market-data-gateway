variable "region" {
  description = "AWS region the instance runs in."
  type        = string
  default     = "eu-north-1"
}

variable "name" {
  description = "Name tag of the instance, and the name of a security group created from scratch."
  type        = string
  default     = "market-data-gateway"
}

variable "instance_type" {
  description = "t3.micro (1 GB) is what the stack's memory limits are sized for."
  type        = string
  default     = "t3.micro"
}

variable "root_volume_size_gib" {
  description = "Root disk. 16 GiB leaves room for images and a day of topic data; 30 GB is the legacy free tier's cap."
  type        = number
  default     = 16

  validation {
    condition     = var.root_volume_size_gib >= 8 && var.root_volume_size_gib <= 30
    error_message = "Use 8-30 GiB: below 8 Ubuntu does not fit, above 30 leaves the free tier."
  }
}

variable "public_ports" {
  description = "Inbound TCP ports open to the internet. Only Caddy listens publicly, on 80 and 443."
  type        = list(number)
  default     = [80, 443]

  validation {
    condition     = !contains(var.public_ports, 22)
    error_message = "Port 22 stays closed: deploys go through Systems Manager, and so does a shell."
  }
}

variable "ssh_key_name" {
  description = "EC2 key pair to attach. Nothing needs one (Session Manager gives a shell); set it only to match an existing instance that has one, because changing it replaces the instance."
  type        = string
  default     = null
}

variable "github_oidc_subject" {
  description = "Exact `sub` of the GitHub token allowed to deploy, e.g. repo:<owner>@<owner-id>/<repo>@<repo-id>:environment:production. Copy it from CloudTrail (deploy/README.md)."
  type        = string

  validation {
    condition     = startswith(var.github_oidc_subject, "repo:") && endswith(var.github_oidc_subject, ":environment:production") && !strcontains(var.github_oidc_subject, "*")
    error_message = "Must be the exact subject of the production environment, with no wildcards: repo:<owner>/<repo>:environment:production (or the form with numeric IDs)."
  }
}

variable "cloudwatch_metrics" {
  description = "Let the instance publish the gateway's alarm metrics to CloudWatch (namespace MarketDataGateway only). Also set CLOUDWATCH_ENABLED=true in the instance's .env."
  type        = bool
  default     = false
}

variable "laptop_user_name" {
  description = "IAM user that tools/ec2ctl signs in as. Terraform manages the user and its policy, never its access key."
  type        = string
  default     = "mdg-laptop"
}

# --- Adopting resources that were created in the console ---------------------------------

variable "import_existing" {
  description = "true once, to adopt the resources already in the account instead of creating new ones. Needs the two IDs below."
  type        = bool
  default     = false
}

variable "existing_instance_id" {
  description = "ID of the running instance (i-...), used only when import_existing is true."
  type        = string
  default     = null
}

variable "existing_security_group_id" {
  description = "ID of the instance's security group (sg-...), used only when import_existing is true."
  type        = string
  default     = null
}
