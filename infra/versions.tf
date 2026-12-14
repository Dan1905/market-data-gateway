terraform {
  # 1.7: import blocks with for_each, which is what lets the same code adopt the
  # console-made resources once and later build a fresh account with no imports at all.
  required_version = ">= 1.7"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # State stays on the machine that runs Terraform (terraform.tfstate, gitignored). It holds
  # no secrets: nothing here creates an access key or a password. For a team it would move
  # to an S3 backend with locking; for one person and one instance a local file is enough.
}

provider "aws" {
  region = var.region
}
