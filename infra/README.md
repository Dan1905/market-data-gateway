# infra: the AWS setup as code

Everything the gateway needs in AWS, which was first built by hand in the console
(`deploy/README.md`), written down as Terraform:

| Resource | Name | Why it exists |
|---|---|---|
| EC2 instance | `market-data-gateway` | t3.micro, Ubuntu 24.04, IMDSv2 only, hop limit 2 |
| Security group | (adopted: `launch-wizard-1`) | Inbound 80 and 443 only. Port 22 is refused by validation |
| IAM role + instance profile | `mdg-instance` | Lets the SSM agent receive deploy commands; optionally CloudWatch metrics |
| OIDC provider | `token.actions.githubusercontent.com` | GitHub signs in with a short-lived token, no stored keys |
| IAM role | `mdg-github-deploy` | Assumable only by this repo's `production` deploy job; may run a command on this one instance |
| IAM user | `mdg-laptop` | For `tools/ec2ctl`: describe, and start/stop this one instance |

Not managed here: the access key of `mdg-laptop` (its secret would land in the state file),
the GitHub secrets and variables, DuckDNS, and what runs *on* the instance (Docker, the
compose stack, the DuckDNS timer). A freshly built instance is plain Ubuntu; continue with
`deploy/EC2-QUICKSTART.md` from the swap and Docker steps.

## Adopting the resources that already exist (once)

Terraform reads the existing resources and records them in its state ("import"). Nothing is
created or deleted, and the first apply should change nothing.

**1. Credentials.** `mdg-laptop` cannot do this on purpose: it may only start and stop the
instance. Sign in with an identity that can read and write IAM and EC2, ideally short-lived
(`aws sso login --profile <admin-profile>` with IAM Identity Center), and point Terraform at
it with `export AWS_PROFILE=<admin-profile>`.

**2. Values.** In `infra/`, `cp terraform.tfvars.example terraform.tfvars` (gitignored) and fill in:

| Variable | Where to find it |
|---|---|
| `existing_instance_id` | EC2 → Instances |
| `existing_security_group_id` | EC2 → the instance → Security tab |
| `ssh_key_name` | EC2 → the instance → Details → Key pair name (`null` if none) |
| `root_volume_size_gib` | EC2 → the instance → Storage tab |
| `github_oidc_subject` | the exact `sub` in the trust policy of `mdg-github-deploy` |

**3. Plan, and read all of it.**

```bash
terraform init
terraform plan
```

The goal is `Plan: 10 to import, 0 to add, 0 to change, 0 to destroy.` Then:

- **Any `destroy` or `must be replaced`: stop, do not apply.** Something in `terraform.tfvars`
  does not match the real resource (usually `ssh_key_name`); the line marked
  `# forces replacement` says which. Fix the value and plan again.
- **`update in-place`:** read each `~` line. It means the console setup differs from the
  written-down one; decide which is right, and change the variable if the console is.
- **`10 to import` and nothing else:** go on.

**4. Apply.** `terraform apply`, check the plan it shows again, answer `yes`. Then
`terraform plan` should say `No changes`.

From then on `terraform.tfstate` (gitignored) is the record of what Terraform manages; keep a
copy somewhere safe. If it is ever lost, nothing breaks: set `import_existing = true` and
adopt again.

## Day-to-day

Change a `.tf` file or a variable → `terraform plan` → read → `terraform apply`. Examples:

- `cloudwatch_metrics = true` adds the namespace-limited `PutMetricData` policy (deploy/README.md §5b).
- A new subject in `github_oidc_subject` (e.g. after renaming the repository).

## Tests

```bash
terraform fmt -check -recursive && terraform validate && terraform test
```

`terraform test` uses Terraform's mock provider: it needs no credentials and never calls AWS,
so CI runs it on every push (`ci.yml`, job *Terraform checks*). It checks that only 80/443
are open, that IMDSv2 and hop limit 2 are set, that the GitHub trust policy is `StringEquals`
on the exact production subject, that the deploy and laptop policies name only this instance,
that CloudWatch access is off unless enabled and limited to its namespace, and that port 22, a
wildcard subject and a pull-request subject are all refused.

The import path was tested against [moto](https://github.com/getmoto/moto) (a local AWS
emulator) on a Docker network with no internet: a fake account seeded the way the console
leaves things (`launch-wizard-1`, a key pair, pretty-printed policy JSON) was adopted with
10 imports and no replacements, and a second plan was empty. An empty fake account was also
built from scratch (10 created), and its second plan was empty too.
