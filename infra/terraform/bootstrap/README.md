<!--
  infra/terraform/bootstrap/README.md — created by `engineering-automation scaffold
  create-project`. This root provisions the CI/CD OIDC roles the main stack's own CI/CD
  pipeline (.github/workflows/ci.yml) assumes -- it is applied once, by a human admin
  with their own AWS credentials, not by CI.
-->

# kpi_lakehouse -- CI/CD bootstrap

This Terraform root provisions, per environment (`dev` and `prod`), three IAM roles GitHub
Actions assumes via OIDC (no long-lived AWS keys are ever stored in the repo): a read-only
`plan` role, a `deploy` role scoped to the environment's GitHub Environment, and a `scripts`
role that uploads to the scripts bucket, starts an extract's run for the manual extract
workflow, in `prod` starts a load's run when a deployment deletes or moves it and, in `dev`, replaces the dev run's seed and starts and stops the jobs. It also creates the environment's permissions
boundary, which every role of the main stack carries, so it must be applied before the main
stack. In `prod` only, it also creates the account's GitHub OIDC provider and the CloudTrail
trail used in alerting and observability; `dev` reads the provider `prod` created. With
`owns_account_resources = true`, `prod` also creates the account's billing export: a bucket
`billing-export-<account id>-<region>` that AWS writes the account's billing line items to every
day, and the table `billing.cost_and_usage` over it, for Athena. Query it in the Athena
workgroup `billing`, which keeps each query's result under `athena-results/` in that bucket for 7
days.
It is applied once per environment, each with its own Terraform state, separate from the main
stack's -- the `deploy` role it creates is what applies the main stack, so it must never be
created by the stack it applies.

## One-time setup

1. From the project root (the directory holding `pyproject.toml`, not this one), create
   the GitHub repository and connect this project to it, but don't push yet:

   ```bash
   git init -b main
   git add .
   git commit -m "Initial scaffold"
   gh repo create <owner>/<repo> --private --source=. --remote=origin
   ```

   Push (`git push -u origin main`) only after step 6.
   Every push and pull request runs `.github/workflows/ci.yml`, and its jobs that assume an
   AWS role fail until the roles and the GitHub settings below exist.
2. Make sure the Terraform state bucket `kpi-lakehouse-tfstate` (the `--tfstate-bucket`
   given to `scaffold create-project`) exists in `eu-central-1`.
   Neither this root nor the main stack creates it: both store their state in it, per
   environment, under `kpi_lakehouse/<env>/bootstrap/terraform.tfstate` and
   `kpi_lakehouse/<env>/terraform.tfstate`, so it must exist before the first `terraform init`. One bucket can serve every data
   product. If it doesn't exist yet, create it as an admin, with versioning on so an
   earlier state can be recovered:

   ```bash
   aws s3api create-bucket --bucket kpi-lakehouse-tfstate \
     --region eu-central-1 \
     --create-bucket-configuration LocationConstraint=eu-central-1
   aws s3api put-bucket-versioning --bucket kpi-lakehouse-tfstate \
     --versioning-configuration Status=Enabled
   aws s3api put-public-access-block --bucket kpi-lakehouse-tfstate \
     --public-access-block-configuration \
     BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
   ```

   The bucket name is written into `providers.tf` here and in `infra/terraform`, and into
   `tfstate_bucket` in `variables.tf`, which scopes the CI roles' state access. To use a
   different bucket, change all three.
3. Have the real GitHub `<owner>/<repo>` at hand -- `github_repo` has no default, and
   every role's trust policy is meaningless without it. Also have a GitHub token with admin
   rights on the repository, in the `GITHUB_TOKEN` environment variable: the bootstrap writes
   the repository's CI settings with Terraform's GitHub provider (step 5). A fine-grained token
   for the one repository needs the repository permissions Administration, Environments,
   Secrets and Variables (read and write). The token isn't stored in the state; the role
   ARNs it writes into the secrets are.
4. Apply as an admin, with your own AWS credentials, once per environment, `prod` first:
   `dev` reads the OIDC provider `prod` creates. This needs Terraform 1.10 or later
   (`terraform version`): both roots lock their state with the S3 backend's `use_lockfile`,
   which earlier versions reject, and CI installs the same version. The state key is given
   at `init`, since a backend block can't read variables, and `environment` has no default.

   `prod`'s apply also names the GitHub user who approves each deploy to `prod`, and whether
   this data product owns the account's billing export: `true` for the first data product in
   the account, `false` for any other, whose apply would otherwise fail on the existing export.

   The billing export, the tag activation CI runs after each deploy to `prod`, and any query of
   the billing data need the account's root user to have turned on **IAM user and role access
   to Billing information** (Account settings), once per account.

   **A repository set up before this bootstrap wrote its settings** (step 5) keeps some by-hand
   versions, which clash with Terraform's. Before `prod`'s apply, delete the repository variable
   `AWS_REGION`: the apply creates it again, and GitHub creates a variable only under a name not
   yet taken. A `prod` Environment made by hand, and the repository secret `AWS_PLAN_ROLE_ARN`,
   are simply taken over.

   ```bash
   cd infra/terraform/bootstrap
   export GITHUB_TOKEN=<token>
   terraform init -reconfigure -backend-config="key=kpi_lakehouse/prod/bootstrap/terraform.tfstate"
   terraform apply -var 'github_repo=<owner>/<repo>' -var 'environment=prod' -var 'prod_reviewer=<user>' -var 'owns_account_resources=true'
   terraform init -reconfigure -backend-config="key=kpi_lakehouse/dev/bootstrap/terraform.tfstate"
   terraform apply -var 'github_repo=<owner>/<repo>' -var 'environment=dev'
   ```

   In such a repository, after both applies, delete the repository secrets
   `AWS_DEPLOY_ROLE_ARN` and `AWS_SCRIPTS_ROLE_ARN`: their values now live in each Environment,
   and GitHub's documentation doesn't say which value a job gets when a name exists at both
   levels.
5. The applies write the repository's CI settings; nothing is set by hand except step 6:

   | Setting | Written by | Holds |
   | --- | --- | --- |
   | GitHub Environment `prod` | `prod`'s apply | your required review (`prod_reviewer`); only `main` may use it |
   | GitHub Environment `dev` | `dev`'s apply | pull-request runs, and runs on `main` (the manual extract workflow), may use it |
   | Environment secrets `AWS_DEPLOY_ROLE_ARN`, `AWS_SCRIPTS_ROLE_ARN` | each environment's apply | that environment's roles |
   | Repository secret `AWS_PLAN_ROLE_ARN` | `prod`'s apply | `prod`'s read-only plan role, for the pull request's plan |
   | Repository variable `AWS_REGION` | `prod`'s apply | `aws_region`, the region CI assumes its roles in |
   | Ruleset `main` | `prod`'s apply | changes only through a pull request whose `quality` and `dev-run` checks passed, branch up to date; no force push or deletion |

   The required review, not the trust policy alone, is what pauses a deploy to `prod` for
   approval; the trust policy only ensures `prod`'s roles can't be assumed by a job that
   isn't bound to the `prod` Environment.
6. Add the repository **secrets** `ALERT_EMAIL` and `COST_ALERT_EMAIL` (Settings → Secrets
   and variables → Actions): the addresses subscribed to `prod`'s alert topic and to its cost
   topic (budget and cost anomaly alerts), each as a JSON list, e.g. `["you@example.com"]`.
   They stay out of the bootstrap's Terraform, whose state would hold them, and out of the
   public repository. Then push.

## Re-applying

Only needed when a role's permissions or trust conditions change (e.g. renaming the
repo, adding a new managed resource type to the main stack, such as the Glue triggers
or the Glue Data Catalog databases and tables the `deploy` role manages), or when the
permissions boundary must allow something new. Re-apply each environment as in step 4: `init`
with its key, then `apply` with its `environment`. Routine deploys never touch this root.

That includes a new database user in `src/kpi_lakehouse/source_servers.yaml`: a server's first
entry for an environment, or a new `user` in one. Each apply reads that file from your checkout,
and the environment's boundary lets a role log in to a database only as the users it names
there, so an extract logging in as a user the last apply didn't see fails at its first run.
Apply the environment from a checkout that holds the change before its extracts run; the plan
shows the user being added to the boundary.

The same holds for a new database user in `src/kpi_lakehouse/destination_servers.yaml`, the
login the loads of an environment write with: apply the environment before its loads run. The
plan stops, before any IAM changes, when one user is named in both files for an environment,
since a load's login writes and no extract may log in as it, and when an environment's loads
share a login with another environment's extracts or loads.

A new `cluster` in either file needs it too. This root creates the security group the environment's
Glue connection uses for that cluster, and the inbound rule that admits it on the cluster's own
security group (`database_access.tf`), so nothing is added in the console. Whoever applies it must
be allowed to change that group. Until then, the main stack's plan stops and names the cluster.

What is deployed keeps its way in, whatever the files say: this root reads the clusters and logins of
the running extracts and loads from the main stack's state, in the same state bucket. So you can apply it
from a branch that moves a load, and the load runs on in the old place until the merge, when its old table
is dropped there. The first apply after the deployment takes the old group, rule and login away; until then
they stay, unused.

## Notes

- **Every trust policy accepts both forms GitHub uses to name the repository.** Depending
  on the repo's OIDC settings, GitHub's token names it `repo:<owner>/<repo>` or, in its
  immutable form, `repo:<owner>@<owner id>/<repo>@<repo id>` (newer repositories default
  to the latter; `gh api repos/<owner>/<repo>/actions/oidc/customization/sub` shows which).
  Both are built from `github_repo`, the ids matched by wildcards, so either works with no
  other input. A bootstrap applied before this accepted only the first form, and CI's
  `Configure AWS credentials` step failed with `Not authorized to perform
  sts:AssumeRoleWithWebIdentity` in a repository using the second; re-apply it.
- **The GitHub OIDC provider is account-wide.** AWS allows only one provider for
  `token.actions.githubusercontent.com` per account, so if your account already has one
  (another data product bootstrapped first), `prod`'s first `apply` fails with
  `EntityAlreadyExists`. Import the existing provider into `prod`'s state before applying,
  from this directory after `init` with `prod`'s key. The command looks up your AWS account
  id with `aws sts get-caller-identity`, so you must be signed in to the AWS CLI, with the
  same account and credentials you apply with. `dev` only reads the provider and needs no
  import:

  ```bash
  terraform import -var 'github_repo=<owner>/<repo>' -var 'environment=prod' -var 'prod_reviewer=<user>' -var 'owns_account_resources=true' 'aws_iam_openid_connect_provider.github[0]' "arn:aws:iam::$(aws sts get-caller-identity --query Account --output text):oidc-provider/token.actions.githubusercontent.com"
  ```

## Teardown

Removing these identities is `terraform destroy` in this directory, once per environment,
`dev` first, since `dev` reads the OIDC provider `prod`'s destroy deletes. Run it with the
**same admin credentials** you applied with -- the `deploy` role is scoped to the main stack
and cannot delete IAM roles or the OIDC provider, so CI can never tear this down.

```bash
cd infra/terraform/bootstrap
terraform init -reconfigure -backend-config="key=kpi_lakehouse/dev/bootstrap/terraform.tfstate"
terraform destroy -var 'github_repo=<owner>/<repo>' -var 'environment=dev'
terraform init -reconfigure -backend-config="key=kpi_lakehouse/prod/bootstrap/terraform.tfstate"
terraform destroy -var 'github_repo=<owner>/<repo>' -var 'environment=prod' -var 'prod_reviewer=<user>' -var 'owns_account_resources=true'
```

Before running it:

1. **Destroy the main stack first if you are decommissioning the product.** The `deploy`
   role is the identity that applies `infra/terraform`; once it is gone, nothing can
   manage that stack through CI. Tear down the environment's main stack (or confirm you
   still hold admin credentials for it) before destroying its roles. Its roles also carry
   the permissions boundary this root creates.
2. **The OIDC provider is account-wide.** `prod`'s `destroy` deletes
   `aws_iam_openid_connect_provider.github[0]`, and AWS allows only one
   `token.actions.githubusercontent.com` provider per account. If any other repository or
   data product assumes roles through it, remove it from `prod`'s state first so it is left
   in place:

   ```bash
   terraform state rm 'aws_iam_openid_connect_provider.github[0]'
   terraform destroy -var 'github_repo=<owner>/<repo>' -var 'environment=prod' -var 'prod_reviewer=<user>' -var 'owns_account_resources=true'
   ```

3. **The billing export is account-wide.** With `owns_account_resources = true`, `prod`'s
   `destroy` deletes the account's billing export, the `billing` table and the `billing`
   workgroup, which every data product in the account uses. The bucket must be empty first, or
   the destroy fails on it.
4. **The GitHub settings go with it.** Each `destroy` deletes its Environment and that
   Environment's secrets, and `prod`'s also the repository secret `AWS_PLAN_ROLE_ARN`, the
   variable `AWS_REGION` and the ruleset on `main`. `GITHUB_TOKEN` must be set, as for the
   applies. `ALERT_EMAIL` and `COST_ALERT_EMAIL`, set by hand, stay until you delete them.

Terraform detaches each role's managed policy and deletes it in order, so no manual
cleanup of the policies is required.
