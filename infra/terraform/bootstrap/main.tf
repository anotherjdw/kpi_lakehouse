# main.tf -- CI/CD identities for kpi_lakehouse, the account's CloudTrail trail and billing export,
# provisioned as code. Creates the GitHub OIDC provider and three least-privilege roles the data
# product's GitHub Actions workflow assumes: plan (read-only), deploy
# (apply the main stack), and scripts (upload artifacts). See README.md.

data "aws_caller_identity" "current" {}

locals {
  name_prefix = "${var.data_product}-${var.environment}"

  # S3 bucket names allow only lowercase letters, digits and hyphens, so buckets use this form
  # of name_prefix, as in the main stack; IAM roles and Glue jobs keep name_prefix itself.
  bucket_prefix = replace(lower(local.name_prefix), "_", "-")

  # github_repo in GitHub's immutable subject format, repo:<owner>@<owner id>/<repo>@<repo id>,
  # with the ids as wildcards. Repositories use this format or the plain owner/repo one,
  # depending on their OIDC settings, so every trust policy accepts both.
  github_repo_immutable = "${split("/", var.github_repo)[0]}@*/${split("/", var.github_repo)[1]}@*"

  scripts_bucket = var.scripts_bucket_name != "" ? var.scripts_bucket_name : "${local.bucket_prefix}-scripts"

  # State objects for this environment of the data product (its main stack's key and
  # this bootstrap root's key both live under <data_product>/<environment>/), including
  # their ".tflock" lock objects created by the S3-native backend lock.
  state_bucket_arn  = "arn:aws:s3:::${var.tfstate_bucket}"
  state_objects_arn = "arn:aws:s3:::${var.tfstate_bucket}/${var.data_product}/${var.environment}/*"

  # The account's shared resources, the GitHub OIDC provider and the CloudTrail trail, exist
  # once per account: prod's bootstrap creates them, dev's reads the provider and leaves the
  # trail alone (environments spec R1).
  is_prod                  = var.environment == "prod"
  github_oidc_provider_arn = local.is_prod ? aws_iam_openid_connect_provider.github[0].arn : data.aws_iam_openid_connect_provider.github[0].arn

  # Main-stack resources, scoped by the shared name prefix.
  account_id        = data.aws_caller_identity.current.account_id
  project_role      = "arn:aws:iam::${local.account_id}:role/${local.name_prefix}-*"
  project_policy    = "arn:aws:iam::${local.account_id}:policy/${local.name_prefix}-*"
  project_buckets   = "arn:aws:s3:::${local.bucket_prefix}-*"
  project_jobs      = "arn:aws:glue:*:${local.account_id}:job/${local.name_prefix}-*"
  project_triggers  = "arn:aws:glue:*:${local.account_id}:trigger/${local.name_prefix}-*"
  project_workflows = "arn:aws:glue:*:${local.account_id}:workflow/${local.name_prefix}-*"
  project_topics    = "arn:aws:sns:*:${local.account_id}:${local.name_prefix}-*"
  project_rules     = "arn:aws:events:*:${local.account_id}:rule/${local.name_prefix}-*"
  project_alarms    = "arn:aws:cloudwatch:*:${local.account_id}:alarm:${local.name_prefix}-*"

  # The environment's own Glue log groups, <prefix>/output and <prefix>/error, which every job
  # writes to through --custom-logGroup-prefix (modules/finops in the main stack). The
  # missed-success metric filters read the output group.
  glue_log_groups       = "arn:aws:logs:*:${local.account_id}:log-group:/aws-glue/${local.name_prefix}/*"
  glue_output_log_group = "arn:aws:logs:*:${local.account_id}:log-group:/aws-glue/${local.name_prefix}/output"

  # The project's budget and its anomaly monitor and subscription: one for dev and prod together,
  # created by prod's main stack (cost_alerts_enabled). A budget's name starts with the data
  # product's name; Cost Explorer's monitors and subscriptions carry its DataProduct tag.
  project_budgets = "arn:aws:budgets::${local.account_id}:budget/${var.data_product}-*"

  # The account's billing export, created by the first data product's prod bootstrap
  # (owns_account_resources). Its names hold no project prefix: it is for the whole account.
  owns_billing_export = local.is_prod && var.owns_account_resources == true
  billing_bucket      = "billing-export-${local.account_id}-${var.aws_region}"
  billing_export_name = "cost-and-usage"
  billing_prefix      = "exports"

  # Where the billing workgroup's queries write their results, in the same bucket.
  athena_results_prefix = "athena-results"

  # The Glue extracts' connections (modules/extract in the main stack), one per database cluster,
  # named <prefix>-extract-<cluster>: NETWORK connections, which hold no password.
  extract_connections = "arn:aws:glue:*:${local.account_id}:connection/${local.name_prefix}-extract-*"
  extract_jobs        = "arn:aws:glue:*:${local.account_id}:job/${local.name_prefix}-extract-*"

  # The database users this environment's extracts log in as: every `user` under this environment
  # in source_servers.yaml, read when an admin applies this root. The boundary lets a role log in
  # as these users only, so a branch that names another user gets no login until an admin applies
  # this root again. An environment with no user has no extracts, and its boundary allows them
  # nothing.
  source_servers = yamldecode(file("${path.module}/../../../src/kpi_lakehouse/source_servers.yaml")).servers
  extract_db_users = sort(distinct(flatten([
    for name, server in local.source_servers : [
      for environment, entry in server.environments : entry.user if environment == var.environment
    ]
  ])))
  has_extracts = length(local.extract_db_users) > 0
  other_extract_db_users = sort(distinct(flatten([
    for name, server in local.source_servers : [
      # An unfinished entry of another environment is that environment's plan to refuse.
      for environment, entry in server.environments : compact([try(entry.user, null)])
      if environment != var.environment
    ]
  ])))

  # The database users this environment's loads log in as: every `user` under this environment
  # in destination_servers.yaml, read beside source_servers.yaml when an admin applies this
  # root. The boundary lets a role log in as these users too, and the load role's own policy
  # names only these. A load's login writes, so it must never also be an extract's login, or
  # the extract role could log in as a writer: the boundary's precondition refuses a user named
  # in both files.
  # The boundary's database logins name each user with a wildcard for the cluster, so no
  # environment may name a load login another environment names either, nor give its loads a
  # login another environment's extracts use, and every user must be a plain database user
  # name, with no IAM wildcard in it: the boundary's preconditions refuse anything else before
  # IAM changes. A file this reading can't take, whatever its shape, reads
  # as no users here, and the precondition refuses it too.
  destination_servers_file = "${path.module}/../../../src/kpi_lakehouse/destination_servers.yaml"
  destination_servers_doc = try(yamldecode(
    fileexists(local.destination_servers_file) ? file(local.destination_servers_file) : "servers: {}"
  ), null)
  # Each environment's load users, null when any part of the file isn't the shape read here,
  # inside the one try, so that Terraform's own error never comes before the precondition's.
  load_db_users_by_environment = try({
    for environment in distinct(flatten([
      for name, server in local.destination_servers_doc.servers : keys(server.environments)
    ])) :
    environment => sort(distinct([
      for name, server in local.destination_servers_doc.servers :
      tostring(server.environments[environment].user) if contains(keys(server.environments), environment)
    ]))
  }, null)
  destination_servers_ok = (
    can(keys(local.destination_servers_doc.servers)) && local.load_db_users_by_environment != null
  )
  load_db_users = local.destination_servers_ok ? lookup(local.load_db_users_by_environment, var.environment, []) : []
  other_load_db_users = local.destination_servers_ok ? sort(distinct(flatten([
    for environment, users in local.load_db_users_by_environment : users if environment != var.environment
  ]))) : []
  has_loads       = length(local.load_db_users) > 0
  shared_db_users = sort(setintersection(local.extract_db_users, local.load_db_users))
  borrowed_db_users = sort(setintersection(
    concat(local.extract_db_users, local.load_db_users), local.other_load_db_users
  ))
  # The other direction, which only this environment's plan sees when it is planned alone.
  exposed_db_users = sort(setintersection(local.load_db_users, local.other_extract_db_users))

  # The schemas' keep lists, which the main stack's Terraform writes into the scripts bucket
  # (modules/load): the tables of every load into each schema.
  load_keep_lists = "arn:aws:s3:::${local.scripts_bucket}/_load_keep/*"

  # The CI roles themselves, which this root manages. The deploy role's IAM permissions cover
  # every role named with the prefix, so without a deny it could rewrite its own policy.
  cicd_roles = "arn:aws:iam::${local.account_id}:role/${local.name_prefix}-cicd-*"

  # The permissions boundary of every role the main stack creates in this environment
  # (aws_iam_policy.boundary below). Its name holds -cicd- so that the deny on this root's
  # own IAM covers it too; modules/iam in the main stack builds the same ARN from the name.
  boundary_name = "${local.name_prefix}-cicd-boundary"
  boundary_arn  = "arn:aws:iam::${local.account_id}:policy/${local.boundary_name}"
  cicd_policies = "arn:aws:iam::${local.account_id}:policy/${local.name_prefix}-cicd-*"

  # The log group EventBridge writes the raw bucket's new-object events to, for the
  # missed-landing alarms.
  landings_log_group = "arn:aws:logs:*:${local.account_id}:log-group:/aws/events/${local.name_prefix}-landings"

  # Catalog names hold no hyphens: a layer's database is named after its bucket with
  # "-" turned into "_" (modules/catalog in the main stack).
  catalog_prefix    = replace(local.bucket_prefix, "-", "_")
  project_catalog   = "arn:aws:glue:*:${local.account_id}:catalog"
  project_databases = "arn:aws:glue:*:${local.account_id}:database/${local.catalog_prefix}_*"
  project_tables    = "arn:aws:glue:*:${local.account_id}:table/${local.catalog_prefix}_*/*"
  project_functions = "arn:aws:glue:*:${local.account_id}:userDefinedFunction/${local.catalog_prefix}_*/*"

  # The account's CloudTrail trail and its bucket. The names hold no project prefix,
  # they are for the whole account, and the deploy role's bucket permissions (local.project_buckets)
  # must not reach its bucket.
  trail_name   = "management-events"
  trail_arn    = "arn:aws:cloudtrail:${var.aws_region}:${local.account_id}:trail/${local.trail_name}"
  trail_bucket = "cloudtrail-${local.account_id}-${var.aws_region}"
}

# ---------------------------------------------------------------------------
# GitHub OIDC provider
# ---------------------------------------------------------------------------

data "tls_certificate" "github" {
  count = local.is_prod ? 1 : 0

  url = "https://token.actions.githubusercontent.com/.well-known/openid-configuration"
}

resource "aws_iam_openid_connect_provider" "github" {
  count = local.is_prod ? 1 : 0

  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [data.tls_certificate.github[0].certificates[0].sha1_fingerprint]
}

# dev reads the provider prod created, instead of importing it into a second state.
data "aws_iam_openid_connect_provider" "github" {
  count = local.is_prod ? 0 : 1

  url = "https://token.actions.githubusercontent.com"
}

# ---------------------------------------------------------------------------
# Trust policies -- who may assume each role, scoped to var.github_repo
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "plan_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [local.github_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values = concat(
        [
          "repo:${var.github_repo}:environment:${var.environment}",
          "repo:${local.github_repo_immutable}:environment:${var.environment}",
        ],
        # prod's plan also runs, read-only, on pull requests, outside any Environment.
        local.is_prod ? [
          "repo:${var.github_repo}:pull_request",
          "repo:${local.github_repo_immutable}:pull_request",
        ] : [],
      )
    }
  }
}

data "aws_iam_policy_document" "deploy_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [local.github_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    # Only a job bound to the "${var.environment}" Environment can assume deploy.
    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "repo:${var.github_repo}:environment:${var.environment}",
        "repo:${local.github_repo_immutable}:environment:${var.environment}",
      ]
    }
  }
}

data "aws_iam_policy_document" "scripts_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [local.github_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "repo:${var.github_repo}:environment:${var.environment}",
        "repo:${local.github_repo_immutable}:environment:${var.environment}",
      ]
    }
  }
}

# ---------------------------------------------------------------------------
# Permission policies
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "plan_permissions" {
  statement {
    sid    = "ReadOnlyManagedServices"
    effect = "Allow"
    actions = [
      "s3:Get*",
      "s3:List*",
      "iam:Get*",
      "iam:List*",
      "glue:Get*",
      "glue:List*",
      "glue:BatchGet*",
      "sns:Get*",
      "sns:List*",
      "events:Describe*",
      "events:List*",
      "cloudwatch:Describe*",
      "cloudwatch:List*",
      "logs:Describe*",
      "logs:ListTags*",
    ]
    resources = ["*"]
  }

  # A plan reads the state and never writes it.
  statement {
    sid       = "TerraformStateRead"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [local.state_objects_arn]
  }

  # use_lockfile makes the state lock an S3 conditional write of <key>.tflock beside the
  # state, so plan needs object write/delete on the lock files alone to acquire and release it.
  statement {
    sid       = "TerraformStateLock"
    effect    = "Allow"
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = ["${local.state_objects_arn}.tflock"]
  }

  statement {
    sid       = "TerraformStateBucketList"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.state_bucket_arn]
  }

  # Read-only means settings, never data. This role is assumed from any branch: prod's on
  # pull requests, dev's by any job bound to the dev Environment. So it reads no object but
  # the state and the loads' keep lists, which the main stack manages and which hold only
  # table names, and no Glue connection, whose settings can hold a password, but the Glue
  # extracts' NETWORK connections, which hold none.
  statement {
    sid           = "NoDataReads"
    effect        = "Deny"
    actions       = ["s3:GetObject", "s3:GetObjectVersion"]
    not_resources = [local.state_objects_arn, local.load_keep_lists]
  }

  # Reading one connection needs both the catalog and the connection, so the catalog is left
  # out of this deny too: the connection is what it denies. Listing them all, which would read
  # every connection's settings, stays denied.
  statement {
    sid           = "NoGlueConnections"
    effect        = "Deny"
    actions       = ["glue:GetConnection"]
    not_resources = [local.project_catalog, local.extract_connections]
  }

  statement {
    sid       = "NoGlueConnectionLists"
    effect    = "Deny"
    actions   = ["glue:GetConnections"]
    resources = ["*"]
  }

  # prod's budget, anomaly monitor and anomaly subscription (modules/finops). Read-only; dev
  # has none, and its plan role doesn't read prod's.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ReadCostAlerts"
      effect = "Allow"
      actions = [
        "budgets:ViewBudget",
        "budgets:ListTagsForResource",
        "ce:GetAnomalyMonitors",
        "ce:GetAnomalySubscriptions",
        "ce:ListTagsForResource",
      ]
      resources = ["*"]
    }
  }

  # The lookups of the extracts' network: the database cluster, its subnet group, the VPC's
  # subnets, route tables and S3 prefix list, and the extracts' security groups. Read-only.
  statement {
    sid    = "ReadExtractLookups"
    effect = "Allow"
    actions = [
      "ec2:Describe*",
      "rds:DescribeDBClusters",
      "rds:DescribeDBSubnetGroups",
    ]
    resources = ["*"]
  }
}

data "aws_iam_policy_document" "deploy_permissions" {
  statement {
    sid       = "TerraformStateObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [local.state_objects_arn]
  }

  statement {
    sid       = "TerraformStateBucketList"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.state_bucket_arn]
  }

  statement {
    sid    = "ManageProjectBuckets"
    effect = "Allow"
    actions = [
      "s3:CreateBucket",
      "s3:DeleteBucket",
      "s3:Get*",
      "s3:List*",
      "s3:PutBucketTagging",
      "s3:PutBucketVersioning",
      "s3:PutEncryptionConfiguration",
      "s3:PutBucketPublicAccessBlock",
      "s3:PutLifecycleConfiguration",
      "s3:PutBucketPolicy",
      "s3:DeleteBucketPolicy",
      "s3:PutBucketNotification",
      "s3:PutObject",
      "s3:PutObjectTagging",
      "s3:GetObject",
      "s3:DeleteObject",
    ]
    resources = [
      local.project_buckets,
      "${local.project_buckets}/*",
    ]
  }

  # Every bucket is versioned, and Terraform deletes an object it manages by deleting each of
  # its versions: the keep list of a schema whose last load goes (modules/load). Only those.
  statement {
    sid       = "DeleteLoadKeepListVersions"
    effect    = "Allow"
    actions   = ["s3:DeleteObjectVersion"]
    resources = [local.load_keep_lists]
  }

  statement {
    sid    = "ManageGlueExecutionRole"
    effect = "Allow"
    actions = [
      "iam:DeleteRole",
      "iam:GetRole",
      "iam:PassRole",
      "iam:TagRole",
      "iam:UntagRole",
      "iam:TagPolicy",
      "iam:UntagPolicy",
      "iam:ListPolicyTags",
      "iam:CreatePolicy",
      "iam:DeletePolicy",
      "iam:GetPolicy",
      "iam:GetPolicyVersion",
      "iam:CreatePolicyVersion",
      "iam:DeletePolicyVersion",
      "iam:ListPolicyVersions",
      "iam:ListAttachedRolePolicies",
      "iam:ListRolePolicies",
      "iam:GetRolePolicy",
      "iam:ListInstanceProfilesForRole",
    ]
    resources = [
      local.project_role,
      local.project_policy,
    ]
  }

  # Whatever permissions a branch's Terraform gives a role, the role can do no more than the
  # boundary allows: the deploy role creates a role, and changes its permissions, only while
  # the role carries this environment's boundary (AWS's "create or change only with boundary"
  # pattern).
  statement {
    sid    = "ManageRolesOnlyWithBoundary"
    effect = "Allow"
    actions = [
      "iam:CreateRole",
      "iam:PutRolePermissionsBoundary",
      "iam:AttachRolePolicy",
      "iam:DetachRolePolicy",
      "iam:PutRolePolicy",
      "iam:DeleteRolePolicy",
    ]
    resources = [local.project_role]
    condition {
      test     = "StringEquals"
      variable = "iam:PermissionsBoundary"
      values   = [local.boundary_arn]
    }
  }

  statement {
    sid       = "NoBoundaryRemoval"
    effect    = "Deny"
    actions   = ["iam:DeleteRolePermissionsBoundary"]
    resources = [local.project_role]
  }

  statement {
    sid    = "ManageGlueJobs"
    effect = "Allow"
    actions = [
      "glue:CreateJob",
      "glue:UpdateJob",
      "glue:DeleteJob",
      "glue:GetJob",
      "glue:TagResource",
      "glue:UntagResource",
      "glue:GetTags",
    ]
    resources = [local.project_jobs]
  }

  statement {
    sid    = "ManageGlueTriggers"
    effect = "Allow"
    actions = [
      "glue:CreateTrigger",
      "glue:UpdateTrigger",
      "glue:DeleteTrigger",
      "glue:GetTrigger",
      "glue:StartTrigger",
      "glue:StopTrigger",
      "glue:TagResource",
      "glue:UntagResource",
      "glue:GetTags",
    ]
    resources = [local.project_triggers]
  }

  statement {
    sid    = "ManageGlueWorkflows"
    effect = "Allow"
    actions = [
      "glue:CreateWorkflow",
      "glue:UpdateWorkflow",
      "glue:DeleteWorkflow",
      "glue:GetWorkflow",
      "glue:TagResource",
      "glue:UntagResource",
      "glue:GetTags"
    ]
    resources = [local.project_workflows]
  }

  # Each catalog action needs permission on its resource and every resource above it:
  # a database's actions on the database and the catalog, a table's on the table too.
  statement {
    sid    = "ManageGlueDatabases"
    effect = "Allow"
    actions = [
      "glue:CreateDatabase",
      "glue:UpdateDatabase",
      "glue:GetDatabase",
      "glue:TagResource",
      "glue:UntagResource",
      "glue:GetTags",
    ]
    resources = [local.project_catalog, local.project_databases]
  }

  # Deleting a database also needs permission on its tables and user-defined functions.
  statement {
    sid     = "DeleteGlueDatabases"
    effect  = "Allow"
    actions = ["glue:DeleteDatabase"]
    resources = [
      local.project_catalog,
      local.project_databases,
      local.project_tables,
      local.project_functions,
    ]
  }

  statement {
    sid    = "ManageGlueTables"
    effect = "Allow"
    actions = [
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:GetTable",
      "glue:GetPartitionIndexes",
    ]
    resources = [local.project_catalog, local.project_databases, local.project_tables]
  }

  # List/read Glue actions ignore the resource element, so a plan refresh
  # during apply needs them account-wide (read-only).
  statement {
    sid       = "GlueReadForRefresh"
    effect    = "Allow"
    actions   = ["glue:GetJobs", "glue:ListJobs"]
    resources = ["*"]
  }

  # The deploy role never changes this root's own IAM: the CI roles, its own included, and the
  # permissions boundary. The bootstrap does.
  statement {
    sid       = "NoChangesToCicdIam"
    effect    = "Deny"
    actions   = ["iam:*"]
    resources = [local.cicd_roles, local.cicd_policies]
  }

  # The Glue extracts' lookups of their database cluster, its subnet group and its VPC's
  # network (modules/extract).
  statement {
    sid       = "DescribeNetworkForExtract"
    effect    = "Allow"
    actions   = ["ec2:Describe*", "rds:DescribeDBClusters", "rds:DescribeDBSubnetGroups"]
    resources = ["*"]
  }

  # The Glue extracts' connections (modules/extract), named <prefix>-extract-<cluster>. A
  # connection's actions need permission on the catalog too.
  statement {
    sid    = "ManageExtractConnections"
    effect = "Allow"
    actions = [
      "glue:CreateConnection",
      "glue:UpdateConnection",
      "glue:DeleteConnection",
      "glue:GetConnection",
      "glue:TagResource",
      "glue:UntagResource",
      "glue:GetTags",
    ]
    resources = [local.project_catalog, local.extract_connections]
  }

  # The Glue extracts' security groups (modules/extract), one per database cluster. A group's ARN
  # holds no name, so they are told apart by their tags: the deploy role creates a group only with
  # this data product's and this environment's tags, set in the create call itself, and changes
  # or deletes a group only while it carries both. No other group can be reached, such as the
  # database's own, which holds the database's inbound rules.
  statement {
    sid       = "CreateExtractSecurityGroupsInVpc"
    effect    = "Allow"
    actions   = ["ec2:CreateSecurityGroup"]
    resources = ["arn:aws:ec2:*:${local.account_id}:vpc/*"]
  }

  statement {
    sid       = "CreateExtractSecurityGroups"
    effect    = "Allow"
    actions   = ["ec2:CreateSecurityGroup"]
    resources = ["arn:aws:ec2:*:${local.account_id}:security-group/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/DataProduct"
      values   = [var.data_product]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/Environment"
      values   = [var.environment]
    }
  }

  # Tags only in the create call: a tag added to an existing group could make any group look like
  # one of this environment's.
  statement {
    sid       = "TagExtractSecurityGroupsOnCreate"
    effect    = "Allow"
    actions   = ["ec2:CreateTags"]
    resources = ["arn:aws:ec2:*:${local.account_id}:security-group/*"]
    condition {
      test     = "StringEquals"
      variable = "ec2:CreateAction"
      values   = ["CreateSecurityGroup"]
    }
  }

  statement {
    sid    = "ManageExtractSecurityGroups"
    effect = "Allow"
    actions = [
      "ec2:AuthorizeSecurityGroupIngress",
      "ec2:AuthorizeSecurityGroupEgress",
      "ec2:RevokeSecurityGroupIngress",
      "ec2:RevokeSecurityGroupEgress",
      "ec2:DeleteSecurityGroup",
      "ec2:CreateTags",
      "ec2:DeleteTags",
    ]
    resources = ["arn:aws:ec2:*:${local.account_id}:security-group/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/DataProduct"
      values   = [var.data_product]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/Environment"
      values   = [var.environment]
    }
  }
  statement {
    sid    = "ManageAlertTopic"
    effect = "Allow"
    actions = [
      "sns:CreateTopic",
      "sns:DeleteTopic",
      "sns:GetTopicAttributes",
      "sns:SetTopicAttributes",
      "sns:TagResource",
      "sns:UntagResource",
      "sns:ListTagsForResource",
      "sns:Subscribe",
      "sns:Unsubscribe",
      "sns:GetSubscriptionAttributes",
      "sns:SetSubscriptionAttributes",
      "sns:ListSubscriptionsByTopic"
    ]
    resources = [local.project_topics] # restricted to the SNS topics related to this data pipeline.
  }

  statement {
    sid    = "ManageAlertRules"
    effect = "Allow"
    actions = [
      "events:PutRule",
      "events:DeleteRule",
      "events:DescribeRule",
      "events:PutTargets",
      "events:RemoveTargets",
      "events:ListTargetsByRule",
      "events:TagResource",
      "events:UntagResource",
      "events:ListTagsForResource"
    ]
    resources = [local.project_rules]
  }

  # The missed-success alarms (modules/alerting).
  statement {
    sid    = "ManageMissedSuccessAlarms"
    effect = "Allow"
    actions = [
      "cloudwatch:PutMetricAlarm",
      "cloudwatch:DeleteAlarms",
      "cloudwatch:DescribeAlarms",
      "cloudwatch:TagResource",
      "cloudwatch:UntagResource",
      "cloudwatch:ListTagsForResource"
    ]
    resources = [local.project_alarms]
  }

  # The environment's Glue log groups and their retention (modules/finops), in dev and prod.
  statement {
    sid    = "ManageGlueLogGroups"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:DeleteLogGroup",
      "logs:PutRetentionPolicy",
      "logs:DeleteRetentionPolicy",
      "logs:TagResource",
      "logs:UntagResource",
      "logs:ListTagsForResource",
      "logs:TagLogGroup",
      "logs:UntagLogGroup",
      "logs:ListTagsLogGroup"
    ]
    resources = [local.glue_log_groups]
  }

  # Reading a log group back. CloudWatch Logs can't scope this to one log group.
  statement {
    sid       = "DescribeLogGroups"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }

  # The three log statements below exist only in prod. dev has no alarm, so no metric filter,
  # no landings log group and no log resource policy (alerts_enabled = false); and a log
  # resource policy can't be narrowed to one environment's names.

  # Their metric filters: the filters are named with the project's prefix, but IAM can only
  # scope these actions to the log group.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ManageRunRecordFilters"
      effect = "Allow"
      actions = [
        "logs:PutMetricFilter",
        "logs:DeleteMetricFilter",
        "logs:DescribeMetricFilters"
      ]
      resources = [
        local.glue_output_log_group,
        "${local.glue_output_log_group}:*",
        local.landings_log_group,
        "${local.landings_log_group}:*",
      ]
    }
  }

  # The log group for the raw bucket's new-object events (modules/alerting).
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ManageLandingsLogGroup"
      effect = "Allow"
      actions = [
        "logs:CreateLogGroup",
        "logs:DeleteLogGroup",
        "logs:PutRetentionPolicy",
        "logs:DeleteRetentionPolicy",
        "logs:TagResource",
        "logs:UntagResource",
        "logs:ListTagsForResource",
        "logs:TagLogGroup",
        "logs:UntagLogGroup",
        "logs:ListTagsLogGroup"
      ]
      resources = [local.landings_log_group, "${local.landings_log_group}:*"]
    }
  }

  # The resource policy that lets EventBridge write to the landings log group. CloudWatch Logs
  # can't scope it to one log group.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "DescribeLogGroupsAndPolicies"
      effect = "Allow"
      actions = [
        "logs:PutResourcePolicy",
        "logs:DeleteResourcePolicy",
        "logs:DescribeResourcePolicies"
      ]
      resources = ["*"]
    }
  }

  # The project's budget (modules/finops), one for dev and prod together, in prod only.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ManageCostBudget"
      effect = "Allow"
      actions = [
        "budgets:ModifyBudget",
        "budgets:ViewBudget",
        "budgets:TagResource",
        "budgets:UntagResource",
        "budgets:ListTagsForResource"
      ]
      resources = [local.project_budgets]
    }
  }

  # Creating the anomaly monitor and subscription: Cost Explorer has no resource to scope a
  # create to, so it must carry the data product's DataProduct tag, which the provider's
  # default tags always set.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid       = "CreateAnomalyMonitoring"
      effect    = "Allow"
      actions   = ["ce:CreateAnomalyMonitor", "ce:CreateAnomalySubscription", "ce:TagResource"]
      resources = ["*"]
      condition {
        test     = "StringEquals"
        variable = "aws:RequestTag/DataProduct"
        values   = [var.data_product]
      }
    }
  }

  # Reading, changing and deleting them, only while they carry the data product's tag.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ManageAnomalyMonitoring"
      effect = "Allow"
      actions = [
        "ce:GetAnomalyMonitors",
        "ce:UpdateAnomalyMonitor",
        "ce:DeleteAnomalyMonitor",
        "ce:GetAnomalySubscriptions",
        "ce:UpdateAnomalySubscription",
        "ce:DeleteAnomalySubscription",
        "ce:TagResource",
        "ce:UntagResource",
        "ce:ListTagsForResource"
      ]
      resources = [
        "arn:aws:ce::${local.account_id}:anomalymonitor/*",
        "arn:aws:ce::${local.account_id}:anomalysubscription/*",
      ]
      condition {
        test     = "StringEquals"
        variable = "aws:ResourceTag/DataProduct"
        values   = [var.data_product]
      }
    }
  }

  # CI's prod job activates the cost allocation tags and asks for one backfill as its last step
  # (scripts/cost_tags.py): an AWS setting outside Terraform, an approved exception. These
  # actions apply to the whole account; Cost Explorer can't scope them.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid    = "ActivateCostAllocationTags"
      effect = "Allow"
      actions = [
        "ce:ListCostAllocationTags",
        "ce:UpdateCostAllocationTagsStatus",
        "ce:ListCostAllocationTagBackfillHistory",
        "ce:StartCostAllocationTagBackfill"
      ]
      resources = ["*"]
    }
  }

}

data "aws_iam_policy_document" "scripts_permissions" {
  statement {
    sid       = "WriteScripts"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["arn:aws:s3:::${local.scripts_bucket}/*"]
  }

  statement {
    sid       = "ListScriptsBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::${local.scripts_bucket}"]
  }

  # The dev run (scripts/dev_run.py, CI's dev-run job): it replaces each job's seed with
  # aws s3 sync --delete, stops runs an earlier, cancelled dev run left going, then starts
  # every job and waits for its run. dev only: in prod, the scripts role starts only the
  # extracts' runs (below).
  dynamic "statement" {
    for_each = local.is_prod ? [] : [1]
    content {
      sid       = "ReplaceSeed"
      effect    = "Allow"
      actions   = ["s3:DeleteObject"]
      resources = ["arn:aws:s3:::${local.scripts_bucket}/seed/*"]
    }
  }

  dynamic "statement" {
    for_each = local.is_prod ? [] : [1]
    content {
      sid       = "RunDevJobs"
      effect    = "Allow"
      actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
      resources = [local.project_jobs]
    }
  }

  # The manual extract workflow (.github/workflows/extract.yml) starts an extract's run and
  # waits for it. In prod, only the extracts' jobs; dev's run above covers dev's.
  dynamic "statement" {
    for_each = local.is_prod ? [1] : []
    content {
      sid       = "RunProdExtracts"
      effect    = "Allow"
      actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns"]
      resources = [local.extract_jobs]
    }
  }
}

# ---------------------------------------------------------------------------
# CloudTrail trail
# ---------------------------------------------------------------------------

# EventBridge only receives API calls ("AWS API Call via CloudTrail") while a trail is
# logging, so the main stack's stop alert (a rule on glue:BatchStopJobRun) needs one. It
# serves the whole account, so it lives here, applied by an admin, not in the main stack.
# It logs management events that change something (WriteOnly), in this region only.

resource "aws_s3_bucket" "trail" {
  count = local.is_prod ? 1 : 0

  bucket = local.trail_bucket
  tags   = { Component = "cloudtrail" }
}

resource "aws_s3_bucket_public_access_block" "trail" {
  count = local.is_prod ? 1 : 0

  bucket                  = aws_s3_bucket.trail[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "trail" {
  count = local.is_prod ? 1 : 0

  bucket = aws_s3_bucket.trail[0].id

  rule {
    id     = "expire-logs"
    status = "Enabled"
    filter {}
    expiration {
      days = 90
    }
  }
}

data "aws_iam_policy_document" "trail_bucket" {
  count = local.is_prod ? 1 : 0

  statement {
    sid    = "CloudTrailAclCheck"
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    actions   = ["s3:GetBucketAcl"]
    resources = [aws_s3_bucket.trail[0].arn]
    condition {
      test     = "StringEquals"
      values   = [local.trail_arn]
      variable = "aws:SourceArn"
    }
  }

  statement {
    sid    = "CloudTrailWrite"
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.trail[0].arn}/AWSLogs/${local.account_id}/*"]
    condition {
      test     = "StringEquals"
      values   = ["bucket-owner-full-control"]
      variable = "s3:x-amz-acl"
    }
    condition {
      test     = "StringEquals"
      values   = [local.trail_arn]
      variable = "aws:SourceArn"
    }
  }
}

resource "aws_s3_bucket_policy" "trail" {
  count = local.is_prod ? 1 : 0

  bucket = aws_s3_bucket.trail[0].id
  policy = data.aws_iam_policy_document.trail_bucket[0].json
}

resource "aws_cloudtrail" "management" {
  count = local.is_prod ? 1 : 0

  name                  = local.trail_name
  s3_bucket_name        = aws_s3_bucket.trail[0].id
  is_multi_region_trail = false

  event_selector {
    read_write_type           = "WriteOnly"
    include_management_events = true
  }

  tags = { Component = "cloudtrail" }

  # CloudTrail checks the bucket policy when the trail is created.
  depends_on = [aws_s3_bucket_policy.trail]
}


# ---------------------------------------------------------------------------
# Billing export
# ---------------------------------------------------------------------------

# AWS writes the account's billing line items (Data Exports, CUR 2.0) as parquet files into
# this bucket, at least once a day, one folder per billing month, each refresh replacing the
# month's files. The billing database's table reads them in Athena. It serves the whole account,
# so only the first data product's prod bootstrap creates it (owns_account_resources). The cost
# allocation tags (DataProduct, Environment, Job, Owner) appear in resource_tags once CI's prod
# job has activated them.

locals {
  # The columns the export selects and the table lists, in the same order: enough to answer
  # "what did this job cost in prod on these days" by service, usage type and resource.
  billing_columns = [
    { name = "line_item_usage_start_date", type = "timestamp", comment = "Start of the usage period, UTC." },
    { name = "line_item_line_item_type", type = "string", comment = "Usage, Tax, Credit, Refund, Fee, ..." },
    { name = "line_item_product_code", type = "string", comment = "The service, e.g. AWSGlue." },
    { name = "line_item_usage_type", type = "string", comment = "The usage billed, e.g. EUC1-ETL-DPU-Hour." },
    { name = "line_item_resource_id", type = "string", comment = "The resource's ID or ARN; blank where none applies." },
    { name = "line_item_unblended_cost", type = "double", comment = "The cost in USD." },
    { name = "resource_tags", type = "map<string,string>", comment = "The resource's activated cost allocation tags." },
  ]

  billing_data = "s3://${local.billing_bucket}/${local.billing_prefix}/${local.billing_export_name}/data"
}

resource "aws_s3_bucket" "billing" {
  count = local.owns_billing_export ? 1 : 0

  bucket = local.billing_bucket
  tags   = { Component = "billing-export" }
}

resource "aws_s3_bucket_public_access_block" "billing" {
  count = local.owns_billing_export ? 1 : 0

  bucket                  = aws_s3_bucket.billing[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Lets Data Exports write the account's exports, and nothing else: AWS's documented policy.
data "aws_iam_policy_document" "billing_bucket" {
  count = local.owns_billing_export ? 1 : 0

  statement {
    sid    = "EnableAWSDataExportsToWriteToS3"
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["bcm-data-exports.amazonaws.com"]
    }
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.billing[0].arn}/*"]
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:bcm-data-exports:us-east-1:${local.account_id}:export/*"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_s3_bucket_policy" "billing" {
  count = local.owns_billing_export ? 1 : 0

  bucket = aws_s3_bucket.billing[0].id
  policy = data.aws_iam_policy_document.billing_bucket[0].json
}

# Data Exports runs in us-east-1 whatever the provider's region: the provider sends its calls
# there on its own. The files land in the bucket's region.
resource "aws_bcmdataexports_export" "billing" {
  count = local.owns_billing_export ? 1 : 0

  export {
    name        = local.billing_export_name
    description = "The account's billing line items, for the billing database's table in Athena."

    data_query {
      query_statement = "SELECT ${join(", ", [for c in local.billing_columns : c.name])} FROM COST_AND_USAGE_REPORT"
      table_configurations = {
        COST_AND_USAGE_REPORT = {
          # AWS adds the account's own billing view to every export; stated here so the
          # provider finds what it sent.
          BILLING_VIEW_ARN                      = "arn:aws:billing::${local.account_id}:billingview/primary"
          TIME_GRANULARITY                      = "DAILY"
          INCLUDE_RESOURCES                     = "TRUE"
          INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY = "FALSE"
          INCLUDE_SPLIT_COST_ALLOCATION_DATA    = "FALSE"
        }
      }
    }

    destination_configurations {
      s3_destination {
        s3_bucket = aws_s3_bucket.billing[0].id
        s3_prefix = local.billing_prefix
        s3_region = var.aws_region

        s3_output_configurations {
          format      = "PARQUET"
          compression = "PARQUET"
          output_type = "CUSTOM"
          overwrite   = "OVERWRITE_REPORT"
        }
      }
    }

    refresh_cadence {
      frequency = "SYNCHRONOUS"
    }
  }

  tags = { Component = "billing-export" }

  # Data Exports checks that it may write to the bucket when the export is created.
  depends_on = [aws_s3_bucket_policy.billing]
}

resource "aws_glue_catalog_database" "billing" {
  count = local.owns_billing_export ? 1 : 0

  name        = "billing"
  description = "The account's billing data, written by Data Exports."
  tags        = { Component = "billing-export" }
}

# Partition projection: Athena works out each billing month's folder from the month itself, so
# a new month needs no partition registered.
resource "aws_glue_catalog_table" "cost_and_usage" {
  count = local.owns_billing_export ? 1 : 0

  name          = "cost_and_usage"
  database_name = aws_glue_catalog_database.billing[0].name
  description   = "The account's billing line items; billing_period is the billing month, e.g. 2026-12."
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                                  = "TRUE"
    classification                            = "parquet"
    "projection.enabled"                      = "true"
    "projection.billing_period.type"          = "date"
    "projection.billing_period.format"        = "yyyy-MM"
    "projection.billing_period.range"         = "2025-12,NOW"
    "projection.billing_period.interval"      = "1"
    "projection.billing_period.interval.unit" = "MONTHS"
    "storage.location.template"               = "${local.billing_data}/BILLING_PERIOD=$${billing_period}/"
  }

  partition_keys {
    name    = "billing_period"
    type    = "string"
    comment = "The billing month, yyyy-MM."
  }

  storage_descriptor {
    location      = "${local.billing_data}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.billing_columns
      content {
        name    = columns.value.name
        type    = columns.value.type
        comment = columns.value.comment
      }
    }
  }
}

# Athena saves every query's result as a file. The billing workgroup puts them under
# athena-results/ in the billing bucket, whatever the person querying chooses, and the bucket
# deletes them after a week: they are copies of billing data, not records to keep.
resource "aws_athena_workgroup" "billing" {
  count = local.owns_billing_export ? 1 : 0

  name        = "billing"
  description = "Queries of the account's billing data (billing.cost_and_usage)."

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${local.billing_bucket}/${local.athena_results_prefix}/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  tags = { Component = "billing-export" }
}

resource "aws_s3_bucket_lifecycle_configuration" "billing" {
  count = local.owns_billing_export ? 1 : 0

  bucket = aws_s3_bucket.billing[0].id

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "${local.athena_results_prefix}/"
    }
    expiration {
      days = 7
    }
  }
}

# ---------------------------------------------------------------------------
# Permissions boundary
# ---------------------------------------------------------------------------

# The most any role of the main stack may do in this environment, whatever policies it is
# given: the Glue role, the extract role where source_servers.yaml names a database user, and
# the load role where destination_servers.yaml does (modules/iam).
# The deploy role may create or change those roles only while they carry this boundary, so a
# branch's Terraform applied to dev, or a branch's job code run there, can't reach prod.
# It allows what those roles need, on this environment's resources only.
data "aws_iam_policy_document" "boundary" {
  # The environment's buckets and their objects.
  statement {
    sid       = "ProjectBuckets"
    effect    = "Allow"
    actions   = ["s3:*"]
    resources = [local.project_buckets]
  }

  # Glue looks up a bucket's region when it reads a script.
  statement {
    sid       = "BucketLookups"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation", "s3:ListAllMyBuckets"]
    resources = ["*"]
  }

  # The buckets are encrypted with S3's own KMS key (aws:kms, no key named), used through S3.
  statement {
    sid       = "EncryptionThroughS3"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.aws_region}.amazonaws.com"]
    }
  }

  # The environment's catalog databases and tables: Spark reads them through the Glue Data
  # Catalog (--enable-glue-datacatalog), and a job with a table registers its partitions.
  statement {
    sid    = "ProjectCatalog"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:BatchGetPartition",
      "glue:CreatePartition",
      "glue:BatchCreatePartition",
      "glue:UpdatePartition",
      "glue:DeletePartition",
      "glue:BatchDeletePartition",
      "glue:GetUserDefinedFunction",
      "glue:GetUserDefinedFunctions",
    ]
    resources = [
      local.project_catalog,
      local.project_databases,
      local.project_tables,
      local.project_functions,
    ]
  }

  # Spark's catalog client opens the account's "default" database, and Glue creates it when it
  # doesn't exist yet, which needs glue:CreateDatabase. Read-only otherwise.
  statement {
    sid    = "DefaultDatabase"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:CreateDatabase",
      "glue:GetTables",
      "glue:GetUserDefinedFunctions",
      "glue:GetDataCatalogEncryptionSettings",
    ]
    resources = [
      local.project_catalog,
      "arn:aws:glue:*:${local.account_id}:database/default",
      "arn:aws:glue:*:${local.account_id}:table/default/*",
      "arn:aws:glue:*:${local.account_id}:userDefinedFunction/default/*",
    ]
  }

  # A job reads its own run's state and timeout (runtime/job_settings.py).
  statement {
    sid       = "ProjectJobRuns"
    effect    = "Allow"
    actions   = ["glue:GetJobRun", "glue:GetJobRuns"]
    resources = [local.project_jobs]
  }

  # Glue writes each run's logs to this environment's own log groups, /aws-glue/<product>-<env>/
  # output and error (modules/finops in the main stack).
  statement {
    sid       = "GlueLogs"
    effect    = "Allow"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = [local.glue_log_groups]
  }

  statement {
    sid       = "GlueMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue"]
    }
  }

  # A failed or stopped run publishes its alert to the environment's topic.
  statement {
    sid       = "AlertTopic"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [local.project_topics]
  }

  # The Glue extracts (modules/extract in the main stack), only in an environment that
  # source_servers.yaml names a database user for (local.extract_db_users). First, the login to
  # the database as those users and no other, on any cluster in the account.
  dynamic "statement" {
    for_each = local.has_extracts ? [1] : []
    content {
      sid       = "ExtractDatabaseLogin"
      effect    = "Allow"
      actions   = ["rds-db:connect"]
      resources = [for user in local.extract_db_users : "arn:aws:rds-db:*:${local.account_id}:dbuser:*/${user}"]
    }
  }

  # The loads (modules/load in the main stack), only in an environment that
  # destination_servers.yaml names a database user for (local.load_db_users): the login as those
  # users and no other, on any cluster in the account.
  dynamic "statement" {
    for_each = local.has_loads ? [1] : []
    content {
      sid       = "LoadDatabaseLogin"
      effect    = "Allow"
      actions   = ["rds-db:connect"]
      resources = [for user in local.load_db_users : "arn:aws:rds-db:*:${local.account_id}:dbuser:*/${user}"]
    }
  }

  # Glue places an extract's or a load's workers in the database's network with the job's role:
  # it creates and deletes their network interfaces in the connection's subnet, checks the
  # subnet's route to S3, and tags what it creates. These are the network actions of
  # AWSGlueServiceRole, which the extract and load roles carry.
  dynamic "statement" {
    for_each = local.has_extracts || local.has_loads ? [1] : []
    content {
      sid    = "ExtractNetworkInterfaces"
      effect = "Allow"
      actions = [
        "ec2:CreateNetworkInterface",
        "ec2:DeleteNetworkInterface",
        "ec2:DescribeNetworkInterfaces",
        "ec2:DescribeSecurityGroups",
        "ec2:DescribeSubnets",
        "ec2:DescribeVpcAttribute",
        "ec2:DescribeVpcEndpoints",
        "ec2:DescribeRouteTables",
      ]
      resources = ["*"]
    }
  }

  dynamic "statement" {
    for_each = local.has_extracts || local.has_loads ? [1] : []
    content {
      sid     = "ExtractNetworkInterfaceTags"
      effect  = "Allow"
      actions = ["ec2:CreateTags", "ec2:DeleteTags"]
      resources = [
        "arn:aws:ec2:*:${local.account_id}:network-interface/*",
        "arn:aws:ec2:*:${local.account_id}:security-group/*",
        "arn:aws:ec2:*:${local.account_id}:instance/*",
      ]
      condition {
        test     = "ForAllValues:StringEquals"
        variable = "aws:TagKeys"
        values   = ["aws-glue-service-resource"]
      }
      # ForAllValues holds for a request that names no tag key, and a DeleteTags call that
      # names none deletes every tag of the resource, so a request must name its keys.
      condition {
        test     = "Null"
        variable = "aws:TagKeys"
        values   = ["false"]
      }
    }
  }

  # Glue reads a job's connection with the job's role when a run starts: the extracts' only,
  # which the loads into a cluster the extracts read use too.
  dynamic "statement" {
    for_each = local.has_extracts || local.has_loads ? [1] : []
    content {
      sid       = "ExtractConnections"
      effect    = "Allow"
      actions   = ["glue:GetConnection"]
      resources = [local.project_catalog, local.extract_connections]
    }
  }
}

resource "aws_iam_policy" "boundary" {
  name        = local.boundary_name
  description = "Permissions boundary of every role the ${local.name_prefix} main stack creates."
  policy      = data.aws_iam_policy_document.boundary.json

  lifecycle {
    precondition {
      condition = local.destination_servers_ok && alltrue([
        for user in local.load_db_users : can(regex("^[a-z_][a-z0-9_]{0,62}$", user))
      ])
      error_message = "destination_servers.yaml can't become the boundary's database logins: servers must be a map of servers (servers: {} for none), each server's environments a map of environments, and each user under this environment a database user name of lower-case letters, digits or _, starting with a letter or _, at most 63 characters. Fix the file, then plan again."
    }

    precondition {
      condition = alltrue([
        for user in local.extract_db_users : can(regex("^[a-z_][a-z0-9_]{0,62}$", user))
      ])
      error_message = "source_servers.yaml can't become the boundary's database logins: each user under ${var.environment} must be a database user name of lower-case letters, digits or _, starting with a letter or _, at most 63 characters. Fix the file, then plan again."
    }

    precondition {
      condition     = length(local.borrowed_db_users) == 0
      error_message = "${join(", ", local.borrowed_db_users)} is another environment's load login in destination_servers.yaml, and ${var.environment} names it too. The boundary lets a role log in as its users on any cluster, so ${var.environment} could write that environment's tables: give each environment's loads their own login, then plan again."
    }

    precondition {
      condition     = length(local.exposed_db_users) == 0
      error_message = "${join(", ", local.exposed_db_users)} is the login of ${var.environment}'s loads in destination_servers.yaml, and another environment's extracts log in as it in source_servers.yaml. The boundary lets a role log in as its users on any cluster, so that environment could write ${var.environment}'s tables: the two need different logins. Change the file that names the wrong one, then plan again."
    }

    precondition {
      condition     = length(local.shared_db_users) == 0
      error_message = "${join(", ", local.shared_db_users)} is named in both source_servers.yaml and destination_servers.yaml for ${var.environment}. A load's login may write, so no extract may log in as it: give the loads their own login (load_${var.environment}), then plan again."
    }
  }
}

# ---------------------------------------------------------------------------
# Roles
# ---------------------------------------------------------------------------

resource "aws_iam_role" "plan" {
  name               = "${local.name_prefix}-cicd-plan"
  assume_role_policy = data.aws_iam_policy_document.plan_trust.json
}

resource "aws_iam_role_policy" "plan" {
  name   = "${local.name_prefix}-cicd-plan"
  role   = aws_iam_role.plan.id
  policy = data.aws_iam_policy_document.plan_permissions.json
}

resource "aws_iam_role" "deploy" {
  name               = "${local.name_prefix}-cicd-deploy"
  assume_role_policy = data.aws_iam_policy_document.deploy_trust.json
}

resource "aws_iam_role_policy" "deploy" {
  name   = "${local.name_prefix}-cicd-deploy"
  role   = aws_iam_role.deploy.id
  policy = data.aws_iam_policy_document.deploy_permissions.json
}

# Sessions of up to six hours, GitHub's limit for a job: the manual extract workflow
# (.github/workflows/extract.yml) asks for that long, to read an extract run's state until it
# ends. CI's dev run asks for two hours; prod's upload asks for nothing and gets the default hour.
resource "aws_iam_role" "scripts" {
  name                 = "${local.name_prefix}-cicd-scripts"
  assume_role_policy   = data.aws_iam_policy_document.scripts_trust.json
  max_session_duration = 21600
}

resource "aws_iam_role_policy" "scripts" {
  name   = "${local.name_prefix}-cicd-scripts"
  role   = aws_iam_role.scripts.id
  policy = data.aws_iam_policy_document.scripts_permissions.json
}

# ---------------------------------------------------------------------------
# GitHub: the repository's CI settings
# ---------------------------------------------------------------------------

# Each environment's apply writes its own GitHub Environment and that Environment's two role
# secrets; prod's apply also writes what exists once per repository: the plan role's secret,
# AWS_REGION and the rules on main. ALERT_EMAIL stays a repository secret set by hand, so the
# addresses never enter this state.

locals {
  github_repository = split("/", var.github_repo)[1]

  # GitHub Actions' app id: a required check must come from it, not from another app
  # reporting a check of the same name.
  github_actions_app_id = 15368
}

data "github_user" "prod_reviewer" {
  count = local.is_prod ? 1 : 0

  username = var.prod_reviewer
}

# prod waits for the reviewer and admits only main. dev admits pull-request runs, which GitHub
# checks as refs/pull/<number>/merge, and runs on main: the manual extract workflow
# (.github/workflows/extract.yml) runs on a branch, never on a pull request's ref, and every file
# on main came through a pull request. A workflow pushed on any other branch can't use dev's
# roles.
resource "github_repository_environment" "this" {
  repository          = local.github_repository
  environment         = var.environment
  prevent_self_review = false

  dynamic "reviewers" {
    for_each = local.is_prod ? [1] : []
    content {
      users = [tonumber(data.github_user.prod_reviewer[0].id)]
    }
  }

  deployment_branch_policy {
    protected_branches     = false
    custom_branch_policies = true
  }
}

resource "github_repository_environment_deployment_policy" "this" {
  repository     = local.github_repository
  environment    = github_repository_environment.this.environment
  branch_pattern = local.is_prod ? "main" : "refs/pull/*/merge"
}

# dev's second pattern: main, for the manual extract workflow.
resource "github_repository_environment_deployment_policy" "dev_main" {
  count = local.is_prod ? 0 : 1

  repository     = local.github_repository
  environment    = github_repository_environment.this.environment
  branch_pattern = "main"
}

resource "github_actions_environment_secret" "deploy_role_arn" {
  repository      = local.github_repository
  environment     = github_repository_environment.this.environment
  secret_name     = "AWS_DEPLOY_ROLE_ARN"
  plaintext_value = aws_iam_role.deploy.arn
}

resource "github_actions_environment_secret" "scripts_role_arn" {
  repository      = local.github_repository
  environment     = github_repository_environment.this.environment
  secret_name     = "AWS_SCRIPTS_ROLE_ARN"
  plaintext_value = aws_iam_role.scripts.arn
}

# The pull request's plan of prod runs outside any Environment (a pull request can't use
# prod), so prod's plan role is a repository secret.
resource "github_actions_secret" "plan_role_arn" {
  count = local.is_prod ? 1 : 0

  repository      = local.github_repository
  secret_name     = "AWS_PLAN_ROLE_ARN"
  plaintext_value = aws_iam_role.plan.arn
}

resource "github_actions_variable" "aws_region" {
  count = local.is_prod ? 1 : 0

  repository    = local.github_repository
  variable_name = "AWS_REGION"
  value         = var.aws_region
}

# main changes only through a pull request whose quality and dev-run checks, both from GitHub
# Actions, passed on its latest commit, with the branch up to date with main. No one may
# bypass it, and main can't be force-pushed or deleted.
resource "github_repository_ruleset" "main" {
  count = local.is_prod ? 1 : 0

  name        = "main"
  repository  = local.github_repository
  target      = "branch"
  enforcement = "active"

  conditions {
    ref_name {
      include = ["~DEFAULT_BRANCH"]
      exclude = []
    }
  }

  rules {
    deletion         = true
    non_fast_forward = true

    # 0 approvals: a pull request is required, but its author may merge it.
    pull_request {
      required_approving_review_count = 0
    }

    required_status_checks {
      strict_required_status_checks_policy = true

      required_check {
        context        = "quality"
        integration_id = local.github_actions_app_id
      }

      required_check {
        context        = "dev-run"
        integration_id = local.github_actions_app_id
      }
    }
  }
}

# ---------------------------------------------------------------------------
# The OIDC provider and the trail existed before dev's bootstrap gave them a count:
# prod's instances are kept at index 0, not replaced.
# ---------------------------------------------------------------------------

moved {
  from = aws_iam_openid_connect_provider.github
  to   = aws_iam_openid_connect_provider.github[0]
}

moved {
  from = aws_s3_bucket.trail
  to   = aws_s3_bucket.trail[0]
}

moved {
  from = aws_s3_bucket_public_access_block.trail
  to   = aws_s3_bucket_public_access_block.trail[0]
}

moved {
  from = aws_s3_bucket_lifecycle_configuration.trail
  to   = aws_s3_bucket_lifecycle_configuration.trail[0]
}

moved {
  from = aws_s3_bucket_policy.trail
  to   = aws_s3_bucket_policy.trail[0]
}

moved {
  from = aws_cloudtrail.management
  to   = aws_cloudtrail.management[0]
}
