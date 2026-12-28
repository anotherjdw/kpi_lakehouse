# database_access.tf -- the way into each database this environment's extracts read and its loads
# write: per cluster, the security group their Glue connection uses (modules/extract in the main
# stack looks it up by name) and the inbound rule on the cluster's own security group that admits
# it. An admin applies this root for a new login anyway, so the rule is there before the first run.
#
# The deploy role can't change a security group. AWS can't limit that right to one rule, so with it
# CI could open the database to any address, and the dev run applies a pull request's Terraform
# before anyone has merged it.
#
# An extract or a load that moves to another cluster or login keeps running in the old place until
# the deployment, which drops a moved load's old table there first. So whatever is deployed keeps
# its way in, whatever the files say by now: the main stack's state names it (its output
# database_access). The first apply after the deployment takes the old way in away.

# The main stack's state file, only where there is one: reading a missing state is an error. The
# other object the prefix finds is the state's lock.
data "aws_s3_objects" "main_state" {
  bucket = var.tfstate_bucket
  prefix = local.main_state_key
}

data "terraform_remote_state" "main" {
  count = contains(data.aws_s3_objects.main_state.keys, local.main_state_key) ? 1 : 0

  backend = "s3"
  config = {
    bucket = var.tfstate_bucket
    key    = local.main_state_key
    region = var.aws_region
  }
}

# Every cluster there is, since looking one up by name fails once it is deleted.
data "aws_rds_clusters" "existing" {}

locals {
  main_state_key = "${var.data_product}/${var.environment}/terraform.tfstate"

  # What is deployed now. A main stack applied before it had the output counts as nothing.
  deployed_clusters = try(tolist(data.terraform_remote_state.main[0].outputs.database_access.clusters), [])
  deployed_db_users = try(tolist(data.terraform_remote_state.main[0].outputs.database_access.users), [])

  # The deployed logins neither file names for this environment any more. CI writes the state, and
  # the dev run does so for a pull request nobody has merged, so it can't add a login another
  # environment uses, or a wildcard.
  kept_db_users = [
    for user in sort(setsubtract(
      local.deployed_db_users,
      concat(local.extract_db_users, local.load_db_users, local.other_extract_db_users, local.other_load_db_users)
    )) : user if can(regex("^[a-z_][a-z0-9_]{0,62}$", user))
  ]

  # Every cluster either server file names for this environment. An unfinished entry names none.
  named_clusters = compact(flatten([
    for servers in [local.source_servers, local.destination_servers_ok ? local.destination_servers_doc.servers : {}] : [
      for server in values(servers) : [
        for environment, entry in server.environments : try(tostring(entry.cluster), null)
        if environment == var.environment
      ]
    ]
  ]))
  database_clusters = setunion(
    local.named_clusters, setintersection(local.deployed_clusters, data.aws_rds_clusters.existing.cluster_identifiers)
  )
}

data "aws_rds_cluster" "database" {
  for_each = local.database_clusters

  cluster_identifier = each.key
}

data "aws_db_subnet_group" "database" {
  for_each = local.database_clusters

  name = data.aws_rds_cluster.database[each.key].db_subnet_group_name
}

# Glue's workers talk to each other inside the group, which Glue requires, and reach the database
# and S3 through the outbound rule.
resource "aws_security_group" "database_access" {
  for_each = local.database_clusters

  name        = "${local.name_prefix}-extract-${each.key}"
  description = "Glue extracts of ${local.name_prefix} reading the cluster ${each.key}"
  vpc_id      = data.aws_db_subnet_group.database[each.key].vpc_id

  ingress {
    description = "Glue workers of the same run"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }

  egress {
    description = "The database, and S3 through the gateway endpoint"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name_prefix}-extract-${each.key}" }
}

# The rules of all the cluster's security groups add up, so one of them is enough: the first by
# id, so every plan picks the same one. The group's other rules stay its owner's.
resource "aws_vpc_security_group_ingress_rule" "database" {
  for_each = local.database_clusters

  security_group_id            = sort(data.aws_rds_cluster.database[each.key].vpc_security_group_ids)[0]
  referenced_security_group_id = aws_security_group.database_access[each.key].id
  ip_protocol                  = "tcp"
  from_port                    = data.aws_rds_cluster.database[each.key].port
  to_port                      = data.aws_rds_cluster.database[each.key].port
  description                  = "Glue extracts and loads of ${local.name_prefix}"

  tags = { Name = "${local.name_prefix}-extract-${each.key}" }
}

# Before 2026-12-27 the main stack created the groups, and the rules were added in the console.
# The first apply takes both over as they are; afterwards these blocks do nothing and can go.
locals {
  adopted = {
    dev  = { group = "sg-04ef865b468516578", rule = "sgr-05abdd5073a6d6e11" }
    prod = { group = "sg-027c6a482c355af5c", rule = "sgr-0d608a72a186b7f0e" }
  }
}

import {
  to = aws_security_group.database_access["shop-sim"]
  id = local.adopted[var.environment].group
}

import {
  to = aws_vpc_security_group_ingress_rule.database["shop-sim"]
  id = local.adopted[var.environment].rule
}
