# modules/load/main.tf -- the loads of this data product: one Glue job per output contract
# that names a destination in destination_servers.yaml (runtime/load.py, started by
# loads/<contract>.py), which loads the output's date folders into a table of a Postgres
# database.
#
# A load starts when its ETL job's run succeeds, through a conditional trigger inside the ETL
# job's Glue workflow. It runs in the database's network on the Glue connection and security
# group the extracts of that cluster already have (modules/extract), so nothing new is
# created there. An environment has loads only
# for the servers with an entry for it in var.servers. Each schema's keep list, the tables
# its loads keep, is written to the scripts bucket, where every load into the schema reads it.

locals {
  common_tags = merge(var.tags, {
    Environment = var.environment
    ManagedBy   = "terraform"
  })

  # Each server with an entry for this environment, that entry's values beside the server's own.
  servers = {
    for name, server in var.servers : name => merge(server.environments[var.environment], {
      timeout_minutes   = server.timeout_minutes
      worker_type       = server.worker_type
      number_of_workers = server.number_of_workers
      cost_per_hour_usd = server.cost_per_hour_usd
    })
    if contains(keys(server.environments), var.environment)
  }

  # The loads whose server has an entry for this environment.
  loads = {
    for name, load in var.loads : name => load if contains(keys(local.servers), load.destination)
  }

  # The load logins the servers name for the other environments, which this environment's loads
  # may never log in as: the boundary lets a role log in as its users on any cluster.
  other_users = distinct(flatten([
    for server in values(var.servers) : [
      for environment, entry in server.environments : entry.user if environment != var.environment
    ]
  ]))

  # Each schema a load writes here, with the tables of every load into it: its keep list.
  keep_lists = {
    for schema in distinct([for load in values(local.loads) : local.servers[load.destination].schema]) :
    schema => sort([
      for load in values(local.loads) : load.dataset
      if local.servers[load.destination].schema == schema
    ])
  }
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

# ---------------------------------------------------------------------------------------
# Per load: the Glue job and the trigger that starts it after its ETL job
# ---------------------------------------------------------------------------------------

# The server's workers on Flex, and one run at a time, so two runs never move one watermark
# or switch one table. The arguments are the ones runtime/load.py's parse_arguments reads,
# every one required, beside what an extract gets: no Data Catalog and no alert topic, which
# a load may not reach from the database's network. --READERS names the reader roles, or
# none. --PROJECT, with --environment, is the mark each load puts on its schema, so another
# project's loads never write there. --COST_PER_HOUR_USD and --FLEX give the run record its cost estimate, an upper bound
# on Flex.
resource "aws_glue_job" "load" {
  for_each = local.loads

  name         = "${var.name_prefix}-load-${each.key}"
  role_arn     = var.role_arn
  glue_version = "5.0"
  max_retries  = 0
  timeout      = local.servers[each.value.destination].timeout_minutes

  worker_type       = local.servers[each.value.destination].worker_type
  number_of_workers = local.servers[each.value.destination].number_of_workers
  execution_class   = "FLEX"

  connections = [var.clusters[local.servers[each.value.destination].cluster].connection_name]

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.scripts_bucket_name}/scripts/loads/${each.key}.py"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--extra-py-files"                   = "s3://${var.scripts_bucket_name}/${var.package_object_key}"
    "--TempDir"                          = "s3://${var.scripts_bucket_name}/temp/"
    "--PROJECT"                          = var.project
    "--environment"                      = var.environment
    "--custom-logGroup-prefix"           = var.log_group_prefix
    "--INPUT_PATH"                       = "s3://${var.bucket_names[each.value.layer]}/${each.value.dataset}/"
    "--STATE_PATH"                       = "s3://${var.bucket_names[each.value.layer]}/_load_state/${each.value.dataset}.json"
    "--DB_HOST"                          = var.clusters[local.servers[each.value.destination].cluster].endpoint
    "--DB_PORT"                          = tostring(var.clusters[local.servers[each.value.destination].cluster].port)
    "--DB_NAME"                          = local.servers[each.value.destination].database
    "--DB_USER"                          = local.servers[each.value.destination].user
    "--DB_SCHEMA"                        = local.servers[each.value.destination].schema
    "--READERS"                          = length(local.servers[each.value.destination].readers) > 0 ? join(",", sort(local.servers[each.value.destination].readers)) : "none"
    "--KEEP_TABLES_PATH"                 = "s3://${var.scripts_bucket_name}/_load_keep/${local.servers[each.value.destination].schema}.json"
    "--COST_PER_HOUR_USD"                = local.servers[each.value.destination].cost_per_hour_usd
    "--FLEX"                             = "true"
  }

  tags = merge(local.common_tags, {
    Job   = "load-${each.key}"
    Owner = each.value.owner
  })

  lifecycle {
    precondition {
      condition     = !contains(local.other_users, local.servers[each.value.destination].user)
      error_message = "The load ${each.key} logs in as ${local.servers[each.value.destination].user} in ${var.environment}, which another environment's loads log in as too, so it could write that environment's tables. Give each environment's loads their own login."
    }

    precondition {
      condition     = contains(keys(var.clusters), local.servers[each.value.destination].cluster)
      error_message = "The load ${each.key} writes to the cluster ${local.servers[each.value.destination].cluster}, which no extract reads in ${var.environment}, so it has no Glue connection there. Give source_servers.yaml an entry for that cluster in ${var.environment}."
    }
  }
}

# Starts the load when its ETL job's run succeeds, inside the ETL job's workflow, as every trigger
# of that workflow: Glue fires a conditional trigger only after a run a trigger started, so a run
# started by hand starts no load; the next one loads its dates too. Nothing starts a job in no
# workflow but a person, so its load gets no trigger, which could never fire.
resource "aws_glue_trigger" "load" {
  for_each = { for name, load in local.loads : name => load if contains(keys(var.job_workflows), load.job) }

  name          = "${var.name_prefix}-load-${each.key}"
  type          = "CONDITIONAL"
  workflow_name = var.job_workflows[each.value.job]

  predicate {
    conditions {
      job_name = var.etl_job_names[each.value.job]
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.load[each.key].name
  }

  tags = local.common_tags
}

# ---------------------------------------------------------------------------------------
# Per schema: the keep list
# ---------------------------------------------------------------------------------------

# The tables of every load into the schema, which each load reads when it starts and again
# before it drops the tables of its schema that no contract loads any more. Its ETag isn't
# compared, since the bucket encrypts with KMS, so an ETag never equals the content's MD5.
# Where the buckets expire every object (dev, after data_expiry_days), each apply writes it
# again, as the dev run uploads the scripts again, so it never expires between an apply and
# the loads that follow it.
resource "aws_s3_object" "keep" {
  for_each = local.keep_lists

  bucket       = var.scripts_bucket_name
  key          = "_load_keep/${each.key}.json"
  content      = jsonencode({ tables = each.value })
  content_type = "application/json"
  metadata     = var.rewrite_keep_lists ? { written = plantimestamp() } : {}
}
