# modules/extract/main.tf -- the extracts of this data product: one Glue job per source contract
# read from a database server (runtime/extract.py, started by extracts/<contract>.py), which
# reads the table over JDBC and writes its rows into the contract's folder in the raw bucket.
#
# Every extract of a server starts on the server's schedule, through one scheduled trigger per
# server. An extract runs in the database's network: Terraform looks the cluster up by its
# identifier, and per cluster creates a security group and a Glue NETWORK connection in one of
# the cluster's subnets. The database's owner admits that security group on the database's port,
# and brings the S3 gateway endpoint the extract writes its files through; a plan fails here when
# the cluster's VPC has none. An environment has extracts only for the servers with an entry for
# it in var.servers.

locals {
  common_tags = merge(var.tags, {
    Environment = var.environment
    ManagedBy   = "terraform"
  })

  # Each server with an entry for this environment, that entry's values beside the server's own.
  servers = {
    for name, server in var.servers : name => {
      owner           = server.owner
      schedule        = server.schedule
      timeout_minutes = server.timeout_minutes
      cluster         = server.environments[var.environment].cluster
      database        = server.environments[var.environment].database
      user            = server.environments[var.environment].user
    }
    if contains(keys(server.environments), var.environment)
  }

  # The extracts whose server has an entry for this environment.
  extracts = {
    for name, extract in var.extracts : name => extract if contains(keys(local.servers), extract.server)
  }

  # The clusters this environment reads. Server entries naming one cluster share its security
  # group and its Glue connection.
  clusters = toset([for server in values(local.servers) : server.cluster])
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

# ---------------------------------------------------------------------------------------
# The database's network, looked up from the cluster's identifier
# ---------------------------------------------------------------------------------------

data "aws_rds_cluster" "source" {
  for_each = local.clusters

  cluster_identifier = each.key
}

data "aws_db_subnet_group" "source" {
  for_each = local.clusters

  name = data.aws_rds_cluster.source[each.key].db_subnet_group_name
}

# The connection's subnet: the first of the cluster's subnets by id, so every plan picks the same
# one. Every run of the cluster's extracts is in this subnet's availability zone.
data "aws_subnet" "connection" {
  for_each = local.clusters

  id = sort(data.aws_db_subnet_group.source[each.key].subnet_ids)[0]
}

# S3's prefix list: a route table that sends S3 traffic through a gateway endpoint holds a route
# to it. Looked up only where there is a cluster to check.
data "aws_prefix_list" "s3" {
  count = length(local.clusters) > 0 ? 1 : 0

  name = "com.amazonaws.${data.aws_region.current.name}.s3"
}

# The route tables of the cluster's VPC that send S3 traffic through a gateway endpoint. Glue
# checks at the start of each run that the connection's subnet has such a route; this check, at
# plan time, finds a VPC with no endpoint at all.
data "aws_route_tables" "s3" {
  for_each = local.clusters

  vpc_id = data.aws_db_subnet_group.source[each.key].vpc_id

  filter {
    name   = "route.destination-prefix-list-id"
    values = [data.aws_prefix_list.s3[0].id]
  }

  lifecycle {
    postcondition {
      condition     = length(self.ids) > 0
      error_message = "The VPC ${self.vpc_id} of the cluster ${each.key} has no S3 gateway endpoint, which the extracts write their files through. The database's owner must add one to the route table of the cluster's subnets."
    }
  }
}

# ---------------------------------------------------------------------------------------
# Per cluster: the extracts' security group and Glue connection
# ---------------------------------------------------------------------------------------

# Glue's workers talk to each other inside the group, which Glue requires, and reach the database
# and S3 through the outbound rule. The database's owner admits this group on the database's
# port, on the cluster's own security group.
resource "aws_security_group" "extract" {
  for_each = local.clusters

  name        = "${var.name_prefix}-extract-${each.key}"
  description = "Glue extracts of ${var.name_prefix} reading the cluster ${each.key}"
  vpc_id      = data.aws_db_subnet_group.source[each.key].vpc_id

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

  tags = merge(local.common_tags, { Name = "${var.name_prefix}-extract-${each.key}" })
}

# A NETWORK connection holds no address and no password: it only places a job's workers in the
# subnet, with the security group.
resource "aws_glue_connection" "extract" {
  for_each = local.clusters

  name            = "${var.name_prefix}-extract-${each.key}"
  connection_type = "NETWORK"

  physical_connection_requirements {
    availability_zone      = data.aws_subnet.connection[each.key].availability_zone
    subnet_id              = data.aws_subnet.connection[each.key].id
    security_group_id_list = [aws_security_group.extract[each.key].id]
  }

  tags = local.common_tags
}

# ---------------------------------------------------------------------------------------
# Per extract: the Glue job; per server: the trigger that starts its extracts
# ---------------------------------------------------------------------------------------

# 2 G.1X workers on Flex, and one run at a time, so two runs never move one watermark. The
# arguments are the ones runtime/extract.py's parse_arguments reads, beside what every ETL job
# gets from the glue module but the Data Catalog, which an extract doesn't read, and the alert
# topic, which it may not reach from the database's network. --COST_PER_HOUR_USD and --FLEX give
# the run record its cost estimate, as for an ETL job on Flex: 2 workers x 1 DPU x 0.29 USD per
# Flex DPU-hour in eu-central-1, an upper bound, since Glue bills Flex for the time its workers
# ran.
resource "aws_glue_job" "extract" {
  for_each = local.extracts

  name         = "${var.name_prefix}-extract-${each.key}"
  role_arn     = var.role_arn
  glue_version = "5.0"
  max_retries  = 0
  timeout      = local.servers[each.value.server].timeout_minutes

  worker_type       = "G.1X"
  number_of_workers = 2
  execution_class   = "FLEX"

  connections = [aws_glue_connection.extract[local.servers[each.value.server].cluster].name]

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.scripts_bucket_name}/scripts/extracts/${each.key}.py"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--extra-py-files"                   = "s3://${var.scripts_bucket_name}/${var.package_object_key}"
    "--TempDir"                          = "s3://${var.scripts_bucket_name}/temp/"
    "--environment"                      = var.environment
    "--custom-logGroup-prefix"           = var.log_group_prefix
    "--OUTPUT_PATH"                      = "s3://${var.bucket_names[each.value.layer]}/${each.value.dataset}/"
    "--STATE_PATH"                       = "s3://${var.bucket_names[each.value.layer]}/_extract_state/${each.value.dataset}.json"
    "--DB_HOST"                          = data.aws_rds_cluster.source[local.servers[each.value.server].cluster].endpoint
    "--DB_PORT"                          = tostring(data.aws_rds_cluster.source[local.servers[each.value.server].cluster].port)
    "--DB_NAME"                          = local.servers[each.value.server].database
    "--DB_USER"                          = local.servers[each.value.server].user
    "--COST_PER_HOUR_USD"                = "0.58"
    "--FLEX"                             = "true"
  }

  tags = merge(local.common_tags, {
    Job   = "extract-${each.key}"
    Owner = local.servers[each.value.server].owner
  })
}

# One trigger per server that has extracts here, starting them all on the server's schedule.
# Disabled where schedules_enabled is false (dev): it exists, but nothing runs on a clock.
resource "aws_glue_trigger" "extract" {
  for_each = {
    for name, server in local.servers : name => server
    if anytrue([for extract in values(local.extracts) : extract.server == name])
  }

  name     = "${var.name_prefix}-extract-${each.key}"
  type     = "SCHEDULED"
  schedule = each.value.schedule
  enabled  = var.schedules_enabled

  dynamic "actions" {
    for_each = sort([for name, extract in local.extracts : name if extract.server == each.key])
    content {
      job_name = aws_glue_job.extract[actions.value].name
    }
  }

  tags = local.common_tags
}
