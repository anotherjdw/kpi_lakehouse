# modules/load/variables.tf

variable "name_prefix" {
  description = "Prefix applied to the loads' Glue jobs and triggers (typically '<data_product>-<environment>')."
  type        = string
}

variable "project" {
  description = "The data product, which each load marks its schema with: another project's loads refuse the schema."
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, prod). Each server's entry for it is the one used."
  type        = string
}

variable "servers" {
  description = "Database servers keyed by name, from destination_servers.yaml: the minutes a load may take, its Glue workers on Flex and their cost per hour in USD, and per environment the Aurora cluster's identifier, the database, the login the loads log in as with IAM, the schema they write and the reader roles. Nulls are written resolved (60 minutes, 2 G.1X). Rebuilt by engineering-automation."
  type = map(object({
    timeout_minutes   = number
    worker_type       = string
    number_of_workers = number
    cost_per_hour_usd = string
    environments = map(object({
      cluster  = string
      database = string
      user     = string
      schema   = string
      readers  = list(string)
    }))
  }))

  validation {
    condition = alltrue([
      for server in values(var.servers) :
      server.timeout_minutes == floor(server.timeout_minutes) && server.timeout_minutes >= 2 && server.timeout_minutes <= 10079
    ])
    error_message = "Each server's timeout_minutes must be a whole number from 2 to 10079."
  }

  validation {
    condition     = alltrue([for server in values(var.servers) : contains(["G.1X", "G.2X"], server.worker_type)])
    error_message = "Each server's worker_type must be G.1X or G.2X, the types Flex takes."
  }

  validation {
    condition = alltrue([
      for server in values(var.servers) :
      server.number_of_workers == floor(server.number_of_workers) && server.number_of_workers >= 2
    ])
    error_message = "Each server's number_of_workers must be a whole number of at least 2."
  }
}

variable "loads" {
  description = "Loads keyed by output contract: the server it loads into, the layer and dataset of the output's folder (the dataset is also the table's name), the ETL job that writes it and the team that owns it (the job's Owner tag). Rebuilt by engineering-automation."
  type = map(object({
    destination = string
    layer       = string
    dataset     = string
    job         = string
    owner       = string
  }))

  validation {
    condition     = alltrue([for load in values(var.loads) : contains(keys(var.servers), load.destination)])
    error_message = "Each load's destination must be a key of servers."
  }
}

variable "clusters" {
  description = "This environment's clusters with a Glue connection, by identifier (module.extract.clusters): the connection's name, the writer endpoint, the port and the cluster's resource id."
  type = map(object({
    connection_name = string
    endpoint        = string
    port            = number
    resource_id     = string
  }))
}

variable "etl_job_names" {
  description = "The ETL jobs' full Glue names, keyed by job (module.glue.job_names), whose success starts their loads."
  type        = map(string)
}

variable "job_workflows" {
  description = "The full Glue workflow name of each ETL job that runs in one, keyed by job (module.glue.job_workflows): its load's trigger joins that workflow. The load of a job left out gets no trigger."
  type        = map(string)
}

variable "role_arn" {
  description = "ARN of the IAM role every load runs as (module.iam's load role). Null in an environment without loads."
  type        = string
  default     = null
}

variable "bucket_names" {
  description = "Bucket names keyed by layer (module.s3.bucket_names): where each load reads its output's folders and keeps its watermark file."
  type        = map(string)
}

variable "scripts_bucket_name" {
  description = "Name of the S3 bucket holding the entry scripts, the shared code zip, the temp directory and the keep lists."
  type        = string
}

variable "package_object_key" {
  description = "S3 key of the shared first-party code zip passed to every load via --extra-py-files."
  type        = string
  default     = "lib/kpi_lakehouse.zip"
}

variable "log_group_prefix" {
  description = "Passed to every load as --custom-logGroup-prefix, as to every ETL job, so its run record lands in the environment's own log group."
  type        = string
}

variable "rewrite_keep_lists" {
  description = "Whether every apply writes the keep lists again: true where the buckets expire every object (dev), so a keep list never expires between an apply and its loads."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags applied to all resources in this module."
  type        = map(string)
  default     = {}
}
