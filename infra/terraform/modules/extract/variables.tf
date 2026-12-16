# modules/extract/variables.tf

variable "name_prefix" {
  description = "Prefix applied to the extracts' Glue jobs, trigger, connection and security group (typically '<data_product>-<environment>')."
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, prod). Each server's entry for it is the one used."
  type        = string
}

variable "servers" {
  description = "Database servers keyed by name, from source_servers.yaml: the team that owns their extracts (each extract's Owner tag), the Glue cron expression that starts them, in UTC, the minutes a run may take, and per environment the Aurora cluster's identifier, the database and the user the extracts log in as with IAM. Rebuilt by engineering-automation."
  type = map(object({
    owner           = string
    schedule        = string
    timeout_minutes = number
    environments = map(object({
      cluster  = string
      database = string
      user     = string
    }))
  }))

  validation {
    condition = alltrue([
      for server in values(var.servers) :
      server.timeout_minutes == floor(server.timeout_minutes) && server.timeout_minutes >= 2 && server.timeout_minutes <= 10079
    ])
    error_message = "Each server's timeout_minutes must be a whole number from 2 to 10079."
  }
}

variable "extracts" {
  description = "Extracts keyed by source contract: the server holding its table, and the layer and dataset of the contract's folder. Rebuilt by engineering-automation."
  type = map(object({
    server  = string
    layer   = string
    dataset = string
  }))

  validation {
    condition     = alltrue([for extract in values(var.extracts) : contains(keys(var.servers), extract.server)])
    error_message = "Each extract's server must be a key of servers."
  }
}

variable "role_arn" {
  description = "ARN of the IAM role every extract runs as (module.iam's extract role). Null in an environment without extracts."
  type        = string
  default     = null
}

variable "bucket_names" {
  description = "Bucket names keyed by layer (module.s3.bucket_names): where each extract writes its rows and its watermark file."
  type        = map(string)
}

variable "scripts_bucket_name" {
  description = "Name of the S3 bucket holding the entry scripts, the shared code zip and the temp directory."
  type        = string
}

variable "package_object_key" {
  description = "S3 key of the shared first-party code zip passed to every extract via --extra-py-files."
  type        = string
  default     = "lib/kpi_lakehouse.zip"
}

variable "log_group_prefix" {
  description = "Passed to every extract as --custom-logGroup-prefix, as to every ETL job, so its run record lands in the environment's own log group."
  type        = string
}

variable "schedules_enabled" {
  description = "Whether each server's scheduled trigger is enabled. A disabled trigger exists but never starts its extracts."
  type        = bool
}

variable "tags" {
  description = "Tags applied to all resources in this module."
  type        = map(string)
  default     = {}
}
