# variables.tf -- inputs for the kpi_lakehouse CI/CD bootstrap root.

variable "aws_region" {
  description = "AWS region for the bootstrap resources."
  type        = string
  default     = "eu-central-1"
}

variable "data_product" {
  description = "Name of the data product these CI/CD identities serve."
  type        = string
  default     = "kpi_lakehouse"
}

variable "github_repo" {
  description = "GitHub repository in 'owner/repo' form whose Actions workflows may assume these roles. No default -- supply it at apply, e.g. -var 'github_repo=my-org/kpi_lakehouse'."
  type        = string
}

variable "environment" {
  description = "Deployment environment, dev or prod; must match the GitHub Environment the CI jobs bind and the state key given at init. No default, so a plan against dev's state never builds prod's roles."
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "prod_reviewer" {
  description = "GitHub user name of the person who approves each deploy to prod: the prod Environment's required reviewer. Needed only with environment = prod."
  type        = string
  default     = null

  validation {
    condition     = var.environment != "prod" || var.prod_reviewer != null
    error_message = "prod_reviewer is required when environment is prod, e.g. -var 'prod_reviewer=<user>'."
  }
}

variable "owns_account_resources" {
  description = "Whether this data product's prod bootstrap creates the account's billing export: its bucket, the export and the billing database and table. True for the first data product in the account, false for any other, whose apply would otherwise fail on the existing export. Needed only with environment = prod."
  type        = bool
  default     = null

  validation {
    condition     = var.environment != "prod" || var.owns_account_resources != null
    error_message = "owns_account_resources is required when environment is prod, e.g. -var 'owns_account_resources=true'."
  }
}

variable "tfstate_bucket" {
  description = "S3 bucket holding Terraform state for both the main stack and this bootstrap root."
  type        = string
  default     = "kpi-lakehouse-tfstate"
}

variable "scripts_bucket_name" {
  description = "Name of the scripts S3 bucket the deploy/scripts identities write to. Empty falls back to '<data_product>-<environment>-scripts', lower-cased with '_' turned into '-' (local.bucket_prefix), matching the main stack's naming."
  type        = string
  default     = ""
}
