# providers.tf -- bootstrap root for the kpi_lakehouse CI/CD identities.
# Applied ONCE by an admin (see README.md); its state is deliberately separate
# from the main stack's, because the deploy role created here is what applies
# the main stack -- it must never be managed by the state it mutates.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.0"
    }
    # The repository's CI settings: its Environments, their secrets, the rules on main.
    github = {
      source  = "integrations/github"
      version = "~> 6.0"
    }
  }

  # The state key is given per environment at init, since a backend block can't read variables:
  #   terraform init -backend-config="key=kpi_lakehouse/<env>/bootstrap/terraform.tfstate"
  backend "s3" {
    bucket       = "kpi-lakehouse-tfstate"
    region       = "eu-central-1"
    encrypt      = true
    use_lockfile = true
  }
}

# Authenticates with the token in the GITHUB_TOKEN environment variable (see README.md):
# it needs admin rights on the repository.
provider "github" {
  owner = split("/", var.github_repo)[0]
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      DataProduct = "kpi_lakehouse"
      ManagedBy   = "terraform"
      Component   = "cicd-bootstrap"
      Environment = var.environment
    }
  }
}
