aws_region   = "eu-central-1"
environment  = "dev"
data_product = "kpi_lakehouse"

bucket_names = {
  raw          = "raw"
  preprocessed = "preprocessed"
  processed    = "processed"
  scripts      = "scripts"
}

tags = {
  DataProduct = "kpi_lakehouse"
  Project     = "kpi_lakehouse"
  Environment = "dev"
  ManagedBy   = "terraform"
}

schedules_enabled   = false
alerts_enabled      = false
data_expiry_days    = 7
ingestion_enabled   = false
cost_alerts_enabled = false

# An expired object becomes a noncurrent version (the buckets are versioned), kept this many
# days, so dev's buckets are really empty a day after the expiry, not 90 days after it.
noncurrent_version_expiration_days = 1

# Not a secret: dev subscribes no address (alerts_enabled = false), and the variable has no
# default, so dev's plan would otherwise ask for one.
alert_email = []

# The same for the cost topic, which dev doesn't have (cost_alerts_enabled = false).
cost_alert_email = []
