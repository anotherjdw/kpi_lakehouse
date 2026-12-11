variable "name_prefix" {
  description = "Prefix of the log groups and the cost topic (typically '<data_product>-<environment>')."
  type        = string
}

variable "data_product" {
  description = "Data product name: the DataProduct tag value the budget and the anomaly monitor watch, and the start of their names."
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, prod)."
  type        = string
}

variable "tags" {
  description = "Tags applied to all resources in this module."
  type        = map(string)
  default     = {}
}

variable "cost_alerts_enabled" {
  description = "Whether the budget, the anomaly monitor and the cost topic exist. True in prod only: they cover dev and prod together."
  type        = bool
}

variable "cost_alert_email" {
  description = "Email addresses subscribed to the cost topic, one subscription each."
  type        = list(string)
  sensitive   = true
}

variable "monthly_budget_usd" {
  description = "The data product's monthly budget in USD, dev and prod together."
  type        = number

  validation {
    condition     = var.monthly_budget_usd > 0
    error_message = "monthly_budget_usd must be above 0."
  }
}

variable "budget_alert_percentages" {
  description = "Alert when the month's actual spend, or its forecast, reaches these percentages of the budget."
  type = object({
    actual     = list(number)
    forecasted = list(number)
  })

  validation {
    condition = alltrue([
      for p in concat(var.budget_alert_percentages.actual, var.budget_alert_percentages.forecasted) :
      p == floor(p) && p >= 1 && p <= 1000
    ])
    error_message = "Each budget alert percentage must be a whole number from 1 to 1000."
  }

  validation {
    condition = (
      length(distinct(var.budget_alert_percentages.actual)) == length(var.budget_alert_percentages.actual) &&
      length(distinct(var.budget_alert_percentages.forecasted)) == length(var.budget_alert_percentages.forecasted)
    )
    error_message = "No budget alert percentage may appear twice in one list."
  }
}

variable "log_retention_days" {
  description = "Days the Glue log groups keep their logs."
  type        = number

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be one of CloudWatch Logs' allowed values: 1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288 or 3653."
  }
}

variable "anomaly_alert_usd" {
  description = "Alert when an anomaly's cost impact reaches this many USD."
  type        = number

  validation {
    condition     = var.anomaly_alert_usd > 0
    error_message = "anomaly_alert_usd must be above 0."
  }
}
