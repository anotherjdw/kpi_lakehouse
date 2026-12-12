# modules/finops/main.tf -- cost controls for this data product.
# In every environment: the environment's own Glue log groups, which every job writes to
# through --custom-logGroup-prefix (modules/glue), with a retention, so logs stop growing
# forever. With cost_alerts_enabled (prod only): one monthly budget and one anomaly monitor
# for the data product, dev and prod together, both found by the DataProduct cost allocation
# tag, alerting a cost topic of their own. Neither stops a job; the job limits do.

locals {
  common_tags = merge(var.tags, {
    Environment = var.environment
    ManagedBy   = "terraform"
  })

  # Glue 5.0 turns /aws-glue/jobs/output and /aws-glue/jobs/error into <prefix>/output and
  # <prefix>/error. Terraform creates both first, so their retention is set; a group Glue
  # created itself would keep its logs forever.
  glue_log_group_prefix = "/aws-glue/${var.name_prefix}"

  # One notification per percentage, actual and forecast alike.
  budget_notifications = concat(
    [for p in var.budget_alert_percentages.actual : { type = "ACTUAL", percentage = p }],
    [for p in var.budget_alert_percentages.forecasted : { type = "FORECASTED", percentage = p }],
  )
}

data "aws_caller_identity" "current" {}

resource "aws_cloudwatch_log_group" "glue" {
  for_each = toset(["output", "error"])

  name              = "${local.glue_log_group_prefix}/${each.key}"
  retention_in_days = var.log_retention_days
  tags              = local.common_tags
}

# ---------------------------------------------------------------------------------------
# Cost alerts (prod only)
# ---------------------------------------------------------------------------------------

resource "aws_sns_topic" "cost_alerts" {
  count = var.cost_alerts_enabled ? 1 : 0

  name = "${var.name_prefix}-cost-alerts"
  tags = local.common_tags
}

resource "aws_sns_topic_subscription" "cost_email" {
  count = var.cost_alerts_enabled ? length(var.cost_alert_email) : 0

  topic_arn = aws_sns_topic.cost_alerts[0].arn
  protocol  = "email"
  endpoint  = var.cost_alert_email[count.index]
}

# Replaces the topic's default policy: AWS Budgets and Cost Anomaly Detection may publish,
# only for this account.
data "aws_iam_policy_document" "cost_alerts" {
  count = var.cost_alerts_enabled ? 1 : 0

  statement {
    sid       = "BudgetsPublish"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.cost_alerts[0].arn]
    principals {
      type        = "Service"
      identifiers = ["budgets.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:budgets::${data.aws_caller_identity.current.account_id}:*"]
    }
  }

  statement {
    sid       = "AnomalyDetectionPublish"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.cost_alerts[0].arn]
    principals {
      type        = "Service"
      identifiers = ["costalerts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_sns_topic_policy" "cost_alerts" {
  count = var.cost_alerts_enabled ? 1 : 0

  arn    = aws_sns_topic.cost_alerts[0].arn
  policy = data.aws_iam_policy_document.cost_alerts[0].json
}

# The data product's spend in a month, dev and prod together, against monthly_budget_usd.
# It counts only costs carrying the activated DataProduct tag.
resource "aws_budgets_budget" "monthly" {
  count = var.cost_alerts_enabled ? 1 : 0

  name         = "${var.data_product}-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = [format("user:DataProduct$%s", var.data_product)]
  }

  dynamic "notification" {
    for_each = local.budget_notifications
    content {
      notification_type         = notification.value.type
      threshold_type            = "PERCENTAGE"
      threshold                 = notification.value.percentage
      comparison_operator       = "GREATER_THAN"
      subscriber_sns_topic_arns = [aws_sns_topic.cost_alerts[0].arn]
    }
  }

  tags = local.common_tags

  depends_on = [aws_sns_topic_policy.cost_alerts]
}

# Learns the usual spend of everything tagged DataProduct = <data product>, dev and prod
# together, and reports a cost that departs from it.
resource "aws_ce_anomaly_monitor" "data_product" {
  count = var.cost_alerts_enabled ? 1 : 0

  name         = "${var.data_product}-spend"
  monitor_type = "CUSTOM"

  monitor_specification = jsonencode({
    And            = null
    CostCategories = null
    Dimensions     = null
    Not            = null
    Or             = null

    Tags = {
      # Cost Explorer stores a user-defined cost allocation tag's key with the user: prefix,
      # so a plain key differs from what AWS returns and forces a replacement on every plan.
      Key          = "user:DataProduct"
      MatchOptions = ["EQUALS"]
      Values       = [var.data_product]
    }
  })

  tags = local.common_tags
}

# Each anomaly at once (IMMEDIATE needs a topic), once its cost impact reaches anomaly_alert_usd.
resource "aws_ce_anomaly_subscription" "data_product" {
  count = var.cost_alerts_enabled ? 1 : 0

  name             = "${var.data_product}-spend"
  frequency        = "IMMEDIATE"
  monitor_arn_list = [aws_ce_anomaly_monitor.data_product[0].arn]

  subscriber {
    type    = "SNS"
    address = aws_sns_topic.cost_alerts[0].arn
  }

  threshold_expression {
    dimension {
      key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
      match_options = ["GREATER_THAN_OR_EQUAL"]
      values        = [tostring(var.anomaly_alert_usd)]
    }
  }

  tags = local.common_tags

  depends_on = [aws_sns_topic_policy.cost_alerts]
}
