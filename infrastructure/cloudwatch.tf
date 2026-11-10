# CloudWatch: Log Groups, Alarms y Dashboards
# RF-O05, RF-O06: Log Groups con retenciones diferenciadas
# RF-O07 a RF-O12: 6 alarmas automaticas

locals {
  log_groups = {
    bronze      = { name = "/databricks/streaming/bronze",    retention = 30 }
    silver      = { name = "/databricks/streaming/silver",    retention = 30 }
    gold        = { name = "/databricks/streaming/gold",      retention = 30 }
    lineage     = { name = "/databricks/lineage/emitter",     retention = 90 }
    errors      = { name = "/databricks/errors",              retention = 90 }
    performance = { name = "/databricks/performance",         retention = 14 }
  }
}

# Log Groups con retenciones diferenciadas — RF-O05
resource "aws_cloudwatch_log_group" "platform" {
  for_each          = local.log_groups
  name              = each.value.name
  retention_in_days = each.value.retention
}

# SNS Topic para notificaciones de alarmas
resource "aws_sns_topic" "data_platform_alerts" {
  name = "data-platform-alerts-${var.environment}"
}

# Alarma RF-O07: fallo de micro-batch
resource "aws_cloudwatch_metric_alarm" "batch_failed" {
  alarm_name          = "batch-status-failed-${var.environment}"
  alarm_description   = "[RF-O07] Micro-batch fallido (batch_status=1). Revisar LINEAGE_EVENTS."
  namespace           = "DataPlatform/Streaming"
  metric_name         = "batch_status"
  dimensions          = { environment = var.environment }
  period              = 60
  evaluation_periods  = 1
  statistic           = "Maximum"
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  alarm_actions       = [aws_sns_topic.data_platform_alerts.arn]
  treat_missing_data  = "notBreaching"
}

# Alarma RF-O08: consumer lag sostenido
resource "aws_cloudwatch_metric_alarm" "consumer_lag" {
  alarm_name          = "consumer-lag-sustained-${var.environment}"
  alarm_description   = "[RF-O08] Consumer lag sostenido > umbral durante 3 batches."
  namespace           = "DataPlatform/Streaming"
  metric_name         = "consumer_lag"
  dimensions          = { environment = var.environment }
  period              = 60
  evaluation_periods  = 3
  statistic           = "Maximum"
  threshold           = 50000
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.data_platform_alerts.arn]
  treat_missing_data  = "notBreaching"
}

# Alarma RF-O10: error de schema (umbral = 0)
resource "aws_cloudwatch_metric_alarm" "schema_error" {
  alarm_name          = "schema-error-detected-${var.environment}"
  alarm_description   = "[RF-O10] Error de schema detectado (rows_dropped_schema > 0). CRITICO."
  namespace           = "DataPlatform/Streaming"
  metric_name         = "rows_dropped_schema"
  dimensions          = { environment = var.environment }
  period              = 60
  evaluation_periods  = 1
  statistic           = "Sum"
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.data_platform_alerts.arn]
  treat_missing_data  = "notBreaching"
}
