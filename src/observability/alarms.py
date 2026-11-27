"""
Configuración programática de las 6 CloudWatch Alarms.
RF-O07 a RF-O12: alertas automáticas sobre el pipeline de streaming.
Complementa la configuración Terraform de infrastructure/cloudwatch.tf.
"""
import boto3
import logging
from typing import List

logger = logging.getLogger(__name__)


def create_all_alarms(
    namespace: str,
    job_names: List[str],
    sns_topic_arn: str,
    environment: str,
    trigger_interval_seconds: int = 300,  # 5 minutos (Silver)
    watermark_tolerance_ms: int = 1_800_000,  # 30 minutos
    consumer_lag_threshold: int = 50_000,
) -> None:
    """Crea las 6 alarmas para todos los jobs activos."""
    cw = boto3.client("cloudwatch")
    for job_name in job_names:
        _create_batch_failed_alarm(cw, namespace, job_name, sns_topic_arn, environment)
        _create_consumer_lag_alarm(
            cw, namespace, job_name, sns_topic_arn, environment, consumer_lag_threshold
        )
        _create_watermark_drop_alarm(cw, namespace, job_name, sns_topic_arn, environment)
        _create_schema_error_alarm(cw, namespace, job_name, sns_topic_arn, environment)
        _create_trigger_saturation_alarm(
            cw, namespace, job_name, sns_topic_arn, environment, trigger_interval_seconds
        )
        _create_watermark_stalled_alarm(
            cw, namespace, job_name, sns_topic_arn, environment, watermark_tolerance_ms
        )
    logger.info(f"6 alarmas creadas para {len(job_names)} jobs en entorno {environment}")


def _create_batch_failed_alarm(cw, ns, job, sns_arn, env):
    """RF-O07: alerta inmediata ante fallo de micro-batch."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-batch-failed-{env}",
        AlarmDescription=(
            f"[RF-O07] Micro-batch fallido en {job} "
            f"(batch_status=1). Revisa LINEAGE_EVENTS."
        ),
        Namespace=ns,
        MetricName="batch_status",
        Dimensions=[
            {"Name": "job_name", "Value": job},
            {"Name": "environment", "Value": env},
        ],
        Period=60,
        EvaluationPeriods=1,
        Statistic="Maximum",
        Threshold=1,
        ComparisonOperator="GreaterThanOrEqualToThreshold",
        AlarmActions=[sns_arn],
        TreatMissingData="notBreaching",
    )


def _create_consumer_lag_alarm(cw, ns, job, sns_arn, env, threshold):
    """RF-O08: alerta ante acumulación sostenida de consumer lag (3 batches consecutivos)."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-consumer-lag-{env}",
        AlarmDescription=(
            f"[RF-O08] Consumer lag sostenido en {job} "
            f"(> {threshold} durante 3 batches)."
        ),
        Namespace=ns,
        MetricName="consumer_lag",
        Dimensions=[{"Name": "job_name", "Value": job}, {"Name": "environment", "Value": env}],
        Period=60,
        EvaluationPeriods=3,
        Statistic="Maximum",
        Threshold=threshold,
        ComparisonOperator="GreaterThanThreshold",
        AlarmActions=[sns_arn],
        TreatMissingData="notBreaching",
    )


def _create_watermark_drop_alarm(cw, ns, job, sns_arn, env):
    """RF-O09: alerta ante descarte anómalo por watermark (> 0.1% del total)."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-watermark-drop-{env}",
        AlarmDescription=f"[RF-O09] Descarte por watermark > 0.1% en {job}. Revisar tolerancia.",
        Namespace=ns,
        Metrics=[
            {
                "Id": "drops",
                "MetricStat": {
                    "Metric": {
                        "Namespace": ns,
                        "MetricName": "rows_dropped_watermark",
                        "Dimensions": [{"Name": "job_name", "Value": job}],
                    },
                    "Period": 60,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "reads",
                "MetricStat": {
                    "Metric": {
                        "Namespace": ns,
                        "MetricName": "input_rows_per_second",
                        "Dimensions": [{"Name": "job_name", "Value": job}],
                    },
                    "Period": 60,
                    "Stat": "Sum",
                },
            },
            {"Id": "drop_rate", "Expression": "drops / reads", "Label": "Watermark Drop Rate"},
        ],
        Period=60,
        EvaluationPeriods=1,
        Threshold=0.001,  # 0.1%
        ComparisonOperator="GreaterThanThreshold",
        AlarmActions=[sns_arn],
    )


def _create_schema_error_alarm(cw, ns, job, sns_arn, env):
    """RF-O10: alerta ante cualquier error de schema (umbral = 0)."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-schema-error-{env}",
        AlarmDescription=f"[RF-O10] Error de schema en {job} (rows_dropped_schema > 0). CRÍTICO.",
        Namespace=ns,
        MetricName="rows_dropped_schema",
        Dimensions=[{"Name": "job_name", "Value": job}, {"Name": "environment", "Value": env}],
        Period=60,
        EvaluationPeriods=1,
        Statistic="Sum",
        Threshold=0,
        ComparisonOperator="GreaterThanThreshold",
        AlarmActions=[sns_arn],
        TreatMissingData="notBreaching",
    )


def _create_trigger_saturation_alarm(cw, ns, job, sns_arn, env, trigger_s):
    """RF-O11: alerta ante saturación del trigger (> 80% del intervalo)."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-trigger-saturation-{env}",
        AlarmDescription=(
            f"[RF-O11] Trigger saturado en {job} "
            f"(> 80% del intervalo). Escalar el cluster."
        ),
        Namespace=ns,
        MetricName="trigger_execution_ms",
        Dimensions=[{"Name": "job_name", "Value": job}, {"Name": "environment", "Value": env}],
        Period=60,
        EvaluationPeriods=1,
        Statistic="Maximum",
        Threshold=trigger_s * 1000 * 0.8,
        ComparisonOperator="GreaterThanThreshold",
        AlarmActions=[sns_arn],
        TreatMissingData="notBreaching",
    )


def _create_watermark_stalled_alarm(cw, ns, job, sns_arn, env, tolerance_ms):
    """RF-O12: alerta ante detención del avance del watermark."""
    cw.put_metric_alarm(
        AlarmName=f"{job}-watermark-stalled-{env}",
        AlarmDescription=(
            f"[RF-O12] Watermark detenido en {job} "
            f"(> 2x tolerancia). Sistema fuente puede estar caído."
        ),
        Namespace=ns,
        MetricName="watermark_lag_ms",
        Dimensions=[{"Name": "job_name", "Value": job}, {"Name": "environment", "Value": env}],
        Period=60,
        EvaluationPeriods=1,
        Statistic="Maximum",
        Threshold=tolerance_ms * 2,
        ComparisonOperator="GreaterThanThreshold",
        AlarmActions=[sns_arn],
        TreatMissingData="notBreaching",
    )
