"""
RNF-M11: health checks del LineageEmitter.
Publica 4 métricas de estado propio en CloudWatch cada 5 minutos.
META-ALERT-1: lineage_emitter_active = 0 durante > 10 min → CRITICAL
"""
import boto3
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class LineageEmitterHealthCheck:
    """
    RNF-M11: publica métricas de salud del LineageEmitter en CloudWatch.
    Namespace: DataPlatform/LineageEmitter
    """

    def __init__(self, namespace: str, job_name: str, environment: str):
        self.cw = boto3.client("cloudwatch")
        self.namespace = namespace
        self.job_name = job_name
        self.environment = environment
        self.dims = [
            {"Name": "job_name", "Value": job_name},
            {"Name": "environment", "Value": environment},
        ]

    def publish(
        self,
        is_active: bool,
        queue_size: int,
        s3_errors_last_hour: int,
        schema_validation_errors: int,
    ) -> None:
        """Publica las 4 métricas de health check."""
        metrics = [
            self._m("lineage_emitter_active", 1 if is_active else 0),
            self._m("lineage_emitter_queue_size", queue_size),
            self._m("lineage_emitter_s3_errors_last_hour", s3_errors_last_hour),
            self._m("lineage_emitter_schema_errors", schema_validation_errors),
        ]
        try:
            self.cw.put_metric_data(Namespace=self.namespace, MetricData=metrics)
            logger.debug(f"Health check publicado: active={is_active}, queue={queue_size}")
        except Exception as e:
            logger.warning(f"Error publicando health check: {e}")

    def _m(self, name: str, value: float) -> dict:
        return {
            "MetricName": name,
            "Value": float(value),
            "Unit": "None",
            "Dimensions": self.dims,
            "Timestamp": datetime.now(timezone.utc),
        }
