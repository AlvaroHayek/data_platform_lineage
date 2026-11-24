"""
SRS-F-O01: publicación de 12 métricas custom en CloudWatch.
SRS-F-O02: batch_id solo en métricas de estado y calidad (evitar alta cardinalidad).
SRS-F-O03: métrica de overhead del propio LineageEmitter.
SRS-NF-E09: circuit breaker ante no disponibilidad de CloudWatch.
"""
import time
import logging
from datetime import datetime, timezone
from typing import List
import boto3
from .models import LineageEvent

logger = logging.getLogger(__name__)

# Estado del circuit breaker (Principio 5 — degradación elegante)
_cb_open = False
_cb_open_until = 0.0
_cb_failures = 0
CB_THRESHOLD = 3    # fallos consecutivos para abrir
CB_TIMEOUT = 60.0   # segundos con el circuit breaker abierto


class CloudWatchPublisher:
    """
    Publica métricas y logs en Amazon CloudWatch.
    """

    def __init__(self, namespace: str, job_name: str, environment: str):
        self.cw = boto3.client("cloudwatch", region_name="eu-west-1")
        self.namespace = namespace
        self.job_name = job_name
        self.environment = environment
        # Dimensiones siempre presentes en todas las métricas
        self.base_dims = [
            {"Name": "job_name", "Value": job_name},
            {"Name": "environment", "Value": environment},
        ]

    def publish(self, event: LineageEvent) -> None:
        """Publica las 12 métricas del evento de forma asíncrona."""
        global _cb_open, _cb_open_until, _cb_failures

        # SRS-NF-E09: circuit breaker — si está abierto, no intentar publicar
        if _cb_open:
            if time.monotonic() < _cb_open_until:
                logger.warning("Circuit breaker ABIERTO — publicación CloudWatch suspendida")
                return
            else:
                # Half-open: intentar una publicación de prueba
                _cb_open = False
                logger.info("Circuit breaker HALF-OPEN — intentando publicación de prueba")

        t_start = time.monotonic()

        # SRS-F-O02: dimensiones CON batch_id (métricas de estado y calidad)
        dims_with_batch = self.base_dims + [
            {"Name": "batch_id", "Value": str(event.batch_id)}
        ]

        metrics = [
            # ── CON batch_id (correlación con LineageEvent) ────────────────
            self._m("batch_status",
                    0 if event.status == "COMPLETED" else 1, dims_with_batch),
            self._m("batch_duration_ms", event.duration_ms, dims_with_batch),
            self._m("rows_dropped_watermark", event.rows_dropped.watermark, dims_with_batch),
            self._m("rows_dropped_schema", event.rows_dropped.schema_error, dims_with_batch),
            self._m("rows_dropped_null_key", event.rows_dropped.null_key, dims_with_batch),
            self._m("rows_dropped_dedup", event.rows_dropped.dedup, dims_with_batch),
            # ── SIN batch_id (rendimiento — evitar alta cardinalidad) ───────
            self._m("processing_lag_ms", event.processing_lag_ms, self.base_dims),
            self._m("trigger_execution_ms", event.trigger_execution_ms, self.base_dims),
            self._m("watermark_lag_ms", self._compute_watermark_lag(event), self.base_dims),
        ]

        try:
            self.cw.put_metric_data(Namespace=self.namespace, MetricData=metrics)
            _cb_failures = 0  # Reset conteo de fallos
            _cb_open = False

            # SRS-F-O03: métrica de overhead del propio LineageEmitter
            emit_ms = (time.monotonic() - t_start) * 1000
            self.cw.put_metric_data(
                Namespace=self.namespace,
                MetricData=[self._m("lineage_emission_duration_ms", emit_ms, self.base_dims)]
            )

        except Exception as e:
            _cb_failures += 1
            logger.warning(f"Error publicando en CloudWatch (fallo {_cb_failures}): {e}")
            # SRS-NF-E09: abrir el circuit breaker tras CB_THRESHOLD fallos consecutivos
            if _cb_failures >= CB_THRESHOLD:
                _cb_open = True
                _cb_open_until = time.monotonic() + CB_TIMEOUT
                logger.error(f"Circuit breaker ABIERTO por {CB_TIMEOUT}s tras {_cb_failures} fallos")

    def _m(self, name: str, value: float, dims: List[dict]) -> dict:
        return {
            "MetricName": name,
            "Value": float(value),
            "Unit": "None",
            "Dimensions": dims,
            "Timestamp": datetime.now(timezone.utc),
        }

    def _compute_watermark_lag(self, event: LineageEvent) -> float:
        """Calcula la diferencia entre now() y el watermark activo en ms."""
        if not event.watermark_value:
            return 0.0
        try:
            wm = datetime.fromisoformat(event.watermark_value.rstrip("Z"))
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            return max(0.0, (now - wm).total_seconds() * 1000)
        except (ValueError, TypeError):
            return 0.0
