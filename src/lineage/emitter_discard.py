"""
LineageEmitter — núcleo de la plataforma.

SRS-F-L01: captura automática y transparente por micro-batch
SRS-F-L02: captura y valor del watermark activo en el momento de la ejecución (no retrospectiva)
SRS-F-L03: offsets de inicio y fin por topic y partición
SRS-F-L04: desglose de rows_dropped por causa (watermark, null_key, schema_error, dedup)
SRS-F-L07: estado FAILED con mensaje de error completo (max 2000 chars)
SRS-F-L12: degradación elegante ante fallos del lineage store
SRS-F-L13: compatibilidad con OpenLineage (to_openlineage())
SRS-NF-R06: overhead < 2% de la duración del micro-batch (publicación asíncrona)
SRS-NF-E08: fallo del LineageEmitter no interrumpe el pipeline de datos
"""
from __future__ import annotations
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Optional

from .models import LineageEvent, DatasetInfo, RowsDropped, ColumnLineageEntry
from .s3_writer import S3LineageWriter
from .cloudwatch import CloudWatchPublisher
from .schema_validator import validate_lineage_event

logger = logging.getLogger(__name__)

# Importación condicional: permite tests unitarios sin PySpark instalado
try:
    from pyspark.sql.streaming import StreamingQueryListener
    from pyspark.sql.streaming import QueryProgressEvent, QueryTerminatedEvent

    _PYSPARK_AVAILABLE = True
except ImportError:
    StreamingQueryListener = object
    _PYSPARK_AVAILABLE = False
    logger.warning("PySpark no disponible — LineageEmitter en modo mock")


class LineageEmitter(StreamingQueryListener):
    """
    Observador pasivo del ciclo de vida de los queries de Spark Streaming.

    Uso:
        spark.streams.addListener(LineageEmitter(
            job_name="silver_commerce_orders",
            s3_bucket="lineage-store-prod",
            cloudwatch_namespace="DataPlatform/Streaming",
            environment="prod"
        ))

    RF-L01: el job de negocio NO necesita ninguna referencia al LineageEmitter.
    """

    def __init__(
        self,
        job_name: str,
        s3_bucket: str,
        cloudwatch_namespace: str,
        environment: str,
        s3_prefix: str = "",
        max_retries: int = 3,
        thread_pool_size: int = 2,
    ):
        self.job_name = job_name
        self.job_namespace = f"{environment}/databricks"
        self.environment = environment
        self.max_retries = max_retries

        # Componentes de escritura (intercambiables — Principio 9 portabilidad)
        self._s3_writer = S3LineageWriter(bucket=s3_bucket, prefix=s3_prefix)
        self._cw_publisher = CloudWatchPublisher(
            namespace=cloudwatch_namespace,
            job_name=job_name,
            environment=environment,
        )

        # SRS-NF-R06: thread pool separado — no bloquea el hilo de Spark
        # El callback onQueryProgress retorna en < 5ms siempre
        self._executor = ThreadPoolExecutor(
            max_workers=thread_pool_size,
            thread_name_prefix="lineage-emitter",
        )
        self._last_progress = None

        logger.info(
            f"[RF-L01] LineageEmitter registrado: "
            f"job={job_name}, bucket={s3_bucket}, env={environment}"
        )

    # ── StreamingQueryListener callbacks ─────────────────────────────────────

    def onQueryStarted(self, event) -> None:
        logger.info(f"StreamingQuery iniciada: id={event.id}, name={event.name}")

    def onQueryProgress(self, event) -> None:
        """
        RF-L02: captura en el momento de la ejecución.
        Retorna el control a Spark en < 5ms (todo el trabajo es asíncrono).
        """
        t_callback_start = time.monotonic()

        try:
            self._last_progress = event.progress
            lineage_event = self._build_lineage_event(event.progress, status="COMPLETED")
            # Publicación asíncrona: no bloquea el hilo de Spark (SRS-NF-R06)
            self._executor.submit(self._emit_with_retry, lineage_event)

        except Exception as e:
            # SRS-NF-E08: la excepción se captura antes de propagarse a Spark
            logger.error(f"Error en onQueryProgress: {e}", exc_info=True)

        finally:
            elapsed_ms = (time.monotonic() - t_callback_start) * 1000
            logger.debug(f"onQueryProgress completado en {elapsed_ms:.2f}ms")

    def onQueryTerminated(self, event) -> None:
        """RF-L09: estado FAILED con mensaje de error completo."""
        if event.exception:
            try:
                lineage_event = self._build_lineage_event(
                    self._last_progress,
                    status="FAILED",
                    error_message=str(event.exception)[:2000],
                )
                self._executor.submit(self._emit_with_retry, lineage_event)
                logger.error(f"[RF-L09] Job terminado con error: {event.exception[:200]}")
            except Exception as e:
                # SRS-NF-E08: nunca propagamos excepciones desde el listener
                logger.error(f"Error procesando onQueryTerminated: {e}")
        else:
            logger.info("StreamingQuery terminada normalmente")

    # ── Construcción del LineageEvent ─────────────────────────────────────────

    def _build_lineage_event(
        self,
        progress,
        status: str,
        error_message: Optional[str] = None,
    ) -> LineageEvent:
        """Construye el LineageEvent completo desde StreamingQueryProgress."""
        if progress is None:
            progress = _MockProgress()

        return LineageEvent(
            job_name=self.job_name,
            job_namespace=self.job_namespace,
            batch_id=getattr(progress, "batchId", 0),
            status=status,
            error_message=error_message,
            # SRS-F-L03: offsets por topic y partición
            batch_start_offsets=_parse_start_offsets(progress),
            batch_end_offsets=_parse_end_offsets(progress),
            # SRS-F-L07: datasets de entrada y salida
            input_datasets=_build_input_datasets(progress),
            output_datasets=[] if status == "FAILED" else _build_output_datasets(progress),
            # SRS-F-L06: linaje de columna (transformaciones declarativas)
            column_lineage=_extract_column_lineage(progress),
            # SRS-F-L04: registros descartados por causa
            rows_dropped=self._compute_rows_dropped(progress),
            # SRS-F-L02: watermark activo en el momento de ejecución
            watermark_value=_get_watermark_value(progress),
            duration_ms=_get_duration_ms(progress),
            processing_lag_ms=self._compute_lag(progress),
            trigger_execution_ms=_get_trigger_execution_ms(progress),
        )

    def _compute_rows_dropped(self, progress) -> RowsDropped:
        """
        RF-L04: extrae el desglose de rows_dropped desde stateOperators.
        numRowsDroppedByWatermark está disponible en StreamingQueryProgress
        desde Spark 2.4.
        """
        state_ops = getattr(progress, "stateOperators", None) or []
        watermark_drops = sum(getattr(op, "numRowsDroppedByWatermark", 0) for op in state_ops)
        return RowsDropped(
            watermark=watermark_drops,
            null_key=self._count_null_drops(progress),
            schema_error=self._count_schema_drops(progress),
            dedup=self._count_dedup_drops(progress),
        )

    def _count_null_drops(self, progress) -> int:
        """Extrae el recuento de registros descartados por clave primaria nula."""
        # Disponible en los custom metrics del Silver job si se instrumenta
        metrics = getattr(progress, "observedMetrics", {}) or {}
        return int(metrics.get("null_key_drops", 0))

    def _count_schema_drops(self, progress) -> int:
        """Extrae el recuento de registros descartados por error de schema."""
        metrics = getattr(progress, "observedMetrics", {}) or {}
        return int(metrics.get("schema_error_drops", 0))

    def _count_dedup_drops(self, progress) -> int:
        """Extrae el recuento de registros descartados por deduplicación."""
        state_ops = getattr(progress, "stateOperators", None) or []
        if not state_ops:
            return 0
        # El número de duplicados eliminados es la diferencia entre
        # los registros que entran al estado y los que salen
        total_input = sum(getattr(op, "numRowsTotal", 0) for op in state_ops)
        total_output = sum(getattr(op, "numRowsUpdated", 0) for op in state_ops)
        return max(0, total_input - total_output)

    def _compute_lag(self, progress) -> int:
        """Calcula el processing lag en ms desde event_time al processing_time."""
        try:
            event_time = getattr(progress, "eventTime", {}) or {}
            max_et = event_time.get("max", None)
            if not max_et:
                return 0
            proc_time = getattr(progress, "timestamp", None)
            if not proc_time:
                return 0
            et_dt = datetime.fromisoformat(max_et.rstrip("Z"))
            pt_dt = datetime.fromisoformat(proc_time.rstrip("Z"))
            return max(0, int((pt_dt - et_dt).total_seconds() * 1000))
        except Exception:
            return 0

    # ── Emisión con reintentos ────────────────────────────────────────────────

    def _emit_with_retry(self, event: LineageEvent) -> None:
        """
        RF-L14: 3 reintentos con backoff exponencial (1s, 2s, 4s).
        RNF-E08: si falla definitivamente, solo loguea — NO detiene el pipeline.
        """
        for attempt in range(self.max_retries):
            try:
                # SRS-NF-O08: validación contra JSON Schema antes de escribir
                validate_lineage_event(event)
                # Escritura en S3 (SRS-F-L08)
                s3_path = self._s3_writer.write(event)
                # Publicación en CloudWatch (SRS-F-O01, SRS-F-O02)
                self._cw_publisher.publish(event)
                logger.info(
                    f"[RF-L02] LineageEvent emitido: "
                    f"job={event.job_name} batch_id={event.batch_id} "
                    f"status={event.status} path={s3_path}"
                )
                return  # Éxito — salir del bucle

            except Exception as e:
                wait_s = 2**attempt  # Backoff exponencial: 1s, 2s, 4s
                level = logging.WARNING if attempt < self.max_retries - 1 else logging.ERROR
                logger.log(
                    level,
                    f"[RF-L14] Reintento {attempt + 1}/{self.max_retries} "
                    f"(batch_id={event.batch_id}): {e}",
                )
                if attempt < self.max_retries - 1:
                    time.sleep(wait_s)

        # SRS-NF-E08: fallo definitivo — el pipeline continúa sin interrupciones
        logger.error(
            f"[RNF-E08] Fallo definitivo al emitir LineageEvent "
            f"batch_id={event.batch_id}. El pipeline continúa normalmente."
        )


# ── Funciones de extracción desde StreamingQueryProgress ─────────────────────


def _parse_start_offsets(progress) -> dict:
    """RF-L03: extrae los offsets de inicio por topic y partición."""
    sources = getattr(progress, "sources", None) or []
    result = {}
    for source in sources:
        desc = getattr(source, "description", "") or ""
        start = getattr(source, "startOffset", None)
        if start and desc:
            result[desc] = start if isinstance(start, dict) else json.loads(str(start))
    return result


def _parse_end_offsets(progress) -> dict:
    """RF-L03: extrae los offsets de fin por topic y partición."""
    sources = getattr(progress, "sources", None) or []
    result = {}
    for source in sources:
        desc = getattr(source, "description", "") or ""
        end = getattr(source, "endOffset", None)
        if end and desc:
            result[desc] = end if isinstance(end, dict) else json.loads(str(end))
    return result


def _build_input_datasets(progress) -> list:
    """RF-L07: construye la lista de datasets de entrada."""
    sources = getattr(progress, "sources", None) or []
    datasets = []
    for source in sources:
        num_rows = getattr(source, "numInputRows", 0)
        event_time = getattr(progress, "eventTime", {}) or {}
        datasets.append(
            DatasetInfo(
                name=getattr(source, "description", "unknown"),
                namespace="kafka",
                path=getattr(source, "description", ""),
                format="kafka",
                num_rows_read=num_rows,
                min_event_time=event_time.get("min"),
                max_event_time=event_time.get("max"),
            )
        )
    return datasets


def _build_output_datasets(progress) -> list:
    """RF-L07: construye la lista de datasets de salida."""
    sink = getattr(progress, "sink", None)
    if not sink:
        return []
    num_rows = getattr(progress, "numOutputRows", 0)
    return [
        DatasetInfo(
            name=getattr(sink, "description", "unknown"),
            namespace="s3",
            path=getattr(sink, "description", ""),
            format="delta",
            num_rows_written=num_rows,
        )
    ]


def _extract_column_lineage(progress) -> list:
    """
    RF-L08: extrae el linaje de columna del analyzed logical plan.
    Cobertura: 100% para transformaciones declarativas.
    Cobertura parcial: UDFs (opacas para el analizador de planes).
    """
    # En implementación real: acceso via SparkContext internals
    # spark._jvm.org.apache.spark.sql.execution.QueryExecution
    # Para la versión de referencia se retorna lista vacía y se
    # documenta como limitación 7 del Capítulo 1
    return []


def _get_watermark_value(progress) -> Optional[str]:
    """RF-L05: extrae el watermark activo del StreamingQueryProgress."""
    try:
        event_time = getattr(progress, "eventTime", {}) or {}
        return event_time.get("watermark")
    except Exception:
        return None


def _get_duration_ms(progress) -> int:
    """Extrae la duración total del trigger."""
    try:
        duration = getattr(progress, "durationMs", {}) or {}
        if isinstance(duration, dict):
            return int(duration.get("triggerExecution", 0))
        return 0
    except Exception:
        return 0


def _get_trigger_execution_ms(progress) -> int:
    """Extrae el tiempo de ejecución del trigger."""
    return _get_duration_ms(progress)


class _MockProgress:
    """Objeto mock para tests y para onQueryTerminated sin progreso previo."""

    batchId = -1
    sources = []
    stateOperators = []
    eventTime = {}
    durationMs = {}
    sink = None
    numOutputRows = 0
    observedMetrics = {}
    timestamp = datetime.now(timezone.utc).isoformat()
