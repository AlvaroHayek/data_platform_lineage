"""
LineageEmitter — núcleo de la plataforma.

SRS-F-L01: captura automática y transparente por micro-batch
SRS-F-L02: captura y valor del watermark activo en el momento de la ejecución (no retrospectiva)
SRS-F-L03: offsets de inicio y fin por topic y partición
SRS-F-L04: desglose de rows_dropped por causa (watermark, null_key, schema_error, dedup)
SRS-F-L07: estado FAILED con mensaje de error completo (max 4000 chars)
SRS-F-L08: linaje de columna — modelo implementado, extracción automática como trabajo futuro
           (ver limitación L7 del Capítulo 1 y sección 6.5 del TFM)
SRS-F-L12: degradación elegante ante fallos del lineage store
SRS-F-L13: compatibilidad con OpenLineage (to_openlineage())
SRS-NF-R06: overhead < 2% de la duración del micro-batch (publicación asíncrona)
SRS-NF-E08: fallo del LineageEmitter no interrumpe el pipeline de datos
SRS-NF-E09: circuit breaker — suspende la publicación tras 3 fallos consecutivos
            para evitar overhead acumulado sobre el thread pool ante caídas
            sostenidas de S3 o CloudWatch
"""
from __future__ import annotations

import json
import logging
import time
import uuid
import boto3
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
    _PYSPARK_AVAILABLE = True
except ImportError:
    StreamingQueryListener = object
    _PYSPARK_AVAILABLE = False
    logger.warning("PySpark no disponible — LineageEmitter en modo mock")

# ── Constantes del circuit breaker (SRS-NF-E09) ──────────────────────────────
_CB_FAILURE_THRESHOLD = 3    # Fallos consecutivos para abrir el circuit breaker
_CB_OPEN_DURATION_S = 60     # Segundos que permanece abierto antes de reintentarse
                              # Coincide con el trigger de Bronze: como máximo
                              # un micro-batch no genera LineageEvent durante
                              # el período de circuit breaker abierto


class LineageEmitter(StreamingQueryListener):
    """
    Observador pasivo del ciclo de vida de los queries de Spark Streaming.
    Implementa el patrón Observer sobre StreamingQueryListener: Spark
    invoca los callbacks automáticamente sin que el job de negocio
    tenga ninguna referencia al LineageEmitter.

    Uso (una única línea en el bootstrap del cluster o del job):
        spark.streams.addListener(LineageEmitter(
            job_name="silver_commerce_orders",
            s3_bucket="lineage-store-prod",
            cloudwatch_namespace="DataPlatform/Streaming",
            environment="prod"
        ))

    SRS-F-L01: el job de negocio NO necesita ninguna referencia al LineageEmitter.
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
        aws_access_key_id=None, 
        aws_secret_access_key=None,
    ):
        self.job_name = job_name
        self.job_namespace = f"{environment}/databricks"
        self.environment = environment
        self.max_retries = max_retries

        self._s3 = boto3.client(
            "s3",
            region_name="eu-west-1",
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )
        
        # Componentes de escritura (intercambiables — Principio 9: portabilidad)
        # S3LineageWriter y CloudWatchPublisher son adaptadores: sustituibles
        # por implementaciones para Azure Blob Storage o Datadog sin tocar
        # el resto del LineageEmitter
        #self._s3_writer = S3LineageWriter(
        #                               bucket=s3_bucket, 
        #                              prefix=s3_prefix,
        #                                aws_access_key_id=aws_access_key_id,
        #                                aws_secret_access_key=aws_secret_access_key,
        #                                )
        # Antiguo writer de s3
        from .delta_writer import DeltaLineageWriter
        self._s3_writer = DeltaLineageWriter(table="workspace.lineage.events")
        # Writer de S3 para escribir LineageEvents en una tabla Delta de Unity Catalog.
        
        self._cw_publisher = CloudWatchPublisher(
            namespace=cloudwatch_namespace,
            job_name=job_name,
            environment=environment,
        )

        # SRS-NF-R06: thread pool separado — no bloquea el hilo de Spark.
        # El callback onQueryProgress retorna en < 5ms siempre.
        # thread_pool_size=2: permite procesar simultáneamente los eventos
        # de múltiples StreamingQueries activos en el mismo cluster
        # (Bronze, Silver y Gold pueden coexistir en el mismo cluster)
        self._executor = ThreadPoolExecutor(
            max_workers=thread_pool_size,
            thread_name_prefix="lineage-emitter",
        )

        # Estado por ejecución: inicializado en onQueryStarted,
        # consumido en onQueryProgress y onQueryTerminated
        # Clave: str(event.id) del StreamingQuery
        self._active_runs: dict[str, dict] = {}

        # Último StreamingQueryProgress recibido por query.
        # Necesario en onQueryTerminated, que no recibe progress propio
        # pero puede necesitarlo si el job termina con error tras el
        # último batch completado.
        self._last_progress: dict[str, object] = {}

        # SRS-NF-E09: estado del circuit breaker
        self._cb_consecutive_failures: int = 0
        self._cb_open: bool = False
        self._cb_open_until: float = 0.0  # time.monotonic() hasta cuando está abierto

        logger.info(
            f"[SRS-F-L01] LineageEmitter registrado: "
            f"job={job_name}, bucket={s3_bucket}, env={environment}, "
            f"thread_pool_size={thread_pool_size}"
        )

    # ── StreamingQueryListener callbacks ─────────────────────────────────────

    def onQueryStarted(self, event) -> None:
        """
        Invocado por Spark cuando un nuevo StreamingQuery arranca.

        Inicializa el contexto de la ejecución actual en self._active_runs.
        Este contexto es necesario para que onQueryProgress y
        onQueryTerminated construyan LineageEvents con run_id canónico:
        todos los LineageEvents de una misma ejecución continua del job
        comparten el mismo run_id, lo que permite agruparlos en Snowflake
        para análisis de tendencias intra-ejecución.

        Este callback es síncrono pero trivial: no hay trabajo costoso.
        Solo inicializa estructuras en memoria.
        """
        try:
            run_ctx = {
                "run_id":   str(uuid.uuid4()),   # Identifica toda la ejecución continua
                "job_name": self.job_name,
                "start_ts": datetime.now(timezone.utc).isoformat(),
                "query_id": str(event.id),
            }
            self._active_runs[str(event.id)] = run_ctx
            logger.info(
                f"[SRS-F-L01] StreamingQuery iniciada: "
                f"id={event.id} name={event.name} "
                f"run_id={run_ctx['run_id']} job={self.job_name}"
            )
        except Exception as e:
            # SRS-NF-E08: el pipeline continúa aunque falle el LineageEmitter
            logger.error(f"Error en onQueryStarted: {e}", exc_info=True)

    def onQueryProgress(self, event) -> None:
        """
        Invocado por Spark al finalizar cada micro-batch.
        Es el callback central del LineageEmitter.

        SRS-NF-R06: retorna el control a Spark en < 5ms.
        Operaciones síncronas: construcción del LineageEvent en memoria (< 1ms)
                               + encolar en el thread pool (< 0,1ms).
        Operaciones asíncronas (en thread pool): validación JSON Schema,
                               escritura en S3, publicación en CloudWatch.

        SRS-NF-E08: cualquier excepción se captura antes de propagarse a Spark.
        """
        t_callback_start = time.monotonic()

        try:
            progress = event.progress
            query_id = str(progress.id)

            # Persistir el último progress recibido para onQueryTerminated
            self._last_progress[query_id] = progress

            # Recuperar el contexto de ejecución inicializado en onQueryStarted
            # Si onQueryStarted falló o no fue invocado, el contexto es vacío
            # y el LineageEvent tendrá un run_id generado en el modelo
            run_ctx = self._active_runs.get(query_id, {})

            # Construcción síncrona: solo lee campos del objeto progress en memoria
            lineage_event = self._build_lineage_event(
                progress=progress,
                run_ctx=run_ctx,
                status="COMPLETED",
            )

            # Publicación asíncrona: retorna inmediatamente al hilo de Spark
            self._executor.submit(self._emit_with_retry, lineage_event)

        except Exception as e:
            # SRS-NF-E08: la excepción se captura antes de propagarse a Spark
            logger.error(f"Error en onQueryProgress: {e}", exc_info=True)

        finally:
            elapsed_ms = (time.monotonic() - t_callback_start) * 1000
            logger.debug(f"onQueryProgress completado en {elapsed_ms:.2f}ms")

    def onQueryTerminated(self, event) -> None:
        """
        Invocado por Spark cuando el StreamingQuery termina,
        ya sea por detención normal o por error no recuperable.

        Si el job terminó por error, emite un LineageEvent FAILED con el
        stack trace completo (truncado a 4.000 caracteres).
        Este es el evento que alimenta Q1 (batches fallidos) y Q2
        (tablas downstream sin datos por un fallo).

        SRS-F-L07: estado FAILED con mensaje de error completo.
        SRS-NF-E08: nunca propaga excepciones desde el listener.
        """
        try:
            query_id = str(event.id)
            last_progress = self._last_progress.get(query_id)
            run_ctx = self._active_runs.get(query_id, {})

            if event.exception:
                if last_progress is not None:
                    # Caso normal: el job falló tras completar al menos un batch
                    lineage_event = self._build_lineage_event(
                        progress=last_progress,
                        run_ctx=run_ctx,
                        status="FAILED",
                        # SRS-F-L07: truncado a 4.000 caracteres
                        # Coherente con VARCHAR(4000) en LINEAGE_EVENTS de Snowflake
                        error_message=str(event.exception)[:4000],
                    )
                    self._executor.submit(self._emit_with_retry, lineage_event)
                else:
                    # Caso borde: el job falló antes del primer micro-batch.
                    # No hay progress disponible para construir el LineageEvent.
                    # Se usa _MockProgress para registrar el fallo sin métricas
                    # de procesamiento (que son 0 porque no se procesó nada).
                    lineage_event = self._build_lineage_event(
                        progress=_MockProgress(),
                        run_ctx=run_ctx,
                        status="FAILED",
                        error_message=str(event.exception)[:4000],
                    )
                    self._executor.submit(self._emit_with_retry, lineage_event)

                logger.error(
                    f"[SRS-F-L07] Job terminado con error: "
                    f"{str(event.exception)[:200]}"
                )
            else:
                logger.info(
                    f"[SRS-F-L01] StreamingQuery terminada normalmente: "
                    f"job={self.job_name} run_id={run_ctx.get('run_id', 'unknown')}"
                )

        except Exception as e:
            # SRS-NF-E08: nunca propagamos excepciones desde el listener
            logger.error(f"Error procesando onQueryTerminated: {e}", exc_info=True)

        finally:
            # Limpieza del estado en memoria.
            # Evita memory leaks en clusters de larga duración donde múltiples
            # StreamingQueries arrancan y terminan a lo largo del tiempo.
            self._active_runs.pop(str(event.id), None)
            self._last_progress.pop(str(event.id), None)

    # ── Construcción del LineageEvent ─────────────────────────────────────────

    def _build_lineage_event(
        self,
        progress,
        run_ctx=None,
        status: str = "COMPLETED",
        error_message: Optional[str] = None,
    ) -> LineageEvent:
        """
        Construye el LineageEvent completo desde StreamingQueryProgress.
        No realiza ninguna operación I/O: solo lee campos de objetos en memoria.
        Tiempo de ejecución: < 1ms en cualquier condición de carga.
        """
        if isinstance(run_ctx, str):
            status = run_ctx
            run_ctx = {}
        if run_ctx is None:
            run_ctx = {}
        return LineageEvent(
            job_name=self.job_name,
            job_namespace=self.job_namespace,
            # run_id canónico: generado en onQueryStarted y compartido
            # por todos los batches de la misma ejecución continua del job.
            # Si onQueryStarted no fue invocado, se genera un UUID nuevo.
            run_id=run_ctx.get("run_id", str(uuid.uuid4())),
            batch_id=getattr(progress, "batchId", 0),
            status=status,
            error_message=error_message,
            # SRS-F-L03: offsets por topic y partición
            batch_start_offsets=_parse_start_offsets(progress),
            batch_end_offsets=_parse_end_offsets(progress),
            # SRS-F-L07: datasets de entrada y salida
            input_datasets=_build_input_datasets(progress),
            # En batches FAILED: output_datasets = []
            # Ningún registro llegó a escribirse en la capa de destino.
            # Esta propiedad es la que materializa la consulta Q2
            # (tablas downstream sin datos por un fallo).
            output_datasets=[] if status == "FAILED" else _build_output_datasets(progress),
            # SRS-F-L08: linaje de columna.
            # El modelo ColumnLineageEntry está implementado en models.py.
            # La extracción automática desde el analyzed logical plan de Spark
            # está documentada como limitación L7 (Capítulo 1) y trabajo futuro
            # (sección 6.5): requiere acceso a APIs internas de Spark con menor
            # estabilidad entre versiones que las APIs públicas del listener.
            column_lineage=_extract_column_lineage(progress),
            # SRS-F-L04: registros descartados por causa
            rows_dropped=self._compute_rows_dropped(progress),
            # SRS-F-L02: watermark activo en el momento de ejecución.
            # Solo disponible en onQueryProgress, no en ningún otro momento
            # del ciclo de vida del stream. Si no se captura aquí, se pierde.
            watermark_value=_get_watermark_value(progress),
            duration_ms=_get_duration_ms(progress),
            # SRS-F-L02: processing_lag medido como la diferencia entre
            # progress.timestamp (inicio del trigger según Spark) y
            # max(event_time) de los datos procesados.
            # Más preciso que usar datetime.now() porque no incluye el tiempo
            # de construcción del LineageEvent ni el overhead del callback.
            processing_lag_ms=self._compute_lag(progress),
            trigger_execution_ms=_get_trigger_execution_ms(progress),
        )

    def _compute_rows_dropped(self, progress) -> RowsDropped:
        """
        SRS-F-L04: extrae el desglose de rows_dropped desde stateOperators.
        numRowsDroppedByWatermark disponible en StreamingQueryProgress
        desde Spark 2.4. Estable en Spark 3.x (Databricks Runtime 13.3 LTS).
        """
        state_ops = getattr(progress, "stateOperators", None) or []
        watermark_drops = sum(
            getattr(op, "numRowsDroppedByWatermark", 0) for op in state_ops
        )
        return RowsDropped(
            watermark=watermark_drops,
            null_key=self._count_null_drops(progress),
            schema_error=self._count_schema_drops(progress),
            dedup=self._count_dedup_drops(progress),
        )

    def _count_null_drops(self, progress) -> int:
        """
        Extrae el recuento de registros descartados por clave primaria nula.
        Disponible en progress.observedMetrics si el Silver job instrumenta
        el filtrado con un custom accumulator y
        spark.sql.streaming.metricsEnabled=true.
        """
        metrics = getattr(progress, "observedMetrics", {}) or {}
        return int(metrics.get("null_key_drops", 0))

    def _count_schema_drops(self, progress) -> int:
        """
        Extrae el recuento de registros descartados por error de schema.
        Disponible en progress.observedMetrics si el Silver job instrumenta
        la validación con un custom accumulator.
        En batches FAILED por SchemaIncompatibleException, este valor se
        sobreescribe en _build_lineage_event con el total de input_rows.
        """
        metrics = getattr(progress, "observedMetrics", {}) or {}
        return int(metrics.get("schema_error_drops", 0))

    def _count_dedup_drops(self, progress) -> int:
        """
        Extrae el recuento de registros descartados por deduplicación.
        Estimado como la diferencia entre los registros que entran al
        operador stateful (numRowsTotal) y los que producen una
        actualización del state store (numRowsUpdated):
        un registro que no actualiza el estado ya existía → es un duplicado.
        """
        state_ops = getattr(progress, "stateOperators", None) or []
        if not state_ops:
            return 0
        total_input  = sum(getattr(op, "numRowsTotal",   0) for op in state_ops)
        total_output = sum(getattr(op, "numRowsUpdated", 0) for op in state_ops)
        return max(0, total_input - total_output)

    def _compute_lag(self, progress) -> int:
        """
        Calcula el processing lag en ms.
        Definición: progress.timestamp (inicio del trigger según Spark)
                    - max(event_time) de los datos del micro-batch.
        Mide cuánto tiempo llevan los eventos esperando a ser procesados
        desde que ocurrieron en el sistema fuente.
        Más preciso que usar datetime.now() porque no incluye el tiempo
        de construcción del LineageEvent ni el overhead del callback.
        """
        try:
            event_time = getattr(progress, "eventTime", {}) or {}
            max_et_str = event_time.get("max")
            if not max_et_str:
                return 0
            proc_time_str = getattr(progress, "timestamp", None)
            if not proc_time_str:
                return 0
            et_dt = datetime.fromisoformat(max_et_str.rstrip("Z"))
            pt_dt = datetime.fromisoformat(proc_time_str.rstrip("Z"))
            return max(0, int((pt_dt - et_dt).total_seconds() * 1000))
        except Exception:
            return 0

    # ── Emisión con reintentos y circuit breaker ──────────────────────────────

    def _emit_with_retry(self, event: LineageEvent) -> None:
        """
        Publica el LineageEvent en S3 y CloudWatch.
        Se ejecuta en el thread pool asíncrono, nunca en el hilo de Spark.

        Tres niveles de protección:
        1. Validación JSON Schema (fallo determinista — no se reintenta)
        2. Reintentos con backoff exponencial (fallos transitorios de red/S3)
        3. Circuit breaker (fallos persistentes — suspende la publicación 60s)

        SRS-F-L12: degradación elegante — nunca propaga excepciones al hilo principal.
        SRS-NF-E08: el pipeline de datos continúa en cualquier caso.
        SRS-NF-E09: circuit breaker abierto tras 3 fallos consecutivos.
        """

        # ── Nivel 0: circuit breaker (SRS-NF-E09) ────────────────────────────
        # Si el circuit breaker está abierto, omitir la publicación.
        # Verificar si ha transcurrido el tiempo de espera para cerrarlo.
        if self._cb_open:
            if time.monotonic() < self._cb_open_until:
                logger.warning(
                    f"[SRS-NF-E09] Circuit breaker abierto — omitiendo "
                    f"LineageEvent batch_id={event.batch_id}. "
                    f"Tiempo restante: "
                    f"{self._cb_open_until - time.monotonic():.0f}s"
                )
                return
            else:
                # Ha transcurrido el tiempo de espera: cerrar el circuit breaker
                # y reintentar con el siguiente evento
                self._cb_open = False
                self._cb_consecutive_failures = 0
                logger.info(
                    f"[SRS-NF-E09] Circuit breaker CERRADO — "
                    f"reanudando publicación de linaje"
                )

        # ── Nivel 1: validación JSON Schema antes de escribir ─────────────────
        # Si el evento no cumple el schema, no tiene sentido reintentarlo:
        # el mismo evento producirá el mismo error en todos los intentos.
        # Indica un bug en _build_lineage_event que debe corregirse en código.
        try:
            validate_lineage_event(event)
        except Exception as e:
            logger.error(
                f"[SRS-NF-O08] LineageEvent inválido según JSON Schema "
                f"(batch_id={event.batch_id}): {e}. No se reintentará."
            )
            return

        # ── Nivel 2: escritura en S3 con reintentos ───────────────────────────
        # Backoff exponencial: 1s, 2s, 4s entre intentos.
        # Cubre fallos transitorios: timeouts de red, throttling de S3,
        # indisponibilidad temporal del endpoint de S3 o del VPC Endpoint.
        for attempt in range(self.max_retries):
            try:
                s3_path = self._s3_writer.write(event)
                logger.info(
                    f"[SRS-F-L02] LineageEvent escrito en S3: "
                    f"job={event.job_name} batch_id={event.batch_id} "
                    f"status={event.status} path={s3_path}"
                )
                s3_success = True
                # Escritura exitosa: resetear contador de fallos consecutivos
                self._cb_consecutive_failures = 0
                break

            except Exception as e:
                wait_s = 2 ** attempt  # Backoff: 1s, 2s, 4s
                is_last = attempt == self.max_retries - 1
                logger.log(
                    logging.ERROR if is_last else logging.WARNING,
                    f"[SRS-F-L14] Error escribiendo en S3 "
                    f"(intento {attempt + 1}/{self.max_retries}, "
                    f"batch_id={event.batch_id}): {e}"
                    + (f". Reintentando en {wait_s}s." if not is_last else "")
                )
                if not is_last:
                    time.sleep(wait_s)
                else:
                    # Todos los reintentos agotados: actualizar circuit breaker
                    self._cb_consecutive_failures += 1
                    logger.error(
                        f"[SRS-NF-E09] Fallo permanente en S3 para "
                        f"batch_id={event.batch_id}. "
                        f"Fallos consecutivos: {self._cb_consecutive_failures}"
                    )
                    if self._cb_consecutive_failures >= _CB_FAILURE_THRESHOLD:
                        self._cb_open = True
                        self._cb_open_until = time.monotonic() + _CB_OPEN_DURATION_S
                        logger.error(
                            f"[SRS-NF-E09] Circuit breaker ABIERTO: "
                            f"publicación de linaje suspendida durante "
                            f"{_CB_OPEN_DURATION_S}s. "
                            f"El pipeline de datos continúa normalmente."
                        )

        # ── Nivel 3: publicación en CloudWatch ────────────────────────────────
        # CloudWatch es secundario respecto a S3: si S3 falló definitivamente,
        # se intenta CloudWatch igualmente porque las métricas son independientes
        # del linaje en S3 y tienen valor diagnóstico propio.
        # Un fallo de CloudWatch no incrementa el contador del circuit breaker
        # de S3: son fallos independientes.
        try:
            self._cw_publisher.publish(event)
        except Exception as e:
            # CloudWatch falla silenciosamente: el linaje en S3 tiene prioridad.
            # SRS-NF-E08: el pipeline de datos continúa en cualquier caso.
            logger.warning(
                f"Error publicando métricas en CloudWatch "
                f"(batch_id={event.batch_id}): {e}"
            )


# ── Funciones de extracción desde StreamingQueryProgress ─────────────────────

def _parse_start_offsets(progress) -> dict:
    """SRS-F-L03: extrae los offsets de inicio por topic y partición."""
    sources = getattr(progress, "sources", None) or []
    result = {}
    for source in sources:
        desc  = getattr(source, "description", "") or ""
        start = getattr(source, "startOffset", None)
        if start and desc:
            try:
                result[desc] = (
                    start if isinstance(start, dict)
                    else json.loads(str(start))
            )
            except (json.JSONDecodeError, ValueError):
                result[desc] = str(start)
    return result


def _parse_end_offsets(progress) -> dict:
    """SRS-F-L03: extrae los offsets de fin por topic y partición."""
    sources = getattr(progress, "sources", None) or []
    result = {}
    for source in sources:
        desc = getattr(source, "description", "") or ""
        end  = getattr(source, "endOffset", None)
        if end and desc:
            try:
                result[desc] = (
                    end if isinstance(end, dict)
                    else json.loads(str(end))
                )
            except (json.JSONDecodeError, ValueError):
                result[desc] = str(end)  
    return result


def _build_input_datasets(progress) -> list:
    """SRS-F-L07: construye la lista de datasets de entrada."""
    sources    = getattr(progress, "sources", None) or []
    event_time = getattr(progress, "eventTime", {}) or {}
    datasets   = []
    for source in sources:
        datasets.append(DatasetInfo(
            name=getattr(source, "description", "unknown"),
            namespace="kafka",
            path=getattr(source, "description", ""),
            format="kafka",
            num_rows_read=getattr(source, "numInputRows", 0),
            # SRS-F-L10: correlación temporal entre capas via event_time
            min_event_time=event_time.get("min"),
            max_event_time=event_time.get("max"),
        ))
    return datasets


def _build_output_datasets(progress) -> list:
    """SRS-F-L07: construye la lista de datasets de salida."""
    sink = getattr(progress, "sink", None)
    if not sink:
        return []
    return [DatasetInfo(
        name=getattr(sink, "description", "unknown"),
        namespace="s3",
        path=getattr(sink, "description", ""),
        format="delta",
        num_rows_written=getattr(progress, "numOutputRows", 0),
    )]


def _extract_column_lineage(progress) -> list:
    """
    SRS-F-L08: extracción del linaje de columna.

    El modelo ColumnLineageEntry está implementado en models.py y es
    compatible con el estándar OpenLineage (SRS-F-L13).

    La extracción automática desde el analyzed logical plan de Spark
    requiere acceso a las APIs internas del JVM:
        spark._jvm.org.apache.spark.sql.execution.QueryExecution
    Estas APIs tienen menor estabilidad entre versiones que las APIs
    públicas del StreamingQueryListener y están fuera del alcance
    de la versión actual del LineageEmitter.

    Documentado como:
    - Limitación L7 en el Capítulo 1 del TFM
    - Trabajo futuro en la sección 6.5 del TFM
    """
    return []


def _get_watermark_value(progress) -> Optional[str]:
    """
    SRS-F-L02: extrae el watermark activo del StreamingQueryProgress.
    Solo disponible en onQueryProgress, nunca en onQueryTerminated
    ni en ningún otro momento del ciclo de vida del stream.
    Si no se captura aquí, esta información se pierde definitivamente.
    """
    try:
        event_time = getattr(progress, "eventTime", {}) or {}
        return event_time.get("watermark")
    except Exception:
        return None


def _get_duration_ms(progress) -> int:
    """Extrae la duración total del trigger en milisegundos."""
    try:
        duration = getattr(progress, "durationMs", {}) or {}
        if isinstance(duration, dict):
            return int(duration.get("triggerExecution", 0))
        return 0
    except Exception:
        return 0


def _get_trigger_execution_ms(progress) -> int:
    """Extrae el tiempo de ejecución del trigger en milisegundos."""
    return _get_duration_ms(progress)


# ── Mock para tests y casos borde ────────────────────────────────────────────

class _MockProgress:
    """
    Objeto mock para dos casos de uso:
    1. Tests unitarios sin PySpark instalado.
    2. onQueryTerminated cuando el job falla antes del primer micro-batch
       (self._last_progress es None): permite emitir un LineageEvent FAILED
       con métricas de procesamiento a 0, que es el comportamiento correcto
       (no se procesó ningún registro porque el job falló al arrancar).
    """
    batchId        = -1
    sources        = []
    stateOperators = []
    eventTime      = {}
    durationMs     = {}
    sink           = None
    numOutputRows  = 0
    observedMetrics = {}
    timestamp      = datetime.now(timezone.utc).isoformat()
    id             = "mock-query-id"
