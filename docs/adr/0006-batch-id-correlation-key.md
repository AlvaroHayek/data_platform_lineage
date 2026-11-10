# ADR-0006: batch_id como clave de correlacion universal

**Estado:** Accepted

## Contexto
La correlacion observabilidad-linaje (aportacion L7) requiere una clave comun que identifique unicamente cada micro-batch en CloudWatch, CloudWatch Logs y el lineage store.

## Alternativas evaluadas
- Timestamp de inicio: no unico entre pipelines simultaneos, deriva de reloj entre sistemas.
- UUID generado por LineageEmitter: no disponible en logs nativos de Databricks.
- batch_id de Spark (elegida): entero incremental unico dentro de cada StreamingQuery, disponible en StreamingQueryProgress sin generacion adicional.

## Decisión
El batch_id de Spark Structured Streaming como dimension CloudWatch, campo obligatorio en logs JSON y campo de clustering en LINEAGE_EVENTS.

## Publicacion en tres sistemas simultaneos
  CloudWatch Metrics: Dimension batch_id en 6 metricas de estado y calidad
  CloudWatch Logs:    Campo batch_id obligatorio en todos los mensajes JSON
  LINEAGE_EVENTS:     Columna BIGINT batch_id, CLUSTER BY (job_name, event_date)

## Nota
batch_id es unico dentro de una StreamingQuery, no globalmente.
La correlacion siempre requiere el par (job_name, batch_id).

## Consecuencias
- OK: MTTD reducido a < 2 minutos (de 30-60 min sin correlacion).
- OK: Diagnostico completo en 1 query SQL con WHERE batch_id = N.
- NO: No es identificador global unico (requiere job_name como clave compuesta).

## Criterio de reversibilidad: Alta
## Señal de obsolescencia: Eliminacion del batch_id de la API de Spark.
