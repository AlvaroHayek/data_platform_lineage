# ADR-0001: Spark Structured Streaming como motor único de procesamiento

**Estado:** Accepted | **Fecha:** Fase 2 — Diseño arquitectónico

## Contexto
La elección del motor de streaming determina qué APIs están disponibles para el LineageEmitter, qué garantías de exactly-once son alcanzables y cómo se integra con Databricks y Delta Lake.

## Alternativas evaluadas
- **Apache Flink:** menor latencia (ms vs s), pero sin concepto de micro-batch y sin StreamingQueryListener equivalente.
- **Kafka Streams:** ligero, sin cluster separado, pero sin API de callback para captura de linaje transparente.
- **Spark Structured Streaming (elegida):** StreamingQueryProgress expone batch_id, offsets, numRowsDroppedByWatermark y watermark_value en un único callback síncrono.

## Decisión
Spark Structured Streaming sobre Databricks Runtime 13.3 LTS.

## Razón determinante
La disponibilidad de `StreamingQueryProgress` en `onQueryProgress` con los campos `batchId`, `stateOperators[i].numRowsDroppedByWatermark`, `eventTime.watermark` y `sources[i].endOffset`.

## Consecuencias
- OK: Integración nativa con Delta Lake y Databricks Unity Catalog.
- OK: Exactamente-una-vez por checkpoint + Delta ACID.
- NO: Latencia mínima limitada por el trigger (60s Bronze, 5min Silver).

## Criterio de reversibilidad: Media
## Señal de obsolescencia: Disponibilidad de numRowsDroppedByWatermark en Flink JobListener.
