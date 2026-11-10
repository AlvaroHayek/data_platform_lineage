-- Q1: ¿Qué batches fallaron en las últimas N horas?
-- Parámetro: sustituir 24 por el número de horas deseado.
SELECT
    job_name,
    batch_id,
    event_time,
    error_message,
    duration_ms,
    processing_lag_ms
FROM LINEAGE.LINEAGE_EVENTS
WHERE status = 'FAILED'
  AND event_time >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
ORDER BY event_time DESC;
