-- Q4: ¿Qué batch de Silver procesó los datos del Bronze batch N?
-- Parámetro: sustituir 47 por el batch_id del Bronze de interés.
-- Implementa la aportación diferencial L10 (correlación temporal entre capas).
WITH bronze_event AS (
    SELECT event_time, batch_id
    FROM LINEAGE.LINEAGE_EVENTS
    WHERE batch_id = 47
      AND job_name LIKE 'bronze_%'
)
SELECT
    s.job_name,
    s.batch_id,
    s.event_time,
    s.status,
    s.output_datasets[0]:num_rows_written::INTEGER AS rows_written,
    s.input_datasets[0]:min_event_time::TIMESTAMP  AS silver_min_event_time,
    s.input_datasets[0]:max_event_time::TIMESTAMP  AS silver_max_event_time
FROM LINEAGE.LINEAGE_EVENTS s, bronze_event b
WHERE s.job_name LIKE 'silver_%'
  AND s.input_datasets[0]:min_event_time::TIMESTAMP <= b.event_time
  AND s.input_datasets[0]:max_event_time::TIMESTAMP >= b.event_time
ORDER BY s.event_time
LIMIT 1;
