-- Q2: ¿Qué tablas downstream no recibieron datos por el fallo del batch N?
-- Parámetro: sustituir 2847 por el batch_id del fallo.
SELECT DISTINCT
    od.value:name::STRING AS affected_downstream_table,
    le.job_name,
    le.batch_id,
    le.event_time
FROM LINEAGE.LINEAGE_EVENTS le,
     LATERAL FLATTEN(input: le.OUTPUT_DATASETS) AS od
WHERE le.job_name IN (
    -- Jobs que fallaron a partir del batch afectado
    SELECT DISTINCT job_name
    FROM LINEAGE.LINEAGE_EVENTS
    WHERE batch_id >= 2847 AND status = 'FAILED'
)
ORDER BY affected_downstream_table;
