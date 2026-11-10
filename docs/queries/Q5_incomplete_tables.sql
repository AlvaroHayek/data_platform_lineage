-- Q5: ¿Qué tablas tienen datos incompletos por el gap [T1, T2]?
SELECT DISTINCT
    od.value:name::STRING AS incomplete_table,
    MIN(le.event_time)    AS gap_start,
    MAX(le.event_time)    AS gap_end,
    COUNT(*)              AS affected_batches
FROM LINEAGE.LINEAGE_EVENTS le,
     LATERAL FLATTEN(input: OUTPUT_DATASETS) AS od
WHERE le.event_time BETWEEN '2024-01-15T14:30:00Z' AND '2024-01-15T14:45:00Z'
  AND (le.status = 'FAILED' OR od.value:num_rows_written::INTEGER = 0)
GROUP BY od.value:name::STRING
ORDER BY affected_batches DESC;
