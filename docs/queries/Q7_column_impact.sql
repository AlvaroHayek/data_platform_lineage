-- Q7: ¿Qué columnas downstream se ven afectadas si cambia la columna X?
-- Implementa análisis de impacto de cambio de schema (L7 del estado del arte).
-- Parámetro: sustituir 'unit_price' por el nombre del campo de interés.
SELECT DISTINCT
    le.job_name,
    le.batch_id,
    cl.value:input_field::STRING      AS source_column,
    cl.value:output_field::STRING     AS affected_column,
    cl.value:transformation::STRING   AS transformation_type
FROM LINEAGE.LINEAGE_EVENTS le,
     LATERAL FLATTEN(input: COLUMN_LINEAGE) AS cl
WHERE cl.value:input_field::STRING = 'unit_price'
  AND le.event_time >= DATEADD(day, -7, CURRENT_TIMESTAMP())
ORDER BY le.job_name, affected_column;
