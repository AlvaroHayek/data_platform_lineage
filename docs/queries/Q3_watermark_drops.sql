-- Q3: ¿Cuántos registros se descartaron por watermark en [T1, T2]?
-- Parámetro: sustituir los timestamps por el rango de tiempo deseado.
SELECT
    job_name,
    SUM(rows_dropped:watermark::INTEGER)       AS total_watermark_drops,
    SUM(f.value:num_rows_read::INTEGER)        AS total_rows_read,
    ROUND(
        SUM(rows_dropped:watermark::INTEGER) /
        NULLIF(SUM(f.value:num_rows_read::INTEGER), 0) * 100, 3
    )                                          AS watermark_drop_pct
FROM LINEAGE.LINEAGE_EVENTS,
     LATERAL FLATTEN(input: INPUT_DATASETS) AS f
WHERE event_time BETWEEN '2024-01-15T14:00:00Z' AND '2024-01-15T15:00:00Z'
GROUP BY job_name
ORDER BY watermark_drop_pct DESC;
