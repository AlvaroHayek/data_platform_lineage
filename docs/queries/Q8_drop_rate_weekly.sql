-- Q8: Tasa de descarte acumulada por pipeline esta semana
-- Útil para detectar tendencias de degradación de calidad del dato.
SELECT
    job_name,
    COUNT(*)                                                           AS num_batches,
    SUM(rows_dropped:watermark::INTEGER)                               AS watermark_drops,
    SUM(rows_dropped:schema_error::INTEGER)                            AS schema_drops,
    SUM(rows_dropped:null_key::INTEGER)                                AS null_drops,
    SUM(rows_dropped:dedup::INTEGER)                                   AS dedup_drops,
    SUM(f.value:num_rows_read::INTEGER)                                AS total_read,
    ROUND(
        SUM(rows_dropped:watermark::INTEGER) /
        NULLIF(SUM(f.value:num_rows_read::INTEGER), 0) * 100, 3
    )                                                                  AS watermark_drop_pct,
    ROUND(
        SUM(rows_dropped:schema_error::INTEGER) /
        NULLIF(SUM(f.value:num_rows_read::INTEGER), 0) * 100, 3
    )                                                                  AS schema_drop_pct
FROM LINEAGE.LINEAGE_EVENTS,
     LATERAL FLATTEN(input: INPUT_DATASETS) AS f
WHERE event_time >= DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY job_name
ORDER BY watermark_drop_pct DESC;
